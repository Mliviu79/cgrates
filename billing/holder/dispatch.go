// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
)

// unstored is how many applied messages a worker may have whose charges are sent and not yet stored: it goes on
// applying while their acknowledgements come, and waits once this many are outstanding.
const unstored = 64

// DefaultWindow is how many messages the holder reads ahead of its position: the messages in flight. Messages are read
// this far ahead so that the workers of other trees keep applying behind one tree's slow or failing message.
const DefaultWindow = 16384

// The stream is applied by payer tree (doc 36 § 7, § 8). A tree is a root account and its children; a message's
// trees are its account's (through the account's parent) and, for a call's message, the tree of the parent stamped
// on the call, which a customer moved since still pays. Each tree is applied by one worker, in stream order, and
// trees by different workers side by side. A message whose trees are on different workers, or whose trees are not
// known (a call's end that names no account, a message that cannot be read), is a barrier: it applies alone, after
// everything before it, and nothing after it starts before it is done.
//
// The stored position is the highest sequence below which every message is done: on a crash the stream is read
// again from there, and what was done past it is applied again, which changes no money (G3). A refused message is
// kept before the position passes it.

// job is one stream message to apply.
type job struct {
	msg       any // decoded once before routing, then owned by the selected worker
	decodeErr error
	seq       uint64
	subject   string
	data      []byte
	headers   nats.Header
	storedAt  time.Time // when the stream stored the message: the time it is applied at, whenever it is applied
}

// dispatch hands one stream reading's messages to the workers and keeps the position.
type dispatch struct {
	h      *Holder
	ctx    context.Context
	cancel context.CancelCauseFunc
	queues []chan job
	window int
	wg     sync.WaitGroup

	mu      sync.Mutex
	pending []uint64        // the sequences handed out and not yet below the watermark, in stream order
	done    map[uint64]bool // the pending sequences done
	mark    uint64          // every sequence up to it is done
	moved   chan struct{}   // closed when mark moves
	commit  chan struct{}   // tells the committer mark moved
}

func (h *Holder) newDispatch(ctx context.Context, applied uint64) *dispatch {
	workers, window := max(h.Workers, 1), h.Window
	if window <= 0 {
		window = DefaultWindow
	}
	ctx, cancel := context.WithCancelCause(ctx)
	d := &dispatch{h: h, ctx: ctx, cancel: cancel, queues: make([]chan job, workers), window: window,
		done: make(map[uint64]bool), mark: applied, moved: make(chan struct{}), commit: make(chan struct{}, 1)}
	for i := range d.queues {
		d.queues[i] = make(chan job, window)
		applied := make(chan sentJob, unstored)
		d.wg.Go(func() { d.work(OutcomeLane(ctx, i), d.queues[i], applied) })
		d.wg.Go(func() { d.stores(applied) })
	}
	d.wg.Go(func() { d.commits(applied) })
	return d
}

// stop ends the workers and the committer, dropping the work queued: none of it is below the stored position.
func (d *dispatch) stop() {
	d.cancel(nil)
	d.wg.Wait()
}

// err is why the dispatch stopped: a worker's or the committer's error, else nil.
func (d *dispatch) err() error {
	if cause := context.Cause(d.ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// submit hands a message to the worker of its trees, or applies it alone when it is a barrier. It waits while the
// window is full. Once the dispatch stopped, its error is why (a worker's, as a position moved back), never the
// cancellation it caused.
func (d *dispatch) submit(j job) error {
	if err := d.hand(j); err != nil {
		if cause := d.err(); cause != nil {
			return cause
		}
		return err
	}
	return nil
}

func (d *dispatch) hand(j job) error {
	j.msg, j.decodeErr = contract.Decode(j.subject, j.data)
	var trees []string
	if err := d.h.retry(d.ctx, d.h.Log, "find the payers of a message", func(ctx context.Context) error {
		var err error
		trees, err = d.h.decodedTrees(ctx, j.msg, j.decodeErr)
		return err
	}); err != nil {
		return err
	}
	worker, barrier := d.placeOf(j.subject, trees)
	if d.h.AccountLanes {
		if err := d.h.retry(d.ctx, d.h.Log, "find the account of a message", func(ctx context.Context) error {
			var err error
			worker, barrier, err = d.accountPlace(ctx, j.subject, j.msg, trees)
			return err
		}); err != nil {
			return err
		}
	}
	d.mu.Lock()
	for len(d.pending) >= d.window {
		if err := d.wait(); err != nil {
			return err
		}
	}
	d.pending = append(d.pending, j.seq)
	if !barrier {
		d.mu.Unlock()
		d.queues[worker] <- j // never blocks: a queue holds the window
		return nil
	}
	for d.pending[0] != j.seq { // everything before the barrier is done first
		if err := d.wait(); err != nil {
			return err
		}
	}
	d.mu.Unlock()
	barriers.Add(d.ctx, 1)
	stored, err := d.run(d.ctx, j)
	if err == nil {
		err = stored(d.ctx)
	}
	if err != nil {
		d.cancel(err)
		return err
	}
	d.complete(j.seq)
	return nil
}

// wait waits, with d.mu held, until the mark moves or the dispatch stops.
func (d *dispatch) wait() error {
	moved := d.moved
	d.mu.Unlock()
	select {
	case <-moved:
	case <-d.ctx.Done():
	}
	d.mu.Lock()
	if d.ctx.Err() != nil {
		d.mu.Unlock()
		if err := d.err(); err != nil {
			return err
		}
		return d.ctx.Err()
	}
	return nil
}

// placeOf is the worker that applies a message of subject naming trees, and whether it is a barrier instead. An
// account's move to another parent is always a barrier, also when both trees are on one worker: the messages after it
// are given their trees from the parent it stores, so none of them may be read before it applied.
func (d *dispatch) placeOf(subject string, trees []string) (int, bool) {
	if subject == contract.SubjectAccount && len(trees) > 1 {
		return 0, true
	}
	return d.workerOf(trees)
}

// accountPlace is placeOf with a worker per account (Holder.AccountLanes): a message goes to the worker of its own
// account, so the children of one parent are applied side by side; what they share of the parent stays exact
// because each accumulation is priced one line at a time (state.Accumulations), the engine takes each debit whole
// and budgets and limits count each line once in one script. A message naming no tree, an account's move to another
// parent and a change to an account that has children (they are charged at its settings) are barriers.
func (d *dispatch) accountPlace(ctx context.Context, subject string, msg any, trees []string) (int, bool,
	error) {
	if len(trees) == 0 || subject == contract.SubjectAccount && len(trees) > 1 {
		return 0, true, nil
	}
	var own contract.AccountRef
	switch m := msg.(type) {
	case *contract.Usage:
		own = contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	case *contract.CallAnswered:
		own = contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	case *contract.CallEnded:
		own = contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	case *contract.Credit:
		own = contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	case *contract.Withdrawal:
		own = contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	case *contract.Account:
		own = contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
		parent, err := d.h.Parents.HasChildren(ctx, m.Tenant, m.Account)
		if err != nil {
			return 0, false, fmt.Errorf("read whether %s/%s has children: %w", m.Tenant, m.Account, err)
		}
		if parent {
			return 0, true, nil
		}
	default:
		return 0, true, nil
	}
	return treeWorker(treeID(own), len(d.queues)), false, nil
}

// workerOf is the worker that applies trees, and whether the message is a barrier instead.
func (d *dispatch) workerOf(trees []string) (int, bool) {
	if len(trees) == 0 {
		return 0, true
	}
	worker := treeWorker(trees[0], len(d.queues))
	for _, t := range trees[1:] {
		if treeWorker(t, len(d.queues)) != worker {
			return 0, true
		}
	}
	return worker, false
}

func treeWorker(tree string, workers int) int {
	f := fnv.New32a()
	_, _ = f.Write([]byte(tree))
	return int(f.Sum32() % uint32(workers))
}

// work applies a worker's messages in order until the dispatch stops.
// ctx is the dispatch's, naming the worker's outcome lane.
func (d *dispatch) work(ctx context.Context, queue <-chan job, applied chan<- sentJob) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-queue:
			stored, err := d.run(ctx, j)
			if err != nil {
				d.cancel(err)
				return
			}
			select {
			case applied <- sentJob{seq: j.seq, stored: stored}:
			case <-ctx.Done():
				return
			}
		}
	}
}

// sentJob is an applied message whose charges are sent.
type sentJob struct {
	seq    uint64
	stored Stored
}

// stores marks a worker's applied messages done, in the order applied, once their charges are stored.
func (d *dispatch) stores(applied <-chan sentJob) {
	for {
		select {
		case <-d.ctx.Done():
			return
		case j := <-applied:
			if err := j.stored(d.ctx); err != nil {
				d.cancel(err)
				return
			}
			d.complete(j.seq)
		}
	}
}

// run applies one message and keeps it if refused. Its money and credit are then applied, so its trees' credit
// decisions no longer wait for it; it is done once the Stored it returns has its charges stored.
func (d *dispatch) run(ctx context.Context, j job) (Stored, error) {
	ctx, span := telemetry.Received(ctx, "apply "+j.subject, j.headers,
		attribute.Int64("messaging.nats.stream.sequence", int64(j.seq)))
	start := time.Now()
	refused, stored, err := d.h.processDecoded(withStoredAt(ctx, j.storedAt), j.seq, j.subject, j.data, j.msg,
		j.decodeErr)
	if err == nil && refused != nil {
		err = d.h.retry(ctx, d.h.Log.With("seq", j.seq), "keep refused message", func(ctx context.Context) error {
			return d.h.Positions.Keep(ctx, *refused)
		})
	}
	telemetry.Fail(span, err)
	span.End()
	applyTime.Record(ctx, time.Since(start).Seconds())
	if err != nil {
		return nil, err
	}
	return stored, nil
}

// complete marks seq done and moves the mark past every done sequence at the head.
func (d *dispatch) complete(seq uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.done[seq] = true
	moved := false
	for len(d.pending) > 0 && d.done[d.pending[0]] {
		d.mark = d.pending[0]
		delete(d.done, d.pending[0])
		d.pending = d.pending[1:]
		moved = true
	}
	if !moved {
		return
	}
	close(d.moved)
	d.moved = make(chan struct{})
	select {
	case d.commit <- struct{}{}:
	default:
	}
}

// commits stores the mark as the position each time it moves, from the position this reading started at.
func (d *dispatch) commits(written uint64) {
	for {
		select {
		case <-d.ctx.Done():
			return
		case <-d.commit:
		}
		d.mu.Lock()
		mark := d.mark
		d.mu.Unlock()
		if mark == written {
			continue
		}
		prev := written
		if err := d.h.retry(d.ctx, d.h.Log, "store position", func(ctx context.Context) error {
			return d.h.Positions.Advance(ctx, prev, mark)
		}); err != nil {
			d.cancel(err)
			return
		}
		written = mark
	}
}

// treesOf names the payer trees of a message, none when it is a barrier.
func (h *Holder) treesOf(ctx context.Context, subject string, data []byte) ([]string, error) {
	msg, err := contract.Decode(subject, data)
	return h.decodedTrees(ctx, msg, err)
}
func (h *Holder) decodedTrees(ctx context.Context, msg any, err error) ([]string, error) {
	if err != nil { // refused, or of a newer version to wait for: alone
		return nil, nil
	}
	switch m := msg.(type) {
	case *contract.Usage:
		return h.callTrees(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account}, m.CallID)
	case *contract.CallAnswered:
		return h.callTrees(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account}, m.CallID)
	case *contract.CallEnded:
		if m.Tenant == "" {
			return nil, nil
		}
		return h.callTrees(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account}, m.CallID)
	case *contract.Credit:
		return h.accountTrees(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account})
	case *contract.Withdrawal:
		return h.accountTrees(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account})
	case *contract.Decision: // the parent stamped on the call is in the decision: no stamp to read
		trees, err := h.accountTrees(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account})
		if err != nil {
			return nil, err
		}
		var rec struct {
			Parent *contract.AccountRef `json:"parent"`
		}
		if len(m.Call) > 0 && json.Unmarshal(m.Call, &rec) == nil && rec.Parent != nil &&
			treeID(*rec.Parent) != trees[0] {
			trees = append(trees, treeID(*rec.Parent))
		}
		return trees, nil
	case *contract.Account:
		ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
		trees, err := h.accountTrees(ctx, ref)
		if err != nil {
			return nil, err
		}
		next := treeID(ref)
		if m.Parent != nil {
			next = treeID(*m.Parent)
		}
		if next != trees[0] {
			trees = append(trees, next)
		}
		return trees, nil
	}
	return nil, nil
}

// accountTrees is the tree of an account: its parent's, else its own.
func (h *Holder) accountTrees(ctx context.Context, ref contract.AccountRef) ([]string, error) {
	parent, err := h.Parents.Parent(ctx, ref.Tenant, ref.Account)
	if err != nil {
		return nil, fmt.Errorf("read the parent of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	if parent != nil {
		return []string{treeID(*parent)}, nil
	}
	return []string{treeID(ref)}, nil
}

// callTrees is the tree of a call's account and the tree of the parent stamped on the call. A call not stamped yet
// is stamped with the account's parent of now: only a barrier changes a parent, so none changes before its stamp. A
// call whose stamp went to the archive is a barrier: the parent it was stamped with is not read until it is back.
func (h *Holder) callTrees(ctx context.Context, ref contract.AccountRef, callID string) ([]string, error) {
	trees, err := h.accountTrees(ctx, ref)
	if err != nil || callID == "" {
		return trees, err
	}
	stamp, err := h.Cards.Stamped(ctx, callID)
	if err != nil {
		return nil, fmt.Errorf("read the stamp of call %s: %w", callID, err)
	}
	if stamp == nil {
		if h.Archive != nil {
			archived, err := h.Archive.Archived(ctx, callID)
			if err != nil {
				return nil, fmt.Errorf("read whether call %s is archived: %w", callID, err)
			}
			if archived {
				return nil, nil
			}
		}
		return trees, nil
	}
	if stamp.Parent != nil && treeID(*stamp.Parent) != trees[0] {
		trees = append(trees, treeID(*stamp.Parent))
	}
	return trees, nil
}

func treeID(ref contract.AccountRef) string { return ref.Tenant + "/" + ref.Account }

// ErrStreamGap stops a holder whose next message to apply is gone from the stream: Redis came back without the
// position of messages applied long ago (lost, or restored from a copy older than the stream's oldest message), the
// stream dropped messages never applied, or the stream was made again under the kept position. Going on would skip them without a trace; an operator who has looked
// starts the holder with -accept-gap.
var ErrStreamGap = errors.New("messages never applied are gone from the stream")

// streamGap is the stream's first message when it starts past the one after applied (the messages between are
// gone), when it ends before applied, or when it is not the stream kept with the position (kept, its identity):
// the stream was made again, so its messages up to applied are not the ones applied. Else 0. id is the stream's
// identity, its creation time.
func streamGap(ctx context.Context, stream jetstream.Stream, applied uint64, kept string) (first uint64, id string,
	err error) {
	info, err := stream.Info(ctx)
	if err != nil {
		return 0, "", fmt.Errorf("read stream state: %w", err)
	}
	id = streamID(info)
	if first := info.State.FirstSeq; first > applied+1 {
		return first, id, nil
	}
	if applied > 0 && (applied > info.State.LastSeq || kept != "" && kept != id) {
		return max(info.State.FirstSeq, 1), id, nil
	}
	return 0, id, nil
}

// streamID is a stream's identity: its creation time, which a stream made again under the same name does not keep.
func streamID(info *jetstream.StreamInfo) string {
	return strconv.FormatInt(info.Created.UnixNano(), 10)
}

// consume reads the stream from the stored position and applies it by tree until ctx ends or applying fails.
func (h *Holder) consume(ctx context.Context) error {
	applied, err := h.Positions.Applied(ctx)
	if err != nil {
		return fmt.Errorf("read applied position: %w", err)
	}
	kept, err := h.Positions.Stream(ctx)
	if err != nil {
		return fmt.Errorf("read the stream of the applied position: %w", err)
	}
	first, id, err := streamGap(ctx, h.Stream, applied, kept)
	if err != nil {
		return err
	}
	if first > 0 {
		if !h.AcceptGap {
			return fmt.Errorf("%w: applied up to %d, the stream starts at %d", ErrStreamGap, applied, first)
		}
		h.Log.Warn("messages never applied are gone from the stream: going on from its first (-accept-gap)",
			"applied", applied, "first", first)
		if err := h.Positions.Advance(ctx, applied, first-1); err != nil {
			return fmt.Errorf("move the applied position to the stream's first message: %w", err)
		}
		applied = first - 1
	}
	if kept != id {
		if err := h.Positions.SetStream(ctx, id); err != nil {
			return fmt.Errorf("keep the stream of the applied position: %w", err)
		}
	}
	cfg := jetstream.OrderedConsumerConfig{FilterSubjects: []string{InputSubjects}}
	if applied > 0 {
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = applied + 1
	}
	cons, err := h.Stream.OrderedConsumer(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open stream consumer: %w", err)
	}
	msgs, err := cons.Messages()
	if err != nil {
		return fmt.Errorf("read stream: %w", err)
	}
	defer msgs.Stop()
	d := h.newDispatch(ctx, applied)
	defer d.stop()
	go func() { // a worker's failure or ctx ending stops the reading
		<-d.ctx.Done()
		msgs.Stop()
	}()
	h.Log.Info("applying stream", "from", applied+1, "workers", len(d.queues))
	next, delivered := applied+1, uint64(0)
	for {
		msg, err := msgs.Next()
		if err != nil {
			if cause := d.err(); cause != nil {
				return cause
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("read stream: %w", err)
		}
		meta, err := msg.Metadata()
		if err != nil {
			return fmt.Errorf("read message metadata: %w", err)
		}
		if delivered == 0 || meta.Sequence.Consumer <= delivered {
			// the first message read, or the reader made its consumer again (it lost it, or the stream was made
			// again): before going on, check the stream is still the one the position counts in (it may have been
			// made again since it was checked at start, and the reader asks the new one from the same sequence)
			info, err := h.Stream.Info(ctx)
			if err != nil {
				return fmt.Errorf("read stream state: %w", err)
			}
			if now := streamID(info); now != id {
				return fmt.Errorf("%w: the stream was made again (created %s, applying %s)", ErrStreamGap, now, id)
			}
		}
		delivered = meta.Sequence.Consumer
		if seq := meta.Sequence.Stream; seq != next {
			// messages between are gone (deleted, or past the stream's limits before they were read), or the
			// stream was made again and the reader went on in the new one
			if seq < next || !h.AcceptGap {
				return fmt.Errorf("%w: expected message %d, read %d", ErrStreamGap, next, seq)
			}
			h.Log.Warn("messages never applied are gone from the stream: going on (-accept-gap)", "expected", next,
				"read", seq)
		}
		next = meta.Sequence.Stream + 1
		if err := d.submit(job{seq: meta.Sequence.Stream, subject: msg.Subject(), data: msg.Data(),
			headers: msg.Headers(), storedAt: meta.Timestamp}); err != nil {
			return err
		}
	}
}
