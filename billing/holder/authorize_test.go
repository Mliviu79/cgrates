// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// fakeLines counts lines as EngineLines does: a claim is taken only when every account of its chain has room, and a
// session claiming again holds its line once.
type fakeLines struct {
	limits map[contract.AccountRef]int
	burst  map[contract.AccountRef]int
	held   map[contract.AccountRef]map[string]time.Time // session -> until
	now    func() time.Time
	claims int
}

func newFakeLines(now func() time.Time) *fakeLines {
	return &fakeLines{limits: map[contract.AccountRef]int{}, burst: map[contract.AccountRef]int{}, held: map[contract.AccountRef]map[string]time.Time{},
		now: now}
}

func (l *fakeLines) Set(_ context.Context, a contract.AccountRef, lines *int, burst int) error {
	l.burst[a] = burst
	l.limits[a] = -1
	if lines != nil {
		l.limits[a] = *lines
	}
	return nil
}

func (l *fakeLines) inUse(a contract.AccountRef, except string) int {
	n := 0
	for s, until := range l.held[a] {
		if s != except && until.After(l.now()) {
			n++
		}
	}
	return n
}

func (l *fakeLines) Claim(_ context.Context, chain []contract.AccountRef, session string, ttl time.Duration) (bool,
	error) {
	l.claims++
	burst := false
	for _, a := range chain {
		limit, ok := l.limits[a]
		if !ok {
			return false, errLinesUnconfigured
		}
		if limit >= 0 && l.inUse(a, session)+1 > limit+l.burst[a] {
			return false, errLinesFull
		}
		burst = burst || limit >= 0 && l.inUse(a, session)+1 > limit
	}
	for _, a := range chain {
		if l.held[a] == nil {
			l.held[a] = map[string]time.Time{}
		}
		l.held[a][session] = l.now().Add(ttl)
	}
	return burst, nil
}

func (l *fakeLines) Release(_ context.Context, chain []contract.AccountRef, session string) error {
	for _, a := range chain {
		delete(l.held[a], session)
	}
	return nil
}

func authorizeFixture(t *testing.T, balance float64, lines int) (*creditFixture, *fakeLines, *time.Time) {
	t.Helper()
	f := newCreditFixture(t)
	now := f.start
	fl := newFakeLines(func() time.Time { return now })
	f.credit.Lines = fl
	f.credit.Config.SessionLease = 10 * time.Minute
	f.eng.balances["platform/a"] = balance
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Concurrency: &lines}); err != nil {
		t.Fatal(err)
	}
	return f, fl, &now
}

func authorizeRequest(session string, want int) *contract.GrantRequest {
	r := grantRequest(0, want)
	r.CallID = session
	return r
}

// An authorized session holds a line until its setup ends and its first grant; asked again it gets the same answer
// and holds no second line. Past the account's lines a session is refused and holds no credit.
func TestAuthorizeHoldsALineAndAGrantOrNeither(t *testing.T) {
	f, fl, now := authorizeFixture(t, 10, 1)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	first, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now)
	if err != nil || first.Refused != "" || first.GrantedSeconds != 60 ||
		!first.SetupUntil.Equal(now.Add(testCreditConfig.SetupWindow)) {
		t.Fatalf("authorize %+v (%v), want 60 s and the line until the setup ends", first, err)
	}
	if fl.inUse(ref, "") != 1 {
		t.Fatalf("%d lines held, want 1", fl.inUse(ref, ""))
	}
	again, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now)
	if err != nil || again != first || fl.claims != 1 {
		t.Fatalf("asked again %+v (%v), %d claims: want the first answer and no second claim", again, err, fl.claims)
	}
	if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 30), *now); !errors.Is(err,
		ErrGrantReused) || r.Refused != contract.RefusedInvalid {
		t.Fatalf("other content %+v (%v), want refused invalid", r, err)
	}
	full, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s2", 60), *now)
	if err != nil || full.Refused != contract.RefusedLines {
		t.Fatalf("a second session on one line %+v (%v), want %s", full, err, contract.RefusedLines)
	}
	if _, ok := f.credit.accounts[ref].calls["s2"]; ok {
		t.Fatal("a session refused a line holds credit")
	}
}

// A session refused credit gives its line back; one whose account's parent was never given lines is refused.
func TestAuthorizeRefusedCreditGivesTheLineBack(t *testing.T) {
	f, fl, now := authorizeFixture(t, 0, 3)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now)
	if err != nil || r.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("no credit %+v (%v), want %s", r, err, contract.RefusedInsufficientCredit)
	}
	if fl.inUse(ref, "") != 0 {
		t.Fatal("a session refused credit still holds its line")
	}
	f.parents[ref] = contract.AccountRef{Tenant: "platform", Account: "never-set"}
	f.eng.balances["platform/a"] = 10
	r, err = authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s2", 60), *now)
	if !errors.Is(err, errLinesUnconfigured) || r.Refused != contract.RefusedLinesUnconfigured {
		t.Fatalf("parent without lines %+v (%v), want %s", r, err, contract.RefusedLinesUnconfigured)
	}
}

// An authorization a crash left pending is carried on by the request asked again within its setup window; past it,
// the request is told it expired and nothing is held.
func TestAPendingAuthorizationIsCarriedOnOrExpires(t *testing.T) {
	f, fl, now := authorizeFixture(t, 10, 2)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	for _, s := range []string{"s1", "s2"} {
		h, _ := grantHash(authorizeRequest(s, 60))
		if err := f.credit.Store.PutAuthorization(t.Context(), ref, s, 0, Authorization{Hash: h,
			State: authorizationPending, At: *now}, 0); err != nil {
			t.Fatal(err)
		}
	}
	r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), now.Add(time.Second))
	if err != nil || r.Refused != "" || r.GrantedSeconds != 60 {
		t.Fatalf("carried on %+v (%v), want authorized", r, err)
	}
	late := now.Add(testCreditConfig.SetupWindow)
	*now = late
	r, err = authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s2", 60), late)
	if err != nil || r.Refused != contract.RefusedExpired {
		t.Fatalf("pending past its setup %+v (%v), want %s", r, err, contract.RefusedExpired)
	}
	if _, held := fl.held[ref]["s2"]; held {
		t.Fatal("an expired authorization holds a line")
	}
}

// A started session's lines are held for its lease from its answer, renewed by signs of it once half is left, and
// let go when it ends.
func TestASessionsLinesFollowItsLease(t *testing.T) {
	f, fl, now := authorizeFixture(t, 10, 1)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now); err != nil ||
		r.Refused != "" {
		t.Fatalf("authorize %+v (%v)", r, err)
	}
	if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: "s1", Tenant: "platform",
		Account: "a", CardVersion: "c", Rate: "0.01", AnsweredAt: *now}); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.Renew(t.Context(), "s1", *now); err != nil {
		t.Fatal(err)
	}
	if until := fl.held[ref]["s1"]; !until.Equal(now.Add(10 * time.Minute)) {
		t.Fatalf("line held until %v once answered, want the session lease from the answer", until)
	}
	claims := fl.claims
	if err := f.credit.Renew(t.Context(), "s1", now.Add(time.Minute)); err != nil || fl.claims != claims {
		t.Fatalf("renewed with most of the lease left (%v, %d claims)", err, fl.claims-claims)
	}
	start := *now
	*now = start.Add(6 * time.Minute)
	if err := f.credit.Renew(t.Context(), "s1", *now); err != nil {
		t.Fatal(err)
	}
	if until := fl.held[ref]["s1"]; !until.Equal(start.Add(16 * time.Minute)) {
		t.Fatalf("line held until %v, want renewed from the sign past half its lease", until)
	}
	if err := f.credit.Finish(t.Context(), "s1"); err != nil {
		t.Fatal(err)
	}
	if fl.inUse(ref, "") != 0 {
		t.Fatal("an ended session still holds its line")
	}
}

// With lines to spare and credit for one first grant, one session is authorized; the next is refused credit and
// gives back the line it took.
func TestCreditForOneGrantAuthorizesOneSession(t *testing.T) {
	f, fl, now := authorizeFixture(t, 0.6, 10) // 60 s at 0.01/s
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	first, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now)
	if err != nil || first.Refused != "" || first.GrantedSeconds != 60 {
		t.Fatalf("first session %+v (%v), want 60 s", first, err)
	}
	second, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s2", 60), *now)
	if err != nil || second.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("second session %+v (%v), want %s", second, err, contract.RefusedInsufficientCredit)
	}
	if fl.inUse(ref, "") != 1 {
		t.Fatalf("%d lines held, want the first session's only", fl.inUse(ref, ""))
	}
}

// cutStore and cutLines fail one chosen step, as a holder stopping there would leave it.
type cutStore struct {
	CreditStore
	putCall, putAuthorization int // fail the n-th of each (from 1); 0 fails none
}

var errCut = errors.New("cut short")

func (s *cutStore) PutCall(ctx context.Context, c Call) error {
	if s.putCall--; s.putCall == 0 {
		return errCut
	}
	return s.CreditStore.PutCall(ctx, c)
}

func (s *cutStore) BeginAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, keep time.Duration,
) (*Authorization, *Decision, error) {
	if s.putAuthorization--; s.putAuthorization == 0 {
		return nil, nil, errCut
	}
	return s.CreditStore.BeginAuthorization(ctx, a, session, seq, z, keep)
}

func (s *cutStore) PutAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, keep time.Duration,
) error {
	if s.putAuthorization--; s.putAuthorization == 0 {
		return errCut
	}
	return s.CreditStore.PutAuthorization(ctx, a, session, seq, z, keep)
}

type cutLines struct {
	*fakeLines
	claim int
}

func (l *cutLines) Claim(ctx context.Context, chain []contract.AccountRef, session string, ttl time.Duration) (bool,
	error) {
	if l.claim--; l.claim == 0 {
		return false, errCut
	}
	return l.fakeLines.Claim(ctx, chain, session, ttl)
}

// An authorization cut short at any step (pending kept, line claimed, credit granted with its lines on the call,
// answer kept) and asked again ends authorized once: one line, one grant of the credit, the same answer after.
func TestAnAuthorizationCutShortAtAnyStepEndsWithOneLineAndOneGrant(t *testing.T) {
	for _, step := range []struct {
		name  string
		store cutStore
		claim int
	}{
		{name: "pending not kept", store: cutStore{putAuthorization: 1}},
		{name: "line claim", claim: 1},
		{name: "grant and its lines kept", store: cutStore{putCall: 1}},
		{name: "answer kept", store: cutStore{putAuthorization: 2}},
	} {
		t.Run(step.name, func(t *testing.T) {
			f, fl, now := authorizeFixture(t, 0.6, 10) // credit for one 60 s grant
			ref := contract.AccountRef{Tenant: "platform", Account: "a"}
			store := step.store
			store.CreditStore = f.credit.Store
			f.credit.Store = &store
			f.credit.writer = nil // writes go to the cut store
			f.credit.Lines = &cutLines{fakeLines: fl, claim: step.claim}
			if _, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60),
				*now); !errors.Is(err, errCut) {
				t.Fatalf("cut short: %v, want %v", err, errCut)
			}
			r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), now.Add(time.Second))
			if err != nil || r.Refused != "" || r.GrantedSeconds != 60 || r.SetupUntil.IsZero() {
				t.Fatalf("asked again %+v (%v), want authorized for 60 s", r, err)
			}
			again, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60),
				now.Add(2*time.Second))
			if err != nil || again != r {
				t.Fatalf("asked a third time %+v (%v), want %+v", again, err, r)
			}
			if fl.inUse(ref, "") != 1 {
				t.Fatalf("%d lines held, want 1", fl.inUse(ref, ""))
			}
			call := f.credit.accounts[ref].calls["s1"]
			if call == nil || len(call.Grants) != 1 || len(call.Lines) != 1 {
				t.Fatalf("call %+v, want one grant and its line", call)
			}
			other, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s2", 60),
				now.Add(2*time.Second))
			if err != nil || other.Refused != contract.RefusedInsufficientCredit {
				t.Fatalf("another session %+v (%v): the credit was granted twice", other, err)
			}
		})
	}
}

// A grant whose write fails is not answered, and stays held: another session cannot take its credit; asked again, it
// is stored before it is answered.
func TestAGrantWhoseWriteFailedStaysHeldUntilStored(t *testing.T) {
	f, _, now := authorizeFixture(t, 0.6, 10) // credit for one 60 s grant
	store := &cutStore{CreditStore: f.credit.Store, putCall: 1}
	f.credit.Store = store
	f.credit.writer = nil
	if _, err := f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now); !errors.Is(err, errCut) {
		t.Fatalf("write cut: %v, want %v", err, errCut)
	}
	other, err := f.credit.Grant(t.Context(), authorizeRequest("s2", 60), *now)
	if err != nil || other.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("another call while the first's write failed %+v (%v): its credit counted free", other, err)
	}
	r, err := f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now)
	if err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("asked again %+v (%v), want its 60 s", r, err)
	}
	if _, ok := store.CreditStore.(*fakeCreditStore).calls["s1"]; !ok || f.credit.writes().unstored("s1") {
		t.Fatal("answered again without being stored")
	}
}

// slowStore holds each call write until open is closed.
type slowStore struct {
	CreditStore
	open   chan struct{}
	mu     sync.Mutex
	stored map[string]int
	fail   int // writes still to fail, once open; -1 fails them all
}

func (s *slowStore) PutCall(ctx context.Context, c Call) error {
	<-s.open
	s.mu.Lock()
	if s.fail != 0 {
		if s.fail > 0 {
			s.fail--
		}
		s.mu.Unlock()
		return errors.New("write lost")
	}
	s.stored[c.CallID]++
	s.mu.Unlock()
	return s.CreditStore.PutCall(ctx, c)
}

// A grant asked again while its first write is still under way is answered only once that write, or a later one, is
// stored: a repeat (typically sent because the store is slow) never gets credit that is not stored.
func TestAGrantAskedAgainWhileItsWriteIsUnderWayWaitsForIt(t *testing.T) {
	f, _, now := authorizeFixture(t, 0.6, 10)
	store := &slowStore{CreditStore: f.credit.Store, open: make(chan struct{}), stored: map[string]int{}}
	f.credit.Store = store
	f.credit.writer = newCallWriter(store, nil)
	gaveUp, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := f.credit.Grant(gaveUp, authorizeRequest("s1", 60), *now); err == nil {
		t.Fatal("answered while its write is held")
	}
	answered := make(chan contract.GrantReply, 1)
	go func() {
		r, err := f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now)
		if err != nil {
			t.Error(err)
		}
		answered <- r
	}()
	select {
	case r := <-answered:
		t.Fatalf("asked again, answered %+v before its write was stored", r)
	case <-time.After(50 * time.Millisecond):
	}
	close(store.open)
	if r := <-answered; r.GrantedSeconds != 60 {
		t.Fatalf("asked again %+v, want its 60 s", r)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.stored["s1"] == 0 {
		t.Fatal("answered without being stored")
	}
}

// Reading the calls back waits for a grant decided and still being written: read before it is stored, the credit
// would forget a hold whose grant is then answered.
func TestReadingTheCallsBackWaitsForTheirWrites(t *testing.T) {
	f, _, now := authorizeFixture(t, 0.6, 10)
	store := &slowStore{CreditStore: f.credit.Store, open: make(chan struct{}), stored: map[string]int{}}
	f.credit.Store = store
	f.credit.writer = newCallWriter(store, nil)
	granted := make(chan contract.GrantReply, 1)
	go func() {
		r, err := f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now)
		if err != nil {
			t.Error(err)
		}
		granted <- r
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !f.credit.writes().unstored("s1") {
		if time.Now().After(deadline) {
			t.Fatal("the grant's write never started")
		}
		time.Sleep(time.Millisecond)
	}
	loaded := make(chan error, 1)
	go func() { loaded <- f.credit.Load(t.Context()) }()
	select {
	case err := <-loaded:
		t.Fatalf("read back (%v) while a decided grant was not stored", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(store.open)
	if err := <-loaded; err != nil {
		t.Fatal(err)
	}
	if r := <-granted; r.GrantedSeconds != 60 {
		t.Fatalf("granted %+v", r)
	}
	other, err := f.credit.Grant(t.Context(), authorizeRequest("s2", 60), *now)
	if err != nil || other.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("another call after reading back %+v (%v): the hold was forgotten", other, err)
	}
}

// Grants asked side by side, their writes grouped, take the credit once: credit for five 60 s grants among fifty
// calls gives five, each stored before it is answered.
func TestGroupedGrantsTakeTheCreditOnce(t *testing.T) {
	f, _, now := authorizeFixture(t, 3, 100)
	var mu sync.Mutex
	granted := 0
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			r, err := f.credit.Grant(t.Context(), authorizeRequest("s"+strconv.Itoa(i), 60), *now)
			if err != nil {
				t.Errorf("grant %d: %v", i, err)
				return
			}
			if r.Refused == "" {
				mu.Lock()
				granted += r.GrantedSeconds
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if granted != 300 {
		t.Fatalf("%d s granted, want 300", granted)
	}
}

// A session that took one of its plan's burst lines is a burst call: the line it took says so, whatever the count of
// the account's calls when it is stamped.
func TestASessionOnABurstLineIsABurstCall(t *testing.T) {
	f, _, now := authorizeFixture(t, 10, 1)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	lines := 1
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Concurrency: &lines, BurstLines: 1}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"s1", "s2"} {
		if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest(s, 60), *now); err != nil ||
			r.Refused != "" {
			t.Fatalf("authorize %s: %+v (%v)", s, r, err)
		}
	}
	if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s3", 60), *now); err != nil ||
		r.Refused != contract.RefusedLines {
		t.Fatalf("past the burst line: %+v (%v), want %s", r, err, contract.RefusedLines)
	}
	// s1 ends: the count alone would now call s2 within the plan; its line says burst
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "s1", EndedAt: *now, Tenant: "platform",
		Account: "a"}); err != nil {
		t.Fatal(err)
	}
	for s, want := range map[string]bool{"s1": false, "s2": true} {
		if past, err := f.credit.PastLines(t.Context(), ref, s, &lines); err != nil || past != want {
			t.Fatalf("%s past its lines: %v (%v), want %v", s, past, err, want)
		}
		// the line it took says burst even where the account sets no lines of its own (a parent's were full)
		if past, err := f.credit.PastLines(t.Context(), ref, s, nil); err != nil || past != want {
			t.Fatalf("%s past its lines with no lines of its own: %v (%v), want %v", s, past, err, want)
		}
	}
}

// A grant asked again while its first write is under way and then fails is answered only once its own write is
// stored; when every write fails it gets the error, never a grant.
func TestAGrantAskedAgainAfterItsWriteFailedIsAnsweredOnlyOnceStored(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail int
		want int // seconds; 0: an error
	}{{"the first write fails", 1, 60}, {"every write fails", -1, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			f, _, now := authorizeFixture(t, 0.6, 10)
			store := &slowStore{CreditStore: f.credit.Store, open: make(chan struct{}), stored: map[string]int{},
				fail: tc.fail}
			f.credit.Store = store
			f.credit.writer = newCallWriter(store, nil)
			first := make(chan error, 1)
			go func() {
				_, err := f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now)
				first <- err
			}()
			for !f.credit.writes().unstored("s1") {
				time.Sleep(time.Millisecond)
			}
			again := make(chan error, 1)
			var reply contract.GrantReply
			go func() {
				var err error
				reply, err = f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now)
				again <- err
			}()
			time.Sleep(20 * time.Millisecond)
			close(store.open)
			if err := <-first; err == nil {
				t.Fatal("the first ask answered though its write failed")
			}
			err := <-again
			switch {
			case tc.want == 0 && (err == nil || reply.GrantedSeconds != 0):
				t.Fatalf("asked again: %+v (%v), want the error", reply, err)
			case tc.want != 0 && (err != nil || reply.GrantedSeconds != tc.want):
				t.Fatalf("asked again: %+v (%v), want %d s", reply, err, tc.want)
			}
			store.mu.Lock()
			defer store.mu.Unlock()
			if tc.want != 0 && store.stored["s1"] == 0 {
				t.Fatal("answered without being stored")
			}
		})
	}
}

// The line claimed says whether a call is a burst call; holding its lines again keeps what the first claim said.
func TestHoldingLinesKeepsTheFirstClaimsBurst(t *testing.T) {
	f, _, now := authorizeFixture(t, 0.6, 10)
	if _, err := f.credit.Grant(t.Context(), authorizeRequest("s1", 60), *now); err != nil {
		t.Fatal(err)
	}
	ref := contract.AccountRef{Tenant: authorizeRequest("s1", 60).Tenant, Account: authorizeRequest("s1", 60).Account}
	chain := []contract.AccountRef{ref}
	for _, burst := range []bool{true, false} {
		if err := f.credit.holdLines(t.Context(), ref, "s1", chain, now.Add(time.Duration(len(chain))*time.Minute),
			burst); err != nil {
			t.Fatal(err)
		}
		chain = append(chain, ref) // other lines: written again
	}
	f.credit.mu.Lock()
	defer f.credit.mu.Unlock()
	if c := f.credit.accounts[ref].calls["s1"]; !c.Burst {
		t.Fatalf("call %+v, want the first claim's burst", c)
	}
}

// Calls read back are what is stored: none is still taken to be behind a failed write.
func TestReadingTheCallsBackForgetsFailedWrites(t *testing.T) {
	w := newCallWriter(newFakeCreditStore(), nil)
	w.failed["c1"] = true
	w.stored()
	if w.unstored("c1") {
		t.Fatal("still unstored once read back")
	}
}

// The authorization is decided in the write that stores its grant: when that write fails the authorization stays
// pending and nothing is answered; asked again it is decided, with the same answer, and kept for the replay window.
func TestAnAuthorizationIsDecidedOnlyWithItsGrantStored(t *testing.T) {
	f, _, now := authorizeFixture(t, 10, 2)
	store := f.credit.Store.(*fakeCreditStore)
	store.failPuts = 1
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now); err == nil {
		t.Fatalf("answered %+v though its write failed", r)
	}
	kept, _, _ := store.BeginAuthorization(t.Context(), ref, "s1", 0, Authorization{}, 0)
	if kept == nil || kept.State != authorizationPending {
		t.Fatalf("authorization %+v, want pending", kept)
	}
	r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now)
	if err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("asked again %+v (%v), want its 60 s", r, err)
	}
	kept, _, _ = store.BeginAuthorization(t.Context(), ref, "s1", 0, Authorization{}, 0)
	if kept == nil || kept.State != authorizationAuthorized || kept.Reply.GrantedSeconds != 60 ||
		!kept.Reply.SetupUntil.Equal(r.SetupUntil) {
		t.Fatalf("authorization %+v, want authorized as answered", kept)
	}
	if _, ok := store.calls["s1"]; !ok {
		t.Fatal("decided without its call stored")
	}
}

// A decision read before the call was let go (Authorize reads it as it begins) is read again when the credit let a
// call go since: a call let go in between keeps the answer it got, it is not granted again.
func TestADecisionReadBeforeACallWasLetGoIsReadAgain(t *testing.T) {
	f, _, now := authorizeFixture(t, 10, 2)
	store := f.credit.Store.(*fakeCreditStore)
	req := authorizeRequest("s1", 60)
	hash, err := grantHash(req)
	if err != nil {
		t.Fatal(err)
	}
	kept := contract.GrantReply{V: contract.Version, GrantedSeconds: 42}
	if store.decided == nil {
		store.decided = map[string]Decision{}
	}
	store.decided["platform:a:s1/0"] = Decision{Hash: hash, Reply: kept}
	mark := f.credit.lettingGo(contract.AccountRef{Tenant: "platform", Account: "a"}) // as the decision was read
	f.credit.mu.Lock()
	f.credit.letCallGo(contract.AccountRef{Tenant: "platform", Account: "a"}) // let go after the decision was read
	f.credit.mu.Unlock()
	got, err := f.credit.grant(t.Context(), req, *now, grantOpts{decidedRead: true, letGo: mark})
	if err != nil || got.GrantedSeconds != 42 {
		t.Fatalf("grant %+v (%v), want the kept answer", got, err)
	}
}

// A later grant of a call holding lines keeps whether its first claim was a burst line.
func TestALaterGrantKeepsTheFirstClaimsBurst(t *testing.T) {
	f, _, now := authorizeFixture(t, 10, 2)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	burst, notBurst := true, false
	opts := func(b *bool) grantOpts {
		return grantOpts{lines: []contract.AccountRef{ref}, linesUntil: now.Add(time.Minute), burst: b}
	}
	if _, err := f.credit.grant(t.Context(), authorizeRequest("s1", 60), *now, opts(&burst)); err != nil {
		t.Fatal(err)
	}
	next := authorizeRequest("s1", 60)
	next.Seq = 1
	if _, err := f.credit.grant(t.Context(), next, *now, opts(&notBurst)); err != nil {
		t.Fatal(err)
	}
	f.credit.mu.Lock()
	defer f.credit.mu.Unlock()
	if c := f.credit.accounts[ref].calls["s1"]; !c.Burst {
		t.Fatalf("call %+v, want the first claim's burst", c)
	}
}

// A decision read before stands when only another account let a call go, and is read again once the credit loaded:
// one account's calls ending never sends every other account's grants back to Redis.
func TestADecisionReadStandsWhileItsAccountLetsNoCallGo(t *testing.T) {
	f, _, now := authorizeFixture(t, 10, 2)
	store := f.credit.Store.(*fakeCreditStore)
	req := authorizeRequest("s1", 60)
	hash, err := grantHash(req)
	if err != nil {
		t.Fatal(err)
	}
	if store.decided == nil {
		store.decided = map[string]Decision{}
	}
	// kept in Redis but read as nothing: only a read again finds it
	store.decided["platform:a:s1/0"] = Decision{Hash: hash, Reply: contract.GrantReply{V: contract.Version,
		GrantedSeconds: 42}}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	mark := f.credit.lettingGo(ref)
	f.credit.mu.Lock()
	f.credit.letCallGo(contract.AccountRef{Tenant: "platform", Account: "other"})
	f.credit.mu.Unlock()
	got, err := f.credit.grant(t.Context(), req, *now, grantOpts{decidedRead: true, letGo: mark})
	if err != nil || got.GrantedSeconds == 42 {
		t.Fatalf("grant %+v (%v), want decided from the read made, not read again", got, err)
	}
	if f.credit.lettingGo(ref) != mark {
		t.Fatal("the account's mark moved with another account's call")
	}
	if err := f.credit.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.credit.lettingGo(ref) == mark {
		t.Fatal("a load keeps the mark: a decision read before it would stand")
	}
}
