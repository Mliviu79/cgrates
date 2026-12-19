// Command throughputload drives the billing holder throughput benchmark: stream setup, price answers, accounts, calls
// (call.answered, 22 usage lines, call.ended) and a watch of the applied position.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
)

const card = "card-bench-1"

type row struct{ Dimension, Unit, UnitPrice string }

var sheets = map[string][]row{
	"gpt-4o-mini":       {{"call_seconds", "60", "0.02"}, {"text_in", "1000000", "0.3"}, {"text_out", "1000000", "1.2"}},
	"nova-3":            {{"call_seconds", "60", "0.01"}, {"seconds", "60", "0.0043"}},
	"eleven_flash_v2_5": {{"call_seconds", "60", "0.01"}, {"characters", "1000", "0.15"}},
	"platform":          {{"call_seconds", "60", "0.05"}, {"recording_seconds", "60", "0.002"}},
	"outbound":          {{"seconds", "60", "0.01"}},
}

func main() {
	mode := os.Args[1]
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	url := fs.String("nats", "nats://127.0.0.1:24222", "")
	accounts := fs.Int("accounts", 1000, "")
	calls := fs.Int("calls", 1000, "")
	start := fs.Int("start", 0, "first call number")
	turns := fs.Int("turns", 6, "")
	method := fs.String("method", "minute", "")
	redisAddr := fs.String("redis", "127.0.0.1:26379", "")
	tenantFlag := fs.String("tenant", "t-bench", "")
	accBase := fs.Int("accbase", 0, "first account number")
	prefix := fs.String("prefix", "billing_holder:", "holder Redis key prefix")
	backlog := fs.Int("backlog", 0, "grants: messages queued before each grant")
	same := fs.Bool("same", false, "grants: the backlog is on the grant's account")
	samples := fs.Int("samples", 10, "grants: grants asked")
	models := fs.Int("models", 1, "firstgrants: models of each call")
	cold := fs.Bool("cold", false, "firstgrants: each call on models no call had before, so no price is kept for them")
	unpricedRecording := fs.Bool("unpriced-recording", false, "prices: answer no price for recording_seconds, so each call has an unpriced line")
	parent := fs.Bool("parent", false, "accounts and calls: every account is a child of acc-parent, charged at the wholesale card too")
	engineJSON := fs.String("engine-json", "127.0.0.1:32012", "debits: the engine's JSON-RPC address")
	workers := fs.Int("workers", 16, "debits: clients side by side")
	n := fs.Int("n", 50000, "debits: amount debits made")
	separate := fs.Bool("separate", false, "debits: with -parent the parent is charged by its own debit, not a leg of the child's")
	checkpoint := fs.Duration("checkpoint", 0, "debits: call APIerSv1.MoneyCheckpoint this often (the engine defers money writes); 0: never")
	listen := fs.String("listen", "127.0.0.1:32014", "record: where the holder calls the engine")
	fixtures := fs.String("fixtures", "engine-calls.jsonl", "record and replay: the engine calls, one per line")
	fs.Parse(os.Args[2:])
	tenant := *tenantFlag
	if mode == "debits" { // straight to the engine: no NATS
		// the strict accounting ceiling: amount debits straight to the engine (APIerSv1.DebitAmount over JSON-RPC),
		// no holder, from -workers clients over -accounts accounts made here with a balance each; with -parent each
		// debit also takes the same amount from one parent account (a leg)
		debits(*engineJSON, tenant, *accounts, *workers, *n, *parent, *separate, *checkpoint)
		return
	}
	if mode == "replay" { // straight to the engine: no NATS
		replay(*engineJSON, *fixtures, *workers)
		return
	}
	nc, err := nats.Connect(*url)
	must(err)
	defer nc.Close()
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(8192))
	must(err)
	ctx := context.Background()
	switch mode {
	case "setup":
		for _, s := range []jetstream.StreamConfig{{Name: "BILLING", Subjects: []string{"billing.in.>"}, Storage: jetstream.FileStorage},
			// each message's outcome: its charges and its rated records for the writer
			{Name: "BILLING_OUT", Subjects: []string{"billing.out.>"}, Storage: jetstream.FileStorage}} {
			_, err := js.CreateOrUpdateStream(ctx, s)
			must(err)
		}
		_, err = js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_holder", TTL: 15 * time.Second})
		must(err)
		_, err = js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle"})
		must(err)
		fmt.Println("setup done")
	case "prices":
		answer := func(req map[string]any) map[string]any {
			rows := []map[string]string{}
			model := fmt.Sprint(req["model"])
			if _, ok := sheets[model]; !ok && strings.HasPrefix(model, "model-") { // firstgrants' models
				rows = append(rows, map[string]string{"dimension": "call_seconds", "unit": "60", "unit_price": "0.01"})
			}
			for _, r := range sheets[model] {
				if *unpricedRecording && r.Dimension == "recording_seconds" {
					continue
				}
				rows = append(rows, map[string]string{"dimension": r.Dimension, "unit": r.Unit, "unit_price": r.UnitPrice})
			}
			req["prices"], req["costs"] = rows, []any{}
			return req
		}
		_, err := nc.Subscribe("billing.prices.sheet", func(m *nats.Msg) {
			var req map[string]any
			json.Unmarshal(m.Data, &req)
			b, _ := json.Marshal(answer(req))
			m.Respond(b)
		})
		must(err)
		// several models of a call in one request (billing.prices.sheets), each answered as alone
		_, err = nc.Subscribe("billing.prices.sheets", func(m *nats.Msg) {
			var req struct {
				V           int              `json:"v"`
				Tenant      string           `json:"tenant"`
				CardVersion string           `json:"card_version"`
				At          string           `json:"at"`
				Models      []map[string]any `json:"models"`
			}
			json.Unmarshal(m.Data, &req)
			out := []map[string]any{}
			for _, md := range req.Models {
				one := map[string]any{"v": req.V, "tenant": req.Tenant, "card_version": req.CardVersion, "at": req.At,
					"model": md["model"]}
				if p, ok := md["provider"]; ok {
					one["provider"] = p
				}
				out = append(out, answer(one))
			}
			b, _ := json.Marshal(map[string]any{"v": 1, "sheets": out})
			m.Respond(b)
		})
		must(err)
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt)
		<-sig
	case "accounts":
		var parentRef map[string]string
		if *parent {
			send(js, "billing.in.account", map[string]any{"v": 1, "tenant": tenant, "account": "acc-parent",
				"status": "active", "budgets": []any{}, "billing_method": *method, "card_version": card})
			send(js, "billing.in.credit", map[string]any{"v": 1, "credit_id": "tu-acc-parent", "tenant": tenant,
				"account": "acc-parent", "amount": "100000000", "source": "topup"})
			parentRef = map[string]string{"tenant": tenant, "account": "acc-parent"}
		}
		for i := range *accounts {
			acc := fmt.Sprintf("acc-%05d", *accBase+i)
			m := map[string]any{"v": 1, "tenant": tenant, "account": acc, "status": "active",
				"budgets": []any{}, "billing_method": *method, "card_version": card}
			if parentRef != nil {
				m["parent"] = parentRef
			}
			send(js, "billing.in.account", m)
			send(js, "billing.in.credit", map[string]any{"v": 1, "credit_id": "tu-" + acc, "tenant": tenant, "account": acc,
				"amount": "100000", "source": "topup"})
		}
		wait(js)
		// measured runs start only once the holder applied every account (its lines set, its credit read): a run
		// started earlier measures setup traffic and refuses claims of accounts not set yet
		s, err := js.Stream(ctx, "BILLING")
		must(err)
		info, err := s.Info(ctx)
		must(err)
		rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, DB: 10})
		began := time.Now()
		for {
			if p, _ := rdb.Get(ctx, *prefix+"position").Uint64(); p >= info.State.LastSeq {
				break
			}
			if time.Since(began) > 10*time.Minute {
				panic("the holder did not apply the accounts in 10 minutes")
			}
			time.Sleep(100 * time.Millisecond)
		}
		fmt.Printf("accounts applied (position %d) in %s\n", info.State.LastSeq, time.Since(began).Round(time.Millisecond))
	case "calls":
		var cs []call
		for n := *start; n < *start+*calls; n++ {
			cs = append(cs, call{fmt.Sprintf("call-%07d", n), fmt.Sprintf("acc-%05d", *accBase+n%*accounts)})
		}
		msgs := publishCalls(js, tenant, cs, *turns, *parent)
		s, _ := js.Stream(ctx, "BILLING")
		info, _ := s.Info(ctx)
		fmt.Printf("published %d msgs (%d calls), last seq %d\n", msgs, len(cs), info.State.LastSeq)
	case "grants":
		// grant latency with a backlog (doc 36 B1): each sample publishes -backlog messages (whole calls of 24) on
		// the grant's account (-same) or spread over the other accounts, then asks for one grant on acc-00000 and
		// waits for the backlog to apply before the next sample
		rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, DB: 10})
		var lat []time.Duration
		var queued []int // messages not applied yet when each grant was asked
		answers := map[string]int{}
		n := *start
		for sample := range *samples {
			var cs []call
			for range *backlog / 24 {
				acc := fmt.Sprintf("acc-%05d", 1+n%(*accounts-1))
				if *same {
					acc = "acc-00000"
				}
				cs = append(cs, call{fmt.Sprintf("call-%07d", n), acc})
				n++
			}
			publishCalls(js, tenant, cs, *turns, false)
			s, _ := js.Stream(ctx, "BILLING")
			info, _ := s.Info(ctx)
			req, _ := json.Marshal(map[string]any{"v": 1, "call_id": fmt.Sprintf("grant-%07d-%d", *start, sample),
				"seq": 0, "tenant": tenant, "account": "acc-00000", "card_version": card, "rate": "0.0015",
				"want_seconds": 60})
			applied, _ := rdb.Get(ctx, *prefix+"position").Uint64()
			queued = append(queued, int(info.State.LastSeq-min(applied, info.State.LastSeq)))
			t := time.Now()
			m, err := nc.Request("billing.grant", req, 10*time.Second)
			d := time.Since(t)
			answer := "no answer"
			if err == nil {
				var r struct {
					Granted int    `json:"granted_seconds"`
					Refused string `json:"refused"`
				}
				json.Unmarshal(m.Data, &r)
				answer = "granted"
				if r.Refused != "" {
					answer = "refused " + r.Refused
				}
			}
			answers[answer]++
			lat = append(lat, d)
			for { // the backlog applied
				p, _ := rdb.Get(ctx, *prefix+"position").Uint64()
				if p >= info.State.LastSeq {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
		}
		slices.Sort(lat)
		q := func(f float64) time.Duration { return lat[min(len(lat)-1, int(f*float64(len(lat))))] }
		slices.Sort(queued)
		fmt.Printf("backlog %d same=%v samples %d: queued at the grant p50 %d; latency p50 %s p99 %s max %s; %v\n",
			*backlog, *same, len(lat), queued[len(queued)/2], q(0.5).Round(time.Millisecond), q(0.99).Round(time.Millisecond),
			lat[len(lat)-1].Round(time.Millisecond), answers)
	case "firstgrants":
		// latency of a call's first grant, which prices the call (its models' sheets asked of the prices answerer at once),
		// and of its second grant, answered at the rate the first one held: -samples calls on acc-00000 with -models
		// models each, the same models for every call as a platform's calls share theirs
		var ms []string
		for i := range *models {
			ms = append(ms, fmt.Sprintf("model-%02d", i))
		}
		var first, second []time.Duration
		answers := map[string]int{}
		ask := func(callID string, seq int) time.Duration {
			req, _ := json.Marshal(map[string]any{"v": 1, "call_id": callID, "seq": seq, "tenant": tenant,
				"account": "acc-00000", "models": ms, "want_seconds": 60})
			t := time.Now()
			m, err := nc.Request("billing.grant", req, 10*time.Second)
			d := time.Since(t)
			answer := "no answer"
			if err == nil {
				var r struct {
					Refused string `json:"refused"`
				}
				json.Unmarshal(m.Data, &r)
				answer = "granted"
				if r.Refused != "" {
					answer = "refused " + r.Refused
				}
			}
			answers[answer]++
			return d
		}
		for sample := range *samples {
			callID := fmt.Sprintf("first-%07d-%d", *start, sample)
			if *cold {
				for i := range ms {
					ms[i] = fmt.Sprintf("model-%07d-%d-%02d", *start, sample, i)
				}
			}
			first = append(first, ask(callID, 0))
			second = append(second, ask(callID, 1))
		}
		q := func(lat []time.Duration, f float64) time.Duration {
			slices.Sort(lat)
			return lat[min(len(lat)-1, int(f*float64(len(lat))))].Round(10 * time.Microsecond)
		}
		fmt.Printf("models %d samples %d: first grant p50 %s p99 %s; second grant p50 %s p99 %s; %v\n", *models,
			len(first), q(first, 0.5), q(first, 0.99), q(second, 0.5), q(second, 0.99), answers)
	case "authorize":
		// latency of a session's Authorize (a line of its account and of each parent, then its first grant), each
		// session on its own account of -accounts, from -workers clients side by side; -samples sessions in all.
		// With -parent every account is within acc-parent, so every claim also takes one of the parent's lines.
		ms := []string{"model-00"}
		var mu sync.Mutex
		var lat []time.Duration
		answers := map[string]int{}
		next := make(chan int)
		go func() {
			for i := range *samples {
				next <- i
			}
			close(next)
		}()
		var wg sync.WaitGroup
		began := time.Now()
		for range *workers {
			wg.Go(func() {
				for i := range next {
					req, _ := json.Marshal(map[string]any{"v": 1, "call_id": fmt.Sprintf("authz-%07d-%d", *start, i),
						"seq": 0, "tenant": tenant, "account": fmt.Sprintf("acc-%05d", *accBase+i%*accounts),
						"models": ms, "want_seconds": 60})
					t := time.Now()
					m, err := nc.Request("billing.authorize", req, 10*time.Second)
					d := time.Since(t)
					answer := "no answer"
					if err == nil {
						var r struct {
							Refused string `json:"refused"`
						}
						json.Unmarshal(m.Data, &r)
						answer = "allowed"
						if r.Refused != "" {
							answer = "refused " + r.Refused
						}
					}
					mu.Lock()
					lat = append(lat, d)
					answers[answer]++
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		took := time.Since(began)
		slices.Sort(lat)
		q := func(f float64) time.Duration {
			return lat[min(len(lat)-1, int(f*float64(len(lat))))].Round(10 * time.Microsecond)
		}
		fmt.Printf("authorize parent=%v workers %d samples %d: %.0f/s; latency p50 %s p90 %s p99 %s; %v\n", *parent,
			*workers, len(lat), float64(len(lat))/took.Seconds(), q(0.5), q(0.9), q(0.99), answers)
	case "record":
		// passes the holder's engine calls (JSON-RPC) through to the engine, writing each to -fixtures
		record(*listen, *engineJSON, *fixtures)
	case "rtt":
		// round-trip time of PING to Redis, 2,000 in a row
		rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, DB: 10})
		must(rdb.Ping(ctx).Err())
		t := time.Now()
		for range 2000 {
			must(rdb.Ping(ctx).Err())
		}
		fmt.Printf("redis PING round trip %.3f ms\n", time.Since(t).Seconds()*1000/2000)
	case "watch":
		// print applied position rate every 5s until position >= target, which is checked every 100 ms so the run's
		// time is not rounded up to the print interval
		target, _ := strconv.ParseUint(fs.Arg(0), 10, 64)
		rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, DB: 10})
		get := func() uint64 { v, _ := rdb.Get(ctx, *prefix+"position").Uint64(); return v }
		first, t := get(), time.Now()
		prev, pt := first, t
		for {
			time.Sleep(100 * time.Millisecond)
			p, now := get(), time.Now()
			if now.Sub(pt) >= 5*time.Second {
				fmt.Printf("%s pos %d  %.1f msg/s (5s)\n", now.Format("15:04:05"), p, float64(p-prev)/now.Sub(pt).Seconds())
				prev, pt = p, now
			}
			if p >= target {
				fmt.Printf("DONE %d msgs in %s = %.1f msg/s\n", p-first, now.Sub(t).Round(time.Millisecond), float64(p-first)/now.Sub(t).Seconds())
				return
			}
		}
	}
}

type call struct{ id, acc string }

// publishCalls publishes each call's answer, its turns' lines and its closing lines and end, interleaved like
// concurrent calls, and returns how many messages it sent once all are stored.
// With parent, each call is charged at the wholesale card to the accounts' parent too.
func publishCalls(js jetstream.JetStream, tenant string, cs []call, turns int, parent bool) int {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	msgs := 0
	for _, c := range cs {
		m := map[string]any{"v": 1, "call_id": c.id, "tenant": tenant, "account": c.acc,
			"card_version": card, "rate": "0.0015", "models": []string{"platform", "gpt-4o-mini", "nova-3", "eleven_flash_v2_5"},
			"answered_at": t0}
		if parent {
			m["wholesale_card_version"] = card
		}
		send(js, "billing.in.call.answered", m)
		msgs++
	}
	line := func(c call, id, role, prov, model, dim, count string) {
		send(js, "billing.in.usage", map[string]any{"v": 1, "line_id": c.id + "/" + id, "call_id": c.id, "tenant": tenant,
			"account": c.acc, "occurred_at": t0.Add(30 * time.Second), "role": role, "provider": prov, "model": model,
			"dimension": dim, "count": count, "key_owner": "seller"})
		msgs++
	}
	for t := range turns {
		for _, c := range cs {
			ts := strconv.Itoa(t)
			line(c, "llm/text_in/"+ts, "llm", "openai", "gpt-4o-mini", "text_in", "1250")
			line(c, "llm/text_out/"+ts, "llm", "openai", "gpt-4o-mini", "text_out", "180")
			line(c, "tts/characters/"+ts, "tts", "elevenlabs", "eleven_flash_v2_5", "characters", "312")
		}
	}
	for _, c := range cs {
		line(c, "stt/seconds", "stt", "deepgram", "nova-3", "seconds", "67.4")
		line(c, "telephony/seconds", "base", "sip", "outbound", "seconds", "67.4")
		line(c, "call_seconds", "base", "platform", "platform", "call_seconds", "67.42")
		line(c, "recording_seconds", "base", "platform", "platform", "recording_seconds", "67.42")
		send(js, "billing.in.call.ended", map[string]any{"v": 1, "call_id": c.id, "ended_at": t0.Add(70 * time.Second),
			"answered": true, "tenant": tenant, "account": c.acc})
		msgs++
	}
	wait(js)
	return msgs
}

func send(js jetstream.JetStream, subj string, v any) {
	b, err := json.Marshal(v)
	must(err)
	for {
		_, err = js.PublishAsync(subj, b)
		if !errors.Is(err, jetstream.ErrTooManyStalledMsgs) {
			must(err)
			return
		}
		wait(js) // a stream that syncs every write acknowledges slower than this publishes
	}
}

func wait(js jetstream.JetStream) {
	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(5 * time.Minute):
		panic("acks timed out")
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
