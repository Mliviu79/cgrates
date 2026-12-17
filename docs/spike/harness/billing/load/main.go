// Command billload drives the billing holder crash test: it publishes the load to the BILLING stream and writes the
// expected balances, reads the holder's applied position from Redis, and checks every balance in the engine.
//
//	billload publish -accounts 1000 -lines 50000 -repeat 0.05 -out run/expected.json
//	billload pos                       print the applied position, or "down"
//	billload watch -out run/position.log   append "unix-ms position" every 500 ms until killed
//	billload check -in run/expected.json
//	billload lost FROM-TO...         cost of the usage lines only inside the given stream ranges
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	tenant = "t-load"
	card   = "card-load-1"
	topUp  = "1000.00"
)

// row is one price card row; a counted unit costs price/unit.
type row struct{ dimension, model, unit, price string }

var rows = []row{
	{"text_in", "gpt-4o-mini", "1000000", "0.30"},
	{"characters", "eleven_flash_v2_5", "1000", "0.15"},
	{"seconds", "outbound", "60", "0.024"},
}

var maxCount = []int{5000, 2000, 600}

type expected struct {
	Tenant   string            `json:"tenant"`
	Lines    int               `json:"lines"`
	Repeats  int               `json:"repeats"`
	LastSeq  uint64            `json:"last_seq"`
	Balances map[string]string `json:"balances"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: billload publish|prices|pos|watch|check|lost [flags]")
		os.Exit(2)
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	natsURL := fs.String("nats", "nats://127.0.0.1:14222", "")
	redisAddr := fs.String("redis", "127.0.0.1:16379", "")
	engineURL := fs.String("engine", "http://127.0.0.1:22080/jsonrpc", "")
	accounts := fs.Int("accounts", 1000, "")
	lines := fs.Int("lines", 50000, "")
	repeat := fs.Float64("repeat", 0.05, "share of lines published a second time, unchanged")
	out := fs.String("out", "", "")
	in := fs.String("in", "run/expected.json", "")
	seed := fs.Uint64("seed", 1, "")
	_ = fs.Parse(os.Args[2:])
	var err error
	switch os.Args[1] {
	case "publish":
		err = publish(*natsURL, *accounts, *lines, *repeat, *seed, *out)
	case "prices":
		err = prices(*natsURL)
	case "pos":
		var p string
		if p, err = position(*redisAddr); err == nil {
			fmt.Println(p)
		} else {
			fmt.Println("down")
			err = nil
		}
	case "watch":
		err = watch(*redisAddr, *out)
	case "check":
		err = check(*natsURL, *engineURL, *in)
	case "lost":
		err = lost(*natsURL, fs.Args())
	default:
		err = fmt.Errorf("unknown mode %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// prices answers the holder's price requests (billing.prices.sheet) with the card's rows of the asked model, as the
// system of record does, until interrupted.
func prices(url string) error {
	nc, err := nats.Connect(url)
	if err != nil {
		return err
	}
	defer nc.Close()
	answer := func(req map[string]any) map[string]any {
		sheet := []map[string]string{}
		for _, r := range rows {
			if r.model == req["model"] {
				sheet = append(sheet, map[string]string{"dimension": r.dimension, "unit": r.unit, "unit_price": r.price})
			}
		}
		req["prices"], req["costs"] = sheet, []any{}
		return req
	}
	sub, err := nc.Subscribe("billing.prices.sheet", func(m *nats.Msg) {
		var req map[string]any
		if err := json.Unmarshal(m.Data, &req); err != nil {
			fmt.Fprintln(os.Stderr, "price request:", err)
			return
		}
		b, _ := json.Marshal(answer(req))
		if err := m.Respond(b); err != nil {
			fmt.Fprintln(os.Stderr, "answer price request:", err)
		}
	})
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	// several models of a call in one request (billing.prices.sheets), each answered as alone
	many, err := nc.Subscribe("billing.prices.sheets", func(m *nats.Msg) {
		var req struct {
			V           int              `json:"v"`
			Tenant      string           `json:"tenant"`
			CardVersion string           `json:"card_version"`
			At          string           `json:"at"`
			Models      []map[string]any `json:"models"`
		}
		if err := json.Unmarshal(m.Data, &req); err != nil {
			fmt.Fprintln(os.Stderr, "prices request:", err)
			return
		}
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
		if err := m.Respond(b); err != nil {
			fmt.Fprintln(os.Stderr, "answer prices request:", err)
		}
	})
	if err != nil {
		return err
	}
	defer many.Unsubscribe()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	return nil
}

func rat(s string) *big.Rat { r, _ := new(big.Rat).SetString(s); return r }

// micros rounds a positive amount to six decimals, half up, as the holder rounds a line's running total.
func micros(r *big.Rat) *big.Rat {
	n := new(big.Int).Mul(r.Num(), big.NewInt(1_000_000))
	q, m := n.QuoRem(n, r.Denom(), new(big.Int))
	if m.Lsh(m, 1).Cmp(r.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	return new(big.Rat).SetFrac(q, big.NewInt(1_000_000))
}

func publish(url string, accounts, lines int, repeat float64, seed uint64, out string) error {
	nc, err := nats.Connect(url)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(4096))
	if err != nil {
		return err
	}
	ctx := context.Background()
	send := func(subject string, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = js.PublishAsync(subject, b)
		return err
	}
	bal := make(map[string]*big.Rat, accounts)
	for i := range accounts {
		acc := fmt.Sprintf("acc-%04d", i)
		// per usage: each usage line takes money, which the check counts
		if err := send("billing.in.account", map[string]any{"v": 1, "tenant": tenant, "account": acc, "currency": "EUR",
			"status": "active", "budgets": []any{},
			"billing_method": "usage"}); err != nil {
			return err
		}
		if err := send("billing.in.credit", map[string]any{"v": 1, "credit_id": "tu-" + acc, "tenant": tenant, "account": acc,
			"amount": topUp, "currency": "EUR", "source": "topup"}); err != nil {
			return err
		}
		bal[acc] = rat(topUp)
	}
	rng := rand.New(rand.NewPCG(seed, seed+1))
	var held [][]byte
	repeats := 0
	start := time.Now()
	for n := range lines {
		acc := fmt.Sprintf("acc-%04d", rng.IntN(accounts))
		k := rng.IntN(len(rows))
		r := rows[k]
		count := 1 + rng.IntN(maxCount[k])
		call := fmt.Sprintf("call-%06d", n)
		b, err := json.Marshal(map[string]any{"v": 1, "line_id": call + "/" + r.dimension, "tenant": tenant,
			"account": acc, "org_id": "org-" + acc, "occurred_at": "2026-12-05T10:00:00Z", "role": "load",
			"provider": "load", "model": r.model, "dimension": r.dimension, "count": strconv.Itoa(count),
			"key_owner": "seller", "card_version": card})
		if err != nil {
			return err
		}
		if _, err := js.PublishAsync("billing.in.usage", b); err != nil {
			return err
		}
		// each line is a call of its own: it takes its price rounded once to the holder's six decimals
		cost := micros(new(big.Rat).Mul(new(big.Rat).SetInt64(int64(count)), new(big.Rat).Quo(rat(r.price), rat(r.unit))))
		bal[acc].Sub(bal[acc], cost)
		if rng.Float64() < repeat {
			held = append(held, b)
		}
		if len(held) > 0 && rng.IntN(20) == 0 { // send a held line again, some lines later
			i := rng.IntN(len(held))
			if _, err := js.PublishAsync("billing.in.usage", held[i]); err != nil {
				return err
			}
			held = append(held[:i], held[i+1:]...)
			repeats++
		}
	}
	for _, b := range held {
		if _, err := js.PublishAsync("billing.in.usage", b); err != nil {
			return err
		}
		repeats++
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(2 * time.Minute):
		return fmt.Errorf("publish acks timed out")
	}
	s, err := js.Stream(ctx, "BILLING")
	if err != nil {
		return err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return err
	}
	e := expected{Tenant: tenant, Lines: lines, Repeats: repeats, LastSeq: info.State.LastSeq, Balances: map[string]string{}}
	for acc, b := range bal {
		e.Balances[acc] = b.FloatString(9)
	}
	fmt.Printf("published %d accounts, %d top-ups, %d lines and %d repeats in %s; stream last seq %d\n",
		accounts, accounts, lines, repeats, time.Since(start).Round(time.Millisecond), info.State.LastSeq)
	f, err := os.Create(out)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewEncoder(f).Encode(e)
}

// redisCmd sends commands in RESP and returns the last reply line.
func redisCmd(addr string, cmds ...[]string) (string, error) {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return "", err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	var b bytes.Buffer
	for _, cmd := range cmds {
		fmt.Fprintf(&b, "*%d\r\n", len(cmd))
		for _, a := range cmd {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
		}
	}
	if _, err := c.Write(b.Bytes()); err != nil {
		return "", err
	}
	rd := bufio.NewReader(c)
	var last string
	for range cmds {
		l, err := rd.ReadString('\n')
		if err != nil {
			return "", err
		}
		l = strings.TrimRight(l, "\r\n")
		switch l[0] {
		case '-':
			return "", fmt.Errorf("redis: %s", l[1:])
		case '$':
			n, _ := strconv.Atoi(l[1:])
			if n < 0 {
				last = "0"
				continue
			}
			v := make([]byte, n+2)
			if _, err := readFull(rd, v); err != nil {
				return "", err
			}
			last = string(v[:n])
		default:
			last = l[1:]
		}
	}
	return last, nil
}

func readFull(r *bufio.Reader, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		m, err := r.Read(b[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func position(addr string) (string, error) {
	return redisCmd(addr, []string{"SELECT", "11"}, []string{"GET", "billing_holder:position"})
}

func watch(addr, out string) error {
	f, err := os.OpenFile(out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		p, err := position(addr)
		if err != nil {
			p = "down"
		}
		fmt.Fprintf(f, "%d %s\n", time.Now().UnixMilli(), p)
		time.Sleep(500 * time.Millisecond)
	}
}

func check(natsURL, engineURL, in string) error {
	raw, err := os.ReadFile(in)
	if err != nil {
		return err
	}
	var e expected
	if err := json.Unmarshal(raw, &e); err != nil {
		return err
	}
	exact, wrong := 0, 0
	over, under := new(big.Rat), new(big.Rat)
	var samples []string
	for acc, want := range e.Balances {
		body, _ := json.Marshal(map[string]any{"id": 1, "method": "APIerSv2.GetAccount",
			"params": []any{map[string]string{"Tenant": e.Tenant, "Account": acc}}})
		resp, err := http.Post(engineURL, "application/json", bytes.NewReader(body))
		if err != nil {
			return err
		}
		var r struct {
			Result *struct {
				BalanceMap map[string][]struct{ Value float64 }
			}
			Error any
		}
		err = json.NewDecoder(resp.Body).Decode(&r)
		resp.Body.Close()
		if err != nil || r.Error != nil || r.Result == nil {
			return fmt.Errorf("account %s: %v %v", acc, err, r.Error)
		}
		got := new(big.Rat)
		for _, b := range r.Result.BalanceMap["*monetary"] {
			got.Add(got, rat(strconv.FormatFloat(b.Value, 'f', 9, 64)))
		}
		d := new(big.Rat).Sub(rat(want), got) // > 0: charged too much
		if d.Sign() == 0 {
			exact++
			continue
		}
		wrong++
		if d.Sign() > 0 {
			over.Add(over, d)
		} else {
			under.Sub(under, d)
		}
		if len(samples) < 10 {
			samples = append(samples, fmt.Sprintf("%s want %s got %s", acc, want, got.FloatString(9)))
		}
	}
	fmt.Printf("accounts exact %d, wrong %d; charged too much %s EUR, too little %s EUR; stream last seq %d\n",
		exact, wrong, over.FloatString(9), under.FloatString(9), e.LastSeq)
	for _, s := range samples {
		fmt.Println("  " + s)
	}
	return nil
}

// lost sums the cost of the usage lines whose every copy lies inside the given stream ranges (FROM-TO, inclusive):
// what goes uncharged if those messages are never applied.
func lost(url string, ranges []string) error {
	type span struct{ from, to uint64 }
	var spans []span
	for _, r := range ranges {
		a, b, _ := strings.Cut(r, "-")
		f, _ := strconv.ParseUint(a, 10, 64)
		t, _ := strconv.ParseUint(b, 10, 64)
		spans = append(spans, span{f, t})
	}
	inside := func(seq uint64) bool {
		for _, s := range spans {
			if seq >= s.from && seq <= s.to {
				return true
			}
		}
		return false
	}
	nc, err := nats.Connect(url)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	ctx := context.Background()
	s, err := js.Stream(ctx, "BILLING")
	if err != nil {
		return err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return err
	}
	cons, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		return err
	}
	price := map[string]*big.Rat{}
	for _, r := range rows {
		price[r.dimension] = new(big.Rat).Quo(rat(r.price), rat(r.unit))
	}
	type line struct {
		cost    *big.Rat
		outside bool
		kind    string
	}
	lines := map[string]*line{}
	other := 0
	for {
		msg, err := cons.Next(jetstream.FetchMaxWait(5 * time.Second))
		if err != nil {
			return err
		}
		meta, _ := msg.Metadata()
		seq := meta.Sequence.Stream
		if msg.Subject() == "billing.in.usage" {
			var u struct {
				LineID           string `json:"line_id"`
				Dimension, Count string
			}
			_ = json.Unmarshal(msg.Data(), &u)
			l := lines[u.LineID]
			if l == nil {
				l = &line{cost: new(big.Rat).Mul(rat(u.Count), price[u.Dimension])}
				lines[u.LineID] = l
			}
			if !inside(seq) {
				l.outside = true
			}
		} else if inside(seq) {
			other++
		}
		if seq == info.State.LastSeq {
			break
		}
	}
	total, n := new(big.Rat), 0
	for _, l := range lines {
		if !l.outside {
			total.Add(total, l.cost)
			n++
		}
	}
	fmt.Printf("lines only inside %v: %d, cost %s EUR; other messages inside: %d\n", ranges, n, total.FloatString(9), other)
	return nil
}
