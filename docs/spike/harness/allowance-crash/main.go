// SPDX-License-Identifier: AGPL-3.0-or-later

// Command allowancecrash drives an engine with debits carrying allowance steps (claim, renewals, final capture) from
// many calls at once, each request retried with its own key until it is answered, so an engine killed and restarted
// under it must end exactly where an engine never killed would: "setup" stores the account and profiles, "load"
// runs the calls, "check" compares what the engine holds with what the calls did.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"net/rpc/jsonrpc"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	tenant  = "cgrates.org"
	account = "crash"
	initial = 1e6 // credits
	steps   = 1e6 // a credit in rounding steps (rounding_decimals 6)
)

var (
	addr  = flag.String("addr", "127.0.0.1:2112", "engine JSON-RPC")
	calls = flag.Int("calls", 2000, "calls to run")
	conc  = flag.Int("workers", 32, "calls at once")
)

type step struct {
	Op         string
	UsageID    string
	ProfileIDs []string
	UnitsOf    map[string]float64
	Optional   bool `json:",omitempty"`
}

type debitReq struct {
	Allowances []*step
	Tenant     string
	Account    string
	Key        string
	Category   string
	Amount     float64
	At         time.Time
}

type done struct {
	Refused bool
	Excess  map[string]float64
}

type debited struct {
	Cost       float64
	Allowances []*done
	Fresh      bool
}

var profiles = []string{"seconds", "daily", "credit"}

func units(sec, credit float64) map[string]float64 {
	return map[string]float64{"seconds": sec, "daily": sec, "credit": credit * steps}
}

// call is one request until it is answered: a connection lost (the engine killed) is retried on a new one.
func call(method string, args, reply any) error {
	for {
		c, err := net.DialTimeout("tcp", *addr, time.Second)
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		cl := jsonrpc.NewClient(c)
		err = cl.Call(method, args, reply)
		cl.Close()
		if err == nil {
			return nil
		}
		if errors.Is(err, rpc.ErrShutdown) || strings.Contains(err.Error(), "EOF") ||
			strings.Contains(err.Error(), "connection reset") || strings.Contains(err.Error(), "broken pipe") {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		return err
	}
}

func debit(key string, amount float64, s ...*step) (*debited, error) {
	var out debited
	err := call("APIerSv1.DebitAmountIf", &debitReq{Allowances: s, Tenant: tenant, Account: account, Key: key,
		Category: "call", Amount: amount, At: time.Now().Truncate(time.Second)}, &out)
	return &out, err
}

// oneCall is a claim, three renewals (60 s used, 0.5 credits each) and a final capture (30 s, 0.5 credits).
func oneCall(id string) error {
	if _, err := debit(id+"/claim", 0, &step{Op: "claim", UsageID: id, ProfileIDs: profiles,
		UnitsOf: units(60, 1)}); err != nil {
		return fmt.Errorf("%s claim: %w", id, err)
	}
	for r := 1; r <= 3; r++ {
		out, err := debit(fmt.Sprintf("%s/r%d", id, r), 0.5,
			&step{Op: "capture", UsageID: id, ProfileIDs: profiles, UnitsOf: units(60, 0.5)},
			&step{Op: "claim", UsageID: id, ProfileIDs: profiles, UnitsOf: units(60, 1), Optional: true})
		if err != nil {
			return fmt.Errorf("%s renewal %d: %w", id, r, err)
		}
		if len(out.Allowances) != 2 || out.Allowances[1].Refused {
			return fmt.Errorf("%s renewal %d answered %+v", id, r, out.Allowances)
		}
	}
	if _, err := debit(id+"/final", 0.5, &step{Op: "final", UsageID: id, ProfileIDs: profiles,
		UnitsOf: units(30, 0.5)}); err != nil {
		return fmt.Errorf("%s final: %w", id, err)
	}
	return nil
}

func setup() error {
	var ok string
	if err := call("APIerSv1.SetAccount", map[string]any{"Tenant": tenant, "Account": account}, &ok); err != nil {
		return err
	}
	if err := call("APIerSv1.SetBalance", map[string]any{"Tenant": tenant, "Account": account,
		"BalanceType": "*monetary", "Value": initial, "Balance": map[string]any{"ID": "main"}}, &ok); err != nil {
		return err
	}
	for _, p := range []map[string]any{
		{"ID": "seconds", "Limit": 1e12, "Weight": 30},
		{"ID": "daily", "Limit": 1e12, "Weight": 20, "Recurrence": map[string]any{"Interval": "P1D",
			"Anchor": time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{"ID": "credit", "Ledger": true, "Weight": 10},
	} {
		p["Tenant"], p["Stored"], p["UsageTTL"], p["ThresholdIDs"] = tenant, true, int64(time.Hour), []string{"*none"}
		if err := call("APIerSv1.SetResourceProfile", p, &ok); err != nil {
			return err
		}
	}
	return nil
}

func load() error {
	var next, failed atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for range *conc {
		wg.Go(func() {
			for {
				i := next.Add(1)
				if i > int64(*calls) {
					return
				}
				if err := oneCall(fmt.Sprintf("c%06d", i)); err != nil {
					log.Print(err)
					failed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	log.Printf("%d calls (%d requests) in %v, %d failed", *calls, *calls*5, time.Since(start).Round(time.Millisecond),
		failed.Load())
	if failed.Load() != 0 {
		return errors.New("calls failed")
	}
	return nil
}

func check() error {
	var bad []string
	var acc struct {
		BalanceMap map[string][]struct {
			ID    string
			Value float64
		}
	}
	if err := call("APIerSv2.GetAccount", map[string]any{"Tenant": tenant, "Account": account}, &acc); err != nil {
		return err
	}
	var left float64
	for _, b := range acc.BalanceMap["*monetary"] {
		left += b.Value
	}
	if want := initial - float64(*calls)*2; left != want {
		bad = append(bad, fmt.Sprintf("balance %v, want %v", left, want))
	}
	day := time.Now().UTC().Format("20060102") + "T000000Z"
	for id, want := range map[string][2]float64{"seconds": {0, float64(*calls) * 210},
		"daily@" + day: {0, float64(*calls) * 210}, "credit": {0, 0}} {
		var r struct {
			Usages map[string]struct{ Units float64 }
			Posted float64
		}
		if err := call("ResourceSv1.GetResource", map[string]any{"Tenant": tenant, "ID": id}, &r); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		var pending float64
		for _, u := range r.Usages {
			pending += u.Units
		}
		if got := [2]float64{pending, r.Posted}; got != want {
			bad = append(bad, fmt.Sprintf("%s pending, posted %v, want %v (%d claims held)", id, got, want,
				len(r.Usages)))
		}
	}
	if len(bad) != 0 {
		return errors.New(strings.Join(bad, "; "))
	}
	log.Printf("exact: balance, seconds, the day's window and credit claims as %d calls left them", *calls)
	return nil
}

func main() {
	flag.Parse()
	var err error
	switch flag.Arg(0) {
	case "setup":
		err = setup()
	case "load":
		err = load()
	case "check":
		err = check()
	default:
		err = fmt.Errorf("usage: allowancecrash [flags] setup|load|check")
	}
	if err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
