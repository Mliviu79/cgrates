// SPDX-License-Identifier: AGPL-3.0-or-later

// Command tiers measures two ways of pricing a quantity accumulated by many calls (a tier by the cycle's total):
//
//   - engine: the debit names a registered calculation (APIerSv1.SetCalculation) and the engine adds
//     F(posted+q) - F(posted), read under the accumulator's lock;
//   - optimistic: the caller prices from the total it last saw and the capture expects that total; the engine refuses
//     it with the real total when it changed (POSTED_CHANGED), and the caller prices again and retries.
//
// "setup" stores the accounts and accumulators, "run" drives -calls calls at once for -duration on one shared
// accumulator (-shared) or each on its own account, then checks that what was debited is exactly F of what was
// posted. One line of results per run.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/rpc"
	"net/rpc/jsonrpc"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	tenant   = "cgrates.org"
	scale    = 1e6 // a credit in rounding steps (rounding_decimals 6)
	calcID   = "tokens"
	calcVer  = 1
	den      = 7000 // 1/7000 credit a unit to 10,000, then 1/14,000 (sevenths round on every total)
	firstTo  = 10000
	firstNum = 2
	restNum  = 1
)

var (
	jsonAddr = flag.String("json", "127.0.0.1:2412", "engine JSON-RPC (setup)")
	gobAddr  = flag.String("gob", "127.0.0.1:2413", "engine gob RPC (load)")
	mode     = flag.String("mode", "engine", "engine | optimistic")
	calls    = flag.Int("calls", 10, "calls at once")
	shared   = flag.Bool("shared", true, "every call on one account and accumulator; false: an account each")
	duration = flag.Duration("duration", 10*time.Second, "how long to run")
	units    = flag.Uint64("units", 60, "units each commit posts")
	pid      = flag.Int("engine-pid", 0, "engine pid, for its CPU")
	run      = flag.String("run", strconv.FormatInt(time.Now().UnixNano(), 36), "run id (accounts and keys)")
)

// total is F(x) in steps, half away from zero: the engine's calculation, which the optimistic caller holds too.
func total(x uint64) int64 {
	var num uint64
	if x <= firstTo {
		num = firstNum * x
	} else {
		num = firstNum*firstTo + restNum*(x-firstTo)
	}
	q, r := num*scale/den, num*scale%den
	if 2*r >= den {
		q++
	}
	return int64(q)
}

func jsonCall(method string, args, reply any) error {
	c, err := net.DialTimeout("tcp", *jsonAddr, 5*time.Second)
	if err != nil {
		return err
	}
	cl := jsonrpc.NewClient(c)
	defer cl.Close()
	return cl.Call(method, args, reply)
}

func accountOf(i int) string {
	if *shared {
		return *run + "-shared"
	}
	return fmt.Sprintf("%s-%d", *run, i)
}

func accounts() int {
	if *shared {
		return 1
	}
	return *calls
}

func setup() error {
	var ok string
	if err := jsonCall("APIerSv1.SetCalculation", map[string]any{"Tenant": tenant, "ID": calcID, "Version": calcVer,
		"Den": den, "Bands": []map[string]any{{"UpTo": firstTo, "Num": firstNum}, {"Num": restNum}}}, &ok); err != nil {
		return fmt.Errorf("calculation: %w", err)
	}
	for i := range accounts() {
		acc := accountOf(i)
		if err := jsonCall("APIerSv1.SetAccount", map[string]any{"Tenant": tenant, "Account": acc}, &ok); err != nil {
			return fmt.Errorf("account %s: %w", acc, err)
		}
		if err := jsonCall("APIerSv1.SetResourceProfile", map[string]any{"Tenant": tenant, "ID": acc + "/tier",
			"Limit": -1, "Stored": true, "UsageTTL": int64(time.Hour), "ThresholdIDs": []string{"*none"}},
			&ok); err != nil {
			return fmt.Errorf("accumulator %s: %w", acc, err)
		}
	}
	return nil
}

// The engine's own types, as gob matches them: by field name.
type step struct {
	Op         string
	UsageID    string
	ProfileIDs []string
	UnitsOf    map[string]float64
	Expect     map[string]float64
}

type priced struct {
	Calculation string
	Version     uint32
	Step        int
	ProfileID   string
}

type debitReq struct {
	Allowances []*step
	Tenant     string
	Account    string
	Key        string
	Category   string
	Amount     float64
	At         time.Time
	Priced     []*priced
}

type pricedDone struct{ Before, After uint64 }

type debited struct {
	Cost   float64
	Fresh  bool
	Priced []*pricedDone
}

// view is what the optimistic caller knows of one accumulator: the total it last saw.
type view struct {
	mu     sync.Mutex
	posted uint64
}

func (v *view) get() uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.posted
}

func (v *view) saw(p uint64) {
	v.mu.Lock()
	v.posted = max(v.posted, p)
	v.mu.Unlock()
}

type result struct {
	commits, retries int64
	charged          int64 // steps
	lat              []time.Duration
}

func worker(i int, cl *rpc.Client, v *view, stop <-chan struct{}, res *result) error {
	acc := accountOf(i)
	prf := acc + "/tier"
	q := float64(*units)
	for n := 0; ; n++ {
		select {
		case <-stop:
			return nil
		default:
		}
		key := fmt.Sprintf("%s/c%d/%d", *run, i, n)
		start := time.Now()
		for {
			req := &debitReq{Tenant: tenant, Account: acc, Key: key, Category: "call", At: start.Truncate(time.Second),
				Allowances: []*step{{Op: "capture", UsageID: fmt.Sprintf("c%d", i), ProfileIDs: []string{prf},
					UnitsOf: map[string]float64{prf: q}}}}
			var want int64
			if *mode == "engine" {
				req.Priced = []*priced{{Calculation: calcID, Version: calcVer, Step: 0, ProfileID: prf}}
			} else {
				p := v.get()
				want = total(p+*units) - total(p)
				req.Amount = float64(want) / scale
				req.Allowances[0].Expect = map[string]float64{prf: float64(p)}
			}
			var out debited
			err := cl.Call("APIerSv1.DebitAmountIf", req, &out)
			if err != nil {
				if _, real, ok := strings.Cut(err.Error(), "POSTED_CHANGED: "+prf+"="); ok && *mode != "engine" {
					p, perr := strconv.ParseFloat(real, 64)
					if perr != nil {
						return err
					}
					v.saw(uint64(p))
					res.retries++
					continue
				}
				return fmt.Errorf("%s: %w", key, err)
			}
			if *mode == "engine" {
				if len(out.Priced) != 1 {
					return fmt.Errorf("%s answered %+v", key, out)
				}
				res.charged += int64(math.Round(out.Cost * scale))
			} else {
				v.saw(uint64(req.Allowances[0].Expect[prf]) + *units)
				res.charged += want
			}
			break
		}
		res.commits++
		res.lat = append(res.lat, time.Since(start))
	}
}

func cpuTicks() int64 {
	if *pid == 0 {
		return 0
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", *pid))
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b)[strings.LastIndexByte(string(b), ')')+2:])
	u, _ := strconv.ParseInt(f[11], 10, 64)
	s, _ := strconv.ParseInt(f[12], 10, 64)
	return u + s
}

type resource struct{ Posted float64 }

type tenantID struct{ Tenant, ID string }

type tenantIDWithOpts struct{ TenantID *tenantID }

func load() error {
	views := make([]*view, accounts())
	for i := range views {
		views[i] = &view{}
	}
	// one connection per 8 calls, as a holder's pool would (gob multiplexes)
	conns := make([]*rpc.Client, (*calls+7)/8)
	for i := range conns {
		c, err := net.DialTimeout("tcp", *gobAddr, 5*time.Second)
		if err != nil {
			return err
		}
		conns[i] = rpc.NewClient(c)
		defer conns[i].Close()
	}
	results := make([]*result, *calls)
	errs := make(chan error, *calls)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var failed atomic.Bool
	t0, c0 := time.Now(), cpuTicks()
	for i := range *calls {
		results[i] = &result{}
		v := views[0]
		if !*shared {
			v = views[i]
		}
		wg.Go(func() {
			if err := worker(i, conns[i/8], v, stop, results[i]); err != nil {
				failed.Store(true)
				errs <- err
			}
		})
	}
	time.Sleep(*duration)
	close(stop)
	wg.Wait()
	elapsed, cpu := time.Since(t0), cpuTicks()-c0
	close(errs)
	for err := range errs {
		return err
	}
	var all result
	for _, r := range results {
		all.commits += r.commits
		all.retries += r.retries
		all.charged += r.charged
		all.lat = append(all.lat, r.lat...)
	}
	// exact: what was debited is F of what each accumulator posted
	var posted, want int64
	for i := range accounts() {
		var r resource
		if err := conns[0].Call("ResourceSv1.GetResource", &tenantIDWithOpts{TenantID: &tenantID{Tenant: tenant,
			ID: accountOf(i) + "/tier"}}, &r); err != nil {
			return fmt.Errorf("accumulator: %w", err)
		}
		posted += int64(r.Posted)
		want += total(uint64(r.Posted))
	}
	slices.Sort(all.lat)
	pct := func(p float64) time.Duration {
		if len(all.lat) == 0 {
			return 0
		}
		return all.lat[min(len(all.lat)-1, int(p*float64(len(all.lat))))]
	}
	topo := "independent"
	if *shared {
		topo = "shared"
	}
	exact := "exact"
	if all.charged != want || posted != all.commits*int64(*units) {
		exact = fmt.Sprintf("NOT EXACT charged %d want %d, posted %d want %d", all.charged, want, posted,
			all.commits*int64(*units))
	}
	cpuPer := 0.0
	if all.commits > 0 {
		cpuPer = float64(cpu) * 1e4 / float64(all.commits) // ticks (10 ms) -> us
	}
	fmt.Printf("mode=%s topo=%s calls=%d commits/s=%.0f p50=%v p99=%v retries/commit=%.2f engineCPU/commit=%.0fus %s\n",
		*mode, topo, *calls, float64(all.commits)/elapsed.Seconds(), pct(0.5).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond), float64(all.retries)/float64(max(all.commits, 1)), cpuPer, exact)
	if exact != "exact" {
		return errors.New(exact)
	}
	return nil
}

func main() {
	flag.Parse()
	var err error
	switch flag.Arg(0) {
	case "setup":
		err = setup()
	case "run":
		if err = setup(); err == nil {
			err = load()
		}
	default:
		err = errors.New("usage: tiers [flags] setup|run")
	}
	if err != nil {
		log.Fatal(err)
	}
}
