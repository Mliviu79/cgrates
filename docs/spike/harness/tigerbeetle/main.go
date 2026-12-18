// tbbench charges customers through TigerBeetle the way the engine's DebitAmount does: a charge spends the customer's
// credits in weight order down to zero, then the top-ups (main), then goes below zero; one linked chain per charge,
// ids from the charge, so a retry is a repeat.
package main

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

const (
	setupID = 1
	revID   = 2
	fundID  = 3
	ledger  = 1
)

func acct(c, i uint64) tb.Uint128 { return tb.ToUint128(1_000_000 + c*8 + i) } // i: 1 credit1, 2 credit2, 3 main, 4 neg

func main() {
	addr := flag.String("addr", "3000", "")
	customers := flag.Uint64("customers", 1000, "")
	clients := flag.Int("clients", 16, "")
	secs := flag.Int("secs", 15, "")
	setup := flag.Bool("setup", false, "make the accounts and fund them")
	base := flag.Uint64("base", 1, "first charge sequence of this run (ids must not repeat across runs)")
	retry := flag.Int("retry", 1000, "charges sent again after the run")
	mode := flag.String("mode", "charge", "charge | cycle | cycle-shared | setup-cycle | scarce")
	flag.Parse()
	c, err := tb.NewClient(tb.ToUint128(0), *addr)
	must(err)
	defer c.Close()
	if *setup {
		makeAccounts(c, *customers)
		return
	}
	switch *mode {
	case "setup-cycle":
		setupCycle(c, *customers, 1<<50)
		return
	case "cycle", "cycle-shared":
		runCycles(c, *customers, *clients, *secs, *mode == "cycle-shared", *base)
		return
	case "scarce":
		scarce(c)
		return
	}
	before := balances(c, *customers)
	var seq atomic.Uint64
	seq.Store(*base)
	charged := make([]atomic.Int64, *customers)
	var lats [][]time.Duration = make([][]time.Duration, *clients)
	var done []uint64
	var doneMu sync.Mutex
	var fails atomic.Int64
	stop := time.Now().Add(time.Duration(*secs) * time.Second)
	var wg sync.WaitGroup
	start := time.Now()
	for g := range *clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), *base))
			for time.Now().Before(stop) {
				s := seq.Add(1)
				cust := r.Uint64N(*customers)
				amt := 1 + r.Uint64N(200_000) // up to 0.2 credits, in millionths
				t0 := time.Now()
				for {
					ok, err := charge(c, s, cust, amt)
					if err == nil && ok {
						break
					}
					fails.Add(1)
					fmt.Fprintln(os.Stderr, "charge:", err)
					if err == nil || fails.Load() > 50 {
						os.Exit(2)
					}
					time.Sleep(100 * time.Millisecond)
				}
				lats[g] = append(lats[g], time.Since(t0))
				charged[cust].Add(int64(amt))
				doneMu.Lock()
				done = append(done, s)
				doneMu.Unlock()
				chargeOf.Store(s, [2]uint64{cust, amt})
			}
		}()
	}
	wg.Wait()
	el := time.Since(start)
	var all []time.Duration
	for _, l := range lats {
		all = append(all, l...)
	}
	slices.Sort(all)
	n := len(all)
	fmt.Printf("clients %d customers %d: %d charges in %.1fs = %.0f/s, p50 %v p99 %v max %v, retried %d\n", *clients,
		*customers, n, el.Seconds(), float64(n)/el.Seconds(), all[n/2], all[n*99/100], all[n-1], fails.Load())
	// the same charges again: every one a repeat, nothing moves
	for i := 0; i < *retry && i < len(done); i++ {
		s := done[rand.IntN(len(done))]
		v, _ := chargeOf.Load(s)
		ca := v.([2]uint64)
		ok, err := charge(c, s, ca[0], ca[1])
		must(err)
		if !ok {
			fmt.Println("retry of", s, "not a repeat")
			os.Exit(1)
		}
	}
	after := balances(c, *customers)
	wrong := 0
	for i := range *customers {
		if after[i]-before[i] != charged[i].Load() {
			wrong++
		}
	}
	fmt.Printf("customers exact %d, wrong %d (after %d repeats)\n", int(*customers)-wrong, wrong, *retry)
}

var chargeOf sync.Map

// charge sends one charge's chain; ok when it was made now or before (a repeat with the same content).
func charge(c tb.Client, s, cust, amt uint64) (bool, error) {
	id := func(i uint64) tb.Uint128 { return tb.ToUint128(s*8 + i) }
	a := tb.ToUint128(amt)
	link := tb.TransferFlags{Linked: true}.ToUint16()
	bal := tb.TransferFlags{Linked: true, BalancingDebit: true, BalancingCredit: true}.ToUint16()
	ts := []tb.Transfer{
		{ID: id(1), DebitAccountID: tb.ToUint128(setupID), CreditAccountID: tb.ToUint128(revID), Amount: a, Ledger: ledger, Code: 1, Flags: link, UserData64: cust},
		{ID: id(2), DebitAccountID: acct(cust, 1), CreditAccountID: tb.ToUint128(setupID), Amount: a, Ledger: ledger, Code: 1, Flags: bal},
		{ID: id(3), DebitAccountID: acct(cust, 2), CreditAccountID: tb.ToUint128(setupID), Amount: a, Ledger: ledger, Code: 1, Flags: bal},
		{ID: id(4), DebitAccountID: acct(cust, 3), CreditAccountID: tb.ToUint128(setupID), Amount: a, Ledger: ledger, Code: 1, Flags: bal},
		{ID: id(5), DebitAccountID: acct(cust, 4), CreditAccountID: tb.ToUint128(setupID), Amount: a, Ledger: ledger, Code: 1,
			Flags: tb.TransferFlags{BalancingCredit: true}.ToUint16()},
	}
	res, err := c.CreateTransfers(ts)
	if err != nil {
		return false, err
	}
	return chainDone(c, ts, res)
}

// chainDone tells whether a chain is made: now, or before (a repeat). A chain sent again fails as a whole, its first
// transfer answered exists and the others linked_event_failed, so a repeat is confirmed by looking every id up.
func chainDone(c tb.Client, ts []tb.Transfer, res []tb.CreateTransferResult) (bool, error) {
	created := 0
	for _, r := range res {
		if r.Status == tb.TransferCreated {
			created++
		}
	}
	if created == len(ts) {
		return true, nil
	}
	if len(res) > 0 && res[0].Status == tb.TransferExists {
		ids := make([]tb.Uint128, len(ts))
		for i, t := range ts {
			ids[i] = t.ID
		}
		found, err := c.LookupTransfers(ids)
		if err != nil {
			return false, err
		}
		if len(found) == len(ts) {
			return true, nil
		}
	}
	return false, fmt.Errorf("chain %v: %+v", ts[0].ID, res)
}

// balances is each customer's debits less credits over its four accounts, in millionths.
func balances(c tb.Client, customers uint64) []int64 {
	out := make([]int64, customers)
	for lo := uint64(0); lo < customers; lo += 50 {
		var ids []tb.Uint128
		for cu := lo; cu < min(customers, lo+50); cu++ {
			for i := uint64(1); i <= 4; i++ {
				ids = append(ids, acct(cu, i))
			}
		}
		accs, err := c.LookupAccounts(ids)
		must(err)
		for _, a := range accs {
			cu := (lo64(a.ID) - 1_000_000) / 8
			out[cu] += int64(lo64(a.DebitsPosted)) - int64(lo64(a.CreditsPosted))
		}
	}
	return out
}

func lo64(v tb.Uint128) uint64 {
	b := v.Bytes()
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 | uint64(b[4])<<32 | uint64(b[5])<<40 |
		uint64(b[6])<<48 | uint64(b[7])<<56
}

func makeAccounts(c tb.Client, customers uint64) {
	limited := tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16()
	accs := []tb.Account{
		{ID: tb.ToUint128(setupID), Ledger: ledger, Code: 1, Flags: tb.AccountFlags{CreditsMustNotExceedDebits: true}.ToUint16()},
		{ID: tb.ToUint128(revID), Ledger: ledger, Code: 1},
		{ID: tb.ToUint128(fundID), Ledger: ledger, Code: 1},
	}
	var fund []tb.Transfer
	for cu := range customers {
		accs = append(accs, tb.Account{ID: acct(cu, 1), Ledger: ledger, Code: 2, Flags: limited},
			tb.Account{ID: acct(cu, 2), Ledger: ledger, Code: 2, Flags: limited},
			tb.Account{ID: acct(cu, 3), Ledger: ledger, Code: 3, Flags: limited},
			tb.Account{ID: acct(cu, 4), Ledger: ledger, Code: 4})
		for i, amt := range []uint64{500_000, 1_000_000, 1_000_000_000} {
			fund = append(fund, tb.Transfer{ID: tb.ToUint128(1<<62 + cu*4 + uint64(i)), DebitAccountID: tb.ToUint128(fundID),
				CreditAccountID: acct(cu, uint64(i+1)), Amount: tb.ToUint128(amt), Ledger: ledger, Code: 9})
		}
	}
	for lo := 0; lo < len(accs); lo += 200 {
		res, err := c.CreateAccounts(accs[lo:min(len(accs), lo+200)])
		must(err)
		for _, r := range res {
			if r.Status != tb.AccountCreated && r.Status != tb.AccountExists {
				fmt.Println("account:", r.Status)
				os.Exit(1)
			}
		}
	}
	for lo := 0; lo < len(fund); lo += 200 {
		res, err := c.CreateTransfers(fund[lo:min(len(fund), lo+200)])
		must(err)
		for _, r := range res {
			if r.Status != tb.TransferCreated && r.Status != tb.TransferExists {
				fmt.Println("fund:", r.Status)
				os.Exit(1)
			}
		}
	}
	fmt.Println("accounts made:", len(accs))
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
