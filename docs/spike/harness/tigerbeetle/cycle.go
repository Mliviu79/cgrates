package main

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// The call cycle of the 09:16 test: reserve 10 on child and parent, extend by 5, settle 9 (release 6), refund 2.
const (
	childBase   = 2_000_000
	sharedID    = 3_000_000
	sinkChild   = 4
	sinkParent  = 5
	fundCycleID = 6
)

func child(i uint64) tb.Uint128 { return tb.ToUint128(childBase + i*2) }

func parentOf(i uint64, shared bool) tb.Uint128 {
	if shared {
		return tb.ToUint128(sharedID)
	}
	return tb.ToUint128(childBase + i*2 + 1)
}

func setupCycle(c tb.Client, pairs uint64, parentFund uint64) {
	lim := tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16()
	accs := []tb.Account{{ID: tb.ToUint128(sinkChild), Ledger: ledger, Code: 1},
		{ID: tb.ToUint128(sinkParent), Ledger: ledger, Code: 1}, {ID: tb.ToUint128(fundCycleID), Ledger: ledger, Code: 1},
		{ID: tb.ToUint128(sharedID), Ledger: ledger, Code: 5, Flags: lim}}
	for i := range pairs {
		accs = append(accs, tb.Account{ID: child(i), Ledger: ledger, Code: 6, Flags: lim},
			tb.Account{ID: parentOf(i, false), Ledger: ledger, Code: 5, Flags: lim})
	}
	for lo := 0; lo < len(accs); lo += 200 {
		_, err := c.CreateAccounts(accs[lo:min(len(accs), lo+200)])
		must(err)
	}
	var fund []tb.Transfer
	for i := range pairs {
		fund = append(fund,
			tb.Transfer{ID: tb.ToUint128(1<<61 + i*2), DebitAccountID: tb.ToUint128(fundCycleID), CreditAccountID: child(i),
				Amount: tb.ToUint128(1 << 40), Ledger: ledger, Code: 9},
			tb.Transfer{ID: tb.ToUint128(1<<61 + i*2 + 1), DebitAccountID: tb.ToUint128(fundCycleID),
				CreditAccountID: parentOf(i, false), Amount: tb.ToUint128(1 << 40), Ledger: ledger, Code: 9})
	}
	fund = append(fund, tb.Transfer{ID: tb.ToUint128(1<<60 + 1), DebitAccountID: tb.ToUint128(fundCycleID),
		CreditAccountID: tb.ToUint128(sharedID), Amount: tb.ToUint128(parentFund), Ledger: ledger, Code: 9})
	for lo := 0; lo < len(fund); lo += 200 {
		_, err := c.CreateTransfers(fund[lo:min(len(fund), lo+200)])
		must(err)
	}
	fmt.Println("cycle accounts made:", len(accs))
}

// cycle runs one call's four operations; the latency of each, in order.
func cycle(c tb.Client, call, i uint64, shared bool) ([4]time.Duration, error) {
	var lat [4]time.Duration
	id := func(n uint64) tb.Uint128 { return tb.ToUint128(1<<56 + call*16 + n) }
	ch, pa := child(i), parentOf(i, shared)
	link := tb.TransferFlags{Linked: true}
	pend := tb.TransferFlags{Pending: true}
	pendL := tb.TransferFlags{Pending: true, Linked: true}
	t := func(n uint64, dr, cr tb.Uint128, amt uint64, f tb.TransferFlags, pid uint64) tb.Transfer {
		x := tb.Transfer{ID: id(n), DebitAccountID: dr, CreditAccountID: cr, Amount: tb.ToUint128(amt), Ledger: ledger,
			Code: 1, Flags: f.ToUint16()}
		if pid != 0 {
			x.PendingID = id(pid)
		}
		return x
	}
	sc, sp := tb.ToUint128(sinkChild), tb.ToUint128(sinkParent)
	ops := [][]tb.Transfer{
		{t(1, ch, sc, 10, pendL, 0), t(2, pa, sp, 10, pend, 0)}, // reserve
		{t(3, ch, sc, 5, pendL, 0), t(4, pa, sp, 5, pend, 0)},   // extend
		{t(5, ch, sc, 9, tb.TransferFlags{PostPendingTransfer: true, Linked: true}, 1), // settle 9, release 6
			t(6, pa, sp, 9, tb.TransferFlags{PostPendingTransfer: true, Linked: true}, 2),
			t(7, ch, sc, 0, tb.TransferFlags{VoidPendingTransfer: true, Linked: true}, 3),
			t(8, pa, sp, 0, tb.TransferFlags{VoidPendingTransfer: true}, 4)},
		{t(9, sc, ch, 2, link, 0), t(10, sp, pa, 2, tb.TransferFlags{}, 0)}, // refund 2
	}
	for k, op := range ops {
		t0 := time.Now()
		res, err := c.CreateTransfers(op)
		if err != nil {
			return lat, err
		}
		if ok, err := chainDone(c, op, res); !ok {
			return lat, err
		}
		lat[k] = time.Since(t0)
	}
	return lat, nil
}

func runCycles(c tb.Client, pairs uint64, clients, secs int, shared bool, base uint64) {
	var call atomic.Uint64
	call.Store(base)
	lats := make([][]time.Duration, clients)
	grants := make([][]time.Duration, clients)
	stop := time.Now().Add(time.Duration(secs) * time.Second)
	var wg sync.WaitGroup
	start := time.Now()
	var cycles atomic.Int64
	for g := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), base))
			for time.Now().Before(stop) {
				lat, err := cycle(c, call.Add(1), r.Uint64N(pairs), shared)
				if err != nil {
					fmt.Fprintln(os.Stderr, err)
					os.Exit(2)
				}
				lats[g] = append(lats[g], lat[:]...)
				grants[g] = append(grants[g], lat[0])
				cycles.Add(1)
			}
		}()
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	all, gr := slices.Concat(lats...), slices.Concat(grants...)
	slices.Sort(all)
	slices.Sort(gr)
	fmt.Printf("cycle shared=%v clients %d: %.0f ops/s, %.0f cycles/s, op p50 %v p99 %v, grant p50 %v p99 %v\n", shared,
		clients, float64(len(all))/el, float64(cycles.Load())/el, all[len(all)/2], all[len(all)*99/100], gr[len(gr)/2],
		gr[len(gr)*99/100])
}

// scarce: ten reservations of 10 at once against a parent holding 20: exactly two pass.
func scarce(c tb.Client) {
	lim := tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16()
	p := tb.ToUint128(5_000_000 + uint64(time.Now().UnixNano()%1_000_000)*16)
	accs := []tb.Account{{ID: p, Ledger: ledger, Code: 5, Flags: lim}}
	for k := range 10 {
		accs = append(accs, tb.Account{ID: tb.ToUint128(lo64(p) + 1 + uint64(k)), Ledger: ledger, Code: 6, Flags: lim})
	}
	_, err := c.CreateAccounts(accs)
	must(err)
	fund := []tb.Transfer{{ID: tb.ToUint128(lo64(p) << 4), DebitAccountID: tb.ToUint128(fundCycleID), CreditAccountID: p,
		Amount: tb.ToUint128(20), Ledger: ledger, Code: 9}}
	for k := range 10 {
		fund = append(fund, tb.Transfer{ID: tb.ToUint128(lo64(p)<<4 + 1 + uint64(k)), DebitAccountID: tb.ToUint128(fundCycleID),
			CreditAccountID: accs[k+1].ID, Amount: tb.ToUint128(1000), Ledger: ledger, Code: 9})
	}
	_, err = c.CreateTransfers(fund)
	must(err)
	var ok atomic.Int32
	var wg sync.WaitGroup
	for k := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			base := lo64(p)<<4 + 100 + uint64(k)*2
			op := []tb.Transfer{
				{ID: tb.ToUint128(base), DebitAccountID: accs[k+1].ID, CreditAccountID: tb.ToUint128(sinkChild),
					Amount: tb.ToUint128(10), Ledger: ledger, Code: 1, Flags: tb.TransferFlags{Pending: true, Linked: true}.ToUint16()},
				{ID: tb.ToUint128(base + 1), DebitAccountID: p, CreditAccountID: tb.ToUint128(sinkParent),
					Amount: tb.ToUint128(10), Ledger: ledger, Code: 1, Flags: tb.TransferFlags{Pending: true}.ToUint16()}}
			res, err := c.CreateTransfers(op)
			must(err)
			if done, _ := chainDone(c, op, res); done {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	fmt.Printf("scarce parent: %d of 10 reservations passed (want 2)\n", ok.Load())
}
