package main

import (
	"fmt"
	"net"
	"net/rpc"
	"net/rpc/jsonrpc"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// debits makes n amount debits straight to the engine from workers clients, each on its own connection, round robin
// over accounts accounts (made first, 1,000,000 each), and prints the rate and the latency of one debit.
func debits(addr, tenant string, accounts, workers, n int, parent, separate bool, checkpoint time.Duration) {
	dial := func() *rpc.Client {
		conn, err := net.Dial("tcp", addr)
		must(err)
		return jsonrpc.NewClient(conn)
	}
	c := dial()
	for i := range accounts {
		acc := fmt.Sprintf("deb-%05d", i)
		var reply string
		must(c.Call("APIerSv1.SetAccount", map[string]any{"Tenant": tenant, "Account": acc}, &reply))
		must(c.Call("APIerSv1.AddBalance", map[string]any{"Tenant": tenant, "Account": acc,
			"BalanceType": "*monetary", "Value": 1000000, "Balance": map[string]any{"ID": "main"}}, &reply))
	}
	if parent {
		var reply string
		must(c.Call("APIerSv1.SetAccount", map[string]any{"Tenant": tenant, "Account": "deb-parent"}, &reply))
		must(c.Call("APIerSv1.AddBalance", map[string]any{"Tenant": tenant, "Account": "deb-parent",
			"BalanceType": "*monetary", "Value": 1000000000, "Balance": map[string]any{"ID": "main"}}, &reply))
	}
	stop := make(chan struct{})
	var ckpts sync.WaitGroup
	var ckptMax time.Duration // the longest checkpoint call: how long its writes waited past the interval
	ckptCall := func(position string) {
		t := time.Now()
		var reply string
		must(c.Call("APIerSv1.MoneyCheckpoint", map[string]any{"Position": position}, &reply))
		ckptMax = max(ckptMax, time.Since(t))
	}
	if checkpoint > 0 {
		var reply string
		must(c.Call("APIerSv1.MoneyCheckpoint", map[string]any{"Position": "setup"}, &reply))
		ckpts.Go(func() {
			for i := 1; ; i++ {
				select {
				case <-stop:
					return
				case <-time.After(checkpoint):
				}
				ckptCall(fmt.Sprint(i))
			}
		})
	}
	defer c.Close()
	var next atomic.Int64
	lat := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	start := time.Now()
	for w := range workers {
		wg.Go(func() {
			c := dial()
			defer c.Close()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				t := time.Now()
				var reply map[string]any
				args := map[string]any{"Tenant": tenant,
					"Account": fmt.Sprintf("deb-%05d", i%accounts), "Key": fmt.Sprintf("bench/%d", i),
					"Category": "call", "Amount": 0.000123, "At": time.Now()}
				if parent && !separate {
					args["Legs"] = []map[string]any{{"Account": "deb-parent", "Amount": 0.000123}}
				}
				must(c.Call("APIerSv1.DebitAmount", args, &reply))
				if parent && separate {
					must(c.Call("APIerSv1.DebitAmount", map[string]any{"Tenant": tenant, "Account": "deb-parent",
						"Key": fmt.Sprintf("bench/%d/parent", i), "Category": "call", "Amount": 0.000123,
						"At": time.Now()}, &reply))
				}
				lat[w] = append(lat[w], time.Since(t))
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	// through the flush: every debit answered and stored, the last checkpoint included
	close(stop)
	ckpts.Wait()
	if checkpoint > 0 {
		ckptCall("final")
	}
	flushed := time.Since(start)
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	q := func(p float64) float64 { return float64(all[int(p*float64(len(all)-1))].Microseconds()) / 1000 }
	fmt.Printf("debits %d over %d accounts, parent %v separate %v, checkpoint %v, %d workers: %.0f debits/s answered, %.0f/s through the final checkpoint; latency p50 %.2f ms p95 %.2f ms p99 %.2f ms; longest checkpoint %.1f ms\n",
		n, accounts, parent, separate, checkpoint, workers, float64(n)/took.Seconds(), float64(n)/flushed.Seconds(),
		q(0.5), q(0.95), q(0.99), float64(ckptMax.Microseconds())/1000)
}
