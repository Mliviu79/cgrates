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
func debits(addr, tenant string, accounts, workers, n int) {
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
	c.Close()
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
				must(c.Call("APIerSv1.DebitAmount", map[string]any{"Tenant": tenant,
					"Account": fmt.Sprintf("deb-%05d", i%accounts), "Key": fmt.Sprintf("bench/%d", i),
					"Category": "call", "Amount": 0.000123456, "At": time.Now()}, &reply))
				lat[w] = append(lat[w], time.Since(t))
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	q := func(p float64) float64 { return float64(all[int(p*float64(len(all)-1))].Microseconds()) / 1000 }
	fmt.Printf("debits %d over %d accounts, %d workers: %.0f debits/s; latency p50 %.2f ms p95 %.2f ms p99 %.2f ms\n",
		n, accounts, workers, float64(n)/took.Seconds(), q(0.5), q(0.95), q(0.99))
}
