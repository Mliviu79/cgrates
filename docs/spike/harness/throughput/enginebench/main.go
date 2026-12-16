// Command enginebench sends the holder's debit request (CDRsV2.ProcessEvent) to the engine from N parallel clients.
package main

import (
	"context"
	"flag"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cgrates/birpc"
	birpcctx "github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

func main() {
	workers := flag.Int("w", 1, "")
	n := flag.Int("n", 5000, "")
	addr := flag.String("engine", "127.0.0.1:32013", "engine GOB address")
	accounts := flag.Int("accounts", 1000, "")
	subject := flag.String("subject", "", "")
	cat := flag.String("cat", "text_in#0", "")
	flag.Parse()
	flags := []string{utils.MetaRALs, utils.MetaReprocess, utils.MetaExport + ":false", utils.MetaChargers + ":false",
		utils.MetaAttributes + ":false", utils.MetaThresholds + ":false", utils.MetaStats + ":false"}
	var next atomic.Int64
	var wg sync.WaitGroup
	run := utils.GenUUID()[:8]
	start := time.Now()
	var errs atomic.Int64
	for w := 0; w < *workers; w++ {
		c, err := birpc.Dial("tcp", *addr)
		if err != nil {
			panic(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > int64(*n) {
					return
				}
				key := fmt.Sprintf("%s/%d", run, i)
				now := time.Now().UTC()
				args := &engine.ArgV1ProcessEvent{Flags: flags, CGREvent: utils.CGREvent{Tenant: "t-bench", ID: utils.GenUUID(),
					Event: map[string]any{utils.CGRID: utils.Sha1(key), utils.RunID: utils.MetaDefault, utils.OriginID: key,
						utils.OriginHost: "billing", utils.ToR: utils.MetaGeneric, utils.RequestType: utils.MetaPostpaid,
						utils.Tenant: "t-bench", utils.AccountField: fmt.Sprintf("acc-%05d", int(i)%*accounts),
						utils.Subject: *subject, utils.Category: *cat, utils.Destination: utils.MetaAny,
						utils.SetupTime: now, utils.AnswerTime: now, utils.Usage: time.Duration(7)}}}
				var out []*utils.EventWithFlags
				if err := c.Call(&birpcctx.Context{Context: context.Background()}, utils.CDRsV2ProcessEvent, args, &out); err != nil {
					if errs.Add(1) < 3 {
						fmt.Println("err", err)
					}
				}
			}
		}()
	}
	wg.Wait()
	d := time.Since(start)
	fmt.Printf("workers=%d n=%d errs=%d %.0f/s  avg latency %.2fms\n", *workers, *n, errs.Load(), float64(*n)/d.Seconds(),
		d.Seconds()*1000*float64(*workers)/float64(*n))
}
