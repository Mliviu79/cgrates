package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"sort"
	"sync"
	"time"
)

// fixture is one engine call as the holder sent it: method and its one argument, JSON as sent.
type fixture struct {
	M string          `json:"m"`
	P json.RawMessage `json:"p"`
}

// record listens on listen and passes every connection through to the engine's JSON-RPC address upstream, writing
// each request it carries to file, one fixture per line, in the order the engine got them.
func record(listen, upstream, file string) {
	out, err := os.Create(file)
	must(err)
	w := bufio.NewWriter(out)
	var mu sync.Mutex
	ln, err := net.Listen("tcp", listen)
	must(err)
	fmt.Println("recording", listen, "->", upstream, "into", file)
	go func() { // flushed every so often: the recorder is killed, never stopped
		for range timeTick() {
			mu.Lock()
			w.Flush()
			mu.Unlock()
		}
	}()
	for {
		c, err := ln.Accept()
		must(err)
		go func() {
			defer c.Close()
			up, err := net.Dial("tcp", upstream)
			if err != nil {
				return
			}
			defer up.Close()
			go io.Copy(c, up)
			dec := json.NewDecoder(io.TeeReader(c, up))
			for {
				var req struct {
					Method string            `json:"method"`
					Params []json.RawMessage `json:"params"`
				}
				if dec.Decode(&req) != nil {
					return
				}
				f := fixture{M: req.Method}
				if len(req.Params) > 0 {
					f.P = req.Params[0]
				}
				b, _ := json.Marshal(f)
				mu.Lock()
				w.Write(b)
				w.WriteByte('\n')
				mu.Unlock()
			}
		}()
	}
}

func timeTick() <-chan time.Time { return time.Tick(200 * time.Millisecond) }

// replay sends the fixtures in file to the engine's JSON-RPC address: first the calls that set accounts up, in order,
// from one client; then the rest, each account's calls in recorded order on one of workers clients, and prints the
// rate and latency by method.
func replay(addr, file string, workers int) {
	in, err := os.Open(file)
	must(err)
	defer in.Close()
	var setup []fixture
	lanes := make([][]fixture, workers)
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var f fixture
		must(json.Unmarshal(sc.Bytes(), &f))
		if !isLoad(f.M) {
			setup = append(setup, f)
			continue
		}
		var who struct{ Tenant, Account string }
		json.Unmarshal(f.P, &who)
		h := fnv32(who.Tenant + ":" + who.Account)
		lanes[int(h%uint32(workers))] = append(lanes[int(h%uint32(workers))], f)
	}
	must(sc.Err())
	call := func(c *jsonConn, f fixture) (time.Duration, error) {
		t := time.Now()
		err := c.call(f)
		return time.Since(t), err
	}
	c := dialJSON(addr)
	for _, f := range setup {
		if _, err := call(c, f); err != nil {
			fmt.Println("setup", f.M, err)
		}
	}
	c.close()
	type stat struct {
		lat  []time.Duration
		errs map[string]int
	}
	stats := make([]map[string]*stat, workers)
	var wg sync.WaitGroup
	total := 0
	for _, l := range lanes {
		total += len(l)
	}
	cpu0 := engineCPU()
	start := time.Now()
	for w := range workers {
		stats[w] = map[string]*stat{}
		wg.Go(func() {
			c := dialJSON(addr)
			defer c.close()
			for _, f := range lanes[w] {
				d, err := call(c, f)
				s := stats[w][f.M]
				if s == nil {
					s = &stat{errs: map[string]int{}}
					stats[w][f.M] = s
				}
				s.lat = append(s.lat, d)
				if err != nil {
					s.errs[err.Error()]++
				}
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	cpu := engineCPU() - cpu0
	fmt.Printf("replay %d setup calls, then %d calls from %d clients in %.2fs: %.0f calls/s; engine %.2f cores, %.0f us CPU per call\n",
		len(setup), total, workers, took.Seconds(), float64(total)/took.Seconds(), cpu/took.Seconds(),
		cpu*1e6/float64(total))
	byMethod := map[string]*stat{}
	for _, m := range stats {
		for k, s := range m {
			b := byMethod[k]
			if b == nil {
				b = &stat{errs: map[string]int{}}
				byMethod[k] = b
			}
			b.lat = append(b.lat, s.lat...)
			for e, n := range s.errs {
				b.errs[e] += n
			}
		}
	}
	for k, s := range byMethod {
		sort.Slice(s.lat, func(i, j int) bool { return s.lat[i] < s.lat[j] })
		q := func(p float64) float64 { return float64(s.lat[int(p*float64(len(s.lat)-1))].Microseconds()) / 1000 }
		fmt.Printf("  %s: n %d, p50 %.2f ms p99 %.2f ms, errors %v\n", k, len(s.lat), q(0.5), q(0.99), s.errs)
	}
}

// isLoad says whether a recorded call is part of the load (replayed side by side) rather than setting accounts up.
func isLoad(method string) bool {
	switch method {
	case "APIerSv1.DebitAmount", "APIerSv1.GetAccount", "APIerSv2.GetAccount", "ResourceSv1.AllocateResources",
		"ResourceSv1.ReleaseResources", "ResourceSv1.AuthorizeResources", "ResourceSv1.GetResource":
		return true
	}
	return false
}

func fnv32(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// jsonConn is one JSON-RPC connection that sends a fixture's raw argument and reads one answer.
type jsonConn struct {
	conn net.Conn
	dec  *json.Decoder
	id   uint64
}

func dialJSON(addr string) *jsonConn {
	c, err := net.Dial("tcp", addr)
	must(err)
	return &jsonConn{conn: c, dec: json.NewDecoder(bufio.NewReader(c))}
}

func (c *jsonConn) close() { c.conn.Close() }

func (c *jsonConn) call(f fixture) error {
	c.id++
	b, err := json.Marshal(struct {
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
		ID     uint64            `json:"id"`
	}{f.M, []json.RawMessage{f.P}, c.id})
	if err != nil {
		return err
	}
	if _, err := c.conn.Write(append(b, '\n')); err != nil {
		return err
	}
	var res struct {
		Error any `json:"error"`
	}
	if err := c.dec.Decode(&res); err != nil {
		return err
	}
	if res.Error != nil {
		return fmt.Errorf("%v", res.Error)
	}
	return nil
}

// engineCPU is the CPU seconds the engine process (bin/cgr-engine) has used so far.
func engineCPU() float64 {
	out, err := exec.Command("sh", "-c", `pid=$(pgrep -f "bin/cgr-engine -config_path=run/conf" | head -1); `+
		`awk '{print $14+$15}' /proc/$pid/stat`).Output()
	if err != nil {
		return 0
	}
	var ticks float64
	fmt.Sscan(string(out), &ticks)
	return ticks / 100
}
