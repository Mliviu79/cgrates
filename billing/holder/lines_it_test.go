// SPDX-License-Identifier: AGPL-3.0-or-later

//go:build integration

package holder

import (
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
)

func linesEngine(t *testing.T) (*EngineLines, string) {
	t.Helper()
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	return &EngineLines{Engine: eng}, strconv.FormatInt(time.Now().UnixNano(), 36)
}

func intp(n int) *int { return &n }

// TestTenClaimsForAParentsLastLineGetOneInTheEngine: a parent with 10 lines, 9 held by its own sessions, and ten
// accounts within it, each with lines of its own to spare, all claiming at once: exactly one gets a line. Its claim
// asked again holds no second line; once it lets go, another claim gets it.
func TestTenClaimsForAParentsLastLineGetOneInTheEngine(t *testing.T) {
	l, run := linesEngine(t)
	ctx := t.Context()
	parent := contract.AccountRef{Tenant: "platform", Account: "reseller-" + run}
	if err := l.Set(ctx, parent, intp(10), 0); err != nil {
		t.Fatal(err)
	}
	for i := range 9 {
		if _, err := l.Claim(ctx, []contract.AccountRef{parent}, "own-"+strconv.Itoa(i), time.Hour); err != nil {
			t.Fatalf("parent's own session %d: %v", i, err)
		}
	}
	children := make([]contract.AccountRef, 10)
	for i := range children {
		children[i] = contract.AccountRef{Tenant: "r-" + run, Account: "cust-" + strconv.Itoa(i)}
		if err := l.Set(ctx, children[i], intp(5), 0); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var won []int
	var wg sync.WaitGroup
	for i, child := range children {
		wg.Go(func() {
			_, err := l.Claim(ctx, []contract.AccountRef{child, parent}, "s1", time.Hour)
			switch {
			case err == nil:
				mu.Lock()
				won = append(won, i)
				mu.Unlock()
			case !errors.Is(err, errLinesFull):
				t.Errorf("claim %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if len(won) != 1 {
		t.Fatalf("%d claims got a line (%v), want exactly 1", len(won), won)
	}
	winner := []contract.AccountRef{children[won[0]], parent}
	if _, err := l.Claim(ctx, winner, "s1", time.Hour); err != nil {
		t.Fatalf("the winner asking again: %v, want its line", err)
	}
	other := (won[0] + 1) % len(children)
	if _, err := l.Claim(ctx, []contract.AccountRef{children[other], parent}, "s1", time.Hour); !errors.Is(err,
		errLinesFull) {
		t.Fatalf("another claim while the winner holds the last line: %v, want %v", err, errLinesFull)
	}
	if err := l.Release(ctx, winner, "s1"); err != nil {
		t.Fatal(err)
	}
	if err := l.Release(ctx, winner, "s1"); err != nil {
		t.Fatalf("let go again: %v, want nothing", err)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{children[other], parent}, "s1", time.Hour); err != nil {
		t.Fatalf("a claim once the winner let go: %v", err)
	}
}

// TestLinesKeepToTheirAccount: the same session id under two accounts is two sessions; an account whose parent was
// never given lines is refused, not admitted past the parent; lines given more keep what is held; a claim lapses
// after its ttl.
func TestLinesKeepToTheirAccount(t *testing.T) {
	l, run := linesEngine(t)
	ctx := t.Context()
	a := contract.AccountRef{Tenant: "t1-" + run, Account: "acc"}
	b := contract.AccountRef{Tenant: "t2-" + run, Account: "acc"}
	for _, acc := range []contract.AccountRef{a, b} {
		if err := l.Set(ctx, acc, intp(1), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Claim(ctx, []contract.AccountRef{acc}, "same", time.Hour); err != nil {
			t.Fatalf("%v's session: %v", acc, err)
		}
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{a}, "other", time.Hour); !errors.Is(err, errLinesFull) {
		t.Fatalf("a second session of a one-line account: %v, want %v", err, errLinesFull)
	}
	if err := l.Set(ctx, a, intp(2), 0); err != nil { // one line more
		t.Fatal(err)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{a}, "other", time.Hour); err != nil {
		t.Fatalf("with a line more: %v", err)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{a}, "third", time.Hour); !errors.Is(err, errLinesFull) {
		t.Fatalf("past two lines: %v, want %v: the line held before the change still counts", err, errLinesFull)
	}
	orphan := contract.AccountRef{Tenant: "t1-" + run, Account: "child"}
	if err := l.Set(ctx, orphan, intp(3), 0); err != nil {
		t.Fatal(err)
	}
	unset := contract.AccountRef{Tenant: "t1-" + run, Account: "never-set"}
	if _, err := l.Claim(ctx, []contract.AccountRef{orphan, unset}, "s", time.Hour); !errors.Is(err,
		errLinesUnconfigured) {
		t.Fatalf("a parent never given lines: %v, want %v", err, errLinesUnconfigured)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{b}, "short", 300*time.Millisecond); !errors.Is(err, errLinesFull) {
		t.Fatalf("b's second session: %v, want %v", err, errLinesFull)
	}
	if err := l.Release(ctx, []contract.AccountRef{b}, "same"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{b}, "short", 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := l.Claim(ctx, []contract.AccountRef{b}, "after", time.Hour); err != nil {
		t.Fatalf("once the short claim lapsed: %v", err)
	}
}

// TestARenewedClaimOutlivesItsFirstTTL: a session claiming again (a renewed lease) keeps its one line past the first
// claim's ttl, and lets it go once the renewed ttl lapses.
func TestARenewedClaimOutlivesItsFirstTTL(t *testing.T) {
	l, run := linesEngine(t)
	ctx := t.Context()
	a := contract.AccountRef{Tenant: "t-" + run, Account: "acc"}
	if err := l.Set(ctx, a, intp(1), 0); err != nil {
		t.Fatal(err)
	}
	chain := []contract.AccountRef{a}
	if _, err := l.Claim(ctx, chain, "s", 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if _, err := l.Claim(ctx, chain, "s", 600*time.Millisecond); err != nil {
		t.Fatalf("renewed: %v", err)
	}
	time.Sleep(300 * time.Millisecond) // past the first ttl, within the renewed one
	if _, err := l.Claim(ctx, chain, "other", time.Hour); !errors.Is(err, errLinesFull) {
		t.Fatalf("past the first ttl: %v, want %v: the renewed line still held", err, errLinesFull)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := l.Claim(ctx, chain, "other", time.Hour); err != nil {
		t.Fatalf("once the renewed ttl lapsed: %v", err)
	}
}

// TestAClaimPastThePlansLinesTakesABurstLine: an account with 2 lines and 1 burst line, ten sessions claiming at
// once: two get plan lines, one a burst line, the rest none. Within a parent with 1 line and 1 burst line, an
// account's second session is past the parent's lines: a burst line, though its own has room.
func TestAClaimPastThePlansLinesTakesABurstLine(t *testing.T) {
	l, run := linesEngine(t)
	ctx := t.Context()
	a := contract.AccountRef{Tenant: "t-" + run, Account: "acc"}
	if err := l.Set(ctx, a, intp(2), 1); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	got := map[string]int{}
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			burst, err := l.Claim(ctx, []contract.AccountRef{a}, "s"+strconv.Itoa(i), time.Hour)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case errors.Is(err, errLinesFull):
				got["full"]++
			case err != nil:
				t.Errorf("claim %d: %v", i, err)
			case burst:
				got["burst"]++
			default:
				got["plan"]++
			}
		})
	}
	wg.Wait()
	if got["plan"] != 2 || got["burst"] != 1 || got["full"] != 7 {
		t.Fatalf("claims %v, want 2 plan, 1 burst, 7 full", got)
	}
	parent := contract.AccountRef{Tenant: "t-" + run, Account: "parent"}
	child := contract.AccountRef{Tenant: "t-" + run, Account: "child"}
	if err := l.Set(ctx, parent, intp(1), 1); err != nil {
		t.Fatal(err)
	}
	if err := l.Set(ctx, child, intp(10), 0); err != nil {
		t.Fatal(err)
	}
	chain := []contract.AccountRef{child, parent}
	for i, want := range []bool{false, true} {
		burst, err := l.Claim(ctx, chain, "c"+strconv.Itoa(i), time.Hour)
		if err != nil || burst != want {
			t.Fatalf("child session %d: burst %v (%v), want %v", i, burst, err, want)
		}
	}
	if _, err := l.Claim(ctx, chain, "c2", time.Hour); !errors.Is(err, errLinesFull) {
		t.Fatalf("past the parent's burst line: %v, want %v", err, errLinesFull)
	}
}

// BenchmarkClaim is one session's claim and release on an account within a parent, through the engine, with
// BENCH_HELD sessions of the parent held meanwhile.
func BenchmarkClaim(b *testing.B) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { eng.Close() })
	l := &EngineLines{Engine: eng}
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	ctx := b.Context()
	parent := contract.AccountRef{Tenant: "platform", Account: "p-" + run}
	child := contract.AccountRef{Tenant: "r-" + run, Account: "c"}
	for _, a := range []contract.AccountRef{parent, child} {
		if err := l.Set(ctx, a, intp(1_000_000), 0); err != nil {
			b.Fatal(err)
		}
	}
	chain := []contract.AccountRef{child, parent}
	held, _ := strconv.Atoi(envOr("BENCH_HELD", "0")) // sessions of the parent held while claiming
	for i := range held {
		if _, err := l.Claim(ctx, []contract.AccountRef{parent}, "held-"+strconv.Itoa(i), time.Hour); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; b.Loop(); i++ {
		s := strconv.Itoa(i)
		if _, err := l.Claim(ctx, chain, s, time.Hour); err != nil {
			b.Fatal(err)
		}
		if err := l.Release(ctx, chain, s); err != nil {
			b.Fatal(err)
		}
	}
}

// TestAShortClaimLapsesBehindALongOne: a session's setup claim (short) taken after another session's lease (long)
// lapses on its own time, not the long one's.
func TestAShortClaimLapsesBehindALongOne(t *testing.T) {
	l, run := linesEngine(t)
	ctx := t.Context()
	a := contract.AccountRef{Tenant: "t-" + run, Account: "acc"}
	if err := l.Set(ctx, a, intp(2), 0); err != nil {
		t.Fatal(err)
	}
	chain := []contract.AccountRef{a}
	if _, err := l.Claim(ctx, chain, "long", time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Claim(ctx, chain, "short", 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := l.Claim(ctx, chain, "next", time.Hour); err != nil {
		t.Fatalf("once the short claim lapsed: %v, want a line", err)
	}
}

// A line claim naming a resource gone from the engine since its lines were set is refused as unconfigured, and the
// account's lines are checked again at its next claim; the engine keeps nothing else of it locked.
func TestAClaimOnLinesGoneFromTheEngineIsUnconfigured(t *testing.T) {
	l, run := linesEngine(t)
	ctx := t.Context()
	a := contract.AccountRef{Tenant: "t1-" + run, Account: "gone"}
	if err := l.Set(ctx, a, intp(2), 0); err != nil {
		t.Fatal(err)
	}
	var reply string
	if err := l.Engine.Call(ctx, utils.APIerSv1RemoveResourceProfile, &utils.TenantIDWithAPIOpts{
		TenantID: &utils.TenantID{Tenant: linesTenant, ID: planID(a)}}, &reply); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{a}, "s1", time.Hour); !errors.Is(err, errLinesUnconfigured) {
		t.Fatalf("claim on removed lines: %v, want %v", err, errLinesUnconfigured)
	}
	if err := l.Set(ctx, a, intp(2), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Claim(ctx, []contract.AccountRef{a}, "s2", time.Hour); err != nil {
		t.Fatalf("claim once the lines are set again: %v", err)
	}
}
