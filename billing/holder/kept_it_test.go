//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// Parents and child sets kept in memory change with SetParent, and Forget reads them again from Redis, as after a
// Redis that came back without its last writes.
func TestParentsKeptInMemoryFollowSetParentAndForget(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	p := &RedisParents{Client: rc, Prefix: "billing_it_" + run + ":"}
	r1, r2 := contract.AccountRef{Tenant: "platform", Account: "r1"}, contract.AccountRef{Tenant: "platform", Account: "r2"}
	child := contract.AccountRef{Tenant: "r-x", Account: "cust"}
	check := func(when string, parent *contract.AccountRef, kids1, kids2 int) {
		t.Helper()
		got, err := p.Parent(ctx, child.Tenant, child.Account)
		if err != nil {
			t.Fatal(err)
		}
		c1, err := p.Children(ctx, r1.Tenant, r1.Account)
		if err != nil {
			t.Fatal(err)
		}
		c2, err := p.Children(ctx, r2.Tenant, r2.Account)
		if err != nil {
			t.Fatal(err)
		}
		if (got == nil) != (parent == nil) || got != nil && *got != *parent || len(c1) != kids1 || len(c2) != kids2 {
			t.Fatalf("%s: parent %v, children %v / %v; want %v, %d / %d", when, got, c1, c2, parent, kids1, kids2)
		}
	}
	check("no parent", nil, 0, 0) // read once: kept as no parent and no children
	if err := p.SetParent(ctx, child.Tenant, child.Account, &r1); err != nil {
		t.Fatal(err)
	}
	check("under r1", &r1, 1, 0)
	if err := p.SetParent(ctx, child.Tenant, child.Account, &r2); err != nil {
		t.Fatal(err)
	}
	check("moved to r2", &r2, 0, 1)
	// Redis loses the move: what was kept is dropped and read again
	if err := rc.Do(ctx, rc.B().Set().Key(p.key(child.Tenant, child.Account)).Value(`{"tenant":"platform","account":"r1"}`).Build()).Error(); err != nil {
		t.Fatal(err)
	}
	if err := rc.Do(ctx, rc.B().Smove().Source(p.children(r2.Tenant, r2.Account)).Destination(p.children(r1.Tenant, r1.Account)).Member("r-x:cust").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	check("kept in memory", &r2, 0, 1)
	p.Forget()
	check("after Forget", &r1, 1, 0)
	kids, _ := p.Children(ctx, r1.Tenant, r1.Account)
	kids[0].Account = "changed by the caller"
	if again, _ := p.Children(ctx, r1.Tenant, r1.Account); !slices.Equal(again, []contract.AccountRef{child}) {
		t.Fatalf("children %v: a caller changed what is kept", again)
	}
}

// Settings and stamps kept in memory are what was written, and Forget reads them again from Redis.
func TestSettingsAndStampsKeptInMemoryFollowWritesAndForget(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	prefix := "billing_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	store, cards := &RedisCredit{Client: rc, Prefix: prefix}, &RedisCards{Client: rc, Prefix: prefix}
	acc := contract.AccountRef{Tenant: "r-x", Account: "cust"}
	status := func(when, want string) {
		t.Helper()
		s, err := store.Settings(ctx, acc)
		if err != nil {
			t.Fatal(err)
		}
		if got := ""; s != nil {
			got = s.Status
			if got != want {
				t.Fatalf("%s: status %q, want %q", when, got, want)
			}
		} else if want != "" {
			t.Fatalf("%s: no settings, want %q", when, want)
		}
	}
	status("none yet", "")
	if err := store.PutSettings(ctx, acc, Settings{Status: contract.AccountActive}); err != nil {
		t.Fatal(err)
	}
	status("written", contract.AccountActive)
	if err := store.PutSettings(ctx, acc, Settings{Status: contract.AccountSuspended}); err != nil {
		t.Fatal(err)
	}
	status("written again", contract.AccountSuspended)
	if err := rc.Do(ctx, rc.B().Set().Key(store.settingsKey(acc)).Value(`{"status":"active"}`).Build()).Error(); err != nil {
		t.Fatal(err)
	}
	status("kept in memory", contract.AccountSuspended)
	store.Forget()
	status("after Forget", contract.AccountActive)

	if s, err := cards.Stamped(ctx, "c1"); err != nil || s != nil {
		t.Fatalf("stamp %v, %v before any", s, err)
	}
	if _, err := cards.Stamp(ctx, "c1", Stamp{Card: "card-1"}); err != nil {
		t.Fatal(err)
	}
	if got, err := cards.Stamp(ctx, "c1", Stamp{Card: "card-2"}); err != nil || got.Card != "card-1" {
		t.Fatalf("second stamp %+v, %v; want the first kept", got, err)
	}
	if err := rc.Do(ctx, rc.B().Del().Key(prefix+"stamp:c1").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	if s, err := cards.Stamped(ctx, "c1"); err != nil || s == nil || s.Card != "card-1" {
		t.Fatalf("stamp %+v, %v; want the one kept in memory", s, err)
	}
	cards.Forget()
	if s, err := cards.Stamped(ctx, "c1"); err != nil || s != nil {
		t.Fatalf("stamp %+v, %v after Forget; want none, as in Redis", s, err)
	}
}
