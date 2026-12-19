package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"
)

// contentHashByFprintf is contentHash as first written: what every stored hash was computed with.
func contentHashByFprintf(fields ...string) string {
	h := sha256.New()
	for _, f := range fields {
		fmt.Fprintf(h, "%d:%s;", len(f), f)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// contentHash hashes as it always did: the hashes of stored records and requests stay valid.
func FuzzContentHashIsUnchanged(f *testing.F) {
	f.Add("a", "", "cgrates.org:1001;x:y")
	f.Add("1:2;", "émoji ✓", "\x00\xff")
	f.Fuzz(func(t *testing.T, a, b, c string) {
		if got, want := contentHash(a, b, c), contentHashByFprintf(a, b, c); got != want {
			t.Fatalf("contentHash(%q, %q, %q) = %s, want %s", a, b, c, got, want)
		}
	})
}

// A record's hash is a few allocations whatever the number of its fields: it is computed for every debit.
func TestContentHashAllocatesLittle(t *testing.T) {
	fields := make([]string, 24)
	for i := range fields {
		fields[i] = fmt.Sprint("field", i)
	}
	if n := testing.AllocsPerRun(100, func() { contentHash(fields...) }); n > 3 {
		t.Fatalf("contentHash of 24 fields allocates %v times, want at most 3", n)
	}
}

func BenchmarkContentHash(b *testing.B) {
	fields := make([]string, 24)
	for i := range fields {
		fields[i] = fmt.Sprint("field", i)
	}
	for b.Loop() {
		contentHash(fields...)
	}
}

// resultHashByFields is resultHash as first written, over contentHashByFprintf: what every stored record's
// ResultHash was computed with.
func resultHashByFields(rec *MoneyRecord) string {
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	fields := []string{strconv.Itoa(moneyRecordVersion), f(rec.Filled)}
	costFields := func(cc *CallCost) {
		fields = append(fields, "cost", f(cc.Cost))
		if as := cc.AccountSummary; as != nil {
			fields = append(fields, "account", as.Tenant, as.AccountID)
			for _, b := range as.BalanceSummaries {
				fields = append(fields, b.UUID, b.ID, b.Type, f(b.Initial), f(b.Value))
			}
		}
	}
	if rec.CallCost != nil {
		costFields(rec.CallCost)
	}
	for _, a := range rec.Allowances {
		fields = append(fields, "allowance", a.Message, strconv.FormatBool(a.Refused))
		if a.Granted != 0 {
			fields = append(fields, "granted", f(a.Granted))
		}
		for _, id := range slices.Sorted(maps.Keys(a.Excess)) {
			fields = append(fields, id, f(a.Excess[id]))
		}
		for _, id := range slices.Sorted(maps.Keys(a.Posted)) {
			fields = append(fields, "posted", id, f(a.Posted[id]))
		}
	}
	for _, cc := range rec.Legs {
		fields = append(fields, "leg")
		costFields(cc)
	}
	for _, p := range rec.Priced {
		fields = append(fields, "priced", strconv.FormatUint(p.Before, 10), strconv.FormatUint(p.After, 10),
			f(p.Charged), f(p.Owed))
	}
	return contentHashByFprintf(fields...)
}

// hashedRecord is a record with every part resultHash covers, filled from the fuzzer's values.
func hashedRecord(s string, a, b float64, n uint64, refused bool) *MoneyRecord {
	cc := func(acc string, cost float64) *CallCost {
		as := &AccountSummary{Tenant: "t" + s, AccountID: acc}
		for i := range n % 4 {
			as.BalanceSummaries = append(as.BalanceSummaries, &BalanceSummary{UUID: s + fmt.Sprint(i), ID: "main",
				Type: "*monetary", Initial: a * float64(i+1), Value: b - float64(i)})
		}
		return &CallCost{Cost: cost, AccountSummary: as}
	}
	rec := &MoneyRecord{Filled: a, CallCost: cc("c", b)}
	if n%2 == 0 {
		rec.CallCost.AccountSummary = nil
	}
	rec.Legs = []*CallCost{cc("p", a)}
	rec.Allowances = []*AllowanceDone{{Message: s, Refused: refused, Granted: b,
		Excess: map[string]float64{"x" + s: a, "a": b}, Posted: map[string]float64{s: b, "z": a}}}
	rec.Priced = []*PricedDone{{Before: n, After: n * 3, Charged: a, Owed: b}}
	return rec
}

// resultHash hashes as it always did: the ResultHash of every stored record still verifies.
func FuzzResultHashIsUnchanged(f *testing.F) {
	f.Add("u1", 0.5, 99.25, uint64(3), false)
	f.Add("", -1e-9, 1e21, uint64(0), true)
	f.Fuzz(func(t *testing.T, s string, a, b float64, n uint64, refused bool) {
		rec := hashedRecord(s, a, b, n, refused)
		if got, want := rec.resultHash(), resultHashByFields(rec); got != want {
			t.Fatalf("resultHash %s, want %s", got, want)
		}
	})
}

// A record's result hash is a few allocations: every debit seals its record.
func TestResultHashAllocatesLittle(t *testing.T) {
	rec := hashedRecord("u", 0.5, 99.25, 1, false)
	rec.Allowances, rec.Priced = nil, nil // a two-account debit
	if n := testing.AllocsPerRun(100, func() { rec.resultHash() }); n > 4 {
		t.Fatalf("resultHash of a two-account debit allocates %v times, want at most 4", n)
	}
}

func BenchmarkResultHash(b *testing.B) {
	rec := hashedRecord("u", 0.5, 99.25, 1, false)
	rec.Allowances, rec.Priced = nil, nil
	for b.Loop() {
		rec.resultHash()
	}
}
