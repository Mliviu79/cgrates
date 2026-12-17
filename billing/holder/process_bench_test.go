// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
)

// BenchmarkProcessUsage is the holder's own work for a billed usage line, with the engine, Redis and NATS replaced by
// in-memory fakes: its ceiling per core without external I/O. Each line is new (no replay).
func BenchmarkProcessUsage(b *testing.B) {
	fixture, err := os.ReadFile("../contract/testdata/usage.json")
	if err != nil {
		b.Fatal(err)
	}
	eng := &fakeEngine{cost: 0.1}
	h := newTestHolder(eng, &fakePositions{})
	h.Credit.Store.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
		Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
	lines := make([][]byte, b.N)
	for i := range lines {
		lines[i] = []byte(strings.Replace(string(fixture), `"line_id":"01JF8Z5Q3T/llm/text_in"`,
			`"line_id":"01JF8Z5Q3T/llm/text_in/`+strconv.Itoa(i)+`"`, 1))
	}
	ctx := b.Context()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		refused, stored, err := h.process(ctx, uint64(i+1), contract.SubjectUsage, lines[i])
		if err != nil || refused != nil {
			b.Fatalf("line %d: refused %+v, %v", i, refused, err)
		}
		if err := stored(ctx); err != nil {
			b.Fatal(err)
		}
		if i%1024 == 1023 { // the fakes keep every call: drop them so they do not grow with b.N
			eng.calls = eng.calls[:0]
		}
	}
}
