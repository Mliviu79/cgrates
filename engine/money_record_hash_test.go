package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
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
