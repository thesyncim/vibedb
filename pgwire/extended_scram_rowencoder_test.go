package pgwire

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
)

type testCycleError struct {
	next error
}

func (e *testCycleError) Error() string { return "cycle" }
func (e *testCycleError) Unwrap() error { return e.next }

type testNonComparableError struct {
	tags []string
	next error
}

func (e testNonComparableError) Error() string { return "noncomp" }
func (e testNonComparableError) Unwrap() error { return e.next }

func TestExtendedScramPGErrorSOTAParityAndZeroAllocs(t *testing.T) {
	// 1. macArray / macParts bit-identical parity against crypto/hmac.
	refMAC := func(key []byte, msg string) [sha256.Size]byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(msg))
		var out [sha256.Size]byte
		h.Sum(out[:0])
		return out
	}
	keys := [][]byte{
		{},
		[]byte("short-key"),
		bytes.Repeat([]byte{0xab}, 64),
		bytes.Repeat([]byte{0xcd}, 100),
	}
	msgs := []string{
		"",
		"Client Key",
		"n=user,r=fyko+d2lbbFgONRv9qkxdawL,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096,c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j",
		strings.Repeat("x", 300),
	}
	for _, k := range keys {
		for _, m := range msgs {
			got := macArray(k, m)
			want := refMAC(k, m)
			if got != want {
				t.Fatalf("macArray mismatch for keyLen=%d msgLen=%d", len(k), len(m))
			}
		}
		gotMulti := macParts(k, "n=u,r=abc", ",", "r=abcxyz,s=AAAA,i=4096", ",", "c=biws,r=abcxyz")
		wantMulti := refMAC(k, "n=u,r=abc,r=abcxyz,s=AAAA,i=4096,c=biws,r=abcxyz")
		if gotMulti != wantMulti {
			t.Fatalf("macParts mismatch for keyLen=%d", len(k))
		}
	}

	// 2. errorTreeAcyclic parity across chains, diamonds, cycles, non-comparable errors, and depth cap.
	if !errorTreeAcyclic(nil) {
		t.Fatal("nil error reported cyclic")
	}
	base := errors.New("root")
	chain4 := fmt.Errorf("a: %w", fmt.Errorf("b: %w", fmt.Errorf("c: %w", base)))
	if !errorTreeAcyclic(chain4) {
		t.Fatal("chain4 reported cyclic")
	}
	chain20 := base
	for i := 0; i < 20; i++ {
		chain20 = fmt.Errorf("w%d: %w", i, chain20)
	}
	if !errorTreeAcyclic(chain20) {
		t.Fatal("chain20 reported cyclic")
	}
	diamond := errors.Join(fmt.Errorf("l: %w", base), fmt.Errorf("r: %w", base))
	if !errorTreeAcyclic(diamond) {
		t.Fatal("shared diamond reported cyclic")
	}
	c1 := &testCycleError{}
	c2 := &testCycleError{next: c1}
	c1.next = c2
	if errorTreeAcyclic(c1) {
		t.Fatal("cycle reported acyclic")
	}
	nonComp := testNonComparableError{tags: []string{"x"}, next: base}
	if !errorTreeAcyclic(nonComp) {
		t.Fatal("non-comparable chain reported cyclic")
	}
	tooDeep := base
	for i := 0; i < maxProtocolErrorTreeNodes+5; i++ {
		tooDeep = &testCycleError{next: tooDeep}
	}
	if errorTreeAcyclic(tooDeep) {
		t.Fatal("over-bound chain accepted")
	}

	// 3. Warm zero-alloc gates.
	key := bytes.Repeat([]byte{0x42}, 32)
	gates := []struct {
		name string
		fn   func()
	}{
		{"mac_array", func() { _ = macArray(key, "Client Key") }},
		{"mac_parts_auth", func() { _ = macParts(key, "n=u,r=abc", ",", "r=abcxyz,s=AAAA,i=4096", ",", "c=biws,r=abcxyz") }},
		{"error_tree_linear_4", func() { _ = errorTreeAcyclic(chain4) }},
		{"error_tree_join_diamond", func() { _ = errorTreeAcyclic(diamond) }},
	}
	for _, g := range gates {
		if allocs := testing.AllocsPerRun(100, g.fn); allocs != 0 {
			t.Fatalf("zero-alloc gate %s failed: %.2f allocs/run", g.name, allocs)
		}
	}
}

func BenchmarkExtendedScramPGError(b *testing.B) {
	key := bytes.Repeat([]byte{0x42}, 32)
	base := errors.New("root")
	chain4 := fmt.Errorf("a: %w", fmt.Errorf("b: %w", fmt.Errorf("c: %w", base)))
	diamond := errors.Join(fmt.Errorf("l: %w", base), fmt.Errorf("r: %w", base))
	c1 := &testCycleError{}
	c2 := &testCycleError{next: c1}
	c1.next = c2

	bare := "n=user,r=fyko"
	sf := "r=fyko3rfc,s=QSXCR+Q6sek8bf92,i=4096"
	wp := "c=biws,r=fyko3rfc"

	b.Run("mac_auth_msg", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = macParts(key, bare, ",", sf, ",", wp)
		}
	})
	b.Run("error_tree_linear_4", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = errorTreeAcyclic(chain4)
		}
	})
	b.Run("error_tree_join_diamond", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = errorTreeAcyclic(diamond)
		}
	})
	b.Run("error_tree_cycle", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = errorTreeAcyclic(c1)
		}
	})
}
