package pgwire

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibekit/serviceerrors"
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
	// errorTreeAcyclic parity across chains, diamonds, cycles, non-comparable errors, and depth cap.
	if !serviceerrors.ErrorTreeAcyclic(nil) {
		t.Fatal("nil error reported cyclic")
	}
	base := errors.New("root")
	chain4 := fmt.Errorf("a: %w", fmt.Errorf("b: %w", fmt.Errorf("c: %w", base)))
	if !serviceerrors.ErrorTreeAcyclic(chain4) {
		t.Fatal("chain4 reported cyclic")
	}
	chain20 := base
	for i := 0; i < 20; i++ {
		chain20 = fmt.Errorf("w%d: %w", i, chain20)
	}
	if !serviceerrors.ErrorTreeAcyclic(chain20) {
		t.Fatal("chain20 reported cyclic")
	}
	diamond := errors.Join(fmt.Errorf("l: %w", base), fmt.Errorf("r: %w", base))
	if !serviceerrors.ErrorTreeAcyclic(diamond) {
		t.Fatal("shared diamond reported cyclic")
	}
	c1 := &testCycleError{}
	c2 := &testCycleError{next: c1}
	c1.next = c2
	if serviceerrors.ErrorTreeAcyclic(c1) {
		t.Fatal("cycle reported acyclic")
	}
	nonComp := testNonComparableError{tags: []string{"x"}, next: base}
	if !serviceerrors.ErrorTreeAcyclic(nonComp) {
		t.Fatal("non-comparable chain reported cyclic")
	}
	tooDeep := base
	for i := 0; i < maxProtocolErrorTreeNodes+5; i++ {
		tooDeep = &testCycleError{next: tooDeep}
	}
	if serviceerrors.ErrorTreeAcyclic(tooDeep) {
		t.Fatal("over-bound chain accepted")
	}

	// Warm zero-alloc gates.
	gates := []struct {
		name string
		fn   func()
	}{
		{"error_tree_linear_4", func() { _ = serviceerrors.ErrorTreeAcyclic(chain4) }},
		{"error_tree_join_diamond", func() { _ = serviceerrors.ErrorTreeAcyclic(diamond) }},
	}
	for _, g := range gates {
		if allocs := testing.AllocsPerRun(100, g.fn); allocs != 0 {
			t.Fatalf("zero-alloc gate %s failed: %.2f allocs/run", g.name, allocs)
		}
	}
}

func BenchmarkExtendedScramPGError(b *testing.B) {
	base := errors.New("root")
	chain4 := fmt.Errorf("a: %w", fmt.Errorf("b: %w", fmt.Errorf("c: %w", base)))
	diamond := errors.Join(fmt.Errorf("l: %w", base), fmt.Errorf("r: %w", base))
	c1 := &testCycleError{}
	c2 := &testCycleError{next: c1}
	c1.next = c2

	b.Run("error_tree_linear_4", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = serviceerrors.ErrorTreeAcyclic(chain4)
		}
	})
	b.Run("error_tree_join_diamond", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = serviceerrors.ErrorTreeAcyclic(diamond)
		}
	})
	b.Run("error_tree_cycle", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = serviceerrors.ErrorTreeAcyclic(c1)
		}
	})
}
