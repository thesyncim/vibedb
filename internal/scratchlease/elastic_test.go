package scratchlease

import (
	"runtime"
	"testing"
)

func TestElasticBounded(t *testing.T) {
	var p Elastic[int]
	var xs [65]int
	if p.Put(nil) || p.Get() != nil {
		t.Fatal("nonempty zero value")
	}
	for i := range xs {
		if p.Put(&xs[i]) != (i < 64) {
			t.Fatalf("unexpected retention at %d", i)
		}
	}
	runtime.GC()
	for i := 63; i >= 0; i-- {
		if p.Get() != &xs[i] {
			t.Fatalf("miss at %d", i)
		}
	}
	if p.Get() != nil {
		t.Fatal("checkout left retained pointers")
	}
}

func TestWithFirstSurge(t *testing.T) {
	var p WithFirst[[32]byte]
	var leases [64]*[32]byte
	if n := testing.AllocsPerRun(100, func() {
		for i := range leases {
			b := p.Acquire()
			if *b != [32]byte{} {
				t.Fatal("uncleared lease")
			}
			b[0] = byte(i + 1)
			leases[i] = b
		}
		for i, b := range leases {
			if b[0] != byte(i+1) {
				t.Fatal("shared lease")
			}
			p.Release(b)
		}
	}); n != 0 {
		t.Fatalf("64 warm leases: %g allocations", n)
	}
}
