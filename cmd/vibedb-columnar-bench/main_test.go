package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMakeRowDeterministicAndBounded(t *testing.T) {
	r1 := makeRow(42)
	r2 := makeRow(42)
	if r1 != r2 {
		t.Fatalf("makeRow not deterministic: %+v != %+v", r1, r2)
	}
	if r1.Status < 0 || r1.Status >= 8 {
		t.Fatalf("status out of range: %d", r1.Status)
	}
	if r1.Amount < 1.0 || r1.Amount > 999.99 {
		t.Fatalf("amount out of range: %v", r1.Amount)
	}
	if r1.Qty < 1 || r1.Qty > 50 {
		t.Fatalf("qty out of range: %d", r1.Qty)
	}
	if r1.CustomerID < 0 || r1.CustomerID >= 10000 {
		t.Fatalf("customer_id out of range: %d", r1.CustomerID)
	}
}

func TestReadCgroupIOStatAndDelta(t *testing.T) {
	p := filepath.Join(t.TempDir(), "io.stat")
	if err := os.WriteFile(p, []byte("254:0 rbytes=1048576 wbytes=2097152 rios=10 wios=20\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before, okB := readCgroupIOStat(p)
	if !okB {
		t.Fatalf("expected okB=true")
	}
	if err := os.WriteFile(p, []byte("254:0 rbytes=3145728 wbytes=6291456 rios=30 wios=120\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	after, okA := readCgroupIOStat(p)
	if !okA {
		t.Fatalf("expected okA=true")
	}
	d := computeIODelta(before, okB, after, okA, 2_000_000_000)
	if !d.Available || d.Delta.RIOS != 20 || d.Delta.WIOS != 100 || d.ReadIOPS != 10 || d.WriteIOPS != 50 {
		t.Fatalf("unexpected delta: %+v", d)
	}
}

func TestPercentileNS(t *testing.T) {
	if got := percentileNS([]int64{50, 10, 30, 20, 40}, 0.50); got != 30 {
		t.Fatalf("p50 = %d, want 30", got)
	}
	if got := percentileNS([]int64{50, 10, 30, 20, 40}, 0.99); got != 50 {
		t.Fatalf("p99 = %d, want 50", got)
	}
	if got := percentileNS(nil, 0.50); got != 0 {
		t.Fatalf("empty p50 = %d, want 0", got)
	}
}
