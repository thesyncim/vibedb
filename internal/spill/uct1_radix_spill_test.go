package spill

import (
	"errors"
	"math/rand/v2"
	"os"
	"testing"
)

func TestUCT1RadixSpillParityBudgetAndCleanup(t *testing.T) {
	const (
		rows   = 65536
		budget = 128 << 10 // 128 KiB hard cap forces many compressed spills!
	)
	sp, err := NewUCT1RadixSpiller(UCT1SpillConfig{
		Partitions:     16,
		MemBudgetBytes: budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := sp.dir
	defer func() { _ = sp.Close() }()

	type agg struct {
		cnt int64
		sum int64
	}
	want := make(map[int64]agg, 512)
	rng := rand.New(rand.NewPCG(20261224, 7777))
	for i := range rows {
		k := int64(rng.IntN(512))
		v := int64((i%100)*5 + 10)
		if err := sp.Append(k, v); err != nil {
			t.Fatal(err)
		}
		a := want[k]
		a.cnt++
		a.sum += v
		want[k] = a
	}
	if err := sp.Flush(); err != nil {
		t.Fatal(err)
	}
	st := sp.Stats()
	if st.PeakBufferedBytes > budget {
		t.Fatalf("PeakBufferedBytes=%d exceeded budget=%d", st.PeakBufferedBytes, budget)
	}
	if st.BlocksSpilled == 0 || st.CompressionRatio() <= 1.0 {
		t.Fatalf("expected compressed spill blocks, got stats=%+v ratio=%.2f", st, st.CompressionRatio())
	}
	t.Logf("UCT1 spill stats: rows=%d raw=%d B spilled=%d B ratio=%.2fx blocks=%d peakBuf=%d B",
		st.RowsWritten, st.RawBytes, st.SpilledBytes, st.CompressionRatio(), st.BlocksSpilled, st.PeakBufferedBytes)

	got := make(map[int64]agg, 512)
	for p := range sp.PartitionCount() {
		if err := sp.ReadPartition(p, func(keys, vals []int64, _ [][]byte) error {
			for i := range keys {
				a := got[keys[i]]
				a.cnt++
				a.sum += vals[i]
				got[keys[i]] = a
			}
			return nil
		}); err != nil {
			t.Fatalf("ReadPartition(%d): %v", p, err)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("group count mismatch: got=%d want=%d", len(got), len(want))
	}
	for k, w := range want {
		if g := got[k]; g != w {
			t.Fatalf("key=%d mismatch: got=%+v want=%+v", k, g, w)
		}
	}

	if err := sp.Close(); err != nil {
		t.Fatal(err)
	}
	// Automatic cleanup check.
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("spill dir %s still exists after Close", dir)
	}
	// Fail-closed after Close.
	if err := sp.Append(1, 2); !errors.Is(err, ErrUCTSpillClosed) {
		t.Fatalf("expected ErrUCTSpillClosed, got %v", err)
	}
}

func TestUCT1RadixSpillWithPayloadsAndFailClosedCorruption(t *testing.T) {
	sp, err := NewUCT1RadixSpiller(UCT1SpillConfig{
		Partitions:     4,
		MemBudgetBytes: 32 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sp.Close() }()

	samples := [][]byte{
		[]byte("region-us-east-1/service-alpha"),
		[]byte("region-eu-west-1/service-beta"),
		[]byte("region-ap-south-1/service-gamma"),
		[]byte("region-us-west-2/service-delta"),
	}
	wantPay := make(map[int64]string, 2000)
	for i := range 2000 {
		k := int64(i)
		p := samples[i%len(samples)]
		if err := sp.AppendKV(k, int64(i*3), p); err != nil {
			t.Fatal(err)
		}
		wantPay[k] = string(p)
	}
	if err := sp.Flush(); err != nil {
		t.Fatal(err)
	}

	seen := 0
	for p := range sp.PartitionCount() {
		if err := sp.ReadPartition(p, func(keys, vals []int64, payloads [][]byte) error {
			for i, k := range keys {
				if vals[i] != k*3 || string(payloads[i]) != wantPay[k] {
					t.Fatalf("row mismatch k=%d val=%d pay=%q", k, vals[i], payloads[i])
				}
				seen++
			}
			return nil
		}); err != nil {
			t.Fatalf("ReadPartition(%d): %v", p, err)
		}
	}
	if seen != 2000 {
		t.Fatalf("seen=%d want 2000", seen)
	}

	// Single-bit flip in partition 0 must be rejected fail-closed!
	path0 := sp.PartitionPath(0)
	data, err := os.ReadFile(path0)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0x01
	if err := os.WriteFile(path0, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sp.ReadPartition(0, func(_, _ []int64, _ [][]byte) error { return nil }); !errors.Is(err, ErrUCTSpillCorrupt) {
		t.Fatalf("expected ErrUCTSpillCorrupt on bit flip, got %v", err)
	}
	// Truncation must also fail closed.
	if err := os.WriteFile(path0, data[:10], 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sp.ReadPartition(0, func(_, _ []int64, _ [][]byte) error { return nil }); !errors.Is(err, ErrUCTSpillCorrupt) {
		t.Fatalf("expected ErrUCTSpillCorrupt on truncation, got %v", err)
	}
}

func BenchmarkUCT1RadixSpill262k(b *testing.B) {
	const rows = 262144
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	rng := rand.New(rand.NewPCG(42, 99))
	for i := range rows {
		keys[i] = int64(rng.IntN(4096))
		vals[i] = int64((i%64)*100 + 50)
	}
	b.ResetTimer()
	for range b.N {
		sp, err := NewUCT1RadixSpiller(UCT1SpillConfig{
			Partitions:     16,
			MemBudgetBytes: 512 << 10,
		})
		if err != nil {
			b.Fatal(err)
		}
		for i := range rows {
			if err := sp.Append(keys[i], vals[i]); err != nil {
				b.Fatal(err)
			}
		}
		if err := sp.Flush(); err != nil {
			b.Fatal(err)
		}
		st := sp.Stats()
		b.ReportMetric(st.CompressionRatio(), "x_ratio")
		b.ReportMetric(float64(st.SpilledBytes)/float64(rows), "B/row")
		_ = sp.Close()
	}
}
