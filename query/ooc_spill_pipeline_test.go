package query

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestOOCSpillPipelineZeroUnsafe(t *testing.T) {
	data, err := os.ReadFile("ooc_spill_pipeline.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"unsafe"`) {
		t.Fatal("ooc_spill_pipeline.go must not import unsafe")
	}
}

func refJoinGroupByOrderBy(build, probe []OOCRowKV, combine func(k, bv, pv int64) int64, limit int) []OOCAggRow {
	bMap := make(map[int64][]int64, len(build))
	for _, r := range build {
		bMap[r.Key] = append(bMap[r.Key], r.Val)
	}
	agg := make(map[int64]OOCAggRow)
	for _, pr := range probe {
		for _, bv := range bMap[pr.Key] {
			v := pr.Val
			if combine != nil {
				v = combine(pr.Key, bv, pr.Val)
			}
			cur, ok := agg[pr.Key]
			if !ok {
				agg[pr.Key] = OOCAggRow{Key: pr.Key, Count: 1, Sum: v, Min: v, Max: v}
				continue
			}
			cur.Count++
			cur.Sum += v
			if v < cur.Min {
				cur.Min = v
			}
			if v > cur.Max {
				cur.Max = v
			}
			agg[pr.Key] = cur
		}
	}
	out := make([]OOCAggRow, 0, len(agg))
	for _, g := range agg {
		out = append(out, g)
	}
	slices.SortFunc(out, func(a, b OOCAggRow) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func TestOOCSpillPipelineParityAndHardCap(t *testing.T) {
	dir := t.TempDir()
	pipe, err := NewOOCPipeline(dir, OOCNodeMem4MiB)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := pipe.Close(); err != nil {
			t.Fatal(err)
		}
		rem, err := OOCRemainingTempFiles(dir)
		if err != nil || rem != 0 {
			t.Fatalf("temp files leaked: rem=%d err=%v", rem, err)
		}
	}()

	build := make([]OOCRowKV, 20_000)
	for i := range build {
		build[i] = OOCRowKV{Key: int64((i * 17) % 5000), Val: int64(i % 100)}
	}
	probe := make([]OOCRowKV, 60_000)
	for i := range probe {
		probe[i] = OOCRowKV{Key: int64((i * 31) % 6000), Val: int64((i%200 - 100))}
	}
	combine := func(_, bv, pv int64) int64 { return bv + pv }
	sliceStream := func(rows []OOCRowKV) func(func(OOCRowKV) bool) error {
		return func(yield func(OOCRowKV) bool) error {
			for _, r := range rows {
				if !yield(r) {
					return nil
				}
			}
			return nil
		}
	}

	var got []OOCAggRow
	stats, err := pipe.JoinGroupByOrderBy(
		context.Background(),
		sliceStream(build),
		sliceStream(probe),
		combine,
		0,
		func(r OOCAggRow) { got = append(got, r) },
	)
	if err != nil {
		t.Fatal(err)
	}
	if stats.PeakAllocated > OOCNodeMem4MiB {
		t.Fatalf("PeakAllocated=%d exceeded hard cap %d", stats.PeakAllocated, OOCNodeMem4MiB)
	}
	if stats.ActiveFiles != 0 {
		t.Fatalf("ActiveFiles=%d want 0", stats.ActiveFiles)
	}
	want := refJoinGroupByOrderBy(build, probe, combine, 0)
	if !slices.Equal(got, want) {
		t.Fatalf("parity mismatch: got len=%d want len=%d", len(got), len(want))
	}

	// Verify LIMIT early stop.
	var gotLim []OOCAggRow
	if _, err := pipe.JoinGroupByOrderBy(
		context.Background(),
		sliceStream(build),
		sliceStream(probe),
		combine,
		25,
		func(r OOCAggRow) { gotLim = append(gotLim, r) },
	); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotLim, want[:25]) {
		t.Fatalf("LIMIT parity mismatch: got=%d want=25", len(gotLim))
	}
}

func TestOOCSpillPipelineCancelAndCRC32CFailClosed(t *testing.T) {
	dir := t.TempDir()
	pipe, err := NewOOCPipeline(dir, OOCNodeMem4MiB)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Cancellation mid-stream returns context.Canceled and leaks zero temp files.
	ctx, cancel := context.WithCancel(context.Background())
	cancelledStream := func(yield func(OOCRowKV) bool) error {
		for i := range 200_000 {
			if i == 1000 {
				cancel()
			}
			if !yield(OOCRowKV{Key: int64(i), Val: int64(i)}) {
				return nil
			}
		}
		return nil
	}
	if _, err := pipe.GroupBy(ctx, cancelledStream, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := pipe.OrderBy(ctx, cancelledStream, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on OrderBy, got %v", err)
	}

	// 2. Streaming scan enforces hard budget and cancellation.
	var scanned uint64
	if _, err := pipe.StreamScanBatches(context.Background(), func(yield func(OOCRowKV) bool) error {
		for i := range 1000 {
			if !yield(OOCRowKV{Key: int64(i), Val: 1}) {
				return nil
			}
		}
		return nil
	}, 128, func(batch []OOCRowKV) error {
		scanned += uint64(len(batch))
		return nil
	}); err != nil || scanned != 1000 {
		t.Fatalf("StreamScanBatches scanned=%d err=%v", scanned, err)
	}

	// 3. Bit-flip CRC32C and truncation fail closed on VerifySpillFile.
	sf, err := pipe.Store().CreateFile()
	if err != nil {
		t.Fatal(err)
	}
	raw := oocEncodeKVColumnar(nil, []int64{1, 2, 3, 4}, []int64{10, 20, 30, 40})
	if err := sf.WriteBlock(vsp1KindKV64, 4, raw); err != nil {
		t.Fatal(err)
	}
	if rows, err := pipe.VerifySpillFile(sf, vsp1KindKV64); err != nil || rows != 4 {
		t.Fatalf("VerifySpillFile clean failed: rows=%d err=%v", rows, err)
	}
	// Flip a byte inside the file and verify fail-closed CRC32C rejection.
	data, err := os.ReadFile(sf.Path())
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-2] ^= 0x01
	if err := os.WriteFile(sf.Path(), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := pipe.VerifySpillFile(sf, vsp1KindKV64); !errors.Is(err, ErrOOCSpillCorrupt) {
		t.Fatalf("expected ErrOOCSpillCorrupt on bit flip, got %v", err)
	}
	// Truncate file and verify fail-closed truncation error.
	if err := os.WriteFile(sf.Path(), data[:10], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := pipe.VerifySpillFile(sf, vsp1KindKV64); !errors.Is(err, ErrOOCSpillTruncated) {
		t.Fatalf("expected ErrOOCSpillTruncated on truncation, got %v", err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatal(err)
	}
	rem, err := OOCRemainingTempFiles(dir)
	if err != nil || rem != 0 {
		t.Fatalf("temp files leaked after Close: rem=%d err=%v", rem, err)
	}
}

func TestOOCSpillPipeline1MHardCap(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 1M-row out-of-core cap proof in short mode")
	}
	for _, capBytes := range []int64{OOCNodeMem4MiB, OOCNodeMem16MiB} {
		dir := t.TempDir()
		pipe, err := NewOOCPipeline(dir, capBytes)
		if err != nil {
			t.Fatal(err)
		}
		const n = 1_000_000
		stream := func(yield func(OOCRowKV) bool) error {
			for i := range n {
				if !yield(OOCRowKV{Key: int64((i * 2654435761) & 0x7ffff), Val: int64(i & 15)}) {
					return nil
				}
			}
			return nil
		}
		stats, err := pipe.GroupBy(context.Background(), stream, nil)
		if err != nil {
			_ = pipe.Close()
			t.Fatalf("cap=%d GroupBy failed: %v", capBytes, err)
		}
		if stats.PeakAllocated > capBytes {
			_ = pipe.Close()
			t.Fatalf("cap=%d PeakAllocated=%d exceeded limit", capBytes, stats.PeakAllocated)
		}
		if stats.RowsEmitted != 524_288 { // 0x7ffff + 1 distinct keys
			_ = pipe.Close()
			t.Fatalf("cap=%d distinct groups=%d want 524288", capBytes, stats.RowsEmitted)
		}
		if err := pipe.Close(); err != nil {
			t.Fatal(err)
		}
		rem, err := OOCRemainingTempFiles(dir)
		if err != nil || rem != 0 {
			t.Fatalf("cap=%d leaked temp files: rem=%d err=%v", capBytes, rem, err)
		}
	}
}

func BenchmarkOOCSpillPipelineGroupBy(b *testing.B) {
	for _, tc := range []struct {
		name string
		cap  int64
	}{
		{"4MiB", OOCNodeMem4MiB},
		{"16MiB", OOCNodeMem16MiB},
	} {
		b.Run(tc.name, func(b *testing.B) {
			const n = 200_000
			stream := func(yield func(OOCRowKV) bool) error {
				for i := range n {
					if !yield(OOCRowKV{Key: int64((i * 2654435761) & 0x1ffff), Val: int64(i & 31)}) {
						return nil
					}
				}
				return nil
			}
			b.ReportAllocs()
			for range b.N {
				dir := b.TempDir()
				pipe, err := NewOOCPipeline(dir, tc.cap)
				if err != nil {
					b.Fatal(err)
				}
				st, err := pipe.GroupBy(context.Background(), stream, nil)
				if err != nil {
					b.Fatal(err)
				}
				if st.PeakAllocated > tc.cap {
					b.Fatalf("PeakAllocated=%d > cap=%d", st.PeakAllocated, tc.cap)
				}
				_ = pipe.Close()
			}
		})
	}
}
