package durable

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestLane32CHistogramBucketExact(t *testing.T) {
	cases := []struct {
		v    uint64
		want int
	}{
		{0, 0},
		{1, 1},
		{2, 2},
		{16, 2},
		{17, 3},
		{256, 3},
		{257, 4},
		{4096, 4},
		{4097, 5},
		{1<<63 - 1, 17},
		{^uint64(0), 17},
	}
	for _, tc := range cases {
		if got := statsHistogramBucket(tc.v); got != tc.want {
			t.Fatalf("statsHistogramBucket(%d) = %d, want %d", tc.v, got, tc.want)
		}
	}
	var h atomicStatsHistogram
	for _, tc := range cases {
		h.observe(tc.v)
	}
	snap := h.snapshot()
	if snap.Count != uint64(len(cases)) || snap.Max != ^uint64(0) {
		t.Fatalf("unexpected snapshot: count=%d max=%d", snap.Count, snap.Max)
	}
}

func TestLane32CZeroAllocHelpers(t *testing.T) {
	// runCut.setFloors reuses floorArena across invocations with zero allocs.
	cut := runCut{
		parts: []runPart{
			{first: []byte("k00000"), last: []byte("k00099")},
			{first: []byte("k00100"), last: []byte("k00199")},
			{first: []byte("k00200"), last: []byte("k00299")},
			{first: []byte("k00300"), last: []byte("k00399")},
		},
	}
	if err := cut.setFloors(); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := cut.setFloors(); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("runCut.setFloors allocated %v times/run", allocs)
	}

	// appendStructuralFreeLocalIDs allocates nothing with caller stack buffer.
	leaves := make([]structuralLeaf, 16)
	for i := range leaves {
		leaves[i].localID = uint16(i * 2)
	}
	var idStack [16]uint16
	if allocs := testing.AllocsPerRun(100, func() {
		ids, ok := appendStructuralFreeLocalIDs(idStack[:0], leaves, 8)
		if !ok || len(ids) != 8 {
			t.Fatalf("appendStructuralFreeLocalIDs: ok=%v len=%d", ok, len(ids))
		}
	}); allocs != 0 {
		t.Fatalf("appendStructuralFreeLocalIDs allocated %v times/run", allocs)
	}

	// primaryBatchTopologyLowerBound allocates nothing.
	rows := make([]storeio.CommonPrimaryLeafRecord, 64)
	for i := range rows {
		rows[i].Key = fmt.Appendf(nil, "k%06d", i*2)
	}
	needle := []byte("k000063")
	if allocs := testing.AllocsPerRun(100, func() {
		if got := primaryBatchTopologyLowerBound(rows, 0, needle); got != 32 {
			t.Fatalf("lowerBound = %d, want 32", got)
		}
	}); allocs != 0 {
		t.Fatalf("primaryBatchTopologyLowerBound allocated %v times/run", allocs)
	}

	// statsHistogramBucket / observe allocate nothing.
	var h atomicStatsHistogram
	if allocs := testing.AllocsPerRun(100, func() {
		h.observe(4097)
	}); allocs != 0 {
		t.Fatalf("atomicStatsHistogram.observe allocated %v times/run", allocs)
	}
}

func BenchmarkLane32CStatsHistogramObserve(b *testing.B) {
	var h atomicStatsHistogram
	b.ReportAllocs()
	for i := range b.N {
		h.observe(uint64(i&0xffff) + 1)
	}
}

func BenchmarkLane32CRunCutSetFloors(b *testing.B) {
	cut := runCut{
		parts: make([]runPart, 8),
	}
	for i := range cut.parts {
		cut.parts[i] = runPart{
			first: fmt.Appendf(nil, "tenant-%04d-key-%08d", i, i*100),
			last:  fmt.Appendf(nil, "tenant-%04d-key-%08d", i, i*100+99),
		}
	}
	if err := cut.setFloors(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := cut.setFloors(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane32CAppendStructuralFreeLocalIDs(b *testing.B) {
	leaves := make([]structuralLeaf, 64)
	for i := range leaves {
		leaves[i].localID = uint16(i * 3)
	}
	var idStack [16]uint16
	b.ReportAllocs()
	for range b.N {
		ids, ok := appendStructuralFreeLocalIDs(idStack[:0], leaves, 8)
		if !ok || len(ids) != 8 {
			b.Fatal("unexpected free IDs")
		}
	}
}

func BenchmarkLane32CTopologyLowerBound(b *testing.B) {
	rows := make([]storeio.CommonPrimaryLeafRecord, 256)
	for i := range rows {
		rows[i].Key = fmt.Appendf(nil, "k%08d", i*2)
	}
	needle := []byte("k00000315")
	b.ReportAllocs()
	for range b.N {
		if got := primaryBatchTopologyLowerBound(rows, 0, needle); got != 158 {
			b.Fatalf("got %d", got)
		}
	}
}
