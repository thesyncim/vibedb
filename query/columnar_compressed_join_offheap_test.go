package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibemem"
	"github.com/thesyncim/vibemem/memlife"
)

func TestCompressedJoinOffHeapLifecycleAndZeroLeak(t *testing.T) {
	beforeTag := memlife.Snapshot()
	pool := newCompressedJoinOffHeapPool(defaultJoinOffHeapMaxScratchBytes, defaultJoinOffHeapMaxPoolBytes)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
	}()

	s := pool.acquire(0)

	// ByteBuf growth across multiple size classes.
	bb := s.ByteBuf()
	var want []byte
	for i := range 20 {
		chunk := bytes.Repeat([]byte{byte('A' + i)}, 128*(i%5+1))
		got := bb.appendBytes(chunk)
		if !bytes.Equal(got, chunk) {
			t.Fatalf("appendBytes chunk %d mismatch", i)
		}
		want = append(want, chunk...)
	}
	if !bb.isOffHeap() {
		t.Fatal("expected ByteBuf to be backed by off-heap vibemem.Lease")
	}
	if !bytes.Equal(bb.bytes(), want) {
		t.Fatal("ByteBuf contents corrupted across growth")
	}

	// Bitset boundary checks (bits 0, 63, 64, 511, out-of-range).
	bs := s.Bitset()
	bs.Init(512)
	setBits := []int{0, 1, 7, 8, 63, 64, 127, 255, 511}
	for _, bit := range setBits {
		bs.Set(bit)
	}
	bs.Set(-1)
	bs.Set(512)
	bs.Clear(8)
	if bs.Count() != len(setBits)-1 {
		t.Fatalf("bitset count = %d, want %d", bs.Count(), len(setBits)-1)
	}
	for _, bit := range setBits {
		wantSet := bit != 8
		if bs.Has(bit) != wantSet {
			t.Fatalf("bitset Has(%d) = %t, want %t", bit, bs.Has(bit), wantSet)
		}
	}
	if bs.Has(-1) || bs.Has(512) {
		t.Fatal("out-of-range bitset Has returned true")
	}

	// Open-addressed off-heap hash table growth, collision handling, and lookup.
	ht := s.HashTable()
	ht.Init(8)
	const nKeys = 200
	keys := make([]uint64, nKeys)
	for i := range nKeys {
		// Force occasional hash collisions every 17th entry.
		if i > 0 && i%17 == 0 {
			keys[i] = keys[i-1]
		} else {
			keys[i] = uint64(i+1) * 0x9e3779b97f4a7c15
		}
		ht.Insert(keys[i], uint32(i))
	}
	if ht.Len() != nKeys {
		t.Fatalf("hash table len = %d, want %d", ht.Len(), nKeys)
	}
	for i := range nKeys {
		target := uint32(i)
		got, found := ht.Find(keys[i], func(val uint32) bool { return val == target })
		if !found || got != target {
			t.Fatalf("hash table Find(%d) = (%d, %t), want (%d, true)", i, got, found, target)
		}
	}
	if _, found := ht.Find(0xdeadbeefcafebabe, nil); found {
		t.Fatal("hash table reported hit for absent key")
	}

	// sortMatches parity (unsorted with duplicate ProbeRows + dim indices).
	rng := rand.New(rand.NewPCG(42, 7))
	type matchItem struct {
		pair   columnbatch.JoinPair
		dimIdx uint32
	}
	const nMatches = 300
	matched := make([]columnbatch.JoinPair, nMatches)
	expected := make([]matchItem, nMatches)
	for i := range nMatches {
		pr := uint32(rng.IntN(60))
		br := uint32(i)
		dimIdx := uint32(i % 5)
		matched[i] = columnbatch.JoinPair{BuildRow: br, ProbeRow: pr}
		expected[i] = matchItem{pair: matched[i], dimIdx: dimIdx}
		s.appendDimIndex(1, dimIdx)
	}
	slices.SortStableFunc(expected, func(a, b matchItem) int {
		if a.pair.ProbeRow < b.pair.ProbeRow {
			return -1
		}
		if a.pair.ProbeRow > b.pair.ProbeRow {
			return 1
		}
		return 0
	})
	s.sortMatches(matched)
	for i := range nMatches {
		if matched[i] != expected[i].pair || s.dimIndexAt(i) != expected[i].dimIdx {
			t.Fatalf("sortMatches[%d] = (%+v, dim=%d), want (%+v, dim=%d)",
				i, matched[i], s.dimIndexAt(i), expected[i].pair, expected[i].dimIdx)
		}
	}

	if s.LiveBytes() == 0 {
		t.Fatal("expected live off-heap bytes before Release")
	}
	// Reset keeps leases warm.
	liveBeforeReset := s.LiveBytes()
	s.Reset()
	if s.LiveBytes() != liveBeforeReset {
		t.Fatalf("Reset changed LiveBytes %d -> %d", liveBeforeReset, s.LiveBytes())
	}
	if ht.Len() != 0 || bs.Count() != 0 || bb.len() != 0 {
		t.Fatal("Reset did not clear logical state")
	}

	// Idempotent Release frees all off-heap leases cleanly.
	s.Release()
	s.Release()
	if s.LiveBytes() != 0 {
		t.Fatalf("LiveBytes after Release = %d, want 0", s.LiveBytes())
	}
	pool.release(s)
	pool.release(s)

	st := pool.Stats()
	if st.LiveBytes != 0 || st.LiveObjects != 0 || st.DoubleFrees != 0 || st.CanaryViolations != 0 {
		t.Fatalf("allocator leak/violation after release: %+v", st)
	}
	if got := pool.liveBytes.Load(); got != 0 {
		t.Fatalf("pool.liveBytes = %d, want 0", got)
	}
	memlife.AssertDeltaZero(t, beforeTag, memlife.TagQueryScratch)
}

func TestCompressedJoinOffHeapPoolCapAndOversizeDrop(t *testing.T) {
	pool := newCompressedJoinOffHeapPool(256, 512)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
	}()

	// Oversized scratch (> 256 B high-water) must be dropped on return with zero leaks.
	s := pool.acquire(0)
	s.ByteBuf().appendBytes(bytes.Repeat([]byte("X"), 600))
	if s.ByteBuf().isOffHeap() {
		t.Fatal("expected allocation exceeding maxPoolBytes to fall back to Go heap")
	}
	pool.release(s)

	// Force off-heap allocation within maxPoolBytes (512 B) but above maxScratchBytes (256 B).
	s2 := pool.acquire(0)
	s2.ByteBuf().reserve(300) // rounds up to 512 B off-heap
	if !s2.ByteBuf().isOffHeap() {
		t.Fatal("expected 512 B allocation to fit within maxPoolBytes")
	}
	// While s2 holds all 512 B, a concurrent scratch must fall back to Go heap cleanly.
	s3 := pool.acquire(1)
	s3.ByteBuf().appendBytes(bytes.Repeat([]byte("Y"), 128))
	if s3.ByteBuf().isOffHeap() {
		t.Fatal("expected concurrent allocation past maxPoolBytes to fall back to Go heap")
	}
	if !bytes.Equal(s3.ByteBuf().bytes(), bytes.Repeat([]byte("Y"), 128)) {
		t.Fatal("heap fallback bytes corrupted")
	}
	pool.release(s3)
	pool.release(s2)

	if pool.dropped.Load() == 0 {
		t.Fatal("expected oversized scratch to be dropped by memlife.Pool reset hook")
	}
	if st := pool.Stats(); st.LiveBytes != 0 || st.LiveObjects != 0 {
		t.Fatalf("expected LiveBytes=0 LiveObjects=0 after pool release, got %+v", st)
	}
	if got := pool.liveBytes.Load(); got != 0 {
		t.Fatalf("pool.liveBytes = %d, want 0", got)
	}
}

func TestCompressedJoinOffHeapWarmAllocs(t *testing.T) {
	pool := newCompressedJoinOffHeapPool(defaultJoinOffHeapMaxScratchBytes, defaultJoinOffHeapMaxPoolBytes)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
	}()

	const nMatches = 64
	srcPairs := make([]columnbatch.JoinPair, nMatches)
	workPairs := make([]columnbatch.JoinPair, nMatches)
	for i := range nMatches {
		srcPairs[i] = columnbatch.JoinPair{BuildRow: uint32(i), ProbeRow: uint32(nMatches - 1 - i)}
	}

	// Warm up both memlife.Pool and vibemem extent bins.
	runOnce := func() {
		copy(workPairs, srcPairs)
		s := pool.acquire(0)
		s.appendDimIndex(nMatches, 1)
		s.sortMatches(workPairs)
		bs := s.Bitset()
		bs.Init(128)
		bs.Set(63)
		ht := s.HashTable()
		ht.Init(16)
		ht.Insert(0x12345678, 7)
		pool.release(s)
	}
	for range 4 {
		runOnce()
	}

	if !isRaceDetector() && !vibemem.MemguardEnabled() {
		allocs := alloctest.PerRun(50, runOnce)
		if allocs != 0 {
			t.Fatalf("warm acquire/use/release allocated %.1f allocs/run, want 0", allocs)
		}
	}
	// Direct Reset reuse must also stay at 0 allocs/op.
	s := pool.acquire(0)
	s.appendDimIndex(nMatches, 2)
	s.Bitset().Init(128)
	s.HashTable().Init(16)
	if !isRaceDetector() && !vibemem.MemguardEnabled() {
		allocs := alloctest.PerRun(50, func() {
			copy(workPairs, srcPairs)
			s.Reset()
			s.appendDimIndex(nMatches, 2)
			s.sortMatches(workPairs)
			s.Bitset().Init(128)
			s.Bitset().Set(63)
			s.HashTable().Init(16)
			s.HashTable().Insert(0x12345678, 7)
		})
		if allocs != 0 {
			t.Fatalf("warm Reset reuse allocated %.1f allocs/run, want 0", allocs)
		}
	}
	pool.release(s)
	if st := pool.Stats(); st.LiveBytes != 0 || st.LiveObjects != 0 {
		t.Fatalf("expected zero live bytes/objects, got %+v", st)
	}
}

func TestCompressedJoinOffHeapParityMultiPartition(t *testing.T) {
	beforeAcq := defaultCompressedJoinOffHeapPool.acquires.Load()
	beforeRel := defaultCompressedJoinOffHeapPool.releases.Load()

	logSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
	dimSpecs := []columnbatch.ColSpec{
		{Name: "name", Type: columnbatch.TypeBytes},
		{Name: "tier", Type: columnbatch.TypeInt64},
	}

	dimTbl := openTestWideTable(t, "offheap_services", dimSpecs)
	svcs := []string{"auth", "billing", "catalog", "gateway"}
	tiers := []int64{1, 1, 2, 3}
	var dimWB columnbatch.WideBatch
	dimWB.ResetSchema(dimSpecs...)
	dimKeys := make([][]byte, len(svcs))
	dimArena := make([]byte, len(svcs)*8)
	for i, s := range svcs {
		binary.BigEndian.PutUint64(dimArena[i*8:i*8+8], uint64(i+1))
		dimKeys[i] = dimArena[i*8 : i*8+8 : i*8+8]
		dimWB.Cols[0].AppendWideString(s)
		dimWB.Cols[1].AppendWideInt64(tiers[i])
	}
	dimWB.Rows = len(svcs)
	if err := dimTbl.PutColumnarWideBatch(dimKeys, &dimWB, []int{0}, []int{0}); err != nil {
		t.Fatalf("PutColumnarWideBatch dim: %v", err)
	}
	dimSnap, err := dimTbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer dimSnap.Close()

	factSnaps := make([]*durable.Snapshot, 4)
	var projectedIDs []int64
	expectedTierCount := map[int64]int64{}
	expectedTierSum := map[int64]float64{}
	svcToTier := map[string]int64{"auth": 1, "billing": 1, "catalog": 2, "gateway": 3}

	for p := 0; p < 4; p++ {
		tbl := openTestWideTable(t, fmt.Sprintf("offheap_facts_%d", p), logSpecs)
		baseTS := int64(p) * 3_600_000
		keys, wb := buildMultiPartLogBlock(512, baseTS, p, "billing", "ok", false)
		for r := 0; r < wb.Rows; r++ {
			ts := wb.Cols[1].I64[r]
			status := wb.Cols[4].I64[r]
			if ts >= 3_600_000 && status >= 500 && !wb.Cols[2].IsNull(r) {
				svc := string(wb.Cols[2].Bytes(r))
				if tier, ok := svcToTier[svc]; ok {
					expectedTierCount[tier]++
					if tier >= 2 {
						projectedIDs = append(projectedIDs, wb.Cols[0].I64[r])
					}
					expectedTierSum[tier] += wb.Cols[5].F64[r]
				}
			}
		}
		if err := tbl.PutColumnarWideBatch(keys, wb, []int{2, 3, 1}, []int{2, 3, 6}); err != nil {
			t.Fatalf("PutColumnarWideBatch fact %d: %v", p, err)
		}
		sn, err := tbl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sn.Close() })
		factSnaps[p] = sn
	}

	var exec Exec
	defer exec.Release()

	// 1. Grouped aggregate across multiple partitions.
	spec := CompressedJoinSpec{
		FactSnaps: factSnaps,
		FactCol:   2,
		FactPreds: []CompressedPredicate{
			{Kind: PredInt64Range, Col: 1, LoI64: 3_600_000, HasLo: true},
			{Kind: PredInt64Range, Col: 4, LoI64: 500, HasLo: true},
		},
		DimSnaps:  []*durable.Snapshot{dimSnap},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 1,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "tier", Kind: JoinOutputGroupKey, Side: 1, Col: 1},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "avg_lat", Kind: JoinOutputAvg, Side: 0, Col: 5},
		},
		Order:   []CompressedJoinOrder{{OutCol: 0, Desc: false}},
		Workers: 4,
	}
	if _, handled, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !handled {
		t.Fatalf("grouped join handled=%t err=%v", handled, err)
	}
	if exec.Result.RowCount != len(expectedTierCount) {
		t.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, len(expectedTierCount))
	}
	for r := 0; r < exec.Result.RowCount; r++ {
		tier, _ := exec.Result.Columns[0].Cells[r].Int64()
		cnt, _ := exec.Result.Columns[1].Cells[r].Int64()
		avg, _ := exec.Result.Columns[2].Cells[r].Float64()
		wantCnt := expectedTierCount[tier]
		wantAvg := expectedTierSum[tier] / float64(wantCnt)
		if cnt != wantCnt || math.Abs(avg-wantAvg) > 1e-9 {
			t.Fatalf("tier %d got (cnt=%d, avg=%v), want (cnt=%d, avg=%v)", tier, cnt, avg, wantCnt, wantAvg)
		}
	}

	// 2. Repeated dim partitions exercise off-heap dimIndices + sortMatches across dim blocks.
	spec.Grouped = false
	spec.DimPreds = []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: 2, HasLo: true}}
	spec.DimSnaps = append(spec.DimSnaps, dimSnap)
	spec.Outputs = []CompressedJoinOutput{
		{Header: "id", Kind: JoinOutputGroupKey, Side: 0, Col: 0},
		{Header: "tier", Kind: JoinOutputGroupKey, Side: 1, Col: 1},
	}
	spec.HasLimit, spec.Limit, spec.Offset = true, 9, 3
	if _, handled, err := CompressedDictEquiJoinInto(&exec, spec); err != nil || !handled {
		t.Fatalf("projection join handled=%t err=%v", handled, err)
	}
	if exec.Result.RowCount != spec.Limit || exec.Stats.JoinPairs != uint64(2*len(projectedIDs)) {
		t.Fatalf("rows=%d pairs=%d want %d and %d", exec.Result.RowCount, exec.Stats.JoinPairs, spec.Limit, 2*len(projectedIDs))
	}
	for i, cell := range exec.Result.Columns[0].Cells {
		if id, ok := cell.Int64(); !ok || id != projectedIDs[(spec.Offset+i)/2] {
			t.Fatalf("row %d: unexpected fact id %d", i, id)
		}
	}

	// 3. Default pool must have handled probes and leaked zero bytes.
	afterAcq := defaultCompressedJoinOffHeapPool.acquires.Load()
	afterRel := defaultCompressedJoinOffHeapPool.releases.Load()
	if afterAcq <= beforeAcq {
		t.Fatalf("expected defaultCompressedJoinOffHeapPool acquires to increase: %d -> %d", beforeAcq, afterAcq)
	}
	if afterAcq-beforeAcq != afterRel-beforeRel {
		t.Fatalf("mismatched acquire/release delta: acq=%d rel=%d", afterAcq-beforeAcq, afterRel-beforeRel)
	}
	if st := defaultCompressedJoinOffHeapPool.Stats(); st.LiveBytes != 0 || st.LiveObjects != 0 || st.DoubleFrees != 0 {
		t.Fatalf("defaultCompressedJoinOffHeapPool leak/violation: %+v", st)
	}
}

func TestCompressedJoinOffHeapMemguardCompatibility(t *testing.T) {
	pool := newCompressedJoinOffHeapPool(defaultJoinOffHeapMaxScratchBytes, defaultJoinOffHeapMaxPoolBytes)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
	}()

	// Exercise repeated acquire/grow/reset/release cycles so -tags memguard
	// verifies guard pages, quarantine, and zero leaks on Close().
	for round := range 8 {
		s := pool.acquire(round)
		payload := bytes.Repeat([]byte{byte(0x30 + round)}, 256*(round+1))
		s.ByteBuf().appendBytes(payload)
		if !bytes.Equal(s.ByteBuf().bytes(), payload) {
			t.Fatalf("round %d byte payload mismatch", round)
		}
		bs := s.Bitset()
		bs.Init(100 + round*37)
		bs.Set(0)
		bs.Set(99 + round*37)
		if bs.Count() != 2 {
			t.Fatalf("round %d bitset count = %d, want 2", round, bs.Count())
		}
		ht := s.HashTable()
		ht.Init(16)
		for i := range 32 + round*8 {
			ht.Insert(uint64(i+1)*2654435761, uint32(i))
		}
		pairs := make([]columnbatch.JoinPair, 33)
		for i := range pairs {
			pairs[i] = columnbatch.JoinPair{BuildRow: uint32(i), ProbeRow: uint32(len(pairs) - i)}
			s.appendDimIndex(1, uint32(i%3))
		}
		s.sortMatches(pairs)
		if pairs[0].ProbeRow != 1 || pairs[len(pairs)-1].ProbeRow != uint32(len(pairs)) {
			t.Fatalf("round %d sortMatches endpoints unexpected: %+v .. %+v", round, pairs[0], pairs[len(pairs)-1])
		}
		s.Reset()
		pool.release(s)
	}

	if st := pool.Stats(); st.LiveBytes != 0 || st.LiveObjects != 0 || st.DoubleFrees != 0 || st.CanaryViolations != 0 {
		t.Fatalf("memguard compat stats violation: %+v", st)
	}
	if vibemem.MemguardEnabled() {
		t.Logf("verified under -tags memguard (quarantine active)")
	}
}
