package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
)

func typeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map,
		reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return typeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestLearnedStripeIndexLayout(t *testing.T) {
	typ := reflect.TypeOf(learnedStripeIndex{})
	if typ.Size() > 192 {
		t.Fatalf("learnedStripeIndex size = %d bytes, want <= 192", typ.Size())
	}
	if typeContainsPointer(typ) {
		t.Fatal("learnedStripeIndex must contain zero Go pointers")
	}
	segTyp := reflect.TypeOf(learnedStripeSegment{})
	if typeContainsPointer(segTyp) {
		t.Fatal("learnedStripeSegment must contain zero Go pointers")
	}
	t.Logf("learnedStripeIndex size=%d bytes, segment size=%d bytes, maxSegments=%d",
		typ.Size(), segTyp.Size(), learnedStripeMaxSegments)
}

func TestLearnedProjections(t *testing.T) {
	// Signed int64 order-preserving projection.
	vals := []int64{math.MinInt64, math.MinInt64 + 1, -1_000_000, -1, 0, 1, 1_000_000, math.MaxInt64 - 1, math.MaxInt64}
	for i := 1; i < len(vals); i++ {
		if learnedProjectInt64(vals[i-1]) >= learnedProjectInt64(vals[i]) {
			t.Fatalf("int64 projection broke order: %d -> %d, %d -> %d",
				vals[i-1], learnedProjectInt64(vals[i-1]), vals[i], learnedProjectInt64(vals[i]))
		}
	}
	// Uint64 identity projection.
	uvals := []uint64{0, 1, 1 << 32, math.MaxUint64 - 1, math.MaxUint64}
	for i := 1; i < len(uvals); i++ {
		if learnedProjectUint64(uvals[i-1]) >= learnedProjectUint64(uvals[i]) {
			t.Fatalf("uint64 projection broke order at %d", i)
		}
	}
	// Byte-slice big-endian prefix projection (short tails, zero-padding).
	bvals := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x01},
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("ab"),
		[]byte("abcdefgh"),
		[]byte("abcdefghi"),
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
	}
	for i := 1; i < len(bvals); i++ {
		if learnedProjectKey(bvals[i-1], 0) > learnedProjectKey(bvals[i], 0) {
			t.Fatalf("byte projection broke order: %x > %x", bvals[i-1], bvals[i])
		}
	}
	if got := learnedProjectKey([]byte("abc"), 5); got != 0 {
		t.Fatalf("past-end projection = %d, want 0", got)
	}
}

func makeLearnedTestKeys(dist string, rows int) [][]byte {
	if rows == 0 {
		return nil
	}
	rng := rand.New(rand.NewSource(42 + int64(rows)))
	seen := make(map[string]struct{}, rows)
	keys := make([][]byte, 0, rows)
	add := func(k []byte) bool {
		s := string(k)
		if _, dup := seen[s]; dup {
			return false
		}
		seen[s] = struct{}{}
		cp := make([]byte, len(k))
		copy(cp, k)
		keys = append(keys, cp)
		return true
	}

	switch dist {
	case "sequential":
		var buf [8]byte
		for i := range rows {
			binary.BigEndian.PutUint64(buf[:], uint64(i)*3+100)
			add(buf[:])
		}
	case "signed_int64":
		var buf [8]byte
		start := int64(-rows/2) * 7
		for i := range rows {
			v := start + int64(i)*7
			if i == 0 && rows >= 3 {
				v = math.MinInt64
			}
			if i == rows-1 && rows >= 3 {
				v = math.MaxInt64
			}
			binary.BigEndian.PutUint64(buf[:], learnedProjectInt64(v))
			add(buf[:])
		}
	case "uniform_random":
		var buf [8]byte
		for len(keys) < rows {
			binary.BigEndian.PutUint64(buf[:], rng.Uint64())
			add(buf[:])
		}
	case "zipf_skewed":
		var buf [8]byte
		z := rand.NewZipf(rng, 1.35, 1.0, 1_000_000_000)
		for len(keys) < rows {
			binary.BigEndian.PutUint64(buf[:], z.Uint64())
			add(buf[:])
		}
	case "clustered_gap":
		var buf [8]byte
		base := uint64(1000)
		clusters := 4
		if rows < clusters {
			clusters = 1
		}
		for i := range rows {
			c := (i * clusters) / rows
			v := base + uint64(c)*1_000_000_000 + uint64(i)*2
			binary.BigEndian.PutUint64(buf[:], v)
			add(buf[:])
		}
	case "identical_prefix_short":
		for i := range rows {
			k := fmt.Sprintf("pref8___%06d", i*5)
			add([]byte(k))
		}
	case "identical_prefix_long":
		for i := range rows {
			k := fmt.Sprintf("org/prod/region-eu/acct:%08d/x", i*13)
			add([]byte(k))
		}
	case "identical_8byte_middle":
		// Multiple groups sharing identical 8-byte prefixes after the common prefix.
		for i := range rows {
			bucket := 'A' + (i / max(1, rows/4))
			if bucket > 'Z' {
				bucket = 'Z'
			}
			k := fmt.Sprintf("px:%c%c%c%c%c%c%c%c:%06d", bucket, bucket, bucket, bucket, bucket, bucket, bucket, bucket, i)
			add([]byte(k))
		}
	case "identical_tail_run":
		// Almost all keys share the exact same 8-byte window after prefixOff,
		// with one outlier key forcing prefixOff=0.
		for i := range rows {
			if i == rows-1 && rows >= 2 {
				add([]byte("zzzzzzzz_outlier"))
				break
			}
			k := fmt.Sprintf("aaaaaaaa_%06d", i)
			add([]byte(k))
		}
	case "front_strings":
		for i := range rows {
			k := fmt.Sprintf("tenant/%02d/doc:%04d/shard-%c:%02x", i/128, i, 'a'+(i%26), (i*37)&0xff)
			add([]byte(k))
		}
	default:
		panic("unknown distribution: " + dist)
	}
	slices.SortFunc(keys, bytes.Compare)
	return keys
}

func buildLearnedTestStripe(t testing.TB, keys [][]byte) CompactPrimaryStripeView {
	t.Helper()
	records := make([]CommonPrimaryLeafRecord, len(keys))
	for i, k := range keys {
		records[i] = CommonPrimaryLeafRecord{
			Key:   k,
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"i":%d}`, i)},
		}
	}
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent),
		CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent),
		},
		records, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(extent), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func buildLearnedTestStripePage(t testing.TB, keys [][]byte) ([]byte, PageHeader, CompactPrimaryStripeView) {
	t.Helper()
	records := make([]CommonPrimaryLeafRecord, len(keys))
	for i, k := range keys {
		records[i] = CommonPrimaryLeafRecord{
			Key:   k,
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"i":%d}`, i)},
		}
	}
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent),
		CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent),
		},
		records, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	header, _, err := OpenPage(page)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(extent), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, header, view
}

func checkLearnedSegmentInvariants(t *testing.T, dist string, rows int, keys [][]byte, idx *learnedStripeIndex) {
	t.Helper()
	if rows == 0 {
		if idx.valid() {
			t.Fatalf("%s rows=0: expected invalid index", dist)
		}
		return
	}
	if !idx.valid() {
		t.Fatalf("%s rows=%d: expected valid index", dist, rows)
	}
	if int(idx.segCount) < 1 || int(idx.segCount) > learnedStripeMaxSegments {
		t.Fatalf("%s rows=%d: segCount=%d out of range", dist, rows, idx.segCount)
	}
	if idx.segs[0].rowStart != 0 {
		t.Fatalf("%s rows=%d: seg[0].rowStart=%d, want 0", dist, rows, idx.segs[0].rowStart)
	}
	off := int(idx.prefixOff)
	for i := range int(idx.segCount) {
		if i > 0 && idx.segs[i-1].keyStart >= idx.segs[i].keyStart {
			t.Fatalf("%s rows=%d: non-strict boundary between seg %d (%d) and %d (%d)",
				dist, rows, i-1, idx.segs[i-1].keyStart, i, idx.segs[i].keyStart)
		}
		rs := int(idx.segs[i].rowStart)
		re := rows
		if i+1 < int(idx.segCount) {
			re = int(idx.segs[i+1].rowStart)
		}
		for r := rs; r < re; r++ {
			pk := learnedProjectKey(keys[r], off)
			pred := learnedPredict(idx.segs[i], re, pk)
			diff := r - pred
			if diff < 0 {
				diff = -diff
			}
			if diff > int(idx.segs[i].maxErr) {
				t.Fatalf("%s rows=%d seg=%d row=%d: |row-pred|=%d > maxErr=%d",
					dist, rows, i, r, diff, idx.segs[i].maxErr)
			}
		}
	}
}

func makeAbsentProbes(keys [][]byte) [][]byte {
	probes := [][]byte{
		nil,
		{},
		{0x00},
		{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
		{0xff},
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
	}
	if len(keys) == 0 {
		probes = append(probes, []byte("absent"))
		return probes
	}
	first := keys[0]
	last := keys[len(keys)-1]
	// Strict prefix of first key and last key with appended byte.
	if len(first) > 1 {
		probes = append(probes, first[:len(first)-1], first[:1])
	}
	if len(first) > 17 {
		p := slices.Clone(first)
		p[17] = first[17] - 1
		probes = append(probes, p)
		p2 := slices.Clone(first)
		p2[17] = first[17] + 1
		probes = append(probes, p2)
	}
	// Just below min and just above max.
	belowMin := slices.Clone(first)
	for i := len(belowMin) - 1; i >= 0; i-- {
		if belowMin[i] > 0 {
			belowMin[i]--
			break
		}
	}
	probes = append(probes, belowMin)
	aboveMax := append(slices.Clone(last), 0x00)
	probes = append(probes, aboveMax)
	aboveMax2 := append(slices.Clone(last), 0xff)
	probes = append(probes, aboveMax2)

	// Keys derived from stored rows (adjacent gaps + identical-8-byte-prefix neighbors).
	step := 1
	if len(keys) > 256 {
		step = len(keys) / 256
	}
	for i := 0; i < len(keys); i += step {
		k := keys[i]
		// Append 0x00 (strictly between k and next key starting with k).
		probes = append(probes, append(slices.Clone(k), 0x00))
		// Append 0x7f (same 8-byte prefix if len >= 8).
		probes = append(probes, append(slices.Clone(k), 0x7f))
		// Mutate last byte +/- 1.
		if len(k) > 0 && k[len(k)-1] < 0xff {
			p := slices.Clone(k)
			p[len(p)-1]++
			probes = append(probes, p)
		}
		if len(k) > 0 && k[len(k)-1] > 0 {
			p := slices.Clone(k)
			p[len(p)-1]--
			probes = append(probes, p)
		}
		// Midpoint for 8-byte keys.
		if len(k) == 8 && i+1 < len(keys) && len(keys[i+1]) == 8 {
			a := binary.BigEndian.Uint64(k)
			b := binary.BigEndian.Uint64(keys[i+1])
			if b-a > 1 {
				var mid [8]byte
				binary.BigEndian.PutUint64(mid[:], a+(b-a)/2)
				probes = append(probes, mid[:])
			}
		}
	}
	return probes
}

func TestLearnedStripeIndexExhaustiveParity(t *testing.T) {
	dists := []string{
		"sequential",
		"signed_int64",
		"uniform_random",
		"zipf_skewed",
		"clustered_gap",
		"identical_prefix_short",
		"identical_prefix_long",
		"identical_8byte_middle",
		"identical_tail_run",
		"front_strings",
	}
	rowCounts := []int{0, 1, 2, 3, 15, 64, 256, 1024, 4096}
	for _, dist := range dists {
		for _, rows := range rowCounts {
			t.Run(fmt.Sprintf("%s/%d", dist, rows), func(t *testing.T) {
				keys := makeLearnedTestKeys(dist, rows)
				view := buildLearnedTestStripe(t, keys)
				idx := view.BuildLearnedIndex()
				checkLearnedSegmentInvariants(t, dist, rows, keys, &idx)

				// Every present key must match identically.
				for row, k := range keys {
					gotRow, gotOK := view.FindKeyWithLearned(k, &idx)
					wantRow, wantOK := view.FindKey(k)
					if gotRow != wantRow || gotOK != wantOK || gotRow != row || !gotOK {
						t.Fatalf("present key row=%d %x: got=(%d,%v) want=(%d,%v)",
							row, k, gotRow, gotOK, wantRow, wantOK)
					}
					gotLB := view.LowerBoundWithLearned(k, &idx)
					wantLB := view.FirstRankFrom(k)
					if gotLB != wantLB || gotLB != row {
						t.Fatalf("present LB row=%d %x: got=%d want=%d",
							row, k, gotLB, wantLB)
					}
				}

				// Absent / boundary / duplicate-prefix probes.
				for _, probe := range makeAbsentProbes(keys) {
					gotRow, gotOK := view.FindKeyWithLearned(probe, &idx)
					wantRow, wantOK := view.FindKey(probe)
					if gotOK != wantOK || (wantOK && gotRow != wantRow) {
						t.Fatalf("probe %x: FindKey got=(%d,%v) want=(%d,%v)",
							probe, gotRow, gotOK, wantRow, wantOK)
					}
					gotLB := view.LowerBoundWithLearned(probe, &idx)
					wantLB := view.FirstRankFrom(probe)
					if gotLB != wantLB {
						t.Fatalf("probe %x: LowerBound got=%d want=%d",
							probe, gotLB, wantLB)
					}
				}
			})
		}
	}
}

func TestLearnedStripeIndexFuzzParity(t *testing.T) {
	rng := rand.New(rand.NewSource(20261229))
	keys := makeLearnedTestKeys("zipf_skewed", 1024)
	view := buildLearnedTestStripe(t, keys)
	idx := view.BuildLearnedIndex()
	var buf [12]byte
	for range 5000 {
		n := rng.Intn(len(buf) + 1)
		for i := range n {
			buf[i] = byte(rng.Intn(256))
		}
		probe := buf[:n]
		gotRow, gotOK := view.FindKeyWithLearned(probe, &idx)
		wantRow, wantOK := view.FindKey(probe)
		if gotOK != wantOK || (wantOK && gotRow != wantRow) {
			t.Fatalf("fuzz probe %x: got=(%d,%v) want=(%d,%v)", probe, gotRow, gotOK, wantRow, wantOK)
		}
		if gotLB, wantLB := view.LowerBoundWithLearned(probe, &idx), view.FirstRankFrom(probe); gotLB != wantLB {
			t.Fatalf("fuzz LB probe %x: got=%d want=%d", probe, gotLB, wantLB)
		}
	}
}

func TestLearnedStripeIndexLeaseCacheZeroAlloc(t *testing.T) {
	keys := makeLearnedTestKeys("sequential", 256)
	page, header, want := buildLearnedTestStripePage(t, keys)
	cache := &PageCache{
		options:      PageCacheOptions{StoreID: header.StoreID},
		frameCount:   1,
		firstFrames:  make([]pageCacheFrame, 1),
		stripeBlocks: make([]atomic.Pointer[pageCacheStripeBlock], 1),
	}
	l := PageLease{
		cache:         cache,
		key:           pageCacheKey{logicalID: header.LogicalID, generation: header.Generation, length: header.PageSize, kind: header.Kind},
		page:          page,
		payloadLength: header.PayloadLength,
	}
	// First read checks keys; second read populates header cache + learned index;
	// third read hits the cached entry and attaches v.learned.
	if _, ok := l.CompactPrimaryStripe(header.StoreID, 0); !ok {
		t.Fatal("first read failed")
	}
	if _, ok := l.CompactPrimaryStripe(header.StoreID, 0); !ok {
		t.Fatal("second read failed")
	}
	v, ok := l.CompactPrimaryStripe(header.StoreID, 0)
	if !ok || v.rows != want.rows || v.learned == nil || !v.learned.valid() {
		t.Fatalf("warm cache read did not attach valid learned index: ok=%v learned=%v", ok, v.learned)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		vv, ok := l.CompactPrimaryStripe(header.StoreID, 0)
		if !ok || vv.learned == nil || !vv.learned.valid() {
			t.Fatal("warm hit lost learned index")
		}
		if r, ok := vv.FindKeyLearned(keys[137]); !ok || r != 137 {
			t.Fatalf("FindKeyLearned = (%d,%v), want (137,true)", r, ok)
		}
	}); allocs != 0 {
		t.Fatalf("warm lease+learned lookup allocs = %v, want 0", allocs)
	}
	// Rebuild on epoch bump must allocate zero bytes on the heap.
	if allocs := testing.AllocsPerRun(50, func() {
		frame := cache.frameAt(0)
		frame.epoch.Add(1)
		frame.flags.Store(0)
		cache.dropStripe(0)
		for range 3 {
			vv, ok := l.CompactPrimaryStripe(header.StoreID, 0)
			if !ok || vv.rows != want.rows {
				t.Fatal("rebuild failed")
			}
		}
		if e := cache.stripeAt(0); e == nil || !e.learned.valid() {
			t.Fatal("rebuilt entry missing learned index")
		}
	}); allocs != 0 {
		t.Fatalf("rebuild with learned index allocs = %v, want 0", allocs)
	}
}

var learnedBenchSink int

func BenchmarkCompactPrimaryLookupLearnedVsBinary(b *testing.B) {
	dists := []string{"sequential", "uniform_random", "zipf_skewed", "clustered_gap", "identical_prefix_long"}
	const rows = 4096
	order := make([]int, rows)
	for i := range order {
		order[i] = (i * 997) % rows
	}
	for _, dist := range dists {
		b.Run(dist, func(b *testing.B) {
			keys := makeLearnedTestKeys(dist, rows)
			view := buildLearnedTestStripe(b, keys)
			idx := view.BuildLearnedIndex()
			maxErr := 0
			for i := range int(idx.segCount) {
				if int(idx.segs[i].maxErr) > maxErr {
					maxErr = int(idx.segs[i].maxErr)
				}
			}
			b.Logf("dist=%s keyKind=%d segs=%d maxErr=%d prefixOff=%d",
				dist, view.key.kind, idx.segCount, maxErr, idx.prefixOff)

			b.Run("binary_search", func(b *testing.B) {
				sum := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					r, ok := view.binarySearchKey(keys[order[i&4095]], true)
					if !ok {
						b.Fatal("missing key")
					}
					sum += r
				}
				learnedBenchSink = sum
			})
			b.Run("mini_pgm", func(b *testing.B) {
				sum := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					r, ok := view.FindKeyWithLearned(keys[order[i&4095]], &idx)
					if !ok {
						b.Fatal("missing key")
					}
					sum += r
				}
				learnedBenchSink = sum
			})
		})
	}
}

func BenchmarkCompactPrimaryLearnedBuild(b *testing.B) {
	keys := makeLearnedTestKeys("uniform_random", 4096)
	view := buildLearnedTestStripe(b, keys)
	var sink uint8
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		idx := view.BuildLearnedIndex()
		sink += idx.segCount
	}
	learnedBenchSink = int(sink)
}
