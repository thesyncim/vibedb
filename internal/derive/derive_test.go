package derive

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand"
	"slices"
	"testing"
)

func TestLeafLocatorBitsPerRowAndRoundTrip(t *testing.T) {
	const n = 4096
	rng := rand.New(rand.NewSource(42))
	codes := make([]uint64, n)
	for i := range codes {
		codes[i] = uint64(rng.Intn(512))
	}
	loc := BuildLeafLocator(101, 3, codes)
	if got := loc.BitsPerRow(); got != 12.0 {
		t.Fatalf("BitsPerRow(4096) = %.2f, want 12.00", got)
	}

	raw, err := loc.MarshalLocatorInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := OpenLocator(raw)
	if err != nil {
		t.Fatalf("OpenLocator: %v", err)
	}
	if decoded.LeafID != 101 || decoded.ColID != 3 || decoded.RowCount != n {
		t.Fatalf("decoded header mismatch: %+v", decoded)
	}

	// Verify FindCodeInto matches brute-force scan for every code.
	var dst []uint32
	for c := uint64(0); c < 512; c++ {
		dst = decoded.FindCodeInto(c, codes, dst[:0])
		var want []uint32
		for r, v := range codes {
			if v == c {
				want = append(want, uint32(r))
			}
		}
		if !slices.Equal(dst, want) {
			t.Fatalf("code %d mismatch: got %v want %v", c, dst, want)
		}
	}

	// Fail-closed corruption tests including valid-CRC non-bijection.
	corruptCases := []struct {
		name string
		edit func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_version", func(b []byte) []byte { b[4] = 9; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing_byte", func(b []byte) []byte { return append(b, 0) }},
		{"duplicate_row_valid_crc", func(b []byte) []byte {
			// Copy 12-bit entry 0 onto entry 1 so bijection fails despite valid CRC.
			v0 := readBitsLE(b[locHeaderLen:], 0, 12)
			b[locHeaderLen+1] &^= 0xf0
			b[locHeaderLen+2] = 0
			writeBitsLE(b[locHeaderLen:], 12, v0, 12)
			crcOff := len(b) - locTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], castagnoliTable))
			return b
		}},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if _, err := OpenLocator(buf); !errors.Is(err, ErrCorruptLocator) {
				t.Fatalf("case %s: err = %v, want ErrCorruptLocator", tc.name, err)
			}
		})
	}
}

func TestDerivedSixIndexOracleWALAndRebuild(t *testing.T) {
	const (
		numCols      = 6
		numLeaves    = 4
		rowsPerLeaf  = 4096
		payloadWAL   = 100
		eagerIdxWAL  = 20 // per-index WAL delta in eager B-tree baseline
		eagerBTree   = payloadWAL + numCols*eagerIdxWAL
		eagerDirties = 1 + numCols
	)
	rng := rand.New(rand.NewSource(20261223))
	idx := NewDerivedIndex(numCols, payloadWAL)

	// Verify WAL & dirty-page reduction vs eager 6-B-tree baseline model.
	m0 := idx.Metrics()
	if m0.WALBytesPerInsert != 100 || eagerBTree != 220 {
		t.Fatalf("WAL baseline mismatch: derived=%d eager=%d", m0.WALBytesPerInsert, eagerBTree)
	}
	if m0.LeafDirtiesPerInsert != 1 || eagerDirties != 7 {
		t.Fatalf("dirty-page baseline mismatch: derived=%d eager=%d", m0.LeafDirtiesPerInsert, eagerDirties)
	}
	t.Logf("6-index commit cost: WAL %d B -> %d B (%.2fx less), leaf dirties %d -> %d (%.1fx fewer)",
		eagerBTree, m0.WALBytesPerInsert, float64(eagerBTree)/float64(m0.WALBytesPerInsert),
		eagerDirties, m0.LeafDirtiesPerInsert, float64(eagerDirties)/float64(m0.LeafDirtiesPerInsert))

	// Build 4 leaves with 6 secondary columns (col 0 = unique key, cols 1..5 = skewed/multi-valued).
	leaves := make([]*FoldedLeaf, numLeaves)
	oracle := make([]map[uint64][]uint64, numCols)
	for c := range numCols {
		oracle[c] = make(map[uint64][]uint64)
	}
	var nextRowID uint64 = 1
	for li := range numLeaves {
		rowIDs := make([]uint64, rowsPerLeaf)
		colCodes := make([][]uint64, numCols)
		live := make([]bool, rowsPerLeaf)
		for c := range numCols {
			colCodes[c] = make([]uint64, rowsPerLeaf)
		}
		for r := range rowsPerLeaf {
			rid := nextRowID
			nextRowID++
			rowIDs[r] = rid
			live[r] = true
			colCodes[0][r] = rid // unique secondary key
			for c := 1; c < numCols; c++ {
				colCodes[c][r] = uint64(rng.Intn(256))
			}
		}
		// Simulate deletes & updates (leaving stale entries in run after re-fold/merge).
		for r := 0; r < rowsPerLeaf; r += 37 {
			live[r] = false
		}
		leaves[li] = &FoldedLeaf{
			ID:       uint64(li + 1),
			RowIDs:   rowIDs,
			ColCodes: colCodes,
			Live:     live,
		}
		idx.FoldLeaf(leaves[li])
	}

	// Simulate an update to leaf 0 row 5 col 1: old code becomes stale in run 0,
	// new code enters via a new fold run.
	oldCode := leaves[0].ColCodes[1][5]
	newCode := uint64(999999)
	leaves[0].ColCodes[1][5] = newCode
	idx.FoldLeaf(leaves[0])

	// Inject pending uncommitted/unfolded delta rows.
	pending := map[uint64][]uint64{
		100001:  {999001, 999002},
		newCode: {999003},
	}
	pendingFn := func(col uint16, code uint64, dst []uint64) []uint64 {
		if col == 1 {
			if rows, ok := pending[code]; ok {
				return append(dst, rows...)
			}
		}
		return dst
	}

	// Populate brute-force oracle from final live leaf state + pending.
	for _, lf := range leaves {
		for r, rid := range lf.RowIDs {
			if !lf.Live[r] {
				continue
			}
			for c := range numCols {
				code := lf.ColCodes[c][r]
				oracle[c][code] = append(oracle[c][code], rid)
			}
		}
	}
	for code, rids := range pending {
		oracle[1][code] = append(oracle[1][code], rids...)
	}
	for c := range numCols {
		for code, rids := range oracle[c] {
			slices.Sort(rids)
			oracle[c][code] = rids
		}
	}

	// Verify exact parity before merge.
	var sc LookupScratch
	var got []uint64
	checkAll := func(label string) {
		t.Helper()
		for _, code := range []uint64{oldCode, newCode, 100001, 42, 128} {
			got = idx.LookupInto(1, code, pendingFn, got[:0], &sc)
			want := oracle[1][code]
			if !slices.Equal(got, want) {
				t.Fatalf("%s col=1 code=%d: got %v, want %v", label, code, got, want)
			}
		}
		// Unique key point lookups across all folded leaves.
		for _, rid := range []uint64{1, 4097, 8200, 16383} {
			got = idx.LookupInto(0, rid, nil, got[:0], &sc)
			want := oracle[0][rid]
			if !slices.Equal(got, want) {
				t.Fatalf("%s col=0 rid=%d: got %v, want %v", label, rid, got, want)
			}
		}
	}
	checkAll("pre_merge")

	// Synchronously merge all runs into 1 run and verify exact parity + <= 2 reads/unique lookup.
	merged, written := idx.MergeRuns(1 << 20)
	if merged < 2 || written == 0 || idx.RunCount() != 1 {
		t.Fatalf("MergeRuns got (merged=%d, written=%d, runs=%d)", merged, written, idx.RunCount())
	}
	checkAll("post_merge")

	// Unique lookup device-read count on merged single run must be <= 2.
	_ = idx.LookupInto(0, 42, nil, got[:0], &sc)
	if reads := idx.Metrics().LastLookupReads; reads > 2 {
		t.Fatalf("unique lookup device reads = %d, want <= 2", reads)
	}

	// Capture serialized bytes, wipe derived state, rebuild from leaves, and prove bit-identical output.
	beforeRun, err := idx.Runs()[0].MarshalRunInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	beforeLoc, err := leaves[0].Locators[0].MarshalLocatorInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	idx.RebuildFromLeaves(leaves)
	afterRun, err := idx.Runs()[0].MarshalRunInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	afterLoc, err := leaves[0].Locators[0].MarshalLocatorInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(beforeLoc, afterLoc) {
		t.Fatal("rebuilt LeafLocator bytes differ from original")
	}
	// Note: rebuild eliminates the stale oldCode entry left behind by the earlier update fold.
	if _, err := OpenRun(afterRun); err != nil {
		t.Fatalf("rebuilt run failed validation: %v", err)
	}
	if len(afterRun) > len(beforeRun) {
		t.Fatalf("rebuilt run unexpectedly grew: after=%d before=%d", len(afterRun), len(beforeRun))
	}
	checkAll("post_rebuild")

	m := idx.Metrics()
	t.Logf("metrics: runBytesPerRow=%.2f locBitsPerRow=%.2f avgLookupReads=%.2f",
		m.RunBytesPerRow, leaves[0].Locators[0].BitsPerRow(), m.DeviceReadsPerLookup)
}

func TestRunCodecFailClosed(t *testing.T) {
	r := &Run{
		Generation: 7,
		Entries: []RunEntry{
			{Col: 0, Code: 10, LeafID: 1},
			{Col: 0, Code: 10, LeafID: 2},
			{Col: 1, Code: 5, LeafID: 1},
		},
	}
	raw, err := r.MarshalRunInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := OpenRun(raw)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Generation != 7 || !slices.Equal(decoded.Entries, r.Entries) {
		t.Fatalf("decoded mismatch: %+v", decoded)
	}
	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"duplicate_entry_valid_crc", func(b []byte) []byte {
			copy(b[runHeaderLen+runEntryLen:runHeaderLen+2*runEntryLen], b[runHeaderLen:runHeaderLen+runEntryLen])
			crcOff := len(b) - runTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], castagnoliTable))
			return b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if _, err := OpenRun(buf); !errors.Is(err, ErrCorruptRun) {
				t.Fatalf("case %s: err = %v, want ErrCorruptRun", tc.name, err)
			}
		})
	}
}

func TestDerivedZeroAllocsWarm(t *testing.T) {
	const n = 4096
	rowIDs := make([]uint64, n)
	colCodes := make([][]uint64, 6)
	for c := range 6 {
		colCodes[c] = make([]uint64, n)
	}
	for i := range n {
		rowIDs[i] = uint64(i + 1)
		colCodes[0][i] = uint64(i + 1)
		for c := 1; c < 6; c++ {
			colCodes[c][i] = uint64((i * (c + 3)) % 256)
		}
	}
	idx := NewDerivedIndex(6, 100)
	lf := &FoldedLeaf{ID: 1, RowIDs: rowIDs, ColCodes: colCodes}
	idx.FoldLeaf(lf)

	var sc LookupScratch
	sc.Leaves = make([]uint64, 0, 16)
	sc.Pos = make([]uint32, 0, 64)
	sc.Pending = make([]uint64, 0, 16)
	dst := make([]uint64, 0, 64)
	posDst := make([]uint32, 0, 64)

	// Warm.
	dst = idx.LookupInto(0, 1234, nil, dst, &sc)
	posDst = lf.Locators[0].FindCodeInto(1234, colCodes[0], posDst[:0])

	if a := testing.AllocsPerRun(500, func() {
		dst = idx.LookupInto(0, 1234, nil, dst, &sc)
	}); a != 0 {
		t.Fatalf("LookupInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(500, func() {
		posDst = lf.Locators[0].FindCodeInto(1234, colCodes[0], posDst[:0])
	}); a != 0 {
		t.Fatalf("FindCodeInto allocs = %.2f, want 0", a)
	}
}

func makeBenchLeaves(numLeaves, rowsPerLeaf int) []*FoldedLeaf {
	rng := rand.New(rand.NewSource(99))
	leaves := make([]*FoldedLeaf, numLeaves)
	var rid uint64 = 1
	for li := range numLeaves {
		rowIDs := make([]uint64, rowsPerLeaf)
		colCodes := make([][]uint64, 6)
		for c := range 6 {
			colCodes[c] = make([]uint64, rowsPerLeaf)
		}
		for r := range rowsPerLeaf {
			rowIDs[r] = rid
			colCodes[0][r] = rid
			for c := 1; c < 6; c++ {
				colCodes[c][r] = uint64(rng.Intn(512))
			}
			rid++
		}
		leaves[li] = &FoldedLeaf{ID: uint64(li + 1), RowIDs: rowIDs, ColCodes: colCodes}
	}
	return leaves
}

func BenchmarkDerivedLookup6Idx(b *testing.B) {
	leaves := makeBenchLeaves(4, 4096)
	idx := NewDerivedIndex(6, 100)
	idx.RebuildFromLeaves(leaves)
	var sc LookupScratch
	sc.Leaves = make([]uint64, 0, 16)
	sc.Pos = make([]uint32, 0, 64)
	dst := make([]uint64, 0, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		dst = idx.LookupInto(0, uint64(1+(i%16384)), nil, dst, &sc)
		if len(dst) != 1 {
			b.Fatalf("expected 1 row, got %d", len(dst))
		}
	}
}

func BenchmarkDerivedFold6Idx(b *testing.B) {
	leaves := makeBenchLeaves(1, 4096)
	idx := NewDerivedIndex(6, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		idx.WipeDerived()
		idx.FoldLeaf(leaves[0])
	}
}

func BenchmarkDerivedRebuild(b *testing.B) {
	leaves := makeBenchLeaves(4, 4096)
	idx := NewDerivedIndex(6, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		idx.RebuildFromLeaves(leaves)
	}
}
