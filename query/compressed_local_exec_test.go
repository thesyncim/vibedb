package query

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestLocalCompressedExecRLEParity(t *testing.T) {
	// Empty input.
	if got := EvalLocalRLEAgg(nil); got.HasValue || got.Count != 0 || got.Sum != 0 || got.Overflow {
		t.Fatalf("empty RLEAgg = %+v", got)
	}
	if c, s, ovf := EvalLocalRLEFilterSum(nil, 0, 10); c != 0 || s != 0 || ovf {
		t.Fatalf("empty RLEFilterSum = %d %d %v", c, s, ovf)
	}

	// Mixed runs with NULLs, zero-length runs, negatives, and exact cancellation.
	runs := []pipe.RLEValRun{
		{Val: 99, RunLen: 0},
		{Val: 0, RunLen: 5, Null: true},
		{Val: math.MaxInt64, RunLen: 2},
		{Val: -math.MaxInt64, RunLen: 2},
		{Val: -7, RunLen: 3},
		{Val: 12, RunLen: 4},
		{Val: 5, RunLen: 6, Null: true},
	}
	got := EvalLocalRLEAgg(runs)
	// Non-null values: 2*MaxInt64 + 2*(-MaxInt64) + 3*(-7) + 4*12 = 27, count = 11.
	if !got.HasValue || got.Overflow || got.Count != 11 || got.Sum != 27 || got.Min != -math.MaxInt64 || got.Max != math.MaxInt64 {
		t.Fatalf("mixed RLEAgg = %+v", got)
	}

	// Exact cancellation via EvalLocalRLEAggFromInts (both stack & scratch paths).
	cancelVals := []int64{math.MaxInt64, math.MaxInt64, -math.MaxInt64, -math.MaxInt64, 42}
	if r := EvalLocalRLEAggFromInts(cancelVals, nil); !r.HasValue || r.Overflow || r.Count != 5 || r.Sum != 42 {
		t.Fatalf("stack RLEAggFromInts = %+v", r)
	}
	var sc LocalCompressedScratch
	if r := EvalLocalRLEAggFromInts(cancelVals, &sc); !r.HasValue || r.Overflow || r.Count != 5 || r.Sum != 42 {
		t.Fatalf("scratch RLEAggFromInts = %+v", r)
	}

	// True overflow fails closed.
	ovfVals := []int64{math.MaxInt64, math.MaxInt64}
	if r := EvalLocalRLEAggFromInts(ovfVals, &sc); !r.Overflow {
		t.Fatalf("expected overflow for MaxInt64+MaxInt64, got %+v", r)
	}

	// RLE filter sum parity.
	c, s, ovf := EvalLocalRLEFilterSum(runs, -10, 15)
	if ovf || c != 7 || s != (-7*3+12*4) {
		t.Fatalf("RLEFilterSum = %d %d %v", c, s, ovf)
	}
	// Inverted bounds.
	if c, s, ovf := EvalLocalRLEFilterSum(runs, 10, 5); ovf || c != 0 || s != 0 {
		t.Fatalf("inverted RLEFilterSum = %d %d %v", c, s, ovf)
	}
}

func TestLocalCompressedExecDictAndFDParity(t *testing.T) {
	rows := make([][]byte, 200)
	nulls := make([]uint64, (len(rows)+63)>>6)
	vals := make([]int64, len(rows))
	regions := []string{"na-east", "na-west", "eu-central", "eu-west", "ap-south"}
	for i := range rows {
		if i%17 == 0 {
			nulls[i>>6] |= uint64(1) << uint(i&63)
			rows[i] = nil
			vals[i] = 100
			continue
		}
		rows[i] = []byte(regions[i%len(regions)])
		vals[i] = int64(i + 1)
	}
	dc := pipe.BuildDictColumn(rows, nulls)
	var sc LocalCompressedScratch

	// Eq parity.
	gotEq := EvalLocalDictEqFilterInto(dc, []byte("na-east"), &sc, nil)
	var wantEq []uint32
	for i, r := range rows {
		if (nulls[i>>6]&(uint64(1)<<uint(i&63))) == 0 && bytes.Equal(r, []byte("na-east")) {
			wantEq = append(wantEq, uint32(i))
		}
	}
	if !slices.Equal(gotEq, wantEq) {
		t.Fatalf("DictEq mismatch: got %d want %d", len(gotEq), len(wantEq))
	}

	// Prefix parity.
	gotPre := EvalLocalDictPrefixFilterInto(dc, []byte("eu-"), &sc, gotEq)
	var wantPre []uint32
	for i, r := range rows {
		if (nulls[i>>6]&(uint64(1)<<uint(i&63))) == 0 && bytes.HasPrefix(r, []byte("eu-")) {
			wantPre = append(wantPre, uint32(i))
		}
	}
	if !slices.Equal(gotPre, wantPre) {
		t.Fatalf("DictPrefix mismatch: got %d want %d", len(gotPre), len(wantPre))
	}

	// IN parity.
	targets := [][]byte{[]byte("na-west"), []byte("ap-south")}
	gotIn := EvalLocalDictInFilterInto(dc, targets, &sc, gotPre)
	var wantIn []uint32
	for i, r := range rows {
		if (nulls[i>>6]&(uint64(1)<<uint(i&63))) == 0 && (bytes.Equal(r, targets[0]) || bytes.Equal(r, targets[1])) {
			wantIn = append(wantIn, uint32(i))
		}
	}
	if !slices.Equal(gotIn, wantIn) {
		t.Fatalf("DictIn mismatch: got %d want %d", len(gotIn), len(wantIn))
	}

	// Group sum parity.
	groups := EvalLocalDictGroupSumInto(dc.Codes, vals, dc.Nulls, dc.Card(), &sc)
	wantSum := make(map[int64]int64)
	wantCnt := make(map[int64]int64)
	for i, c := range dc.Codes {
		if (nulls[i>>6] & (uint64(1) << uint(i&63))) != 0 {
			continue
		}
		wantSum[int64(c)] += vals[i]
		wantCnt[int64(c)]++
	}
	if len(groups) != len(wantSum) {
		t.Fatalf("DictGroup count mismatch: got %d want %d", len(groups), len(wantSum))
	}
	for _, g := range groups {
		if g.Sum != wantSum[g.Key] || g.Count != wantCnt[g.Key] {
			t.Fatalf("DictGroup key=%d got (%d,%d) want (%d,%d)", g.Key, g.Count, g.Sum, wantCnt[g.Key], wantSum[g.Key])
		}
	}

	// FD parity with sparse residual overrides.
	// Parent codes 0..3 -> target codes [0, 0, 1, 2], with residual overrides at rows 5 and 19.
	parent := make([]uint32, 64)
	for i := range parent {
		parent[i] = uint32(i % 4)
	}
	fd := &pipe.FDMapping{
		ParentCodes:   parent,
		Map:           []uint32{0, 0, 1, 2},
		ResidualRows:  []uint32{5, 19},
		ResidualCodes: []uint32{0, pipe.FDNullCode},
		CardB:         3,
	}
	gotFD, err := EvalLocalFDFilterInto(fd, []uint32{0}, &sc, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wantFD []uint32
	for i, a := range parent {
		b := fd.Map[a]
		if i == 5 {
			b = 0
		} else if i == 19 {
			b = pipe.FDNullCode
		}
		if b == 0 {
			wantFD = append(wantFD, uint32(i))
		}
	}
	if !slices.Equal(gotFD, wantFD) {
		t.Fatalf("FDFilter mismatch: got %v want %v", gotFD, wantFD)
	}

	// Fail closed on unsorted residuals.
	badFD := &pipe.FDMapping{
		ParentCodes:   parent,
		Map:           []uint32{0, 0, 1, 2},
		ResidualRows:  []uint32{10, 5},
		ResidualCodes: []uint32{1, 1},
		CardB:         3,
	}
	if _, err := EvalLocalFDFilterInto(badFD, []uint32{1}, &sc, nil); err == nil {
		t.Fatal("expected error for unsorted FD residual rows")
	}
}

func TestLocalCompressedExecFORDeltaParity(t *testing.T) {
	vals := make([]int64, 512)
	for i := range vals {
		vals[i] = 1000 + int64(i%256)
	}
	b0 := pipe.PackFORDeltaBlock(vals[:256])
	b1 := pipe.PackFORDeltaBlock(vals[256:])
	blocks := []pipe.FORDeltaBlock{b0, b1}
	res, sel, err := EvalLocalFORDeltaRangeSumInto(blocks, 1100, 1150, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	var wantCount, wantSum int64
	var wantSel []uint32
	for i, v := range vals {
		if v >= 1100 && v <= 1150 {
			wantCount++
			wantSum += v
			wantSel = append(wantSel, uint32(i))
		}
	}
	if res.Overflow || res.Count != wantCount || res.Sum != wantSum || !slices.Equal(sel, wantSel) {
		t.Fatalf("FORDelta mismatch: got (%+v, %d sel) want (%d, %d, %d sel)", res, len(sel), wantCount, wantSum, len(wantSel))
	}

	// Fail closed on invalid bit width.
	bad := []pipe.FORDeltaBlock{{BitWidth: 64, RowCount: 1}}
	if _, _, err := EvalLocalFORDeltaRangeSumInto(bad, 0, 10, nil, false); err == nil {
		t.Fatal("expected error for invalid FORDeltaBlock bit width")
	}
}

func TestLocalCompressedExecColumnBlockDictCases(t *testing.T) {
	// Test helper parsing rules.
	if !isSimpleUnescapedString("na-east") || isSimpleUnescapedString(`a"b`) || isSimpleUnescapedString(`a\b`) || isSimpleUnescapedString("a\nb") {
		t.Fatal("isSimpleUnescapedString mismatch")
	}
	if pre, ok := parseStrictLikePrefix("na-%"); !ok || pre != "na-" {
		t.Fatalf("parseStrictLikePrefix(na-%%) = %q %v", pre, ok)
	}
	if pre, ok := parseStrictLikePrefix("%"); !ok || pre != "" {
		t.Fatalf("parseStrictLikePrefix(%%) = %q %v", pre, ok)
	}
	for _, pat := range []string{"", "na", "na_%", "%na%", `na\%`} {
		if _, ok := parseStrictLikePrefix(pat); ok {
			t.Fatalf("expected parseStrictLikePrefix(%q) to reject", pat)
		}
	}

	// Large dictionary (> 512 entries) exercises pooled mask path.
	const card = 600
	const rows = 2400
	entries := make([][]byte, card)
	for i := range entries {
		if i%5 == 0 {
			entries[i] = []byte(fmt.Sprintf(`"pre-%04d"`, i))
		} else {
			entries[i] = []byte(fmt.Sprintf(`"oth-%04d"`, i))
		}
	}
	entries[1] = []byte("null")
	entries[2] = []byte("123")
	entries[3] = []byte("true")
	codes := make([]int64, rows)
	vals := make([]int64, rows)
	var wantCount, wantSum int64
	for r := 0; r < rows; r++ {
		c := int64(r % card)
		codes[r] = c
		vals[r] = int64(r + 1)
		if bytes.HasPrefix(entries[c], []byte(`"pre-`)) {
			wantCount++
			wantSum += vals[r]
		}
	}
	fb := storeio.ColumnBlock{Kind: storeio.ColumnBlockDict, Count: rows, Entries: entries, Codes: codes}
	vb := storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: rows, Ints: vals}
	var sums [1]int64
	cnt, ok := EvalLocalColumnBlockDictFilterSum(&fb, rows, "pre-", true, []*storeio.ColumnBlock{&vb}, sums[:])
	if !ok || cnt != wantCount || sums[0] != wantSum {
		t.Fatalf("large dict prefix = (%d, %d, %v) want (%d, %d)", cnt, sums[0], ok, wantCount, wantSum)
	}

	// Fail closed on escaped JSON string entry.
	escFB := storeio.ColumnBlock{
		Kind:    storeio.ColumnBlockDict,
		Count:   1,
		Entries: [][]byte{[]byte(`"pre\u002d1"`)},
		Codes:   []int64{0},
	}
	if _, ok := EvalLocalColumnBlockDictFilterSum(&escFB, 1, "pre-", true, nil, nil); ok {
		t.Fatal("expected fail-closed on escaped JSON entry")
	}

	// Fail closed on null bitmap.
	nullFB := storeio.ColumnBlock{
		Kind:    storeio.ColumnBlockDict,
		Count:   1,
		Nulls:   []uint64{1},
		Entries: [][]byte{[]byte(`"a"`)},
		Codes:   []int64{0},
	}
	if _, ok := EvalLocalColumnBlockDictFilterSum(&nullFB, 1, "a", false, nil, nil); ok {
		t.Fatal("expected fail-closed on null bitmap")
	}

	// Fail closed on out-of-range code.
	badCodeFB := storeio.ColumnBlock{
		Kind:    storeio.ColumnBlockDict,
		Count:   1,
		Entries: [][]byte{[]byte(`"a"`)},
		Codes:   []int64{5},
	}
	if _, ok := EvalLocalColumnBlockDictFilterSum(&badCodeFB, 1, "a", false, nil, nil); ok {
		t.Fatal("expected fail-closed on out-of-range code")
	}

	// Fail closed on int64 overflow.
	ovfFB := storeio.ColumnBlock{
		Kind:    storeio.ColumnBlockDict,
		Count:   2,
		Entries: [][]byte{[]byte(`"a"`)},
		Codes:   []int64{0, 0},
	}
	ovfVB := storeio.ColumnBlock{
		Kind:  storeio.ColumnBlockInts,
		Count: 2,
		Ints:  []int64{math.MaxInt64, 1},
	}
	if _, ok := EvalLocalColumnBlockDictFilterSum(&ovfFB, 2, "a", false, []*storeio.ColumnBlock{&ovfVB}, sums[:]); ok {
		t.Fatal("expected fail-closed on int64 sum overflow")
	}
}

func TestLocalCompressedExecLiveDurableSQLParity(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "compressed-local-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	col, err := durable.Create(file, durable.Options{
		Table: store.Options{ChunkDocuments: 32},
	})
	if err != nil {
		t.Fatal(err)
	}
	seg := &store.Segment{}
	regions := []string{`"na-east"`, `"na-west"`, `"eu-central"`, `"ap-south"`, `null`, `42`, `true`}
	for i := range 512 {
		reg := regions[i%len(regions)]
		var doc []byte
		switch i % 11 {
		case 0:
			// Missing val member.
			doc = []byte(fmt.Sprintf(`{"region":%s,"extra":%d}`, reg, i))
		case 1:
			// Missing region member.
			doc = []byte(fmt.Sprintf(`{"val":%d,"extra":%d}`, i*3, i))
		default:
			doc = []byte(fmt.Sprintf(`{"region":%s,"val":%d,"extra":%d}`, reg, i*3, i))
		}
		if _, err := seg.Append(doc); err != nil {
			t.Fatal(err)
		}
		if _, err := col.Put([]byte(fmt.Sprintf("k-%04d", i)), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatal(err)
	}
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	cases := []struct {
		name string
		q    *Query
	}{
		{
			name: "dict-eq",
			q:    Select(Count(), Sum("val")).Where(Cmp("region", Eq, "na-east")),
		},
		{
			name: "dict-prefix-like",
			q:    Select(Count(), Sum("val")).Where(Like("region", "na-%")),
		},
		{
			name: "dict-wildcard-only",
			q:    Select(Count(), Sum("val")).Where(Like("region", "%")),
		},
		{
			name: "dict-zero-match",
			q:    Select(Count(), Sum("val")).Where(Cmp("region", Eq, "missing")),
		},
		{
			name: "dict-multi-sum",
			q:    Select(Count(), Sum("val"), Sum("extra")).Where(Like("region", "eu-%")),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, err := tc.q.Run(FromSegment(seg))
			if err != nil {
				t.Fatal(err)
			}
			var exec Exec
			if err := tc.q.RunInto(&exec, FromFile(snap)); err != nil {
				t.Fatal(err)
			}
			got := exec.Result
			if got.RowCount != want.RowCount || len(got.Columns) != len(want.Columns) {
				t.Fatalf("shape mismatch: got %dx%d want %dx%d", got.RowCount, len(got.Columns), want.RowCount, len(want.Columns))
			}
			for r := 0; r < want.RowCount; r++ {
				for c := 0; c < len(want.Columns); c++ {
					gc, wc := got.Columns[c].Cells[r], want.Columns[c].Cells[r]
					if gc.String() != wc.String() {
						t.Fatalf("row %d col %d: got %s want %s", r, c, gc.String(), wc.String())
					}
				}
			}
		})
	}
}

func TestLocalCompressedExecZeroAllocsWarm(t *testing.T) {
	runs := []pipe.RLEValRun{
		{Val: 10, RunLen: 500},
		{Val: 20, RunLen: 500},
		{Val: 30, RunLen: 500, Null: true},
	}
	intVals := make([]int64, 512)
	for i := range intVals {
		intVals[i] = int64(i / 64)
	}
	rows := make([][]byte, 512)
	dictVals := make([]int64, 512)
	for i := range rows {
		rows[i] = []byte(fmt.Sprintf("pre-%02d", i%16))
		dictVals[i] = int64(i)
	}
	dc := pipe.BuildDictColumn(rows, nil)
	blocks := []pipe.FORDeltaBlock{pipe.PackFORDeltaBlock(intVals[:256]), pipe.PackFORDeltaBlock(intVals[256:])}
	parent := make([]uint32, 512)
	for i := range parent {
		parent[i] = uint32(i % 8)
	}
	fd := &pipe.FDMapping{
		ParentCodes:   parent,
		Map:           []uint32{0, 0, 1, 1, 2, 2, 3, 3},
		ResidualRows:  []uint32{17, 199},
		ResidualCodes: []uint32{1, 0},
		CardB:         4,
	}

	// Storeio ColumnBlockDict (small <= 512 and large > 512).
	entriesSmall := make([][]byte, 16)
	for i := range entriesSmall {
		entriesSmall[i] = []byte(fmt.Sprintf(`"pre-%02d"`, i))
	}
	codesSmall := make([]int64, 512)
	for i := range codesSmall {
		codesSmall[i] = int64(i % 16)
	}
	fbSmall := storeio.ColumnBlock{Kind: storeio.ColumnBlockDict, Count: 512, Entries: entriesSmall, Codes: codesSmall}
	vbSmall := storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: 512, Ints: dictVals}

	entriesLarge := make([][]byte, 600)
	for i := range entriesLarge {
		entriesLarge[i] = []byte(fmt.Sprintf(`"pre-%04d"`, i))
	}
	codesLarge := make([]int64, 600)
	valsLarge := make([]int64, 600)
	for i := range codesLarge {
		codesLarge[i] = int64(i)
		valsLarge[i] = int64(i)
	}
	fbLarge := storeio.ColumnBlock{Kind: storeio.ColumnBlockDict, Count: 600, Entries: entriesLarge, Codes: codesLarge}
	vbLarge := storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: 600, Ints: valsLarge}

	var sc LocalCompressedScratch
	var sel []uint32
	var sums [1]int64
	targets := [][]byte{[]byte("pre-01"), []byte("pre-05")}
	fdTargets := []uint32{1}

	// Warm all scratch buffers once.
	_ = EvalLocalRLEAgg(runs)
	_ = EvalLocalRLEAggFromInts(intVals, &sc)
	_, sel, _ = EvalLocalFORDeltaRangeSumInto(blocks, 2, 5, sel, true)
	sel = EvalLocalDictEqFilterInto(dc, targets[0], &sc, sel)
	sel = EvalLocalDictPrefixFilterInto(dc, []byte("pre-0"), &sc, sel)
	sel = EvalLocalDictInFilterInto(dc, targets, &sc, sel)
	_ = EvalLocalDictGroupSumInto(dc.Codes, dictVals, nil, dc.Card(), &sc)
	sel, _ = EvalLocalFDFilterInto(fd, fdTargets, &sc, sel)
	_, _ = EvalLocalColumnBlockDictFilterSum(&fbSmall, 512, "pre-0", true, []*storeio.ColumnBlock{&vbSmall}, sums[:])
	_, _ = EvalLocalColumnBlockDictFilterSum(&fbLarge, 600, "pre-01", true, []*storeio.ColumnBlock{&vbLarge}, sums[:])

	checkZero := func(name string, fn func()) {
		t.Helper()
		allocs := alloctest.PerRun(100, fn)
		if allocs != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, allocs)
		}
	}

	checkZero("RLEAgg", func() { _ = EvalLocalRLEAgg(runs) })
	checkZero("RLEAggFromInts", func() { _ = EvalLocalRLEAggFromInts(intVals, &sc) })
	checkZero("FORDelta", func() { _, sel, _ = EvalLocalFORDeltaRangeSumInto(blocks, 2, 5, sel, true) })
	checkZero("DictEq", func() { sel = EvalLocalDictEqFilterInto(dc, targets[0], &sc, sel) })
	checkZero("DictPrefix", func() { sel = EvalLocalDictPrefixFilterInto(dc, []byte("pre-0"), &sc, sel) })
	checkZero("DictIn", func() { sel = EvalLocalDictInFilterInto(dc, targets, &sc, sel) })
	checkZero("DictGroup", func() { _ = EvalLocalDictGroupSumInto(dc.Codes, dictVals, nil, dc.Card(), &sc) })
	checkZero("FDFilter", func() { sel, _ = EvalLocalFDFilterInto(fd, fdTargets, &sc, sel) })
	checkZero("ColumnBlockDictSmall", func() {
		_, _ = EvalLocalColumnBlockDictFilterSum(&fbSmall, 512, "pre-0", true, []*storeio.ColumnBlock{&vbSmall}, sums[:])
	})
	checkZero("ColumnBlockDictLargePooled", func() {
		_, _ = EvalLocalColumnBlockDictFilterSum(&fbLarge, 600, "pre-01", true, []*storeio.ColumnBlock{&vbLarge}, sums[:])
	})
}

func BenchmarkLocalCompressedExec(b *testing.B) {
	const n = 16384
	// 1. RLEAgg (16 runs covering 16,384 rows).
	rawInts := make([]int64, n)
	var runs []pipe.RLEValRun
	for i := 0; i < 16; i++ {
		v := int64(100 + i)
		runs = append(runs, pipe.RLEValRun{Val: v, RunLen: n / 16})
		for j := 0; j < n/16; j++ {
			rawInts[i*(n/16)+j] = v
		}
	}
	b.Run("RLEAgg/Decoded", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			var s int64
			for _, v := range rawInts {
				s += v
			}
			sink += s
		}
		_ = sink
	})
	b.Run("RLEAgg/Compressed", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			r := EvalLocalRLEAgg(runs)
			sink += r.Sum
		}
		_ = sink
	})

	// 2. DictPrefix (64 distinct strings, 16,384 rows).
	rawRows := make([][]byte, n)
	entries := make([][]byte, 64)
	codes := make([]int64, n)
	vals := make([]int64, n)
	for i := range entries {
		entries[i] = []byte(fmt.Sprintf(`"region-zone-bucket-%02d"`, i))
	}
	for i := 0; i < n; i++ {
		c := i & 63
		codes[i] = int64(c)
		rawRows[i] = entries[c]
		vals[i] = int64(i)
	}
	dc := pipe.BuildDictColumn(rawRows, nil)
	prefixQuoted := []byte(`"region-zone-bucket-1`)
	var sc LocalCompressedScratch
	sel := make([]uint32, 0, n)
	b.Run("DictPrefix/Decoded", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			out := sel[:0]
			for r, row := range rawRows {
				if bytes.HasPrefix(row, prefixQuoted) {
					out = append(out, uint32(r))
				}
			}
			sink += int64(len(out))
		}
		_ = sink
	})
	b.Run("DictPrefix/Compressed", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			out := EvalLocalDictPrefixFilterInto(dc, prefixQuoted, &sc, sel)
			sink += int64(len(out))
		}
		_ = sink
	})

	fb := storeio.ColumnBlock{Kind: storeio.ColumnBlockDict, Count: n, Entries: entries, Codes: codes}
	vb := storeio.ColumnBlock{Kind: storeio.ColumnBlockInts, Count: n, Ints: vals}
	var sums [1]int64
	const prefixRaw = "region-zone-bucket-1"
	b.Run("ColumnBlockDictSum/Decoded", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			var s int64
			for r, row := range rawRows {
				if len(row) >= 2 && row[0] == '"' && row[len(row)-1] == '"' {
					inner := row[1 : len(row)-1]
					if len(inner) >= len(prefixRaw) && string(inner[:len(prefixRaw)]) == prefixRaw {
						s += vals[r]
					}
				}
			}
			sink += s
		}
		_ = sink
	})
	b.Run("ColumnBlockDictSum/Compressed", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			_, _ = EvalLocalColumnBlockDictFilterSum(&fb, n, prefixRaw, true, []*storeio.ColumnBlock{&vb}, sums[:])
			sink += sums[0]
		}
		_ = sink
	})

	// 3. FORDelta (64 blocks x 256 rows, selective range hit on 4 blocks).
	forBlocks := make([]pipe.FORDeltaBlock, 64)
	forData := make([]int64, n)
	for bi := 0; bi < 64; bi++ {
		base := int64(bi * 1000)
		for j := 0; j < 256; j++ {
			forData[bi*256+j] = base + int64(j)
		}
		forBlocks[bi] = pipe.PackFORDeltaBlock(forData[bi*256 : (bi+1)*256])
	}
	unpackDst := make([]int64, 0, n)
	b.Run("FORDelta/Decoded", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			unpacked, _ := pipe.UnpackFORDeltaBlocks(forBlocks, unpackDst)
			var s int64
			for _, v := range unpacked {
				if v >= 20050 && v <= 23100 {
					s += v
				}
			}
			sink += s
		}
		_ = sink
	})
	b.Run("FORDelta/Compressed", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			r, _, _ := EvalLocalFORDeltaRangeSumInto(forBlocks, 20050, 23100, sel, false)
			sink += r.Sum
		}
		_ = sink
	})

	// 4. FDFilter (col_b determined by col_a with 4 sparse residuals).
	parentCodes := make([]uint32, n)
	childCodes := make([]uint32, n)
	childMap := []uint32{0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7}
	for i := 0; i < n; i++ {
		a := uint32(i & 15)
		parentCodes[i] = a
		childCodes[i] = childMap[a]
	}
	resRows := []uint32{101, 4003, 9999, 15000}
	resCodes := []uint32{2, 2, 2, 2}
	for _, r := range resRows {
		childCodes[r] = 2
	}
	fd := &pipe.FDMapping{
		ParentCodes:   parentCodes,
		Map:           childMap,
		ResidualRows:  resRows,
		ResidualCodes: resCodes,
		CardB:         8,
	}
	fdTarget := []uint32{2}
	b.Run("FDFilter/Decoded", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			out := sel[:0]
			for r, c := range childCodes {
				if c == 2 {
					out = append(out, uint32(r))
				}
			}
			sink += int64(len(out))
		}
		_ = sink
	})
	b.Run("FDFilter/Compressed", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			out, _ := EvalLocalFDFilterInto(fd, fdTarget, &sc, sel)
			sink += int64(len(out))
		}
		_ = sink
	})
}
