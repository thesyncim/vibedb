package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func createZoneTestTable(tb testing.TB, nRows int, mixed bool) (*Table, *os.File) {
	tb.Helper()
	f, err := os.CreateTemp(tb.TempDir(), "zonemap-*.vjc")
	if err != nil {
		tb.Fatal(err)
	}
	table, err := Create(f, Options{
		ResidentBytes:     64 << 20,
		Backend:           BackendPortable,
		MaxBatchDocuments: 128,
	})
	if err != nil {
		f.Close()
		tb.Fatal(err)
	}
	regions := []string{"us-east", "us-west", "eu-west", "eu-central", "ap-south", "ap-east"}
	rng := rand.New(rand.NewSource(42))
	const batchSize = 128
	for base := 0; base < nRows; base += batchSize {
		end := min(base+batchSize, nRows)
		if err := table.Update(func(batch *WriteBatch) error {
			for i := base; i < end; i++ {
				key := fmt.Sprintf("%08d", i)
				var doc []byte
				if mixed && i%997 == 3 {
					// Keep wide docs inline (large multi-field row triggering JSON/mixed shapes).
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"eu-west","score":%d,"pad":"%s"}`,
						i, int64(i)*10, i%100, strings.Repeat("wide-", 80))
				} else if mixed && i%17 == 0 {
					// Missing score, escaped region string.
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"esc\"%d"}`, i, int64(i)*10, i%4)
				} else if mixed && i%23 == 0 {
					// Non-int score (float) and explicit null ts.
					doc = fmt.Appendf(nil, `{"id":%d,"ts":null,"region":"%s","score":1.5}`, i, regions[i%len(regions)])
				} else if i%19 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"%s","score":null}`, i, int64(i)*10, regions[i%len(regions)])
				} else {
					reg := regions[(i/256)%len(regions)]
					if mixed {
						reg = regions[rng.Intn(len(regions))]
					}
					// Include deterministic per-row text so leaves span realistic multi-page .vjc sizes.
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"%s","score":%d,"note":"row-%08x-%08x-%08x"}`,
						i, int64(i)*10, reg, (i*37)%1000, uint32(i)*2654435761, uint32(i)*2246822519, uint32(i)*3266489917)
				}
				if err := batch.Put([]byte(key), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			table.Close()
			f.Close()
			tb.Fatal(err)
		}
	}
	return table, f
}

func countMatchingRows(
	tb testing.TB,
	snap *Snapshot,
	filter *ProjectionFilter,
	idx *LeafZoneIndex,
	expr storeio.LeafZoneExpr,
	match func(ts int64, tsOK bool, region string, regOK bool, score int64, scoreOK bool) bool,
	useZone bool,
) (int, PrunedScanResult) {
	tb.Helper()
	var scratch ColumnBlockScratch
	var pruner storeio.LeafZonePruner
	var cands []uint32
	hits := 0
	var keyBuf [64]byte
	_ = keyBuf

	countBlock := func(rows int, cols []storeio.ColumnBlock) error {
		bTS, bReg, bScore := &cols[0], &cols[1], &cols[2]
		iTS, iReg, iScore := 0, 0, 0
		for r := range rows {
			var ts int64
			tsOK := false
			if bTS.Kind == storeio.ColumnBlockInts && (bTS.Nulls == nil || bTS.Nulls[r>>6]>>(r&63)&1 == 0) {
				ts, tsOK = bTS.Ints[iTS], true
				iTS++
			} else if bTS.Kind != storeio.ColumnBlockMissing && (bTS.Nulls == nil || bTS.Nulls[r>>6]>>(r&63)&1 == 0) {
				if bTS.Kind == storeio.ColumnBlockDict {
					if v, ok := parseZoneInt64(bTS.Entries[bTS.Codes[iTS]]); ok {
						ts, tsOK = v, true
					}
					iTS++
				} else if bTS.Kind == storeio.ColumnBlockJSON {
					sp := bTS.Spans[iTS]
					if v, ok := parseZoneInt64(bTS.Data[sp.Start:sp.End]); ok {
						ts, tsOK = v, true
					}
					iTS++
				}
			}
			var reg string
			regOK := false
			if bReg.Kind != storeio.ColumnBlockMissing && (bReg.Nulls == nil || bReg.Nulls[r>>6]>>(r&63)&1 == 0) {
				var raw []byte
				switch bReg.Kind {
				case storeio.ColumnBlockDict:
					raw = bReg.Entries[bReg.Codes[iReg]]
				case storeio.ColumnBlockJSON:
					sp := bReg.Spans[iReg]
					raw = bReg.Data[sp.Start:sp.End]
				}
				iReg++
				if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
					reg, regOK = string(raw[1:len(raw)-1]), true
				}
			}
			var score int64
			scoreOK := false
			if bScore.Kind == storeio.ColumnBlockInts && (bScore.Nulls == nil || bScore.Nulls[r>>6]>>(r&63)&1 == 0) {
				score, scoreOK = bScore.Ints[iScore], true
				iScore++
			} else if bScore.Kind != storeio.ColumnBlockMissing && (bScore.Nulls == nil || bScore.Nulls[r>>6]>>(r&63)&1 == 0) {
				switch bScore.Kind {
				case storeio.ColumnBlockDict:
					if v, ok := parseZoneInt64(bScore.Entries[bScore.Codes[iScore]]); ok {
						score, scoreOK = v, true
					}
				case storeio.ColumnBlockJSON:
					sp := bScore.Spans[iScore]
					if v, ok := parseZoneInt64(bScore.Data[sp.Start:sp.End]); ok {
						score, scoreOK = v, true
					}
				}
				iScore++
			}
			if match(ts, tsOK, reg, regOK, score, scoreOK) {
				hits++
			}
		}
		return nil
	}
	countRaw := func(raw []byte) error {
		var ts int64
		var tsOK bool
		var reg string
		var regOK bool
		var score int64
		var scoreOK bool
		// Extract simple JSON fields without external imports.
		extract := func(field string) ([]byte, bool) {
			idx := bytes.Index(raw, []byte(field))
			if idx < 0 {
				return nil, false
			}
			p := idx + len(field)
			end := p
			if p < len(raw) && raw[p] == '"' {
				end++
				for end < len(raw) {
					if raw[end] == '\\' && end+1 < len(raw) {
						end += 2
						continue
					}
					if raw[end] == '"' {
						end++
						break
					}
					end++
				}
			} else {
				for end < len(raw) && raw[end] != ',' && raw[end] != '}' {
					end++
				}
			}
			return raw[p:end], true
		}
		if b, ok := extract(`"ts":`); ok {
			if v, vok := parseZoneInt64(b); vok {
				ts, tsOK = v, true
			}
		}
		if b, ok := extract(`"region":`); ok && len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
			reg, regOK = string(b[1:len(b)-1]), true
		}
		if b, ok := extract(`"score":`); ok {
			if v, vok := parseZoneInt64(b); vok {
				score, scoreOK = v, true
			}
		}
		if match(ts, tsOK, reg, regOK, score, scoreOK) {
			hits++
		}
		return nil
	}

	var res PrunedScanResult
	var err error
	if useZone {
		res, err = idx.VisitPrunedColumnBlocks(snap, filter, expr, 0, &pruner, &cands, &scratch, countBlock, countRaw)
	} else {
		var r ColumnBlockResult
		r, err = snap.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, &scratch, countBlock, countRaw)
		res = PrunedScanResult{ColumnBlockResult: r}
	}
	if err != nil {
		tb.Fatal(err)
	}
	return hits, res
}

func TestDurableLeafZoneExactParity(t *testing.T) {
	const nRows = 16384
	cols := []storeio.LeafZoneColSpec{
		{Name: "/ts", Kind: storeio.LeafZoneInt},
		{Name: "/region", Kind: storeio.LeafZoneBytes},
		{Name: "/score", Kind: storeio.LeafZoneInt},
	}
	paths := []string{"/ts", "/region", "/score"}
	filter, err := NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}

	for _, mixed := range []bool{false, true} {
		name := "clean"
		if mixed {
			name = "mixed"
		}
		t.Run(name, func(t *testing.T) {
			table, f := createZoneTestTable(t, nRows, mixed)
			defer f.Close()
			defer table.Close()
			snap, err := table.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()

			var scratch ColumnBlockScratch
			idx, err := BuildLeafZoneIndex(snap, cols, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%s: rows=%d leaves=%d vzm1=%d B (%.4f B/row)",
				name, nRows, idx.NumLeaves(), idx.VZM1Bytes(), float64(idx.VZM1Bytes())/float64(nRows))
			if idx.NumLeaves() < 2 {
				t.Fatalf("expected multi-leaf .vjc table, got %d leaves", idx.NumLeaves())
			}

			midTS := int64(nRows/2) * 10
			cases := []struct {
				name  string
				expr  storeio.LeafZoneExpr
				match func(ts int64, tsOK bool, reg string, regOK bool, score int64, scoreOK bool) bool
			}{
				{
					name: "point_eq",
					expr: storeio.ZoneIntEq(0, midTS),
					match: func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
						return tsOK && ts == midTS
					},
				},
				{
					name: "range_1pct",
					expr: storeio.ZoneIntBetween(0, midTS, midTS+int64(nRows/100)*10),
					match: func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
						return tsOK && ts >= midTS && ts <= midTS+int64(nRows/100)*10
					},
				},
				{
					name: "range_0.1pct",
					expr: storeio.ZoneIntBetween(0, midTS, midTS+int64(nRows/1000)*10),
					match: func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
						return tsOK && ts >= midTS && ts <= midTS+int64(nRows/1000)*10
					},
				},
				{
					name: "compound_and",
					expr: storeio.ZoneAnd(
						storeio.ZoneIntBetween(0, midTS, midTS+2000),
						storeio.ZoneBytesEq(1, []byte("eu-west")),
					),
					match: func(ts int64, tsOK bool, reg string, regOK bool, _ int64, _ bool) bool {
						return tsOK && ts >= midTS && ts <= midTS+2000 && regOK && reg == "eu-west"
					},
				},
				{
					name: "compound_or",
					expr: storeio.ZoneOr(storeio.ZoneIntEq(0, 100), storeio.ZoneIntEq(0, midTS)),
					match: func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
						return tsOK && (ts == 100 || ts == midTS)
					},
				},
				{
					name: "in_list",
					expr: storeio.ZoneIntIn(0, []int64{20, 40, midTS, int64(nRows-2) * 10}),
					match: func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
						return tsOK && (ts == 20 || ts == 40 || ts == midTS || ts == int64(nRows-2)*10)
					},
				},
				{
					name: "bytes_eq",
					expr: storeio.ZoneBytesEq(1, []byte("ap-south")),
					match: func(_ int64, _ bool, reg string, regOK bool, _ int64, _ bool) bool {
						return regOK && reg == "ap-south"
					},
				},
				{
					name: "bytes_range",
					expr: storeio.ZoneBytesRange(1, []byte("eu-central"), []byte("eu-west")),
					match: func(_ int64, _ bool, reg string, regOK bool, _ int64, _ bool) bool {
						return regOK && reg >= "eu-central" && reg <= "eu-west"
					},
				},
				{
					name: "is_null",
					expr: storeio.ZoneIsNull(2),
					match: func(_ int64, _ bool, _ string, _ bool, _ int64, scoreOK bool) bool {
						return !scoreOK
					},
				},
				{
					name: "not_null",
					expr: storeio.ZoneNotNull(2),
					match: func(_ int64, _ bool, _ string, _ bool, _ int64, scoreOK bool) bool {
						return scoreOK
					},
				},
				{
					name: "empty_miss",
					expr: storeio.ZoneIntEq(0, int64(nRows)*10+999999),
					match: func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
						return tsOK && ts == int64(nRows)*10+999999
					},
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					want, _ := countMatchingRows(t, snap, filter, idx, tc.expr, tc.match, false)
					got, res := countMatchingRows(t, snap, filter, idx, tc.expr, tc.match, true)
					if !res.UsedZoneMap {
						t.Fatalf("expected UsedZoneMap=true")
					}
					if got != want {
						t.Fatalf("parity mismatch: got %d, want %d (leaves visited %d/%d)", got, want, res.LeavesVisited, res.LeavesTotal)
					}
					if tc.name == "point_eq" || tc.name == "empty_miss" {
						if res.LeavesSkipped == 0 {
							t.Fatalf("expected leaves skipped on %s, got %d/%d", tc.name, res.LeavesVisited, res.LeavesTotal)
						}
					}
				})
			}
		})
	}
}

func TestDurableLeafZoneVZM1RoundTripAndCorruption(t *testing.T) {
	cols := []storeio.LeafZoneColSpec{
		{Name: "/ts", Kind: storeio.LeafZoneInt},
		{Name: "/region", Kind: storeio.LeafZoneBytes},
	}
	table, f := createZoneTestTable(t, 4096, false)
	defer f.Close()
	defer table.Close()
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	idx, err := BuildLeafZoneIndex(snap, cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := idx.AppendVZM1Into(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != idx.VZM1Bytes() {
		t.Fatalf("encoded len %d != VZM1Bytes %d", len(raw), idx.VZM1Bytes())
	}

	var decoded storeio.LeafZoneTable
	if err := DecodeVZM1Into(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.NumCols() != 2 || decoded.NumLeaves() != idx.NumLeaves() {
		t.Fatalf("decoded (%d cols, %d leaves) != (%d, %d)", decoded.NumCols(), decoded.NumLeaves(), 2, idx.NumLeaves())
	}
	expr := storeio.ZoneIntEq(0, 20000)
	want := idx.Table().PruneLeavesInto(nil, expr)
	got := decoded.PruneLeavesInto(nil, expr)
	if len(got) != len(want) {
		t.Fatalf("pruned len %d != %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("pruned[%d]=%d != %d", i, got[i], want[i])
		}
	}

	// Corrupt CRC bit flip.
	bad := append([]byte(nil), raw...)
	bad[len(bad)/2] ^= 0x01
	if err := DecodeVZM1Into(bad, &decoded); !errors.Is(err, storeio.ErrLeafZoneCorrupt) {
		t.Fatalf("bit flip err = %v, want ErrLeafZoneCorrupt", err)
	}
	// Truncated.
	if err := DecodeVZM1Into(raw[:len(raw)-3], &decoded); !errors.Is(err, storeio.ErrLeafZoneCorrupt) {
		t.Fatalf("truncated err = %v, want ErrLeafZoneCorrupt", err)
	}
	// Trailing byte.
	if err := DecodeVZM1Into(append(append([]byte(nil), raw...), 0), &decoded); !errors.Is(err, storeio.ErrLeafZoneCorrupt) {
		t.Fatalf("trailing byte err = %v, want ErrLeafZoneCorrupt", err)
	}
}

func TestDurableLeafZoneStaleSnapshotFallback(t *testing.T) {
	cols := []storeio.LeafZoneColSpec{
		{Name: "/ts", Kind: storeio.LeafZoneInt},
		{Name: "/region", Kind: storeio.LeafZoneBytes},
		{Name: "/score", Kind: storeio.LeafZoneInt},
	}
	filter, err := NewProjectionFilter([]string{"/ts", "/region", "/score"})
	if err != nil {
		t.Fatal(err)
	}
	table, f := createZoneTestTable(t, 4096, false)
	defer f.Close()
	defer table.Close()
	snap1, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap1.Close()

	idx, err := BuildLeafZoneIndex(snap1, cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !idx.MatchesSnapshot(snap1) {
		t.Fatal("fresh index did not match its own snapshot")
	}

	// Append a new row with ts=999999999 (which old zone index would prune!).
	const targetTS int64 = 999999999
	if err := table.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("99999999"), fmt.Appendf(nil, `{"id":99999999,"ts":%d,"region":"us-east","score":1}`, targetTS))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()

	if idx.MatchesSnapshot(snap2) {
		t.Fatal("stale index falsely matched mutated snapshot")
	}
	var pruner storeio.LeafZonePruner
	if cands, ok := idx.PruneTableLeavesInto(snap2, nil, &pruner, storeio.ZoneIntEq(0, targetTS)); ok || cands != nil {
		t.Fatalf("stale PruneTableLeavesInto returned (%v, %v), want (nil, false)", cands, ok)
	}
	got, res := countMatchingRows(t, snap2, filter, idx, storeio.ZoneIntEq(0, targetTS),
		func(ts int64, tsOK bool, _ string, _ bool, _ int64, _ bool) bool {
			return tsOK && ts == targetTS
		}, true)
	if res.UsedZoneMap {
		t.Fatal("stale index should have fallen back with UsedZoneMap=false")
	}
	if got != 1 {
		t.Fatalf("fallback scan got %d rows, want 1", got)
	}
}

func TestDurableLeafZoneZeroAllocs(t *testing.T) {
	cols := []storeio.LeafZoneColSpec{
		{Name: "/ts", Kind: storeio.LeafZoneInt},
		{Name: "/region", Kind: storeio.LeafZoneBytes},
		{Name: "/score", Kind: storeio.LeafZoneInt},
	}
	table, f := createZoneTestTable(t, 4096, false)
	defer f.Close()
	defer table.Close()
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	idx, err := BuildLeafZoneIndex(snap, cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	var pruner storeio.LeafZonePruner
	cands := make([]uint32, 0, idx.NumLeaves())
	encBuf := make([]byte, 0, idx.VZM1Bytes())
	inVals := []int64{10, 500, 10000, 20000}

	cases := []struct {
		name string
		expr storeio.LeafZoneExpr
	}{
		{"point_eq", storeio.ZoneIntEq(0, 20000)},
		{"range", storeio.ZoneIntBetween(0, 10000, 15000)},
		{"compound_and", storeio.ZoneAnd(storeio.ZoneIntBetween(0, 10000, 15000), storeio.ZoneBytesEq(1, []byte("eu-west")))},
		{"compound_or", storeio.ZoneOr(storeio.ZoneIntEq(0, 100), storeio.ZoneIntEq(0, 30000))},
		{"in_list", storeio.ZoneIntIn(0, inVals)},
		{"bytes_eq", storeio.ZoneBytesEq(1, []byte("ap-south"))},
		{"is_null", storeio.ZoneIsNull(2)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var ok bool
			cands, ok = idx.PruneTableLeavesInto(snap, cands[:0], &pruner, tc.expr)
			if !ok {
				t.Fatal("unexpected mismatch")
			}
			allocs := alloctest.PerRun(100, func() {
				cands, ok = idx.PruneTableLeavesInto(snap, cands[:0], &pruner, tc.expr)
				if !ok {
					t.Fatal("unexpected mismatch")
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f times per run, want 0", tc.name, allocs)
			}
		})
	}

	t.Run("append_vzm1", func(t *testing.T) {
		var err error
		encBuf, err = idx.AppendVZM1Into(encBuf[:0])
		if err != nil {
			t.Fatal(err)
		}
		allocs := alloctest.PerRun(100, func() {
			encBuf, err = idx.AppendVZM1Into(encBuf[:0])
			if err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("AppendVZM1Into allocated %.2f times per run, want 0", allocs)
		}
	})
}

func BenchmarkDurableLeafZoneScan(b *testing.B) {
	const nRows = 32768
	cols := []storeio.LeafZoneColSpec{
		{Name: "/ts", Kind: storeio.LeafZoneInt},
		{Name: "/region", Kind: storeio.LeafZoneBytes},
		{Name: "/score", Kind: storeio.LeafZoneInt},
	}
	filter, err := NewProjectionFilter([]string{"/ts", "/region", "/score"})
	if err != nil {
		b.Fatal(err)
	}
	table, f := createZoneTestTable(b, nRows, false)
	defer f.Close()
	defer table.Close()
	snap, err := table.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	var scratch ColumnBlockScratch
	idx, err := BuildLeafZoneIndex(snap, cols, &scratch)
	if err != nil {
		b.Fatal(err)
	}
	vzmBytesPerRow := float64(idx.VZM1Bytes()) / float64(nRows)
	midTS := int64(nRows/2) * 10
	queries := []struct {
		name string
		expr storeio.LeafZoneExpr
	}{
		{"point_eq", storeio.ZoneIntEq(0, midTS)},
		{"range_1pct", storeio.ZoneIntBetween(0, midTS, midTS+int64(nRows/100)*10)},
		{"range_0.1pct", storeio.ZoneIntBetween(0, midTS, midTS+int64(nRows/1000)*10)},
		{"compound_and", storeio.ZoneAnd(storeio.ZoneIntBetween(0, midTS, midTS+2000), storeio.ZoneBytesEq(1, []byte("eu-west")))},
		{"empty_miss", storeio.ZoneIntEq(0, int64(nRows)*10+999999)},
	}

	visitNoop := func(int, []storeio.ColumnBlock) error { return nil }
	rowNoop := func([]byte) error { return nil }
	var pruner storeio.LeafZonePruner
	cands := make([]uint32, 0, idx.NumLeaves())

	b.Run("FullScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(idx.NumLeaves()), "leaves_total")
		b.ReportMetric(vzmBytesPerRow, "vzm1_B/row")
		b.ResetTimer()
		for b.Loop() {
			if _, err := snap.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, &scratch, visitNoop, rowNoop); err != nil {
				b.Fatal(err)
			}
		}
	})

	for _, q := range queries {
		b.Run("Pruned_"+q.name, func(b *testing.B) {
			res, err := idx.VisitPrunedColumnBlocks(snap, filter, q.expr, 0, &pruner, &cands, &scratch, visitNoop, rowNoop)
			if err != nil {
				b.Fatal(err)
			}
			skipPct := 100 * float64(res.LeavesSkipped) / float64(max(res.LeavesTotal, 1))
			b.ReportAllocs()
			b.ReportMetric(float64(res.LeavesTotal), "leaves_total")
			b.ReportMetric(float64(res.LeavesVisited), "leaves_visited")
			b.ReportMetric(skipPct, "skip_pct")
			b.ReportMetric(vzmBytesPerRow, "vzm1_B/row")
			b.ResetTimer()
			for b.Loop() {
				if _, err := idx.VisitPrunedColumnBlocks(snap, filter, q.expr, 0, &pruner, &cands, &scratch, visitNoop, rowNoop); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
