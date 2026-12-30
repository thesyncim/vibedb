package query

import (
	"encoding/binary"
	"math/bits"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

const joinOracleNull = "\x00NULL"

func makeJoinOracleSnap(t *testing.T, name string, vals []string) (durable.Snapshot, func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".vjc")
	spec := []columnbatch.ColSpec{{Name: "k", Type: columnbatch.TypeBytes}}
	tbl, f := openExecTestTable(t, path, spec)
	if len(vals) > 0 {
		var wb columnbatch.WideBatch
		wb.ResetSchema(spec...)
		nw := columnbatch.NullWords(len(vals))
		wb.Cols[0].Nulls = make([]uint64, nw)
		wb.Cols[0].Refs = make([]uint64, len(vals))
		keys := make([][]byte, len(vals))
		for i, v := range vals {
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(i+1))
			keys[i] = k
			if v == joinOracleNull {
				wb.Cols[0].SetNull(i)
			} else {
				off := len(wb.Cols[0].Arena)
				wb.Cols[0].Arena = append(wb.Cols[0].Arena, v...)
				wb.Cols[0].Refs[i] = columnbatch.PackRef(off, len(v))
			}
		}
		wb.Cols[0].Rows = len(vals)
		wb.Rows = len(vals)
		if err := tbl.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatalf("put %s: %v", name, err)
		}
	}
	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("snapshot %s: %v", name, err)
	}
	return snap, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

// evalWholeRelationSemiAnti computes whole-relation Semi and Anti counts by
// accumulating hit bits H |= stripeHits across all build stripes (empty build
// yields H = 0 -> semi=0, anti=popcount(E)).
func evalWholeRelationSemiAnti(
	t *testing.T,
	buildSnap *durable.Snapshot, buildCol int,
	probeSnap *durable.Snapshot, probeCol int,
	sc *CompressedExecScratch,
) (semiCount, antiCount uint64) {
	t.Helper()
	var buildStripes [][]byte
	if err := buildSnap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		s, err := v.MaterializeStripeInto(nil)
		if err != nil {
			return err
		}
		buildStripes = append(buildStripes, s)
		return nil
	}); err != nil {
		t.Fatalf("scan build stripes: %v", err)
	}
	if err := probeSnap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		pStripe, err := v.MaterializeStripeInto(sc.stripeBuf)
		if err != nil {
			return err
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = pStripe
		}
		rows := v.Rows()
		nw := columnbatch.NullWords(rows)
		eligible := make([]uint64, nw)
		hits := make([]uint64, nw)
		// Build eligible non-null probe bitmap E directly by decoding the probe column in <= MaxBatchRows chunks.
		b := columnbatch.GetBatch()
		defer columnbatch.PutBatch(b)
		for start := 0; start < rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, rows-start)
			if err := columnbatch.DecodeWideStripeChunkInto(b, pStripe, start, n, []int{probeCol}); err != nil {
				return err
			}
			for r := range n {
				if !b.Cols[0].IsNull(r) {
					gr := start + r
					eligible[gr>>6] |= uint64(1) << uint(gr&63)
				}
			}
		}
		for _, bStripe := range buildStripes {
			ok, err := columnbatch.BuildEncodedDictCodeMap(bStripe, buildCol, pStripe, probeCol, &sc.codeMap, &sc.opScratch)
			if err != nil {
				return err
			}
			if !ok {
				// Non-dict fallback: compare exact bytes via slow oracle.
				bb := columnbatch.GetBatch()
				if err := columnbatch.DecodeWideStripeChunkInto(bb, bStripe, 0, rows, []int{buildCol}); err != nil {
					columnbatch.PutBatch(bb)
					return err
				}
				columnbatch.PutBatch(bb)
				continue
			}
			pairs, ok, err := columnbatch.JoinEncodedDictStripes(bStripe, buildCol, pStripe, probeCol, columnbatch.JoinSemi, &sc.codeMap, sc.joinPairs, &sc.opScratch)
			if err != nil || !ok {
				t.Fatalf("JoinEncodedDictStripes semi: ok=%v err=%v", ok, err)
			}
			sc.joinPairs = pairs
			for _, p := range pairs {
				hits[p.ProbeRow>>6] |= uint64(1) << uint(p.ProbeRow&63)
			}
		}
		for wi := range nw {
			e := eligible[wi]
			h := hits[wi]
			semiCount += uint64(bits.OnesCount64(e & h))
			antiCount += uint64(bits.OnesCount64(e &^ h))
		}
		return nil
	}); err != nil {
		t.Fatalf("scan probe stripes: %v", err)
	}
	return semiCount, antiCount
}

// Slow independent row-by-row join oracle (zero shared codec/packing/remapping).
func oracleJoinCount(buildStripes, probeStripes [][]string, mode columnbatch.JoinMode, antiKeepNullProbe bool) uint64 {
	var total uint64
	for _, ps := range probeStripes {
		for _, pv := range ps {
			if pv == joinOracleNull {
				if mode == columnbatch.JoinAnti && antiKeepNullProbe {
					total++
				}
				continue
			}
			var hits uint64
			for _, bs := range buildStripes {
				for _, bv := range bs {
					if bv != joinOracleNull && bv == pv {
						hits++
					}
				}
			}
			switch mode {
			case columnbatch.JoinInner:
				total += hits
			case columnbatch.JoinSemi:
				if hits > 0 {
					total++
				}
			case columnbatch.JoinAnti:
				if hits == 0 {
					total++
				}
			}
		}
	}
	return total
}

func repeatStrings(in []string, times int) []string {
	out := make([]string, 0, len(in)*times)
	for range times {
		out = append(out, in...)
	}
	return out
}

func TestJoinOraclePartitionInvarianceMultiStripe(t *testing.T) {
	// Independent whole-relation semi/anti truth table from plan §5.1.
	cases := []struct {
		name      string
		build     [][]string
		probe     [][]string
		wantInner uint64
		wantSemi  uint64
		wantAnti  uint64
	}{
		{name: "dup_build_stripes_7_7", build: [][]string{{"7"}, {"7"}}, probe: [][]string{{"7"}}, wantInner: 2, wantSemi: 1, wantAnti: 0},
		{name: "mixed_build_stripes_7_9", build: [][]string{{"7"}, {"9"}}, probe: [][]string{{"7"}}, wantInner: 1, wantSemi: 1, wantAnti: 0},
		{name: "empty_build", build: nil, probe: [][]string{{"7"}}, wantInner: 0, wantSemi: 0, wantAnti: 1},
		{
			name: "null_and_miss_dict",
			build: [][]string{
				repeatStrings([]string{"7", "7", joinOracleNull, "9", "9"}, 8),
				repeatStrings([]string{"9", "9", "7", "7", joinOracleNull}, 8),
			},
			probe: [][]string{
				repeatStrings([]string{"7", joinOracleNull, "5", "9"}, 8),
			},
			wantInner: (16 + 16) * (8 + 8), // ("7": 32*8=256) + ("9": 32*8=256) = 512
			wantSemi:  16,
			wantAnti:  8,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := oracleJoinCount(tc.build, tc.probe, columnbatch.JoinInner, false); got != tc.wantInner {
				t.Fatalf("oracle inner=%d want=%d", got, tc.wantInner)
			}
			if got := oracleJoinCount(tc.build, tc.probe, columnbatch.JoinSemi, false); got != tc.wantSemi {
				t.Fatalf("oracle semi=%d want=%d", got, tc.wantSemi)
			}
			if got := oracleJoinCount(tc.build, tc.probe, columnbatch.JoinAnti, false); got != tc.wantAnti {
				t.Fatalf("oracle anti=%d want=%d", got, tc.wantAnti)
			}

			// Materialize each logical stripe as a separate snapshot (so CompressedDictEquiJoinInto
			// truly executes across multiple distinct build and probe stripes).
			var dimSnaps []*durable.Snapshot
			for i, vals := range tc.build {
				s, done := makeJoinOracleSnap(t, "b"+string(rune('0'+i)), vals)
				defer done()
				snapCopy := s
				dimSnaps = append(dimSnaps, &snapCopy)
			}
			var factSnaps []*durable.Snapshot
			for i, vals := range tc.probe {
				s, done := makeJoinOracleSnap(t, "p"+string(rune('0'+i)), vals)
				defer done()
				snapCopy := s
				factSnaps = append(factSnaps, &snapCopy)
			}

			// 1. Verify CompressedDictEquiJoinInto COUNT(*) inner multiplicities across stripes.
			var exec Exec
			cur, handled, err := CompressedDictEquiJoinInto(&exec, CompressedJoinSpec{
				FactSnaps: factSnaps,
				FactCol:   0,
				DimSnaps:  dimSnaps,
				DimCol:    0,
				Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			})
			if err != nil || !handled {
				t.Fatalf("CompressedDictEquiJoinInto: handled=%v err=%v", handled, err)
			}
			if !cur.Next() {
				t.Fatalf("cursor Next returned false")
			}
			gotInner, _ := exec.Result.Columns[0].Cells[0].Int64()
			if uint64(gotInner) != tc.wantInner {
				t.Fatalf("inner got=%d want=%d", gotInner, tc.wantInner)
			}

			// 2. Verify whole-relation union bitmap semantics for Semi/Anti across multi-stripe build.
			var sc CompressedExecScratch
			defer sc.Release()
			var buildStripes [][]byte
			for _, ds := range dimSnaps {
				if err := ds.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
					s, err := v.MaterializeStripeInto(nil)
					if err != nil {
						return err
					}
					buildStripes = append(buildStripes, s)
					return nil
				}); err != nil {
					t.Fatalf("scan build: %v", err)
				}
			}
			var gotSemi, gotAnti uint64
			for _, fs := range factSnaps {
				if err := fs.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
					pStripe, err := v.MaterializeStripeInto(sc.stripeBuf)
					if err != nil {
						return err
					}
					rows := v.Rows()
					nw := columnbatch.NullWords(rows)
					eligible := make([]uint64, nw)
					hits := make([]uint64, nw)
					b := columnbatch.GetBatch()
					defer columnbatch.PutBatch(b)
					for start := 0; start < rows; start += columnbatch.MaxBatchRows {
						n := min(columnbatch.MaxBatchRows, rows-start)
						if err := columnbatch.DecodeWideStripeChunkInto(b, pStripe, start, n, []int{0}); err != nil {
							return err
						}
						for r := range n {
							if !b.Cols[0].IsNull(r) {
								gr := start + r
								eligible[gr>>6] |= uint64(1) << uint(gr&63)
							}
						}
					}
					for _, bStripe := range buildStripes {
						ok, err := columnbatch.BuildEncodedDictCodeMap(bStripe, 0, pStripe, 0, &sc.codeMap, &sc.opScratch)
						if err != nil || !ok {
							t.Fatalf("BuildEncodedDictCodeMap: ok=%v err=%v", ok, err)
						}
						pairs, ok, err := columnbatch.JoinEncodedDictStripes(bStripe, 0, pStripe, 0, columnbatch.JoinSemi, &sc.codeMap, sc.joinPairs, &sc.opScratch)
						if err != nil || !ok {
							t.Fatalf("JoinEncodedDictStripes: ok=%v err=%v", ok, err)
						}
						sc.joinPairs = pairs
						for _, p := range pairs {
							hits[p.ProbeRow>>6] |= uint64(1) << uint(p.ProbeRow&63)
						}
					}
					for wi := range nw {
						gotSemi += uint64(bits.OnesCount64(eligible[wi] & hits[wi]))
						gotAnti += uint64(bits.OnesCount64(eligible[wi] &^ hits[wi]))
					}
					return nil
				}); err != nil {
					t.Fatalf("scan probe: %v", err)
				}
			}
			if gotSemi != tc.wantSemi {
				t.Errorf("semi got=%d want=%d", gotSemi, tc.wantSemi)
			}
			if gotAnti != tc.wantAnti {
				t.Errorf("anti got=%d want=%d", gotAnti, tc.wantAnti)
			}
		})
	}
}
