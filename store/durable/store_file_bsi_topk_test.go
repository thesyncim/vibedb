package durable

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestDurableBSITopKAndCompoundParity(t *testing.T) {
	const rows = 8192
	_, snap := buildTestDurableDictBSITable(t, rows)
	var cbScratch ColumnBlockScratch
	dictIdx, err := BuildTableDictBSI(snap, []string{"/country", "/plan", "/endpoint"}, 128, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	numIdx, err := BuildTableBSIIndex(snap, []string{"/price"}, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	cView, _ := dictIdx.Column("/country")
	pView, _ := dictIdx.Column("/plan")
	prView, _ := numIdx.Column("/price")

	countries, cValid := scanStringColViaBlocks(t, snap, "/country", &cbScratch)
	plans, pValid := scanStringColViaBlocks(t, snap, "/plan", &cbScratch)
	prices, prValid := scanIntColViaBlocks(t, snap, "/price", &cbScratch)

	var tsc storeio.BSITopKScratch
	var dsc storeio.DictBSIScratch

	// 1. TopK parity (DESC NULLS LAST, ASC NULLS FIRST) vs full sorted scan.
	for _, desc := range []bool{false, true} {
		for _, nf := range []bool{false, true} {
			got, err := numIdx.TopK(nil, "/price", nil, 15, desc, nf, &tsc)
			if err != nil {
				t.Fatal(err)
			}
			var ref []storeio.BSITopKEntry
			for i := range rows {
				var v int64
				if prValid[i] {
					v = prices[i]
				}
				ref = append(ref, storeio.BSITopKEntry{RowID: uint32(i), Value: v, IsNull: !prValid[i]})
			}
			slices.SortFunc(ref, func(a, b storeio.BSITopKEntry) int {
				if a.IsNull != b.IsNull {
					if nf {
						if a.IsNull {
							return -1
						}
						return 1
					}
					if a.IsNull {
						return 1
					}
					return -1
				}
				if !a.IsNull && a.Value != b.Value {
					if desc {
						if a.Value > b.Value {
							return -1
						}
						return 1
					}
					if a.Value < b.Value {
						return -1
					}
					return 1
				}
				if a.RowID < b.RowID {
					return -1
				}
				if a.RowID > b.RowID {
					return 1
				}
				return 0
			})
			ref = ref[:15]
			if !slices.Equal(got, ref) {
				t.Fatalf("TopK desc=%v nf=%v:\ngot  %v\nwant %v", desc, nf, got, ref)
			}
		}
	}

	// 2. CountDistinct with mask.
	mRaw, err := dictIdx.EqStringInto(nil, "/plan", []byte("pro"), nil, &dsc)
	if err != nil {
		t.Fatal(err)
	}
	var mv storeio.RoaringView
	if err := storeio.OpenVRP1Into(mRaw, &mv); err != nil {
		t.Fatal(err)
	}
	gotCD, err := dictIdx.CountDistinct("/country", &mv, &tsc)
	if err != nil {
		t.Fatal(err)
	}
	wantSet := make(map[string]struct{})
	for i := range rows {
		if pValid[i] && string(plans[i]) == "pro" && cValid[i] {
			wantSet[string(countries[i])] = struct{}{}
		}
	}
	if gotCD != uint64(len(wantSet)) {
		t.Fatalf("CountDistinct: got %d want %d", gotCD, len(wantSet))
	}

	// 3. CompoundCountSum + CompoundCountDistinct.
	dPreds := []storeio.CompoundDictPred{
		{View: cView, Op: storeio.DictOpInSorted, InVals: [][]byte{[]byte("BR"), []byte("DE"), []byte("US")}},
		{View: pView, Op: storeio.DictOpPrefix, Val: []byte("e")}, // enterprise
	}
	iPreds := []storeio.CompoundIntPred{{View: prView, Lo: 1000, Hi: 80000}}
	gotCnt, gotSum, gotNN, gotOK := CompoundCountSum(dPreds, iPreds, prView, &tsc)
	var wantCnt uint64
	var wantSum int64
	var wantNN bool
	for i := range rows {
		if !cValid[i] {
			continue
		}
		cs := string(countries[i])
		if cs != "BR" && cs != "DE" && cs != "US" {
			continue
		}
		if !pValid[i] || !bytes.HasPrefix(plans[i], []byte("e")) {
			continue
		}
		if !prValid[i] || prices[i] < 1000 || prices[i] > 80000 {
			continue
		}
		wantCnt++
		wantSum += prices[i]
		wantNN = true
	}
	if !gotOK || gotCnt != wantCnt || gotSum != wantSum || gotNN != wantNN {
		t.Fatalf("CompoundCountSum: got (%d,%d,%v,%v) want (%d,%d,%v,true)", gotCnt, gotSum, gotNN, gotOK, wantCnt, wantSum, wantNN)
	}
	gotCompCD := CompoundCountDistinct([]storeio.CompoundDictPred{{View: pView, Op: storeio.DictOpEq, Val: []byte("starter")}}, iPreds, cView, &tsc)
	wantCompCD := make(map[string]struct{})
	for i := range rows {
		if cValid[i] && pValid[i] && string(plans[i]) == "starter" && prValid[i] && prices[i] >= 1000 && prices[i] <= 80000 {
			wantCompCD[string(countries[i])] = struct{}{}
		}
	}
	if gotCompCD != uint64(len(wantCompCD)) {
		t.Fatalf("CompoundCountDistinct: got %d want %d", gotCompCD, len(wantCompCD))
	}
}

func TestDurableBSITopKZeroAllocs(t *testing.T) {
	const rows = 4096
	_, snap := buildTestDurableDictBSITable(t, rows)
	var cbScratch ColumnBlockScratch
	dictIdx, _ := BuildTableDictBSI(snap, []string{"/country", "/plan"}, 128, &cbScratch)
	numIdx, _ := BuildTableBSIIndex(snap, []string{"/price"}, &cbScratch)
	cView, _ := dictIdx.Column("/country")
	pView, _ := dictIdx.Column("/plan")
	prView, _ := numIdx.Column("/price")

	var tsc storeio.BSITopKScratch
	var dsc storeio.DictBSIScratch
	mRaw, _ := dictIdx.EqStringInto(nil, "/plan", []byte("pro"), nil, &dsc)
	var mv storeio.RoaringView
	_ = storeio.OpenVRP1Into(mRaw, &mv)
	out := make([]storeio.BSITopKEntry, 0, 16)
	dPreds := []storeio.CompoundDictPred{
		{View: cView, Op: storeio.DictOpEq, Val: []byte("US")},
		{View: pView, Op: storeio.DictOpEq, Val: []byte("pro")},
	}
	iPreds := []storeio.CompoundIntPred{{View: prView, Lo: 1000, Hi: 50000}}

	// Warm all scratch.
	out, _ = numIdx.TopK(out[:0], "/price", &mv, 10, true, false, &tsc)
	_, _ = dictIdx.CountDistinct("/country", &mv, &tsc)
	_, _, _, _ = CompoundCountSum(dPreds, iPreds, prView, &tsc)
	_ = CompoundCountDistinct(dPreds, iPreds, cView, &tsc)

	for _, c := range []struct {
		name string
		fn   func()
	}{
		{"TopK", func() { out, _ = numIdx.TopK(out[:0], "/price", &mv, 10, true, false, &tsc) }},
		{"CountDistinct", func() { _, _ = dictIdx.CountDistinct("/country", &mv, &tsc) }},
		{"CompoundCountSum", func() { _, _, _, _ = CompoundCountSum(dPreds, iPreds, prView, &tsc) }},
		{"CompoundCountDistinct", func() { _ = CompoundCountDistinct(dPreds, iPreds, cView, &tsc) }},
	} {
		if a := alloctest.PerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func BenchmarkDurableBSITopK(b *testing.B) {
	const rows = 32768
	_, snap := buildTestDurableDictBSITable(b, rows)
	var cbScratch ColumnBlockScratch
	dictIdx, err := BuildTableDictBSI(snap, []string{"/country", "/plan"}, 128, &cbScratch)
	if err != nil {
		b.Fatal(err)
	}
	numIdx, err := BuildTableBSIIndex(snap, []string{"/price"}, &cbScratch)
	if err != nil {
		b.Fatal(err)
	}
	cView, _ := dictIdx.Column("/country")
	pView, _ := dictIdx.Column("/plan")
	prView, _ := numIdx.Column("/price")

	var tsc storeio.BSITopKScratch
	var dsc storeio.DictBSIScratch
	mRaw, _ := dictIdx.EqStringInto(nil, "/plan", []byte("pro"), nil, &dsc)
	var mv storeio.RoaringView
	_ = storeio.OpenVRP1Into(mRaw, &mv)
	out := make([]storeio.BSITopKEntry, 0, 16)
	dPreds := []storeio.CompoundDictPred{
		{View: cView, Op: storeio.DictOpInSorted, InVals: [][]byte{[]byte("BR"), []byte("DE"), []byte("US")}},
		{View: pView, Op: storeio.DictOpEq, Val: []byte("pro")},
	}
	iPreds := []storeio.CompoundIntPred{{View: prView, Lo: 1000, Hi: 50000}}

	// Warm all scratch.
	out, _ = numIdx.TopK(out[:0], "/price", nil, 10, true, false, &tsc)
	_, _ = dictIdx.CountDistinct("/country", &mv, &tsc)
	_, _, _, _ = CompoundCountSum(dPreds, iPreds, prView, &tsc)
	_ = CompoundCountDistinct(dPreds, iPreds, cView, &tsc)

	fPrice, _ := NewProjectionFilter([]string{"/price"})
	fCPP, _ := NewProjectionFilter([]string{"/country", "/plan", "/price"})
	readRawStr := func(cb *storeio.ColumnBlock, vi int) ([]byte, bool) {
		var raw []byte
		switch cb.Kind {
		case storeio.ColumnBlockDict:
			raw = cb.Entries[cb.Codes[vi]]
		case storeio.ColumnBlockJSON:
			sp := cb.Spans[vi]
			raw = cb.Data[sp.Start:sp.End]
		default:
			return nil, false
		}
		if len(raw) < 2 || raw[0] != '"' {
			return nil, false
		}
		return raw[1 : len(raw)-1], true
	}
	readInt := func(cb *storeio.ColumnBlock, vi int) (int64, bool) {
		switch cb.Kind {
		case storeio.ColumnBlockInts:
			return cb.Ints[vi], true
		case storeio.ColumnBlockDict:
			v, ok, isNull := parseStrictCanonicalInt64(cb.Entries[cb.Codes[vi]])
			return v, ok && !isNull
		case storeio.ColumnBlockJSON:
			sp := cb.Spans[vi]
			v, ok, isNull := parseStrictCanonicalInt64(cb.Data[sp.Start:sp.End])
			return v, ok && !isNull
		default:
			return 0, false
		}
	}
	_ = rand.New(rand.NewPCG(1, 2))

	b.Run("BSI_Top10_Price", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out, _ = numIdx.TopK(out[:0], "/price", nil, 10, true, false, &tsc)
		}
	})
	b.Run("VJC_Scan_Top10_Price", func(b *testing.B) {
		vals := make([]int64, 0, rows)
		b.ReportAllocs()
		for b.Loop() {
			vals = vals[:0]
			_, _ = snap.VisitColumnBlocks(fPrice, nil, nil, false, -1, 0, nil, &cbScratch,
				func(n int, cols []storeio.ColumnBlock) error {
					cb := &cols[0]
					if cb.Kind == storeio.ColumnBlockMissing {
						return nil
					}
					vi := 0
					for r := range n {
						if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
							continue
						}
						v, ok := readInt(cb, vi)
						vi++
						if ok {
							vals = append(vals, v)
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			slices.Sort(vals)
			_ = vals[len(vals)-10:]
		}
	})
	b.Run("VBD1_CountDistinct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = dictIdx.CountDistinct("/country", &mv, &tsc)
		}
	})
	b.Run("Compound_CountSum", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, _, _ = CompoundCountSum(dPreds, iPreds, prView, &tsc)
		}
	})
	b.Run("VJC_Scan_Compound_CountSum", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var cnt uint64
			var sum int64
			_, _ = snap.VisitColumnBlocks(fCPP, nil, nil, false, -1, 0, nil, &cbScratch,
				func(n int, cols []storeio.ColumnBlock) error {
					cCol, pCol, prCol := &cols[0], &cols[1], &cols[2]
					ci, pi, pri := 0, 0, 0
					for r := range n {
						cN := cCol.Kind == storeio.ColumnBlockMissing || (cCol.Nulls != nil && (cCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						pN := pCol.Kind == storeio.ColumnBlockMissing || (pCol.Nulls != nil && (pCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						prN := prCol.Kind == storeio.ColumnBlockMissing || (prCol.Nulls != nil && (prCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						var cs, ps []byte
						var cOK, pOK bool
						if !cN {
							cs, cOK = readRawStr(cCol, ci)
							ci++
						}
						if !pN {
							ps, pOK = readRawStr(pCol, pi)
							pi++
						}
						if !prN {
							pv, prOK := readInt(prCol, pri)
							pri++
							if cOK && pOK && prOK && pv >= 1000 && pv <= 50000 && bytes.Equal(ps, []byte("pro")) {
								if bytes.Equal(cs, []byte("BR")) || bytes.Equal(cs, []byte("DE")) || bytes.Equal(cs, []byte("US")) {
									cnt++
									sum += pv
								}
							}
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			_ = cnt
			_ = sum
		}
	})
	b.Run("Compound_CountDistinct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = CompoundCountDistinct(dPreds[1:], iPreds, cView, &tsc)
		}
	})
}
