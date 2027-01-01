package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildVCSDTopNTestSnapshot(t *testing.T, name string, specs []columnbatch.ColSpec, rows int, fill func(b *columnbatch.Batch, row int)) *durable.Snapshot {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	const chunk = 2048
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		for i := range n {
			idx := start + i
			kb := keysBuf[i*8 : i*8+8]
			binary.BigEndian.PutUint64(kb, uint64(idx))
			keys[i] = kb
			fill(b, idx)
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			t.Fatalf("put batch: %v", err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return snap
}

func mustVCSDTestPath(spec string) compiledPath {
	cp, err := compilePath(spec)
	if err != nil {
		panic(err)
	}
	return cp
}

func testVCSDTextTopNPlan(orderDir Direction, limit int, tieCol string, tieDir Direction) *plan {
	cols := []planColumn{
		{value: 0, num: -1, slot: -1},
		{value: 1, num: -1, slot: -1},
		{value: 2, num: -1, slot: -1},
	}
	order := []planOrder{{value: 1, dir: orderDir, sem: semanticDefault}}
	if tieCol != "" {
		order = append(order, planOrder{value: 2, dir: tieDir, sem: semanticDefault})
	}
	return &plan{
		headers:    []string{"id", "txt", "tie"},
		valuePaths: []compiledPath{mustVCSDTestPath("id"), mustVCSDTestPath("txt"), mustVCSDTestPath("tie")},
		columns:    cols,
		order:      order,
		hasLimit:   limit > 0,
		limit:      limit,
	}
}

func TestFileColumnarVCSDTextTopN(t *testing.T) {
	const rows = 4096
	type rec struct {
		id      int64
		txtNull bool
		txt     string
		tieNull bool
		tie     int64
	}
	data := make([]rec, rows)
	prefixes := []string{"aa", "aa12", "aa1234567890", "aa1234567890-long-suffix", "bb", "mm-inline", "zz-out-of-line-payload-very-long"}
	for i := range rows {
		r := rec{id: int64(i)}
		if i%19 == 0 {
			r.txtNull = true
		} else {
			base := prefixes[(i*7)%len(prefixes)]
			if i%3 == 0 {
				r.txt = fmt.Sprintf("%s-%03d", base, (i*13)%37)
			} else {
				r.txt = base
			}
		}
		if i%11 == 0 {
			r.tieNull = true
		} else {
			r.tie = int64((i * 29) % 50)
		}
		data[i] = r
	}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "txt", Type: columnbatch.TypeBytes},
		{Name: "tie", Type: columnbatch.TypeInt64},
	}
	snap := buildVCSDTopNTestSnapshot(t, "text_topn", specs, rows, func(b *columnbatch.Batch, row int) {
		r := data[row]
		b.Cols[0].AppendInt64(r.id)
		if r.txtNull {
			b.Cols[1].AppendNull()
		} else {
			b.Cols[1].AppendBytes([]byte(r.txt))
		}
		if r.tieNull {
			b.Cols[2].AppendNull()
		} else {
			b.Cols[2].AppendInt64(r.tie)
		}
	})

	dirs := []Direction{Asc, Desc, AscNullsFirst, DescNullsLast}
	for _, dir := range dirs {
		for _, withTie := range []bool{false, true} {
			name := fmt.Sprintf("dir=%d_tie=%v", dir, withTie)
			t.Run(name, func(t *testing.T) {
				const k = 25
				tieCol := ""
				tieDir := Desc
				if withTie {
					tieCol = "tie"
				}
				p := testVCSDTextTopNPlan(dir, k, tieCol, tieDir)
				expected := make([]int, rows)
				for i := range rows {
					expected[i] = i
				}
				slices.SortFunc(expected, func(a, b int) int {
					ra, rb := data[a], data[b]
					if ra.txtNull || rb.txtNull {
						if c := compareOrderedNulls(ra.txtNull, rb.txtNull, dir); c != 0 {
							return c
						}
					} else if c := bytes.Compare([]byte(ra.txt), []byte(rb.txt)); c != 0 {
						return applyOrderDir(c, dir)
					}
					if withTie {
						if ra.tieNull || rb.tieNull {
							if c := compareOrderedNulls(ra.tieNull, rb.tieNull, tieDir); c != 0 {
								return c
							}
						} else if c := cmp.Compare(ra.tie, rb.tie); c != 0 {
							return applyOrderDir(c, tieDir)
						}
					}
					return cmp.Compare(a, b)
				})
				expected = expected[:k]

				var e Exec
				defer e.Release()
				e.Result.beginResultBudget(DefaultResultRows, DefaultResultBytes)
				sc := e.file.ensureColumnar()
				sc.valToBatch = []int{0, 1, 2}
				projCols := []int{0, 1, 2}
				handled, err := p.tryRunFileColumnarVCSDTextTopN(&e, snap, projCols, sc, ExecStats{Workers: 1})
				if err != nil || !handled {
					t.Fatalf("tryRunFileColumnarVCSDTextTopN handled=%v err=%v", handled, err)
				}
				if e.Result.RowCount != k {
					t.Fatalf("rows=%d want %d", e.Result.RowCount, k)
				}
				for i, wantIdx := range expected {
					gotID := int64(e.Result.Columns[0].Cells[i].word)
					if gotID != data[wantIdx].id {
						t.Fatalf("row %d: got id=%d want %d (txt=%q vs %q)", i, gotID, data[wantIdx].id,
							e.Result.Columns[1].Cells[i].text, data[wantIdx].txt)
					}
				}
				allocs := testing.AllocsPerRun(50, func() {
					e.Result.fileData.reset()
					h, err := p.tryRunFileColumnarVCSDTextTopN(&e, snap, projCols, sc, ExecStats{Workers: 1})
					if err != nil || !h {
						t.Fatalf("warm call failed: handled=%v err=%v", h, err)
					}
				})
				if allocs != 0 {
					t.Fatalf("warm allocs/op=%.2f want 0", allocs)
				}
			})
		}
	}
}

func TestFileColumnarVCSDFilteredOrder(t *testing.T) {
	const rows = 4096
	hosts := []string{"h0.example.net", "h1.example.net", "h2.example.net"}
	type rec struct {
		id     int64
		idNull bool
		host   string
		url    string
	}
	data := make([]rec, rows)
	for i := range rows {
		data[i] = rec{
			id:   int64(i * 3),
			host: hosts[i%len(hosts)],
			url:  fmt.Sprintf("https://example.com/item/%06d/detail", i),
		}
	}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "url", Type: columnbatch.TypeBytes},
	}
	snap := buildVCSDTopNTestSnapshot(t, "filt_order", specs, rows, func(b *columnbatch.Batch, row int) {
		r := data[row]
		b.Cols[0].AppendInt64(r.id)
		b.Cols[1].AppendBytes([]byte(r.host))
		b.Cols[2].AppendBytes([]byte(r.url))
	})

	runCheck := func(t *testing.T, name string, orderDir Direction, orderCol int, hasLimit bool, limit int) {
		t.Helper()
		target := hosts[1]
		p := &plan{
			headers:    []string{"id", "host", "url"},
			valuePaths: []compiledPath{mustVCSDTestPath("id"), mustVCSDTestPath("host"), mustVCSDTestPath("url")},
			columns:    []planColumn{{value: 0, num: -1, slot: -1}, {value: 1, num: -1, slot: -1}, {value: 2, num: -1, slot: -1}},
			where:      &compiledPredicate{kind: predCmp, col: 1, op: Eq, sem: semanticDefault, lit: scalar{kind: kindString, sval: target}},
			order:      []planOrder{{value: orderCol, dir: orderDir, sem: semanticDefault}},
			hasLimit:   hasLimit,
			limit:      limit,
		}
		var want []int
		for i := range rows {
			if data[i].host == target {
				want = append(want, i)
			}
		}
		slices.SortFunc(want, func(a, b int) int {
			var c int
			if orderCol == 0 {
				c = cmp.Compare(data[a].id, data[b].id)
			} else {
				c = bytes.Compare([]byte(data[a].url), []byte(data[b].url))
			}
			if c != 0 {
				return applyOrderDir(c, orderDir)
			}
			return cmp.Compare(a, b)
		})
		if hasLimit && limit < len(want) {
			want = want[:limit]
		}
		var e Exec
		defer e.Release()
		e.Result.beginResultBudget(DefaultResultRows, DefaultResultBytes)
		sc := e.file.ensureColumnar()
		sc.valToBatch = []int{0, 1, 2}
		projCols := []int{0, 1, 2}
		handled, err := p.tryRunFileColumnarVCSDFilteredOrder(&e, snap, projCols, sc, ExecStats{Workers: 1})
		if err != nil || !handled {
			t.Fatalf("%s: handled=%v err=%v", name, handled, err)
		}
		if e.Result.RowCount != len(want) {
			t.Fatalf("%s: rows=%d want %d", name, e.Result.RowCount, len(want))
		}
		for i, wi := range want {
			gotID := int64(e.Result.Columns[0].Cells[i].word)
			if gotID != data[wi].id {
				t.Fatalf("%s row %d: got id=%d want %d", name, i, gotID, data[wi].id)
			}
		}
		allocs := testing.AllocsPerRun(20, func() {
			e.Result.fileData.reset()
			h, err := p.tryRunFileColumnarVCSDFilteredOrder(&e, snap, projCols, sc, ExecStats{Workers: 1})
			if err != nil || !h {
				t.Fatalf("%s warm failed: handled=%v err=%v", name, h, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s warm allocs/op=%.2f want 0", name, allocs)
		}
	}

	runCheck(t, "monotonic_id_asc", Asc, 0, false, 0)
	runCheck(t, "id_desc", Desc, 0, false, 0)
	runCheck(t, "id_desc_limit10", Desc, 0, true, 10)
	runCheck(t, "url_desc_limit5", Desc, 2, true, 5)
	runCheck(t, "limit_zero", Asc, 0, true, 0)

	// Sidecar guard: UUID/Date/Timestamp must decline plain string equality.
	t.Run("sidecar_guard_uuid", func(t *testing.T) {
		p := &plan{
			headers:    []string{"id"},
			valuePaths: []compiledPath{mustVCSDTestPath("id"), mustVCSDTestPath("host"), mustVCSDTestPath("url")},
			columns:    []planColumn{{value: 0, num: -1, slot: -1}},
			where:      &compiledPredicate{kind: predCmp, col: 1, op: Eq, sem: semanticDefault, lit: scalar{kind: kindString, sval: "550e8400-e29b-41d4-a716-446655440000"}},
			order:      []planOrder{{value: 0, dir: Asc, sem: semanticDefault}},
		}
		var e Exec
		defer e.Release()
		e.Result.beginResultBudget(DefaultResultRows, DefaultResultBytes)
		sc := e.file.ensureColumnar()
		sc.valToBatch = []int{0, 1, 2}
		sc.physSidecars = []ColumnarSidecarKind{ColumnarSidecarNone, ColumnarSidecarUUID, ColumnarSidecarNone}
		handled, err := p.tryRunFileColumnarVCSDFilteredOrder(&e, snap, []int{0, 1, 2}, sc, ExecStats{})
		if err != nil || handled {
			t.Fatalf("expected UUID sidecar decline, got handled=%v err=%v", handled, err)
		}
	})
}

func TestColumnarCompressedJoinVCSDInt64AndBytes(t *testing.T) {
	const factRows = 4096
	factSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "dim_id", Type: columnbatch.TypeInt64},
		{Name: "sku", Type: columnbatch.TypeBytes},
	}
	skus := []string{"SKU-001", "SKU-002", "SKU-LONG-OUT-OF-LINE-003", "SKU-MISS"}
	factSnap := buildVCSDTopNTestSnapshot(t, "fact", factSpecs, factRows, func(b *columnbatch.Batch, row int) {
		b.Cols[0].AppendInt64(int64(row))
		if row%13 == 0 {
			b.Cols[1].AppendNull()
			b.Cols[2].AppendNull()
		} else {
			b.Cols[1].AppendInt64(int64(row % 10))
			b.Cols[2].AppendBytes([]byte(skus[row%len(skus)]))
		}
	})

	dimSpecs := []columnbatch.ColSpec{
		{Name: "dim_id", Type: columnbatch.TypeInt64},
		{Name: "sku", Type: columnbatch.TypeBytes},
	}
	// Include duplicate dim keys and NULLs to verify Inner multiplicity vs Semi/Anti.
	dimIDs := []int64{1, 1, 3, 5, 5, 5}
	dimSKUs := []string{"SKU-001", "SKU-001", "SKU-LONG-OUT-OF-LINE-003", "SKU-LONG-OUT-OF-LINE-003", "SKU-LONG-OUT-OF-LINE-003", ""}
	dimSnap := buildVCSDTopNTestSnapshot(t, "dim", dimSpecs, len(dimIDs), func(b *columnbatch.Batch, row int) {
		if row == len(dimIDs)-1 {
			b.Cols[0].AppendNull()
			b.Cols[1].AppendNull()
			return
		}
		b.Cols[0].AppendInt64(dimIDs[row])
		b.Cols[1].AppendBytes([]byte(dimSKUs[row]))
	})
	emptyDimSnap := buildVCSDTopNTestSnapshot(t, "empty_dim", dimSpecs, 2, func(b *columnbatch.Batch, _ int) {
		b.Cols[0].AppendNull()
		b.Cols[1].AppendNull()
	})

	// Compute expected counts.
	i64Mult := map[int64]uint64{1: 2, 3: 1, 5: 2}
	skuMult := map[string]uint64{"SKU-001": 2, "SKU-LONG-OUT-OF-LINE-003": 3}
	var wantI64Inner, wantI64Semi, wantI64Anti uint64
	var wantStrInner, wantStrSemi, wantStrAnti uint64
	for r := range factRows {
		if r%13 == 0 {
			wantI64Anti++
			wantStrAnti++
			continue
		}
		id := int64(r % 10)
		if m := i64Mult[id]; m > 0 {
			wantI64Inner += m
			wantI64Semi++
		} else {
			wantI64Anti++
		}
		s := skus[r%len(skus)]
		if m := skuMult[s]; m > 0 {
			wantStrInner += m
			wantStrSemi++
		} else {
			wantStrAnti++
		}
	}

	checkJoin := func(t *testing.T, name string, mode columnbatch.JoinMode, factCol, dimCol int, ds *durable.Snapshot, want uint64, bytesDirect bool) {
		t.Helper()
		var e Exec
		defer e.Release()
		spec := CompressedJoinSpec{
			JoinMode:  mode,
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   factCol,
			DimSnaps:  []*durable.Snapshot{ds},
			DimCol:    dimCol,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			Workers:   1,
		}
		run := func() (Cursor, bool, error) {
			if !bytesDirect {
				return CompressedDictEquiJoinInto(&e, spec)
			}
			e.Result.fileData.reset()
			sc := e.file.ensureColumnar()
			coord := &sc.cSc.join
			coord.specCopy = spec
			j := &coord.active
			*j = compressedJoin{spec: &coord.specCopy, coord: coord}
			defer coord.releaseDimensions()
			j.planColumns()
			if err := j.buildDimensions(&sc.cSc); err != nil {
				return Cursor{}, false, err
			}
			return j.tryRunBytesHashJoinVCSD(&e, sc)
		}
		_, handled, err := run()
		if err != nil || !handled {
			t.Fatalf("%s: handled=%v err=%v", name, handled, err)
		}
		if e.Result.RowCount != 1 {
			t.Fatalf("%s: rowCount=%d want 1", name, e.Result.RowCount)
		}
		got := e.Result.Columns[0].Cells[0].word
		if got != want {
			t.Fatalf("%s: got=%d want=%d", name, got, want)
		}
		if !bytesDirect {
			allocs := testing.AllocsPerRun(20, func() {
				h, err := func() (bool, error) {
					_, h, err := CompressedDictEquiJoinInto(&e, spec)
					return h, err
				}()
				if err != nil || !h {
					t.Fatalf("%s warm failed: handled=%v err=%v", name, h, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm allocs/op=%.2f want 0", name, allocs)
			}
		} else {
			allocs := testing.AllocsPerRun(20, func() {
				_, h, err := run()
				if err != nil || !h {
					t.Fatalf("%s warm failed: handled=%v err=%v", name, h, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm allocs/op=%.2f want 0", name, allocs)
			}
		}
	}

	checkJoin(t, "i64_inner_dup", columnbatch.JoinInner, 1, 0, dimSnap, wantI64Inner, false)
	checkJoin(t, "i64_semi_dup", columnbatch.JoinSemi, 1, 0, dimSnap, wantI64Semi, false)
	checkJoin(t, "i64_anti_dup", columnbatch.JoinAnti, 1, 0, dimSnap, wantI64Anti, false)
	checkJoin(t, "i64_empty_inner", columnbatch.JoinInner, 1, 0, emptyDimSnap, 0, false)
	checkJoin(t, "i64_empty_semi", columnbatch.JoinSemi, 1, 0, emptyDimSnap, 0, false)
	checkJoin(t, "i64_empty_anti", columnbatch.JoinAnti, 1, 0, emptyDimSnap, factRows, false)

	checkJoin(t, "bytes_inner_dup", columnbatch.JoinInner, 2, 1, dimSnap, wantStrInner, true)
	checkJoin(t, "bytes_semi_dup", columnbatch.JoinSemi, 2, 1, dimSnap, wantStrSemi, true)
	checkJoin(t, "bytes_anti_dup", columnbatch.JoinAnti, 2, 1, dimSnap, wantStrAnti, true)
	checkJoin(t, "bytes_empty_inner", columnbatch.JoinInner, 2, 1, emptyDimSnap, 0, true)
	checkJoin(t, "bytes_empty_semi", columnbatch.JoinSemi, 2, 1, emptyDimSnap, 0, true)
	checkJoin(t, "bytes_empty_anti", columnbatch.JoinAnti, 2, 1, emptyDimSnap, factRows, true)
}
