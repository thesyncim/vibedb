package driver

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/exprjit"
)

func TestVRS1DirectPGv3PipelineParityAndZeroAllocs(t *testing.T) {
	const rows = 2048
	db, _ := seedVRS1JITDB(t, t.TempDir(), rows)
	if _, err := db.RefreshTableVRS1("metrics"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()

	// Filter scan with int64, nullable float64, and text projected columns.
	const qSQL = "SELECT id, val, score, label FROM metrics WHERE val BETWEEN 100 AND 500"
	p, err := sess.Prepare(ctx, qSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}
	for _, tc := range []struct {
		name    string
		formats []int16
	}{
		{"text", []int16{0, 0, 0, 0}},
		{"binary", []int16{1, 1, 1, 1}},
		{"mixed", []int16{1, 0, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Reference: encodeVRS1RowsDirectPGv3 (non-pipeline path).
			op, err := p.beginCall(ctx, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			r, ok, qErr := p.statement.tryExecVRS1Query(ctx, op.args)
			if !ok || qErr != nil {
				_ = op.finish(qErr)
				t.Fatalf("tryExecVRS1Query ok=%v err=%v", ok, qErr)
			}
			vr := r.(*vrs1Rows)
			wantBytes, wantRows, encOK, encErr := encodeVRS1RowsDirectPGv3(nil, vr, oids, tc.formats, false, nil)
			vr.releaseToPool()
			if err := op.finish(encErr); err != nil {
				t.Fatal(err)
			}
			if !encOK {
				t.Fatalf("reference encodeVRS1RowsDirectPGv3 declined")
			}

			// Pipeline: WriteDirectPGv3 -> tryWriteDirectPGv3Pipeline.
			gotBytes, gotRows, handled, err := p.WriteDirectPGv3(ctx, make([]byte, 0, len(wantBytes)+64), oids, tc.formats, nil, nil)
			if err != nil || !handled {
				t.Fatalf("WriteDirectPGv3 handled=%v err=%v", handled, err)
			}
			if gotRows != wantRows {
				t.Fatalf("rows mismatch: got=%d want=%d", gotRows, wantRows)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("wire byte mismatch: gotLen=%d wantLen=%d", len(gotBytes), len(wantBytes))
			}

			// Verify streaming flush callback produces identical bytes.
			var streamed bytes.Buffer
			buf := make([]byte, 0, 64<<10)
			tail, sRows, sHandled, sErr := p.WriteDirectPGv3(ctx, buf, oids, tc.formats, nil, func(chunk []byte) error {
				streamed.Write(chunk)
				return nil
			})
			if sErr != nil || !sHandled || sRows != wantRows {
				t.Fatalf("streamed WriteDirectPGv3: handled=%v rows=%d err=%v", sHandled, sRows, sErr)
			}
			streamed.Write(tail)
			if !bytes.Equal(streamed.Bytes(), wantBytes) {
				t.Fatalf("streamed wire bytes mismatch: got=%d want=%d", streamed.Len(), len(wantBytes))
			}

			if raceDetectorEnabled() {
				return
			}
			warmBuf := make([]byte, 0, len(wantBytes)+64)
			warmBuf, _, _, _ = p.WriteDirectPGv3(ctx, warmBuf[:0], oids, tc.formats, nil, nil)
			warmBuf, _, _, _ = p.WriteDirectPGv3(ctx, warmBuf[:0], oids, tc.formats, nil, nil)
			if a := testing.AllocsPerRun(20, func() {
				var err error
				warmBuf, _, _, err = p.WriteDirectPGv3(ctx, warmBuf[:0], oids, tc.formats, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
			}); a != 0 {
				t.Fatalf("WriteDirectPGv3(%s) warm allocs=%.2f, want 0", tc.name, a)
			}
		})
	}

	// Verify ExecVRS1ColViewPipeline over in-memory colview.TableView (0 B/0 warm).
	vals := make([]int64, rows)
	nulls := make([]uint64, (rows+63)>>6)
	var wantCnt uint64
	var wantSum int64
	for i := range rows {
		vals[i] = int64(i%500 - 100)
		if i%17 == 0 {
			nulls[i>>6] |= 1 << (uint(i) & 63)
		} else if vals[i] > 50 {
			wantCnt++
			wantSum += vals[i]
		}
	}
	cv := colview.ColView{Name: "val", Kind: colview.ColInt64, RowCount: rows, Ints: vals, Nulls: nulls}
	tv := colview.NewTableView([]colview.ColView{cv}, rows)
	spec := exprjit.PipelineSpec{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(50),
			exprjit.Binary(exprjit.OpGt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		GroupCol:   -1,
		Sink:       exprjit.PipelineSinkSumI64,
	}
	sc := exprjit.NewPipelineScratch(0, 0)
	gotRes, err := ExecVRS1ColViewPipeline(tv, spec, sc, nil)
	if err != nil {
		t.Fatalf("ExecVRS1ColViewPipeline: %v", err)
	}
	if gotRes.Count != wantCnt || gotRes.SumI64 != wantSum {
		t.Fatalf("ColView pipeline mismatch: got=(%d,%d) want=(%d,%d)", gotRes.Count, gotRes.SumI64, wantCnt, wantSum)
	}
	// Verify float64 ColView + NaN/NULL exclusion.
	fVals := make([]float64, rows)
	var wantFCnt uint64
	for i := range rows {
		if i%19 == 0 {
			fVals[i] = math.NaN()
		} else {
			fVals[i] = float64(i) * 0.25
			if fVals[i] > 100.0 {
				wantFCnt++
			}
		}
	}
	fcv := colview.ColView{Name: "score", Kind: colview.ColFloat64, RowCount: rows, Floats: fVals}
	ftv := colview.NewTableView([]colview.ColView{fcv}, rows)
	fSpec := exprjit.PipelineSpec{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.F64ColRef(0),
			exprjit.F64Const(100.0),
			exprjit.Binary(exprjit.OpF64Gt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.PipelineSinkCount,
	}
	gotFRes, err := ExecVRS1ColViewPipeline(ftv, fSpec, sc, nil)
	if err != nil {
		t.Fatalf("ExecVRS1ColViewPipeline(f64): %v", err)
	}
	if gotFRes.Count != wantFCnt {
		t.Fatalf("f64 ColView count mismatch: got=%d want=%d", gotFRes.Count, wantFCnt)
	}
	if !raceDetectorEnabled() {
		if a := testing.AllocsPerRun(20, func() {
			_, _ = ExecVRS1ColViewPipeline(tv, spec, sc, nil)
		}); a != 0 {
			t.Fatalf("ExecVRS1ColViewPipeline warm allocs=%.2f, want 0", a)
		}
	}

	// Verify clean fallback when delta overlay is active (post-INSERT).
	if _, err := sess.Exec(ctx, "INSERT INTO metrics (id, grp, val, score, label) VALUES (99999, 3, 250, 12.5, 'delta-row')"); err != nil {
		t.Fatal(err)
	}
	op, err := p.beginCall(ctx, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	r, ok, qErr := p.statement.tryExecVRS1Query(ctx, op.args)
	if !ok || qErr != nil {
		_ = op.finish(qErr)
		t.Fatalf("delta tryExecVRS1Query ok=%v err=%v", ok, qErr)
	}
	vr := r.(*vrs1Rows)
	wantDelta, wantDeltaRows, _, _ := encodeVRS1RowsDirectPGv3(nil, vr, oids, []int16{0, 0, 0, 0}, false, nil)
	vr.releaseToPool()
	_ = op.finish(nil)
	gotDelta, gotDeltaRows, dHandled, dErr := p.WriteDirectPGv3(ctx, nil, oids, []int16{0, 0, 0, 0}, nil, nil)
	if dErr != nil || !dHandled || gotDeltaRows != wantDeltaRows || !bytes.Equal(gotDelta, wantDelta) {
		t.Fatalf("delta WriteDirectPGv3 mismatch: handled=%v rows=%d/%d err=%v", dHandled, gotDeltaRows, wantDeltaRows, dErr)
	}
}

func BenchmarkVRS1CompiledPipeline(b *testing.B) {
	const rows = 16384
	db, _ := seedVRS1JITDB(b, b.TempDir(), rows)
	if _, err := db.RefreshTableVRS1("metrics"); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()

	pCount, _ := sess.Prepare(ctx, "SELECT COUNT(*) FROM metrics WHERE val BETWEEN 100 AND 500")
	pSum, _ := sess.Prepare(ctx, "SELECT SUM(val), COUNT(val) FROM metrics WHERE val BETWEEN 100 AND 500")
	pGrp, _ := sess.Prepare(ctx, "SELECT grp, SUM(val), AVG(val) FROM metrics GROUP BY grp ORDER BY grp")
	pWire, _ := sess.Prepare(ctx, "SELECT id, val, score, label FROM metrics WHERE val BETWEEN 100 AND 500")
	defer func() {
		_ = pCount.Close()
		_ = pSum.Close()
		_ = pGrp.Close()
		_ = pWire.Close()
	}()

	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}
	fmtText := []int16{0, 0, 0, 0}
	fmtBin := []int16{1, 1, 1, 1}
	wireBuf := make([]byte, 0, 512<<10)

	// Warm caches.
	for _, p := range []*Prepared{pCount, pSum, pGrp} {
		r, _, _ := p.statement.tryExecVRS1Query(ctx, nil)
		if r != nil {
			_ = r.Close()
		}
	}
	wireBuf, _, _, _ = pWire.WriteDirectPGv3(ctx, wireBuf[:0], oids, fmtText, nil, nil)
	wireBuf, _, _, _ = pWire.WriteDirectPGv3(ctx, wireBuf[:0], oids, fmtBin, nil, nil)

	b.Run("Pipeline_Count", func(b *testing.B) {
		for range b.N {
			r, _, err := pCount.statement.tryExecVRS1Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	})
	b.Run("Pipeline_Sum", func(b *testing.B) {
		for range b.N {
			r, _, err := pSum.statement.tryExecVRS1Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	})
	b.Run("Pipeline_HashGroupSum", func(b *testing.B) {
		for range b.N {
			r, _, err := pGrp.statement.tryExecVRS1Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	})
	b.Run("DirectPGv3_Pipeline_Text", func(b *testing.B) {
		for range b.N {
			var err error
			wireBuf, _, _, err = pWire.WriteDirectPGv3(ctx, wireBuf[:0], oids, fmtText, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("DirectPGv3_Pipeline_Binary", func(b *testing.B) {
		for range b.N {
			var err error
			wireBuf, _, _, err = pWire.WriteDirectPGv3(ctx, wireBuf[:0], oids, fmtBin, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("DirectPGv3_RowsPath_Text", func(b *testing.B) {
		for range b.N {
			op, _ := pWire.beginCall(ctx, nil, false)
			r, _, _ := pWire.statement.tryExecVRS1Query(ctx, op.args)
			vr := r.(*vrs1Rows)
			wireBuf, _, _, _ = encodeVRS1RowsDirectPGv3(wireBuf[:0], vr, oids, fmtText, false, nil)
			vr.releaseToPool()
			_ = op.finish(nil)
		}
	})
	b.Run("DirectPGv3_RowsPath_Binary", func(b *testing.B) {
		for range b.N {
			op, _ := pWire.beginCall(ctx, nil, false)
			r, _, _ := pWire.statement.tryExecVRS1Query(ctx, op.args)
			vr := r.(*vrs1Rows)
			wireBuf, _, _, _ = encodeVRS1RowsDirectPGv3(wireBuf[:0], vr, oids, fmtBin, false, nil)
			vr.releaseToPool()
			_ = op.finish(nil)
		}
	})
}
