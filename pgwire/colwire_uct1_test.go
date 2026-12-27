package pgwire

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

func TestColwireDataRowWriterAppendColumnarFrame(t *testing.T) {
	const rows = 64
	spec := []colwire.StreamColSpec{
		{Type: colwire.StreamColInt64},
		{Type: colwire.StreamColFloat64},
		{Type: colwire.StreamColDict, MaxDictEntries: 16},
	}
	ints := make([]int64, rows)
	floats := make([]float64, rows)
	strs := make([][]byte, rows)
	for r := range rows {
		ints[r] = 100 + int64(r)
		floats[r] = 12.5 + float64(r)*0.25
		strs[r] = []byte("us-east-1")
	}
	data := []colwire.StreamColData{
		{Ints: ints},
		{Floats: floats},
		{Strings: strs},
	}
	cols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidFloat8}},
		{typ: columnType{oid: oidText}},
	}
	formats := []int16{0, 0, 0}

	var uctSc colwire.UCT1WireScratch
	uctFrame, _, err := colwire.EncodeUCT1BatchInto(nil, spec, data, &uctSc)
	if err != nil {
		t.Fatalf("EncodeUCT1BatchInto: %v", err)
	}

	var cw ColwireDataRowWriter
	uctWire, err := cw.AppendColumnarFrame(nil, uctFrame, spec, cols, formats, &uctSc)
	if err != nil {
		t.Fatalf("AppendColumnarFrame(UCT1): %v", err)
	}
	wantWire := func() []byte {
		var re rowEncoder
		re.reset(cols, formats)
		re.cols[0].cells = make([]query.Cell, rows)
		re.cols[1].cells = make([]query.Cell, rows)
		re.cols[2].cells = make([]query.Cell, rows)
		for r := range rows {
			re.cols[0].cells[r] = query.Int64Cell(ints[r])
			re.cols[1].cells[r] = query.FloatSpellingCell(floats[r], nil)
			re.cols[2].cells[r] = query.QuotedStringCell(quoteCellBytes(strs[r]))
		}
		out, _, err := re.appendRows(nil, 0, rows, 1<<30)
		if err != nil {
			t.Fatalf("rowEncoder reference: %v", err)
		}
		return out
	}()
	if !bytes.Equal(uctWire, wantWire) {
		t.Fatalf("DataRow mismatch between UCT1 (%d B) and reference (%d B)", len(uctWire), len(wantWire))
	}

	// Legacy CSB2 frame must fail closed.
	if _, err := cw.AppendColumnarFrame(nil, []byte("CSB21234567890"), spec, cols, formats, &uctSc); err == nil {
		t.Fatal("expected legacy CSB2 frame to be rejected")
	}

	// Warm 0.00 allocs/run gate.
	dst := make([]byte, 0, len(uctWire)+128)
	if a := testing.AllocsPerRun(200, func() {
		var err error
		dst, err = cw.AppendColumnarFrame(dst[:0], uctFrame, spec, cols, formats, &uctSc)
		if err != nil {
			t.Fatalf("AppendColumnarFrame(UCT1): %v", err)
		}
	}); a != 0 {
		t.Fatalf("AppendColumnarFrame(UCT1) warm allocs = %.2f, want 0", a)
	}
}
