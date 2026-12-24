package pgwire

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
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
	csbEnc := colwire.NewStreamBatchEncoder(spec)
	csbFrame, err := csbEnc.EncodeBatchInto(nil, data)
	if err != nil {
		t.Fatalf("CSB2 EncodeBatchInto: %v", err)
	}
	csbDec := colwire.NewStreamBatchDecoder(spec)

	var cw ColwireDataRowWriter
	uctWire, usedUCT, err := cw.AppendColumnarFrame(nil, uctFrame, spec, cols, formats, &uctSc, csbDec)
	if err != nil || !usedUCT {
		t.Fatalf("AppendColumnarFrame(UCT1): used=%v err=%v", usedUCT, err)
	}
	csbWire, usedUCT2, err := cw.AppendColumnarFrame(nil, csbFrame, spec, cols, formats, &uctSc, csbDec)
	if err != nil || usedUCT2 {
		t.Fatalf("AppendColumnarFrame(CSB2): used=%v err=%v", usedUCT2, err)
	}
	if !bytes.Equal(uctWire, csbWire) {
		t.Fatalf("DataRow mismatch between UCT1 (%d B) and legacy CSB2 (%d B)", len(uctWire), len(csbWire))
	}

	// Warm 0.00 allocs/run gate.
	dst := make([]byte, 0, len(uctWire)+128)
	if a := testing.AllocsPerRun(200, func() {
		var err error
		dst, _, err = cw.AppendColumnarFrame(dst[:0], uctFrame, spec, cols, formats, &uctSc, csbDec)
		if err != nil {
			t.Fatalf("AppendColumnarFrame(UCT1): %v", err)
		}
	}); a != 0 {
		t.Fatalf("AppendColumnarFrame(UCT1) warm allocs = %.2f, want 0", a)
	}
}
