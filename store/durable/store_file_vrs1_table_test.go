package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestTableVRS1BuildPersistAndFailClosed(t *testing.T) {
	schema := testTypedTupleSchema(t)
	const rows = 256
	tuples := make([][]byte, rows)
	for r := range rows {
		vals := testTypedTupleSampleValues()
		vals[0].Int64 = int64(1000 + r*2)
		vals[1].Float = float64(r) * 0.25
		vals[2].Bool = r%2 == 0
		vals[4].Int64 = 1735000000_000_000_000 + int64(r)*1_000_000_000
		if r%11 == 0 {
			vals[3].Null = true
		}
		enc, err := EncodeTypedTupleInto(nil, schema, vals)
		if err != nil {
			t.Fatal(err)
		}
		tuples[r] = enc
	}
	id := SnapshotIdentity{Generation: 7, FileEnd: 4096}
	var sc TypedTupleStripeScratch
	idx, err := BuildTableVRS1FromTuples(id, schema, 0, tuples, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if idx.RowCount != rows || idx.PKCol != 0 {
		t.Fatalf("rows=%d pkCol=%d", idx.RowCount, idx.PKCol)
	}
	for _, probe := range []struct {
		key   int64
		want  int
		found bool
	}{
		{999, -1, false},
		{1000, 0, true},
		{1001, -1, false},
		{1000 + 255*2, 255, true},
		{999999, -1, false},
	} {
		got, found, err := idx.LookupInt64Key(probe.key)
		if err != nil || found != probe.found || got != probe.want {
			t.Fatalf("LookupInt64Key(%d) = (%d,%v,%v), want (%d,%v,nil)", probe.key, got, found, err, probe.want, probe.found)
		}
	}
	lo, hi, err := idx.LookupInt64Range(1010, 1020)
	if err != nil || lo != 5 || hi != 11 {
		t.Fatalf("LookupInt64Range = (%d,%d,%v), want (5,11,nil)", lo, hi, err)
	}

	// Persist & reload.
	path := filepath.Join(t.TempDir(), "tbl.vrs1")
	if err := SaveTableVRS1File(path, idx); err != nil {
		t.Fatal(err)
	}
	reloaded, err := LoadTableVRS1File(path, schema, 0)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Identity != idx.Identity || reloaded.RowCount != idx.RowCount || reloaded.Bytes() != idx.Bytes() {
		t.Fatalf("reloaded mismatch: got=%+v want=%+v", reloaded.Identity, idx.Identity)
	}

	// Fail-closed corruption checks.
	wire := AppendTableVRS1Into(nil, idx)
	var out TableVRS1Index
	if err := DecodeTableVRS1Into(wire[:len(wire)-1], schema, 0, &out); !errors.Is(err, ErrTableVRS1Corrupt) {
		t.Fatalf("truncated: %v", err)
	}
	if err := DecodeTableVRS1Into(append(append([]byte(nil), wire...), 0), schema, 0, &out); !errors.Is(err, ErrTableVRS1Corrupt) {
		t.Fatalf("trailing: %v", err)
	}
	badMagic := bytes.Clone(wire)
	badMagic[0] = 'X'
	if err := DecodeTableVRS1Into(badMagic, schema, 0, &out); !errors.Is(err, ErrTableVRS1Corrupt) {
		t.Fatalf("bad magic: %v", err)
	}
	badCRC := bytes.Clone(wire)
	badCRC[len(badCRC)/2] ^= 1
	if err := DecodeTableVRS1Into(badCRC, schema, 0, &out); !errors.Is(err, ErrTableVRS1Corrupt) {
		t.Fatalf("bit flip: %v", err)
	}
	otherSchema, err := CompileTypedTupleSchema([]TypedColumnSpec{{Name: "other", Kind: TypedColInt64}})
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeTableVRS1Into(wire, otherSchema, 0, &out); !errors.Is(err, ErrTableVRS1Schema) {
		t.Fatalf("wrong schema: %v", err)
	}
}

func TestTableVRS1AttachInvalidatesOnWriteAndColumnarBuild(t *testing.T) {
	path := filepath.Join(t.TempDir(), "col.vjc")
	cols := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "active", Type: columnbatch.TypeBool},
		{Name: "region", Type: columnbatch.TypeBytes},
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{ColumnarCols: cols})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	const rows = 64
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(cols...)
	keys := make([][]byte, rows)
	regions := []string{"us-east", "us-west", "eu-central", "ap-south"}
	for r := range rows {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(r+1)^0x8000000000000000)
		keys[r] = k[:]
		b.Cols[0].AppendInt64(int64(r + 1))
		b.Cols[1].AppendFloat64(float64(r) * 1.5)
		b.Cols[2].AppendBool(r%2 == 0)
		b.Cols[3].AppendBytes([]byte(regions[r%len(regions)]))
		b.Rows++
	}
	if err := tbl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
		t.Fatal(err)
	}
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "score", Kind: TypedColFloat64},
		{Name: "active", Kind: TypedColBool},
		{Name: "region", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx, err := BuildTableVRS1FromSnapshot(snap, schema, 0)
	_ = snap.Close()
	if err != nil {
		t.Fatal(err)
	}
	tbl.AttachVRS1(idx)
	if live := tbl.AttachedVRS1Live(); live != idx {
		t.Fatalf("expected attached VRS1 live, got %v", live)
	}
	if row, ok, err := idx.LookupInt64Key(42); err != nil || !ok || row != 41 {
		t.Fatalf("LookupInt64Key(42) = (%d,%v,%v)", row, ok, err)
	}

	// Any subsequent write advances Generation and automatically invalidates live VRS1.
	b2 := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b2)
	b2.ResetSchema(cols...)
	var k2 [8]byte
	binary.BigEndian.PutUint64(k2[:], uint64(rows+1)^0x8000000000000000)
	b2.Cols[0].AppendInt64(int64(rows + 1))
	b2.Cols[1].AppendFloat64(99.5)
	b2.Cols[2].AppendBool(true)
	b2.Cols[3].AppendBytes([]byte("us-east"))
	b2.Rows = 1
	if err := tbl.PutColumnarBatches([][]byte{k2[:]}, []*columnbatch.Batch{b2}); err != nil {
		t.Fatal(err)
	}
	if live := tbl.AttachedVRS1Live(); live != nil {
		t.Fatalf("expected VRS1 invalidated after write, got %v", live)
	}
}

func TestTableVRS1ZeroAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("exact zero-alloc gates run without -race")
	}
	schema := testTypedTupleSchema(t)
	const rows = 256
	tuples := make([][]byte, rows)
	for r := range rows {
		vals := testTypedTupleSampleValues()
		vals[0].Int64 = int64(r + 1)
		vals[3].Text = []byte(fmt.Sprintf("reg-%d", r%8))
		enc, err := EncodeTypedTupleInto(nil, schema, vals)
		if err != nil {
			t.Fatal(err)
		}
		tuples[r] = enc
	}
	var buildSc TypedTupleStripeScratch
	idx, err := BuildTableVRS1FromTuples(SnapshotIdentity{Generation: 1}, schema, 0, tuples, &buildSc)
	if err != nil {
		t.Fatal(err)
	}
	var sc storeio.VRT1StripeScratch
	txtBuf := make([]byte, 0, 64)
	ids := make([]int64, 0, rows)
	nulls := make([]byte, 0, (rows+7)/8)
	tBytes := make([]byte, 0, 4096)
	tSpans := make([][]byte, 0, rows)

	if a := alloctest.PerRun(200, func() {
		if _, ok, err := idx.LookupInt64Key(177); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, _, err := idx.LookupInt64Range(50, 120); err != nil {
			t.Fatal(err)
		}
		if _, _, err := idx.ReadRowInt64(0, 176); err != nil {
			t.Fatal(err)
		}
		var err error
		txtBuf, _, err = idx.ReadRowText(txtBuf[:0], 3, 176, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("point read ops allocs=%v want=0", a)
	}
	if a := alloctest.PerRun(100, func() {
		var err error
		ids, nulls, err = idx.ProjectInt64ColumnInto(ids[:0], nulls[:0], 0)
		if err != nil || len(ids) != rows {
			t.Fatal(len(ids), err)
		}
		tBytes, tSpans, nulls, err = idx.ProjectTextColumnInto(tBytes[:0], tSpans[:0], nulls[:0], 3, &sc)
		if err != nil || len(tSpans) != rows {
			t.Fatal(len(tSpans), err)
		}
	}); a != 0 {
		t.Fatalf("project ops allocs=%v want=0", a)
	}
}

func TestTableVRS1PooledBuildIsolation(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "docs.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "tag", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Build 1: rows with NULLs and longer text strings.
	for i := range 20 {
		var doc string
		if i%2 == 0 {
			doc = fmt.Sprintf(`{"id":%d,"tag":null}`, i+1)
		} else {
			doc = fmt.Sprintf(`{"id":%d,"tag":"first-build-tag-%03d"}`, i+1, i)
		}
		if _, err := tbl.Put([]byte(fmt.Sprintf("%03d", i+1)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	snap1, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx1, err := BuildTableVRS1FromSnapshot(snap1, schema, 0)
	_ = snap1.Close()
	if err != nil {
		t.Fatal(err)
	}
	// Build 2: replace all rows with non-null values and short text strings; pooled null bitmaps and text arena must reset cleanly.
	for i := range 20 {
		doc := fmt.Sprintf(`{"id":%d,"tag":"s%d"}`, i+1, i)
		if _, err := tbl.Put([]byte(fmt.Sprintf("%03d", i+1)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx2, err := BuildTableVRS1FromSnapshot(snap2, schema, 0)
	_ = snap2.Close()
	if err != nil {
		t.Fatal(err)
	}
	var sc storeio.VRT1StripeScratch
	var buf []byte
	for i := range 20 {
		var isNull bool
		buf, isNull, err = idx2.ReadRowText(buf[:0], 1, i, &sc)
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("s%d", i)
		if isNull || string(buf) != want {
			t.Fatalf("row %d: got null=%v val=%q, want %q", i, isNull, buf, want)
		}
	}
	// Ensure build 1 remains intact after build 2 reused the pool.
	if idx1.RowCount != 20 {
		t.Fatalf("idx1 row count changed: %d", idx1.RowCount)
	}
	buf, isNull, err := idx1.ReadRowText(buf[:0], 1, 0, &sc)
	if err != nil || !isNull {
		t.Fatalf("idx1 row 0: got null=%v val=%q err=%v, want null", isNull, buf, err)
	}
}
