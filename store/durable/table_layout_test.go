package durable

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/colview"
)

func TestTableLayoutCacheLineIsolation(t *testing.T) {
	typ := reflect.TypeOf(Table{})
	field := func(name string) reflect.StructField {
		f, ok := typ.FieldByName(name)
		if !ok {
			t.Fatalf("Table missing expected field %q", name)
		}
		return f
	}

	hot := field("tableHotRead")
	write := field("tableWriteLane")
	idx := field("tableIndexes")
	tel := field("tableTelemetry")
	enc := field("exactPackEncoder")

	// Find the last hot-lane field (including literal fields declared before pad 1).
	hotEnd := uintptr(0)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Offset >= write.Offset {
			break
		}
		if f.Name == "_" {
			break
		}
		end := f.Offset + f.Type.Size()
		if end > hotEnd {
			hotEnd = end
		}
	}
	writeEnd := uintptr(0)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Offset < write.Offset {
			continue
		}
		if f.Offset >= idx.Offset || f.Name == "_" {
			break
		}
		end := f.Offset + f.Type.Size()
		if end > writeEnd {
			writeEnd = end
		}
	}
	idxEnd := uintptr(0)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Offset < idx.Offset {
			continue
		}
		if f.Offset >= tel.Offset || f.Name == "_" {
			break
		}
		end := f.Offset + f.Type.Size()
		if end > idxEnd {
			idxEnd = end
		}
	}

	if got := write.Offset - hotEnd; got < 64 {
		t.Fatalf("hot/write pad = %d B, want >= 64 B (hotEnd=%d writeStart=%d)", got, hotEnd, write.Offset)
	}
	if got := idx.Offset - writeEnd; got < 64 {
		t.Fatalf("write/indexes pad = %d B, want >= 64 B (writeEnd=%d idxStart=%d)", got, writeEnd, idx.Offset)
	}
	if got := tel.Offset - idxEnd; got < 64 {
		t.Fatalf("indexes/telemetry pad = %d B, want >= 64 B (idxEnd=%d telStart=%d)", got, idxEnd, tel.Offset)
	}
	if hot.Offset != 0 {
		t.Fatalf("tableHotRead offset = %d, want 0", hot.Offset)
	}
	if enc.Offset < tel.Offset+tel.Type.Size() {
		t.Fatalf("exactPackEncoder offset = %d, want >= %d", enc.Offset, tel.Offset+tel.Type.Size())
	}

	// Verify 8-byte alignment for atomic.Uint64-bearing regions (32-bit safety).
	for _, region := range []struct {
		name string
		f    reflect.StructField
	}{
		{"tableHotRead", hot},
		{"tableWriteLane", write},
		{"tableIndexes", idx},
		{"tableTelemetry", tel},
	} {
		if region.f.Offset%8 != 0 {
			t.Fatalf("%s offset %d is not 8-byte aligned", region.name, region.f.Offset)
		}
	}

	// Verify hot and write lanes share zero 64-byte cache lines.
	if (hotEnd-1)/64 >= write.Offset/64 {
		t.Fatalf("hotEnd %d and writeStart %d share a 64-byte cache line", hotEnd-1, write.Offset)
	}

	t.Logf("Table size=%d B | hot=%d..%d (sub=%d B) | write=%d..%d (sub=%d B) | indexes=%d..%d (sub=%d B) | telemetry=%d..%d (sub=%d B) | tail=%d..%d",
		typ.Size(),
		hot.Offset, hotEnd, hot.Type.Size(),
		write.Offset, writeEnd, write.Type.Size(),
		idx.Offset, idxEnd, idx.Type.Size(),
		tel.Offset, tel.Offset+tel.Type.Size(), tel.Type.Size(),
		enc.Offset, enc.Offset+enc.Type.Size(),
	)
}

func TestTableVRS1ColViewContractAndZeroAllocs(t *testing.T) {
	schema := testTypedTupleSchema(t)
	const rows = 128
	tuples := make([][]byte, rows)
	for r := range rows {
		vals := testTypedTupleSampleValues()
		vals[0].Int64 = int64(100 + r)
		vals[1].Float = float64(r) * 0.5
		vals[2].Bool = r%3 == 0
		vals[3].Text = []byte(fmt.Sprintf("tag-%d", r%7))
		vals[4].Int64 = 1735000000_000_000_000 + int64(r)*1_000_000_000
		if r%13 == 0 {
			vals[1].Null = true
		}
		if r%11 == 0 {
			vals[3].Null = true
		}
		enc, err := EncodeTypedTupleInto(nil, schema, vals)
		if err != nil {
			t.Fatal(err)
		}
		tuples[r] = enc
	}
	var buildSc TypedTupleStripeScratch
	idx, err := BuildTableVRS1FromTuples(SnapshotIdentity{Generation: 9}, schema, 0, tuples, &buildSc)
	if err != nil {
		t.Fatal(err)
	}

	// Concrete TableView path via caller-owned scratch.
	var sc VRS1ColViewScratch
	view, err := idx.AsColViewInto(&sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Validate(); err != nil {
		t.Fatalf("TableView.Validate: %v", err)
	}

	// Verify exact values and NULL semantics across both TableView and TableReader.
	reader := idx.AsColView()
	if reader == nil {
		t.Fatal("AsColView returned nil")
	}
	if reader.Len() != rows || reader.NumCols() != len(schema.cols) {
		t.Fatalf("shape mismatch: len=%d cols=%d", reader.Len(), reader.NumCols())
	}
	if reader.Kind(0) != colview.ColInt64 || reader.Kind(1) != colview.ColFloat64 ||
		reader.Kind(2) != colview.ColBool || reader.Kind(3) != colview.ColDictText ||
		reader.Kind(4) != colview.ColInt64 || reader.Kind(5) != colview.ColDictText ||
		reader.Kind(99) != colview.ColInvalid {
		t.Fatal("unexpected colview kinds")
	}
	for r := range rows {
		if id, ok := view.Int64(0, r); !ok || id != int64(100+r) {
			t.Fatalf("view.Int64(0,%d)=(%d,%v)", r, id, ok)
		}
		if id, ok := reader.Int64(0, r); !ok || id != int64(100+r) {
			t.Fatalf("reader.Int64(0,%d)=(%d,%v)", r, id, ok)
		}
		wantFNull := r%13 == 0
		if got := view.IsNull(1, r); got != wantFNull {
			t.Fatalf("view.IsNull(1,%d)=%v want=%v", r, got, wantFNull)
		}
		if got := reader.IsNull(1, r); got != wantFNull {
			t.Fatalf("reader.IsNull(1,%d)=%v want=%v", r, got, wantFNull)
		}
		if !wantFNull {
			if f, ok := reader.Float64(1, r); !ok || f != float64(r)*0.5 {
				t.Fatalf("reader.Float64(1,%d)=(%v,%v)", r, f, ok)
			}
		}
		if b, ok := reader.Bool(2, r); !ok || b != (r%3 == 0) {
			t.Fatalf("reader.Bool(2,%d)=(%v,%v)", r, b, ok)
		}
		wantTNull := r%11 == 0
		if got := reader.IsNull(3, r); got != wantTNull {
			t.Fatalf("reader.IsNull(3,%d)=%v want=%v", r, got, wantTNull)
		}
		if !wantTNull {
			tb, ok := reader.DictBytes(3, r)
			want := fmt.Sprintf("tag-%d", r%7)
			if !ok || string(tb) != want {
				t.Fatalf("reader.DictBytes(3,%d)=(%q,%v) want=%q", r, tb, ok, want)
			}
		}
		if ub, ok := reader.DictBytes(5, r); !ok || len(ub) != 16 {
			t.Fatalf("reader.DictBytes(5,%d) len=%d ok=%v want=16,true", r, len(ub), ok)
		}
	}

	if raceDetectorEnabled {
		t.Skip("exact zero-alloc gates run without -race")
	}

	// Warm AsColViewInto + cell reads must allocate 0 bytes.
	var sinkI int64
	var sinkF float64
	var sinkB bool
	var sinkLen int
	if a := alloctest.PerRun(100, func() {
		v, err := idx.AsColViewInto(&sc)
		if err != nil {
			t.Fatal(err)
		}
		if x, ok := v.Int64(0, 42); ok {
			sinkI += x
		}
		if x, ok := v.Float64(1, 42); ok {
			sinkF += x
		}
		if x, ok := v.Bool(2, 42); ok && x {
			sinkB = true
		}
		if x, ok := v.DictBytes(3, 42); ok {
			sinkLen += len(x)
		}
	}); a != 0 {
		t.Fatalf("AsColViewInto warm allocs=%v want=0", a)
	}

	// Warm TableReader interface accessors on idx must allocate 0 bytes.
	if a := alloctest.PerRun(100, func() {
		if x, ok := reader.Int64(0, 42); ok {
			sinkI += x
		}
		if x, ok := reader.Float64(1, 42); ok {
			sinkF += x
		}
		if x, ok := reader.Bool(2, 42); ok && x {
			sinkB = true
		}
		if x, ok := reader.DictBytes(3, 42); ok {
			sinkLen += len(x)
		}
		if reader.IsNull(1, 13) {
			sinkLen++
		}
	}); a != 0 {
		t.Fatalf("TableReader warm allocs=%v want=0", a)
	}
	_ = sinkI + int64(sinkF) + int64(sinkLen)
	_ = sinkB
}
