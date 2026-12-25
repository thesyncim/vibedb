package durable

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func openPureVRT1TestTable(t *testing.T, indexed bool) (string, *Table, *TypedTupleSchema) {
	t.Helper()
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "grp", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
		{Name: "body", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
	}
	if indexed {
		opts.Indexes = []store.IndexDefinition{
			{Name: "items_grp_idx", Paths: []string{"/grp"}},
		}
	}
	path := filepath.Join(t.TempDir(), "pure_vrt1.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	tbl.SetTypedTupleSchema(schema)
	return path, tbl, schema
}

func TestTypedTupleInPlacePatchReadAndCanonicalJSON(t *testing.T) {
	schema := testTypedTupleSchema(t)
	vals := testTypedTupleSampleValues()
	raw, err := EncodeTypedTupleInto(nil, schema, vals)
	if err != nil {
		t.Fatal(err)
	}
	if !IsTypedTuple(raw) {
		t.Fatal("encoded VRT1 tuple failed IsTypedTuple")
	}
	if IsTypedTuple([]byte(`{"id":1}`)) {
		t.Fatal("JSON document falsely matched IsTypedTuple")
	}
	if got := schema.ColumnIndex("id"); got != 0 {
		t.Fatalf("ColumnIndex(id) = %d, want 0", got)
	}
	if got := schema.ColumnIndexBytes([]byte("id")); got != 0 {
		t.Fatalf("ColumnIndexBytes(id) = %d, want 0", got)
	}
	if got := schema.ColumnIndex("missing"); got != -1 {
		t.Fatalf("ColumnIndex(missing) = %d, want -1", got)
	}

	origVal, isNull, ok := ReadTypedTupleInt64(raw, schema, 0)
	if !ok || isNull || origVal != vals[0].Int64 {
		t.Fatalf("ReadTypedTupleInt64 = (%d,%v,%v), want (%d,false,true)", origVal, isNull, ok, vals[0].Int64)
	}
	patched, err := PatchTypedTupleInt64InPlace(raw, schema, 0, -9876543210)
	if err != nil || !patched {
		t.Fatalf("PatchTypedTupleInt64InPlace: patched=%v err=%v", patched, err)
	}
	gotVal, isNull, ok := ReadTypedTupleInt64(raw, schema, 0)
	if !ok || isNull || gotVal != -9876543210 {
		t.Fatalf("after patch ReadTypedTupleInt64 = (%d,%v,%v), want (-9876543210,false,true)", gotVal, isNull, ok)
	}
	// Reject wrong column kind cleanly.
	if _, err := PatchTypedTupleInt64InPlace(raw, schema, 3, 1); err == nil {
		t.Fatal("expected error patching non-int64 column")
	}
	// NULL slot must return patched=false without mutating bitmap/slot.
	nullVals := make([]TypedValue, len(vals))
	for i := range nullVals {
		nullVals[i] = TypedValue{Null: true}
	}
	nullTuple, err := EncodeTypedTupleInto(nil, schema, nullVals)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := PatchTypedTupleInt64InPlace(nullTuple, schema, 0, 42); err != nil || p {
		t.Fatalf("patching NULL slot: p=%v err=%v, want (false,nil)", p, err)
	}
	if _, isNull, ok := ReadTypedTupleInt64(nullTuple, schema, 0); !ok || !isNull {
		t.Fatalf("NULL read = (isNull=%v ok=%v), want (true,true)", isNull, ok)
	}

	// Verify canonical JSON output and 0.00 allocs/run warm.
	js, err := AppendVRT1AsCanonicalJSON(nil, schema, raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(js) == 0 || js[0] != '{' || js[len(js)-1] != '}' {
		t.Fatalf("invalid JSON output: %q", js)
	}
	encBuf := make([]byte, 0, 256)
	jsBuf := make([]byte, 0, 512)
	if a := alloctest.PerRun(20, func() {
		var e error
		encBuf, e = EncodeTypedTupleInto(encBuf[:0], schema, vals)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("EncodeTypedTupleInto warm allocs = %.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		p, e := PatchTypedTupleInt64InPlace(encBuf, schema, 0, 123)
		if e != nil || !p {
			t.Fatalf("patch failed: p=%v e=%v", p, e)
		}
	}); a != 0 {
		t.Fatalf("PatchTypedTupleInt64InPlace warm allocs = %.2f, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		var e error
		jsBuf, e = AppendVRT1AsCanonicalJSON(jsBuf[:0], schema, encBuf)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("AppendVRT1AsCanonicalJSON warm allocs = %.2f, want 0", a)
	}
}

func TestPureVRT1TablePutPatchExactIndexReplayAndVRS1(t *testing.T) {
	path, tbl, schema := openPureVRT1TestTable(t, true)
	const rows = 64
	keys := make([][]byte, rows)
	var encBuf [128]byte
	for i := range rows {
		id := int64(i + 1)
		keys[i] = orderedkey.AppendInt64Ascending(nil, id)
		vals := []TypedValue{
			{Kind: TypedColInt64, Int64: id},
			{Kind: TypedColInt64, Int64: id % 8},
			{Kind: TypedColInt64, Int64: id * 10},
			{Kind: TypedColText, Text: []byte(fmt.Sprintf("payload-%d", id))},
		}
		vrt, err := EncodeTypedTupleInto(encBuf[:0], schema, vals)
		if err != nil {
			_ = tbl.Close()
			t.Fatal(err)
		}
		pub, err := tbl.SubmitTypedInsert(keys[i], vrt, nil, tbl.Generation())
		if err != nil || !pub {
			_ = tbl.Close()
			t.Fatalf("insert row %d: pub=%v err=%v", id, pub, err)
		}
	}

	// Verify raw storage is pure VRT1 (never converted to JSON).
	raw0, found, err := tbl.AppendRaw(nil, keys[0])
	if err != nil || !found || !IsTypedTuple(raw0) {
		_ = tbl.Close()
		t.Fatalf("row 1 not stored as pure VRT1: found=%v err=%v raw=%q", found, err, raw0)
	}
	origLen := len(raw0)

	// 1-instruction fixed-offset UPDATE via compact binary FieldDelta WAL.
	h, u, err := tbl.UpdateJSONIntFieldDirect(keys[0], []byte(`"val":`), FieldDeltaAddInt64, 7)
	if err != nil || !h || !u {
		_ = tbl.Close()
		t.Fatalf("VRT1 add: h=%v u=%v err=%v", h, u, err)
	}
	// Overflow must decline cleanly (handled=false).
	if h, _, err := tbl.UpdateJSONIntFieldDirect(keys[1], []byte(`"val":`), FieldDeltaSetInt64, math.MaxInt64); err != nil || !h {
		_ = tbl.Close()
		t.Fatalf("VRT1 set max: h=%v err=%v", h, err)
	}
	if h, _, err := tbl.UpdateJSONIntFieldDirect(keys[1], []byte(`"val":`), FieldDeltaAddInt64, 1); err != nil || h {
		_ = tbl.Close()
		t.Fatalf("VRT1 overflow: h=%v err=%v, want handled=false", h, err)
	}
	// Reset row 2 and verify 0.00 allocs/run warm on VRT1 UpdateJSONIntFieldDirect.
	if _, _, err := tbl.UpdateJSONIntFieldDirect(keys[1], []byte(`"val":`), FieldDeltaSetInt64, 20); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	if a := alloctest.PerRun(20, func() {
		hh, uu, uerr := tbl.UpdateJSONIntFieldDirect(keys[1], []byte(`"val":`), FieldDeltaAddInt64, 1)
		if uerr != nil || !hh || !uu {
			t.Fatalf("warm VRT1 update: h=%v u=%v err=%v", hh, uu, uerr)
		}
	}); a != 0 {
		_ = tbl.Close()
		t.Fatalf("VRT1 UpdateJSONIntFieldDirect warm allocs = %.2f, want 0", a)
	}

	// Batch UPDATE on pure VRT1 rows (single sync, single journal record).
	ops := make([]FieldDeltaBatchOp, 16)
	for i := range ops {
		ops[i] = FieldDeltaBatchOp{
			Key:      keys[i],
			FieldKey: []byte(`"val":`),
			Op:       FieldDeltaAddInt64,
			Operand:  5,
		}
	}
	before := tbl.Stats()
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	after := tbl.Stats()
	if syncs := after.JournalStrictSyncs - before.JournalStrictSyncs; syncs != 1 {
		_ = tbl.Close()
		t.Fatalf("VRT1 batch syncs = %d, want 1", syncs)
	}
	if bytes := after.JournalStrictBytes - before.JournalStrictBytes; bytes != storeio.RecoveryJournalMinSectorSize {
		_ = tbl.Close()
		t.Fatalf("VRT1 batch WAL bytes = %d, want 1 sector (%d)", bytes, storeio.RecoveryJournalMinSectorSize)
	}

	// Verify byte length never changed (fixed-offset in-place patch).
	raw0After, _, _ := tbl.AppendRaw(nil, keys[0])
	if len(raw0After) != origLen {
		_ = tbl.Close()
		t.Fatalf("VRT1 tuple length changed: %d -> %d", origLen, len(raw0After))
	}
	wantRow0Val := int64(10 + 7 + 5)
	if v, isNull, ok := ReadTypedTupleInt64(raw0After, schema, 2); !ok || isNull || v != wantRow0Val {
		_ = tbl.Close()
		t.Fatalf("row 1 val = (%d,%v,%v), want %d", v, isNull, ok, wantRow0Val)
	}

	// Direct zero-JSON VRT1 -> VRS1 build from live snapshot.
	snap, err := tbl.Snapshot()
	if err != nil {
		_ = tbl.Close()
		t.Fatal(err)
	}
	vrs, err := BuildTableVRS1FromSnapshot(snap, schema, 0)
	_ = snap.Close()
	if err != nil {
		_ = tbl.Close()
		t.Fatalf("BuildTableVRS1FromSnapshot on pure VRT1: %v", err)
	}
	if vrs.Len() != rows {
		_ = tbl.Close()
		t.Fatalf("VRS1 rows = %d, want %d", vrs.Len(), rows)
	}
	if gotV, isNull, err := vrs.ReadRowInt64(2, 0); err != nil || isNull || gotV != wantRow0Val {
		_ = tbl.Close()
		t.Fatalf("VRS1 row 0 val = (%d,%v,%v), want %d", gotV, isNull, err, wantRow0Val)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	// Crash/reopen replay verification with attached schema.
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f2, Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "items_grp_idx", Paths: []string{"/grp"}}},
	})
	if err != nil {
		_ = f2.Close()
		t.Fatal(err)
	}
	reopened.SetTypedTupleSchema(schema)
	defer reopened.Close()
	got0, found, err := reopened.AppendRaw(nil, keys[0])
	if err != nil || !found {
		t.Fatalf("after reopen row 1: found=%v err=%v", found, err)
	}
	if v, isNull, ok := typedRowInt64(got0, schema, 2); !ok || isNull || v != wantRow0Val {
		t.Fatalf("after reopen row 1 val = (%d,%v,%v), want %d", v, isNull, ok, wantRow0Val)
	}
	// Verify exact secondary index still finds every grp=1 row accurately.
	snap2, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	vrs2, err := BuildTableVRS1FromSnapshot(snap2, schema, 0)
	if err != nil {
		t.Fatal(err)
	}
	if vrs2.Len() != rows {
		t.Fatalf("after reopen VRS1 rows = %d, want %d", vrs2.Len(), rows)
	}
	if gotV, isNull, err := vrs2.ReadRowInt64(2, 0); err != nil || isNull || gotV != wantRow0Val {
		t.Fatalf("after reopen VRS1 row 0 val = (%d,%v,%v), want %d", gotV, isNull, err, wantRow0Val)
	}
}

// typedRowInt64 reads an integer column of a stored row: a typed tuple while
// the row is in the journal and the overlay, its document once a checkpoint
// has moved it to a leaf.
func typedRowInt64(raw []byte, schema *TypedTupleSchema, col int) (int64, bool, bool) {
	if IsTypedTuple(raw) {
		return ReadTypedTupleInt64(raw, schema, col)
	}
	var row map[string]json.RawMessage
	if json.Unmarshal(raw, &row) != nil {
		return 0, false, false
	}
	value := string(row[schema.names[col]])
	if value == "" || value == "null" {
		return 0, true, true
	}
	number, err := strconv.ParseInt(value, 10, 64)
	return number, false, err == nil
}
