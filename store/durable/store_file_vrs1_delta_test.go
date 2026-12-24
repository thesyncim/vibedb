package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
)

func openDeltaTestTable(t *testing.T, baseRows int) (*Table, *TypedTupleSchema, *TableVRS1Index) {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "delta.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	var keyBuf [32]byte
	for i := 1; i <= baseRows; i++ {
		k := orderedkey.AppendInt64Ascending(keyBuf[:0], int64(i))
		doc := fmt.Sprintf(`{"id":%d,"grp":%d,"val":%d,"name":"item-%d"}`, i, i%8, i*10, i)
		if _, err := tbl.Put(k, []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "grp", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
		{Name: "name", Kind: TypedColText},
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
	if idx.baseKeyKind != vrs1KeyOrderedInt64 {
		t.Fatalf("expected vrs1KeyOrderedInt64, got %d", idx.baseKeyKind)
	}
	tbl.AttachVRS1(idx)
	return tbl, schema, idx
}

func TestVRS1DeltaOverlayLifecycle(t *testing.T) {
	const baseRows = 256
	tbl, _, baseIdx := openDeltaTestTable(t, baseRows)

	// Clean base returns (baseIdx, nil, true) and AttachedVRS1Live() == baseIdx.
	if got, delta, ok := tbl.AttachedVRS1LiveWithDelta(); !ok || got != baseIdx || delta != nil {
		t.Fatalf("clean state: got=(%v,%v,%v), want (baseIdx,nil,true)", got, delta, ok)
	}
	if tbl.AttachedVRS1Live() != baseIdx {
		t.Fatalf("expected AttachedVRS1Live() == baseIdx on clean table")
	}

	var keyBuf [32]byte
	// 1. Update existing row twice, insert new row, insert+delete row, delete base row.
	k10 := orderedkey.AppendInt64Ascending(keyBuf[:0], 10)
	if _, err := tbl.Put(k10, []byte(`{"id":10,"grp":3,"val":999,"name":"upd1"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put(k10, []byte(`{"id":10,"grp":5,"val":1234,"name":"upd2"}`)); err != nil {
		t.Fatal(err)
	}
	kNew := orderedkey.AppendInt64Ascending(keyBuf[:0], 300)
	if _, err := tbl.Put(kNew, []byte(`{"id":300,"grp":7,"val":777,"name":"ins"}`)); err != nil {
		t.Fatal(err)
	}
	kEphemeral := orderedkey.AppendInt64Ascending(keyBuf[:0], 301)
	if _, err := tbl.Put(kEphemeral, []byte(`{"id":301,"grp":1,"val":1,"name":"tmp"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Delete(kEphemeral); err != nil {
		t.Fatal(err)
	}
	kDel := orderedkey.AppendInt64Ascending(keyBuf[:0], 20)
	if _, err := tbl.Delete(kDel); err != nil {
		t.Fatal(err)
	}

	// AttachedVRS1Live() stays strictly nil when writes are pending.
	if tbl.AttachedVRS1Live() != nil {
		t.Fatalf("expected strict AttachedVRS1Live() == nil with pending overlay")
	}

	// AttachedVRS1LiveWithDelta() serves the exact live delta without rebuilding base.
	got, delta, ok := tbl.AttachedVRS1LiveWithDelta()
	if !ok || got != baseIdx || delta == nil {
		t.Fatalf("expected live delta overlay, got=(%v,%v,%v)", got, delta, ok)
	}
	if delta.EffectiveRowCount != baseRows { // +1 insert (300), -1 delete (20)
		t.Fatalf("EffectiveRowCount=%d, want %d", delta.EffectiveRowCount, baseRows)
	}
	if delta.RowCount != 2 { // id=10 updated + id=300 inserted
		t.Fatalf("delta.RowCount=%d, want 2", delta.RowCount)
	}
	if dIdx, status := delta.LookupBasePatch(9); status != VRS1PatchUpdated || delta.Ints[2][dIdx] != 1234 || delta.Ints[1][dIdx] != 5 || string(delta.Texts[3][dIdx]) != "upd2" {
		t.Fatalf("row 9 (id=10) patch mismatch: dIdx=%d status=%d", dIdx, status)
	}
	if _, status := delta.LookupBasePatch(19); status != VRS1PatchDeleted {
		t.Fatalf("row 19 (id=20) expected deleted, got status=%d", status)
	}
	if dIdx, found := delta.LookupInsertPK(300); !found || delta.Ints[2][dIdx] != 777 || string(delta.Texts[3][dIdx]) != "ins" {
		t.Fatalf("inserted id=300 mismatch: dIdx=%d found=%v", dIdx, found)
	}
	if _, found := delta.LookupInsertPK(301); found {
		t.Fatalf("ephemeral insert+delete id=301 must not appear")
	}

	// Delete-then-reinsert an existing base row.
	k30 := orderedkey.AppendInt64Ascending(keyBuf[:0], 30)
	if _, err := tbl.Delete(k30); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put(k30, []byte(`{"id":30,"grp":2,"val":555,"name":"reins"}`)); err != nil {
		t.Fatal(err)
	}
	_, delta2, ok := tbl.AttachedVRS1LiveWithDelta()
	if !ok || delta2 == nil {
		t.Fatalf("expected delta2 ok")
	}
	if dIdx, status := delta2.LookupBasePatch(29); status != VRS1PatchUpdated || delta2.Ints[2][dIdx] != 555 || string(delta2.Texts[3][dIdx]) != "reins" {
		t.Fatalf("row 29 (id=30) reinsert mismatch: dIdx=%d status=%d", dIdx, status)
	}
}

func TestVRS1DeltaOverlayOverflowFallsBack(t *testing.T) {
	tbl, _, baseIdx := openDeltaTestTable(t, 64)
	var keyBuf [32]byte
	for i := 1; i <= VRS1MaxDeltaRows+10; i++ {
		k := orderedkey.AppendInt64Ascending(keyBuf[:0], int64(1000+i))
		doc := fmt.Sprintf(`{"id":%d,"grp":%d,"val":%d,"name":"x"}`, 1000+i, i%4, i)
		if _, err := tbl.Put(k, []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if got, delta, ok := tbl.AttachedVRS1LiveWithDelta(); ok || got != nil || delta != nil {
		// If a flush/fold happened, baseIdx state no longer matches either — both return false.
		t.Fatalf("expected fallback after overflow, got=(%v,%v,%v) base=%v", got, delta, ok, baseIdx)
	}
}

func TestVRS1DeltaOverlayConcurrentRace(t *testing.T) {
	tbl, _, baseIdx := openDeltaTestTable(t, 256)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var keyBuf [32]byte
		for iter := 1; iter <= 200; iter++ {
			id := int64((iter % 200) + 1)
			k := orderedkey.AppendInt64Ascending(keyBuf[:0], id)
			doc := fmt.Sprintf(`{"id":%d,"grp":%d,"val":%d,"name":"w%d"}`, id, iter%8, iter, iter)
			if _, err := tbl.Put(k, []byte(doc)); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
		}
		stop.Store(true)
	}()

	for !stop.Load() {
		got, delta, ok := tbl.AttachedVRS1LiveWithDelta()
		if !ok {
			continue
		}
		if got != baseIdx {
			t.Errorf("unexpected base idx pointer")
			break
		}
		if delta != nil && delta.EffectiveRowCount != 256 {
			t.Errorf("unexpected effective row count during in-place updates: %d", delta.EffectiveRowCount)
			break
		}
	}
	wg.Wait()
}
