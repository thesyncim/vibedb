package driver

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestSavepointFrameScratchAndLazyIndex(t *testing.T) {
	var txState tx
	txState.tables = newNameTable[*txTable](12)
	for i := range 12 {
		name := fmt.Sprintf("tbl_%02d", i)
		txState.tables.set(name, &txTable{name: name})
	}

	// Narrow path (<= 4 tables) reuses txMarkScratch without allocating tableIdx.
	var narrow tx
	narrow.tables = newNameTable[*txTable](4)
	for i := range 3 {
		name := fmt.Sprintf("t%d", i)
		narrow.tables.set(name, &txTable{name: name})
	}
	narrow.pushMark("sp1")
	frame := &narrow.savepoints[0]
	if frame.scratch == nil || frame.tableIdx != nil || len(frame.tables) != 3 {
		t.Fatalf("narrow frame mismatch: scratch=%v tableIdx=%v len=%d", frame.scratch, frame.tableIdx, len(frame.tables))
	}
	// Attaching 4th stays inside scratch; attaching 5th spills cleanly out of scratch.
	narrow.attachTableToSavepoints(&txTable{name: "t3"})
	if frame.scratch == nil || len(frame.tables) != 4 {
		t.Fatalf("4th table should stay in scratch: scratch=%v len=%d", frame.scratch, len(frame.tables))
	}
	narrow.attachTableToSavepoints(&txTable{name: "t4"})
	if frame.scratch != nil || len(frame.tables) != 5 {
		t.Fatalf("5th table should spill out of scratch: scratch=%v len=%d", frame.scratch, len(frame.tables))
	}
	for i := range 5 {
		name := fmt.Sprintf("t%d", i)
		if frame.tableMark(name) == nil {
			t.Fatalf("missing mark for %s after spill", name)
		}
	}

	// Wide path (> 8 tables) builds lazy tableIdx and finds all entries.
	txState.pushMark("wide")
	wide := &txState.savepoints[0]
	if wide.tableIdx == nil || len(wide.tables) != 12 {
		t.Fatalf("wide frame mismatch: tableIdx=%v len=%d", wide.tableIdx, len(wide.tables))
	}
	for i := range 12 {
		name := fmt.Sprintf("tbl_%02d", i)
		if wide.tableMark(name) == nil {
			t.Fatalf("missing mark for %s", name)
		}
	}
	if wide.tableMark("nonexistent") != nil {
		t.Fatal("unexpected mark for nonexistent table")
	}

	// Attaching one more table updates tableIdx in lockstep.
	txState.attachTableToSavepoints(&txTable{name: "tbl_12"})
	if wide.tableMark("tbl_12") == nil || len(wide.tables) != 13 {
		t.Fatalf("attached table not indexed: len=%d", len(wide.tables))
	}
}

func TestSavepointUndoReuseZeroAlloc(t *testing.T) {
	txState := tx{
		native:    true,
		isolation: IsolationReadCommitted,
		tables:    testNameTable(map[string]*txTable{"docs": {name: "docs"}}),
	}
	st := txState.tables.get("docs")
	st.writes.insertValue("k1", txMutation{bytes: []byte(`{"v":1}`), existed: true, conflictRevision: 1})
	st.writes.insertValue("k2", txMutation{bytes: []byte(`{"v":2}`), existed: true, conflictRevision: 1})

	// Warm scratch frame and undo bytemap table.
	txState.pushMark("sp")
	entry, _ := st.writes.entry("k1")
	txState.recordSavepointOverwrite(st, "k1", 0, entry)
	st.setMutationDocument(entry, []byte(`{"v":99}`), false)
	if err := txState.restoreMark(0); err != nil {
		t.Fatalf("restoreMark: %v", err)
	}
	if got := string(entry.document()); got != `{"v":1}` {
		t.Fatalf("restored doc = %s, want {\"v\":1}", got)
	}
	if err := txState.releaseSavepoint("sp"); err != nil {
		t.Fatalf("releaseSavepoint: %v", err)
	}

	allocs := testing.AllocsPerRun(500, func() {
		txState.pushMark("sp")
		e, _ := st.writes.entry("k1")
		txState.recordSavepointOverwrite(st, "k1", 0, e)
		st.setMutationDocument(e, []byte(`{"v":42}`), false)
		if err := txState.restoreMark(0); err != nil {
			t.Fatal(err)
		}
		if err := txState.releaseSavepoint("sp"); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm savepoint overwrite+restore+release allocs = %.2f, want 0", allocs)
	}
}

func TestPGCatalogOIDAllocatorAndAttnumBuffers(t *testing.T) {
	alloc := newPGCatalogOIDAllocator()
	seen := make(map[int64]string, 256)
	keys := make([]string, 256)
	for i := range 256 {
		k := fmt.Sprintf("rel:table_%03d", i)
		keys[i] = k
		oid := alloc.oidFor(k)
		if oid < 16384 || oid >= 2147483647 {
			t.Fatalf("oid out of range: %d", oid)
		}
		if prev, dup := seen[oid]; dup && prev != k {
			t.Fatalf("oid collision %d for %q and %q", oid, prev, k)
		}
		seen[oid] = k
	}
	// Determinism + zero alloc on warm lookup.
	for _, k := range keys {
		got := alloc.oidFor(k)
		if seen[got] != k {
			t.Fatalf("oid mismatch for %q: got %d", k, got)
		}
	}
	oidAllocs := testing.AllocsPerRun(500, func() {
		_ = alloc.oidFor(keys[17])
	})
	if oidAllocs != 0 {
		t.Fatalf("warm oidFor allocs = %.2f, want 0", oidAllocs)
	}

	colByPtr := bytemap.NewTable[int64](4)
	colByPtr.PutString("/id", 1)
	colByPtr.PutString("/name", 2)
	colByPtr.PutString("/email", 3)
	ptrs := []string{"/id", "/email", "/name"}

	var vecBuf []byte
	vecBuf = appendAttnumVector(vecBuf[:0], colByPtr, ptrs)
	if string(vecBuf) != "1 3 2" {
		t.Fatalf("appendAttnumVector = %q, want %q", vecBuf, "1 3 2")
	}
	var numBuf []int64
	numBuf = attnumsForPointersInto(numBuf[:0], colByPtr, ptrs)
	if len(numBuf) != 3 || numBuf[0] != 1 || numBuf[1] != 3 || numBuf[2] != 2 {
		t.Fatalf("attnumsForPointersInto = %v, want [1 3 2]", numBuf)
	}
	bufAllocs := testing.AllocsPerRun(500, func() {
		vecBuf = appendAttnumVector(vecBuf[:0], colByPtr, ptrs)
		numBuf = attnumsForPointersInto(numBuf[:0], colByPtr, ptrs)
	})
	if bufAllocs != 0 {
		t.Fatalf("warm attnum buffer helpers allocs = %.2f, want 0", bufAllocs)
	}
}

func BenchmarkSavepointOverwriteRestore(b *testing.B) {
	txState := tx{
		native:    true,
		isolation: IsolationReadCommitted,
		tables:    testNameTable(map[string]*txTable{"docs": {name: "docs"}}),
	}
	st := txState.tables.get("docs")
	keys := make([]string, 32)
	for i := range keys {
		keys[i] = fmt.Sprintf("pk-%04d", i)
		st.writes.insertValue(keys[i], txMutation{bytes: []byte(`{"v":1}`), existed: true, conflictRevision: 1})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		txState.pushMark("sp")
		for i, k := range keys {
			e, _ := st.writes.entry(k)
			txState.recordSavepointOverwrite(st, k, i, e)
			st.setMutationDocument(e, []byte(`{"v":2}`), false)
		}
		if err := txState.restoreMark(0); err != nil {
			b.Fatal(err)
		}
		if err := txState.releaseSavepoint("sp"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGCatalogOIDFor(b *testing.B) {
	alloc := newPGCatalogOIDAllocator()
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("idx:tbl_%02d:idx_%02d", i/4, i)
		_ = alloc.oidFor(keys[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		_ = alloc.oidFor(keys[i&63])
	}
}
