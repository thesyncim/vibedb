//go:build !noext

package driver

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestBytemapSerialReadSetZeroAllocs(t *testing.T) {
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("pk-%04d", i)
	}
	state := &txTable{}
	transaction := &tx{isolation: IsolationSerializable}

	// Warm both serialReadSet and serialReadArena/serialReadOrder.
	transaction.trackSerializablePointReads(state, keys)
	if state.serialReadSet == nil || state.serialReadSet.Len() != len(keys) {
		t.Fatalf("serialReadSet len = %v, want %d", state.serialReadSet, len(keys))
	}
	if len(state.serialReadOrder) != len(keys) {
		t.Fatalf("serialReadOrder len = %d, want %d", len(state.serialReadOrder), len(keys))
	}

	// Re-tracking existing keys must hit the bytemap set with 0 allocs/run.
	if a := testing.AllocsPerRun(500, func() {
		transaction.trackSerializablePointReads(state, keys)
	}); a != 0 {
		t.Fatalf("trackSerializablePointReads hit allocs = %.2f, want 0", a)
	}

	// Resetting table state preserves bytemap backing storage for 0 allocs/run.
	if a := testing.AllocsPerRun(500, func() {
		resetTableState(state, "docs", transactionTableLayout{}, false)
		state.serialReadBytes = 0
		transaction.serialReadKeys = 0
		transaction.serialReadBytes = 0
		transaction.trackSerializablePointReads(state, keys)
	}); a != 0 {
		t.Fatalf("reset+trackSerializablePointReads allocs = %.2f, want 0", a)
	}
}

func TestBytemapRangeIndexKeyAndPartRoundTrip(t *testing.T) {
	dir := t.TempDir()

	// 1. v1 map format (non-exclude) stays byte-compatible with loadSidecarMapFile.
	e1 := &rangeIndexEntry{
		meta:        rangeIndexMeta{Kind: "gist", Name: "idx_r"},
		mapPath:     filepath.Join(dir, "r.vrmap"),
		docIDToKey:  newDocIDKeySlab(1, 0),
		partSlab:    bytemap.NewOrderedSlab(0, 0),
		docPartSlot: make([]int32, 1),
		keyMap:      bytemap.NewTable[uint64](16),
		rangeIdx:    rangeidx.NewRangeIndex(),
	}
	for i := uint64(1); i <= 16; i++ {
		k := fmt.Sprintf("row-%03d", i)
		e1.nextDocID = i
		e1.docIDToKey.Append(byteview.Bytes(k))
		e1.keyMap.Put(byteview.Bytes(k), i)
	}
	// Delete one entry to verify tombstoned/deleted keys are omitted from disk.
	e1.deleteKeyLocked("row-005")
	if err := e1.saveMapLocked(77, nil); err != nil {
		t.Fatalf("saveMapLocked v1: %v", err)
	}
	gen, nextID, idToKey, keyToID, err := loadSidecarMapFile(e1.mapPath, rangeMapMagic)
	if err != nil {
		t.Fatalf("loadSidecarMapFile: %v", err)
	}
	if gen != 77 || nextID != 16 || len(keyToID) != 15 {
		t.Fatalf("v1 reload mismatch: gen=%d nextID=%d len=%d", gen, nextID, len(keyToID))
	}
	if idToKey[5] != "" || keyToID["row-007"] != 7 {
		t.Fatalf("v1 reload entry mismatch: idToKey[5]=%q row-007=%d", idToKey[5], keyToID["row-007"])
	}

	// 2. v2 map format (exclude) persists and reloads docIDToKey + partSlab + docPartSlot + keyMap.
	e2 := &rangeIndexEntry{
		meta:        rangeIndexMeta{Kind: "exclude", Name: "excl_r"},
		mapPath:     filepath.Join(dir, "ex.vrmap"),
		docIDToKey:  newDocIDKeySlab(1, 0),
		partSlab:    bytemap.NewOrderedSlab(16, 256),
		docPartSlot: make([]int32, 1),
		keyMap:      bytemap.NewTable[uint64](16),
		partIdx:     rangeidx.NewPartitionedRangeIndex(),
	}
	for i := uint64(1); i <= 10; i++ {
		k := fmt.Sprintf("ev-%03d", i)
		pk := fmt.Sprintf("tenant-%d", i%3)
		e2.nextDocID = i
		e2.docIDToKey.Append(byteview.Bytes(k))
		e2.keyMap.Put(byteview.Bytes(k), i)
		e2.setDocPart(i, []byte(pk))
	}
	// Force repeated overwrites to exercise inline partSlab compaction.
	for round := 0; round < 300; round++ {
		e2.setDocPart(3, []byte(fmt.Sprintf("tenant-updated-%06d", round)))
	}
	if err := e2.saveMapLocked(99, nil); err != nil {
		t.Fatalf("saveMapLocked v2: %v", err)
	}
	rGen, rNext, rKeys, rSlab, rSlots, rMap, err := loadRangeExcludeMapFile(e2.mapPath)
	if err != nil {
		t.Fatalf("loadRangeExcludeMapFile: %v", err)
	}
	if rGen != 99 || rNext != 10 || rMap.Len() != 10 {
		t.Fatalf("v2 reload mismatch: gen=%d next=%d len=%d", rGen, rNext, rMap.Len())
	}
	if got := rSlab.Get(int(rSlots[3] - 1)); !bytes.Equal(got, []byte("tenant-updated-000299")) {
		t.Fatalf("v2 partKey[3] = %q, want tenant-updated-000299", got)
	}
	if gotID, ok := rMap.Get([]byte("ev-010")); !ok || gotID != 10 || !bytes.Equal(rKeys.Get(10), []byte("ev-010")) {
		t.Fatalf("v2 keyMap[ev-010] = (%d, %v), key=%q", gotID, ok, rKeys.Get(10))
	}

	// Warm 0 allocs/run lookup gate on keyMap.Get + getDocPart.
	lookupKey := []byte("ev-007")
	if a := testing.AllocsPerRun(1000, func() {
		id, ok := e2.keyMap.Get(lookupKey)
		if !ok || id != 7 {
			t.Fatalf("keyMap.Get = (%d, %v)", id, ok)
		}
		if len(e2.getDocPart(id)) == 0 {
			t.Fatal("empty partKey")
		}
	}); a != 0 {
		t.Fatalf("rangeIndex keyMap.Get+getDocPart allocs = %.2f, want 0", a)
	}
}

func BenchmarkBytemapTxStructures(b *testing.B) {
	const n = 256
	keyStrs := make([]string, n)
	keyBytes := make([][]byte, n)
	for i := 0; i < n; i++ {
		keyStrs[i] = fmt.Sprintf("row-key-%06d", i)
		keyBytes[i] = []byte(keyStrs[i])
	}

	b.Run("serialReadSet/legacy_map", func(b *testing.B) {
		m := make(map[string]struct{}, n)
		for _, k := range keyStrs {
			m[k] = struct{}{}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok := m[string(keyBytes[i&(n-1)])]; !ok {
				b.Fatal("miss")
			}
		}
	})

	b.Run("serialReadSet/bytemap_set", func(b *testing.B) {
		s := bytemap.NewSet(n)
		for _, k := range keyBytes {
			s.Add(k)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !s.Has(keyBytes[i&(n-1)]) {
				b.Fatal("miss")
			}
		}
	})

	b.Run("rangeKeyMap/legacy_map", func(b *testing.B) {
		m := make(map[string]uint64, n)
		for i, k := range keyStrs {
			m[k] = uint64(i + 1)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if m[string(keyBytes[i&(n-1)])] == 0 {
				b.Fatal("miss")
			}
		}
	})

	b.Run("rangeKeyMap/bytemap_table", func(b *testing.B) {
		tbl := bytemap.NewTable[uint64](n)
		for i, k := range keyBytes {
			tbl.Put(k, uint64(i+1))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if id, ok := tbl.Get(keyBytes[i&(n-1)]); !ok || id == 0 {
				b.Fatal("miss")
			}
		}
	})

	b.Run("tempUniqueTuple/legacy_map", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			seen := make(map[string]string, n)
			for j := 0; j < n; j++ {
				tk := string(keyBytes[j])
				if _, dup := seen[tk]; dup {
					b.Fatal("dup")
				}
				seen[tk] = keyStrs[j]
			}
		}
	})

	b.Run("tempUniqueTuple/bytemap_table", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			seen := bytemap.NewTable[string](n)
			for j := 0; j < n; j++ {
				if _, dup := seen.Get(keyBytes[j]); dup {
					b.Fatal("dup")
				}
				seen.Put(keyBytes[j], keyStrs[j])
			}
		}
	})
}
