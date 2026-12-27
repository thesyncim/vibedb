//go:build !noext

package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/rangeidx"
)

func TestDocIDSlabAliasingAndOutOfOrderReload(t *testing.T) {
	dir := t.TempDir()

	// 1. trgmIndexEntry: mutating caller key buffer after upsert never corrupts slab.
	trgmEntry, err := newTrgmIndexEntry(dir, trgmIndexMeta{
		Table:      "docs",
		Name:       "docs_trgm",
		ColumnPath: "/body",
		FileBase:   "docs_trgm",
	})
	if err != nil {
		t.Fatalf("newTrgmIndexEntry: %v", err)
	}
	keyBuf := make([]byte, 32)
	const n = 64
	want := make([]string, n+1)
	for i := 1; i <= n; i++ {
		k := fmt.Sprintf("tk-%04d", i)
		want[i] = k
		nBytes := copy(keyBuf, k)
		trgmEntry.upsertDocLocked(string(keyBuf[:nBytes]), []byte(`{"body":"hello world"}`))
		for j := range nBytes {
			keyBuf[j] = 'X'
		}
	}
	for i := 1; i <= n; i += 3 {
		nBytes := copy(keyBuf, want[i])
		trgmEntry.deleteKeyLocked(string(keyBuf[:nBytes]))
		for j := range nBytes {
			keyBuf[j] = 'Y'
		}
	}
	for i := 1; i <= n; i++ {
		got := docIDSlabKey(trgmEntry.docIDToKey, trgmEntry.docIDDead, uint64(i))
		if i%3 == 1 {
			if len(got) != 0 {
				t.Fatalf("trgm deleted docID %d returned %q", i, got)
			}
			continue
		}
		if string(got) != want[i] {
			t.Fatalf("trgm docID %d = %q, want %q", i, got, want[i])
		}
	}
	if err := saveSidecarMapSlab(trgmEntry.mapPath, trgmMapMagic, 11, trgmEntry.nextDocID, trgmEntry.docIDToKey, trgmEntry.docIDDead, trgmEntry.keyToDocID, nil); err != nil {
		t.Fatalf("saveSidecarMapSlab: %v", err)
	}
	gen, nextID, slab, dead, err := loadSidecarMapSlab(trgmEntry.mapPath, trgmMapMagic)
	if err != nil || gen != 11 || nextID != trgmEntry.nextDocID {
		t.Fatalf("loadSidecarMapSlab: gen=%d next=%d err=%v", gen, nextID, err)
	}
	for i := 1; i <= n; i++ {
		got := docIDSlabKey(slab, dead, uint64(i))
		if i%3 == 1 {
			if len(got) != 0 {
				t.Fatalf("reloaded trgm deleted docID %d = %q", i, got)
			}
			continue
		}
		if string(got) != want[i] {
			t.Fatalf("reloaded trgm docID %d = %q, want %q", i, got, want[i])
		}
	}

	// 2. Out-of-order v1 sidecar file reload into OrderedSlab.
	oooPath := filepath.Join(dir, "ooo.vfmap")
	type kv struct {
		id  uint64
		key string
	}
	entries := []kv{{5, "k-five"}, {2, "k-two"}, {8, "k-eight"}, {1, "k-one"}}
	var buf []byte
	buf = append(buf, pgftsMapMagic[:]...)
	buf = binary.LittleEndian.AppendUint32(buf, 1)
	buf = binary.LittleEndian.AppendUint64(buf, 42)
	buf = binary.LittleEndian.AppendUint64(buf, 9)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(entries)))
	for _, e := range entries {
		buf = binary.LittleEndian.AppendUint64(buf, e.id)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.key)))
		buf = append(buf, e.key...)
	}
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	if err := atomicWriteFile(oooPath, buf, nil); err != nil {
		t.Fatalf("write ooo map: %v", err)
	}
	g, nxt, oooSlab, oooDead, err := loadSidecarMapSlab(oooPath, pgftsMapMagic)
	if err != nil || g != 42 || nxt != 9 || oooSlab.Len() != 10 {
		t.Fatalf("ooo load: gen=%d next=%d len=%d err=%v", g, nxt, oooSlab.Len(), err)
	}
	for _, e := range entries {
		if got := string(docIDSlabKey(oooSlab, oooDead, e.id)); got != e.key {
			t.Fatalf("ooo docID %d = %q, want %q", e.id, got, e.key)
		}
	}
	if len(docIDSlabKey(oooSlab, oooDead, 3)) != 0 || len(docIDSlabKey(oooSlab, oooDead, 9)) != 0 {
		t.Fatal("expected gaps in out-of-order reload to be empty")
	}

	// 3. rangeIndexEntry exclude v2 out-of-order reload + aliasing.
	re := &rangeIndexEntry{
		meta:        rangeIndexMeta{Kind: "exclude", Name: "ex_alias"},
		mapPath:     filepath.Join(dir, "ex_ooo.vrmap"),
		docIDToKey:  newDocIDKeySlab(1, 0),
		partSlab:    bytemap.NewOrderedSlab(8, 64),
		docPartSlot: make([]int32, 1),
		keyMap:      bytemap.NewTable[uint64](8),
		partIdx:     rangeidx.NewPartitionedRangeIndex(),
	}
	pkBuf := []byte("part-a")
	re.nextDocID = 1
	re.docIDToKey.Append(append([]byte(nil), "rk-1"...))
	re.keyMap.Put([]byte("rk-1"), 1)
	re.setDocPart(1, pkBuf)
	copy(pkBuf, "part-Z")
	if !bytes.Equal(re.getDocPart(1), []byte("part-a")) {
		t.Fatalf("range partKey aliased caller buffer: %q", re.getDocPart(1))
	}

	var v2 []byte
	v2 = append(v2, rangeMapMagic[:]...)
	v2 = binary.LittleEndian.AppendUint32(v2, 2)
	v2 = binary.LittleEndian.AppendUint64(v2, 7)
	v2 = binary.LittleEndian.AppendUint64(v2, 4)
	v2 = binary.LittleEndian.AppendUint32(v2, 2)
	for _, e := range []struct {
		id    uint64
		k, pk string
	}{{4, "ev-4", "p4"}, {2, "ev-2", "p2"}} {
		v2 = binary.LittleEndian.AppendUint64(v2, e.id)
		v2 = binary.LittleEndian.AppendUint32(v2, uint32(len(e.k)))
		v2 = append(v2, e.k...)
		v2 = binary.LittleEndian.AppendUint32(v2, uint32(len(e.pk)))
		v2 = append(v2, e.pk...)
	}
	v2Sum := sha256.Sum256(v2)
	v2 = append(v2, v2Sum[:]...)
	if err := atomicWriteFile(re.mapPath, v2, nil); err != nil {
		t.Fatalf("write v2 ooo map: %v", err)
	}
	rGen, rNext, rSlab, rParts, rSlots, rMap, err := loadRangeExcludeMapFile(re.mapPath)
	if err != nil || rGen != 7 || rNext != 4 || rMap.Len() != 2 {
		t.Fatalf("v2 ooo load: gen=%d next=%d len=%d err=%v", rGen, rNext, rMap.Len(), err)
	}
	if !bytes.Equal(rSlab.Get(2), []byte("ev-2")) || !bytes.Equal(rParts.Get(int(rSlots[2]-1)), []byte("p2")) {
		t.Fatalf("v2 ooo slot 2 mismatch")
	}
	if !bytes.Equal(rSlab.Get(4), []byte("ev-4")) || !bytes.Equal(rParts.Get(int(rSlots[4]-1)), []byte("p4")) {
		t.Fatalf("v2 ooo slot 4 mismatch")
	}

	// 4. pgftsIndexEntry binary search over sorted OrderedSlab with tombstones.
	pe, err := newPGFTSIndexEntry(dir, pgftsIndexMeta{
		Table:      "docs",
		Name:       "docs_bs",
		ColumnPath: "/tsv",
		FileBase:   "docs_bs",
	})
	if err != nil {
		t.Fatalf("newPGFTSIndexEntry: %v", err)
	}
	pe.setBP128Locked(pgfts.NewBP128Builder(pgfts.ConfigSimple).Build())
	pe.releaseRedundantTINLocked()
	var tsv pgfts.TSVector
	if err := pgfts.ParseTSVectorInto(&tsv, "'tok':1"); err != nil {
		t.Fatalf("ParseTSVectorInto: %v", err)
	}
	for i := 1; i <= 16; i++ {
		pe.upsertDeltaTSVLocked([]byte(fmt.Sprintf("k-%03d", i)), &tsv, true)
	}
	pe.docIDBaseSorted = sortedDocIDKeyPrefix(pe.docIDToKey, pe.docIDDead)
	if pe.docIDBaseSorted != 16 {
		t.Fatalf("docIDBaseSorted = %d, want 16", pe.docIDBaseSorted)
	}
	pe.bp128DeltaKeys = nil
	pe.docIDDead = bitsetSet(pe.docIDDead, 7)
	if got := pe.binarySearchBaseKeyLocked([]byte("k-007")); got != 0 {
		t.Fatalf("expected deleted k-007 -> 0, got %d", got)
	}
	if got := pe.binarySearchBaseKeyLocked([]byte("k-008")); got != 8 {
		t.Fatalf("expected k-008 -> 8, got %d", got)
	}
}

func BenchmarkDocIDToKeySlabVsStringSlice(b *testing.B) {
	const n = 10000
	rawKeys := make([][]byte, n+1)
	for i := 1; i <= n; i++ {
		rawKeys[i] = []byte(fmt.Sprintf("row-key-%08d", i))
	}
	b.Run("append_string_slice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s := make([]string, 1, n+1)
			for i := 1; i <= n; i++ {
				s = append(s, string(rawKeys[i]))
			}
			_ = s[n]
		}
	})
	b.Run("append_ordered_slab", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s := newDocIDKeySlab(n+1, n*16)
			for i := 1; i <= n; i++ {
				s.Append(rawKeys[i])
			}
			_ = s.Get(n)
		}
	})
	b.Run("lookup_string_slice", func(b *testing.B) {
		s := make([]string, 1, n+1)
		for i := 1; i <= n; i++ {
			s = append(s, string(rawKeys[i]))
		}
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			for i := 1; i <= n; i++ {
				sink += len(s[i])
			}
		}
		_ = sink
	})
	b.Run("lookup_ordered_slab", func(b *testing.B) {
		s := newDocIDKeySlab(n+1, n*16)
		for i := 1; i <= n; i++ {
			s.Append(rawKeys[i])
		}
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			for i := 1; i <= n; i++ {
				sink += len(docIDSlabKey(s, nil, uint64(i)))
			}
		}
		_ = sink
	})
}

// Compare with the file format directly so a matching change to both readers
// and writers cannot silently alter a persisted sidecar.
func TestSidecarMapWireBytes(t *testing.T) {
	const gen uint64 = 0x0102030405060708
	keys := []string{"", "dup", "a\x00b", "", "dup", "removed"}
	next := uint64(len(keys) - 1)
	reverse := bytemap.NewTable[uint64](2)
	reverse.PutString(keys[4], 4)
	reverse.PutString(keys[2], 2)
	slab := newDocIDKeySlab(len(keys), 32)
	for _, k := range keys[1:] {
		slab.Append([]byte(k))
	}
	dead := bitsetSet(nil, 5)
	path := filepath.Join(t.TempDir(), "index.map")
	var syncs int
	syncDir := func(dir string) error {
		if dir != filepath.Dir(path) {
			t.Fatalf("sync directory = %q", dir)
		}
		syncs++
		return nil
	}
	check := func(magic [8]byte, version uint32) {
		t.Helper()
		want := append([]byte(nil), magic[:]...)
		want = binary.LittleEndian.AppendUint32(want, version)
		want = binary.LittleEndian.AppendUint64(want, gen)
		want = binary.LittleEndian.AppendUint64(want, next)
		want = binary.LittleEndian.AppendUint32(want, 2)
		for _, id := range []uint64{2, 4} {
			want = binary.LittleEndian.AppendUint64(want, id)
			want = binary.LittleEndian.AppendUint32(want, uint32(len(keys[id])))
			want = append(want, keys[id]...)
			if version == 2 {
				part := ""
				if id == 2 {
					part = "tenant"
				}
				want = binary.LittleEndian.AppendUint32(want, uint32(len(part)))
				want = append(want, part...)
			}
		}
		sum := sha256.Sum256(want)
		want = append(want, sum[:]...)
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) || syncs != 1 {
			t.Fatalf("%s v%d: syncs=%d, got %x, want %x", magic, version, syncs, got, want)
		}
		syncs = 0
	}

	for _, tc := range []struct {
		magic [8]byte
		kind  string
	}{{hnswMapMagic, "HNSW"}, {sparseMapMagic, "sidecar"}} {
		if err := saveVectorMap(path, tc.magic, gen, next, keys, reverse, syncDir); err != nil {
			t.Fatal(err)
		}
		check(tc.magic, 1)
		g, n, loaded, idx, err := loadVectorMap(path, tc.magic, tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		if g != gen || n != next || len(loaded) != len(keys) || loaded[1] != "" || loaded[5] != "" || idx.Len() != 2 {
			t.Fatalf("round trip: %d %d %q", g, n, loaded)
		}
		for _, id := range []uint64{2, 4} {
			if got, ok := idx.GetString(keys[id]); !ok || got != id || loaded[id] != keys[id] {
				t.Fatalf("bad key for %d", id)
			}
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 1
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, _, _, err := loadVectorMap(path, tc.magic, tc.kind); err == nil {
			t.Fatal("accepted a damaged checksum")
		}
	}
	for _, magic := range [][8]byte{pgftsMapMagic, trgmMapMagic, rangeMapMagic} {
		if err := saveSidecarMapSlab(path, magic, gen, next, slab, dead, reverse, syncDir); err != nil {
			t.Fatal(err)
		}
		check(magic, 1)
	}
	entry := rangeIndexEntry{meta: rangeIndexMeta{Kind: "exclude"}, mapPath: path, nextDocID: next, docIDToKey: slab, docIDDead: dead, keyMap: reverse}
	entry.setDocPart(2, []byte("tenant"))
	if err := entry.saveMapLocked(gen, syncDir); err != nil {
		t.Fatal(err)
	}
	check(rangeMapMagic, 2)
}
