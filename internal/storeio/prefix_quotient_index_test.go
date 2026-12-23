package storeio

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
)

func makeTenantKeys(n int) []PrefixQuotientEntry {
	entries := make([]PrefixQuotientEntry, n)
	for i := range n {
		tenant := i / 64
		org := (i / 16) % 4
		entries[i] = PrefixQuotientEntry{
			Key:   fmt.Appendf(nil, "tenant:%06d|region:us-east-1|org:%02d|account:primary|seq:%08d", tenant, org, i),
			RowID: uint64(i*3 + 1),
		}
	}
	return entries
}

func makeURLKeys(n int) []PrefixQuotientEntry {
	entries := make([]PrefixQuotientEntry, n)
	for i := range n {
		group := i / 128
		entries[i] = PrefixQuotientEntry{
			Key:   fmt.Appendf(nil, "https://storage.example.internal/v2/namespaces/analytics/clusters/prod-%02d/objects/item-%07d.parquet", group, i),
			RowID: uint64(i*7 + 5),
		}
	}
	return entries
}

func makeUUIDKeys(n int) []PrefixQuotientEntry {
	entries := make([]PrefixQuotientEntry, n)
	for i := range n {
		// Time-ordered UUIDv7-like strings sharing timestamp + version prefix.
		bucket := i / 256
		entries[i] = PrefixQuotientEntry{
			Key:   fmt.Appendf(nil, "0193f4a0-%04x-7000-8000-%012x", bucket, uint64(i)*0x12345&0xffffffffffff),
			RowID: uint64(i + 100),
		}
	}
	slices.SortFunc(entries, func(a, b PrefixQuotientEntry) int {
		return bytes.Compare(a.Key, b.Key)
	})
	return entries
}

func TestPrefixQuotientParityAndCompressionReport(t *testing.T) {
	const n = 2048
	datasets := []struct {
		name    string
		entries []PrefixQuotientEntry
		prefix  []byte
	}{
		{"tenant_composite", makeTenantKeys(n), []byte("tenant:000005|")},
		{"urls", makeURLKeys(n), []byte("https://storage.example.internal/v2/namespaces/analytics/clusters/prod-03/")},
		{"uuidv7", makeUUIDKeys(n), []byte("0193f4a0-0002-7000-")},
	}

	for _, ds := range datasets {
		t.Run(ds.name, func(t *testing.T) {
			rawBytes := 0
			for _, e := range ds.entries {
				rawBytes += len(e.Key) + 8
			}
			encoded, err := BuildPrefixQuotientIndexInto(nil, ds.entries, PrefixQuotientOptions{})
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			var v PrefixQuotientView
			if err := OpenPrefixQuotientIndexInto(encoded, &v); err != nil {
				t.Fatalf("open: %v", err)
			}
			ratio := float64(rawBytes) / float64(len(encoded))
			t.Logf("%s: raw=%d B, vpkq=%d B (%.2f B/entry, %.2fx smaller)",
				ds.name, rawBytes, len(encoded), v.BytesPerEntry(), ratio)
			if v.Count() != n || v.LiveCount() != n || v.DeletedCount() != 0 {
				t.Fatalf("counts mismatch: count=%d live=%d del=%d", v.Count(), v.LiveCount(), v.DeletedCount())
			}

			var scratch [256]byte
			for i, e := range ds.entries {
				rid, idx, ok, err := v.GetInto(e.Key, scratch[:0])
				if err != nil || !ok || rid != e.RowID || idx != uint32(i) {
					t.Fatalf("GetInto(%q) got=(%d,%d,%v,%v) want=(%d,%d,true,nil)", e.Key, rid, idx, ok, err, e.RowID, i)
				}
			}
			// Miss probes (below min, between keys, above max).
			for _, miss := range [][]byte{
				[]byte(""),
				append(append([]byte(nil), ds.entries[n/2].Key...), 'z'),
				[]byte("zzzzzzzzzz"),
			} {
				if _, _, ok, err := v.GetInto(miss, scratch[:0]); err != nil || ok {
					t.Fatalf("expected miss for %q, got ok=%v err=%v", miss, ok, err)
				}
			}

			// Prefix scan parity.
			wantPrefix := 0
			for _, e := range ds.entries {
				if bytes.HasPrefix(e.Key, ds.prefix) {
					wantPrefix++
				}
			}
			gotPrefix, err := v.PrefixScanInto(ds.prefix, scratch[:0], func(key []byte, rowID uint64, entryIdx uint32) bool {
				if !bytes.HasPrefix(key, ds.prefix) || !bytes.Equal(key, ds.entries[entryIdx].Key) || rowID != ds.entries[entryIdx].RowID {
					t.Fatalf("prefix scan mismatch at %d: %q", entryIdx, key)
				}
				return true
			})
			if err != nil || gotPrefix != wantPrefix || gotPrefix == 0 {
				t.Fatalf("prefix scan got=%d want=%d err=%v", gotPrefix, wantPrefix, err)
			}

			// Range scan parity.
			lo, hi := ds.entries[100].Key, ds.entries[250].Key
			pos := 100
			gotRange, err := v.RangeScanInto(lo, hi, scratch[:0], func(key []byte, rowID uint64, entryIdx uint32) bool {
				if !bytes.Equal(key, ds.entries[pos].Key) || rowID != ds.entries[pos].RowID || entryIdx != uint32(pos) {
					t.Fatalf("range scan mismatch at pos=%d got idx=%d", pos, entryIdx)
				}
				pos++
				return true
			})
			if err != nil || gotRange != 151 {
				t.Fatalf("range scan got=%d want=151 err=%v", gotRange, err)
			}
		})
	}
}

func TestPrefixQuotientInlineTombstones(t *testing.T) {
	entries := makeTenantKeys(512)
	// Delete a contiguous run (exercises ChunkRun) plus scattered IDs (ChunkArray).
	initialDel := []uint32{5, 100, 101, 102, 103, 104, 105, 300}
	raw, err := BuildPrefixQuotientIndexInto(nil, entries, PrefixQuotientOptions{
		RestartInterval: 32,
		DeletedEntryIDs: initialDel,
	})
	if err != nil {
		t.Fatal(err)
	}
	var v PrefixQuotientView
	if err := OpenPrefixQuotientIndexInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	if v.DeletedCount() != len(initialDel) || v.LiveCount() != 512-len(initialDel) {
		t.Fatalf("counts mismatch: del=%d live=%d", v.DeletedCount(), v.LiveCount())
	}

	// Merge additional tombstones synchronously without re-compressing keys.
	extraDel := []uint32{102, 200, 511} // 102 is duplicate; must deduplicate cleanly
	raw2, err := v.ApplyTombstonesInto(nil, extraDel)
	if err != nil {
		t.Fatal(err)
	}
	if err := OpenPrefixQuotientIndexInto(raw2, &v); err != nil {
		t.Fatal(err)
	}
	wantDel := map[uint32]bool{5: true, 100: true, 101: true, 102: true, 103: true, 104: true, 105: true, 200: true, 300: true, 511: true}
	if v.DeletedCount() != len(wantDel) || v.LiveCount() != 512-len(wantDel) {
		t.Fatalf("merged counts mismatch: del=%d live=%d", v.DeletedCount(), v.LiveCount())
	}

	var scratch [128]byte
	for i, e := range entries {
		_, _, ok, err := v.GetInto(e.Key, scratch[:0])
		if err != nil {
			t.Fatal(err)
		}
		if ok == wantDel[uint32(i)] {
			t.Fatalf("entry %d tombstone visibility wrong: ok=%v deleted=%v", i, ok, wantDel[uint32(i)])
		}
	}
	seen := 0
	n, err := v.RangeScanInto(nil, nil, scratch[:0], func(key []byte, rowID uint64, entryIdx uint32) bool {
		if wantDel[entryIdx] {
			t.Fatalf("range scan emitted deleted entry %d", entryIdx)
		}
		seen++
		return true
	})
	if err != nil || n != 512-len(wantDel) || seen != n {
		t.Fatalf("range scan live count=%d seen=%d want=%d err=%v", n, seen, 512-len(wantDel), err)
	}
}

func TestPrefixQuotientFailClosedValidation(t *testing.T) {
	entries := makeTenantKeys(64)
	raw, err := BuildPrefixQuotientIndexInto(nil, entries, PrefixQuotientOptions{
		DeletedEntryIDs: []uint32{1, 10, 63},
	})
	if err != nil {
		t.Fatal(err)
	}
	var v PrefixQuotientView
	for _, bad := range [][]byte{nil, raw[:10], raw[:len(raw)-1], append(append([]byte(nil), raw...), 0)} {
		if err := OpenPrefixQuotientIndexInto(bad, &v); err == nil {
			t.Fatalf("expected error for len=%d", len(bad))
		}
	}
	crcBad := append([]byte(nil), raw...)
	crcBad[len(crcBad)-1] ^= 0xFF
	if err := OpenPrefixQuotientIndexInto(crcBad, &v); err == nil {
		t.Fatal("expected CRC error")
	}
	resign := func(buf []byte) {
		crc := PageChecksum(buf[:len(buf)-vpkqCRCLen])
		buf[len(buf)-4] = byte(crc)
		buf[len(buf)-3] = byte(crc >> 8)
		buf[len(buf)-2] = byte(crc >> 16)
		buf[len(buf)-1] = byte(crc >> 24)
	}
	// Reserved byte non-zero.
	rsvBad := append([]byte(nil), raw...)
	rsvBad[5] = 1
	resign(rsvBad)
	if err := OpenPrefixQuotientIndexInto(rsvBad, &v); err == nil {
		t.Fatal("expected reserved byte error")
	}
	// Mismatched deletedCount.
	delBad := append([]byte(nil), raw...)
	delBad[32] = 99
	resign(delBad)
	if err := OpenPrefixQuotientIndexInto(delBad, &v); err == nil {
		t.Fatal("expected deletedCount error")
	}
	// Out-of-bounds tombstone at build time.
	if _, err := BuildPrefixQuotientIndexInto(nil, entries, PrefixQuotientOptions{DeletedEntryIDs: []uint32{64}}); err == nil {
		t.Fatal("expected ErrPrefixQuotientTombstone")
	}
	// Unsorted/duplicate keys.
	if _, err := BuildPrefixQuotientIndexInto(nil, []PrefixQuotientEntry{{Key: []byte("b")}, {Key: []byte("a")}}, PrefixQuotientOptions{}); err == nil {
		t.Fatal("expected ErrPrefixQuotientUnsorted")
	}
	if _, err := BuildPrefixQuotientIndexInto(nil, []PrefixQuotientEntry{{Key: []byte("a")}, {Key: []byte("a")}}, PrefixQuotientOptions{}); err == nil {
		t.Fatal("expected duplicate ErrPrefixQuotientUnsorted")
	}
	// Empty index round-trip.
	empty, err := BuildPrefixQuotientIndexInto(nil, nil, PrefixQuotientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := OpenPrefixQuotientIndexInto(empty, &v); err != nil {
		t.Fatal(err)
	}
	if v.Count() != 0 || v.LiveCount() != 0 {
		t.Fatal("empty index must have zero count")
	}
}

func TestPrefixQuotientWarmZeroAllocs(t *testing.T) {
	entries := makeTenantKeys(1024)
	raw, err := BuildPrefixQuotientIndexInto(nil, entries, PrefixQuotientOptions{
		DeletedEntryIDs: []uint32{3, 4, 5, 100, 500},
	})
	if err != nil {
		t.Fatal(err)
	}
	var v PrefixQuotientView
	if err := OpenPrefixQuotientIndexInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	var scratch [256]byte
	target := entries[512].Key
	miss := []byte("tenant:000008|region:us-east-1|org:00|account:primary|seq:99999999")
	prefix := []byte("tenant:000005|")
	check := func(name string, fn func()) {
		t.Helper()
		if a := testing.AllocsPerRun(200, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("OpenPrefixQuotientIndexInto", func() {
		if err := OpenPrefixQuotientIndexInto(raw, &v); err != nil {
			t.Fatal(err)
		}
	})
	check("GetInto_hit", func() {
		_, _, ok, err := v.GetInto(target, scratch[:0])
		if err != nil || !ok {
			t.Fatal("expected hit")
		}
	})
	check("GetInto_miss", func() {
		_, _, ok, err := v.GetInto(miss, scratch[:0])
		if err != nil || ok {
			t.Fatal("expected miss")
		}
	})
	check("PrefixScanInto", func() {
		_, err := v.PrefixScanInto(prefix, scratch[:0], func([]byte, uint64, uint32) bool { return true })
		if err != nil {
			t.Fatal(err)
		}
	})
}

func BenchmarkPrefixQuotientIndex(b *testing.B) {
	const n = 4096
	for _, ds := range []struct {
		name    string
		entries []PrefixQuotientEntry
		prefix  []byte
	}{
		{"tenant_composite", makeTenantKeys(n), []byte("tenant:000010|")},
		{"urls", makeURLKeys(n), []byte("https://storage.example.internal/v2/namespaces/analytics/clusters/prod-05/")},
		{"uuidv7", makeUUIDKeys(n), []byte("0193f4a0-0004-7000-")},
	} {
		raw, err := BuildPrefixQuotientIndexInto(nil, ds.entries, PrefixQuotientOptions{})
		if err != nil {
			b.Fatal(err)
		}
		var v PrefixQuotientView
		if err := OpenPrefixQuotientIndexInto(raw, &v); err != nil {
			b.Fatal(err)
		}
		var scratch [256]byte
		miss := append(append([]byte(nil), ds.entries[n/2].Key...), 'z')
		b.Run(ds.name+"/get_hit", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				_, _, _, _ = v.GetInto(ds.entries[i%n].Key, scratch[:0])
			}
		})
		b.Run(ds.name+"/get_miss", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _, _, _ = v.GetInto(miss, scratch[:0])
			}
		})
		b.Run(ds.name+"/prefix_scan", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = v.PrefixScanInto(ds.prefix, scratch[:0], func([]byte, uint64, uint32) bool { return true })
			}
		})
	}
}
