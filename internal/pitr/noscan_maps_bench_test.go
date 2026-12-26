package pitr

import (
	"context"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestMemoryStoreSlotReuseAndAppendList(t *testing.T) {
	ctx := context.Background()
	var store MemoryStore // zero-value lazy initialization

	const n = 32
	for i := range n {
		k := fmt.Sprintf("blobs/sha256/%02x", i)
		if err := store.Put(ctx, k, []byte{byte(i)}); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	for i := range n / 2 {
		k := fmt.Sprintf("blobs/sha256/%02x", i)
		if err := store.Delete(ctx, k); err != nil {
			t.Fatalf("delete %s: %v", k, err)
		}
	}
	// Re-inserting should recycle freed slots instead of growing objs unboundedly.
	for i := range n / 2 {
		k := fmt.Sprintf("wal/%020d-%020d-%020d.wal", i+1, i+1, i+1)
		if err := store.Put(ctx, k, []byte{byte(i + 100)}); err != nil {
			t.Fatalf("re-put %s: %v", k, err)
		}
	}
	if len(store.objs) != n {
		t.Fatalf("expected objs len %d after slot reuse, got %d", n, len(store.objs))
	}

	// Verify overwrite updates value in place without growing objs.
	overKey := fmt.Sprintf("blobs/sha256/%02x", n-1)
	if err := store.Put(ctx, overKey, []byte("updated")); err != nil {
		t.Fatalf("overwrite %s: %v", overKey, err)
	}
	if len(store.objs) != n {
		t.Fatalf("expected objs len %d after overwrite, got %d", n, len(store.objs))
	}
	got, err := store.Get(ctx, overKey)
	if err != nil || string(got) != "updated" {
		t.Fatalf("get overwritten = %q, %v; want %q", got, err, "updated")
	}

	// Verify AppendList reuses caller buffer and keeps sorted order.
	buf := make([]ObjectInfo, 0, n)
	buf, err = store.AppendList(ctx, prefixWAL, buf)
	if err != nil {
		t.Fatalf("AppendList wal: %v", err)
	}
	if len(buf) != n/2 {
		t.Fatalf("AppendList wal len = %d, want %d", len(buf), n/2)
	}
	for i := 1; i < len(buf); i++ {
		if buf[i-1].Key >= buf[i].Key {
			t.Fatalf("AppendList not strictly sorted at %d: %q >= %q", i, buf[i-1].Key, buf[i].Key)
		}
	}
	prevLen := len(buf)
	buf, err = store.AppendList(ctx, prefixBlobs, buf)
	if err != nil {
		t.Fatalf("AppendList blobs: %v", err)
	}
	if len(buf) != prevLen+n/2 {
		t.Fatalf("AppendList combined len = %d, want %d", len(buf), prevLen+n/2)
	}
}

func TestManifestIndexAndDuplicateValidation(t *testing.T) {
	manifests := make([]loadedManifest, 4)
	for i := range manifests {
		id := fmt.Sprintf("b-%d", i)
		manifests[i] = loadedManifest{
			key: fmt.Sprintf("backups/%020d-%s.json", uint64(i+1), id),
			manifest: &BaseBackupManifest{
				Version:           manifestFormatVersion,
				BackupID:          id,
				BaseLSN:           uint64(i + 1),
				TimestampUnixNano: int64(100 + i),
			},
		}
	}
	idx := buildManifestIndex(manifests)
	for i := range manifests {
		id := fmt.Sprintf("b-%d", i)
		pos, ok := idx.getPos(id)
		if !ok || pos != i {
			t.Fatalf("getPos(%q) = (%d, %v), want (%d, true)", id, pos, ok, i)
		}
		m, ok := idx.get(id)
		if !ok || m.BackupID != id {
			t.Fatalf("get(%q) = (%v, %v)", id, m, ok)
		}
	}
	if _, ok := idx.get("missing"); ok {
		t.Fatalf("expected missing backup lookup to return false")
	}

	dupDigest := sha256Hex([]byte("x"))
	dup := &BaseBackupManifest{
		Version:  manifestFormatVersion,
		BackupID: "dup",
		BaseLSN:  1,
		Artifacts: []BackupArtifact{
			{Path: "a", SHA256: dupDigest, SizeBytes: 1},
			{Path: "a", SHA256: dupDigest, SizeBytes: 1},
		},
	}
	if err := validateManifest(dup); err == nil {
		t.Fatalf("expected duplicate artifact path to fail validateManifest")
	}
}

func BenchmarkPITRStringMaps(b *testing.B) {
	const count = 256
	keys := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("blobs/sha256/%064x", i)
	}
	ctx := context.Background()
	payload := []byte("benchmark-payload")

	b.Run("bytemap_set_dedup", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var s bytemap.Set
			s.Reserve(count)
			for _, k := range keys {
				s.AddString(k)
			}
			for _, k := range keys {
				if !s.HasString(k) {
					b.Fatal("missing key")
				}
			}
		}
	})
	b.Run("gomap_set_dedup", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s := make(map[string]struct{}, count)
			for _, k := range keys {
				s[k] = struct{}{}
			}
			for _, k := range keys {
				if _, ok := s[k]; !ok {
					b.Fatal("missing key")
				}
			}
		}
	})
	b.Run("memory_store_head_list", func(b *testing.B) {
		store := NewMemoryStore()
		for _, k := range keys {
			if err := store.Put(ctx, k, payload); err != nil {
				b.Fatal(err)
			}
		}
		buf := make([]ObjectInfo, 0, count)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			for _, k := range keys {
				if _, err := store.Head(ctx, k); err != nil {
					b.Fatal(err)
				}
			}
			var err error
			buf, err = store.AppendList(ctx, prefixBlobs, buf[:0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
