package gateway

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestCatalogLoadedObjectsPutDeleteAndIndex(t *testing.T) {
	var loaded catalogLoadedObjects
	// Delete on empty table is a no-op and stays lazy.
	loaded.delete("missing")
	if len(loaded.entries) != 0 {
		t.Fatalf("expected empty entries, got %d", len(loaded.entries))
	}

	digests := make([][sha256.Size]byte, 80)
	for i := range digests {
		name := fmt.Sprintf("obj_%02d", i)
		digests[i] = sha256.Sum256([]byte(name))
		loaded.put(name, digests[i])
	}
	if len(loaded.entries) != 80 {
		t.Fatalf("len=%d, want 80", len(loaded.entries))
	}
	// Overwrite keeps length stable and updates digest in place.
	updated := sha256.Sum256([]byte("updated"))
	loaded.put("obj_10", updated)
	if len(loaded.entries) != 80 {
		t.Fatalf("overwrite changed len to %d", len(loaded.entries))
	}
	// Swap-remove deletes from middle and keeps index consistent for moved entry.
	loaded.delete("obj_00")
	loaded.delete("obj_10")
	loaded.delete("obj_79")
	loaded.delete("obj_00") // duplicate delete is safe
	if len(loaded.entries) != 77 {
		t.Fatalf("len after delete=%d, want 77", len(loaded.entries))
	}
	var idx bytemap.Table[uint32]
	indexLoadedObjects(&idx, loaded.entries)
	if _, ok := idx.GetString("obj_00"); ok {
		t.Fatal("deleted obj_00 still indexed")
	}
	if _, ok := idx.GetString("obj_10"); ok {
		t.Fatal("deleted obj_10 still indexed")
	}
	if _, ok := idx.GetString("obj_79"); ok {
		t.Fatal("deleted obj_79 still indexed")
	}
	for i := range 80 {
		if i == 0 || i == 10 || i == 79 {
			continue
		}
		name := fmt.Sprintf("obj_%02d", i)
		pos, ok := idx.GetString(name)
		if !ok || loaded.entries[pos].digest != digests[i] {
			t.Fatalf("entry %s mismatch: ok=%v", name, ok)
		}
	}
}

func TestReplicatedPreImagesPutGetOverwrite(t *testing.T) {
	var nilMap *replicatedPreImages
	if _, ok := nilMap.get([]byte("k")); ok {
		t.Fatal("nil get returned ok")
	}
	if _, ok := nilMap.getString("k"); ok {
		t.Fatal("nil getString returned ok")
	}

	var pre replicatedPreImages
	pre.reserve(4)
	k1 := []byte("orders\x00\x00id1")
	k2 := []byte("orders\x00\x00id2")
	pre.put(k1, replicatedPreImage{found: true, value: []byte("v1")})
	pre.put(k2, replicatedPreImage{found: false})
	// Mutating caller key buffer must not affect stored key.
	k1Copy := append([]byte(nil), k1...)
	k1[len(k1)-1] = 'X'

	if got, ok := pre.get(k1Copy); !ok || !got.found || string(got.value) != "v1" {
		t.Fatalf("get k1 = %+v %v", got, ok)
	}
	if got, ok := pre.getString(string(k2)); !ok || got.found {
		t.Fatalf("getString k2 = %+v %v", got, ok)
	}
	// Overwrite existing entry.
	pre.put(k1Copy, replicatedPreImage{found: true, value: []byte("v2")})
	if len(pre.values) != 2 {
		t.Fatalf("len(values)=%d, want 2", len(pre.values))
	}
	if got, ok := pre.get(k1Copy); !ok || string(got.value) != "v2" {
		t.Fatalf("overwritten k1 = %+v %v", got, ok)
	}
}

func TestCollectDistributedWritePhysicalTablesDedup(t *testing.T) {
	stmt, err := sqlast.ParseStatement("INSERT INTO orders SELECT id FROM orders WHERE id IN (SELECT order_id FROM items)")
	if err != nil {
		t.Fatal(err)
	}
	got := collectDistributedWritePhysicalTables(stmt)
	want := []string{"orders", "items"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
