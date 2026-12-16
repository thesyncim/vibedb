package durable

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func testDurableStoreSchema(t testing.TB) *store.Schema {
	t.Helper()
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaObject,
		Fields: []store.SchemaField{
			{
				Path: "/profile/name", Types: store.SchemaString,
				Required: true,
			},
			{Path: "/tags/0", Types: store.SchemaString},
			{
				Path:  "/profile/age",
				Types: store.SchemaInteger | store.SchemaNull,
			},
			{Path: "/id", Types: store.SchemaInteger, Required: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return schema
}

func TestFileStoreSchemaMutationAndRecovery(t *testing.T) {
	schema := testDurableStoreSchema(t)
	options := testFileStoreOptions()
	options.Table.Schema = schema
	file, err := os.CreateTemp(t.TempDir(), "file-fs-schema-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	document := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	if _, err := fs.Put([]byte("key"), document); err != nil {
		t.Fatal(err)
	}
	generation := fs.Generation()
	sizeBefore, err := file.Seek(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Put(
		[]byte("key"), []byte(`{"id":1,"profile":{}}`),
	); !errors.Is(err, store.ErrSchemaViolation) {
		t.Fatalf("table invalid replacement = %v", err)
	}
	sizeAfter, err := file.Seek(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if fs.Generation() != generation || sizeAfter != sizeBefore {
		t.Fatalf(
			"rejected table write changed generation/file = %d/%d, want %d/%d",
			fs.Generation(), sizeAfter, generation, sizeBefore,
		)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := reopened.AppendRaw(nil, []byte("key")); err != nil ||
		!ok || !bytes.Equal(got, document) {
		t.Fatalf("reopened document = (%q,%v,%v)", got, ok, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	otherSchema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaArray,
	})
	if err != nil {
		t.Fatal(err)
	}
	wrong := options
	wrong.Table.Schema = otherSchema
	if opened, err := Open(file, wrong); err == nil {
		_ = opened.Close()
		t.Fatal("Open accepted a mismatched schema")
	}
}

func TestSyncReplacementSnapshotAndFold(t *testing.T) {
	opts := testFileStoreOptions()
	opts.Table.Schema = testDurableStoreSchema(t)
	opts.MaxSnapshotGenerationLag = 2
	file, err := os.CreateTemp(t.TempDir(), "sync-cut-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	c, err := Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	key := []byte("key")
	old := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	next := []byte(`{"id":1,"profile":{"name":"Lin"}}`)
	if created, err := c.Put(key, old); err != nil || !created {
		t.Fatalf("create: %t %v", created, err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	base := c.Generation()
	for i, doc := range [][]byte{next, old, next} {
		if created, err := c.Put(key, doc); err != nil || created {
			t.Fatalf("update %d: %t %v", i, created, err)
		}
		if got, ok, err := c.AppendRaw(nil, key); err != nil || !ok || !bytes.Equal(got, doc) {
			t.Fatalf("live %d: %q %v", i, got, err)
		}
		if got, ok, err := snap.AppendRaw(nil, key); err != nil || !ok || !bytes.Equal(got, old) {
			t.Fatalf("snapshot %d: %q %v", i, got, err)
		}
		if c.Generation() != base+uint64(i+1) || c.Len() != 1 || c.SnapshotLagExceeded() != (i == 2) {
			t.Fatalf("publication %d: %+v", i, c.StateMetrics())
		}
	}
	if !c.packedLogicalCutPending() {
		t.Fatal("expected journaled replacements above the physical root")
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if c.SnapshotLagExceeded() {
		t.Fatal("lag after snapshot release")
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if c.Generation() != base+3 || c.packedLogicalCutPending() {
		t.Fatalf("fold: %+v", c.StateMetrics())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if o := c.primaryUnifiedOverlay; o != nil && o.block != nil {
		t.Fatal("write buffer mapping still live after close")
	}
	c, err = Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got, ok, err := c.AppendRaw(nil, key); err != nil || !ok || !bytes.Equal(got, next) {
		t.Fatalf("reopened %q %v", got, err)
	}
}
