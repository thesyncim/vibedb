package durable

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/store"
)

func TestSnapshotTablesRetainsCatalogedEmptyNames(t *testing.T) {
	db := newTestDatabase(t, "materialized")
	collection, _ := db.Table("materialized")
	mustPut(t, collection, "k", `{"v":1}`)

	snapshot, err := SnapshotTables([]NamedTable{
		{Name: "unmaterialized"},
		{Name: "materialized", Table: collection},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if snapshot.Len() != 2 {
		t.Fatalf("Len = %d, want 2", snapshot.Len())
	}
	empty, ok := snapshot.Table("unmaterialized")
	if !ok || empty != nil {
		t.Fatalf("empty table = (%p,%v), want (nil,true)", empty, ok)
	}
	view, ok := snapshot.Table("materialized")
	if !ok || view == nil || view.Len() != 1 {
		t.Fatalf("materialized table = (%p,%v), want one row", view, ok)
	}
}

func TestSnapshotTablesRejectsAmbiguousCatalog(t *testing.T) {
	db := newTestDatabase(t, "docs")
	collection, _ := db.Table("docs")
	if _, err := SnapshotTables([]NamedTable{
		{Name: "docs", Table: collection},
		{Name: "docs", Table: collection},
	}); !errors.Is(err, ErrTableExists) {
		t.Fatalf("duplicate-name error = %v, want ErrTableExists", err)
	}
	if _, err := SnapshotTables([]NamedTable{
		{Name: "a", Table: collection},
		{Name: "b", Table: collection},
	}); err == nil {
		t.Fatal("one table published under two names")
	}
}

func TestSnapshotTablesUsesHandleOrderAcrossCatalogNames(t *testing.T) {
	db := newTestDatabase(t, "a", "b")
	a, _ := db.Table("a")
	b, _ := db.Table("b")

	left := []*Table{a, b}
	right := []*Table{b, a}
	sortTableSnapshotOrder(left)
	sortTableSnapshotOrder(right)
	if !slices.Equal(left, right) {
		t.Fatalf("conflicting catalog names produced different gate orders")
	}
}

func TestSnapshotTablesHoldsEveryPublicationGate(t *testing.T) {
	db := newTestDatabase(t, "a", "b")
	a, _ := db.Table("a")
	b, _ := db.Table("b")
	mustPut(t, a, "k", `{"v":1}`)
	mustPut(t, b, "k", `{"v":1}`)

	b.snapshotGate.Lock()
	done := make(chan error, 1)
	go func() {
		snapshot, err := SnapshotTables([]NamedTable{
			{Name: "b", Table: b},
			{Name: "a", Table: a},
		})
		if closeErr := snapshot.Close(); err == nil {
			err = closeErr
		}
		done <- err
	}()

	held := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		if a.snapshotGate.TryLock() {
			a.snapshotGate.Unlock()
			time.Sleep(200 * time.Microsecond)
			continue
		}
		held = true
		break
	}
	b.snapshotGate.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !held {
		t.Fatal("capture reached b without retaining a's publication gate")
	}
}

func TestSnapshotTablesSealsDeferredPrimaryBeforeCapture(t *testing.T) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.Append("k", []byte(`{"v":0}`)); err != nil {
		t.Fatal(err)
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "external-primary.vjc")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability:         DurabilityBufferedVisible,
		CheckpointStrength: CheckpointFilesystem,
	}
	if _, err := CreateFromPrimary(built, file, options); err != nil {
		t.Fatal(err)
	}
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	if _, err := collection.Put([]byte("k"), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if !collection.primaryUnifiedOverlay.hasPending() {
		t.Fatal("test did not establish a deferred class-5 row")
	}
	if len(collection.primaryPendingParents) != 0 {
		t.Fatal("class-5 row update unexpectedly entered the structural parent lane")
	}
	catalog, err := SnapshotTables([]NamedTable{{
		Name: "docs", Table: collection,
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	if len(collection.primaryPendingParents) != 0 {
		t.Fatal("external snapshot left structural primary parents unsealed")
	}
	if collection.primaryUnifiedOverlay.hasPending() {
		t.Fatal("external snapshot left the class-5 row overlay unfolded")
	}
	snapshot, ok := catalog.Table("docs")
	if !ok || snapshot == nil || snapshot.Len() != 1 {
		t.Fatalf("captured table = (%p, %t), want one-row snapshot", snapshot, ok)
	}
	point, found, err := snapshot.AppendRaw(nil, []byte("k"))
	if err != nil || !found {
		t.Fatalf("point read = (%q, %t, %v)", point, found, err)
	}
	var scanned []byte
	if _, err := snapshot.RangeRawBuffer(nil, func(key, value []byte) error {
		if string(key) == "k" {
			scanned = append(scanned[:0], value...)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if string(point) != `{"v":1}` || string(scanned) != string(point) {
		t.Fatalf("captured point/scan = (%s, %s), want v1 agreement", point, scanned)
	}
	if _, err := collection.Put([]byte("k"), []byte(`{"v":2}`)); err != nil {
		t.Fatal(err)
	}
	point, found, err = snapshot.AppendRaw(point[:0], []byte("k"))
	if err != nil || !found || string(point) != `{"v":1}` {
		t.Fatalf("old captured point after v2 = (%s, %t, %v)", point, found, err)
	}
}
