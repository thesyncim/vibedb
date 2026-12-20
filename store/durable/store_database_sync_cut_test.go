package durable

import (
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

const cutDocA = `{"id":1,"profile":{"name":"Ada"}}`
const cutDocB = `{"id":2,"profile":{"name":"Lin"}}`

func syncCutPair(t testing.TB, indexes ...store.IndexDefinition) (*Database, string, Options) {
	t.Helper()
	dir := t.TempDir()
	opts := txnTestOptions()
	opts.Indexes = indexes
	opts.Table.Schema = testDurableStoreSchema(t)
	db, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if log := detachDatabaseTxnLog(db); log != nil {
			_ = log.Close()
		}
		_ = db.Close()
	})
	for _, name := range []string{"a", "b"} {
		c, err := db.CreateTable(name, opts)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Put([]byte("k"), []byte(cutDocA)); err != nil {
			t.Fatal(err)
		}
	}
	return db, dir, opts
}

func TestSyncCutTxnCrash(t *testing.T) {
	db, dir, opts := syncCutPair(t)
	a, _ := db.Table("a")
	b, _ := db.Table("b")
	left, right := a.state.Load(), b.state.Load()
	ga, gb := a.Generation(), b.Generation()
	mustTxnUpdate2(t, db, "k", cutDocB, "k", cutDocB)
	mustTxnUpdate2(t, db, "new", cutDocA, "new", cutDocA)
	if a.Generation() != ga+2 || b.Generation() != gb+2 || a.Len() != 2 || b.Len() != 2 {
		t.Fatal(a.Generation(), b.Generation(), a.Len(), b.Len())
	}
	if a.state.Load() != left || b.state.Load() != right {
		t.Error("conditional writes replaced physical roots")
	}
	copyDir := t.TempDir()
	if err := os.CopyFS(copyDir, os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	tables, _ := openTransactionCatalogForTest(t, copyDir, opts, "a", "b")
	for _, table := range tables {
		for key, want := range map[string]string{"k": cutDocB, "new": cutDocA} {
			if got, ok := collectionDoc(t, table, key); !ok || got != want {
				t.Fatal(key, got, ok)
			}
		}
	}
}

func BenchmarkSyncCutTxn(b *testing.B) {
	db, _, _ := syncCutPair(b)
	a, _ := db.Table("a")
	z, _ := db.Table("b")
	log, err := ensureDatabaseTxnLog(db)
	if err != nil {
		b.Fatal(err)
	}
	members := []NamedTable{{Name: "a", Table: a}, {Name: "b", Table: z}}
	key, value := []byte("k"), []byte(cutDocB)
	var sent bool
	next := func(string) ([]byte, []byte, bool, bool) { sent = !sent; return key, value, false, sent }
	run := func() {
		if err := ApplyTableWrites(log, members, defaultTxnLimits(), next); err != nil {
			b.Fatal(err)
		}
	}
	for range 4 {
		run()
	}
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestSyncCutTxnUnwind(t *testing.T) {
	db, _, _ := syncCutPair(t)
	a, _ := db.Table("a")
	b, _ := db.Table("b")
	ga, gb := a.Generation(), b.Generation()
	prev := databaseTxnAfterStageHook
	defer func() { databaseTxnAfterStageHook = prev }()
	databaseTxnAfterStageHook = func(i int, _ string) error {
		if i == 1 {
			return os.ErrInvalid
		}
		return nil
	}
	err := db.Update(func(batch *DatabaseBatch) error {
		for _, name := range []string{"a", "b"} {
			wb, e := batch.Table(name)
			if e != nil {
				return e
			}
			if e = wb.Put([]byte("k"), []byte(cutDocB)); e != nil {
				return e
			}
		}
		return nil
	})
	if err != os.ErrInvalid || a.Generation() != ga || b.Generation() != gb {
		t.Fatal(err, a.Generation(), b.Generation())
	}
	databaseTxnAfterStageHook = prev
	for _, c := range []*Table{a, b} {
		if got, ok := collectionDoc(t, c, "k"); !ok || got != cutDocA {
			t.Fatal(got, ok)
		}
	}
	mustTxnUpdate2(t, db, "k", cutDocB, "k", cutDocB)
}

func TestSyncCutTxnExactPhysicalFallback(t *testing.T) {
	db, _, _ := syncCutPair(t, store.IndexDefinition{Name: "name", Paths: []string{"/profile/name"}})
	mustTxnUpdate2(t, db, "k", cutDocB, "k", cutDocB)
	// A majority-insert batch above 32 keys bypasses overlay planning.
	err := db.Update(func(batch *DatabaseBatch) error {
		for _, name := range []string{"a", "b"} {
			wb, e := batch.Table(name)
			if e != nil {
				return e
			}
			for i := range 36 {
				if e = wb.Put([]byte(fmt.Sprintf("bulk-%02d", i)), []byte(cutDocA)); e != nil {
					return e
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		c, _ := db.Table(name)
		if c.Len() != 37 {
			t.Fatal(name, c.Len())
		}
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		if keys := primaryExactSnapshotKeys(t, snap, "name", primaryExactTestNeedle(t, `"Lin"`)); !slices.Equal(keys, []string{"k"}) {
			t.Fatal(name, keys)
		}
		if keys := primaryExactSnapshotKeys(t, snap, "name", primaryExactTestNeedle(t, `"Ada"`)); len(keys) != 36 {
			t.Fatal(name, keys)
		}
	}
}
