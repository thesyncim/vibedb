//go:build !race

package documents

import (
	"path/filepath"
	"testing"
)

func TestUpdateClosureReentrancyZeroAlloc(t *testing.T) {
	db := &Database{}
	// Warm the pooled goroutineID buffer once.
	id, err := db.enterUpdateClosure()
	if err != nil {
		t.Fatal(err)
	}
	db.leaveUpdateClosure(id)

	allocs := testing.AllocsPerRun(200, func() {
		gid, enterErr := db.enterUpdateClosure()
		if enterErr != nil {
			panic(enterErr)
		}
		db.leaveUpdateClosure(gid)
	})
	if allocs != 0 {
		t.Fatalf("enterUpdateClosure+leaveUpdateClosure allocated %.2f times, want 0", allocs)
	}
}

func TestDatabaseViewZeroAlloc(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile Durability
		colls   []string
	}{
		{name: "Memory", profile: Memory, colls: []string{"users"}},
		{name: "Buffered", profile: Buffered, colls: []string{"users"}},
		{name: "BufferedMultiCollection", profile: Buffered, colls: []string{"users", "orders", "events", "audit"}},
		{name: "Durable", profile: Durable, colls: []string{"users"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := ""
			if tc.profile != Memory {
				path = filepath.Join(t.TempDir(), "view.vdb")
			}
			db, err := Open(path, WithDurability(tc.profile))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, name := range tc.colls {
				if _, err := db.Collection(name).Put("k1", []byte(`{"name":"Ada"}`)); err != nil {
					t.Fatal(err)
				}
			}

			dst := make([]byte, 0, 128)
			target := tc.colls[len(tc.colls)-1]
			// Warm pooled Tx, DatabaseSnapshot, and state cache.
			for range 2 {
				if err := db.View(func(tx *Tx) error {
					out, ok, err := tx.Collection(target).Append(dst[:0], "k1")
					if err != nil || !ok || len(out) == 0 {
						t.Fatalf("warm View: ok=%v len=%d err=%v", ok, len(out), err)
					}
					dst = out
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}

			allocs := testing.AllocsPerRun(100, func() {
				if err := db.View(func(tx *Tx) error {
					out, ok, err := tx.Collection(target).Append(dst[:0], "k1")
					if err != nil || !ok || len(out) == 0 {
						panic("View Append failed")
					}
					dst = out
					return nil
				}); err != nil {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("Database.View (%s) allocated %.2f times, want 0", tc.name, allocs)
			}
		})
	}
}

func TestDatabaseUpdateReadOnlyZeroAlloc(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile Durability
	}{
		{name: "Memory", profile: Memory},
		{name: "Buffered", profile: Buffered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := ""
			if tc.profile != Memory {
				path = filepath.Join(t.TempDir(), "update-ro.vdb")
			}
			db, err := Open(path, WithDurability(tc.profile))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Collection("users").Put("k1", []byte(`{"name":"Ada"}`)); err != nil {
				t.Fatal(err)
			}

			dst := make([]byte, 0, 128)
			for range 2 {
				if err := db.Update(func(tx *Tx) error {
					out, ok, err := tx.Collection("users").Append(dst[:0], "k1")
					if err != nil || !ok || len(out) == 0 {
						t.Fatalf("warm ReadOnly Update: ok=%v err=%v", ok, err)
					}
					dst = out
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}

			allocs := testing.AllocsPerRun(100, func() {
				if err := db.Update(func(tx *Tx) error {
					out, ok, err := tx.Collection("users").Append(dst[:0], "k1")
					if err != nil || !ok || len(out) == 0 {
						panic("ReadOnly Update Append failed")
					}
					dst = out
					return nil
				}); err != nil {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("Database.Update read-only (%s) allocated %.2f times, want 0", tc.name, allocs)
			}
		})
	}
}

func TestDatabaseUpdateBufferedPutZeroAlloc(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "update-put.vdb"), WithDurability(Buffered))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	doc := []byte(`{"name":"Ada","status":"active"}`)
	// Keep an anchor row so delete+restore never empties the leaf.
	if _, err := db.Collection("users").Put("anchor", doc); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("users").Put("k1", doc); err != nil {
		t.Fatal(err)
	}

	dst := make([]byte, 0, 128)
	// Warm once so pooled Tx, canonical buffer, and packed lane are resident.
	for range 2 {
		if err := db.Update(func(tx *Tx) error {
			c := tx.Collection("users")
			created, err := c.Put("k1", doc)
			if err != nil || created {
				t.Fatalf("warm Put: created=%v err=%v", created, err)
			}
			out, ok, err := c.Append(dst[:0], "k1")
			if err != nil || !ok || len(out) == 0 {
				t.Fatalf("warm read-your-write Append: ok=%v err=%v", ok, err)
			}
			dst = out
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	putAllocs := testing.AllocsPerRun(100, func() {
		if err := db.Update(func(tx *Tx) error {
			c := tx.Collection("users")
			created, err := c.Put("k1", doc)
			if err != nil || created {
				panic("Update Put failed")
			}
			out, ok, err := c.Append(dst[:0], "k1")
			if err != nil || !ok || len(out) == 0 {
				panic("Update read-your-write failed")
			}
			dst = out
			return nil
		}); err != nil {
			panic(err)
		}
	})
	if putAllocs != 0 {
		t.Fatalf("Database.Update Buffered Put+Append allocated %.2f times, want 0", putAllocs)
	}

	// Verify Delete + Put restore in separate transactions also allocates 0 times.
	delRestoreAllocs := testing.AllocsPerRun(50, func() {
		if err := db.Update(func(tx *Tx) error {
			deleted, err := tx.Collection("users").Delete("k1")
			if err != nil || !deleted {
				panic("Update Delete failed")
			}
			return nil
		}); err != nil {
			panic(err)
		}
		if err := db.Update(func(tx *Tx) error {
			created, err := tx.Collection("users").Put("k1", doc)
			if err != nil || !created {
				panic("Update restore Put failed")
			}
			return nil
		}); err != nil {
			panic(err)
		}
	})
	if delRestoreAllocs != 0 {
		t.Fatalf("Database.Update Buffered Delete+Put allocated %.2f times, want 0", delRestoreAllocs)
	}
}

func TestDatabaseUpdateConcurrentClockRecordZeroAlloc(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "clock-record.vdb"), WithDurability(Buffered))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	doc := []byte(`{"name":"Ada"}`)
	if _, err := db.Collection("users").Put("anchor", doc); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("users").Put("k1", doc); err != nil {
		t.Fatal(err)
	}

	// Hold an active concurrent transaction so every commit exercises
	// recordPublishedStates and ExternalHistory.RecordUniqueAt.
	observer, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Rollback()

	// Warm once so users ExternalHistory and its k1 key entry exist.
	for range 2 {
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.Collection("users").Put("k1", doc)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}

	allocs := testing.AllocsPerRun(50, func() {
		if err := db.Update(func(tx *Tx) error {
			_, err := tx.Collection("users").Put("k1", doc)
			return err
		}); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Database.Update with concurrent observer allocated %.2f times, want 0", allocs)
	}
}
