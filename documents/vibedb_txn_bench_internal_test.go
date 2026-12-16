package documents

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func openBenchDB(b *testing.B, profile Durability) *Database {
	b.Helper()
	path := ""
	if profile != Memory {
		path = filepath.Join(b.TempDir(), "bench.vdb")
	}
	db, err := Open(path, WithDurability(profile))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	c := db.Collection("users")
	if _, err := c.Put("k1", []byte(`{"name":"Ada","status":"active"}`)); err != nil {
		b.Fatal(err)
	}
	if _, err := c.Put("k2", []byte(`{"name":"Grace","status":"active"}`)); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkDatabaseViewZeroAlloc(b *testing.B) {
	for _, tc := range []struct {
		name    string
		profile Durability
	}{
		{name: "Memory", profile: Memory},
		{name: "Buffered", profile: Buffered},
		{name: "Durable", profile: Durable},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db := openBenchDB(b, tc.profile)
			dst := make([]byte, 0, 128)
			// Warm once.
			if err := db.View(func(tx *Tx) error {
				out, ok, err := tx.Collection("users").Append(dst[:0], "k1")
				if err != nil || !ok || len(out) == 0 {
					b.Fatalf("warm View: ok=%v len=%d err=%v", ok, len(out), err)
				}
				dst = out
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := db.View(func(tx *Tx) error {
					out, ok, err := tx.Collection("users").Append(dst[:0], "k1")
					if err != nil || !ok {
						return err
					}
					dst = out
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDatabaseUpdateZeroAlloc(b *testing.B) {
	doc := []byte(`{"name":"Ada","status":"active"}`)
	for _, tc := range []struct {
		name    string
		profile Durability
	}{
		{name: "Memory", profile: Memory},
		{name: "Buffered", profile: Buffered},
	} {
		b.Run(tc.name+"/Put", func(b *testing.B) {
			db := openBenchDB(b, tc.profile)
			// Warm once.
			if err := db.Update(func(tx *Tx) error {
				_, err := tx.Collection("users").Put("k1", doc)
				return err
			}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := db.Update(func(tx *Tx) error {
					_, err := tx.Collection("users").Put("k1", doc)
					return err
				}); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(tc.name+"/ReadOnlyUpdate", func(b *testing.B) {
			db := openBenchDB(b, tc.profile)
			dst := make([]byte, 0, 128)
			if err := db.Update(func(tx *Tx) error {
				out, ok, err := tx.Collection("users").Append(dst[:0], "k1")
				if err != nil || !ok {
					b.Fatalf("warm ReadOnlyUpdate: ok=%v err=%v", ok, err)
				}
				dst = out
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := db.Update(func(tx *Tx) error {
					out, ok, err := tx.Collection("users").Append(dst[:0], "k1")
					if err != nil || !ok {
						return err
					}
					dst = out
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUpdateClosureReentrancyTable(b *testing.B) {
	b.Run("Sequential", func(b *testing.B) {
		db := &Database{}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id, err := db.enterUpdateClosure()
			if err != nil {
				b.Fatal(err)
			}
			db.leaveUpdateClosure(id)
		}
	})
	b.Run("Parallel", func(b *testing.B) {
		db := &Database{}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				id, err := db.enterUpdateClosure()
				if err != nil {
					b.Fatal(err)
				}
				db.leaveUpdateClosure(id)
			}
		})
	})
}

func BenchmarkCollectionQueryPaths(b *testing.B) {
	compiled := query.Select(query.Path("name")).Where(query.Cmp("status", query.Eq, "active"))
	for _, tc := range []struct {
		name    string
		profile Durability
	}{
		{name: "Memory", profile: Memory},
		{name: "Buffered", profile: Buffered},
	} {
		b.Run(tc.name+"/SessionRun", func(b *testing.B) {
			db := openBenchDB(b, tc.profile)
			sess := db.Collection("users").NewSession()
			defer sess.Release()
			if res, err := sess.Run(compiled); err != nil || res.RowCount != 2 {
				b.Fatalf("warm Session.Run: err=%v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := sess.Run(compiled)
				if err != nil || res.RowCount != 2 {
					b.Fatalf("Session.Run: err=%v", err)
				}
			}
		})
		b.Run(tc.name+"/CollectionRun", func(b *testing.B) {
			db := openBenchDB(b, tc.profile)
			coll := db.Collection("users")
			res, err := coll.Run(compiled)
			if err != nil || res.RowCount != 2 {
				b.Fatalf("warm Collection.Run: err=%v", err)
			}
			res.Release()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := coll.Run(compiled)
				if err != nil || res.RowCount != 2 {
					b.Fatalf("Collection.Run: err=%v", err)
				}
				res.Release()
			}
		})
	}
}
