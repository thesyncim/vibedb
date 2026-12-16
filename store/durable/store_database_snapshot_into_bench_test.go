package durable

import (
	"fmt"
	"testing"
)

func BenchmarkSnapshotTablesInto(b *testing.B) {
	for _, count := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("collections=%d", count), func(b *testing.B) {
			names := make([]string, count)
			for i := range names {
				names[i] = fmt.Sprintf("c%03d", i)
			}
			db := newTestDatabase(b, names...)
			catalog := make([]NamedTable, count)
			for i := range names {
				collection, _ := db.Table(names[i])
				catalog[count-1-i] = NamedTable{
					Name: names[i], Table: collection,
				}
			}

			var dst DatabaseSnapshot
			if err := SnapshotTablesInto(&dst, catalog); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := SnapshotTablesInto(&dst, catalog); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if err := dst.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func BenchmarkSnapshotTablesAllocating(b *testing.B) {
	db := newTestDatabase(b, "a", "b", "c")
	catalog := make([]NamedTable, 0, 3)
	for _, name := range []string{"c", "a", "b"} {
		collection, _ := db.Table(name)
		catalog = append(catalog, NamedTable{Name: name, Table: collection})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		snapshot, err := SnapshotTables(catalog)
		if err != nil {
			b.Fatal(err)
		}
		if err := snapshot.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
