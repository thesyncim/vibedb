package gateway

import (
	"crypto/sha256"
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func BenchmarkVirtualPGCatalogDeps(b *testing.B) {
	sel, err := sqlast.Parse(`
		WITH c1 AS (SELECT relname FROM pg_catalog.pg_class),
		     c2 AS (SELECT nspname FROM pg_catalog.pg_namespace)
		SELECT c1.relname, c2.nspname
		FROM c1
		JOIN c2 ON c1.relname = c2.nspname
		JOIN pg_catalog.pg_attribute a ON a.attname = c1.relname
	`)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		deps, ok := virtualPGCatalogDeps(sel)
		if !ok || len(deps) != 3 {
			b.Fatalf("ok=%v len=%d", ok, len(deps))
		}
	}
}

func BenchmarkFilterGlobalIndexShadowProfiles(b *testing.B) {
	profiles := make([]ReplicatedTableProfile, 32)
	for i := range profiles {
		profiles[i] = ReplicatedTableProfile{Table: fmt.Sprintf("tbl_%02d", i)}
	}
	snap := &Snapshot{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := filterGlobalIndexShadowProfiles(snap, profiles)
		if len(out) != len(profiles) {
			b.Fatalf("len=%d", len(out))
		}
	}
}

func BenchmarkCollectDistributedWritePhysicalTables(b *testing.B) {
	singleStmt, err := sqlast.ParseStatement("INSERT INTO orders (id) VALUES (1)")
	if err != nil {
		b.Fatal(err)
	}
	multiStmt, err := sqlast.ParseStatement("INSERT INTO orders SELECT id FROM users WHERE id IN (SELECT user_id FROM memberships)")
	if err != nil {
		b.Fatal(err)
	}
	b.Run("SingleTable", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tables := collectDistributedWritePhysicalTables(singleStmt)
			if len(tables) != 1 {
				b.Fatalf("len=%d", len(tables))
			}
		}
	})
	b.Run("MultiTable", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tables := collectDistributedWritePhysicalTables(multiStmt)
			if len(tables) != 3 {
				b.Fatalf("len=%d", len(tables))
			}
		}
	})
}

func BenchmarkCatalogObjectFollowerRecord(b *testing.B) {
	names := make([]string, 32)
	digests := make([][sha256.Size]byte, 32)
	for i := range names {
		names[i] = fmt.Sprintf("view_%02d", i)
		digests[i] = sha256.Sum256([]byte(names[i]))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var f catalogObjectFollower
		for j := range names {
			f.record(catalogObjectView, names[j], digests[j], true)
		}
		for j := range names {
			f.record(catalogObjectView, names[j], digests[j], false)
		}
	}
}
