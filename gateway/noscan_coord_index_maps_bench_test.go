package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/sequence"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func BenchmarkClusterSequencesAdoptLookupForget(b *testing.B) {
	names := make([]string, 32)
	states := make([]sequence.State, 32)
	for i := range 32 {
		names[i] = fmt.Sprintf("seq_%02d", i)
		states[i] = sequence.State{
			ID:        uint64(i + 1),
			DataType:  "BIGINT",
			Increment: 1,
			MinValue:  1,
			MaxValue:  1 << 60,
			Start:     1,
			Cache:     1,
		}
	}
	b.Run("InitAdopt32", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			cs := newClusterSequences(nil)
			for j := range 32 {
				cs.adopt(names[j], states[j])
			}
		}
	})
	b.Run("AdoptForgetCycle", func(b *testing.B) {
		cs := newClusterSequences(nil)
		for j := range 32 {
			cs.adopt(names[j], states[j])
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			j := i & 31
			cs.forget(names[j])
			cs.adopt(names[j], states[j])
		}
	})
}

func BenchmarkReferencedKeysInitAndLookup(b *testing.B) {
	fk := &clusterForeignKey{Child: "child", ChildColumns: []string{"parent_id"}}
	tuples := make([][]distribution.Scalar, 64)
	keys := make([]string, 64)
	for i := range tuples {
		tuples[i] = []distribution.Scalar{distribution.NewString(fmt.Sprintf("pk_%04d", i))}
		k, err := canonicalScalarTupleKey(tuples[i])
		if err != nil {
			b.Fatal(err)
		}
		keys[i] = k
	}
	b.Run("Init64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rk, err := newReferencedKeys(fk, tuples)
			if err != nil || rk == nil {
				b.Fatalf("rk=%v err=%v", rk, err)
			}
		}
	})
	b.Run("Lookup64", func(b *testing.B) {
		rk, err := newReferencedKeys(fk, tuples)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		hits := 0
		for i := 0; i < b.N; i++ {
			if rk.set.HasString(keys[i&63]) {
				hits++
			}
		}
		if hits == 0 {
			b.Fatal("expected hits")
		}
	})
}

func BenchmarkScanSQLCacheLookup(b *testing.B) {
	store := &ReplicatedShardParticipantStore{}
	tables := make([]string, 16)
	for i := range tables {
		tables[i] = fmt.Sprintf("tbl_%02d", i)
		store.cachedScanSQL(tables[i], []string{"id"})
	}
	pk := []string{"id"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if q := store.cachedScanSQL(tables[i&15], pk); len(q) == 0 {
			b.Fatal("empty sql")
		}
	}
}

func BenchmarkCoordinatorLiveColumns(b *testing.B) {
	sel, err := sqlast.Parse("SELECT a.id, a.name, b.status FROM a JOIN b ON a.k = b.k WHERE a.tenant = 'acme' AND b.region = 'us'")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		live := coordinatorLiveColumns(sel)
		if len(live) != 2 {
			b.Fatalf("len(live)=%d", len(live))
		}
	}
}

func BenchmarkBuildPlannerIndexes(b *testing.B) {
	spec := distribution.DistributionSpec{
		Name:  "dist_orders",
		Arity: 1,
	}
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{spec},
		Placements: []distribution.TablePlacement{
			{Table: "orders", Distribution: spec.Name, Columns: []string{"/id"}},
			{Table: "items", Distribution: spec.Name, Columns: []string{"/order_id"}},
		},
	}
	planner := []plannerTable{
		{placement: 1},
		{placement: 0},
	}
	descs := make([]IndexDescriptor, 16)
	for i := range descs {
		tbl := "orders"
		if i%2 == 1 {
			tbl = "items"
		}
		descs[i] = IndexDescriptor{
			IndexID:     uint64(i + 1),
			Incarnation: 1,
			Table:       tbl,
			Name:        fmt.Sprintf("idx_%02d", i),
			Paths:       []string{fmt.Sprintf("/c%02d", i)},
			Flags:       IndexLocal | IndexOrdered,
			Lifecycle:   IndexReady,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		build, err := buildPlannerIndexes(config, planner, descs)
		if err != nil || len(build.indexes) != 16 {
			b.Fatalf("err=%v len=%d", err, len(build.indexes))
		}
	}
}
