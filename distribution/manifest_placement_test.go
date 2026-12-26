package distribution

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"testing"
)

func makeTestShards(n int) []Shard {
	shards := make([]Shard, n)
	step := uint64(0)
	if n > 1 {
		step = (^uint64(0)) / uint64(n)
	}
	for i := 0; i < n; i++ {
		var start, end uint64
		if i > 0 {
			start = step * uint64(i)
		}
		endMax := i == n-1
		if !endMax {
			end = step * uint64(i+1)
		}
		var sb, eb [KeyspaceWidth]byte
		binary.BigEndian.PutUint64(sb[:], start)
		binary.BigEndian.PutUint64(eb[:], end)
		shards[i] = Shard{
			ID:                   ShardID(fmt.Sprintf("s%d", i)),
			AllocationGeneration: ShardAllocationGeneration(i + 1),
			Range: KeyRange{
				Start: sb,
				End:   KeyspaceEnd{Point: eb, Max: endMax},
			},
			Leaders: []EndpointID{"n1"},
		}
	}
	return shards
}

func TestManifestPlacementSOTAParityAndZeroAllocs(t *testing.T) {
	// Small (<=16) and large (>16) manifests.
	for _, n := range []int{4, 24} {
		shards := makeTestShards(n)
		m, err := NewManifest("dist", 1, shards)
		if err != nil {
			t.Fatalf("NewManifest(%d) failed: %v", n, err)
		}
		if m.ShardCount() != n {
			t.Fatalf("ShardCount = %d, want %d", m.ShardCount(), n)
		}
		// Duplicate shard ID rejected.
		dupID := append([]Shard(nil), shards...)
		dupID[n-1].ID = dupID[0].ID
		if _, err := NewManifest("dist", 1, dupID); err == nil {
			t.Fatalf("NewManifest(%d) accepted duplicate shard ID", n)
		}
		// Duplicate generation rejected.
		dupGen := append([]Shard(nil), shards...)
		dupGen[n-1].AllocationGeneration = dupGen[0].AllocationGeneration
		if _, err := NewManifest("dist", 1, dupGen); err == nil {
			t.Fatalf("NewManifest(%d) accepted duplicate generation", n)
		}
	}

	// ClusterConfig.Validate zero-alloc gate on small config (4 dists, 4 manifests, 4 placements, 2 affinity groups).
	var cfg ClusterConfig
	for i := 0; i < 4; i++ {
		name := DistributionName(fmt.Sprintf("d%d", i))
		m, err := NewManifest(name, 1, makeTestShards(2))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Distributions = append(cfg.Distributions, DistributionSpec{Name: name, Arity: 2})
		cfg.Manifests = append(cfg.Manifests, m)
		cfg.Placements = append(cfg.Placements, TablePlacement{
			Table:         fmt.Sprintf("t%d", i),
			Distribution:  name,
			Columns:       []string{"/tenant", "/id"},
			TenantPath:    "/tenant",
			AffinityGroup: fmt.Sprintf("ag%d", i),
		})
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("cfg.Validate failed: %v", err)
	}
	// Duplicate column rejected.
	badCol := cfg
	badCol.Placements = append([]TablePlacement(nil), cfg.Placements...)
	badCol.Placements[0].Columns = []string{"/tenant", "/tenant"}
	if err := badCol.Validate(); err == nil {
		t.Fatal("Validate accepted duplicate column")
	}
	// Affinity mismatch rejected.
	badAff := cfg
	badAff.Placements = append([]TablePlacement(nil), cfg.Placements...)
	badAff.Placements[2].AffinityGroup = "ag0"
	if err := badAff.Validate(); err == nil {
		t.Fatal("Validate accepted mismatched affinity group")
	}

	// DocumentPointProgram digest parity against reference sha256.New().
	cols := []string{"/tenant", "/id"}
	prog, err := CompileDocumentPointProgram(cols, DefaultVirtualBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	_, _ = h.Write(documentPointProgramDomain)
	var fixed [8]byte
	binary.LittleEndian.PutUint32(fixed[0:4], uint32(NativeMapperVersion))
	fixed[4], fixed[5] = DefaultVirtualBucketBits, byte(len(cols))
	_, _ = h.Write(fixed[:])
	for _, c := range cols {
		binary.LittleEndian.PutUint64(fixed[:], uint64(len(c)))
		_, _ = h.Write(fixed[:])
		_, _ = h.Write([]byte(c))
	}
	var want [sha256.Size]byte
	h.Sum(want[:0])
	if prog.Digest() != want {
		t.Fatalf("DocumentPointProgram.Digest mismatch")
	}

	if allocs := testing.AllocsPerRun(100, func() { _ = cfg.Validate() }); allocs != 0 {
		t.Fatalf("zero-alloc gate cfg.Validate failed: %.2f allocs/run", allocs)
	}
}

func BenchmarkManifestAndPlacement(b *testing.B) {
	shards4 := makeTestShards(4)
	var cfg ClusterConfig
	for i := 0; i < 4; i++ {
		name := DistributionName(fmt.Sprintf("d%d", i))
		m, err := NewManifest(name, 1, makeTestShards(2))
		if err != nil {
			b.Fatal(err)
		}
		cfg.Distributions = append(cfg.Distributions, DistributionSpec{Name: name, Arity: 2})
		cfg.Manifests = append(cfg.Manifests, m)
		cfg.Placements = append(cfg.Placements, TablePlacement{
			Table:         fmt.Sprintf("t%d", i),
			Distribution:  name,
			Columns:       []string{"/tenant", "/id"},
			TenantPath:    "/tenant",
			AffinityGroup: fmt.Sprintf("ag%d", i),
		})
	}
	cols := []string{"/tenant", "/id"}

	b.Run("new_manifest_4", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = NewManifest("dist", 1, shards4)
		}
	})
	b.Run("validate_config_4", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = cfg.Validate()
		}
	})
	b.Run("new_doc_point_program", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = CompileDocumentPointProgram(cols, DefaultVirtualBucketBits)
		}
	})
}

func TestClusterConfigValidateLargeTables(t *testing.T) {
	const n = 20 // exceeds smallLimit (16) and inlineAffinity (8)
	var cfg ClusterConfig
	for i := 0; i < n; i++ {
		name := DistributionName(fmt.Sprintf("d%02d", i))
		m, err := NewManifest(name, 1, makeTestShards(2))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Distributions = append(cfg.Distributions, DistributionSpec{Name: name, Arity: 2})
		cfg.Manifests = append(cfg.Manifests, m)
		cfg.Placements = append(cfg.Placements, TablePlacement{
			Table:         fmt.Sprintf("t%02d", i),
			Distribution:  name,
			Columns:       []string{"/tenant", "/id"},
			TenantPath:    "/tenant",
			AffinityGroup: fmt.Sprintf("ag%02d", i), // 20 > inlineAffinity (8)
		})
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("large cfg.Validate failed: %v", err)
	}
	// Duplicate distribution rejected.
	badDist := cfg
	badDist.Distributions = append([]DistributionSpec(nil), cfg.Distributions...)
	badDist.Distributions[n-1] = badDist.Distributions[0]
	if err := badDist.Validate(); err == nil {
		t.Fatal("Validate accepted duplicate distribution in large config")
	}
	// Duplicate manifest rejected.
	badMan := cfg
	badMan.Manifests = append([]*Manifest(nil), cfg.Manifests...)
	badMan.Manifests[n-1] = badMan.Manifests[0]
	if err := badMan.Validate(); err == nil {
		t.Fatal("Validate accepted duplicate manifest in large config")
	}
	// Duplicate table rejected.
	badTbl := cfg
	badTbl.Placements = append([]TablePlacement(nil), cfg.Placements...)
	badTbl.Placements[n-1].Table = badTbl.Placements[0].Table
	if err := badTbl.Validate(); err == nil {
		t.Fatal("Validate accepted duplicate table in large config")
	}
	// Inconsistent affinity group across spilled bytemap rejected.
	badAff := cfg
	badAff.Placements = append([]TablePlacement(nil), cfg.Placements...)
	badAff.Placements[12].AffinityGroup = badAff.Placements[0].AffinityGroup
	if err := badAff.Validate(); err == nil {
		t.Fatal("Validate accepted mismatched affinity group in large config")
	}
}
