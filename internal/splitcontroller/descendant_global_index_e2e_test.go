package splitcontroller

import (
	"bytes"
	"crypto/sha256"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

func TestControllerRepeatedDescendantSplitsEndToEnd(t *testing.T) {
	dist := distribution.DistributionName("orders")
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	mid1 := distribution.KeyspacePoint{0x80}
	mid2 := distribution.KeyspacePoint{0x40}
	mid3 := distribution.KeyspacePoint{0xc0}

	grandL1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandL2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}
	grandR1Range := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Point: mid3}}
	grandR2Range := distribution.KeyRange{Start: mid3, End: distribution.KeyspaceEnd{Max: true}}

	rootManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-root", AllocationGeneration: 1, Epoch: 1,
		Range: fullRange, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	initialCatalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{
				Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
			}},
			Placements: []distribution.TablePlacement{{
				Table: "docs", Distribution: dist, Columns: []string{"/id"},
			}},
			Manifests: []*distribution.Manifest{rootManifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9001", "node-b": "127.0.0.1:9002",
			"node-c": "127.0.0.1:9003", "node-d": "127.0.0.1:9004",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	catalogAuth := &e2eCatalogAuthority{current: initialCatalog}

	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}

	root := newE2EShard(t, dist, "shard-root", 1, 1, 1, 1, fullRange, 1, nil)
	oracle := make(map[string][]byte)
	nextDoc := 1

	seedInto := func(s *e2eShard, r distribution.KeyRange, prefix string, count int) {
		var muts []replication.Mutation
		for i := 0; i < count; i++ {
			k, v, n := e2eDocInRange(t, prog, r, prefix, nextDoc)
			nextDoc = n
			muts = append(muts, replication.Mutation{Kind: replication.MutationPut, Key: []byte(k), Value: v})
			oracle[k] = v
		}
		s.applyUserBatches(t, replication.RelationMutationBatch{Relation: 1, Mutations: muts})
	}

	// Seed rows across all 4 eventual grandchildren.
	seedInto(root, grandL1Range, "gl1-init", 5)
	seedInto(root, grandL2Range, "gl2-init", 5)
	seedInto(root, grandR1Range, "gr1-init", 5)
	seedInto(root, grandR2Range, "gr2-init", 5)

	// ---- SPLIT 1: root [0, Max) -> left [0, mid1) [retained], right [mid1, Max) [non-retained] ----
	right := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-right", 2, "node-b", 2, mid1, nil, nil,
		func() {
			// Concurrent writes during backfill/catchup spanning both left and right!
			seedInto(root, grandL1Range, "gl1-tail1", 2)
			seedInto(root, grandL2Range, "gl2-tail1", 2)
			seedInto(root, grandR1Range, "gr1-tail1", 2)
			seedInto(root, grandR2Range, "gr2-tail1", 2)
		},
		func() {
			// Concurrent post-publication write in retained left range during prune!
			seedInto(root, grandL1Range, "gl1-prune1", 2)
		},
		true, true, false, nil,
	)

	// Capture post-Split-1 catalog for independent non-retained child split (epoch 2 -> 3).
	rightCatalogAuth := &e2eCatalogAuthority{current: catalogAuth.current}

	// Verify Split 1 ownership & exact oracle equality.
	verifyShardsAgainstOracle(t, prog, oracle, []*e2eShard{root, right}, []distribution.KeyRange{
		{End: distribution.KeyspaceEnd{Point: mid1}},
		{Start: mid1, End: distribution.KeyspaceEnd{Max: true}},
	})

	// ---- SPLIT 2 (RETAINED CHILD): left [0, mid1) -> grandL1 [0, mid2) + grandL2 [mid2, mid1) (epoch 2 -> 3) ----
	grandL2 := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-gl2", 3, "node-c", 3, mid2, nil, nil,
		func() {
			seedInto(root, grandL1Range, "gl1-tail2", 2)
			seedInto(root, grandL2Range, "gl2-tail2", 2)
		},
		func() {
			seedInto(root, grandL1Range, "gl1-prune2", 2)
		},
		true, true, true, nil, // Exercise mid-reclaim crash/reopen on Split 2!
	)

	// ---- SPLIT 3 (NON-RETAINED CHILD): right [mid1, Max) -> grandR1 [mid1, mid3) + grandR2 [mid3, Max) (epoch 2 -> 3) ----
	grandR2 := runFullControllerSplit(
		t, rightCatalogAuth, right, dist, "shard-gr2", 4, "node-d", 4, mid3, nil, nil,
		func() {
			seedInto(right, grandR1Range, "gr1-tail3", 2)
			seedInto(right, grandR2Range, "gr2-tail3", 2)
		},
		func() {
			seedInto(right, grandR1Range, "gr1-prune3", 2)
		},
		true, true, false, nil,
	)

	// Verify ALL FOUR grandchildren against oracle: zero data loss, zero duplicates, exact boundaries!
	verifyShardsAgainstOracle(t, prog, oracle,
		[]*e2eShard{root, grandL2, right, grandR2},
		[]distribution.KeyRange{grandL1Range, grandL2Range, grandR1Range, grandR2Range},
	)
}

func verifyShardsAgainstOracle(
	t testing.TB,
	prog *distribution.DocumentPointProgram,
	oracle map[string][]byte,
	shards []*e2eShard,
	expectedRanges []distribution.KeyRange,
) {
	t.Helper()
	var ws distribution.DocumentPointWorkspace
	seen := make(map[string]int, len(oracle))
	for i, s := range shards {
		st := s.currentState(t)
		if st.Binding.OwnedRange != expectedRanges[i] {
			t.Fatalf("shard %d OwnedRange=%+v, want %+v", i, st.Binding.OwnedRange, expectedRanges[i])
		}
		rows := s.readAllRows(t, 0)
		for k, v := range rows {
			pt, err := prog.Point(v, &ws)
			if err != nil {
				t.Fatalf("shard %d key %q point: %v", i, k, err)
			}
			if !expectedRanges[i].Contains(pt) {
				t.Fatalf("shard %d key %q point %x outside owned range %+v", i, k, pt, expectedRanges[i])
			}
			want, ok := oracle[k]
			if !ok || !bytes.Equal(v, want) {
				t.Fatalf("shard %d key %q value mismatch: got=%q want=%q", i, k, v, want)
			}
			if prev, dup := seen[k]; dup {
				t.Fatalf("duplicate key %q present on both shard %d and shard %d", k, prev, i)
			}
			seen[k] = i
		}
	}
	if len(seen) != len(oracle) {
		var missing []string
		for k := range oracle {
			if _, ok := seen[k]; !ok {
				missing = append(missing, k)
			}
		}
		t.Fatalf("total rows across shards = %d, oracle = %d (missing: %v)", len(seen), len(oracle), missing)
	}
}

func TestControllerGlobalIndexSplitEndToEnd(t *testing.T) {
	dist := distribution.DistributionName("users")
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	mid1 := distribution.KeyspacePoint{0x80}
	mid2 := distribution.KeyspacePoint{0x40}
	mid3 := distribution.KeyspacePoint{0xc0}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid1}}
	rightRange := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Max: true}}
	grandL1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandL2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}
	grandR1Range := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Point: mid3}}
	grandR2Range := distribution.KeyRange{Start: mid3, End: distribution.KeyspaceEnd{Max: true}}

	rootManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-users-root", AllocationGeneration: 1, Epoch: 1,
		Range: fullRange, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	initialCatalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{
				Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
			}},
			Placements: []distribution.TablePlacement{{
				Table: "docs", Distribution: dist, Columns: []string{"/id"},
			}},
			Manifests: []*distribution.Manifest{rootManifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9101", "node-b": "127.0.0.1:9102",
			"node-c": "127.0.0.1:9103", "node-d": "127.0.0.1:9104",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	catalogAuth := &e2eCatalogAuthority{current: initialCatalog}

	idxProfile := replicatedstate.GlobalIndexProfile{
		IndexID: 101, Incarnation: 1, LocatorCount: 1, Unique: false,
		KeyEncoding:   replicatedstate.GlobalIndexKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    e2eBucketBits,
	}
	relLimits := clusterdriver.ReplicatedShardStoreLimits{
		MaxKeyBytes: 256, MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}
	indexRelations := []clusterdriver.ReplicatedShardRelationIdentity{
		{Relation: 1, Kind: clusterdriver.ReplicatedShardRelationJSON, Table: "docs", Storage: "docs", Limits: relLimits},
		{
			Relation: 2, Kind: clusterdriver.ReplicatedShardRelationGlobalIndex, Table: "docs", Storage: "docs_idx_email",
			Limits:  relLimits,
			IndexID: 101, Incarnation: 1, LocatorCount: 1, Unique: false,
			KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    e2eBucketBits,
		},
	}
	indexProfiles := []rangesplit.RelationProfile{
		{
			Relation: 1, Kind: replicatedstate.RelationJSON, Table: "docs",
		},
		{
			Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Table: "docs_idx_email",
			GlobalIndex: idxProfile,
		},
	}

	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	idxValidator := e2eGlobalIndexValidator{profile: idxProfile, owned: fullRange}

	root := newE2EShard(t, dist, "shard-users-root", 1, 1, 1, 1, fullRange, 1, &idxProfile)

	baseOracle := make(map[string][]byte)
	indexOracle := make(map[string][]byte)
	indexToBase := make(map[string]string)
	nextDoc := 1
	nextIdx := 1

	seedPair := func(s *e2eShard, baseRange, idxRange distribution.KeyRange, prefix string, count int) {
		var baseMuts, idxMuts []replication.Mutation
		for i := 0; i < count; i++ {
			id, doc, n := e2eDocInRange(t, prog, baseRange, prefix, nextDoc)
			nextDoc = n
			_, idxKey, idxVal, m := e2eGlobalIndexKeyInRange(t, idxProfile, idxRange, prefix, id, nextIdx)
			nextIdx = m
			baseMuts = append(baseMuts, replication.Mutation{Kind: replication.MutationPut, Key: []byte(id), Value: doc})
			idxMuts = append(idxMuts, replication.Mutation{Kind: replication.MutationPutAbsentOrEqual, Key: idxKey, Value: idxVal})
			baseOracle[id] = doc
			indexOracle[string(idxKey)] = idxVal
			indexToBase[string(idxKey)] = id
		}
		s.applyUserBatches(t,
			replication.RelationMutationBatch{Relation: 1, Mutations: baseMuts},
			replication.RelationMutationBatch{Relation: 2, Mutations: idxMuts},
		)
	}

	// Seed base + global-index rows across all ranges (including cross-range base/index pairs!).
	seedPair(root, grandL1Range, grandL1Range, "l1l1", 4)
	seedPair(root, grandL2Range, grandL2Range, "l2l2", 4)
	seedPair(root, rightRange, rightRange, "rr", 4)
	seedPair(root, grandL1Range, rightRange, "l1r", 3)
	seedPair(root, rightRange, grandL2Range, "rl2", 3)

	// ---- GLOBAL-INDEX SPLIT 1: root [0, Max) -> left [0, mid1) + right [mid1, Max) ----
	right := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-users-right", 2, "node-b", 2, mid1,
		indexRelations, indexProfiles,
		func() {
			// Concurrent base + global-index writes during backfill/catchup!
			seedPair(root, grandL1Range, grandL2Range, "tail-l1l2", 2)
			seedPair(root, rightRange, rightRange, "tail-rr", 2)
		},
		func() {
			// Concurrent post-publication base + global-index write in retained range during prune!
			seedPair(root, grandL1Range, grandL1Range, "prune-l1l1", 2)
		},
		true, true, false, nil,
	)

	// Capture post-Split-1 catalog for independent non-retained child split (epoch 2 -> 3).
	rightCatalogAuth := &e2eCatalogAuthority{current: catalogAuth.current}

	// Verify Split 1: base oracle, global-index oracle, AND exact index-to-base consistency!
	verifyGlobalIndexShards(t, prog, idxValidator, baseOracle, indexOracle, indexToBase,
		[]*e2eShard{root, right}, []distribution.KeyRange{leftRange, rightRange},
	)

	// ---- GLOBAL-INDEX SPLIT 2 (RETAINED CHILD): left [0, mid1) -> grandL1 [0, mid2) + grandL2 [mid2, mid1) ----
	grandL2 := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-users-gl2", 3, "node-c", 3, mid2,
		indexRelations, indexProfiles,
		func() {
			seedPair(root, grandL1Range, grandL2Range, "tail2-l1l2", 2)
			seedPair(root, grandL2Range, grandL1Range, "tail2-l2l1", 2)
		},
		func() {
			seedPair(root, grandL1Range, grandL1Range, "prune2-l1l1", 2)
		},
		true, true, true, nil,
	)

	// ---- GLOBAL-INDEX SPLIT 3 (NON-RETAINED CHILD): right [mid1, Max) -> grandR1 [mid1, mid3) + grandR2 [mid3, Max) ----
	grandR2 := runFullControllerSplit(
		t, rightCatalogAuth, right, dist, "shard-users-gr2", 4, "node-d", 4, mid3,
		indexRelations, indexProfiles,
		func() {
			seedPair(right, grandR1Range, grandR2Range, "tail3-r1r2", 2)
			seedPair(right, grandR2Range, grandR1Range, "tail3-r2r1", 2)
		},
		func() {
			seedPair(right, grandR1Range, grandR1Range, "prune3-r1r1", 2)
		},
		true, true, false, nil,
	)

	// Verify ALL FOUR global-index grandchildren against oracle + exact index-to-base consistency!
	verifyGlobalIndexShards(t, prog, idxValidator, baseOracle, indexOracle, indexToBase,
		[]*e2eShard{root, grandL2, right, grandR2},
		[]distribution.KeyRange{grandL1Range, grandL2Range, grandR1Range, grandR2Range},
	)
}

func verifyGlobalIndexShards(
	t testing.TB,
	prog *distribution.DocumentPointProgram,
	idxValidator e2eGlobalIndexValidator,
	baseOracle map[string][]byte,
	indexOracle map[string][]byte,
	indexToBase map[string]string,
	shards []*e2eShard,
	expectedRanges []distribution.KeyRange,
) {
	t.Helper()
	// 1. Verify Relation 1 (base table) ownership and exact oracle equality.
	verifyShardsAgainstOracle(t, prog, baseOracle, shards, expectedRanges)

	// 2. Verify Relation 2 (global index) ownership, exact oracle equality, and index-to-base consistency.
	allBase := make(map[string][]byte, len(baseOracle))
	for _, s := range shards {
		for k, v := range s.readAllRows(t, 0) {
			allBase[k] = v
		}
	}
	seenIdx := make(map[string]int, len(indexOracle))
	for i, s := range shards {
		idxRows := s.readAllRows(t, 1)
		for k, v := range idxRows {
			pt, ok := idxValidator.GlobalIndexPlacementPoint([]byte(k))
			if !ok {
				t.Fatalf("shard %d invalid global index key %x", i, k)
			}
			if !expectedRanges[i].Contains(pt) {
				t.Fatalf("shard %d global index key point %x outside owned range %+v", i, pt, expectedRanges[i])
			}
			want, ok := indexOracle[k]
			if !ok || !bytes.Equal(v, want) {
				t.Fatalf("shard %d global index key %x value mismatch", i, k)
			}
			if prev, dup := seenIdx[k]; dup {
				t.Fatalf("duplicate global index key %x on shards %d and %d", k, prev, i)
			}
			seenIdx[k] = i
			baseID := indexToBase[k]
			if _, exists := allBase[baseID]; !exists {
				t.Fatalf("global index key %x references missing base row %q", k, baseID)
			}
		}
	}
	if len(seenIdx) != len(indexOracle) {
		t.Fatalf("total global index rows = %d, oracle = %d (data loss!)", len(seenIdx), len(indexOracle))
	}
}

func TestControllerUniqueGlobalIndexSplitAndConcurrentRetire(t *testing.T) {
	dist := distribution.DistributionName("accounts")
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	mid1 := distribution.KeyspacePoint{0x80}
	mid2 := distribution.KeyspacePoint{0x40}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid1}}
	rightRange := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Max: true}}
	grandL1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandL2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}

	rootManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-acct-root", AllocationGeneration: 1, Epoch: 1,
		Range: fullRange, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	initialCatalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{
				Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
			}},
			Placements: []distribution.TablePlacement{{
				Table: "docs", Distribution: dist, Columns: []string{"/id"},
			}},
			Manifests: []*distribution.Manifest{rootManifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9201", "node-b": "127.0.0.1:9202", "node-c": "127.0.0.1:9203",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	catalogAuth := &e2eCatalogAuthority{current: initialCatalog}

	// Unique global index (Unique: true, LocatorCount: 1).
	idxProfile := replicatedstate.GlobalIndexProfile{
		IndexID: 202, Incarnation: 1, LocatorCount: 1, Unique: true,
		KeyEncoding:   replicatedstate.GlobalIndexKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    e2eBucketBits,
	}
	relLimits := clusterdriver.ReplicatedShardStoreLimits{
		MaxKeyBytes: 256, MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}
	indexRelations := []clusterdriver.ReplicatedShardRelationIdentity{
		{Relation: 1, Kind: clusterdriver.ReplicatedShardRelationJSON, Table: "docs", Storage: "docs", Limits: relLimits},
		{
			Relation: 2, Kind: clusterdriver.ReplicatedShardRelationGlobalIndex, Table: "docs", Storage: "docs_idx_email",
			Limits:  relLimits,
			IndexID: 202, Incarnation: 1, LocatorCount: 1, Unique: true,
			KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    e2eBucketBits,
		},
	}
	indexProfiles := []rangesplit.RelationProfile{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Table: "docs"},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Table: "docs_idx_email", GlobalIndex: idxProfile},
	}

	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	idxValidator := e2eGlobalIndexValidator{profile: idxProfile, owned: fullRange}
	root := newE2EShard(t, dist, "shard-acct-root", 1, 1, 1, 1, fullRange, 1, &idxProfile)

	baseOracle := make(map[string][]byte)
	indexOracle := make(map[string][]byte)
	indexToBase := make(map[string]string)
	nextDoc, nextIdx := 1, 1
	seedPair := func(s *e2eShard, baseRange, idxRange distribution.KeyRange, prefix string, count int) {
		var baseMuts, idxMuts []replication.Mutation
		for i := 0; i < count; i++ {
			id, doc, n := e2eDocInRange(t, prog, baseRange, prefix, nextDoc)
			nextDoc = n
			_, idxKey, idxVal, m := e2eGlobalIndexKeyInRange(t, idxProfile, idxRange, prefix, id, nextIdx)
			nextIdx = m
			baseMuts = append(baseMuts, replication.Mutation{Kind: replication.MutationPut, Key: []byte(id), Value: doc})
			idxMuts = append(idxMuts, replication.Mutation{Kind: replication.MutationPutAbsentOrEqual, Key: idxKey, Value: idxVal})
			baseOracle[id] = doc
			indexOracle[string(idxKey)] = idxVal
			indexToBase[string(idxKey)] = id
		}
		s.applyUserBatches(t,
			replication.RelationMutationBatch{Relation: 1, Mutations: baseMuts},
			replication.RelationMutationBatch{Relation: 2, Mutations: idxMuts},
		)
	}

	seedPair(root, grandL1Range, grandL1Range, "u-l1", 4)
	seedPair(root, grandL2Range, rightRange, "u-l2r", 4)
	seedPair(root, rightRange, grandL2Range, "u-rl2", 4)

	// Split 1 with unique global index.
	right := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-acct-right", 2, "node-b", 2, mid1,
		indexRelations, indexProfiles,
		func() { seedPair(root, grandL1Range, rightRange, "u-tail1", 2) },
		func() { seedPair(root, grandL1Range, grandL1Range, "u-prune1", 2) },
		true, true, false, nil,
	)
	verifyGlobalIndexShards(t, prog, idxValidator, baseOracle, indexOracle, indexToBase,
		[]*e2eShard{root, right}, []distribution.KeyRange{leftRange, rightRange},
	)

	// Now test TWO critical retirement edge cases directly on retained child (root)
	// before Split 2:
	// (1) Retained-child writes captured up to the replicated retirement.
	// (2) Crash specifically BETWEEN the retirement and the first
	//     ReclaimRetiredSplitCapture batch, followed by TerminalSplitOperationRetirer retry.
	ctx := t.Context()
	srcState := root.currentState(t)
	srcManifest, ok := catalogAuth.current.Manifest(dist)
	if !ok {
		t.Fatal("missing manifest")
	}
	srcManifestDigest, err := root.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	sourceIdent := autosplit.SourceIdentity{
		Distribution: dist, Shard: distribution.ShardID(srcState.Binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(srcState.Binding.AllocationGeneration),
		OwnershipEpoch:       distribution.OwnershipEpoch(srcState.Binding.OwnershipEpoch),
		RoutingVersion:       srcManifest.Version(),
		Range:                srcState.Binding.OwnedRange,
		BucketBits:           e2eBucketBits,
	}
	splitPlan, err := autosplit.PlanSplit(srcManifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: sourceIdent, WindowSequence: 1, Kind: autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{mid2}, BoundaryCount: 1,
			CandidateBin: 32, CurrentPressurePPM: 950_000,
			PredictedPressurePPM: 700_000, BenefitPPM: 250_000,
		},
		RetainChild: 0, NextRoutingVersion: srcManifest.Version() + 1,
		AllocationHighWater: 2,
		Destinations: []autosplit.Destination{{
			Shard: "shard-acct-gl2", AllocationGeneration: 3,
			Leaders: []distribution.EndpointID{"node-c"}, OwnershipEpoch: sourceIdent.OwnershipEpoch + 1,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(splitPlan, "docs", []string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err = partitioner.BindRelations(rangesplit.BundleProfile{
		SchemaGeneration: srcState.Binding.SchemaGeneration,
		SourceManifest:   srcManifestDigest,
		ChildManifests:   [][32]byte{srcManifestDigest, srcManifestDigest},
		Relations:        indexProfiles,
	})
	if err != nil {
		t.Fatal(err)
	}
	rightIdent, _ := splitPlan.ChildIdentity(1)
	walID := raftstore.Identity{
		ClusterID: testID(1), ClusterIncarnation: testID(2),
		Distribution: string(dist), Shard: "shard-acct-gl2",
		AllocationGeneration: 3, ShardIncarnation: testID(13), GroupID: testID(23),
		MemberID: 1, StoreID: testID(33),
	}
	authority := clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: uint64(rightIdent.OwnershipEpoch), SchemaGeneration: 1,
		RoutingVersion: uint64(splitPlan.Manifest().Version()), RouteGeneration: catalogAuth.current.Generation() + 1,
	}
	childSQLBinding, err := raftmember.BindingForNewWAL(walID, 1, authority)
	if err != nil {
		t.Fatal(err)
	}
	replicaRoot := filepath.Join(t.TempDir(), "replica-1")
	childSQL := clusterdriver.ReplicatedShardStoreIdentity{
		Binding: childSQLBinding, LogID: testID(53),
		UserTable: "docs", Relations: indexRelations,
		RelationManifestDigest: srcManifestDigest,
	}
	target := ChildTarget{
		Child: 1, Endpoint: "node-c", ReplicaSetVersion: 1,
		RelationManifestDigest: srcManifestDigest,
		WAL:                    walID, TopologyRecoveryEpoch: 1, Authority: authority,
		SQL: childSQL,
		Replicas: []ChildReplicaTarget{{
			Member: 1, Node: testID(23), StoreID: walID.StoreID, NodeIncarnation: 1,
			Endpoint: "node-c-peer", NativeEndpoint: "node-c", ControlEndpoint: "node-c-control",
			SnapshotAddress: "127.0.0.1:9203", WAL: walID, RuntimeRoot: replicaRoot,
			WALPath: filepath.Join(replicaRoot, "child.wal"), SQLPath: filepath.Join(replicaRoot, "child.vdb"),
			SQL: childSQL,
			Apply: clusterdriver.ReplicatedApplyIdentity{
				Storage: "apply-1", CaptureStorage: "capture-1",
				ValidationDigest: sha256.Sum256([]byte("e2e-apply-validation")),
				MaxSessions:      128, RetryWindow: 8,
				Placement: clusterdriver.ReplicatedPlacementProfile{ShardKeys: []string{"/id"}, Range: rightIdent.Range},
			},
			CertificateDigest: sha256.Sum256([]byte("e2e-cert")),
		}},
	}
	plan, err := NewPlan(catalogAuth.current, splitPlan, partitioner, []ChildTarget{target})
	if err != nil {
		t.Fatal(err)
	}
	srcStore, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), srcManifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcStore.Close() })
	srcActions, err := srcStore.NewLocalSourceActions(root.machine, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	// Activate capture through the log and seal source ownership (epoch 2 -> 3)
	// so capture is post-seal live. The previous split settled its topology
	// session; this one opens its own before observing the capture cut.
	root.bindOperation(plan.OperationID())
	if !root.topoOpened {
		root.topoEpoch = root.openSession(t, replication.CommandAuthorityTopology, root.topoTenant, root.topoClient)
		root.topoSeq = 1
		root.topoOpened = true
	}
	if _, err := srcActions.ExecuteActivateCapture(
		ctx, plan, root.currentState(t), root.servingState(t), &e2eCaptureProposer{t: t, shard: root},
	); err != nil {
		t.Fatal(err)
	}
	preSeal := root.currentState(t)
	rawSeal, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From:                      preSeal.Binding,
		ExpectedReplicaSetVersion: preSeal.ReplicaSetVersion,
		SourceMember:              1,
		TargetMember:              2,
		ToOwnershipEpoch:          uint64(rightIdent.OwnershipEpoch),
		ToRoutingVersion:          uint64(splitPlan.Manifest().Version()),
		ToRouteGeneration:         catalogAuth.current.Generation() + 1,
		ToOwnedRange:              grandL1Range,
	})
	if err != nil {
		t.Fatal(err)
	}
	sealProposer := &e2eSealProposer{t: t, shard: root}
	if err := sealProposer.ProposeOwnershipTransition(ctx, root.servingState(t).Fence(), rawSeal); err != nil {
		t.Fatal(err)
	}
	if root.machine.ActiveTransitionCapture() == nil {
		t.Fatal("expected finishable capture to remain attached after seal")
	}

	// Retained-child writes, then the retirement entry.
	var wg sync.WaitGroup
	stopWrites := make(chan struct{})
	writeErr := make(chan error, 1)
	var concMu sync.Mutex
	var concDocs []struct {
		id  string
		doc []byte
	}
	for i := 0; i < 16; i++ {
		id, doc, n := e2eDocInRange(t, prog, grandL1Range, "u-conc", nextDoc)
		nextDoc = n
		concDocs = append(concDocs, struct {
			id  string
			doc []byte
		}{id: id, doc: doc})
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < len(concDocs); i++ {
			select {
			case <-stopWrites:
				return
			default:
			}
			d := concDocs[i]
			root.applyUserBatches(t, replication.RelationMutationBatch{
				Relation: 1,
				Mutations: []replication.Mutation{{
					Kind: replication.MutationPut, Key: []byte(d.id), Value: d.doc,
				}},
			})
			concMu.Lock()
			baseOracle[d.id] = d.doc
			concMu.Unlock()
		}
	}()

	// The retirement is an ordered log entry: the writes above and it share
	// one apply sequence, so the writer settles before the entry is proposed.
	wg.Wait()
	capObj, ok := root.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if !ok || capObj == nil {
		t.Fatal("expected active SourceCapture")
	}
	retireCut, err := root.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	record, found, err := retireCut.SplitCaptureActivationRecord()
	_ = retireCut.Close()
	if err != nil || !found {
		t.Fatalf("sealed activation record: found=%v err=%v", found, err)
	}
	retireBody, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: record.Command.Operation, PlanDigest: record.Command.PlanDigest,
		PartitionerDigest: record.Command.PartitionerDigest,
	})
	if err != nil {
		t.Fatal(err)
	}
	// The retirement rides the operation's retained-prune session.
	root.pruneEpoch = root.openSession(t, replication.CommandAuthorityTopology, root.pruneTenant, root.pruneClient)
	root.pruneSeq, root.pruneOpened = 1, true
	if err := (&e2eRetireProposer{t: t, shard: root}).ProposeSourceCaptureRetire(ctx, plan.OperationID(), retireBody); err != nil {
		t.Fatalf("retire after retained writes failed: %v", err)
	}
	if !capObj.CaptureStopped() || root.machine.ActiveTransitionCapture() != nil {
		t.Fatal("retirement did not stop and detach the capture")
	}
	close(stopWrites)
	wg.Wait()
	select {
	case err := <-writeErr:
		t.Fatal(err)
	default:
	}

	// Crash & reopen SPECIFICALLY between the retirement and the first
	// ReclaimRetiredSplitCapture batch!
	if root.capture.Len() < 2 {
		t.Fatalf("expected non-empty finished capture before crash, got len=%d", root.capture.Len())
	}
	beforeFactory := root.factoryCalls
	root.crashAndReopen(t)
	if root.factoryCalls != beforeFactory || root.machine.ActiveTransitionCapture() != nil {
		t.Fatalf("crash-after-finish resurrected capture: factory %d->%d active=%v",
			beforeFactory, root.factoryCalls, root.machine.ActiveTransitionCapture())
	}

	// Retry via TerminalSplitOperationRetirer + DynamicSplitData!
	srcActions, err = srcStore.NewLocalSourceActions(root.machine, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	data, err := NewDynamicSplitData(4)
	if err != nil {
		t.Fatal(err)
	}
	leaseRegistry, err := OpenRuntimeStoreRegistry(t.TempDir(), srcManifestDigest, 4, &runtimeTerminalAuthorityStub{
		operation: plan.OperationID(), proof: sha256.Sum256([]byte("conc-proof")), terminal: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaseRegistry.Close() })
	lease, err := leaseRegistry.Acquire(plan.OperationID())
	if err != nil {
		t.Fatal(err)
	}
	if err := data.InstallSource(plan, plan.partitioner.Digest(), lease, srcActions, []rafttransport.NodeID{{1}}, nil); err != nil {
		t.Fatal(err)
	}
	grants, err := NewDynamicShardActionGrants(4)
	if err != nil {
		t.Fatal(err)
	}
	retirer, err := NewTerminalSplitOperationRetirer(&splitOperationTerminalAuthorityStub{
		operation: plan.OperationID(), digest: plan.partitioner.Digest(),
		proof: sha256.Sum256([]byte("conc-proof")), terminal: true,
	}, nil, grants, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := retirer.BindSplitData(data); err != nil {
		t.Fatal(err)
	}
	if err := retirer.RetireTerminalOperation(ctx, plan.OperationID(), plan.partitioner.Digest()); err != nil {
		t.Fatalf("RetireTerminalOperation after crash-post-finish failed: %v", err)
	}
	if root.capture.Len() != 0 {
		t.Fatalf("capture not empty after RetireTerminalOperation retry: len=%d", root.capture.Len())
	}
}
