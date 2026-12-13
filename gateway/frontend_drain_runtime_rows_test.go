package gateway

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
)

type frontendDrainRuntimeRowsFixture struct {
	route FrontendDrainRuntimeCatalogRoute
	rows  map[string]FrontendDrainRuntimeRow
}

func (fixture *frontendDrainRuntimeRowsFixture) ReadFrontendDrainRuntimeCatalogRoute(
	context.Context,
) (FrontendDrainRuntimeCatalogRoute, error) {
	return fixture.route, nil
}

func (fixture *frontendDrainRuntimeRowsFixture) ReadFrontendDrainRuntimeRows(
	_ context.Context, keys []FrontendDrainRuntimeRowKey, dst []FrontendDrainRuntimeRow,
) error {
	if len(keys) != len(dst) {
		return ErrReplicatedCatalog
	}
	for index, key := range keys {
		encoded, ok := key.EncodedKey()
		if !ok {
			return ErrReplicatedCatalog
		}
		row, found := fixture.rows[string(encoded)]
		if !found {
			dst[index] = FrontendDrainRuntimeRow{Applied: 100, Fence: fixture.rowFence()}
			continue
		}
		row.Value = bytes.Clone(row.Value)
		dst[index] = row
	}
	return nil
}

func (fixture *frontendDrainRuntimeRowsFixture) rowFence() raftservice.ServingFence {
	return raftservice.ServingFence{Group: fixture.route.Group,
		AllocationGeneration: fixture.route.AllocationGeneration, Command: fixture.route.Command,
		MemberID: 1, StoreID: [16]byte{0x11}, NodeIncarnation: 21, Term: 1}
}

func newFrontendDrainRuntimeRowsFixture(t *testing.T) *frontendDrainRuntimeRowsFixture {
	t.Helper()
	current := testCatalogAuthoritySnapshot(t, 5)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	descriptor := current.ReplicatedShardDescriptors()[0]
	fixture := &frontendDrainRuntimeRowsFixture{
		route: FrontendDrainRuntimeCatalogRoute{Group: descriptor.Group,
			AllocationGeneration: uint64(descriptor.AllocationGeneration), Command: descriptor.Command, Relation: 1},
		rows: make(map[string]FrontendDrainRuntimeRow),
	}
	fence := fixture.rowFence()
	put := func(key FrontendDrainRuntimeRowKey, value []byte) {
		encoded, ok := key.EncodedKey()
		if !ok {
			t.Fatalf("invalid fixture row key: %+v", key)
		}
		fixture.rows[string(encoded)] = FrontendDrainRuntimeRow{Applied: 100, Found: true,
			Value: bytes.Clone(value), Fence: fence}
	}
	node := scalingTestNodeRecord(rafttransport.NodeID{0xe1}, 1, NodeActive, 1)
	// The node row records its own last-write generation. The catalog head
	// below is intentionally newer without rewriting this unchanged row.
	node.CatalogGeneration = 1
	nodeRaw, err := appendScalingNodeRecord(nil, node)
	if err != nil {
		t.Fatal(err)
	}
	nodeDigest := scalingDigest(nodeRaw)
	directoryRaw, err := appendScalingNodeDirectoryAt(nil, []scalingNodeDirectoryEntry{{
		NodeID: node.NodeID[:], Incarnation: node.Incarnation, Revision: node.Revision,
		Digest: nodeDigest[:],
	}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	put(FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeNodeDirectoryRow}, directoryRaw)
	put(FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeNodeRecordRow,
		NodeID: node.NodeID, Incarnation: node.Incarnation}, nodeRaw)
	currentHead, err := appendReplicatedCatalogDocument(nil, current, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	put(FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeCatalogHeadRow}, currentHead)
	genesisHead, err := appendReplicatedCatalogDocument(nil, genesis, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	genesisProof, err := appendReplicatedCatalogGenesis(nil, genesisHead)
	if err != nil {
		t.Fatal(err)
	}
	put(FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeCatalogGenesisRow}, genesisProof)
	witness, err := appendReplicatedCatalogHeadWitness(nil, current.Generation(), currentHead)
	if err != nil {
		t.Fatal(err)
	}
	put(FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeCatalogWitnessRow}, witness)
	serviceRaw, err := appendReplicatedServiceDirectory(nil, replicatedServiceDirectory{Revision: 1})
	if err != nil {
		t.Fatal(err)
	}
	put(FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeServiceDirectoryRow}, serviceRaw)
	return fixture
}

func TestReadFrontendDrainRuntimeCutFromRowsUsesOneCertifiedCatalogEpoch(t *testing.T) {
	fixture := newFrontendDrainRuntimeRowsFixture(t)
	cut, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), fixture)
	if err != nil {
		t.Fatalf("read canonical local source cut: %v", err)
	}
	if cut.Catalog == nil || cut.Catalog.Generation() != 5 || cut.CatalogHeadDigest == (replication.Digest{}) {
		t.Fatalf("catalog cut=%+v", cut)
	}
	if cut.Nodes.Revision != 1 || len(cut.Nodes.Nodes) != 1 || cut.Nodes.CatalogGeneration != 5 {
		t.Fatalf("node cut=%+v", cut.Nodes)
	}
	if cut.ServiceDirectoryRevision != 1 || len(cut.ContinuationGrants) != 0 || len(cut.DrainFences) != 0 {
		t.Fatalf("service cut revision=%d grants=%d fences=%d", cut.ServiceDirectoryRevision,
			len(cut.ContinuationGrants), len(cut.DrainFences))
	}
	if len(cut.CatalogFences) == 0 {
		t.Fatal("canonical catalog projection has no service fences")
	}
}

func TestReadFrontendDrainRuntimeCutFromRowsRejectsFenceAndMissingServiceRows(t *testing.T) {
	t.Run("wrong owner fence", func(t *testing.T) {
		fixture := newFrontendDrainRuntimeRowsFixture(t)
		key := FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeCatalogHeadRow}
		encoded, ok := key.EncodedKey()
		if !ok {
			t.Fatal("head key did not encode")
		}
		row := fixture.rows[string(encoded)]
		row.Fence.MemberID++
		fixture.rows[string(encoded)] = row
		// A row served outside the probed route is a moved owner, not a verdict
		// on committed catalog bytes.
		_, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), fixture)
		if !errors.Is(err, ErrFrontendDrainRuntimeRowsUnsettled) || errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("wrong owner fence error=%v", err)
		}
	})
	t.Run("missing committed service directory", func(t *testing.T) {
		fixture := newFrontendDrainRuntimeRowsFixture(t)
		key, ok := (FrontendDrainRuntimeRowKey{Kind: FrontendDrainRuntimeServiceDirectoryRow}).EncodedKey()
		if !ok {
			t.Fatal("service directory key did not encode")
		}
		delete(fixture.rows, string(key))
		if _, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), fixture); !errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("missing service row error=%v", err)
		}
	})
}

func TestFrontendDrainRuntimeRowKeyIsClosedAndCanonical(t *testing.T) {
	valid := []FrontendDrainRuntimeRowKey{
		{Kind: FrontendDrainRuntimeNodeDirectoryRow},
		{Kind: FrontendDrainRuntimeNodeRecordRow, NodeID: rafttransport.NodeID{1}, Incarnation: 1},
		{Kind: FrontendDrainRuntimeCatalogHeadRow},
		{Kind: FrontendDrainRuntimeCatalogGenesisRow},
		{Kind: FrontendDrainRuntimeCatalogWitnessRow},
		{Kind: FrontendDrainRuntimeServiceDirectoryRow},
		{Kind: FrontendDrainRuntimeDrainRecordRow, DrainID: [32]byte{2}},
	}
	for _, key := range valid {
		encoded, ok := key.EncodedKey()
		if !key.Valid() || !ok || len(encoded) == 0 || key.MaxValueBytes() == 0 {
			t.Fatalf("valid closed row key rejected: %+v encoded=%x", key, encoded)
		}
	}
	invalid := []FrontendDrainRuntimeRowKey{
		{Kind: 0},
		{Kind: FrontendDrainRuntimeNodeDirectoryRow, NodeID: rafttransport.NodeID{1}},
		{Kind: FrontendDrainRuntimeNodeRecordRow, Incarnation: 1},
		{Kind: FrontendDrainRuntimeDrainRecordRow, DrainID: [32]byte{}},
		{Kind: FrontendDrainRuntimeCatalogHeadRow, DrainID: [32]byte{3}},
	}
	for _, key := range invalid {
		if key.Valid() {
			t.Fatalf("invalid closed row key accepted: %+v", key)
		}
		if encoded, ok := key.EncodedKey(); ok || encoded != nil {
			t.Fatalf("invalid key encoded: %+v -> %x", key, encoded)
		}
	}
}

// frontendDrainRuntimeCatalogPublication returns the head and witness rows a
// catalog publication of generation commits together.
func frontendDrainRuntimeCatalogPublication(t *testing.T, generation uint64) (head, witness []byte) {
	t.Helper()
	snapshot := testCatalogAuthoritySnapshot(t, generation)
	head, err := appendReplicatedCatalogDocument(nil, snapshot, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	witness, err = appendReplicatedCatalogHeadWitness(nil, snapshot.Generation(), head)
	if err != nil {
		t.Fatal(err)
	}
	return head, witness
}

func (fixture *frontendDrainRuntimeRowsFixture) set(kind FrontendDrainRuntimeRowKind, value []byte) {
	encoded, ok := (FrontendDrainRuntimeRowKey{Kind: kind}).EncodedKey()
	if !ok {
		panic("frontend drain runtime row kind did not encode")
	}
	row := fixture.rows[string(encoded)]
	row.Found, row.Value = value != nil, bytes.Clone(value)
	fixture.rows[string(encoded)] = row
}

// publishingRowsFixture applies one catalog publication right after the first
// reader call that returned the head row. Like the catalog owner, it lets a
// commit land between two reader calls but never inside one.
type publishingRowsFixture struct {
	*frontendDrainRuntimeRowsFixture
	head, witness []byte
	published     bool
}

func (fixture *publishingRowsFixture) ReadFrontendDrainRuntimeRows(
	ctx context.Context, keys []FrontendDrainRuntimeRowKey, dst []FrontendDrainRuntimeRow,
) error {
	err := fixture.frontendDrainRuntimeRowsFixture.ReadFrontendDrainRuntimeRows(ctx, keys, dst)
	if err != nil || fixture.published || !slices.ContainsFunc(keys, func(key FrontendDrainRuntimeRowKey) bool {
		return key.Kind == FrontendDrainRuntimeCatalogHeadRow
	}) {
		return err
	}
	fixture.published = true
	for key, row := range fixture.rows {
		row.Applied++
		fixture.rows[key] = row
	}
	fixture.set(FrontendDrainRuntimeCatalogHeadRow, fixture.head)
	fixture.set(FrontendDrainRuntimeCatalogWitnessRow, fixture.witness)
	return nil
}

// A catalog publication that commits right after the head is read must never
// be judged corruption. The proof reads head, genesis and witness in one call,
// so the publication falls after all three; the final head re-check then sees
// the newer head and the next attempt reads the published generation.
func TestReadFrontendDrainRuntimeCutFromRowsPublicationAfterHeadIsNotConflict(t *testing.T) {
	fixture := newFrontendDrainRuntimeRowsFixture(t)
	head, witness := frontendDrainRuntimeCatalogPublication(t, 6)
	reader := &publishingRowsFixture{frontendDrainRuntimeRowsFixture: fixture, head: head, witness: witness}
	cut, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), reader)
	if err != nil {
		t.Fatalf("publication after the head read failed the proof: %v", err)
	}
	if !reader.published || cut.Catalog == nil || cut.Catalog.Generation() != 6 ||
		cut.CatalogHeadDigest != scalingDigest(head) {
		t.Fatalf("published=%v cut catalog=%+v", reader.published, cut.Catalog)
	}
}

// republishingRowsFixture commits a new catalog generation after every proof
// read, so no attempt ever sees the head it read survive to its final check.
type republishingRowsFixture struct {
	*frontendDrainRuntimeRowsFixture
	t          *testing.T
	generation uint64
}

func (fixture *republishingRowsFixture) ReadFrontendDrainRuntimeRows(
	ctx context.Context, keys []FrontendDrainRuntimeRowKey, dst []FrontendDrainRuntimeRow,
) error {
	err := fixture.frontendDrainRuntimeRowsFixture.ReadFrontendDrainRuntimeRows(ctx, keys, dst)
	if err != nil || len(keys) != 3 {
		return err
	}
	fixture.generation++
	head, witness := frontendDrainRuntimeCatalogPublication(fixture.t, fixture.generation)
	fixture.set(FrontendDrainRuntimeCatalogHeadRow, head)
	fixture.set(FrontendDrainRuntimeCatalogWitnessRow, witness)
	return nil
}

// Rows that keep moving through every bounded attempt are concurrent catalog
// progress. Nothing was validated and found wrong, so the result must not be
// a catalog conflict: RF3 catalog genesis treats a conflict as fatal.
func TestReadFrontendDrainRuntimeCutFromRowsSustainedPublicationIsUnsettledNotConflict(t *testing.T) {
	reader := &republishingRowsFixture{
		frontendDrainRuntimeRowsFixture: newFrontendDrainRuntimeRowsFixture(t), t: t, generation: 5,
	}
	_, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), reader)
	if !errors.Is(err, ErrFrontendDrainRuntimeRowsUnsettled) || errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("sustained publication error=%v", err)
	}
	if reader.generation != 9 {
		t.Fatalf("proof reads=%d, want four attempts", reader.generation-5)
	}
}

func TestReadFrontendDrainRuntimeCutFromRowsCommittedProofCorruptionIsConflict(t *testing.T) {
	_, staleWitness := frontendDrainRuntimeCatalogPublication(t, 4)
	for _, test := range []struct {
		name  string
		kind  FrontendDrainRuntimeRowKind
		value []byte
	}{
		{name: "witness of another generation", kind: FrontendDrainRuntimeCatalogWitnessRow, value: staleWitness},
		{name: "missing witness", kind: FrontendDrainRuntimeCatalogWitnessRow},
		{name: "malformed genesis", kind: FrontendDrainRuntimeCatalogGenesisRow, value: []byte("not a genesis proof")},
		{name: "missing genesis", kind: FrontendDrainRuntimeCatalogGenesisRow},
		{name: "missing head beside proof", kind: FrontendDrainRuntimeCatalogHeadRow},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newFrontendDrainRuntimeRowsFixture(t)
			fixture.set(test.kind, test.value)
			_, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), fixture)
			if !errors.Is(err, ErrReplicatedCatalogConflict) || errors.Is(err, errFrontendDrainRuntimeRowsChanged) ||
				!strings.Contains(err.Error(), "catalog proof attempt 1") {
				t.Fatalf("committed proof corruption error=%v", err)
			}
		})
	}
	t.Run("empty catalog relation", func(t *testing.T) {
		fixture := newFrontendDrainRuntimeRowsFixture(t)
		for _, kind := range []FrontendDrainRuntimeRowKind{FrontendDrainRuntimeCatalogHeadRow,
			FrontendDrainRuntimeCatalogGenesisRow, FrontendDrainRuntimeCatalogWitnessRow} {
			fixture.set(kind, nil)
		}
		_, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), fixture)
		if !errors.Is(err, ErrReplicatedCatalogMissing) || errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("empty catalog error=%v", err)
		}
	})
}

// failingProofRowsFixture fails every reader call that includes kind.
type failingProofRowsFixture struct {
	*frontendDrainRuntimeRowsFixture
	kind FrontendDrainRuntimeRowKind
	err  error
}

func (fixture *failingProofRowsFixture) ReadFrontendDrainRuntimeRows(
	ctx context.Context, keys []FrontendDrainRuntimeRowKey, dst []FrontendDrainRuntimeRow,
) error {
	for _, key := range keys {
		if key.Kind == fixture.kind {
			return fixture.err
		}
	}
	return fixture.frontendDrainRuntimeRowsFixture.ReadFrontendDrainRuntimeRows(ctx, keys, dst)
}

func TestReadFrontendDrainRuntimeCutFromRowsProofReadErrorIsNotConflict(t *testing.T) {
	for _, kind := range []FrontendDrainRuntimeRowKind{FrontendDrainRuntimeCatalogGenesisRow,
		FrontendDrainRuntimeCatalogWitnessRow} {
		reader := &failingProofRowsFixture{frontendDrainRuntimeRowsFixture: newFrontendDrainRuntimeRowsFixture(t),
			kind: kind, err: raftmodel.ErrReadLeadershipLost}
		_, err := ReadFrontendDrainRuntimeCutFromRows(context.Background(), reader)
		if !errors.Is(err, raftmodel.ErrReadLeadershipLost) || errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("kind %d read error=%v", kind, err)
		}
	}
}
