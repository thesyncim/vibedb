package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// frontendDrainRuntimeCatalogOwnerFixture serves point batches from one
// committed row map. commit runs after a batch has been served, modelling a
// publication that applies between two owner reads; it can never land inside
// one batch, matching the machine's single publication-lock hold.
type frontendDrainRuntimeCatalogOwnerFixture struct {
	state    raftservice.ServingState
	probeErr error
	readErr  error
	rows     map[string][]byte
	applied  uint64
	commit   func(*frontendDrainRuntimeCatalogOwnerFixture, [][]byte)
	request  raftservice.PointReadBatchRequest
	batches  [][][]byte
	leases   int
	released int
}

type frontendDrainRuntimeCatalogOwnerLease struct {
	owner *frontendDrainRuntimeCatalogOwnerFixture
}

func (lease frontendDrainRuntimeCatalogOwnerLease) Release() { lease.owner.released++ }

func (fixture *frontendDrainRuntimeCatalogOwnerFixture) Probe(
	_ context.Context, _ raftmember.GroupKey,
) (raftservice.ServingState, error) {
	return fixture.state, fixture.probeErr
}

func (fixture *frontendDrainRuntimeCatalogOwnerFixture) ReadPointBatch(
	_ context.Context, request raftservice.PointReadBatchRequest,
) (raftservice.PointReadBatchResult, raftservice.PointReadLease, error) {
	fixture.request = request
	if fixture.readErr != nil {
		return raftservice.PointReadBatchResult{}, nil, fixture.readErr
	}
	if request.Authorize == nil || !request.Authorize(fixture.state) {
		return raftservice.PointReadBatchResult{}, nil, raftservice.ErrServingAuthorization
	}
	keys, ok := frontendDrainRuntimePointBatchKeys(request.Packed)
	if !ok {
		return raftservice.PointReadBatchResult{}, nil, raftservice.ErrInvalidOwner
	}
	fixture.batches = append(fixture.batches, keys)
	count := len(keys)
	bitmap := (count + 7) / 8
	data := binary.LittleEndian.AppendUint32(nil, uint32(count))
	data = append(data, make([]byte, bitmap+4*count)...)
	for index, key := range keys {
		value, found := fixture.rows[string(key)]
		if found {
			data[4+index/8] |= 1 << uint(index&7)
		}
		binary.LittleEndian.PutUint32(data[4+bitmap+4*index:], uint32(len(value)))
		data = append(data, value...)
	}
	if len(data) > request.MaxResultBytes {
		return raftservice.PointReadBatchResult{}, nil, replicatedstate.ErrReadBufferBound
	}
	result := raftservice.PointReadBatchResult{Applied: fixture.applied, Data: data, State: fixture.state}
	if fixture.commit != nil {
		fixture.commit(fixture, keys)
	}
	fixture.leases++
	return result, frontendDrainRuntimeCatalogOwnerLease{owner: fixture}, nil
}

// frontendDrainRuntimePointBatchKeys decodes the packed request grammar:
// count:u32 then relation:u8,key-length:u32,key per point.
func frontendDrainRuntimePointBatchKeys(packed []byte) ([][]byte, bool) {
	if _, err := replicatedstate.OpenPointReadBatch(packed); err != nil {
		return nil, false
	}
	count := int(binary.LittleEndian.Uint32(packed))
	keys := make([][]byte, 0, count)
	offset := 4
	for range count {
		length := int(binary.LittleEndian.Uint32(packed[offset+1:]))
		offset += 5
		keys = append(keys, bytes.Clone(packed[offset:offset+length]))
		offset += length
	}
	return keys, true
}

func frontendDrainRuntimeCatalogRowRouteForTest() FrontendDrainRuntimeCatalogRoute {
	return FrontendDrainRuntimeCatalogRoute{
		Group:                raftmember.GroupKey{GroupID: [16]byte{1}},
		AllocationGeneration: 7,
		Command: raftservice.CommandFence{
			ReplicaSetVersion: 1, ActivePolicyGeneration: 2, ProtectionEpoch: 3,
			OwnershipEpoch: 4, SchemaGeneration: 5, RelationManifestDigest: [32]byte{6},
			RoutingVersion: 7, RouteGeneration: 8,
		},
		Relation: 1,
	}
}

func frontendDrainRuntimeCatalogOwnerStateForTest(
	route FrontendDrainRuntimeCatalogRoute,
) raftservice.ServingState {
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			MemberID: 3, StoreID: [16]byte{9}, NodeIncarnation: 11,
		},
		Command: route.Command,
		Status:  raftmember.RuntimeStatus{MemberID: 3, LeaderID: 3, Term: 13},
	}
}

func TestFrontendDrainRuntimeCatalogRowReaderRefreshesServingRoute(t *testing.T) {
	route := frontendDrainRuntimeCatalogRowRouteForTest()
	owner := &frontendDrainRuntimeCatalogOwnerFixture{
		state: frontendDrainRuntimeCatalogOwnerStateForTest(route),
	}
	reader, err := newFrontendDrainRuntimeCatalogRowReader(owner, route)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reader.ReadFrontendDrainRuntimeCatalogRoute(t.Context())
	if err != nil {
		t.Fatalf("read route: %v", err)
	}
	want := route
	want.Command = owner.state.Command
	if got != want {
		t.Fatalf("route=%+v want=%+v", got, want)
	}
	owner.applied = 9
	owner.rows = map[string][]byte{string(replicatedCatalogHeadKey): []byte("head")}
	var rows [2]FrontendDrainRuntimeRow
	if err := reader.ReadFrontendDrainRuntimeRows(t.Context(), []FrontendDrainRuntimeRowKey{
		{Kind: FrontendDrainRuntimeCatalogHeadRow}, {Kind: FrontendDrainRuntimeCatalogGenesisRow},
	}, rows[:]); err != nil {
		t.Fatalf("read rows: %v", err)
	}
	fence := owner.state.Fence()
	if !rows[0].Found || string(rows[0].Value) != "head" || rows[0].Applied != 9 || rows[0].Fence != fence {
		t.Fatalf("head row=%+v", rows[0])
	}
	if rows[1].Found || len(rows[1].Value) != 0 || rows[1].Applied != 9 || rows[1].Fence != fence {
		t.Fatalf("missing genesis row=%+v", rows[1])
	}
	if owner.leases != 1 || owner.released != 1 {
		t.Fatalf("batch leases=%d released=%d", owner.leases, owner.released)
	}
	request := owner.request
	if request.Fence != fence || request.Capability != serviceauthz.CapabilityDataRead ||
		request.Authorize == nil || request.MinimumApplied == 0 {
		t.Fatalf("batch request fence=%+v cap=%v auth=%v minimum=%d", request.Fence, request.Capability,
			request.Authorize != nil, request.MinimumApplied)
	}
	if !request.Authorize(owner.state) {
		t.Fatal("exact owner serving state was rejected by batch authorization")
	}
	changed := owner.state
	changed.Status.Term++
	if request.Authorize(changed) {
		t.Fatal("changed serving term accepted by batch authorization")
	}
	t.Run("owner moved after probe", func(t *testing.T) {
		moved := *owner
		moved.state.Status.Term++
		movedReader, err := newFrontendDrainRuntimeCatalogRowReader(&servedUnderOtherFence{
			frontendDrainRuntimeCatalogOwnerFixture: &moved, probe: owner.state,
		}, route)
		if err != nil {
			t.Fatal(err)
		}
		var row [1]FrontendDrainRuntimeRow
		err = movedReader.ReadFrontendDrainRuntimeRows(t.Context(),
			[]FrontendDrainRuntimeRowKey{{Kind: FrontendDrainRuntimeCatalogHeadRow}}, row[:])
		if !errors.Is(err, raftservice.ErrServingAuthorization) || errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("moved fence error=%v", err)
		}
	})
}

// servedUnderOtherFence probes at one term while the owner serves the next.
type servedUnderOtherFence struct {
	*frontendDrainRuntimeCatalogOwnerFixture
	probe raftservice.ServingState
}

func (owner *servedUnderOtherFence) Probe(
	context.Context, raftmember.GroupKey,
) (raftservice.ServingState, error) {
	return owner.probe, nil
}

func TestFrontendDrainRuntimeCatalogRowReaderRejectsStaleOrNonLeaderOwner(t *testing.T) {
	route := frontendDrainRuntimeCatalogRowRouteForTest()
	tests := []struct {
		name  string
		state raftservice.ServingState
	}{
		{name: "wrong group", state: func() raftservice.ServingState {
			state := frontendDrainRuntimeCatalogOwnerStateForTest(route)
			state.Identity.Group.GroupID[0]++
			return state
		}()},
		{name: "wrong allocation", state: func() raftservice.ServingState {
			state := frontendDrainRuntimeCatalogOwnerStateForTest(route)
			state.Identity.AllocationGeneration++
			return state
		}()},
		{name: "nonleader", state: func() raftservice.ServingState {
			state := frontendDrainRuntimeCatalogOwnerStateForTest(route)
			state.Status.LeaderID++
			return state
		}()},
		{name: "command rollback", state: func() raftservice.ServingState {
			state := frontendDrainRuntimeCatalogOwnerStateForTest(route)
			state.Command.RouteGeneration--
			return state
		}()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			owner := &frontendDrainRuntimeCatalogOwnerFixture{state: test.state}
			reader, err := newFrontendDrainRuntimeCatalogRowReader(owner, route)
			if err != nil {
				t.Fatal(err)
			}
			_, err = reader.ReadFrontendDrainRuntimeCatalogRoute(t.Context())
			if test.name == "nonleader" {
				// Leadership is transient: it must stay retryable, never a
				// catalog conflict.
				if !errors.Is(err, raftmodel.ErrNotLeader) || errors.Is(err, ErrReplicatedCatalogConflict) {
					t.Fatalf("nonleader route error=%v", err)
				}
				return
			}
			if !errors.Is(err, ErrReplicatedCatalogConflict) {
				t.Fatalf("route error=%v", err)
			}
		})
	}
}

func TestNewFrontendDrainRuntimeCatalogRowReaderRequiresReservedRoute(t *testing.T) {
	owner := &raftservice.ExecutionOwners{}
	base := ReplicatedRoute{
		Distribution: ReplicatedCatalogDistribution, Shard: ReplicatedCatalogShard,
		Group:                frontendDrainRuntimeCatalogRowRouteForTest().Group,
		AllocationGeneration: 1,
		Command:              frontendDrainRuntimeCatalogRowRouteForTest().Command,
		Replicas:             []ReplicatedEndpoint{{Member: 1, Node: [16]byte{1}, StoreID: [16]byte{2}, NodeIncarnation: 1}},
	}
	if _, err := NewFrontendDrainRuntimeCatalogRowReader(owner, base, replication.RelationID(0)); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("zero relation error=%v", err)
	}
	base.Distribution = "data"
	if _, err := NewFrontendDrainRuntimeCatalogRowReader(owner, base, 1); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("noncatalog route error=%v", err)
	}
}

// newFrontendDrainRuntimeCatalogOwnerFromRows serves the committed rows of the
// canonical row fixture through the production row reader.
func newFrontendDrainRuntimeCatalogOwnerFromRows(
	t *testing.T,
) (*frontendDrainRuntimeCatalogOwnerFixture, *FrontendDrainRuntimeCatalogRowReader) {
	t.Helper()
	rows := newFrontendDrainRuntimeRowsFixture(t)
	owner := &frontendDrainRuntimeCatalogOwnerFixture{
		state:   frontendDrainRuntimeCatalogOwnerStateForTest(rows.route),
		rows:    make(map[string][]byte, len(rows.rows)),
		applied: 100,
	}
	for key, row := range rows.rows {
		owner.rows[key] = bytes.Clone(row.Value)
	}
	reader, err := newFrontendDrainRuntimeCatalogRowReader(owner, rows.route)
	if err != nil {
		t.Fatal(err)
	}
	return owner, reader
}

// The production reader must read the catalog proof as one owner batch, so a
// publication applying right after the head is read falls after the genesis
// and witness reads too. With one point read per row the same interleaving
// served the witness of generation 6 beside the head of generation 5 and
// failed the genesis with a terminal compare-and-publish conflict.
func TestFrontendDrainRuntimeCatalogRowReaderReadsProofFromOneOwnerBatch(t *testing.T) {
	owner, reader := newFrontendDrainRuntimeCatalogOwnerFromRows(t)
	head, witness := frontendDrainRuntimeCatalogPublication(t, 6)
	headKey := string(replicatedCatalogHeadKey)
	published := false
	owner.commit = func(owner *frontendDrainRuntimeCatalogOwnerFixture, keys [][]byte) {
		if published || !slices.ContainsFunc(keys, func(key []byte) bool { return string(key) == headKey }) {
			return
		}
		published = true
		owner.applied++
		owner.rows[headKey] = head
		owner.rows[string(replicatedCatalogHeadWitnessKey)] = witness
	}
	cut, err := ReadFrontendDrainRuntimeCutFromRows(t.Context(), reader)
	if err != nil {
		t.Fatalf("publication after the head read failed the proof: %v", err)
	}
	if !published || cut.Catalog == nil || cut.Catalog.Generation() != 6 {
		t.Fatalf("published=%v catalog=%+v", published, cut.Catalog)
	}
	proof := []string{headKey, string(replicatedCatalogGenesisKey), string(replicatedCatalogHeadWitnessKey)}
	proofBatches := 0
	for _, batch := range owner.batches {
		keys := make([]string, len(batch))
		for index, key := range batch {
			keys[index] = string(key)
		}
		if slices.Equal(keys, proof) {
			proofBatches++
			continue
		}
		if slices.Contains(keys, proof[1]) || slices.Contains(keys, proof[2]) {
			t.Fatalf("catalog proof row read outside the proof batch: %q", keys)
		}
	}
	// Attempt one reads generation 5, the final head re-check sees 6, and
	// attempt two reads generation 6.
	if proofBatches != 2 || owner.leases != owner.released {
		t.Fatalf("proof batches=%d leases=%d released=%d", proofBatches, owner.leases, owner.released)
	}
}

func TestFrontendDrainRuntimeCatalogRowReaderReturnsOwnerReadErrors(t *testing.T) {
	for _, readErr := range []error{raftmodel.ErrReadLeadershipLost, raftservice.ErrServingFence, context.Canceled} {
		owner, reader := newFrontendDrainRuntimeCatalogOwnerFromRows(t)
		owner.readErr = readErr
		_, err := ReadFrontendDrainRuntimeCutFromRows(t.Context(), reader)
		if !errors.Is(err, readErr) || errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("owner read error %v returned as %v", readErr, err)
		}
	}
}
