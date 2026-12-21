package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	vibejson "github.com/thesyncim/vibejson"
)

type catalogAuthorityClient struct {
	mu                sync.Mutex
	state             shardservice.ReplicatedMemberState
	rows              map[string][]byte
	applied           uint64
	unknownNext       bool
	holdUnknown       bool
	unknownCommand    []byte
	unknownCompletion []byte
	unknownState      shardservice.ReplicatedMemberState
	wantAuthority     serviceauthz.Authority
	readMaximums      []uint32
	onRead            func([]byte)
	onAfterRead       func([]byte)
}

func TestReplicatedCatalogAttestedRouteSeedReceiptStagesAndPromotes(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	receipt, err := authority.ReadAttested(context.Background(), genesis)
	if err != nil || receipt.Snapshot() == nil ||
		receipt.Snapshot().Generation() != current.Generation() {
		t.Fatalf("attested receipt snapshot=%v err=%v", receipt.Snapshot(), err)
	}
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err = authority.StageReplicatedCatalogRouteSeedAfter(path, 0, receipt); err != nil {
		t.Fatal(err)
	}
	// Byte-identical staging is the exact retry after an unknown local fsync.
	if err = authority.StageReplicatedCatalogRouteSeedAfter(path, 0, receipt); err != nil {
		t.Fatalf("exact staged retry=%v", err)
	}
	state, err := LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatalf("open rollover journal: %v", err)
	}
	if _, found := state.Active(); found {
		t.Fatal("pending candidate became active before promotion")
	}
	pending, found := state.Pending()
	if !found || pending.Generation() != current.Generation() {
		t.Fatalf("pending=%v found=%v", pending, found)
	}
	if err = state.PromotePending(); err != nil {
		t.Fatal(err)
	}
	state, err = LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatalf("construct rollover session: %v", err)
	}
	active, found := state.Active()
	if !found {
		t.Fatal("promoted route seed is missing")
	}
	equal, compareErr := equalCatalogSnapshots(active, current)
	if compareErr != nil || !equal {
		t.Fatalf("promoted route seed mismatch equal=%v err=%v", equal, compareErr)
	}
	if _, found = state.Pending(); found {
		t.Fatal("successful promotion retained its pending candidate")
	}
	// An exact current-generation retry is a disk-write-free success.
	if err = authority.StageReplicatedCatalogRouteSeedAfter(
		path, current.Generation(), receipt,
	); err != nil {
		t.Fatalf("exact active retry=%v", err)
	}
}

func TestReplicatedCatalogRouteSeedRejectsUnattestedForeignStaleAndDivergentCuts(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	divergentGenesis := testCatalogAuthoritySnapshot(t, 1)
	divergentGenesis.endpoints["ep-a-native"] = "127.0.0.1:6553"
	if _, err := authority.ReadAttested(
		context.Background(), divergentGenesis,
	); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("divergent immutable genesis attestation=%v", err)
	}
	receipt, err := authority.ReadAttested(context.Background(), genesis)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	foreign := &ReplicatedCatalogAuthority{}
	if err = foreign.StageReplicatedCatalogRouteSeedAfter(
		path, 0, receipt,
	); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("foreign authority staged receipt=%v", err)
	}
	if err = authority.StageReplicatedCatalogRouteSeedAfter(
		path, 0, ReplicatedCatalogSeedReceipt{},
	); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("zero receipt staged=%v", err)
	}

	newer := testCatalogAuthoritySnapshot(t, current.Generation()+1)
	if err = SaveSnapshot(path, newer); err != nil {
		t.Fatal(err)
	}
	if err = authority.StageReplicatedCatalogRouteSeedAfter(
		path, newer.Generation(), receipt,
	); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("stale certified receipt=%v", err)
	}

	divergent := testCatalogAuthoritySnapshot(t, current.Generation())
	divergent.endpoints["ep-a-native"] = "127.0.0.1:6554"
	otherPath := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err = SaveSnapshot(otherPath, divergent); err != nil {
		t.Fatal(err)
	}
	if err = authority.StageReplicatedCatalogRouteSeedAfter(
		otherPath, current.Generation(), receipt,
	); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("equal-generation divergent route seed=%v", err)
	}
	state, loadErr := LoadReplicatedCatalogRouteSeed(otherPath)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if _, found := state.Pending(); found {
		t.Fatal("rejected receipt left a pending candidate")
	}
}

func TestReplicatedCatalogRouteSeedPersistsCertifiedReplicaReplacement(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(current), 0x91)
	_, _, descriptor := testReplicatedCatalogInput(t)
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
	if err := authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicaReplacementTransition(
		current, manifest, current.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(
		context.Background(), current.Generation(), next, grant,
	); err != nil {
		t.Fatal(err)
	}
	receipt, err := peer.ReadAttested(
		context.Background(), testCatalogAuthoritySnapshot(t, 1),
	)
	if err != nil || receipt.Snapshot().Generation() != next.Generation() {
		t.Fatalf("certified replacement receipt=%v err=%v", receipt.Snapshot(), err)
	}
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err = SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	if err = SaveSnapshotAfter(path, current.Generation(), next); err == nil {
		t.Fatal("generic local catalog CAS accepted receipt-only roster replacement")
	}
	if err = peer.StageReplicatedCatalogRouteSeedAfter(
		path, current.Generation(), receipt,
	); err != nil {
		t.Fatal(err)
	}
	state, err := LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = state.PromotePending(); err != nil {
		t.Fatal(err)
	}
	state, err = LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	active, found := state.Active()
	equal, compareErr := equalCatalogSnapshots(active, next)
	if !found || compareErr != nil || !equal {
		t.Fatalf("certified route seed active=%v found=%v equal=%v err=%v",
			active, found, equal, compareErr)
	}
}

func TestReplicatedCatalogRouteSeedStagesNearMaximumCertifiedHead(t *testing.T) {
	authority, client, _ := newCatalogAuthorityFixture(t)
	large := testCatalogAuthoritySnapshot(t, 5)
	baseHead, err := appendReplicatedCatalogDocument(
		nil, large, maxReplicatedCatalogBytes,
	)
	if err != nil {
		t.Fatal(err)
	}
	padding := maxReplicatedCatalogBytes - len(baseHead) - (8 << 10)
	if padding <= 0 {
		t.Fatal("catalog fixture leaves no near-bound padding")
	}
	large.endpoints["route-seed-padding"] = strings.Repeat("x", padding)
	head, err := appendReplicatedCatalogDocument(nil, large, maxReplicatedCatalogBytes)
	if err != nil || len(head) < maxReplicatedCatalogBytes-(9<<10) {
		t.Fatalf("near-bound head bytes=%d maximum=%d err=%v",
			len(head), maxReplicatedCatalogBytes, err)
	}
	witness, err := appendReplicatedCatalogHeadWitness(nil, large.Generation(), head)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadKey[:])] = head
	client.rows[string(replicatedCatalogHeadWitnessKey)] = witness
	peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(nil), 0x92)
	receipt, err := peer.ReadAttested(
		context.Background(), testCatalogAuthoritySnapshot(t, 1),
	)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err = peer.StageReplicatedCatalogRouteSeedAfter(path, 0, receipt); err != nil {
		t.Fatal(err)
	}
	state, err := LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = state.PromotePending(); err != nil {
		t.Fatal(err)
	}
	active, found := mustLoadReplicatedCatalogRouteSeedActive(t, path)
	equal, compareErr := equalCatalogSnapshots(active, large)
	if !found || compareErr != nil || !equal {
		t.Fatalf("near-bound active found=%v equal=%v err=%v", found, equal, compareErr)
	}
}

func TestReplicatedCatalogRouteSeedRejectsActivePendingAlias(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	receipt, err := authority.ReadAttested(
		context.Background(), testCatalogAuthoritySnapshot(t, 1),
	)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err = authority.StageReplicatedCatalogRouteSeedAfter(path, 0, receipt); err != nil {
		t.Fatal(err)
	}
	if err = os.Link(path+replicatedCatalogRouteSeedCandidateSuffix, path); err != nil {
		t.Fatal(err)
	}
	if _, err = LoadReplicatedCatalogRouteSeed(path); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("active/pending hard-link alias=%v", err)
	}
}

func TestReplicatedCatalogRouteSeedTrackerPersistsSameRouteBeforeHolderPublish(t *testing.T) {
	authority, _, genesis, current, descriptor := newRouteSeedCatalogAuthorityFixture(t)
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err := SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(
		context.Background(), path, genesis,
	)
	if err != nil || control == nil {
		t.Fatalf("install control=%v err=%v", control, err)
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("byte-identical install rewrote active seed: %v", err)
	}
	select {
	case <-control.ShutdownRequired():
		t.Fatalf("byte-identical install sealed authority: %v", control.TerminalError())
	default:
	}

	next, err := NewSnapshotWithReplicatedMetadata(
		current.config, current.endpoints, current.Generation()+1, nil, nil,
		[]ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.Publish(context.Background(), current.Generation(), next); err != nil {
		state, loadErr := LoadReplicatedCatalogRouteSeed(path)
		_, pending := state.Pending()
		t.Fatalf("publish=%v terminal=%v pending=%v load=%v", err, control.TerminalError(), pending, loadErr)
	}
	active, found := mustLoadReplicatedCatalogRouteSeedActive(t, path)
	equal, compareErr := equalCatalogSnapshots(active, next)
	if !found || compareErr != nil || !equal {
		t.Fatalf("active found=%v equal=%v err=%v", found, equal, compareErr)
	}
	if authority.holder.Current().Generation() != next.Generation() {
		t.Fatalf("holder generation=%d want=%d",
			authority.holder.Current().Generation(), next.Generation())
	}
	select {
	case <-control.ShutdownRequired():
		t.Fatalf("same-route advance sealed authority: %v", control.TerminalError())
	default:
	}
}

func TestReplicatedCatalogRouteSeedTrackerCompletesLiveBindingHandoff(t *testing.T) {
	authority, client, genesis, current, descriptor := newRouteSeedCatalogAuthorityFixture(t)
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err := SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(
		context.Background(), path, genesis,
	)
	if err != nil {
		t.Fatal(err)
	}
	var rolloverCalls, completeCalls int
	var rolloverOld, rolloverNext ReplicatedRoute
	authority.rollover = func(
		_ context.Context, oldRoute, nextRoute ReplicatedRoute, nextSnapshot *Snapshot,
	) (ReplicatedCatalogSessionRolloverResult, error) {
		rolloverCalls++
		rolloverOld, rolloverNext = oldRoute, nextRoute
		nextSession := newLiveCatalogRolloverSession(t, authority, nextRoute, nextSnapshot)
		return ReplicatedCatalogSessionRolloverResult{
			Session: nextSession,
			Complete: func() error {
				completeCalls++
				return nil
			},
		}, nil
	}
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
	if err = authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicaReplacementTransition(
		current, manifest, current.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	err = authority.PublishReplicaReplacement(
		context.Background(), current.Generation(), next, grant,
	)
	if err != nil {
		t.Fatalf("binding-changing live publication=%v", err)
	}
	select {
	case <-control.ShutdownRequired():
		t.Fatalf("live binding handoff sealed authority: %v", control.TerminalError())
	default:
	}
	if rolloverCalls != 1 || completeCalls != 1 ||
		!sameReplicatedCatalogRoute(rolloverOld, authority.route) ||
		!sameReplicatedCatalogRoute(rolloverNext, catalogRouteFromSnapshot(t, next)) {
		t.Fatalf("handoff callbacks=%d/%d old=%+v next=%+v", rolloverCalls, completeCalls, rolloverOld, rolloverNext)
	}
	state, err := LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	active, activeFound := state.Active()
	_, pendingFound := state.Pending()
	activeEqual, activeErr := equalCatalogSnapshots(active, next)
	if !activeFound || pendingFound || activeErr != nil || !activeEqual {
		t.Fatalf("completed handoff active=%v pending=%v equal=%v error=%v",
			activeFound, pendingFound, activeEqual, activeErr)
	}
	if authority.holder.Current().Generation() != next.Generation() {
		t.Fatalf("live binding handoff holder generation=%d want=%d",
			authority.holder.Current().Generation(), next.Generation())
	}
	if !sameReplicatedCatalogRoute(authority.session.route, catalogRouteFromSnapshot(t, next)) {
		t.Fatal("authority retained predecessor session after live handoff")
	}

	// Complete the first replacement's post-remove proof and revoke its one-use
	// grant before the next move. The route remains live throughout this extra
	// catalog generation.
	nextRoute := catalogRouteFromSnapshot(t, next)
	client.mu.Lock()
	client.state.Fence.MemberID = nextRoute.Replicas[0].Member
	client.state.Fence.StoreID = nextRoute.Replicas[0].StoreID
	client.state.Fence.NodeIncarnation = nextRoute.Replicas[0].NodeIncarnation
	client.state.Fence.Command = nextRoute.Command
	client.state.LeaderID = nextRoute.Replicas[0].Member
	client.state.Fence.Term++
	client.mu.Unlock()
	version, ok := replicaSetVersionForGroup(next, grant.Group)
	if !ok {
		t.Fatal("first replacement fence missing")
	}
	postRemove, err := BuildReplicaReplacementPostRemoveTransition(
		next, next.Generation()+1, grant, version+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacementPostRemove(
		context.Background(), next.Generation(), postRemove, grant, version+1,
	); err != nil {
		t.Fatalf("first post-remove proof=%v", err)
	}
	// The in-memory shard mock does not apply the catalog command's fence to
	// its probe state automatically. PublishPostRemove first runs against the
	// predecessor fence and then exposes the successor cut; update the probe
	// state before the next linearizable read so Finalize observes that exact
	// post-remove authority.
	postRemoveRoute := catalogRouteFromSnapshot(t, postRemove)
	client.mu.Lock()
	client.state.Fence.MemberID = postRemoveRoute.Replicas[0].Member
	client.state.Fence.StoreID = postRemoveRoute.Replicas[0].StoreID
	client.state.Fence.NodeIncarnation = postRemoveRoute.Replicas[0].NodeIncarnation
	client.state.Fence.Command = postRemoveRoute.Command
	client.state.LeaderID = postRemoveRoute.Replicas[0].Member
	client.state.Fence.Term++
	client.mu.Unlock()
	if err = authority.FinalizeReplicaReplacement(context.Background(), grant); err != nil {
		t.Fatalf("first grant finalization=%v", err)
	}

	// A second certified membership move must use the new exact session and
	// journal. The predecessor completion record is not a one-shot restart bit.
	base := postRemove
	nextDescriptor := base.ReplicatedShardDescriptors()[0]
	secondGrant := testReplicatedMembershipGrant(nextDescriptor.Group)
	secondGrant.TransitionID[0]++
	secondGrant.MetadataEpoch++
	secondGrant.CatalogGeneration = base.Generation()
	secondGrant.InitialReplicaSetVersion = nextDescriptor.Command.ReplicaSetVersion
	secondGrant.InitialVoters = [3]uint64{2, 3, 4}
	secondGrant.InitialRosterDigest = replicatedCatalogInitialRosterDigest(base, 0)
	secondGrant.InitialDescriptorDigest = replicatedCatalogInitialDescriptorDigest(base, 0)
	secondGrant.SourceMember = 2
	secondGrant.TargetMember = 5
	secondGrant.TargetNode = [16]byte{5}
	currentManifest, ok := base.Manifest(nextDescriptor.Distribution)
	if !ok {
		t.Fatal("second replacement manifest missing")
	}
	ordinal, metadata := manifestShardOrdinal(currentManifest, nextDescriptor.Shard)
	if ordinal < 0 {
		t.Fatal("second replacement shard missing")
	}
	secondManifest, err := currentManifest.ReplaceShardLeader(
		ordinal, currentManifest.Version()+1, 1, "ep-a", metadata.Epoch+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	secondTarget := ReplicatedReplicaDescriptor{
		Member: 5, Node: [16]byte{5}, StoreID: [16]byte{15}, NodeIncarnation: 25,
		Endpoint: "ep-a", NativeEndpoint: "ep-a-native", ControlEndpoint: "ep-a-control",
	}
	secondCommand := nextDescriptor.Command
	secondCommand.ReplicaSetVersion += 3
	secondCommand.OwnershipEpoch++
	secondCommand.RoutingVersion++
	secondCommand.RouteGeneration++
	secondNext, err := BuildReplicaReplacementTransition(
		base, secondManifest, base.Generation()+1, secondGrant, secondTarget, secondCommand,
	)
	if err != nil {
		t.Fatal(err)
	}
	secondRoute := catalogRouteFromSnapshot(t, secondNext)
	if !replicatedCatalogCertifiesInitialGrant(base, secondGrant) {
		t.Fatalf("second grant is not certified by base snapshot: grant=%+v descriptor=%+v", secondGrant, nextDescriptor)
	}
	if err = authority.PublishMembershipGrant(context.Background(), secondGrant); err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(
		context.Background(), base.Generation(), secondNext, secondGrant,
	); err != nil {
		t.Fatalf("second live binding handoff=%v", err)
	}
	// The first move, its post-remove fence cut, and the second move each
	// advance the command-bound session. All three require their own exact
	// journal handoff.
	if rolloverCalls != 3 || completeCalls != 3 {
		t.Fatalf("repeated handoff callbacks=%d/%d", rolloverCalls, completeCalls)
	}
	client.mu.Lock()
	client.state.Fence.MemberID = secondRoute.Replicas[0].Member
	client.state.Fence.StoreID = secondRoute.Replicas[0].StoreID
	client.state.Fence.NodeIncarnation = secondRoute.Replicas[0].NodeIncarnation
	client.state.Fence.Command = secondRoute.Command
	client.state.LeaderID = secondRoute.Replicas[0].Member
	client.state.Fence.Term++
	client.mu.Unlock()
	active, activeFound = mustLoadReplicatedCatalogRouteSeedActive(t, path)
	activeEqual, activeErr = equalCatalogSnapshots(active, secondNext)
	if !activeFound || activeErr != nil || !activeEqual ||
		authority.holder.Current().Generation() != secondNext.Generation() {
		t.Fatalf("second handoff active=%v found=%v equal=%v err=%v holder=%d",
			active, activeFound, activeEqual, activeErr, authority.holder.Current().Generation())
	}
}

func TestReplicatedCatalogRouteSeedAddressOnlyAdvancePrecedesLiveHandoff(t *testing.T) {
	authority, _, genesis, current, descriptor := newRouteSeedCatalogAuthorityFixture(t)
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err := SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(t.Context(), path, genesis)
	if err != nil {
		t.Fatal(err)
	}
	endpoints := make(map[distribution.EndpointID]string, len(current.endpoints))
	for endpoint, address := range current.endpoints {
		endpoints[endpoint] = address
	}
	endpoints["ep-a-native"] = "127.0.0.1:7199"
	next, err := NewSnapshotWithReplicatedMetadata(
		current.config, endpoints, current.Generation()+1, nil, nil,
		[]ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.Publish(t.Context(), current.Generation(), next); err != nil {
		t.Fatalf("address-only route advance=%v", err)
	}
	nextRoute := catalogRouteFromSnapshot(t, next)
	if !sameReplicatedCatalogRoute(authority.session.route, nextRoute) {
		t.Fatal("active session retained predecessor reachability after address-only advance")
	}
	if sameReplicatedCatalogRoute(authority.route, nextRoute) {
		t.Fatal("immutable authority bootstrap unexpectedly changed")
	}
	select {
	case <-control.ShutdownRequired():
		t.Fatalf("address-only advance sealed authority: %v", control.TerminalError())
	default:
	}

	var rolloverCalls int
	authority.rollover = func(
		_ context.Context, oldRoute, nextRoute ReplicatedRoute, nextSnapshot *Snapshot,
	) (ReplicatedCatalogSessionRolloverResult, error) {
		rolloverCalls++
		return ReplicatedCatalogSessionRolloverResult{
			Session: newLiveCatalogRolloverSession(t, authority, nextRoute, nextSnapshot),
		}, nil
	}
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, next, next.ReplicatedShardDescriptors()[0])
	if err = authority.PublishMembershipGrant(t.Context(), grant); err != nil {
		t.Fatal(err)
	}
	nextBinding, err := BuildReplicaReplacementTransition(
		next, manifest, next.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(t.Context(), next.Generation(), nextBinding, grant); err != nil {
		t.Fatalf("handoff after address-only advance=%v", err)
	}
	if rolloverCalls != 1 || authority.holder.Current().Generation() != nextBinding.Generation() {
		t.Fatalf("handoff after address-only callbacks=%d holder=%d", rolloverCalls, authority.holder.Current().Generation())
	}
}

func TestReplicatedCatalogRouteSeedTrackerRefusesHolderPublishOnStageFailure(t *testing.T) {
	authority, _, genesis, current, descriptor := newRouteSeedCatalogAuthorityFixture(t)
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err := SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(
		context.Background(), path, genesis,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(path+replicatedCatalogRouteSeedCandidateSuffix, 0o700); err != nil {
		t.Fatal(err)
	}
	next, err := NewSnapshotWithReplicatedMetadata(
		current.config, current.endpoints, current.Generation()+1, nil, nil,
		[]ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.Publish(context.Background(), current.Generation(), next); err == nil {
		t.Fatal("invalid pending entry did not fail closed")
	}
	select {
	case <-control.ShutdownRequired():
	default:
		t.Fatal("route-seed durability failure did not signal shutdown")
	}
	if authority.holder.Current().Generation() != current.Generation() {
		t.Fatal("uncertain local durability advanced holder")
	}
}

func TestReplicatedCatalogRouteSeedLockedCheckRejectsPreauthorizedWaiter(t *testing.T) {
	authority, _, genesis, current, _ := newRouteSeedCatalogAuthorityFixture(t)
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err := SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	if _, err := authority.InstallReplicatedCatalogRouteSeed(
		context.Background(), path, genesis,
	); err != nil {
		t.Fatal(err)
	}
	authority.mu.Lock()
	authorized := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		if _, err := authority.authorizedContext(context.Background()); err != nil {
			done <- err
			return
		}
		close(authorized)
		authority.mu.Lock()
		defer authority.mu.Unlock()
		done <- authority.requireRouteSeedServingLocked()
	}()
	<-authorized
	tracker := authority.routeSeed.Load()
	if err := tracker.fail(ErrReplicatedCatalogRouteRestartRequired); !errors.Is(
		err, ErrReplicatedCatalogRouteRestartRequired,
	) {
		t.Fatal(err)
	}
	authority.mu.Unlock()
	if err := <-done; !errors.Is(err, ErrReplicatedCatalogRouteRestartRequired) {
		t.Fatalf("preauthorized waiter crossed terminal lock=%v", err)
	}
}

func mustLoadReplicatedCatalogRouteSeedActive(
	t testing.TB,
	path string,
) (*Snapshot, bool) {
	t.Helper()
	state, err := LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	return state.Active()
}

func TestReplicatedMembershipGrantCatalogWitnessClosesStaleInterleaving(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	grant := testReplicatedMembershipGrant(authority.route.Group)
	grant.InitialRosterDigest = replicatedCatalogInitialRosterDigest(current, 0)
	grant.InitialDescriptorDigest = replicatedCatalogInitialDescriptorDigest(current, 0)
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	next, err := NewSnapshotWithReplicatedMetadata(config, endpoints, current.Generation()+1,
		nil, nil, []ReplicatedShardDescriptor{descriptor})
	if err != nil {
		t.Fatal(err)
	}
	secondSession, err := NewNativeSession(NativeSessionOptions{
		Executor: authority.executor, Route: authority.route,
		Distribution: string(ReplicatedCatalogDistribution), Shard: string(ReplicatedCatalogShard),
		Tenant: []byte("control-plane"), ClientID: replication.ID128{0x72},
		Resolver:           BaseRelationResolver{Relation: authority.relation},
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: 4,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	authorized, err := serviceauthz.WithAuthority(context.Background(), authority.authority)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = secondSession.Open(authorized, 1<<50); err != nil {
		t.Fatal(err)
	}
	second, err := NewReplicatedCatalogAuthority(ReplicatedCatalogAuthorityOptions{
		Executor: authority.executor, Route: authority.route, Relation: authority.relation,
		Holder: NewCatalogHolder(current), Session: secondSession, Authority: authority.authority,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, pageKey := replicatedMembershipGrantKeys(grant.Group)
	client.onRead = func(key []byte) {
		if !bytes.Equal(key, pageKey[:]) {
			return
		}
		client.onRead = nil
		if publishErr := second.Publish(context.Background(), current.Generation(), next); publishErr != nil {
			t.Fatalf("interleaved catalog publication=%v", publishErr)
		}
	}
	if err = authority.PublishMembershipGrant(context.Background(), grant); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("stale interleaved grant=%v", err)
	}
	recordKey, _ := replicatedMembershipGrantKeys(grant.Group)
	if _, found := client.rows[string(recordKey[:])]; found {
		t.Fatal("stale witness conflict partially installed a grant record")
	}
}

func TestPublishReplicaReplacementAtomicallySettlesCatalogGrantAndPage(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	observer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(current), 0x80)
	_, _, descriptor := testReplicatedCatalogInput(t)
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
	if err := authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicaReplacementTransition(
		current, manifest, current.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	recordKey, pageKey := replicatedMembershipGrantKeys(grant.Group)
	if _, found := client.rows[string(recordKey[:])]; !found {
		t.Fatal("grant record was not installed")
	}
	if _, found := client.rows[string(pageKey[:])]; !found {
		t.Fatal("grant occupancy page was not installed")
	}
	other := grant.Group
	foundCollision := false
	for candidate := uint64(1); candidate < 1<<20; candidate++ {
		other.GroupID[8] = byte(candidate)
		other.GroupID[9] = byte(candidate >> 8)
		other.GroupID[10] = byte(candidate >> 16)
		_, otherPage := replicatedMembershipGrantKeys(other)
		if other != grant.Group && otherPage == pageKey {
			foundCollision = true
			break
		}
	}
	if !foundCollision {
		t.Fatal("could not construct a deterministic occupancy-page collision")
	}
	groups := []raftmember.GroupKey{grant.Group, other}
	sort.Slice(groups, func(left, right int) bool {
		return compareMembershipGrantGroup(groups[left], groups[right]) < 0
	})
	pageBytes, err := appendReplicatedMembershipGrantPage(nil, pageKey.bucket(), groups)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(pageKey[:])] = pageBytes

	client.unknownNext = true
	err = authority.PublishReplicaReplacement(
		context.Background(), current.Generation(), next, grant,
	)
	if !errors.Is(err, ErrReplicatedCatalogPending) || !authority.session.Status().Pending {
		t.Fatalf("unknown final publication err=%v pending=%v", err, authority.session.Status().Pending)
	}
	if refreshed, refreshErr := observer.Read(context.Background()); refreshErr != nil ||
		refreshed.Generation() != next.Generation() {
		t.Fatalf("observer refresh across unknown response=%v err=%v", refreshed, refreshErr)
	}
	retained := authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(retained, client.unknownCommand) {
		t.Fatal("final replacement retry changed its exact command bytes")
	}
	if authority.holder.Current().Generation() != next.Generation() {
		t.Fatalf("published generation=%d want=%d",
			authority.holder.Current().Generation(), next.Generation())
	}
	retainedGrant, found := client.rows[string(recordKey[:])]
	if !found {
		t.Fatal("catalog publication revoked source-removal authority")
	}
	openedGrant, grantErr := openReplicatedMembershipGrant(retainedGrant)
	if grantErr != nil || openedGrant != grant {
		t.Fatalf("retained grant=%+v err=%v", openedGrant, grantErr)
	}
	receiptKey, receiptPageKey := replicatedReplicaReplacementReceiptKeys(grant.Group)
	receiptRaw, found := client.rows[string(receiptKey[:])]
	if !found {
		t.Fatal("completed replacement did not retain its distinct receipt")
	}
	receipt, receiptErr := openReplicaReplacementReceipt(receiptRaw)
	if receiptErr != nil || receipt.Grant != grant ||
		receipt.OldGeneration != current.Generation() ||
		receipt.NewGeneration != next.Generation() {
		t.Fatalf("replacement receipt=%+v err=%v", receipt, receiptErr)
	}
	remainingPage, found := client.rows[string(pageKey[:])]
	if !found {
		t.Fatal("shared grant occupancy page was deleted")
	}
	remaining, err := openReplicatedMembershipGrantPage(pageKey.bucket(), remainingPage)
	if err != nil || len(remaining) != 2 || remaining[0] != groups[0] ||
		remaining[1] != groups[1] {
		t.Fatalf("remaining occupancy groups=%+v err=%v", remaining, err)
	}
	receiptPageRaw, found := client.rows[string(receiptPageKey[:])]
	if !found {
		t.Fatal("replacement receipt occupancy page is missing")
	}
	receiptGroups, err := openReplicaReplacementReceiptPage(
		receiptPageKey.bucket(), receiptPageRaw,
	)
	if err != nil || len(receiptGroups) != 1 || receiptGroups[0] != grant.Group {
		t.Fatalf("receipt occupancy=%+v err=%v", receiptGroups, err)
	}
	if grantResult, found, readErr := authority.ReadMembershipGrant(
		context.Background(), grant.Group,
	); readErr != nil || !found || grantResult != grant {
		t.Fatalf("grant before source removal=%+v found=%v err=%v", grantResult, found, readErr)
	}

	publishedVersion, ok := replicaSetVersionForGroup(next, grant.Group)
	if !ok {
		t.Fatal("published replica-set fence is missing")
	}
	postRemoveVersion := publishedVersion + 2
	postRemove, err := BuildReplicaReplacementPostRemoveTransition(
		next, next.Generation()+1, grant, postRemoveVersion,
	)
	if err != nil {
		t.Fatal(err)
	}
	client.unknownNext = true
	err = authority.PublishReplicaReplacementPostRemove(
		context.Background(), next.Generation(), postRemove, grant, postRemoveVersion,
	)
	if !errors.Is(err, ErrReplicatedCatalogPending) || !authority.session.Status().Pending {
		t.Fatalf("unknown post-remove publication err=%v pending=%v", err, authority.session.Status().Pending)
	}
	if refreshed, refreshErr := observer.Read(context.Background()); refreshErr != nil ||
		refreshed.Generation() != postRemove.Generation() {
		t.Fatalf("observer post-remove refresh=%v err=%v", refreshed, refreshErr)
	}
	postRemoveCommand := authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(postRemoveCommand, client.unknownCommand) {
		t.Fatal("post-remove retry changed its exact command bytes")
	}
	if grantResult, found, readErr := authority.ReadMembershipGrant(
		context.Background(), grant.Group,
	); readErr != nil || !found || grantResult != grant {
		t.Fatalf("grant at post-remove fence=%+v found=%v err=%v", grantResult, found, readErr)
	}
	receipt, receiptErr = openReplicaReplacementReceipt(client.rows[string(receiptKey[:])])
	if receiptErr != nil || receipt.PostRemoveGeneration != postRemove.Generation() ||
		receipt.PostRemoveReplicaSetVersion != postRemoveVersion {
		t.Fatalf("post-remove receipt=%+v err=%v", receipt, receiptErr)
	}

	client.unknownNext = true
	err = authority.FinalizeReplicaReplacement(context.Background(), grant)
	if !errors.Is(err, ErrReplicatedCatalogPending) || !authority.session.Status().Pending {
		t.Fatalf("unknown finalization err=%v pending=%v", err, authority.session.Status().Pending)
	}
	finalizeCommand := authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(finalizeCommand, client.unknownCommand) {
		t.Fatal("replacement finalization retry changed exact command bytes")
	}
	if _, found = client.rows[string(recordKey[:])]; found {
		t.Fatal("finalized replacement retained active grant")
	}
	remainingPage, found = client.rows[string(pageKey[:])]
	if !found {
		t.Fatal("finalization deleted shared active-grant page")
	}
	remaining, err = openReplicatedMembershipGrantPage(pageKey.bucket(), remainingPage)
	if err != nil || len(remaining) != 1 || remaining[0] != other {
		t.Fatalf("final active occupancy=%+v err=%v", remaining, err)
	}
	if _, found = client.rows[string(receiptKey[:])]; !found {
		t.Fatal("finalization deleted replacement receipt")
	}
	if grantResult, found, readErr := authority.ReadMembershipGrant(
		context.Background(), grant.Group,
	); readErr != nil || found || grantResult != (membershipgrant.Grant{}) {
		t.Fatalf("grant after finalization=%+v found=%v err=%v", grantResult, found, readErr)
	}

	// A later move of the same group reuses its one receipt row and occupancy
	// slot; it neither grows the directory nor trusts the prior certificate for
	// the new transition.
	receiptPageBefore := append([]byte(nil), client.rows[string(receiptPageKey[:])]...)
	secondDescriptor := postRemove.replicatedDescriptors()[0]
	secondGrant := testReplicatedMembershipGrant(secondDescriptor.Group)
	secondGrant.TransitionID[0]++
	secondGrant.MetadataEpoch++
	secondGrant.CatalogGeneration = postRemove.Generation()
	secondGrant.InitialReplicaSetVersion = secondDescriptor.Command.ReplicaSetVersion
	secondGrant.InitialVoters = [3]uint64{2, 3, 4}
	secondGrant.InitialRosterDigest = replicatedCatalogInitialRosterDigest(postRemove, 0)
	secondGrant.InitialDescriptorDigest = replicatedCatalogInitialDescriptorDigest(postRemove, 0)
	secondGrant.SourceMember = 2
	secondGrant.TargetMember = 5
	secondGrant.TargetNode = [16]byte{5}
	currentManifest, ok := postRemove.Manifest(secondDescriptor.Distribution)
	if !ok {
		t.Fatal("second replacement manifest missing")
	}
	shardOrdinal, metadata := manifestShardOrdinal(currentManifest, secondDescriptor.Shard)
	secondManifest, err := currentManifest.ReplaceShardLeader(
		shardOrdinal, currentManifest.Version()+1, 1, "ep-a", metadata.Epoch+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	secondTarget := ReplicatedReplicaDescriptor{
		Member: 5, Node: [16]byte{5}, StoreID: [16]byte{15}, NodeIncarnation: 25,
		Endpoint: "ep-a", NativeEndpoint: "ep-a-native", ControlEndpoint: "ep-a-control",
	}
	secondCommand := secondDescriptor.Command
	secondCommand.ReplicaSetVersion += 3
	secondCommand.OwnershipEpoch++
	secondCommand.RoutingVersion++
	secondCommand.RouteGeneration++
	secondNext, err := BuildReplicaReplacementTransition(
		postRemove, secondManifest, postRemove.Generation()+1, secondGrant, secondTarget, secondCommand,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishMembershipGrant(context.Background(), secondGrant); err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(
		context.Background(), postRemove.Generation(), secondNext, secondGrant,
	); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(receiptPageBefore, client.rows[string(receiptPageKey[:])]) {
		t.Fatal("repeated replacement rewrote stable receipt occupancy")
	}
	secondReceipt, err := openReplicaReplacementReceipt(client.rows[string(receiptKey[:])])
	if err != nil || secondReceipt.Grant != secondGrant ||
		secondReceipt.NewGeneration != secondNext.Generation() {
		t.Fatalf("second receipt=%+v err=%v", secondReceipt, err)
	}
}

func TestReplicaReplacementCommittedHeadLetsConcurrentStaleGatewaysRefresh(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	first := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(current), 0x81)
	second := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(current), 0x82)
	skipper := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(current), 0x84)
	_, _, descriptor := testReplicatedCatalogInput(t)
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
	if err := authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicaReplacementTransition(
		current, manifest, current.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(
		context.Background(), current.Generation(), next, grant,
	); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(2)
	errorsByGateway := make([]error, 2)
	for index, peer := range []*ReplicatedCatalogAuthority{first, second} {
		go func(index int, peer *ReplicatedCatalogAuthority) {
			defer wait.Done()
			<-start
			refreshed, refreshErr := peer.Read(context.Background())
			if refreshErr == nil && refreshed.Generation() != next.Generation() {
				refreshErr = ErrReplicatedCatalogConflict
			}
			errorsByGateway[index] = refreshErr
		}(index, peer)
	}
	close(start)
	wait.Wait()
	for index, refreshErr := range errorsByGateway {
		if refreshErr != nil {
			t.Fatalf("gateway %d refresh=%v", index, refreshErr)
		}
	}
	version, ok := replicaSetVersionForGroup(next, grant.Group)
	if !ok {
		t.Fatal("replacement fence is missing")
	}
	post, err := BuildReplicaReplacementPostRemoveTransition(
		next, next.Generation()+1, grant, version+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacementPostRemove(
		context.Background(), next.Generation(), post, grant, version+2,
	); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("mismatched observed replica-set fence=%v", err)
	}
	if err = authority.PublishReplicaReplacementPostRemove(
		context.Background(), next.Generation(), post, grant, version+1,
	); err != nil {
		t.Fatal(err)
	}
	start = make(chan struct{})
	wait.Add(2)
	for index, peer := range []*ReplicatedCatalogAuthority{first, second} {
		go func(index int, peer *ReplicatedCatalogAuthority) {
			defer wait.Done()
			<-start
			refreshed, refreshErr := peer.Read(context.Background())
			if refreshErr == nil && refreshed.Generation() != post.Generation() {
				refreshErr = ErrReplicatedCatalogConflict
			}
			errorsByGateway[index] = refreshErr
		}(index, peer)
	}
	close(start)
	wait.Wait()
	for index, refreshErr := range errorsByGateway {
		if refreshErr != nil {
			t.Fatalf("gateway %d post-remove refresh=%v", index, refreshErr)
		}
	}
	if observed, err := skipper.Read(context.Background()); err != nil || observed.Generation() != post.Generation() {
		t.Fatalf("gateway cannot catch up across two committed cuts: %v", err)
	}
}

func TestReplicaReplacementPostRemoveRejectsFenceDriftAndStaleObservation(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	_, _, descriptor := testReplicatedCatalogInput(t)
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
	if err := authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicaReplacementTransition(
		current, manifest, current.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(
		context.Background(), current.Generation(), next, grant,
	); err != nil {
		t.Fatal(err)
	}
	version, ok := replicaSetVersionForGroup(next, grant.Group)
	if !ok {
		t.Fatal("replacement fence is missing")
	}
	if _, err = BuildReplicaReplacementPostRemoveTransition(
		next, next.Generation()+1, grant, version,
	); err == nil {
		t.Fatal("stale replica-set observation was accepted")
	}
	post, err := BuildReplicaReplacementPostRemoveTransition(
		next, next.Generation()+1, grant, version+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	postRaw, err := appendReplicatedCatalogDocument(nil, post, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	postPayload, err := openTypedControlPlaneDocument(
		postRaw, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes,
	)
	if err != nil {
		t.Fatal(err)
	}
	drifted, err := OpenSnapshotDocument(postPayload)
	if err != nil {
		t.Fatal(err)
	}
	drifted.replicatedShards[0].command.OwnershipEpoch++
	if err = authority.PublishReplicaReplacementPostRemove(
		context.Background(), next.Generation(), drifted, grant, version+1,
	); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("post-remove command-fence drift=%v", err)
	}
	if authority.holder.Current().Generation() != next.Generation() {
		t.Fatal("rejected post-remove transition advanced holder")
	}
}

func TestReplicaReplacementRefreshRequiresExactCommittedCut(t *testing.T) {
	for _, stage := range []string{"pre-remove", "post-remove"} {
		for _, corruption := range []string{"missing-witness", "corrupt-witness", "stale-witness", "missing-genesis", "corrupt-genesis"} {
			t.Run(stage+"/"+corruption, func(t *testing.T) {
				authority, client, current := newCatalogAuthorityFixture(t)
				peer := newCatalogAuthorityPeer(t, authority, NewCatalogHolder(current), 0x83)
				_, _, descriptor := testReplicatedCatalogInput(t)
				grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
				if err := authority.PublishMembershipGrant(t.Context(), grant); err != nil {
					t.Fatal(err)
				}
				oldWitness := bytes.Clone(client.rows[string(replicatedCatalogHeadWitnessKey)])
				next, err := BuildReplicaReplacementTransition(current, manifest, current.Generation()+1, grant, target, command)
				if err != nil {
					t.Fatal(err)
				}
				if err = authority.PublishReplicaReplacement(t.Context(), current.Generation(), next, grant); err != nil {
					t.Fatal(err)
				}
				if stage == "post-remove" {
					version, _ := replicaSetVersionForGroup(next, grant.Group)
					post, err := BuildReplicaReplacementPostRemoveTransition(next, next.Generation()+1, grant, version+1)
					if err != nil {
						t.Fatal(err)
					}
					if err = authority.PublishReplicaReplacementPostRemove(t.Context(), next.Generation(), post, grant, version+1); err != nil {
						t.Fatal(err)
					}
				}
				key := string(replicatedCatalogHeadWitnessKey)
				if strings.HasSuffix(corruption, "genesis") {
					key = string(replicatedCatalogGenesisKey)
				}
				switch {
				case strings.HasPrefix(corruption, "missing"):
					delete(client.rows, key)
				case corruption == "stale-witness":
					client.rows[key] = oldWitness
				default:
					raw := bytes.Clone(client.rows[key])
					raw[len(raw)-2] ^= 1
					client.rows[key] = raw
				}
				if _, err = peer.Read(t.Context()); !errors.Is(err, ErrReplicatedCatalogConflict) {
					t.Fatalf("refresh accepted corrupt committed cut: %v", err)
				}
				if peer.holder.Current().Generation() != current.Generation() {
					t.Fatal("failed proof validation changed holder")
				}
			})
		}
	}
}

func TestReplicaReplacementReceiptIsCanonicalAndBounded(t *testing.T) {
	if maxReplicatedMembershipLifecycleBytes != 28<<20 {
		t.Fatal("membership lifecycle retention bound drifted")
	}
	authority, client, current := newCatalogAuthorityFixture(t)
	_, _, descriptor := testReplicatedCatalogInput(t)
	grant, manifest, target, command := testCertifiedReplicaReplacement(t, current, descriptor)
	if err := authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicaReplacementTransition(
		current, manifest, current.Generation()+1, grant, target, command,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacement(
		context.Background(), current.Generation(), next, grant,
	); err != nil {
		t.Fatal(err)
	}
	key, _ := replicatedReplicaReplacementReceiptKeys(grant.Group)
	raw := client.rows[string(key[:])]
	receipt, err := openReplicaReplacementReceipt(raw)
	if err != nil || len(raw) == 0 || len(raw) > maxReplicatedReplicaReplacementReceiptBytes {
		t.Fatalf("receipt bytes=%d value=%+v err=%v", len(raw), receipt, err)
	}
	canonical, err := appendReplicaReplacementReceiptRecord(nil, receipt)
	if err != nil || !bytes.Equal(raw, canonical) {
		t.Fatalf("receipt is not canonical: err=%v", err)
	}
	if _, err = openReplicaReplacementReceipt(append(append([]byte(nil), raw...), ' ')); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("trailing receipt=%v", err)
	}
	version, ok := replicaSetVersionForGroup(next, grant.Group)
	if !ok {
		t.Fatal("replacement fence is missing")
	}
	post, err := BuildReplicaReplacementPostRemoveTransition(
		next, next.Generation()+1, grant, version+1,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.PublishReplicaReplacementPostRemove(
		context.Background(), next.Generation(), post, grant, version+1,
	); err != nil {
		t.Fatal(err)
	}
	raw = client.rows[string(key[:])]
	receipt, err = openReplicaReplacementReceipt(raw)
	if err != nil || len(raw) > maxReplicatedReplicaReplacementReceiptBytes ||
		receipt.PostRemoveGeneration != post.Generation() {
		t.Fatalf("extended receipt bytes=%d value=%+v err=%v", len(raw), receipt, err)
	}
	canonical, err = appendReplicaReplacementReceiptRecord(nil, receipt)
	if err != nil || !bytes.Equal(raw, canonical) {
		t.Fatalf("extended receipt is not canonical: err=%v", err)
	}
}

func TestReplicatedCatalogHeadWitnessCanonicalAndFailClosed(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	head := client.rows[string(replicatedCatalogHeadKey)]
	witness := client.rows[string(replicatedCatalogHeadWitnessKey)]
	canonical, err := appendReplicatedCatalogHeadWitness(nil, current.Generation(), head)
	if err != nil || !bytes.Equal(canonical, witness) {
		t.Fatalf("canonical witness=%x err=%v", canonical, err)
	}
	if err = validateReplicatedCatalogHeadWitness(append(append([]byte(nil), witness...), ' '),
		current.Generation(), head); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("trailing witness=%v", err)
	}
	client.rows[string(replicatedCatalogHeadWitnessKey)] = append([]byte(nil), witness...)
	client.rows[string(replicatedCatalogHeadWitnessKey)][len(witness)-2] ^= 1
	if _, err = authority.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("corrupt witness read=%v", err)
	}
	delete(client.rows, string(replicatedCatalogHeadWitnessKey))
	if _, err = authority.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("missing witness read=%v", err)
	}
}

func TestReplicatedMembershipGrantCanonicalCASUnknownRetryAndRevoke(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	grant := testReplicatedMembershipGrant(authority.route.Group)
	grant.InitialRosterDigest = replicatedCatalogInitialRosterDigest(current, 0)
	grant.InitialDescriptorDigest = replicatedCatalogInitialDescriptorDigest(current, 0)
	raw, err := appendReplicatedMembershipGrant(nil, grant)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openReplicatedMembershipGrant(raw)
	if err != nil || opened != grant {
		t.Fatalf("opened=%+v err=%v", opened, err)
	}
	again, err := appendReplicatedMembershipGrant(nil, opened)
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatal("membership grant encoding is not unique")
	}
	if _, err = openReplicatedMembershipGrant(append(append([]byte(nil), raw...), ' ')); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("trailing grant bytes=%v", err)
	}
	staleCatalog := grant
	staleCatalog.CatalogGeneration--
	if err = authority.PublishMembershipGrant(context.Background(), staleCatalog); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("stale catalog grant=%v", err)
	}
	foreignGroup := grant
	foreignGroup.Group.GroupID[0] ^= 0xff
	if err = authority.PublishMembershipGrant(context.Background(), foreignGroup); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("foreign group grant=%v", err)
	}

	client.unknownNext = true
	err = authority.PublishMembershipGrant(context.Background(), grant)
	if !errors.Is(err, ErrReplicatedCatalogPending) {
		t.Fatalf("unknown grant install=%v", err)
	}
	pending := authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pending, client.unknownCommand) {
		t.Fatal("grant install retry changed command bytes")
	}
	loaded, found, err := authority.ReadMembershipGrant(context.Background(), grant.Group)
	if err != nil || !found || loaded != grant {
		t.Fatalf("loaded=%+v found=%t err=%v", loaded, found, err)
	}
	if err = authority.PublishMembershipGrant(context.Background(), grant); err != nil {
		t.Fatalf("same grant refresh=%v", err)
	}
	recordKey, _ := replicatedMembershipGrantKeys(grant.Group)
	staleRetained := grant
	staleRetained.CatalogGeneration--
	staleRaw, encodeErr := appendReplicatedMembershipGrant(nil, staleRetained)
	if encodeErr != nil {
		t.Fatal(encodeErr)
	}
	client.rows[string(recordKey[:])] = staleRaw
	if _, _, err = authority.ReadMembershipGrant(context.Background(), grant.Group); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("stale retained grant read=%v", err)
	}
	client.rows[string(recordKey[:])] = raw
	foreign := grant
	foreign.MetadataEpoch++
	if err = authority.PublishMembershipGrant(context.Background(), foreign); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("foreign live grant=%v", err)
	}
	if err = authority.RevokeMembershipGrant(context.Background(), foreign); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("foreign revoke=%v", err)
	}
	client.unknownNext = true
	if err = authority.RevokeMembershipGrant(context.Background(), grant); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("unproved durable revoke=%v", err)
	}
	if authority.session.Status().Pending || client.unknownNext == false {
		t.Fatal("fail-closed revoke proposed a command")
	}
	if loaded, found, err = authority.ReadMembershipGrant(context.Background(), grant.Group); err != nil || !found || loaded != grant {
		t.Fatalf("retained after failed revoke=%+v found=%t err=%v", loaded, found, err)
	}
}

func TestReplicatedMembershipGrantPageBoundOrderAndCanonicality(t *testing.T) {
	group := raftmember.GroupKey{TopologyRecoveryEpoch: 3}
	group.ClusterID[0], group.ClusterIncarnation[0] = 1, 2
	group.ShardIncarnation[0], group.GroupID[0] = 4, 5
	base := testReplicatedMembershipGrant(group)
	const pageIndex = byte(0)
	groups := make([]raftmember.GroupKey, 0, maxReplicatedMembershipGrantsPerPage+1)
	for candidate := 1; len(groups) <= maxReplicatedMembershipGrantsPerPage; candidate++ {
		group := base.Group
		group.GroupID = [16]byte{byte(candidate >> 8), byte(candidate)}
		_, pageKey := replicatedMembershipGrantKeys(group)
		if pageKey.bucket() == pageIndex {
			groups = append(groups, group)
		}
	}
	sort.Slice(groups, func(left, right int) bool {
		return compareMembershipGrantGroup(groups[left], groups[right]) < 0
	})
	tooMany := append([]raftmember.GroupKey(nil), groups...)
	groups = groups[:maxReplicatedMembershipGrantsPerPage]
	raw, err := appendReplicatedMembershipGrantPage(nil, pageIndex, groups)
	if err != nil || len(raw) == 0 || len(raw) > maxReplicatedMembershipGrantPageBytes {
		t.Fatalf("bounded page bytes=%d err=%v", len(raw), err)
	}
	opened, err := openReplicatedMembershipGrantPage(pageIndex, raw)
	if err != nil || len(opened) != len(groups) {
		t.Fatalf("open count=%d err=%v", len(opened), err)
	}
	for index := range groups {
		if opened[index] != groups[index] {
			t.Fatalf("grant %d changed", index)
		}
		foundAt, found := findReplicatedMembershipGrantGroup(opened, groups[index])
		if !found || foundAt != index {
			t.Fatalf("lookup %d=(%d,%t)", index, foundAt, found)
		}
	}
	canonical, err := appendReplicatedMembershipGrantPage(nil, pageIndex, opened)
	if err != nil || !bytes.Equal(raw, canonical) {
		t.Fatal("directory encoding is not byte-unique")
	}
	if _, err = openReplicatedMembershipGrantPage(pageIndex,
		append(append([]byte(nil), raw...), ' ')); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("trailing directory bytes=%v", err)
	}
	if _, err = appendReplicatedMembershipGrantPage(nil, pageIndex, tooMany); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("65 grants=%v", err)
	}
	if _, err = appendReplicatedMembershipGrantPage(nil, pageIndex+1, groups); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("wrong hash page=%v", err)
	}
	duplicate := append([]raftmember.GroupKey(nil), groups...)
	duplicate[1] = duplicate[0]
	if _, err = appendReplicatedMembershipGrantPage(nil, pageIndex, duplicate); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("duplicate group=%v", err)
	}
	reordered := append([]raftmember.GroupKey(nil), groups...)
	reordered[0], reordered[1] = reordered[1], reordered[0]
	if _, err = appendReplicatedMembershipGrantPage(nil, pageIndex, reordered); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("reordered groups=%v", err)
	}
}

func testReplicatedMembershipGrant(group raftmember.GroupKey) membershipgrant.Grant {
	return membershipgrant.Grant{
		Group: group, TransitionID: [16]byte{0x91}, MetadataEpoch: 7,
		CatalogGeneration: 5, InitialReplicaSetVersion: 1,
		InitialVoters: [3]uint64{1, 2, 3}, InitialRosterDigest: [32]byte{1},
		InitialDescriptorDigest: [32]byte{2}, SourceMember: 1, TargetMember: 4,
		TargetNode: [16]byte{4},
	}
}

func (client *catalogAuthorityClient) DoReplicated(
	_ context.Context, _ ReplicatedEndpoint, request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Authority != client.wantAuthority ||
		request.Capability != serviceauthz.CapabilityTopology {
		return nil, errors.New("catalog request escaped exact topology authority")
	}
	if request.Operation == shardservice.ReplicatedProbe {
		client.mu.Lock()
		state := client.state
		client.mu.Unlock()
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: state,
		}, nil
	}
	if request.Operation == shardservice.ReplicatedReadLeader ||
		request.Operation == shardservice.ReplicatedReadFollower {
		client.mu.Lock()
		client.readMaximums = append(client.readMaximums, request.MaxValueBytes)
		onRead := client.onRead
		client.mu.Unlock()
		if onRead != nil {
			onRead(request.Key)
		}
		client.mu.Lock()
		value, found := client.rows[string(request.Key)]
		value = append([]byte(nil), value...)
		state := client.state
		onAfterRead := client.onAfterRead
		client.mu.Unlock()
		if onAfterRead != nil {
			onAfterRead(request.Key)
		}
		kind := shardservice.ReplicatedReadMissing
		if found {
			kind = shardservice.ReplicatedReadFound
		}
		return &shardservice.ReplicatedResponse{
			Kind: kind, HasState: true, State: state,
			ReadApplied: state.Applied, Value: value,
		}, nil
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	command, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	if command.AuthorityClass != replication.CommandAuthorityTopology {
		return nil, errors.New("catalog command lost authenticated topology identity")
	}
	if bytes.Equal(request.Command, client.unknownCommand) && len(client.unknownCompletion) != 0 {
		if client.holdUnknown {
			return nil, errors.New("replicated outcome remains unknown")
		}
		return catalogCompletionResponse(
			client.unknownState, client.unknownCompletion, request.Command,
		), nil
	}
	client.applied++
	applied := uint64(100) + client.applied
	resultCode := uint32(replicatedstate.ResultApplied)
	clientEpoch := command.ClientEpoch
	if command.Kind() == replication.CommandSessionOpen {
		resultCode = replicatedstate.ResultSessionOpened
		clientEpoch = applied
	} else if command.Kind() == replication.CommandMutationBatch {
		resultCode = client.apply(command)
	}
	completion, err := appendNativeSessionCompletion(nil, command, clientEpoch, applied, resultCode)
	if err != nil {
		return nil, err
	}
	client.state.Commit, client.state.Applied = applied, applied
	if client.unknownNext && command.Kind() == replication.CommandMutationBatch {
		client.unknownNext = false
		client.holdUnknown = true
		client.unknownCommand = append([]byte(nil), request.Command...)
		client.unknownCompletion = append([]byte(nil), completion...)
		client.unknownState = client.state
		return nil, errors.New("connection lost after replicated apply")
	}
	return catalogCompletionResponse(client.state, completion, request.Command), nil
}

func TestReplicatedCatalogAuthorityUsesRelationReadBoundAndLogicalRowBound(t *testing.T) {
	authority, client, _ := newCatalogAuthorityFixture(t)
	ids, err := authority.ReadOperationIDs(context.Background())
	if err != nil || len(ids) != 0 || len(client.readMaximums) == 0 ||
		client.readMaximums[len(client.readMaximums)-1] != uint32(maxReplicatedCatalogBytes) {
		t.Fatalf("empty directory ids=%v err=%v readMaximums=%v", ids, err, client.readMaximums)
	}
	client.rows[string(replicatedOperationDirectoryKey[:])] =
		make([]byte, maxReplicatedOperationDirectoryBytes+1)
	if _, err = authority.ReadOperationIDs(context.Background()); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("oversized logical directory error=%v", err)
	}
	operationID := [32]byte{1}
	operationKey := replicatedOperationKey(operationID)
	client.rows[string(operationKey[:])] = make([]byte, MaxReplicatedOperationBytes+1)
	if _, err = authority.ReadOperation(context.Background(), operationID); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("oversized logical operation error=%v", err)
	}
	for index, maximum := range client.readMaximums {
		if maximum != uint32(maxReplicatedCatalogBytes) {
			t.Fatalf("read %d maximum=%d, want relation maximum %d",
				index, maximum, maxReplicatedCatalogBytes)
		}
	}
}

func catalogCompletionResponse(
	state shardservice.ReplicatedMemberState, completion, command []byte,
) *shardservice.ReplicatedResponse {
	view, _ := replication.OpenCompletion(completion)
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: replicatedRequestDigest(command),
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: view.AppliedSequence,
			CompletionAppliedSequence: view.AppliedSequence, CompletionBytes: len(completion),
		}, Completion: append([]byte(nil), completion...),
	}
}

func (client *catalogAuthorityClient) apply(command replication.CommandView) uint32 {
	// Match the state machine's transactional batch: a later failed CAS
	// must not expose any earlier mutation from this command.
	staged := make(map[string][]byte, len(client.rows))
	for key, value := range client.rows {
		staged[key] = value
	}
	relations := command.RelationBatches()
	for relations.Next() {
		mutations := relations.Batch().Mutations()
		for mutations.Next() {
			mutation := mutations.Mutation()
			key := string(mutation.Key)
			current, found := staged[key]
			switch mutation.Kind {
			case replication.MutationPut:
				staged[key] = append([]byte(nil), mutation.Value...)
			case replication.MutationPutAbsentOrEqual:
				if found && !bytes.Equal(current, mutation.Value) {
					return replicatedstate.ResultIndexConflict
				}
				staged[key] = append([]byte(nil), mutation.Value...)
			case replication.MutationPutDigestEqual:
				digest := sha256.Sum256(current)
				if !found || uint64(len(current)) != mutation.ExpectedValueLength ||
					replication.Digest(digest) != mutation.ExpectedValueDigest {
					return replicatedstate.ResultIndexConflict
				}
				staged[key] = append([]byte(nil), mutation.Value...)
			case replication.MutationDeleteDigestEqual:
				if !found {
					continue
				}
				digest := sha256.Sum256(current)
				if uint64(len(current)) != mutation.ExpectedValueLength ||
					replication.Digest(digest) != mutation.ExpectedValueDigest {
					return replicatedstate.ResultIndexConflict
				}
				delete(staged, key)
			default:
				return replicatedstate.ResultInvalidDocument
			}
		}
	}
	client.rows = staged
	return replicatedstate.ResultApplied
}

func newRouteSeedCatalogAuthorityFixture(t *testing.T) (
	*ReplicatedCatalogAuthority,
	*catalogAuthorityClient,
	*Snapshot,
	*Snapshot,
	ReplicatedShardDescriptor,
) {
	t.Helper()
	leaders := []distribution.EndpointID{"ep-a", "ep-c", "ep-d"}
	manifest, err := distribution.NewManifest(
		ReplicatedCatalogDistribution, 1, []distribution.Shard{{
			ID: ReplicatedCatalogShard, AllocationGeneration: 1,
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			Leaders: leaders, Epoch: 1,
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name: ReplicatedCatalogDistribution, Arity: 1,
			MapperVersion: distribution.NativeMapperVersion,
		}},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"ep-a": "127.0.0.1:7001", "ep-a-native": "127.0.0.1:7101",
		"ep-a-control": "127.0.0.1:7201",
		"ep-b":         "127.0.0.1:7002", "ep-b-native": "127.0.0.1:7102",
		"ep-b-control": "127.0.0.1:7202",
		"ep-c":         "127.0.0.1:7003", "ep-c-native": "127.0.0.1:7103",
		"ep-c-control": "127.0.0.1:7203",
		"ep-d":         "127.0.0.1:7004", "ep-d-native": "127.0.0.1:7104",
		"ep-d-control": "127.0.0.1:7204",
	}
	group := raftmember.GroupKey{TopologyRecoveryEpoch: 11}
	for ordinal := range group.ClusterID {
		group.ClusterID[ordinal] = byte(ordinal + 1)
		group.ClusterIncarnation[ordinal] = byte(ordinal + 21)
		group.ShardIncarnation[ordinal] = byte(ordinal + 41)
		group.GroupID[ordinal] = byte(ordinal + 61)
	}
	descriptor := ReplicatedShardDescriptor{
		Distribution: ReplicatedCatalogDistribution, Shard: ReplicatedCatalogShard,
		Group: group, AllocationGeneration: 1,
		RangeIdentity: replication.Digest{0x71}, LineageDigest: replication.Digest{0x72},
		ForwardingRuleDigest: replication.Digest{0x73},
		RequestLedgerRanges: []DurableRequestLedgerRangeDescriptor{{
			Identity: replication.Digest{0x91},
		}},
		Command: raftservice.CommandFence{
			ReplicaSetVersion: 1, ActivePolicyGeneration: 5, ProtectionEpoch: 6,
			OwnershipEpoch: 1, SchemaGeneration: 8,
			RelationManifestDigest: [32]byte{9}, RoutingVersion: 1, RouteGeneration: 10,
		},
		Replicas: []ReplicatedReplicaDescriptor{
			{Member: 1, Node: [16]byte{1}, StoreID: [16]byte{11}, NodeIncarnation: 21,
				Endpoint: "ep-a", NativeEndpoint: "ep-a-native", ControlEndpoint: "ep-a-control"},
			{Member: 2, Node: [16]byte{2}, StoreID: [16]byte{12}, NodeIncarnation: 22,
				Endpoint: "ep-c", NativeEndpoint: "ep-c-native", ControlEndpoint: "ep-c-control"},
			{Member: 3, Node: [16]byte{3}, StoreID: [16]byte{13}, NodeIncarnation: 23,
				Endpoint: "ep-d", NativeEndpoint: "ep-d-native", ControlEndpoint: "ep-d-control"},
		},
	}
	genesis, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, 1, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err == nil {
		genesis, err = initialCatalogState(genesis)
	}
	if err != nil {
		t.Fatal(err)
	}
	current, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err == nil {
		current, err = initialCatalogState(current)
	}
	if err != nil {
		t.Fatal(err)
	}
	var routeScratch [ServingReplicaCount]ReplicatedEndpoint
	route, ok := current.ResolveReplicatedRoute(
		ReplicatedCatalogDistribution, ReplicatedCatalogShard, routeScratch[:0],
	)
	if !ok {
		t.Fatal("missing catalog self-route")
	}
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			MemberID: route.Replicas[0].Member, StoreID: route.Replicas[0].StoreID,
			NodeIncarnation: route.Replicas[0].NodeIncarnation, Term: 1, Command: route.Command,
		},
		LeaderID: route.Replicas[0].Member, Commit: 1, Applied: 1, CheckpointApplied: 1,
	}
	topologyAuthority := serviceauthz.Authority{Generation: 9}
	topologyAuthority.Node[0] = 0x71
	client := &catalogAuthorityClient{
		state: state, rows: make(map[string][]byte), wantAuthority: topologyAuthority,
	}
	currentHead, err := appendReplicatedCatalogDocument(nil, current, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadKey[:])] = currentHead
	witness, err := appendReplicatedCatalogHeadWitness(nil, current.Generation(), currentHead)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadWitnessKey)] = witness
	genesisHead, err := appendReplicatedCatalogDocument(nil, genesis, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	genesisProof, err := appendReplicatedCatalogGenesis(nil, genesisHead)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogGenesisKey)] = genesisProof
	executor, err := NewReplicatedExecutor(client, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: string(ReplicatedCatalogDistribution),
		Shard: string(ReplicatedCatalogShard), Tenant: []byte("control-plane"),
		ClientID: replication.ID128{0x71}, Resolver: BaseRelationResolver{Relation: 1},
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: 4,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), topologyAuthority)
	if err == nil {
		_, err = session.Open(ctx, 1<<50)
	}
	if err != nil {
		t.Fatal(err)
	}
	authority, err := NewReplicatedCatalogAuthority(ReplicatedCatalogAuthorityOptions{
		Executor: executor, Route: route, Relation: 1, Holder: NewCatalogHolder(current),
		Session: session, Authority: topologyAuthority,
	})
	if err != nil {
		t.Fatal(err)
	}
	return authority, client, genesis, current, descriptor
}

func catalogRouteFromSnapshot(t testing.TB, snapshot *Snapshot) ReplicatedRoute {
	t.Helper()
	if snapshot == nil {
		t.Fatal("nil catalog snapshot")
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(
		ReplicatedCatalogDistribution, ReplicatedCatalogShard, replicas[:0],
	)
	if !ok {
		t.Fatal("catalog snapshot has no self-route")
	}
	return route
}

func newLiveCatalogRolloverSession(
	t testing.TB, authority *ReplicatedCatalogAuthority, route ReplicatedRoute,
	bootstrap *Snapshot,
) *NativeSession {
	t.Helper()
	if authority == nil || authority.session == nil || bootstrap == nil {
		t.Fatal("invalid live rollover session fixture")
	}
	old := authority.session
	binding, err := NativeSessionJournalBinding(
		route, old.distribution, old.shard, old.tenant,
		nativeSessionBaseRelation(old), old.proposalCapability,
	)
	if err != nil {
		t.Fatalf("compute rollover binding: %v", err)
	}
	journal, err := OpenNativeSessionJournal(NativeSessionJournalOptions{
		Path:     filepath.Join(t.TempDir(), "catalog-session-next"),
		ClientID: old.clientID, RetryHome: old.retryHome,
		MaxCommandBytes: old.maxCommand, Binding: binding,
	})
	if err != nil {
		t.Fatalf("open rollover journal: %v", err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: authority.executor, Route: route,
		Distribution: old.distribution, Shard: old.shard, Tenant: old.tenant,
		ClientID: old.clientID, RetryHome: old.retryHome,
		Resolver: old.resolver, Journal: journal, CatalogBootstrap: bootstrap,
		ProposalCapability: old.proposalCapability,
		MaxRelationBatches: old.bundle.maxRelations, MaxMutations: old.bundle.maxMutations,
		InitialCommandBytes: min(old.maxCommand, 4<<10), MaxCommandBytes: old.maxCommand,
	})
	if err != nil {
		t.Fatalf("construct rollover session: %v", err)
	}
	// The callback is entered after the old session has been retired and the
	// next journal has been opened. Its proof is checked by the authority before
	// the route seed can be promoted; this fixture supplies that postcondition
	// without replaying a second catalog lifecycle in the route-seed unit test.
	session.phase = nativeSessionActive
	session.epoch = old.epoch
	session.nextSequence = old.nextSequence
	session.ackThrough = old.ackThrough
	session.leaseDeadline = old.leaseDeadline
	journal.mu.Lock()
	if err = journal.storeLocked(session.durableState()); err != nil {
		journal.mu.Unlock()
		t.Fatalf("persist rollover session: %v", err)
	}
	journal.mu.Unlock()
	return session
}

func newCatalogAuthorityFixture(t *testing.T) (
	*ReplicatedCatalogAuthority, *catalogAuthorityClient, *Snapshot,
) {
	return newCatalogAuthorityFixtureAtGeneration(t, nil, 5)
}

func newCatalogAuthorityFixtureWithDescriptor(t *testing.T, prepare func(*ReplicatedShardDescriptor)) (*ReplicatedCatalogAuthority, *catalogAuthorityClient, *Snapshot) {
	return newCatalogAuthorityFixtureAtGeneration(t, prepare, 5)
}

func newCatalogAuthorityGenesisFixture(t *testing.T) (*ReplicatedCatalogAuthority, *catalogAuthorityClient, *Snapshot) {
	return newCatalogAuthorityFixtureAtGeneration(t, nil, 1)
}

func newCatalogAuthorityFixtureAtGeneration(t *testing.T, prepare func(*ReplicatedShardDescriptor), currentGeneration uint64) (*ReplicatedCatalogAuthority, *catalogAuthorityClient, *Snapshot) {
	t.Helper()
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	if prepare != nil {
		prepare(&descriptor)
	}
	genesis, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, 1, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	genesis, err = initialCatalogState(genesis)
	if err != nil {
		t.Fatal(err)
	}
	current, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, currentGeneration, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	current, err = initialCatalogState(current)
	if err != nil {
		t.Fatal(err)
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
	if !ok {
		t.Fatal("missing control-plane route")
	}
	// This focused mock reuses the data catalog's compact RF3 identity while
	// exercising the reserved control-plane placement contract explicitly.
	route.Distribution = ReplicatedCatalogDistribution
	route.Shard = ReplicatedCatalogShard
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			MemberID: route.Replicas[0].Member, StoreID: route.Replicas[0].StoreID,
			NodeIncarnation: route.Replicas[0].NodeIncarnation, Term: 1, Command: route.Command,
		},
		LeaderID: route.Replicas[0].Member, Commit: 1, Applied: 1, CheckpointApplied: 1,
	}
	topologyAuthority := serviceauthz.Authority{Generation: 9}
	topologyAuthority.Node[0] = 0x71
	client := &catalogAuthorityClient{
		state: state, rows: make(map[string][]byte), wantAuthority: topologyAuthority,
	}
	raw, err := AppendSnapshotDocument(nil, current)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = appendControlPlaneDocument(
		nil, replicatedCatalogHeadDocumentID[:], raw, maxReplicatedCatalogBytes,
	)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadKey[:])] = raw
	witness, err := appendReplicatedCatalogHeadWitness(nil, current.Generation(), raw)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadWitnessKey)] = witness
	genesisHead, err := appendReplicatedCatalogDocument(
		nil, genesis, maxReplicatedCatalogBytes,
	)
	if err != nil {
		t.Fatal(err)
	}
	genesisProof, err := appendReplicatedCatalogGenesis(nil, genesisHead)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogGenesisKey)] = genesisProof
	executor, err := NewReplicatedExecutor(client, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: string(ReplicatedCatalogDistribution),
		Shard: string(ReplicatedCatalogShard), Tenant: []byte("control-plane"),
		ClientID: replication.ID128{0x71}, Resolver: BaseRelationResolver{Relation: 1},
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: MaxReplicatedCatalogBatchMutations,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), topologyAuthority)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Open(ctx, 1<<50); err != nil {
		t.Fatal(err)
	}
	authority, err := NewReplicatedCatalogAuthority(ReplicatedCatalogAuthorityOptions{
		Executor: executor, Route: route, Relation: 1,
		Holder: NewCatalogHolder(current), Session: session,
		Authority: topologyAuthority,
	})
	if err != nil {
		t.Fatal(err)
	}
	return authority, client, current
}

func testCatalogAuthoritySnapshot(t testing.TB, generation uint64) *Snapshot {
	t.Helper()
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	snapshot, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, generation, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err = initialCatalogState(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func emptyCatalogAuthorityRows(client *catalogAuthorityClient) {
	client.mu.Lock()
	defer client.mu.Unlock()
	for key := range client.rows {
		delete(client.rows, key)
	}
}

func newCatalogAuthorityPeer(t *testing.T, source *ReplicatedCatalogAuthority,
	holder *CatalogHolder, clientByte byte) *ReplicatedCatalogAuthority {
	t.Helper()
	if source == nil || holder == nil {
		t.Fatal("invalid catalog authority peer input")
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: source.executor, Route: source.route,
		Distribution: string(ReplicatedCatalogDistribution), Shard: string(ReplicatedCatalogShard),
		Tenant: []byte("control-plane"), ClientID: replication.ID128{clientByte},
		Resolver:           BaseRelationResolver{Relation: source.relation},
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: source.session.bundle.maxMutations,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), source.authority)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Open(ctx, 1<<50); err != nil {
		t.Fatal(err)
	}
	peer, err := NewReplicatedCatalogAuthority(ReplicatedCatalogAuthorityOptions{
		Executor: source.executor, Route: source.route, Relation: source.relation,
		Holder: holder, Session: session, Authority: source.authority,
	})
	if err != nil {
		t.Fatal(err)
	}
	return peer
}

func TestReplicatedCatalogGenesisProofIsCanonicalAndRequired(t *testing.T) {
	authority, client, _ := newCatalogAuthorityFixture(t)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	raw := bytes.Clone(client.rows[string(replicatedCatalogGenesisKey)])
	if err := validateReplicatedCatalogGenesis(raw, nil); err != nil {
		t.Fatalf("canonical genesis proof=%v", err)
	}
	if err := authority.AttestGenesis(context.Background(), genesis); err != nil {
		t.Fatalf("canonical genesis attestation=%v", err)
	}

	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	endpoints["ep-b"] = "127.0.0.1:7999"
	divergent, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, 1, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	divergent, err = initialCatalogState(divergent)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.AttestGenesis(context.Background(), divergent); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("divergent generation-one attestation=%v", err)
	}

	for _, test := range []struct {
		name   string
		damage func(*catalogAuthorityClient)
	}{
		{name: "missing", damage: func(client *catalogAuthorityClient) {
			delete(client.rows, string(replicatedCatalogGenesisKey))
		}},
		{name: "non-canonical", damage: func(client *catalogAuthorityClient) {
			client.rows[string(replicatedCatalogGenesisKey)] = append(bytes.Clone(raw), ' ')
		}},
		{name: "corrupt", damage: func(client *catalogAuthorityClient) {
			damaged := bytes.Clone(raw)
			damaged[len(damaged)-1] ^= 1
			client.rows[string(replicatedCatalogGenesisKey)] = damaged
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			authority, client, _ := newCatalogAuthorityFixture(t)
			test.damage(client)
			if _, err := authority.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogConflict) {
				t.Fatalf("damaged genesis read=%v", err)
			}
		})
	}
}

func TestReplicatedCatalogGenesisUnknownRetrySurvivesAdvanceAndRestart(t *testing.T) {
	source, client, _ := newCatalogAuthorityFixture(t)
	emptyCatalogAuthorityRows(client)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	first := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x81)
	if _, err := first.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogMissing) {
		t.Fatalf("completely empty authority=%v", err)
	}

	client.unknownNext = true
	err := first.Publish(context.Background(), 0, genesis)
	if !errors.Is(err, ErrReplicatedCatalogPending) || !first.session.Status().Pending {
		t.Fatalf("unknown genesis publish=%v pending=%v", err, first.session.Status().Pending)
	}
	pending := first.session.PendingCommand()
	if len(pending) == 0 || len(client.rows) != 3 {
		t.Fatalf("pending genesis command=%d replicated rows=%d", len(pending), len(client.rows))
	}
	if err = validateReplicatedCatalogGenesis(
		client.rows[string(replicatedCatalogGenesisKey)],
		client.rows[string(replicatedCatalogHeadKey)],
	); err != nil {
		t.Fatalf("atomically published genesis proof=%v", err)
	}

	// A replacement gateway observes the committed generation even though the
	// first gateway lost its terminal response, then advances the catalog.
	replacement := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x82)
	observed, err := replacement.Read(context.Background())
	if err != nil || observed.Generation() != 1 {
		t.Fatalf("replacement read=%v err=%v", observed, err)
	}
	if err = replacement.AttestGenesis(context.Background(), genesis); err != nil {
		t.Fatal(err)
	}
	next := testCatalogAuthoritySnapshot(t, 2)
	if err = replacement.Publish(context.Background(), 1, next); err != nil {
		t.Fatalf("replacement advance=%v", err)
	}

	// Recovery first settles only the retained byte-identical command. Its
	// local holder can then refresh from generation one to the certified head.
	client.holdUnknown = false
	if err = first.RetryPending(context.Background()); err != nil {
		t.Fatalf("settle genesis publication=%v", err)
	}
	if !bytes.Equal(pending, client.unknownCommand) {
		t.Fatal("genesis retry changed command bytes")
	}
	observed, err = first.Read(context.Background())
	if err != nil || observed.Generation() != 2 {
		t.Fatalf("restarted refresh=%v err=%v", observed, err)
	}
	if err = first.AttestGenesis(context.Background(), genesis); err != nil {
		t.Fatalf("advanced head lost immutable genesis attestation=%v", err)
	}
}

func TestReplicatedCatalogGenesisConcurrentPublishersConvergeOrConflict(t *testing.T) {
	t.Run("identical", func(t *testing.T) {
		source, client, _ := newCatalogAuthorityFixture(t)
		emptyCatalogAuthorityRows(client)
		genesis := testCatalogAuthoritySnapshot(t, 1)
		first := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x83)
		second := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x84)
		var secondErr error
		client.onRead = func(key []byte) {
			if !bytes.Equal(key, replicatedCatalogGenesisKey) {
				return
			}
			client.mu.Lock()
			client.onRead = nil
			client.mu.Unlock()
			secondErr = second.Publish(context.Background(), 0, genesis)
		}
		firstErr := first.Publish(context.Background(), 0, genesis)
		if secondErr != nil || !errors.Is(firstErr, ErrReplicatedCatalogConflict) {
			t.Fatalf("identical concurrent publish first=%v second=%v", firstErr, secondErr)
		}
		observed, err := first.Read(context.Background())
		if err != nil || observed.Generation() != 1 {
			t.Fatalf("identical losing publisher convergence=%v err=%v", observed, err)
		}
		if err = first.AttestGenesis(context.Background(), genesis); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("conflicting", func(t *testing.T) {
		source, client, _ := newCatalogAuthorityFixture(t)
		emptyCatalogAuthorityRows(client)
		firstGenesis := testCatalogAuthoritySnapshot(t, 1)
		config, endpoints, descriptor := testReplicatedCatalogInput(t)
		endpoints["ep-b"] = "127.0.0.1:7999"
		secondGenesis, err := NewSnapshotWithReplicatedMetadata(
			config, endpoints, 1, nil, nil, []ReplicatedShardDescriptor{descriptor},
		)
		if err != nil {
			t.Fatal(err)
		}
		secondGenesis, err = initialCatalogState(secondGenesis)
		if err != nil {
			t.Fatal(err)
		}
		first := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x85)
		second := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x86)
		var secondErr error
		client.onRead = func(key []byte) {
			if !bytes.Equal(key, replicatedCatalogGenesisKey) {
				return
			}
			client.mu.Lock()
			client.onRead = nil
			client.mu.Unlock()
			secondErr = second.Publish(context.Background(), 0, secondGenesis)
		}
		firstErr := first.Publish(context.Background(), 0, firstGenesis)
		if secondErr != nil || !errors.Is(firstErr, ErrReplicatedCatalogConflict) {
			t.Fatalf("conflicting concurrent publish first=%v second=%v", firstErr, secondErr)
		}
		if err = second.AttestGenesis(context.Background(), secondGenesis); err != nil {
			t.Fatalf("winning genesis attestation=%v", err)
		}
		if err = first.AttestGenesis(context.Background(), firstGenesis); !errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("losing genesis attestation=%v", err)
		}
	})
}

func TestReplicatedCatalogGenesisPreventsDeletedHeadRecreation(t *testing.T) {
	source, client, _ := newCatalogAuthorityFixture(t)
	emptyCatalogAuthorityRows(client)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	authority := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x87)
	if err := authority.Publish(context.Background(), 0, genesis); err != nil {
		t.Fatal(err)
	}
	delete(client.rows, string(replicatedCatalogHeadKey))
	if _, err := authority.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("read with deleted established head=%v", err)
	}
	if err := authority.Publish(context.Background(), 0, genesis); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("recreate deleted established head=%v", err)
	}
	if _, found := client.rows[string(replicatedCatalogHeadKey)]; found {
		t.Fatal("deleted established head was recreated")
	}
	delete(client.rows, string(replicatedCatalogGenesisKey))
	if _, err := authority.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("orphaned witness reopened bootstrap=%v", err)
	}
}

func TestReplicatedCatalogGenesisReadConvergesAcrossAtomicBootstrap(t *testing.T) {
	source, client, _ := newCatalogAuthorityFixture(t)
	emptyCatalogAuthorityRows(client)
	genesis := testCatalogAuthoritySnapshot(t, 1)
	reader := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x88)
	publisher := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x89)
	var publishErr error
	client.onRead = func(key []byte) {
		if !bytes.Equal(key, replicatedCatalogHeadWitnessKey) {
			return
		}
		client.mu.Lock()
		client.onRead = nil
		client.mu.Unlock()
		publishErr = publisher.Publish(context.Background(), 0, genesis)
	}
	observed, err := reader.Read(context.Background())
	if publishErr != nil || err != nil || observed.Generation() != 1 {
		t.Fatalf("bootstrap race publish=%v read=%v observed=%v", publishErr, err, observed)
	}
	if err = reader.AttestGenesis(context.Background(), genesis); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedCatalogAuthorityPublishUnknownRetryConflictAndRefresh(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	next, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, 6, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	client.unknownNext = true
	err = authority.Publish(context.Background(), current.Generation(), next)
	if !errors.Is(err, ErrReplicatedCatalogPending) || !authority.session.Status().Pending {
		t.Fatalf("unknown publish err=%v pending=%v", err, authority.session.Status().Pending)
	}
	wantCommand := authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wantCommand, client.unknownCommand) {
		t.Fatal("outcome-unknown retry did not retain exact command bytes")
	}
	refreshed, err := authority.Refresh(context.Background(), 5)
	if err != nil || refreshed.Generation() != 6 {
		t.Fatalf("refresh=%v err=%v", refreshed, err)
	}
	if err = authority.Publish(context.Background(), 5, next); !errors.Is(err, ErrCatalogGenerationMismatch) {
		t.Fatalf("stale generation publish err=%v", err)
	}
}

// The underlying fixture has applied the command and released its lock when
// the hook runs, but the authority has not received its native completion yet.
type catalogCompletionObserver struct {
	client *catalogAuthorityClient
	read   func([]byte)
}

func (observer catalogCompletionObserver) DoReplicated(
	ctx context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	response, err := observer.client.DoReplicated(ctx, endpoint, request)
	if err == nil && response.Kind == shardservice.ReplicatedCompletion {
		observer.read(request.Command)
	}
	return response, err
}

func TestReplicatedCatalogAppliedPublicationConvergesWithConcurrentReader(t *testing.T) {
	for _, pending := range []bool{false, true} {
		mode := "publish"
		if pending {
			mode = "pending"
		}
		for _, installed := range []string{"same", "divergent", "newer"} {
			t.Run(mode+"/"+installed, func(t *testing.T) {
				authority, client, current := newCatalogAuthorityFixture(t)
				next := testCatalogAuthoritySnapshot(t, current.Generation()+1)
				var pendingCommand []byte
				beforeApplied := client.applied
				if pending {
					client.unknownNext = true
					if err := authority.Publish(context.Background(), current.Generation(), next); !errors.Is(err, ErrReplicatedCatalogPending) {
						t.Fatalf("initial publication must remain pending: %v", err)
					}
					pendingCommand = authority.session.PendingCommand()
					client.holdUnknown = false
				}
				var observed *Snapshot
				var readErr error
				var retriedCommand []byte
				reads := 0
				authority.executor.client = catalogCompletionObserver{client: client, read: func(command []byte) {
					reads++
					retriedCommand = bytes.Clone(command)
					if installed == "same" {
						// This is the actual health-reader interleaving: a certified
						// read installs the committed head before Publish resumes.
						observed, readErr = authority.Read(context.Background())
						return
					}
					generation := next.Generation()
					if installed == "newer" {
						generation++
					}
					observed = testCatalogAuthoritySnapshot(t, generation)
					if installed == "divergent" {
						observed.endpoints["ep-b"] = "127.0.0.1:7999"
					}
					readErr = authority.holder.PublishAfter(current.Generation(), observed)
				}}
				var err error
				if pending {
					err = authority.RetryPending(context.Background())
				} else {
					err = authority.Publish(context.Background(), current.Generation(), next)
				}
				if reads != 1 || readErr != nil || observed == nil {
					t.Fatalf("completion/read interleaving failed: reads=%d err=%v", reads, readErr)
				}
				if installed == "same" && err != nil {
					t.Fatalf("already installed exact applied publication failed: %v", err)
				}
				if installed != "same" && !errors.Is(err, ErrCatalogGenerationMismatch) {
					t.Fatalf("different holder snapshot was accepted: %v", err)
				}
				equal, compareErr := equalCatalogSnapshots(authority.holder.Current(), observed)
				if compareErr != nil || !equal {
					t.Fatalf("publisher replaced the concurrently installed holder: %v", compareErr)
				}
				if client.applied != beforeApplied+1 || authority.session.Status().Pending {
					t.Fatalf("publication was replayed or remained pending: applied=%d before=%d pending=%t",
						client.applied, beforeApplied, authority.session.Status().Pending)
				}
				if pending && !bytes.Equal(retriedCommand, pendingCommand) {
					t.Fatal("pending publication retry changed command bytes")
				}
			})
		}
	}
}

func TestReplicatedCatalogAuthorityAuthorizesPruneOnlyAfterRF3PublishAndDrain(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	_, _, descriptor := testReplicatedCatalogInput(t)
	operation, certificate := [32]byte{0x51}, [32]byte{0x52}
	if grant, err := authority.AuthorizeRetainedPrune(
		context.Background(), descriptor.Distribution, operation, certificate,
	); err != nil || grant.Generation() != current.Generation() ||
		grant.Operation() != operation || grant.Certificate() != certificate {
		t.Fatalf("initial grant=%v err=%v", grant, err)
	}

	lease := authority.holder.pinCurrent()
	config, endpoints, replicated := testReplicatedCatalogInput(t)
	next, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, current.Generation()+1, nil, nil,
		[]ReplicatedShardDescriptor{replicated},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.Publish(context.Background(), current.Generation(), next); err != nil {
		t.Fatal(err)
	}
	if _, err = authority.AuthorizeRetainedPrune(
		context.Background(), descriptor.Distribution, operation, certificate,
	); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("prune authorized before old-generation drain: %v", err)
	}
	lease.release()
	grant, err := authority.AuthorizeRetainedPrune(
		context.Background(), descriptor.Distribution, operation, certificate,
	)
	if err != nil || grant.Generation() != next.Generation() {
		t.Fatalf("post-drain grant=%v err=%v", grant, err)
	}
}

func TestReplicatedOperationCrashResumeCASAndTerminalGC(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	record := testReplicatedOperation(ReplicatedOperationRecord{
		ID: [32]byte{9}, Kind: ReplicatedOperationSplit,
		State: ReplicatedOperationPlanned, Revision: 1, CatalogGeneration: 5,
		Cursor: [8]uint64{1, 2, 3, 1}, Proof: [32]byte{7},
	})
	if err := authority.SubmitOperation(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	// A fresh controller object reconstructs solely from the replicated record.
	loaded, err := authority.ReadOperation(context.Background(), record.ID)
	if err != nil || !loaded.Equal(record) {
		t.Fatalf("loaded=%+v err=%v", loaded, err)
	}
	advanced := record
	advanced.State, advanced.Revision, advanced.Cursor[0] = ReplicatedOperationRunning, 2, 2
	if err = authority.PublishOperation(context.Background(), 1, advanced); err != nil {
		t.Fatal(err)
	}
	stale := advanced
	stale.Revision = 2
	if err = authority.PublishOperation(context.Background(), 1, stale); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("stale operation CAS err=%v", err)
	}
	complete := advanced
	complete.State, complete.Revision = ReplicatedOperationComplete, 3
	if err = authority.PublishOperation(context.Background(), 2, complete); err != nil {
		t.Fatal(err)
	}
	if err = authority.DeleteOperation(context.Background(), record.ID, 2); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("stale GC err=%v", err)
	}
	if err = authority.DeleteOperation(context.Background(), record.ID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err = authority.ReadOperation(context.Background(), record.ID); !errors.Is(err, ErrReplicatedOperationMissing) {
		t.Fatalf("read after GC err=%v", err)
	}
}

func TestReplicatedMoveAbandonmentAtomicallyReplacesIntentOnlyAtCancellation(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	record := testReplicatedOperation(ReplicatedOperationRecord{
		ID: [32]byte{0x19}, Kind: ReplicatedOperationMove,
		State: ReplicatedOperationPlanned, Revision: 1, CatalogGeneration: 12,
		Cursor: [8]uint64{1, 0, 0, 1}, Proof: [32]byte{7},
	})
	if err := authority.SubmitOperation(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	cancelled := record
	cancelled.State, cancelled.Revision = ReplicatedOperationCancelled, 2
	cancelled.Intent = []byte(`{"witness":"AQ=="}`)
	cancelled.IntentDigest = sha256.Sum256(cancelled.Intent)
	cancelled.Proof = cancelled.IntentDigest
	cancelled.Cursor = [8]uint64{1, 2}
	if err := authority.PublishOperation(context.Background(), 1, cancelled); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("ordinary publish replaced immutable intent: %v", err)
	}
	if err := authority.PublishReplicaMoveAbandonment(context.Background(), 1, cancelled); err != nil {
		t.Fatal(err)
	}
	loaded, err := authority.ReadOperation(context.Background(), record.ID)
	if err != nil || !loaded.Equal(cancelled) {
		t.Fatalf("loaded=%+v err=%v", loaded, err)
	}
	if err = authority.PublishReplicaMoveAbandonment(context.Background(), 2, cancelled); !errors.Is(err, ErrReplicatedCatalog) && !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("terminal abandonment rewrite=%v", err)
	}
}

func TestReplicatedOperationSubmissionPublishesBoundedSortedDirectoryAtomically(t *testing.T) {
	authority, client, _ := newCatalogAuthorityFixture(t)
	second := testReplicatedOperation(ReplicatedOperationRecord{
		ID: [32]byte{9}, Kind: ReplicatedOperationSplit,
		State: ReplicatedOperationPlanned, Revision: 1, CatalogGeneration: 5,
		Cursor: [8]uint64{1, 0, 0, 1}, Proof: [32]byte{7},
	})
	first := second
	first.ID = [32]byte{3}
	first.IntentDigest = sha256.Sum256(first.Intent)
	if err := authority.SubmitOperation(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	client.unknownNext = true
	if err := authority.SubmitOperation(context.Background(), first); !errors.Is(err, ErrReplicatedCatalogPending) {
		t.Fatalf("unknown submit = %v", err)
	}
	pending := authority.session.PendingCommand()
	client.holdUnknown = false
	if err := authority.RetryPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pending, client.unknownCommand) {
		t.Fatal("operation+directory retry changed command bytes")
	}
	ids, err := authority.ReadOperationIDs(context.Background())
	if err != nil || len(ids) != 2 || ids[0] != first.ID || ids[1] != second.ID {
		t.Fatalf("directory=%x err=%v", ids, err)
	}
	for _, record := range []ReplicatedOperationRecord{first, second} {
		loaded, readErr := authority.ReadOperation(context.Background(), record.ID)
		if readErr != nil || !loaded.Equal(record) {
			t.Fatalf("record %x = %+v err=%v", record.ID, loaded, readErr)
		}
	}
}

func TestReplicatedOperationUnknownPublishAndDeleteSettleExactCommand(t *testing.T) {
	authority, client, _ := newCatalogAuthorityFixture(t)
	record := testReplicatedOperation(ReplicatedOperationRecord{
		ID: [32]byte{0x31}, Kind: ReplicatedOperationSplit,
		State: ReplicatedOperationPlanned, Revision: 1, CatalogGeneration: 5,
		Cursor: [8]uint64{1, 0, 0, 1}, Proof: [32]byte{0x41},
	})
	client.unknownNext = true
	err := authority.SubmitOperation(context.Background(), record)
	if !errors.Is(err, ErrReplicatedCatalogPending) {
		t.Fatalf("unknown operation publish = %v", err)
	}
	pending := authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatalf("settle operation publish = %v", err)
	}
	if !bytes.Equal(pending, client.unknownCommand) {
		t.Fatal("operation publication retry changed command bytes")
	}
	complete := record
	complete.State, complete.Revision = ReplicatedOperationComplete, 2
	if err = authority.PublishOperation(context.Background(), 1, complete); err != nil {
		t.Fatal(err)
	}
	client.unknownNext = true
	err = authority.DeleteOperation(context.Background(), record.ID, complete.Revision)
	if !errors.Is(err, ErrReplicatedCatalogPending) {
		t.Fatalf("unknown operation delete = %v", err)
	}
	pending = authority.session.PendingCommand()
	client.holdUnknown = false
	if err = authority.RetryPending(context.Background()); err != nil {
		t.Fatalf("settle operation delete = %v", err)
	}
	if !bytes.Equal(pending, client.unknownCommand) {
		t.Fatal("operation delete retry changed command bytes")
	}
	if _, err = authority.ReadOperation(context.Background(), record.ID); !errors.Is(err, ErrReplicatedOperationMissing) {
		t.Fatalf("operation after settled GC = %v", err)
	}
}

func TestReplicatedOperationEncodingIsCanonicalAndBounded(t *testing.T) {
	record := testReplicatedOperation(ReplicatedOperationRecord{
		ID: [32]byte{1}, Kind: ReplicatedOperationMove,
		State: ReplicatedOperationRunning, Revision: 7, CatalogGeneration: 11,
		Cursor: [8]uint64{1, 2, 3, 4, 5, 6, 7, 8}, Proof: [32]byte{9},
	})
	raw, err := appendReplicatedOperation(nil, record)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openReplicatedOperation(raw)
	if err != nil || !opened.Equal(record) {
		t.Fatalf("opened=%+v err=%v", opened, err)
	}
	again, err := appendReplicatedOperation(nil, opened)
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatal("operation encoding is not canonical")
	}
	digest := ReplicatedOperationDigest(record)
	if digest == ([32]byte{}) || digest != ReplicatedOperationDigest(opened) {
		t.Fatal("canonical operation digest is empty or unstable")
	}
	changed := opened
	changed.Revision++
	if digest == ReplicatedOperationDigest(changed) || ReplicatedOperationDigest(ReplicatedOperationRecord{}) != ([32]byte{}) {
		t.Fatal("operation digest did not bind the exact valid record")
	}
	for _, damaged := range [][]byte{
		append(append([]byte(nil), raw...), ' '),
		[]byte(`{"id":[1],"kind":1,"state":1,"revision":1,"catalog_generation":1,"cursor":[0,0,0,0,0,0,0,0],"proof":[1]}`),
		make([]byte, MaxReplicatedOperationBytes+1),
	} {
		if _, err = openReplicatedOperation(damaged); !errors.Is(err, ErrReplicatedCatalog) {
			t.Fatalf("damaged operation accepted: length=%d err=%v", len(damaged), err)
		}
	}
}

func testReplicatedOperation(record ReplicatedOperationRecord) ReplicatedOperationRecord {
	record.Intent = []byte(`{}`)
	record.IntentDigest = sha256.Sum256(record.Intent)
	return record
}

func TestReplicatedOperationMoveBaseIsWriteOnce(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	record := testReplicatedOperation(ReplicatedOperationRecord{ID: [32]byte{57}, Kind: ReplicatedOperationMove,
		State: ReplicatedOperationRunning, Revision: 1, CatalogGeneration: 1, Proof: [32]byte{58}})
	if err := authority.PublishOperation(t.Context(), 0, record); err != nil {
		t.Fatal(err)
	}
	bound := record
	bound.Revision++
	bound.Cursor[0]++
	bound.MoveBase = []byte("digest-and-state")
	if err := authority.PublishOperation(t.Context(), record.Revision, bound); err != nil {
		t.Fatalf("first bound witness could not record its base: %v", err)
	}
	recovered, err := authority.ReadOperation(t.Context(), record.ID)
	if err != nil || !recovered.Equal(bound) {
		t.Fatalf("move base did not survive catalog read: %v", err)
	}
	for name, base := range map[string][]byte{"dropped": nil, "replaced": []byte("another-base")} {
		next := bound
		next.Revision++
		next.Cursor[0]++
		next.MoveBase = base
		if err := authority.PublishOperation(t.Context(), bound.Revision, next); !errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("%s move base accepted: %v", name, err)
		}
	}
	advanced := bound
	advanced.Revision++
	advanced.Cursor[0]++
	if err := authority.PublishOperation(t.Context(), bound.Revision, advanced); err != nil {
		t.Fatalf("a later witness could not keep the base: %v", err)
	}
	split := testReplicatedOperation(ReplicatedOperationRecord{ID: [32]byte{59}, Kind: ReplicatedOperationSplit,
		State: ReplicatedOperationRunning, Revision: 1, CatalogGeneration: 1, Proof: [32]byte{60}, MoveBase: []byte("base")})
	oversized := bound
	oversized.MoveBase = make([]byte, MaxReplicatedOperationMoveBaseBytes+1)
	for _, invalid := range []ReplicatedOperationRecord{split, oversized} {
		if invalid.Valid() {
			t.Fatalf("invalid move base accepted on kind %d with %d bytes", invalid.Kind, len(invalid.MoveBase))
		}
	}
}

func TestReplicatedOperationRetainsExactPendingExecutionWithinOriginalBound(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	record := testReplicatedOperation(ReplicatedOperationRecord{ID: [32]byte{47}, Kind: ReplicatedOperationSplit,
		State: ReplicatedOperationRunning, Revision: 1, CatalogGeneration: 1, Proof: [32]byte{48},
		Execution: []byte(`{"requests":["exact"]}`), ExecutionRevision: 1})
	if err := authority.PublishOperation(t.Context(), 0, record); err != nil {
		t.Fatal(err)
	}
	recovered, err := authority.ReadOperation(t.Context(), record.ID)
	if err != nil || !recovered.Equal(record) {
		t.Fatalf("execution did not survive catalog read: %v", err)
	}
	changed := record
	changed.Revision++
	changed.Execution = []byte(`{"requests":["different"]}`)
	if err := authority.PublishOperation(t.Context(), record.Revision, changed); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("pending execution substitution accepted: %v", err)
	}
	advanced := record
	advanced.Revision++
	advanced.Cursor[0]++
	advanced.Execution, advanced.ExecutionRevision, advanced.ExecutionSettled = nil, 0, false
	if err := authority.PublishOperation(t.Context(), record.Revision, advanced); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("observation discarded an outcome-unknown wave: %v", err)
	}
	settled := record
	settled.Revision++
	settled.ExecutionSettled = true
	if err := authority.PublishOperation(t.Context(), record.Revision, settled); err != nil {
		t.Fatal(err)
	}
	regressed := settled
	regressed.Revision++
	regressed.ExecutionSettled = false
	if err := authority.PublishOperation(t.Context(), settled.Revision, regressed); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("settled wave became pending with its old identity: %v", err)
	}
	regressed.ExecutionRevision = settled.Revision
	if err := authority.PublishOperation(t.Context(), settled.Revision, regressed); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("new wave reused an earlier revision: %v", err)
	}
	changed.Revision, changed.ExecutionRevision = settled.Revision+1, settled.Revision+1
	if err := authority.PublishOperation(t.Context(), settled.Revision, changed); err != nil {
		t.Fatalf("settled wave prevented a later exact invocation: %v", err)
	}
	tooLarge := changed
	tooLarge.Execution = make([]byte, MaxReplicatedOperationExecutionBytes+1)
	if _, err := appendReplicatedOperation(nil, tooLarge); err == nil {
		t.Fatal("a wave above the execution bound was encoded")
	}
	// The document bound is derived from its parts: the widest intent beside
	// the widest wave, with every scalar at its maximum, still encodes, and
	// the scalar allowance is not a second hidden payload budget.
	widest := changed
	widest.Revision, widest.ExecutionRevision, widest.CatalogGeneration = math.MaxUint64, math.MaxUint64, math.MaxUint64
	for index := range widest.Cursor {
		widest.Cursor[index] = math.MaxUint64
	}
	widest.Intent = widestCanonicalIntent(t, maxReplicatedOperationIntentBytes)
	widest.IntentDigest = sha256.Sum256(widest.Intent)
	widest.Execution = bytes.Repeat([]byte{0xff}, MaxReplicatedOperationExecutionBytes)
	encoded, err := appendReplicatedOperation(nil, widest)
	if err != nil {
		t.Fatalf("widest admissible intent and wave do not fit one operation row: %v", err)
	}
	if slack := MaxReplicatedOperationBytes - len(encoded); slack < 0 || slack > replicatedOperationScalarBytes {
		t.Fatalf("operation document bound slack=%d bytes", slack)
	}
	if reopened, err := openReplicatedOperation(encoded); err != nil || !bytes.Equal(reopened.Execution, widest.Execution) {
		t.Fatalf("widest operation row did not reopen: %v", err)
	}
	for _, mutate := range []func(*ReplicatedOperationRecord){
		func(r *ReplicatedOperationRecord) { r.ExecutionRevision = 0 },
		func(r *ReplicatedOperationRecord) { r.ExecutionRevision = r.Revision + 1 },
		func(r *ReplicatedOperationRecord) { r.Kind = ReplicatedOperationMove },
		func(r *ReplicatedOperationRecord) { r.State = ReplicatedOperationComplete },
		func(r *ReplicatedOperationRecord) { r.Execution = nil },
	} {
		forged := changed
		mutate(&forged)
		if _, err := appendReplicatedOperation(nil, forged); err == nil {
			t.Fatal("invalid execution lifecycle encoded")
		}
	}
}

func TestReplicatedCatalogAuthorityRejectsMismatchedWriteSession(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	options := ReplicatedCatalogAuthorityOptions{
		Executor: authority.executor, Route: authority.route, Relation: authority.relation,
		Holder: NewCatalogHolder(authority.holder.Current()), Session: authority.session,
		Authority: authority.authority,
	}
	copySession := *authority.session
	options.Session = nil
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("nil session = %v", err)
	}
	options.Session = &copySession
	copySession.distribution = "tenant-data"
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("mismatched distribution = %v", err)
	}
	copySession = *authority.session
	options.Session = &copySession
	copySession.shard = "tenant-shard"
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("mismatched shard = %v", err)
	}
	copySession = *authority.session
	options.Session = &copySession
	copySession.resolver = BaseRelationResolver{Relation: authority.relation + 1}
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("mismatched relation = %v", err)
	}
	copySession = *authority.session
	options.Session = &copySession
	copySession.route.Replicas = append([]ReplicatedEndpoint(nil), copySession.route.Replicas...)
	copySession.route.Replicas[0].Address += "-other"
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("mismatched route = %v", err)
	}
	copySession = *authority.session
	options.Session = &copySession
	copySession.proposalCapability = serviceauthz.CapabilityDataWrite
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("mismatched capability = %v", err)
	}
	copySession = *authority.session
	options.Session = &copySession
	copySession.phase = nativeSessionNew
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("inactive session = %v", err)
	}
	copySession = *authority.session
	options.Session = &copySession
	copySession.pending = true
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("pending session = %v", err)
	}
	options.Session = authority.session
	options.Route.Distribution = "tenant-data"
	if _, err := NewReplicatedCatalogAuthority(options); !errors.Is(err, ErrReplicatedCatalog) {
		t.Fatalf("ordinary data route = %v", err)
	}
}

func TestReplicatedCatalogDocumentRejectsNonCanonicalAndOversizedBytes(t *testing.T) {
	_, _, snapshot := newCatalogAuthorityFixture(t)
	raw, err := AppendSnapshotDocument(nil, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if opened, openErr := OpenSnapshotDocument(raw); openErr != nil ||
		opened.Generation() != snapshot.Generation() {
		t.Fatalf("canonical catalog open = %v, err=%v", opened, openErr)
	}
	nonCanonical := append(append([]byte(nil), raw...), ' ')
	if _, err = OpenSnapshotDocument(nonCanonical); !errors.Is(err, ErrInvalidCatalog) {
		t.Fatalf("noncanonical catalog = %v", err)
	}
	if _, err = OpenSnapshotDocument(make([]byte, maxCatalogBytes+1)); !errors.Is(err, ErrCatalogTooLarge) {
		t.Fatalf("oversized catalog = %v", err)
	}
}

func TestReplicatedCatalogReadRejectsEqualGenerationDivergence(t *testing.T) {
	authority, _, current := newCatalogAuthorityFixture(t)
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	endpoints["ep-a"] = "127.0.0.1:49999"
	divergent, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, current.Generation(), nil, nil,
		[]ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	authority.holder = NewCatalogHolder(divergent)
	if _, err = authority.Read(context.Background()); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("equal-generation divergent catalog = %v", err)
	}
}

func TestReplicatedCatalogReadConvergesWhenHeadAndWitnessStraddlePublication(t *testing.T) {
	publisher, client, current := newCatalogAuthorityFixture(t)
	reader := newCatalogAuthorityPeer(t, publisher, NewCatalogHolder(nil), 0x91)
	next := testCatalogAuthoritySnapshot(t, current.Generation()+1)
	var publishErr error
	client.onRead = func(key []byte) {
		if !bytes.Equal(key, replicatedCatalogHeadWitnessKey) {
			return
		}
		client.mu.Lock()
		client.onRead = nil
		client.mu.Unlock()
		publishErr = publisher.Publish(context.Background(), current.Generation(), next)
	}
	observed, err := reader.Read(context.Background())
	if publishErr != nil || err != nil || observed == nil || observed.Generation() != next.Generation() {
		t.Fatalf("straddled publication publish=%v read=%v observed=%v", publishErr, err, observed)
	}
}

func TestRouteSeedRejectsDelayedReceiptWithoutSealingAuthority(t *testing.T) {
	authority, _, genesis, current, descriptor := newRouteSeedCatalogAuthorityFixture(t)
	path := filepath.Join(t.TempDir(), "catalog-route.vibejson")
	if err := SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(t.Context(), path, genesis)
	if err != nil {
		t.Fatal(err)
	}
	old, err := authority.ReadAttested(t.Context(), genesis)
	if err != nil {
		t.Fatal(err)
	}
	next, err := NewSnapshotWithReplicatedMetadata(current.config, current.endpoints, current.Generation()+1, nil, nil, []ReplicatedShardDescriptor{descriptor})
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.Publish(t.Context(), current.Generation(), next); err != nil {
		t.Fatal(err)
	}
	// A concurrent reader may finish attesting the old head after publication.
	authority.mu.Lock()
	err = authority.observeCatalogReceiptLocked(t.Context(), old)
	authority.mu.Unlock()
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("old receipt accepted: %v", err)
	}
	select {
	case <-control.ShutdownRequired():
		t.Fatalf("delayed valid read sealed serving authority: %v", control.TerminalError())
	default:
	}
	if got, err := authority.Read(t.Context()); err != nil || got.Generation() != next.Generation() {
		t.Fatalf("fresh read after stale receipt: %v", err)
	}
}

func TestReplicatedCatalogCutOnceReadsTripleInParallel(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	var inFlight, maxInFlight atomic.Int32
	barrier := make(chan struct{})
	client.onRead = func(_ []byte) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur == 3 {
			close(barrier)
		} else {
			select {
			case <-barrier:
			case <-time.After(2 * time.Second):
			}
		}
		inFlight.Add(-1)
	}
	cut, err := authority.readCatalogCutOnce(t.Context())
	if err != nil {
		t.Fatalf("parallel readCatalogCutOnce: %v", err)
	}
	if cut.snapshot.Generation() != current.Generation() {
		t.Fatalf("generation = %d, want %d", cut.snapshot.Generation(), current.Generation())
	}
	if got := maxInFlight.Load(); got != 3 {
		t.Fatalf("readCatalogCutOnce maxInFlight = %d, want 3", got)
	}

	// Verify Publish(expectedGeneration > 0) also reads the catalog triple concurrently.
	inFlight.Store(0)
	maxInFlight.Store(0)
	barrier = make(chan struct{})
	client.onRead = func(_ []byte) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur == 3 {
			close(barrier)
		} else {
			select {
			case <-barrier:
			case <-time.After(2 * time.Second):
			}
		}
		inFlight.Add(-1)
	}
	next := testCatalogAuthoritySnapshot(t, current.Generation()+1)
	if err := authority.Publish(t.Context(), current.Generation(), next); err != nil {
		t.Fatalf("parallel Publish: %v", err)
	}
	if got := maxInFlight.Load(); got != 3 {
		t.Fatalf("Publish maxInFlight = %d, want 3", got)
	}
}

func TestReplicatedCatalogCutOnceParallelStraddleEdgeCases(t *testing.T) {
	t.Run("witness_linearized_before_head_refreshes", func(t *testing.T) {
		publisher, client, current := newCatalogAuthorityFixture(t)
		reader := newCatalogAuthorityPeer(t, publisher, NewCatalogHolder(nil), 0x92)
		next := testCatalogAuthoritySnapshot(t, current.Generation()+1)
		// Deterministically force witness to read Gen N (onAfterRead) BEFORE
		// head triggers the Gen N+1 publication and reads Gen N+1.
		headReady := make(chan struct{})
		witnessDone := make(chan struct{})
		var witnessReads atomic.Int32
		client.onAfterRead = func(key []byte) {
			if bytes.Equal(key, replicatedCatalogHeadWitnessKey) && witnessReads.Add(1) == 1 {
				close(witnessDone)
			}
		}
		client.onRead = func(key []byte) {
			if !bytes.Equal(key, replicatedCatalogHeadKey) {
				return
			}
			select {
			case <-witnessDone:
			case <-time.After(2 * time.Second):
			}
			client.mu.Lock()
			client.onRead = nil
			client.onAfterRead = nil
			client.mu.Unlock()
			if err := publisher.Publish(context.Background(), current.Generation(), next); err != nil {
				t.Errorf("concurrent publish failed: %v", err)
			}
			close(headReady)
		}
		observed, err := reader.Read(t.Context())
		<-headReady
		if err != nil || observed == nil || observed.Generation() != next.Generation() {
			t.Fatalf("witness-before-head straddle: observed=%v err=%v", observed, err)
		}
	})

	t.Run("genesis_linearized_before_head_refreshes", func(t *testing.T) {
		source, client, _ := newCatalogAuthorityFixture(t)
		emptyCatalogAuthorityRows(client)
		genesis := testCatalogAuthoritySnapshot(t, 1)
		reader := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x93)
		publisher := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x94)
		genesisDone := make(chan struct{})
		var genesisReads atomic.Int32
		client.onAfterRead = func(key []byte) {
			if bytes.Equal(key, replicatedCatalogGenesisKey) && genesisReads.Add(1) == 1 {
				close(genesisDone)
			}
		}
		client.onRead = func(key []byte) {
			if !bytes.Equal(key, replicatedCatalogHeadKey) {
				return
			}
			select {
			case <-genesisDone:
			case <-time.After(2 * time.Second):
			}
			client.mu.Lock()
			client.onRead = nil
			client.onAfterRead = nil
			client.mu.Unlock()
			if err := publisher.Publish(context.Background(), 0, genesis); err != nil {
				t.Errorf("concurrent genesis publish failed: %v", err)
			}
		}
		observed, err := reader.Read(t.Context())
		if err != nil || observed == nil || observed.Generation() != 1 {
			t.Fatalf("genesis-before-head straddle: observed=%v err=%v", observed, err)
		}
	})
}

func TestReplicatedCatalogPublishParallelStraddleEdgeCases(t *testing.T) {
	t.Run("witness_linearized_before_head_succeeds", func(t *testing.T) {
		source, client, current := newCatalogAuthorityFixture(t)
		genNext := testCatalogAuthoritySnapshot(t, current.Generation()+1)
		genAfter := testCatalogAuthoritySnapshot(t, current.Generation()+2)
		peerA := newCatalogAuthorityPeer(t, source, NewCatalogHolder(genNext), 0x95)
		peerB := newCatalogAuthorityPeer(t, source, NewCatalogHolder(current), 0x96)
		witnessDone := make(chan struct{})
		var witnessReads atomic.Int32
		client.onAfterRead = func(key []byte) {
			if bytes.Equal(key, replicatedCatalogHeadWitnessKey) && witnessReads.Add(1) == 1 {
				close(witnessDone)
			}
		}
		client.onRead = func(key []byte) {
			if !bytes.Equal(key, replicatedCatalogHeadKey) {
				return
			}
			select {
			case <-witnessDone:
			case <-time.After(2 * time.Second):
			}
			client.mu.Lock()
			client.onRead = nil
			client.onAfterRead = nil
			client.mu.Unlock()
			if err := peerB.Publish(context.Background(), current.Generation(), genNext); err != nil {
				t.Errorf("peerB publish genNext failed: %v", err)
			}
		}
		if err := peerA.Publish(t.Context(), genNext.Generation(), genAfter); err != nil {
			t.Fatalf("peerA Publish under witness-before-head straddle: %v", err)
		}
		got, err := peerB.Read(t.Context())
		if err != nil || got.Generation() != genAfter.Generation() {
			t.Fatalf("post-publish read: got=%v err=%v", got, err)
		}
	})

	t.Run("genesis_linearized_before_head_succeeds", func(t *testing.T) {
		source, client, _ := newCatalogAuthorityFixture(t)
		emptyCatalogAuthorityRows(client)
		gen1 := testCatalogAuthoritySnapshot(t, 1)
		gen2 := testCatalogAuthoritySnapshot(t, 2)
		peerA := newCatalogAuthorityPeer(t, source, NewCatalogHolder(gen1), 0x97)
		peerB := newCatalogAuthorityPeer(t, source, NewCatalogHolder(nil), 0x98)
		genesisDone := make(chan struct{})
		var genesisReads atomic.Int32
		client.onAfterRead = func(key []byte) {
			if bytes.Equal(key, replicatedCatalogGenesisKey) && genesisReads.Add(1) == 1 {
				close(genesisDone)
			}
		}
		client.onRead = func(key []byte) {
			if !bytes.Equal(key, replicatedCatalogHeadKey) {
				return
			}
			select {
			case <-genesisDone:
			case <-time.After(2 * time.Second):
			}
			client.mu.Lock()
			client.onRead = nil
			client.onAfterRead = nil
			client.mu.Unlock()
			if err := peerB.Publish(context.Background(), 0, gen1); err != nil {
				t.Errorf("peerB publish gen1 failed: %v", err)
			}
		}
		if err := peerA.Publish(t.Context(), 1, gen2); err != nil {
			t.Fatalf("peerA Publish under genesis-before-head straddle: %v", err)
		}
		got, err := peerB.Read(t.Context())
		if err != nil || got.Generation() != 2 {
			t.Fatalf("post-publish read: got=%v err=%v", got, err)
		}
	})
}

func TestReplicatedCatalogParallelReadPublishStress(t *testing.T) {
	publisher, _, current := newCatalogAuthorityFixture(t)
	readerA := newCatalogAuthorityPeer(t, publisher, NewCatalogHolder(nil), 0x99)
	readerB := newCatalogAuthorityPeer(t, publisher, NewCatalogHolder(nil), 0x9a)
	const updates = 30
	ctx := t.Context()
	done := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for _, reader := range []*ReplicatedCatalogAuthority{readerA, readerB} {
		wg.Add(1)
		go func(r *ReplicatedCatalogAuthority) {
			defer wg.Done()
			var lastGen uint64
			for {
				select {
				case <-done:
					return
				default:
				}
				cut, err := r.readCatalogCutOnce(ctx)
				if errors.Is(err, errCatalogReadAdvanced) {
					continue
				}
				if err != nil {
					errCh <- err
					return
				}
				if cut.snapshot.Generation() < lastGen {
					errCh <- errors.New("non-monotonic generation observed")
					return
				}
				lastGen = cut.snapshot.Generation()
			}
		}(reader)
	}
	gen := current.Generation()
	for range updates {
		next := testCatalogAuthoritySnapshot(t, gen+1)
		if err := publisher.Publish(ctx, gen, next); err != nil {
			close(done)
			wg.Wait()
			t.Fatalf("publish gen %d: %v", gen+1, err)
		}
		gen++
	}
	close(done)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader failed: %v", err)
	}
}

func BenchmarkReplicatedCatalogCutOnceParallel(b *testing.B) {
	authority, _, _ := newCatalogAuthorityFixture(&testing.T{})
	ctx := b.Context()
	b.ResetTimer()
	for b.Loop() {
		if _, err := authority.readCatalogCutOnce(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

// widestCanonicalIntent returns a canonical JSON intent of exactly size bytes.
func widestCanonicalIntent(t testing.TB, size int) []byte {
	t.Helper()
	const frame = len(`{"k":""}`)
	intent := append(append([]byte(`{"k":"`), bytes.Repeat([]byte{'x'}, size-frame)...), `"}`...)
	canonical, err := vibejson.AppendCanonicalize(nil, intent)
	if err != nil || !bytes.Equal(canonical, intent) || len(intent) != size {
		t.Fatalf("intent fixture is not canonical: %v", err)
	}
	return intent
}
