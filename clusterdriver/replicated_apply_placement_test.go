package clusterdriver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/orderedkey"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestReplicatedApplyOwnershipTransitionReopensThroughWriteOnceBinding(t *testing.T) {
	below, outside := func() (replicatedPlacementProbe, replicatedPlacementProbe) {
		probes := testReplicatedPlacementProbes(t)
		return probes[0], probes[1]
	}()
	path, database, base := bindReplicatedApplyTestRoot(t, "ownership-transition")
	bootstrap := testReplicatedApplyBootstrap()
	options := testReplicatedApplyOptions()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	if _, err := claim.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, conf); err != nil {
		t.Fatal(err)
	}
	binding := replicatedStateBindingAt(base, options.Placement.Range)
	retained := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: outside.point}}
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: binding, ExpectedReplicaSetVersion: 2,
		SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch:  binding.OwnershipEpoch + 1,
		ToRoutingVersion:  binding.RoutingVersion + 1,
		ToRouteGeneration: binding.RouteGeneration + 1,
		ToOwnedRange:      retained,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := claim.AdmitCommand(transition); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), transition); err != nil {
		t.Fatal(err)
	}
	cut, err := claim.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	state := cut.State()
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if state.Binding.OwnershipEpoch != binding.OwnershipEpoch+1 ||
		state.Binding.RoutingVersion != binding.RoutingVersion+1 ||
		state.Binding.RouteGeneration != binding.RouteGeneration+1 ||
		state.Binding.OwnedRange != retained {
		t.Fatalf("transitioned SQL state = %+v", state.Binding)
	}
	profile, err := claim.CapacityQualificationProfile()
	if err != nil {
		t.Fatal(err)
	}
	if profile.Binding.Authority.OwnershipEpoch != binding.OwnershipEpoch ||
		profile.Binding.Authority.RoutingVersion != binding.RoutingVersion ||
		profile.Binding.Authority.RouteGeneration != binding.RouteGeneration {
		t.Fatalf("immutable profile unexpectedly changed after transition: %+v", profile.Binding.Authority)
	}
	authorityFence, err := claim.SnapshotAuthorizationFence()
	if err != nil {
		t.Fatal(err)
	}
	if authorityFence.ReplicaSetVersion != state.ReplicaSetVersion ||
		authorityFence.Binding.OwnershipEpoch != state.Binding.OwnershipEpoch ||
		authorityFence.Binding.RoutingVersion != state.Binding.RoutingVersion ||
		authorityFence.Binding.RouteGeneration != state.Binding.RouteGeneration {
		t.Fatalf("live authority fence = %+v, want transitioned state %+v", authorityFence, state.Binding)
	}
	advanced := base.Clone()
	advanced.Binding.Authority.OwnershipEpoch = state.Binding.OwnershipEpoch
	advanced.Binding.Authority.RoutingVersion = state.Binding.RoutingVersion
	advanced.Binding.Authority.RouteGeneration = state.Binding.RouteGeneration
	appendAtCut := func(command replication.Command) []byte {
		command.ReplicaSetVersion = state.ReplicaSetVersion
		encoded, err := replication.AppendCommand(nil, command)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	epoch := applyReplicatedApplySessionOpenCommand(t, claim,
		appendAtCut(testReplicatedApplySessionOpenValue(advanced)), 4)
	outsidePut := appendAtCut(testReplicatedApplyCommandValue(advanced, epoch, 2, []replication.Mutation{{
		Kind: replication.MutationPut, Key: outside.key, Value: outside.document,
	}}))
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(5), outsidePut); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, outsidePut); code != replicatedstate.ResultWrongShard {
		t.Fatalf("post-cutover outside put = %d, want ResultWrongShard", code)
	}
	insidePut := appendAtCut(testReplicatedApplyCommandValue(advanced, epoch, 3, []replication.Mutation{{
		Kind: replication.MutationPut, Key: below.key, Value: below.document,
	}}))
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(6), insidePut); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, insidePut); code != replicatedstate.ResultApplied {
		t.Fatalf("post-cutover retained put = %d, want ResultApplied", code)
	}
	if _, err := claim.PointReadInto(
		1, outside.key, 6, base.UserLimits.MaxDocumentBytes, nil,
	); !errors.Is(err, replicatedstate.ErrWrongBinding) {
		t.Fatalf("post-cutover outside point read = %v, want ErrWrongBinding", err)
	}
	if read, err := claim.PointReadInto(
		1, below.key, 6, base.UserLimits.MaxDocumentBytes, nil,
	); err != nil || !read.Found || !bytes.Equal(read.Value, below.document) {
		t.Fatalf("post-cutover retained point read = %+v, %v", read, err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if err != nil || !reopenedIdentity.Equal(identity) {
		t.Fatalf("reopen transitioned claim = %+v, %v", reopenedIdentity, err)
	}
	cut, err = reopenedClaim.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	reopenedState := cut.State()
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if reopenedState.Binding != state.Binding || reopenedState.Applied != 6 {
		t.Fatalf("reopened transitioned state = %+v", reopenedState)
	}
	if err := reopenedClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

type replicatedPlacementProbe struct {
	id       string
	document []byte
	key      []byte
	point    distribution.KeyspacePoint
}

func testReplicatedPlacementProbes(t *testing.T) []replicatedPlacementProbe {
	t.Helper()
	mapper := distribution.NewNativeMapper(1)
	probes := make([]replicatedPlacementProbe, 64)
	for i := range probes {
		id := fmt.Sprintf("placement-%02d", i)
		point, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(id)})
		if err != nil {
			t.Fatal(err)
		}
		key, ok := orderedkey.AppendJSONString(nil, []byte(strconvQuote(id)), orderedkey.Ascending)
		if !ok {
			t.Fatal("test placement string did not encode")
		}
		probes[i] = replicatedPlacementProbe{
			id: id, document: []byte(fmt.Sprintf(`{"id":%s}`, strconvQuote(id))), key: key, point: point,
		}
	}
	sort.Slice(probes, func(i, j int) bool {
		return distribution.ComparePoints(probes[i].point, probes[j].point) < 0
	})
	return []replicatedPlacementProbe{probes[8], probes[24], probes[40]}
}

func strconvQuote(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func completionResultCode(t *testing.T, claim *ReplicatedApply, command []byte) uint32 {
	code, _ := completionResult(t, claim, command)
	return code
}

func completionResult(
	t *testing.T,
	claim *ReplicatedApply,
	command []byte,
) (uint32, uint16) {
	t.Helper()
	lookup, err := claim.LookupCompletion(command)
	if err != nil {
		t.Fatalf("LookupCompletion: %v", err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		t.Fatalf("OpenCompletion: %v", err)
	}
	return completion.ResultCode, completion.ResultFormat
}

func TestReplicatedApplyCapacityQualificationProfile(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "capacity-profile")
	options := testReplicatedApplyOptions()
	bootstrap := testReplicatedApplyBootstrap()
	claim, _, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}

	want := ReplicatedApplyCapacityProfile{
		Binding: base.Binding, ApplyFormat: ReplicatedApplyFormat,
		MaxSessions: options.MaxSessions, RetryWindow: options.RetryWindow,
	}
	want.RelationManifestDigest, err = claim.machine.RelationManifestDigest()
	if err != nil || want.RelationManifestDigest == ([sha256.Size]byte{}) {
		t.Fatalf("portable relation manifest digest = %x,%v",
			want.RelationManifestDigest, err)
	}
	checkpoint := uint64(0)
	assertProfile := func(label string, want ReplicatedApplyCapacityProfile, maxCheckpoint uint64) {
		t.Helper()
		got, err := claim.CapacityQualificationProfile()
		if err != nil {
			t.Fatalf("%s capacity profile: %v", label, err)
		}
		if got.CheckpointApplied < checkpoint || got.CheckpointApplied > maxCheckpoint ||
			got.CheckpointApplied > got.Applied {
			t.Fatalf(
				"%s checkpoint cut = %d, want monotonic [%d,%d] at applied %d",
				label, got.CheckpointApplied, checkpoint, maxCheckpoint, got.Applied,
			)
		}
		checkpoint = got.CheckpointApplied
		got.CheckpointApplied = 0
		if got != want {
			t.Fatalf("%s capacity profile = %+v; want %+v", label, got, want)
		}
	}
	assertProfile("uninitialized", want, 0)
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	want.Initialized, want.Applied = true, 1
	// The first state is certified as it is published.
	assertProfile("bootstrap", want, 1)

	document := []byte(`{"id":"capacity"}`)
	key := testReplicatedApplyKey(t, database, document)
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: document,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
		t.Fatal(err)
	}
	want.Applied, want.SessionCount, want.SessionSlotCount = 3, 1, 2
	want.SessionEpochHighWater = epoch
	// Pressure is deliberately a pre-publication barrier. Platform allocation
	// geometry may make it certify either earlier prefix, but never the just-
	// published index 3 transition and never a cut behind the prior observation.
	assertProfile("applied", want, 2)

	view, err := replication.OpenCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	digest := replicatedstate.SessionKey(view.AuthorityClass, view.Tenant, view.ClientID)
	var storageKey [33]byte
	storageKey[0] = 1
	copy(storageKey[1:], digest[:])
	core := t2aStoreOps(database)
	document, found, err := core.ReplicatedApplyTable().AppendRaw(nil, storageKey[:])
	if err != nil || !found {
		t.Fatalf("retained completion = %q, %t, %v", document, found, err)
	}
	document = bytes.Clone(document)
	if document[8] == '0' {
		document[8] = '1'
	} else {
		document[8] = '0'
	}
	corruptReplicatedApplyTableForTest(
		t, database, base, options.TxnLimits, replicatedstate.SystemTableName,
		func(batch *durable.WriteBatch) error {
			return batch.Put(storageKey[:], document)
		},
	)
	if err := claim.AdmitCommand(command); !errors.Is(err, replicatedstate.ErrSessionCorrupt) ||
		!errors.Is(err, replicatedstate.ErrApplyPoisoned) {
		t.Fatalf("first corrupt admission = %v, want session corruption plus poison", err)
	}
	if got, err := claim.CapacityQualificationProfile(); got != (ReplicatedApplyCapacityProfile{}) ||
		!errors.Is(err, replicatedstate.ErrApplyPoisoned) {
		t.Fatalf("poisoned capacity profile = %+v, %v; want zero, ErrApplyPoisoned", got, err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := claim.CapacityQualificationProfile(); got != (ReplicatedApplyCapacityProfile{}) ||
		!errors.Is(err, ErrReplicatedApplyClosed) {
		t.Fatalf("closed capacity profile = %+v, %v; want zero, ErrReplicatedApplyClosed", got, err)
	}
}

func TestReplicatedApplyMaximumRetryWindowCreatesAndReopens(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "maximum-retry-window")
	options := testReplicatedApplyOptions()
	options.RetryWindow = replicatedstate.MaxSessionRetryWindow
	maxDocuments, err := replicatedstate.RequiredBundleTransactionDocuments(
		base.UserLimits.MaxBatchDocuments, options.RetryWindow, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	options.TxnLimits.MaxDocuments = maxDocuments
	limits := replicatedApplyTransactionSystemLimits(base, options.RetryWindow, false, maxDocuments)
	if limits.MaxBatchDocuments != 3*int(replicatedstate.MaxSessionRetryWindow)+3 ||
		limits.MaxBatchBytes < limits.MaxDocumentBytes+limits.MaxBatchDocuments*limits.MaxKeyBytes {
		t.Fatalf("maximum retry-window system limits = %+v", limits)
	}
	if err := validateReplicatedApplyOptions(base, options); err != nil {
		t.Fatalf("maximum retry-window options: %v", err)
	}
	tooSmall := options
	tooSmall.TxnLimits.MaxDocuments--
	if err := validateReplicatedApplyOptions(base, tooSmall); !errors.Is(
		err, ErrReplicatedApplyMismatch,
	) {
		t.Fatalf("one-short maximum retry-window transaction profile = %v", err)
	}

	bootstrap := testReplicatedApplyBootstrap()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatalf("create maximum retry-window apply storage: %v", err)
	}
	if identity.SystemLimits != limits {
		t.Fatalf("created maximum retry-window limits = %+v, want %+v", identity.SystemLimits, limits)
	}
	collection := t2aStoreOps(database).ReplicatedApplyTable()
	if collection.MaxBatchDocuments() != limits.MaxBatchDocuments ||
		collection.MaxBatchBytes() != limits.MaxBatchBytes {
		t.Fatalf(
			"created maximum retry-window table = docs %d bytes %d, want %+v",
			collection.MaxBatchDocuments(), collection.MaxBatchBytes(), limits,
		)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	profile, err := claim.CapacityQualificationProfile()
	if err != nil || profile.SessionEpochHighWater != epoch ||
		profile.SessionCount != 1 || profile.SessionSlotCount != 1 {
		t.Fatalf("maximum retry-window capacity profile = %+v, %v", profile, err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatalf("validate maximum retry-window storage: %v", err)
	}
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if err != nil || !reopenedIdentity.Equal(identity) || reopenedClaim.Applied() != 2 {
		t.Fatalf("reopen maximum retry-window apply = %+v, %+v, %v", reopenedClaim, reopenedIdentity, err)
	}
	if err := reopenedClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyActivateValidateAndExactReopen(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "apply")
	options := testReplicatedApplyOptions()
	bootstrap := testReplicatedApplyBootstrap()

	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatalf("OpenReplicatedApply: %v", err)
	}
	if identity.Format != ReplicatedApplyFormat || identity.Storage == "" ||
		identity.ValidationDigest == ([32]byte{}) || !identity.Placement.Equal(options.Placement) ||
		identity.ValidationProfile != uint8(replicatedstate.ValidationDeterministicMutation) ||
		identity.TxnLimits != options.TxnLimits || identity.MaxSessions != options.MaxSessions ||
		identity.RetryWindow != options.RetryWindow ||
		identity.Sidecars != canonicalReplicatedApplySidecarsForLimits(identity.SystemLimits) {
		t.Fatalf("apply identity = %+v", identity)
	}
	if got, err := claim.Identity(); err != nil || !got.Equal(identity) {
		t.Fatalf("claim.Identity = %+v,%v; want %+v", got, err, identity)
	}
	core := t2aStoreOps(database)
	core.RLock()
	applyMeta := catalogGetReplicatedApply(core.Catalog())
	hiddenPath := replicatedApplyPath(core, applyMeta)
	if applyMeta == nil || core.ReplicatedApplyTable() == nil ||
		applyMeta.Sidecars != canonicalReplicatedApplySidecarsForLimits(identity.SystemLimits) ||
		core.ReplicatedApplyTable().SealedRecoveryJournalBytes() !=
			identity.Sidecars.SystemRecoveryJournalBytes ||
		core.Catalog().TableCount() != 1 || t2aTableHost(core, "docs") == nil {
		core.RUnlock()
		t.Fatal("activation did not retain one visible table plus hidden participant")
	}
	core.RUnlock()
	if _, err := os.Stat(hiddenPath); err != nil {
		t.Fatalf("hidden storage: %v", err)
	}
	if _, _, err := database.OpenReplicatedApply(base, bootstrap, options); !errors.Is(err, ErrReplicatedApplyBusy) {
		t.Fatalf("second claim = %v, want busy", err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)

	validDocument := []byte(`{"id":"a","n":1}`)
	validKey := testReplicatedApplyKey(t, database, validDocument)
	valid := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: validKey, Value: validDocument,
	})
	beforeClock := t2aTableHost(core, "docs").ConflictsObserve()
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), valid); err != nil {
		t.Fatalf("apply valid PUT: %v", err)
	}
	if got := completionResultCode(t, claim, valid); got != replicatedstate.ResultApplied {
		t.Fatalf("valid result = %d, want applied", got)
	}
	if _, format := completionResult(t, claim, valid); format != replicatedstate.ResultFormatMutation {
		t.Fatalf("valid result format = %d, want current format", format)
	}
	if after := t2aTableHost(core, "docs").ConflictsObserve(); after <= beforeClock {
		t.Fatalf("conflict clock did not advance: before=%d after=%d", beforeClock, after)
	}
	got, found, err := t2aTableHost(core, "docs").Durable().AppendRaw(nil, validKey)
	if err != nil || !found || !bytes.Equal(got, validDocument) {
		t.Fatalf("stored row = %q,%v,%v", got, found, err)
	}

	wrongKey, _ := orderedkey.AppendJSONString(nil, []byte(`"wrong"`), orderedkey.Ascending)
	invalid := testReplicatedApplyCommand(base, epoch, 3, replication.Mutation{
		Kind: replication.MutationPut, Key: wrongKey, Value: []byte(`{"id":"b"}`),
	})
	beforeRefusalClock := t2aTableHost(core, "docs").ConflictsObserve()
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(4), invalid); err != nil {
		t.Fatalf("apply invalid PUT refusal: %v", err)
	}
	if after := t2aTableHost(core, "docs").ConflictsObserve(); after != beforeRefusalClock {
		t.Fatalf("definite pre-user refusal advanced conflict clock: before=%d after=%d",
			beforeRefusalClock, after)
	}
	if got := completionResultCode(t, claim, invalid); got != replicatedstate.ResultInvalidDocument {
		t.Fatalf("invalid result = %d, want invalid-document", got)
	}
	if _, found, err := t2aTableHost(core, "docs").Durable().AppendRaw(nil, wrongKey); err != nil || found {
		t.Fatalf("invalid PUT durable row found=%v err=%v", found, err)
	}

	deleteAbsent := testReplicatedApplyCommand(base, epoch, 4, replication.Mutation{
		Kind: replication.MutationDelete, Key: wrongKey,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(5), deleteAbsent); err != nil {
		t.Fatalf("apply canonical absent DELETE: %v", err)
	}
	if got := completionResultCode(t, claim, deleteAbsent); got != replicatedstate.ResultApplied {
		t.Fatalf("absent DELETE result = %d, want applied", got)
	}
	deleteMalformed := testReplicatedApplyCommand(base, epoch, 5, replication.Mutation{
		Kind: replication.MutationDelete, Key: []byte("not-an-ordered-key"),
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(6), deleteMalformed); err != nil {
		t.Fatalf("apply malformed DELETE refusal: %v", err)
	}
	if got := completionResultCode(t, claim, deleteMalformed); got != replicatedstate.ResultInvalidDocument {
		t.Fatalf("malformed DELETE result = %d, want invalid-document", got)
	}

	semanticRefusals := []struct {
		name string
		key  []byte
		doc  []byte
		want uint32
	}{
		{"missing_primary", wrongKey, []byte(`{"other":1}`), replicatedstate.ResultInvalidDocument},
		{"null_primary", wrongKey, []byte(`{"id":null}`), replicatedstate.ResultInvalidDocument},
		{"object_primary", wrongKey, []byte(`{"id":{"x":1}}`), replicatedstate.ResultInvalidDocument},
		{"oversize_derived_key", wrongKey,
			[]byte(`{"id":"` + string(bytes.Repeat([]byte{'x'}, 300)) + `"}`),
			replicatedstate.ResultTargetBound},
	}
	nextIndex := uint64(7)
	nextSequence := uint64(6)
	for _, refusal := range semanticRefusals {
		t.Run(refusal.name, func(t *testing.T) {
			command := testReplicatedApplyCommand(base, epoch, nextSequence, replication.Mutation{
				Kind: replication.MutationPut, Key: refusal.key, Value: refusal.doc,
			})
			if _, err := claim.ApplyNormal(testReplicatedApplyMeta(nextIndex), command); err != nil {
				t.Fatalf("apply refusal: %v", err)
			}
			if got := completionResultCode(t, claim, command); got != refusal.want {
				t.Fatalf("result = %d, want %d", got, refusal.want)
			}
			nextIndex++
			nextSequence++
		})
	}

	// Validation observes only the final last-write-wins mutation, but still
	// runs before no-op elision. Invalid→valid is accepted; valid→invalid is a
	// deterministic refusal and cannot mutate the row.
	lwwDocument := []byte(`{"id":"lww","n":2}`)
	lwwKey := testReplicatedApplyKey(t, database, lwwDocument)
	lwwApplied := testReplicatedApplyCommand(base, epoch, nextSequence,
		replication.Mutation{Kind: replication.MutationPut, Key: lwwKey, Value: []byte(`{"id":"wrong"}`)},
		replication.Mutation{Kind: replication.MutationPut, Key: lwwKey, Value: lwwDocument},
	)
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(nextIndex), lwwApplied); err != nil {
		t.Fatalf("apply final-valid LWW: %v", err)
	}
	if got := completionResultCode(t, claim, lwwApplied); got != replicatedstate.ResultApplied {
		t.Fatalf("final-valid LWW result = %d", got)
	}
	nextIndex++
	nextSequence++
	lwwRefused := testReplicatedApplyCommand(base, epoch, nextSequence,
		replication.Mutation{Kind: replication.MutationPut, Key: lwwKey, Value: lwwDocument},
		replication.Mutation{Kind: replication.MutationPut, Key: lwwKey, Value: []byte(`{"id":"wrong"}`)},
	)
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(nextIndex), lwwRefused); err != nil {
		t.Fatalf("apply final-invalid LWW refusal: %v", err)
	}
	if got := completionResultCode(t, claim, lwwRefused); got != replicatedstate.ResultInvalidDocument {
		t.Fatalf("final-invalid LWW result = %d", got)
	}
	nextIndex++

	deletePresent := testReplicatedApplyCommand(base, epoch, nextSequence+1, replication.Mutation{
		Kind: replication.MutationDelete, Key: validKey,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(nextIndex), deletePresent); err != nil {
		t.Fatalf("apply present DELETE: %v", err)
	}
	if got := completionResultCode(t, claim, deletePresent); got != replicatedstate.ResultApplied {
		t.Fatalf("present DELETE result = %d", got)
	}
	finalApplied := nextIndex

	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatalf("read session during apply claim: %v", err)
	}
	if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"direct"}`)}); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("direct INSERT = %v, want fenced", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatalf("close apply claim: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close activated root: %v", err)
	}

	if db, err := OpenReplicatedShardStore(path, base); !errors.Is(err, ErrReplicatedApplyMismatch) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("base-only open = %v, want apply mismatch", err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatalf("exact activated open: %v", err)
	}
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if err != nil || !reopenedIdentity.Equal(identity) {
		t.Fatalf("reopen claim = %+v,%v; want %+v", reopenedIdentity, err, identity)
	}
	if reopenedClaim.Applied() != finalApplied {
		t.Fatalf("reopened Applied = %d, want %d", reopenedClaim.Applied(), finalApplied)
	}
	if _, err := reopenedClaim.LookupCompletion(valid); !errors.Is(err, replicatedstate.ErrRetryRetired) {
		t.Fatalf("reopened retired retry = %v, want ErrRetryRetired", err)
	}
	if got := completionResultCode(t, reopenedClaim, deletePresent); got != replicatedstate.ResultApplied {
		t.Fatalf("reopened completion result = %d", got)
	}
	if err := reopenedClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyPlacementRangeAndAdmissionParity(t *testing.T) {
	below, inside, upper := func() (
		replicatedPlacementProbe, replicatedPlacementProbe, replicatedPlacementProbe,
	) {
		probes := testReplicatedPlacementProbes(t)
		return probes[0], probes[1], probes[2]
	}()
	_, database, base := bindReplicatedApplyTestRoot(t, "placement-range")
	options := testReplicatedApplyOptions()
	options.Placement.Range = distribution.KeyRange{
		Start: inside.point, End: distribution.KeyspaceEnd{Point: upper.point},
	}
	bootstrap := testReplicatedApplyBootstrap()
	claim, _, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = claim.Close()
		_ = database.Close()
	}()
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)

	apply := func(index, sequence uint64, probe replicatedPlacementProbe, kind replication.MutationKind) []byte {
		t.Helper()
		mutation := replication.Mutation{Kind: kind, Key: probe.key}
		if kind == replication.MutationPut {
			mutation.Value = probe.document
		}
		command := testReplicatedApplyCommand(base, epoch, sequence, mutation)
		if _, err := claim.ApplyNormal(testReplicatedApplyMeta(index), command); err != nil {
			t.Fatalf("ApplyNormal(%s): %v", probe.id, err)
		}
		return command
	}

	insidePut := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: inside.key, Value: inside.document,
	})
	if err := claim.AdmitCommand(insidePut); err != nil {
		t.Fatalf("admit range start: %v", err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), insidePut); err != nil {
		t.Fatal(err)
	}
	if code, format := completionResult(t, claim, insidePut); code != replicatedstate.ResultApplied || format != replicatedstate.ResultFormatMutation {
		t.Fatalf("range start completion = code %d format %d", code, format)
	}

	for i, probe := range []replicatedPlacementProbe{below, upper} {
		sequence := uint64(i + 3)
		mutations := []replication.Mutation{{
			Kind: replication.MutationPut, Key: probe.key, Value: probe.document,
		}}
		if i == 1 {
			// Placement validation observes the final collapsed mutation. An
			// invalid earlier value cannot mask the final wrong-shard value.
			mutations = append([]replication.Mutation{{
				Kind: replication.MutationPut, Key: probe.key, Value: []byte(`{"id":"mismatch"}`),
			}}, mutations...)
		}
		command := testReplicatedApplyCommand(base, epoch, sequence, mutations...)
		if err := claim.AdmitCommand(command); !errors.Is(err, replicatedstate.ErrAdmissionBound) {
			t.Fatalf("admit wrong-shard %s = %v", probe.id, err)
		}
		if _, err := claim.ApplyNormal(testReplicatedApplyMeta(sequence+1), command); err != nil {
			t.Fatal(err)
		}
		if code, format := completionResult(t, claim, command); code != replicatedstate.ResultWrongShard || format != replicatedstate.ResultFormatMutation {
			t.Fatalf("wrong-shard %s completion = code %d format %d", probe.id, code, format)
		}
	}

	absentUpper := testReplicatedApplyCommand(base, epoch, 5, replication.Mutation{
		Kind: replication.MutationDelete, Key: upper.key,
	})
	if err := claim.AdmitCommand(absentUpper); !errors.Is(err, replicatedstate.ErrAdmissionBound) {
		t.Fatalf("admit absent wrong-shard DELETE = %v", err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(6), absentUpper); err != nil {
		t.Fatal(err)
	}
	if code, format := completionResult(t, claim, absentUpper); code != replicatedstate.ResultWrongShard || format != replicatedstate.ResultFormatMutation {
		t.Fatalf("absent wrong-shard DELETE = code %d format %d", code, format)
	}

	presentInside := apply(7, 6, inside, replication.MutationDelete)
	if code := completionResultCode(t, claim, presentInside); code != replicatedstate.ResultApplied {
		t.Fatalf("present in-range DELETE = %d", code)
	}
	validator := newReplicatedSQLMutationValidator(
		base, t2aTableHost(t2aStoreOps(database), "docs"), options.Placement,
	)
	if got := validator.ValidateDelete(upper.key, upper.document, true); got != replicatedstate.MutationValidationWrongShard {
		t.Fatalf("pure present wrong-shard DELETE validation = %d", got)
	}

	// A forbidden out-of-band row is never followed by another apply. Capturing
	// a coherent cut remains cheap; the explicit canonical audit independently
	// re-routes the complete image and rejects the row.
	corruptReplicatedApplyTableForTest(
		t, database, base, options.TxnLimits, base.UserTable,
		func(batch *durable.WriteBatch) error { return batch.Put(upper.key, upper.document) },
	)
	snapshot, err := claim.machine.Snapshot("docs")
	if err != nil {
		t.Fatalf("coherent snapshot = %v", err)
	}
	_, auditErr := snapshot.CanonicalImageDigest()
	closeErr := snapshot.Close()
	if !errors.Is(auditErr, replicatedstate.ErrSchemaProfile) || closeErr != nil {
		t.Fatalf("wrong-shard image audit = %v, close = %v", auditErr, closeErr)
	}
}

func TestReplicatedSQLPlacementValidatorEscapedStringAndClosedScalarSet(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "placement-validator")
	defer database.Close()
	table := t2aTableHost(t2aStoreOps(database), "docs")
	profile := testReplicatedApplyOptions().Placement
	validator := newReplicatedSQLMutationValidator(base, table, profile)

	escaped := []byte(`{"id":"quote\\\" slash\\\\ line\\n"}`)
	escapedKey, err := documentKey(escaped, "/id", table.Primary(), base.UserLimits.MaxKeyBytes)
	if err != nil {
		t.Fatal(err)
	}
	if got := validator.ValidatePut([]byte(escapedKey), escaped); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("escaped shard-key PUT = %d", got)
	}
	if got := validator.ValidateDelete([]byte(escapedKey), escaped, true); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("escaped present DELETE = %d", got)
	}
	if allocations := testing.AllocsPerRun(1000, func() {
		if got := validator.ValidatePut([]byte(escapedKey), escaped); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("escaped shard-key PUT = %d", got)
		}
		if got := validator.ValidateDelete([]byte(escapedKey), escaped, true); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("escaped present DELETE = %d", got)
		}
	}); allocations != 0 {
		t.Fatalf("warmed escaped PUT + present DELETE allocations = %v, want 0", allocations)
	}

	boolean := []byte(`{"id":true}`)
	booleanKey, err := documentKey(boolean, "/id", table.Primary(), base.UserLimits.MaxKeyBytes)
	if err != nil {
		t.Fatal(err)
	}
	if got := validator.ValidatePut([]byte(booleanKey), boolean); got != replicatedstate.MutationValidationInvalid {
		t.Fatalf("boolean placement scalar = %d, want invalid", got)
	}
}

func TestReplicatedSQLPlacementValidatorCanonicalNumberParity(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "placement-number")
	defer database.Close()
	table := t2aTableHost(t2aStoreOps(database), "docs")
	number, err := distribution.NewNumber("1")
	if err != nil {
		t.Fatal(err)
	}
	point, err := distribution.NewNativeMapper(1).PointFor([]distribution.Scalar{number})
	if err != nil {
		t.Fatal(err)
	}
	profile := testReplicatedApplyOptions().Placement
	profile.Range = distribution.KeyRange{
		Start: point, End: distribution.KeyspaceEnd{Max: true},
	}
	validator := newReplicatedSQLMutationValidator(base, table, profile)

	documents := [][]byte{[]byte(`{"id":1}`), []byte(`{"id":1.0}`), []byte(`{"id":1e0}`)}
	var canonicalKey []byte
	for _, document := range documents {
		key, err := documentKey(document, "/id", table.Primary(), base.UserLimits.MaxKeyBytes)
		if err != nil {
			t.Fatalf("documentKey(%s): %v", document, err)
		}
		if canonicalKey == nil {
			canonicalKey = []byte(key)
		} else if !bytes.Equal(canonicalKey, []byte(key)) {
			t.Fatalf("number spelling %s encoded key %x, want %x", document, key, canonicalKey)
		}
		if got := validator.ValidatePut([]byte(key), document); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("number spelling %s PUT = %d", document, got)
		}
		if got := validator.ValidateDelete([]byte(key), document, true); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("number spelling %s present DELETE = %d", document, got)
		}
	}
	if got := validator.ValidateDelete(canonicalKey, nil, false); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("canonical absent number DELETE = %d", got)
	}
	if allocations := testing.AllocsPerRun(1000, func() {
		if got := validator.ValidateDelete(canonicalKey, nil, false); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("canonical absent number DELETE = %d", got)
		}
	}); allocations != 0 {
		t.Fatalf("warmed absent number DELETE allocations = %v, want 0", allocations)
	}
}

func TestReplicatedSQLPlacementValidatorScratchIsConcurrentAndAllocationFree(t *testing.T) {
	primary, err := vibejson.CompilePointer("/id")
	if err != nil {
		t.Fatal(err)
	}
	identity := ReplicatedShardStoreIdentity{
		Binding:         ReplicatedShardStoreBinding{Distribution: "test"},
		UserTable:       "docs",
		UserPrimaryKeys: []string{"/id"},
		UserLimits:      ReplicatedShardStoreLimits{MaxKeyBytes: 256},
	}
	validator := newReplicatedSQLMutationValidator(
		identity, t2aValidatorTable(nil, nil, primary), testReplicatedApplyOptions().Placement,
	)
	escaped := []byte(`{"id":"quote\\\" slash\\\\ line\\n"}`)
	escapedKeyText, err := documentKey(escaped, "/id", primary, identity.UserLimits.MaxKeyBytes)
	if err != nil {
		t.Fatal(err)
	}
	escapedKey := []byte(escapedKeyText)
	numberKey, ok := orderedkey.AppendNumber(nil, []byte("1"), orderedkey.Ascending)
	if !ok {
		t.Fatal("number key did not encode")
	}

	if got := validator.ValidatePut(escapedKey, escaped); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("warm escaped PUT = %d", got)
	}
	if got := validator.ValidateDelete(numberKey, nil, false); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("warm absent number DELETE = %d", got)
	}
	var putResult, deleteResult replicatedstate.MutationValidation
	if allocations := testing.AllocsPerRun(1000, func() {
		putResult = validator.ValidatePut(escapedKey, escaped)
		deleteResult = validator.ValidateDelete(numberKey, nil, false)
	}); allocations != 0 {
		t.Fatalf("warmed PUT + absent DELETE allocations = %v, want 0", allocations)
	}
	if putResult != replicatedstate.MutationValidationAccept ||
		deleteResult != replicatedstate.MutationValidationAccept {
		t.Fatalf("warmed validation = PUT %d, DELETE %d", putResult, deleteResult)
	}
	var canonicalNumberKey []byte
	for _, document := range [][]byte{
		[]byte(`{"id":1}`), []byte(`{"id":1.0}`), []byte(`{"id":1e0}`),
	} {
		keyText, keyErr := documentKey(document, "/id", primary, identity.UserLimits.MaxKeyBytes)
		if keyErr != nil {
			t.Fatalf("number key for %s: %v", document, keyErr)
		}
		key := []byte(keyText)
		if canonicalNumberKey == nil {
			canonicalNumberKey = bytes.Clone(key)
		} else if !bytes.Equal(key, canonicalNumberKey) {
			t.Fatalf("number key for %s = %x, want %x", document, key, canonicalNumberKey)
		}
		if got := validator.ValidatePut(key, document); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("number PUT for %s = %d", document, got)
		}
	}

	const workers, iterations = 8, 2000
	start := make(chan struct{})
	failures := make(chan string, workers)
	var group sync.WaitGroup
	group.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer group.Done()
			<-start
			for iteration := 0; iteration < iterations; iteration++ {
				if got := validator.ValidatePut(escapedKey, escaped); got != replicatedstate.MutationValidationAccept {
					failures <- fmt.Sprintf("concurrent escaped PUT = %d", got)
					return
				}
				if got := validator.ValidateDelete(numberKey, nil, false); got != replicatedstate.MutationValidationAccept {
					failures <- fmt.Sprintf("concurrent absent DELETE = %d", got)
					return
				}
			}
		}()
	}
	close(start)
	group.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
}
