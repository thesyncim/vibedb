package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestSplitCaptureActivationExactReplayAndDivergence(t *testing.T) {
	f := newCapturedRelationBundleFixture(t)
	var captures int
	var active *sessionLeaseCapture
	f.machine.options.TransitionCaptureFactory = func(a SplitCaptureActivation) (TransitionCapture, error) {
		captures++
		active = &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}
		return active, nil
	}
	prototype := commandValue(f.binding, 1)
	prototype.AuthorityClass = replication.CommandAuthorityTopology
	prototype.ClientID = id128(99)
	_, _, epoch := applySessionOpen(t, f.machine, 3, prototype)
	state := cloneState(f.machine.state)
	nested := splitcapture.Command{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3}, RelationManifestDigest: [32]byte{4}, LineageDigest: [32]byte{5}, BindingDigest: SplitCaptureBindingDigest(state.Binding), PriorEntryDigest: state.LastEntryDigest, PriorDataChainDigest: state.DataChainDigest, PriorApplied: state.Applied, PriorTerm: state.LastTerm, SourceGeneration: state.Binding.RouteGeneration, SchemaGeneration: state.Binding.SchemaGeneration, Spec: []byte("portable")}
	body, err := splitcapture.AppendCommand(nil, nested)
	if err != nil {
		t.Fatal(err)
	}
	command := prototype
	command.Kind = replication.CommandSplitCaptureActivate
	command.ClientEpoch = epoch
	command.ClientSequence = 2
	command.Batches = nil
	command.SplitCaptureActivation = body
	command.Fingerprint = sha256.Sum256([]byte("activate"))
	if _, err = f.machine.ApplyNormal(normalMeta(4), encodeCommand(t, command)); err != nil {
		t.Fatal(err)
	}
	completion, _, _ := openMutationCompletion(t, f.machine, encodeCommand(t, command))
	if completion.ResultCode != ResultApplied || completion.AppliedSequence != 4 {
		t.Fatalf("capture activation did not retain its exact completion: %+v", completion)
	}
	witness, ok := f.machine.SplitCaptureActivation()
	if !ok || witness.Applied != 4 || !bytes.Equal(witness.Command.Spec, nested.Spec) || captures != 1 || active == nil {
		t.Fatalf("witness=%+v ok=%v captures=%d", witness, ok, captures)
	}
	retry := command
	retry.ClientSequence = 3
	retry.Fingerprint = sha256.Sum256([]byte("retry"))
	if _, err = f.machine.ApplyNormal(normalMeta(5), encodeCommand(t, retry)); err != nil {
		t.Fatalf("exact replay: %v", err)
	}
	if captures != 1 {
		t.Fatalf("exact replay capture begins=%d", captures)
	}
	divergentNested := nested
	divergentNested.Operation[0]++
	divergentBody, _ := splitcapture.AppendCommand(nil, divergentNested)
	divergent := command
	divergent.ClientSequence = 4
	divergent.Fingerprint = sha256.Sum256([]byte("divergent"))
	divergent.SplitCaptureActivation = divergentBody
	if _, err = f.machine.ApplyNormal(normalMeta(6), encodeCommand(t, divergent)); err != nil {
		t.Fatalf("divergent apply should settle conflict: %v", err)
	}
	after, _ := f.machine.SplitCaptureActivation()
	if after.Command.Operation != nested.Operation || captures != 1 {
		t.Fatalf("divergent activation replaced witness or capture")
	}
	options := f.options
	var recovered *sessionLeaseCapture
	options.TransitionCaptureFactory = func(a SplitCaptureActivation) (TransitionCapture, error) {
		recovered = &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}
		return recovered, nil
	}
	reopened, err := OpenBundle(f.binding, testBootstrap(), f.system, relationBundleCollections(f.base, f.global, f.index, RelationGlobalIndex), f.log, options)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	restored, present := reopened.SplitCaptureActivation()
	if !present || restored.Applied != 4 || recovered == nil || recovered.current != 6 {
		t.Fatalf("reopen witness=%+v present=%v capture=%+v", restored, present, recovered)
	}
	if _, err = reopened.ApplyNormal(normalMeta(7), nil); err != nil || recovered.current != 7 {
		t.Fatalf("post-reopen apply capture=%d err=%v", recovered.current, err)
	}
}

func TestSplitCaptureActivationStaleCutSettlesWithoutPoisoning(t *testing.T) {
	f := newCapturedRelationBundleFixture(t)
	captures := 0
	f.machine.options.TransitionCaptureFactory = func(SplitCaptureActivation) (TransitionCapture, error) {
		captures++
		return &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}, nil
	}
	prototype := commandValue(f.binding, 1)
	prototype.AuthorityClass, prototype.ClientID = replication.CommandAuthorityTopology, id128(99)
	_, _, epoch := applySessionOpen(t, f.machine, 3, prototype)
	state := cloneState(f.machine.state)
	nested := splitcapture.Command{Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3}, RelationManifestDigest: [32]byte{4}, LineageDigest: [32]byte{5}, BindingDigest: SplitCaptureBindingDigest(state.Binding), PriorEntryDigest: state.LastEntryDigest, PriorDataChainDigest: state.DataChainDigest, PriorApplied: state.Applied, PriorTerm: state.LastTerm, SourceGeneration: state.Binding.RouteGeneration, SchemaGeneration: state.Binding.SchemaGeneration, Spec: []byte("portable")}
	command := prototype
	command.Kind, command.ClientEpoch, command.ClientSequence = replication.CommandSplitCaptureActivate, epoch, 2
	command.Batches = nil
	command.SplitCaptureActivation, _ = splitcapture.AppendCommand(nil, nested)
	command.Fingerprint = sha256.Sum256([]byte("stale-capture"))
	raw := encodeCommand(t, command)
	if err := f.machine.AdmitCommand(raw); err != nil {
		t.Fatal(err)
	}
	// An already-admitted proposal can be overtaken by another committed entry.
	if _, err := f.machine.ApplyNormal(normalMeta(4), nil); err != nil {
		t.Fatal(err)
	}
	if err := f.machine.AdmitCommand(raw); !errors.Is(err, ErrStaleCommand) {
		t.Fatalf("stale cut admission=%v", err)
	}
	if _, err := f.machine.ApplyNormal(normalMeta(5), raw); err != nil {
		t.Fatalf("stale capture poisoned apply: %v", err)
	}
	completion, _, before := openMutationCompletion(t, f.machine, raw)
	if completion.ResultCode != ResultStaleFence || completion.AppliedSequence != 5 || captures != 0 {
		t.Fatalf("stale capture outcome=%+v captures=%d", completion, captures)
	}
	if _, found := f.machine.SplitCaptureActivation(); found {
		t.Fatal("stale cut activated capture")
	}
	if _, err := f.machine.ApplyNormal(normalMeta(6), raw); err != nil {
		t.Fatal(err)
	}
	_, _, after := openMutationCompletion(t, f.machine, raw)
	if !bytes.Equal(before, after) {
		t.Fatal("stale completion changed on exact retry")
	}
	state = cloneState(f.machine.state)
	nested.PriorApplied, nested.PriorTerm = state.Applied, state.LastTerm
	nested.PriorEntryDigest, nested.PriorDataChainDigest = state.LastEntryDigest, state.DataChainDigest
	command.ClientSequence, command.AckThrough = 3, 2
	command.SplitCaptureActivation, _ = splitcapture.AppendCommand(nil, nested)
	command.Fingerprint = sha256.Sum256([]byte("fresh-capture"))
	raw = encodeCommand(t, command)
	if _, err := f.machine.ApplyNormal(normalMeta(7), raw); err != nil {
		t.Fatal(err)
	}
	completion, _, _ = openMutationCompletion(t, f.machine, raw)
	if completion.ResultCode != ResultApplied || completion.AppliedSequence != 7 || captures != 1 {
		t.Fatalf("fresh capture after refusal=%+v captures=%d", completion, captures)
	}
}

func TestSplitCaptureActivationRepeatedDescendantEpochRetirement(t *testing.T) {
	f := newCapturedRelationBundleFixture(t)
	var captures int
	f.machine.options.TransitionCaptureFactory = func(a SplitCaptureActivation) (TransitionCapture, error) {
		captures++
		return &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}, nil
	}
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	if _, err := f.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryConfChange,
	}, conf); err != nil {
		t.Fatalf("apply conf: %v", err)
	}
	nextIndex := uint64(4)
	activateAtCurrentEpoch := func(opByte byte, clientNum byte, seq uint64, epoch uint64) (replication.Command, uint64) {
		state := cloneState(f.machine.state)
		nested := splitcapture.Command{
			Operation:              [32]byte{opByte},
			PlanDigest:             [32]byte{opByte + 10},
			PartitionerDigest:      [32]byte{opByte + 20},
			RelationManifestDigest: [32]byte{opByte + 30},
			LineageDigest:          [32]byte{opByte + 40},
			BindingDigest:          SplitCaptureBindingDigest(state.Binding),
			PriorEntryDigest:       state.LastEntryDigest,
			PriorDataChainDigest:   state.DataChainDigest,
			PriorApplied:           state.Applied,
			PriorTerm:              state.LastTerm,
			SourceGeneration:       state.Binding.RouteGeneration,
			SchemaGeneration:       state.Binding.SchemaGeneration,
			Spec:                   []byte{opByte, 's', 'p', 'e', 'c'},
		}
		body, err := splitcapture.AppendCommand(nil, nested)
		if err != nil {
			t.Fatal(err)
		}
		cmd := commandValue(state.Binding, 1)
		cmd.AuthorityClass = replication.CommandAuthorityTopology
		cmd.ReplicaSetVersion = state.ReplicaSetVersion
		cmd.ClientID = id128(clientNum)
		cmd.ClientEpoch = epoch
		cmd.ClientSequence = seq
		cmd.Kind = replication.CommandSplitCaptureActivate
		cmd.Batches = nil
		cmd.SplitCaptureActivation = body
		cmd.Fingerprint = sha256.Sum256(body)
		appliedIdx := nextIndex
		nextIndex++
		if _, err := f.machine.ApplyNormal(normalMeta(appliedIdx), encodeCommand(t, cmd)); err != nil {
			t.Fatalf("activate epoch %d: %v", state.Binding.OwnershipEpoch, err)
		}
		completion, _, _ := openMutationCompletion(t, f.machine, encodeCommand(t, cmd))
		if completion.ResultCode != ResultApplied || completion.AppliedSequence != appliedIdx {
			t.Fatalf("epoch %d activation completion=%+v, want ResultApplied at %d", state.Binding.OwnershipEpoch, completion, appliedIdx)
		}
		return cmd, appliedIdx
	}

	// Open topology session once; reuse across epochs with updated binding coordinates.
	openProto := commandValue(f.machine.state.Binding, 1)
	openProto.AuthorityClass = replication.CommandAuthorityTopology
	openProto.ReplicaSetVersion = f.machine.state.ReplicaSetVersion
	openProto.ClientID = id128(99)
	_, _, sessionEpoch := applySessionOpen(t, f.machine, nextIndex, openProto)
	nextIndex++

	// --- Split 1: epoch N -> N+1 (parent -> child) ---
	initialEpoch := f.machine.state.Binding.OwnershipEpoch
	_, act1Idx := activateAtCurrentEpoch(1, 99, 2, sessionEpoch)
	w1, ok := f.machine.SplitCaptureActivation()
	if !ok || w1.Applied != act1Idx || w1.Command.Operation != ([32]byte{1}) || captures != 1 {
		t.Fatalf("split 1 witness=%+v ok=%v captures=%d", w1, ok, captures)
	}
	transition1 := testOwnershipTransition(f.machine.state.Binding, f.machine.state.ReplicaSetVersion)
	transition1.ToOwnedRange = distribution.KeyRange{End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}}}
	encoded1, err := AppendOwnershipTransition(nil, transition1)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.machine.AdmitCommand(encoded1); err != nil {
		t.Fatalf("admit ownership 1: %v", err)
	}
	if _, err := f.machine.ApplyNormal(normalMeta(nextIndex), encoded1); err != nil {
		t.Fatalf("apply ownership 1: %v", err)
	}
	nextIndex++
	if f.machine.state.Binding.OwnershipEpoch != initialEpoch+1 {
		t.Fatalf("ownership epoch after split 1 = %d, want %d", f.machine.state.Binding.OwnershipEpoch, initialEpoch+1)
	}
	if f.machine.splitCaptureActivation != nil {
		t.Fatal("split 1 activation pointer was not cleared from memory on OwnershipEpoch bump")
	}
	if _, found := f.machine.SplitCaptureActivation(); found {
		t.Fatal("split 1 activation was not retired from memory on OwnershipEpoch bump")
	}
	snap, err := f.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := snap.SplitCaptureActivation(); err != nil || found {
		_ = snap.Close()
		t.Fatalf("split 1 activation still in durable system collection: found=%v err=%v", found, err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}

	// Reclaim the retired split capture collection (mirroring post-cutover cleanup).
	var zeroKey [8]byte
	hdrRaw, hdrFound, hdrErr := f.capture.Collection.AppendRaw(nil, zeroKey[:])
	if hdrErr != nil || !hdrFound {
		t.Fatalf("read capture header: found=%v err=%v", hdrFound, hdrErr)
	}
	hdrDigest := sha256.Sum256(hdrRaw)
	for {
		done, reclaimErr := f.machine.ReclaimRetiredSplitCapture(hdrDigest, initialEpoch, 64)
		if reclaimErr != nil {
			t.Fatalf("reclaim split 1 capture: %v", reclaimErr)
		}
		if done {
			break
		}
	}

	// Reopen at epoch N+1 after reclaim: TransitionCaptureFactory must NOT be called for the retired epoch N activation.
	reopenOptions := f.options
	var reopenCaptures int
	reopenOptions.TransitionCaptureFactory = func(a SplitCaptureActivation) (TransitionCapture, error) {
		reopenCaptures++
		return &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}, nil
	}
	reopened, err := OpenBundle(f.binding, testBootstrap(), f.system, relationBundleCollections(f.base, f.global, f.index, RelationGlobalIndex), f.log, reopenOptions)
	if err != nil {
		t.Fatalf("reopen after split 1: %v", err)
	}
	if _, found := reopened.SplitCaptureActivation(); found || reopenCaptures != 0 || reopened.splitCaptureActivation != nil {
		t.Fatalf("reopened epoch N+1 resurrected retired activation: found=%v captures=%d ptr=%v", found, reopenCaptures, reopened.splitCaptureActivation)
	}

	// Reopening after retired capture reclaim with an explicit options.TransitionCapture
	// (e.g. a subsequent schema migration) must attach it rather than silently dropping it.
	directCapture := &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}
	directOpts := f.options
	directOpts.TransitionCaptureFactory = nil
	directOpts.TransitionCapture = directCapture
	reopenedDirect, err := OpenBundle(f.binding, testBootstrap(), f.system, relationBundleCollections(f.base, f.global, f.index, RelationGlobalIndex), f.log, directOpts)
	if err != nil {
		t.Fatalf("reopen after reclaim with direct TransitionCapture: %v", err)
	}
	if reopenedDirect.capture != directCapture {
		t.Fatal("reopen after retired split reclaim silently dropped options.TransitionCapture")
	}
	// Clean up the header published by directCapture before continuing to Split 2.
	directHdr, directFound, directErr := f.capture.Collection.AppendRaw(nil, zeroKey[:])
	if directErr != nil || !directFound {
		t.Fatalf("read direct capture header: found=%v err=%v", directFound, directErr)
	}
	reopenedDirect.capture = nil
	if done, err := reopenedDirect.ReclaimRetiredSplitCapture(sha256.Sum256(directHdr), initialEpoch, 64); err != nil || !done {
		t.Fatalf("cleanup direct capture: done=%v err=%v", done, err)
	}

	f.machine = reopened
	captures = 0
	f.machine.options.TransitionCaptureFactory = func(a SplitCaptureActivation) (TransitionCapture, error) {
		captures++
		return &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}, nil
	}

	// --- Split 2: epoch N+1 -> N+2 (child -> grandchild) ---
	_, act2Idx := activateAtCurrentEpoch(2, 99, 3, sessionEpoch)
	w2, ok := f.machine.SplitCaptureActivation()
	if !ok || w2.Applied != act2Idx || w2.Command.Operation != ([32]byte{2}) || captures != 1 {
		t.Fatalf("split 2 witness=%+v ok=%v captures=%d", w2, ok, captures)
	}
	transition2 := testOwnershipTransition(f.machine.state.Binding, f.machine.state.ReplicaSetVersion)
	transition2.ToOwnedRange = distribution.KeyRange{End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x40}}}
	encoded2, err := AppendOwnershipTransition(nil, transition2)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.machine.AdmitCommand(encoded2); err != nil {
		t.Fatalf("admit ownership 2: %v", err)
	}
	if _, err := f.machine.ApplyNormal(normalMeta(nextIndex), encoded2); err != nil {
		t.Fatalf("apply ownership 2: %v", err)
	}
	nextIndex++
	if f.machine.state.Binding.OwnershipEpoch != initialEpoch+2 {
		t.Fatalf("ownership epoch after split 2 = %d, want %d", f.machine.state.Binding.OwnershipEpoch, initialEpoch+2)
	}
	if f.machine.splitCaptureActivation != nil {
		t.Fatal("split 2 activation pointer was not cleared on epoch N+1 -> N+2")
	}
	if _, found := f.machine.SplitCaptureActivation(); found {
		t.Fatal("split 2 activation was not retired on epoch N+1 -> N+2")
	}

	// Reclaim the retired split 2 capture collection before split 3.
	hdrRaw2, hdrFound2, hdrErr2 := f.capture.Collection.AppendRaw(nil, zeroKey[:])
	if hdrErr2 != nil || !hdrFound2 {
		t.Fatalf("read split 2 capture header: found=%v err=%v", hdrFound2, hdrErr2)
	}
	hdrDigest2 := sha256.Sum256(hdrRaw2)
	for {
		done, reclaimErr := f.machine.ReclaimRetiredSplitCapture(hdrDigest2, initialEpoch+1, 64)
		if reclaimErr != nil {
			t.Fatalf("reclaim split 2 capture: %v", reclaimErr)
		}
		if done {
			break
		}
	}

	// --- Split 3 activation at epoch N+2 proves unbounded repeated descendant splits ---
	_, act3Idx := activateAtCurrentEpoch(3, 99, 4, sessionEpoch)
	w3, ok := f.machine.SplitCaptureActivation()
	if !ok || w3.Applied != act3Idx || w3.Command.Operation != ([32]byte{3}) || captures != 2 {
		t.Fatalf("split 3 witness=%+v ok=%v captures=%d", w3, ok, captures)
	}
}

func TestSplitCaptureActivationRetiredEpochReplayIdempotentAndFailClosed(t *testing.T) {
	f := newCapturedRelationBundleFixture(t)
	var captures int
	f.machine.options.TransitionCaptureFactory = func(a SplitCaptureActivation) (TransitionCapture, error) {
		captures++
		return &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection}}, nil
	}
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	if _, err := f.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryConfChange,
	}, conf); err != nil {
		t.Fatalf("apply conf: %v", err)
	}
	openProto := commandValue(f.machine.state.Binding, 1)
	openProto.AuthorityClass = replication.CommandAuthorityTopology
	openProto.ReplicaSetVersion = f.machine.state.ReplicaSetVersion
	openProto.ClientID = id128(99)
	_, _, sessionEpoch := applySessionOpen(t, f.machine, 4, openProto)

	stateN := cloneState(f.machine.state)
	nestedN := splitcapture.Command{
		Operation:              [32]byte{1},
		PlanDigest:             [32]byte{2},
		PartitionerDigest:      [32]byte{3},
		RelationManifestDigest: [32]byte{4},
		LineageDigest:          [32]byte{5},
		BindingDigest:          SplitCaptureBindingDigest(stateN.Binding),
		PriorEntryDigest:       stateN.LastEntryDigest,
		PriorDataChainDigest:   stateN.DataChainDigest,
		PriorApplied:           stateN.Applied,
		PriorTerm:              stateN.LastTerm,
		SourceGeneration:       stateN.Binding.RouteGeneration,
		SchemaGeneration:       stateN.Binding.SchemaGeneration,
		Spec:                   []byte("epoch-N"),
	}
	bodyN, err := splitcapture.AppendCommand(nil, nestedN)
	if err != nil {
		t.Fatal(err)
	}
	cmdN := commandValue(stateN.Binding, 1)
	cmdN.AuthorityClass = replication.CommandAuthorityTopology
	cmdN.ReplicaSetVersion = stateN.ReplicaSetVersion
	cmdN.ClientID = id128(99)
	cmdN.ClientEpoch = sessionEpoch
	cmdN.ClientSequence = 2
	cmdN.Kind = replication.CommandSplitCaptureActivate
	cmdN.Batches = nil
	cmdN.SplitCaptureActivation = bodyN
	cmdN.Fingerprint = sha256.Sum256(bodyN)
	if _, err := f.machine.ApplyNormal(normalMeta(5), encodeCommand(t, cmdN)); err != nil {
		t.Fatal(err)
	}
	if captures != 1 {
		t.Fatalf("captures=%d, want 1", captures)
	}

	// Commit RecordOwnership at index 6 advancing epoch N -> N+1.
	transition1 := testOwnershipTransition(f.machine.state.Binding, f.machine.state.ReplicaSetVersion)
	encoded1, err := AppendOwnershipTransition(nil, transition1)
	if err != nil {
		t.Fatal(err)
	}
	pub1, err := f.machine.ApplyNormal(normalMeta(6), encoded1)
	if err != nil {
		t.Fatal(err)
	}

	// 1) Crash-replay of the exact same RecordOwnership at index 6 is idempotent.
	pubReplay, err := f.machine.ApplyNormal(normalMeta(6), encoded1)
	if err != nil || pubReplay.Applied != pub1.Applied || pubReplay.DataChainDigest != pub1.DataChainDigest {
		t.Fatalf("crash-replay of RecordOwnership = (%+v, %v), want idempotent match", pubReplay, err)
	}
	if _, found := f.machine.SplitCaptureActivation(); found {
		t.Fatal("crash-replay resurrected retired split capture activation")
	}

	// 2) Re-applying a retired epoch N activation command at a new sequence fails closed with ResultStaleFence.
	staleEpochCmd := cmdN
	staleEpochCmd.ClientSequence = 3
	staleEpochCmd.Fingerprint = sha256.Sum256([]byte("stale-epoch-N-replay"))
	staleRaw := encodeCommand(t, staleEpochCmd)
	if _, err := f.machine.ApplyNormal(normalMeta(7), staleRaw); err != nil {
		t.Fatalf("stale epoch activation poisoned machine: %v", err)
	}
	completion, _, _ := openMutationCompletion(t, f.machine, staleRaw)
	if completion.ResultCode != ResultStaleFence || captures != 1 {
		t.Fatalf("stale epoch activation outcome=%+v captures=%d, want ResultStaleFence/1", completion, captures)
	}
	if _, found := f.machine.SplitCaptureActivation(); found {
		t.Fatal("stale epoch activation resurrected capture")
	}

	// 3) Crafted epoch N+1 envelope carrying epoch N's BindingDigest fails closed with ResultStaleFence.
	crafted := commandValue(f.machine.state.Binding, 1)
	crafted.AuthorityClass = replication.CommandAuthorityTopology
	crafted.ReplicaSetVersion = f.machine.state.ReplicaSetVersion
	crafted.ClientID = id128(99)
	crafted.ClientEpoch = sessionEpoch
	crafted.ClientSequence = 4
	crafted.Kind = replication.CommandSplitCaptureActivate
	crafted.Batches = nil
	crafted.SplitCaptureActivation = bodyN
	crafted.Fingerprint = sha256.Sum256([]byte("crafted-old-binding-digest"))
	craftedRaw := encodeCommand(t, crafted)
	if _, err := f.machine.ApplyNormal(normalMeta(8), craftedRaw); err != nil {
		t.Fatalf("crafted activation poisoned machine: %v", err)
	}
	completion, _, _ = openMutationCompletion(t, f.machine, craftedRaw)
	if completion.ResultCode != ResultStaleFence || captures != 1 {
		t.Fatalf("crafted old-binding activation outcome=%+v captures=%d, want ResultStaleFence/1", completion, captures)
	}

	// 4) Re-applying the already-retired RecordOwnership (N -> N+1) at a new
	// index is a recorded refusal: the binding stays at N+1.
	before := f.machine.state.Binding
	if _, err := f.machine.ApplyNormal(normalMeta(9), encoded1); err != nil {
		t.Fatalf("re-applying retired RecordOwnership at new index err=%v", err)
	}
	if f.machine.state.Binding != before || f.machine.state.LastKind != RecordTransitionRefused ||
		f.machine.state.TransitionRefusal.Reason != TransitionRefusedCoordinates {
		t.Fatalf("re-applied RecordOwnership state = %+v", f.machine.state)
	}
}

type finishableTestCapture struct {
	sessionLeaseCapture
	stopped bool
}

func (c *finishableTestCapture) CaptureStopped() bool { return c.stopped }

func (c *finishableTestCapture) Finish(_ State, publish func(key, value []byte) error) error {
	if c.stopped {
		return ErrTransitionCapture
	}
	if err := publish(captureFinishSentinelKey[:], []byte("finish-sentinel")); err != nil {
		return err
	}
	c.stopped = true
	return nil
}

func TestSplitCaptureFinishableMidReclaimCrashReopen(t *testing.T) {
	f := newCapturedRelationBundleFixture(t)
	var captures int
	var active *finishableTestCapture
	makeFactory := func() func(SplitCaptureActivation) (TransitionCapture, error) {
		return func(a SplitCaptureActivation) (TransitionCapture, error) {
			captures++
			active = &finishableTestCapture{
				sessionLeaseCapture: sessionLeaseCapture{
					target: TransitionCaptureTarget{Name: TransitionCaptureCollectionName, Collection: f.capture.Collection},
				},
			}
			return active, nil
		}
	}
	f.machine.options.TransitionCaptureFactory = makeFactory()
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	if _, err := f.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryConfChange,
	}, conf); err != nil {
		t.Fatalf("apply conf: %v", err)
	}
	openProto := commandValue(f.machine.state.Binding, 1)
	openProto.AuthorityClass = replication.CommandAuthorityTopology
	openProto.ReplicaSetVersion = f.machine.state.ReplicaSetVersion
	openProto.ClientID = id128(99)
	_, _, sessionEpoch := applySessionOpen(t, f.machine, 4, openProto)

	stateN := cloneState(f.machine.state)
	nested := splitcapture.Command{
		Operation: [32]byte{7}, PlanDigest: [32]byte{8}, PartitionerDigest: [32]byte{9},
		RelationManifestDigest: [32]byte{10}, LineageDigest: [32]byte{11},
		BindingDigest: SplitCaptureBindingDigest(stateN.Binding),
		PriorEntryDigest: stateN.LastEntryDigest, PriorDataChainDigest: stateN.DataChainDigest,
		PriorApplied: stateN.Applied, PriorTerm: stateN.LastTerm,
		SourceGeneration: stateN.Binding.RouteGeneration, SchemaGeneration: stateN.Binding.SchemaGeneration,
		Spec: []byte("finishable-spec"),
	}
	body, err := splitcapture.AppendCommand(nil, nested)
	if err != nil {
		t.Fatal(err)
	}
	cmd := openProto
	cmd.Kind = replication.CommandSplitCaptureActivate
	cmd.ClientEpoch = sessionEpoch
	cmd.ClientSequence = 2
	cmd.Batches = nil
	cmd.SplitCaptureActivation = body
	cmd.Fingerprint = sha256.Sum256(body)
	if _, err := f.machine.ApplyNormal(normalMeta(5), encodeCommand(t, cmd)); err != nil {
		t.Fatal(err)
	}
	if captures != 1 || f.machine.ActiveTransitionCapture() != active {
		t.Fatalf("captures=%d active=%v", captures, f.machine.ActiveTransitionCapture())
	}

	// Seal ownership (epoch N -> N+1): finishable capture MUST stay attached!
	initialEpoch := f.machine.state.Binding.OwnershipEpoch
	transition := testOwnershipTransition(f.machine.state.Binding, f.machine.state.ReplicaSetVersion)
	encoded, err := AppendOwnershipTransition(nil, transition)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.machine.ApplyNormal(normalMeta(6), encoded); err != nil {
		t.Fatal(err)
	}
	if _, found := f.machine.SplitCaptureActivation(); found {
		t.Fatal("retired activation still reported after ownership bump")
	}
	if f.machine.ActiveTransitionCapture() != active {
		t.Fatal("finishable capture was prematurely detached on ownership bump")
	}

	// Post-seal writes (e.g. retained prune) MUST still be captured!
	for idx := uint64(7); idx <= 10; idx++ {
		if _, err := f.machine.ApplyNormal(normalMeta(idx), nil); err != nil {
			t.Fatalf("post-seal apply %d: %v", idx, err)
		}
	}
	if active.current != 10 {
		t.Fatalf("post-seal capture head=%d, want 10", active.current)
	}

	// Crash & reopen post-seal BEFORE FinishTransitionCapture: factory MUST re-attach!
	reopenOpts := f.options
	reopenOpts.TransitionCaptureFactory = makeFactory()
	reopened, err := OpenBundle(f.binding, testBootstrap(), f.system, relationBundleCollections(f.base, f.global, f.index, RelationGlobalIndex), f.log, reopenOpts)
	if err != nil {
		t.Fatalf("reopen post-seal pre-finish: %v", err)
	}
	if captures != 2 || reopened.ActiveTransitionCapture() != active {
		t.Fatalf("post-seal reopen did not re-attach finishable capture: captures=%d active=%v", captures, reopened.ActiveTransitionCapture())
	}
	if reopened.splitCaptureActivation != nil {
		t.Fatalf("post-seal reopen left stale splitCaptureActivation populated: %+v", reopened.splitCaptureActivation)
	}
	if _, err := reopened.ApplyNormal(normalMeta(11), nil); err != nil {
		t.Fatal(err)
	}
	if active.current != 11 {
		t.Fatalf("post-reopen post-seal capture head=%d, want 11", active.current)
	}

	// The replicated retirement writes the finish sentinel and detaches m.capture.
	state := cloneState(reopened.state)
	retireBody, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: nested.Operation, PlanDigest: nested.PlanDigest, PartitionerDigest: nested.PartitionerDigest,
	})
	if err != nil {
		t.Fatal(err)
	}
	retire := commandValue(state.Binding, 1)
	retire.AuthorityClass = replication.CommandAuthorityTopology
	retire.ReplicaSetVersion = state.ReplicaSetVersion
	retire.ClientID = id128(99)
	retire.ClientEpoch = sessionEpoch
	retire.ClientSequence = 3
	retire.Kind = replication.CommandSplitCaptureRetire
	retire.Batches = nil
	retire.SplitCaptureRetire = retireBody
	retire.Fingerprint = sha256.Sum256(retireBody)
	if _, err := reopened.ApplyNormal(normalMeta(12), encodeCommand(t, retire)); err != nil {
		t.Fatalf("apply retire: %v", err)
	}
	if reopened.ActiveTransitionCapture() != nil || !active.CaptureStopped() {
		t.Fatal("retire did not detach or stop capture")
	}

	// Crash & reopen specifically BETWEEN the retirement and the first
	// ReclaimRetiredSplitCapture batch: factory MUST NOT resurrect capture!
	beforeFinishReopen := captures
	reopenOpts = f.options
	reopenOpts.TransitionCaptureFactory = makeFactory()
	reopened, err = OpenBundle(f.binding, testBootstrap(), f.system, relationBundleCollections(f.base, f.global, f.index, RelationGlobalIndex), f.log, reopenOpts)
	if err != nil {
		t.Fatalf("reopen post-finish pre-reclaim: %v", err)
	}
	if captures != beforeFinishReopen || reopened.ActiveTransitionCapture() != nil || reopened.splitCaptureActivation != nil {
		t.Fatalf("post-finish pre-reclaim reopen resurrected capture: captures=%d->%d active=%v activation=%v",
			beforeFinishReopen, captures, reopened.ActiveTransitionCapture(), reopened.splitCaptureActivation)
	}

	var zeroKey [8]byte
	hdrRaw, found, err := f.capture.Collection.AppendRaw(nil, zeroKey[:])
	if err != nil || !found {
		t.Fatalf("read capture header: found=%v err=%v", found, err)
	}
	hdrDigest := sha256.Sum256(hdrRaw)

	// Reclaim 1 entry at a time and crash/reopen after EVERY SINGLE BATCH!
	for step := 0; step < 32; step++ {
		done, err := reopened.ReclaimRetiredSplitCapture(hdrDigest, initialEpoch, 1)
		if err != nil {
			t.Fatalf("reclaim step %d: %v", step, err)
		}
		if done {
			break
		}
		beforeCaptures := captures
		reopenOpts := f.options
		reopenOpts.TransitionCaptureFactory = makeFactory()
		reopened, err = OpenBundle(f.binding, testBootstrap(), f.system, relationBundleCollections(f.base, f.global, f.index, RelationGlobalIndex), f.log, reopenOpts)
		if err != nil {
			t.Fatalf("reopen mid-reclaim step %d (len=%d): %v", step, f.capture.Collection.Len(), err)
		}
		if captures != beforeCaptures || reopened.ActiveTransitionCapture() != nil {
			t.Fatalf("mid-reclaim reopen step %d resurrected capture: captures=%d->%d active=%v", step, beforeCaptures, captures, reopened.ActiveTransitionCapture())
		}
	}
	if f.capture.Collection.Len() != 0 {
		t.Fatalf("capture collection not empty after reclaim: len=%d", f.capture.Collection.Len())
	}
}
