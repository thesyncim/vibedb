package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

var manifestTestIndex = store.IndexDefinition{Name: "by_kind", Kind: store.IndexExact, Paths: []string{"/kind"}}

func manifestStep(t *testing.T, machine *Machine, op ManifestOp, index store.IndexDefinition) []byte {
	t.Helper()
	prepared, err := machine.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte(index.Name)), Op: op, Relation: 1, Index: index,
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := AppendManifestTransition(nil, prepared)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func manifestPut(t *testing.T, f relationBundleFixture, generation, sequence uint64, key string) []byte {
	t.Helper()
	binding := f.binding
	binding.SchemaGeneration = generation
	command := commandValue(binding, sequence)
	command.Fingerprint = sha256.Sum256([]byte{0x6d, byte(sequence), byte(generation)})
	command.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: []byte(key), Value: []byte(`{"email":"` + key + `","kind":"k"}`),
	}}}}
	return encodeCommand(t, command)
}

func TestManifestTransitionCodecRoundTripAndRejectsCorruption(t *testing.T) {
	f := newRelationBundleFixture(t, true)
	encoded := manifestStep(t, f.machine, ManifestAddLocalIndex, manifestTestIndex)
	view, err := OpenManifestTransition(encoded)
	if err != nil || view.Op != ManifestAddLocalIndex || view.Relation != 1 ||
		view.Index.Name != "by_kind" || len(view.Index.Paths) != 1 || view.Index.Paths[0] != "/kind" ||
		view.FromSchemaGeneration != f.binding.SchemaGeneration || !bytes.Equal(view.Bytes(), encoded) {
		t.Fatalf("open = %+v, %v", view.ManifestTransition, err)
	}
	if IsSchemaTransition(encoded) || IsOwnershipTransition(encoded) {
		t.Fatal("manifest record classified as an image transition")
	}
	for i := range encoded {
		corrupt := bytes.Clone(encoded)
		corrupt[i] ^= 0x40
		if _, err := OpenManifestTransition(corrupt); err == nil {
			t.Fatalf("flipped byte %d was accepted", i)
		}
	}
	if _, err := OpenManifestTransition(encoded[:len(encoded)-1]); err == nil {
		t.Fatal("truncated record was accepted")
	}
	unique := manifestTestIndex
	unique.Unique = true
	if _, err := f.machine.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("u")), Op: ManifestAddLocalIndex, Relation: 1, Index: unique,
	}); err == nil {
		t.Fatal("a local unique index was prepared")
	}
	if _, err := f.machine.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("g")), Op: ManifestAddLocalIndex, Relation: 2, Index: manifestTestIndex,
	}); err == nil {
		t.Fatal("a local index was prepared on a global-index relation")
	}
}

func TestManifestTransitionAndOverlaySharePathEncoding(t *testing.T) {
	f := newRelationBundleFixture(t, true)
	index := store.IndexDefinition{
		Name: "by_kind_email", Kind: store.IndexExact, Paths: []string{"/kind", "/email"},
	}
	record := manifestStep(t, f.machine, ManifestAddLocalIndex, index)
	view, err := OpenManifestTransition(record)
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := f.machine.deriveManifestCandidate(view.ManifestTransition)
	if err != nil {
		t.Fatal(err)
	}
	prefix := []byte("prefix")
	dst := make([]byte, len(prefix), len(prefix)+candidate.overlaySize())
	copy(dst, prefix)
	encoded, err := candidate.appendOverlay(dst, view.FromSchemaGeneration, view.ToSchemaGeneration())
	if err != nil || len(encoded) != cap(dst) || !bytes.HasPrefix(encoded, prefix) {
		t.Fatalf("append overlay length=%d capacity=%d err=%v", len(encoded), cap(dst), err)
	}
	overlay := encoded[len(prefix):]
	opened, err := openManifestOverlay(overlay)
	if err != nil || len(opened.relations) != len(candidate.relations) {
		t.Fatalf("open overlay: %v", err)
	}
	paths := []byte("\x05\x00/kind\x06\x00/email")
	for _, raw := range [][]byte{record, overlay} {
		offset := bytes.Index(raw, paths)
		if offset < 0 {
			t.Fatal("canonical index paths not found")
		}
		damaged := bytes.Clone(raw)
		damaged[offset], damaged[offset+1] = 0xff, 0xff
		if bytes.Equal(raw, record) {
			sealRecord(damaged, manifestTransitionChecksumDomain)
			_, err = OpenManifestTransition(damaged)
		} else {
			sealRecord(damaged, manifestOverlayChecksumDomain)
			_, err = openManifestOverlay(damaged)
		}
		if !errors.Is(err, ErrManifestTransition) {
			t.Fatalf("oversized path in resealed record: %v", err)
		}
	}
}

// TestManifestTransitionAppliesInPlaceAndKeepsEveryGenerationAdmissible drives
// add and drop steps through two independent replicas, with writes planned at
// every generation of the run interleaved, then reopens one replica from the
// caller's original catalog.
func TestManifestTransitionAppliesInPlaceAndKeepsEveryGenerationAdmissible(t *testing.T) {
	replicas := []relationBundleFixture{newRelationBundleFixture(t, true), newRelationBundleFixture(t, true)}
	g := replicas[0].binding.SchemaGeneration
	add := manifestStep(t, replicas[0].machine, ManifestAddLocalIndex, manifestTestIndex)
	if err := replicas[0].machine.AdmitCommand(add); err != nil {
		t.Fatalf("admit add: %v", err)
	}
	beforeContract := replicas[0].machine.applyContract
	type entry struct {
		data []byte
	}
	var log []entry
	log = append(log, entry{data: add})
	log = append(log, entry{data: manifestPut(t, replicas[0], g, 1, "old-gen")})
	log = append(log, entry{data: manifestPut(t, replicas[0], g+1, 2, "new-gen")})
	for _, replica := range replicas {
		applied := replica.machine.Applied()
		for i, e := range log {
			if _, err := replica.machine.ApplyNormal(normalMeta(applied+uint64(i)+1), e.data); err != nil {
				t.Fatalf("apply %d: %v", i, err)
			}
		}
	}
	for _, replica := range replicas {
		m := replica.machine
		if floor, current := m.AdmissibleSchemaGenerations(); floor != g || current != g+1 {
			t.Fatalf("admissible = [%d,%d], want [%d,%d]", floor, current, g, g+1)
		}
		if m.state.LastKind == RecordTransitionRefused || m.applyContract == beforeContract {
			t.Fatal("manifest step did not publish a new contract")
		}
		indexes, err := m.LocalIndexes(1)
		if err != nil || len(indexes) != 2 || indexes[0].Name != "by_email" || indexes[1].Name != "by_kind" {
			t.Fatalf("local indexes = %+v, %v", indexes, err)
		}
		for i := 1; i < len(log); i++ {
			if code := bundleCompletionResult(t, m, log[i].data); code != ResultApplied {
				t.Fatalf("write %d result = %d, want applied", i, code)
			}
		}
	}
	if replicas[0].machine.Published().DataChainDigest != replicas[1].machine.Published().DataChainDigest ||
		replicas[0].machine.state.ApplyContractDigest != replicas[1].machine.state.ApplyContractDigest {
		t.Fatal("replicas diverged")
	}

	// The store has not built by_kind yet: reopen accepts a declared index
	// that is physically absent, and a snapshot base carries the overlay.
	lagging := replicas[1]
	if err := lagging.group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := lagging.machine.BuildBundleSnapshotBase(); err != nil {
		t.Fatalf("snapshot base with a manifest overlay: %v", err)
	}
	laggingReopen, err := OpenBundle(
		lagging.binding, testBootstrap(), lagging.system,
		relationBundleTables(lagging.base, lagging.global, lagging.index, lagging.second), lagging.log, lagging.options,
	)
	if err != nil || laggingReopen.manifestDigest != lagging.machine.manifestDigest {
		t.Fatalf("reopen with a declared index not yet built: %v", err)
	}

	// The same bytes at a later index are refused deterministically, not poisoning the replica.
	m := replicas[0].machine
	if err := m.AdmitCommand(add); err == nil {
		t.Fatal("a stale step was admitted")
	}
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), add); err != nil ||
		m.state.LastKind != RecordTransitionRefused || m.state.TransitionRefusal.Reason != TransitionRefusedCoordinates {
		t.Fatalf("stale step = kind %d reason %d, %v", m.state.LastKind, m.state.TransitionRefusal.Reason, err)
	}

	// A drop keeps the floor: commands of every generation since g still apply.
	drop := manifestStep(t, m, ManifestDropLocalIndex, manifestTestIndex)
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), drop); err != nil || m.state.LastKind != RecordManifest {
		t.Fatalf("drop = kind %d, %v", m.state.LastKind, err)
	}
	if floor, current := m.AdmissibleSchemaGenerations(); floor != g || current != g+2 {
		t.Fatalf("admissible after drop = [%d,%d]", floor, current)
	}
	if _, err := m.ApplyNormal(normalMeta(m.Applied()), drop); err != nil || m.state.Binding.SchemaGeneration != g+2 {
		t.Fatalf("replay of the applied step: %v", err)
	}
	late := manifestPut(t, replicas[0], g, 3, "oldest-gen")
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), late); err != nil ||
		bundleCompletionResult(t, m, late) != ResultApplied {
		t.Fatalf("oldest admissible generation: %v", err)
	}
	future := manifestPut(t, replicas[0], g+3, 4, "future-gen")
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), future); err != nil ||
		bundleCompletionResult(t, m, future) != ResultStaleFence {
		t.Fatalf("a generation above the binding was admitted: %v", err)
	}

	// Reopen from the caller's original catalog and binding: the overlay row
	// supplies the published manifest and the admissible run.
	f := replicas[0]
	if err := f.group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenBundle(
		f.binding, testBootstrap(), f.system,
		relationBundleTables(f.base, f.global, f.index, f.second), f.log, f.options,
	)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if reopened.Applied() != m.Applied() || reopened.manifestDigest != m.manifestDigest ||
		reopened.applyContract != m.applyContract ||
		reopened.Published().DataChainDigest != m.Published().DataChainDigest {
		t.Fatal("reopen did not restore the published manifest")
	}
	if floor, current := reopened.AdmissibleSchemaGenerations(); floor != g || current != g+2 {
		t.Fatalf("reopened admissible = [%d,%d]", floor, current)
	}
	tooOld := f.binding
	tooOld.SchemaGeneration = g + 3
	if _, err := OpenBundle(
		tooOld, testBootstrap(), f.system,
		relationBundleTables(f.base, f.global, f.index, f.second), f.log, f.options,
	); !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("reopen at a generation outside the run = %v", err)
	}
}

func TestManifestTransitionRefusesAWrongTargetDeterministically(t *testing.T) {
	f := newRelationBundleFixture(t, true)
	prepared, err := f.machine.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("x")), Op: ManifestAddLocalIndex, Relation: 1, Index: manifestTestIndex,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared.ToManifest[0] ^= 1
	encoded, err := AppendManifestTransition(nil, prepared)
	if err != nil {
		t.Fatal(err)
	}
	before := f.machine.binding
	if err := f.machine.AdmitCommand(encoded); err == nil {
		t.Fatal("a divergent step was admitted")
	}
	if _, err := f.machine.ApplyNormal(normalMeta(f.machine.Applied()+1), encoded); err != nil ||
		f.machine.state.TransitionRefusal.Reason != TransitionRefusedManifest || f.machine.binding != before {
		t.Fatalf("divergent step = reason %d, %v", f.machine.state.TransitionRefusal.Reason, err)
	}
	existing := ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("y")), Op: ManifestAddLocalIndex, Relation: 1, Index: f.index,
	}
	if _, err := f.machine.PrepareManifestTransition(existing); err == nil {
		t.Fatal("an existing index was prepared again")
	}
}

// TestManifestTransitionSnapshotArtifactCarriesThePublishedManifest restores
// a replica that never applied the step from an artifact cut after it. The
// receiving catalog does not know the new index; the overlay row in the
// artifact's system image supplies it.
func TestManifestTransitionSnapshotArtifactCarriesThePublishedManifest(t *testing.T) {
	source := newRelationBundleFixture(t, true)
	g := source.binding.SchemaGeneration
	add := manifestStep(t, source.machine, ManifestAddLocalIndex, manifestTestIndex)
	if _, err := source.machine.ApplyNormal(normalMeta(source.machine.Applied()+1), add); err != nil {
		t.Fatal(err)
	}
	put := manifestPut(t, source, g, 1, "doc")
	if _, err := source.machine.ApplyNormal(normalMeta(source.machine.Applied()+1), put); err != nil {
		t.Fatal(err)
	}
	snapshot, err := source.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	artifact, expected := writeSnapshotArtifactFixture(t, snapshot)
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	dir, system, base, global, index := snapshotStageBundleTargets(t)
	relations := snapshotStageBundleSpecs(base, global, index)
	stage, err := NewBundleSnapshotArtifactStage(expected, system, relations, nil)
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if _, err := stage.Receive(bytes.NewReader(artifact), func([]byte) error { return nil }); err != nil {
		t.Fatalf("receive: %v", err)
	}
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	candidate, err := stage.OpenCandidateBundle(testBootstrap(), log, snapshotStageBundleOptions(relations))
	if err != nil {
		t.Fatalf("open candidate: %v", err)
	}
	if candidate.manifestDigest != source.machine.manifestDigest ||
		candidate.applyContract != source.machine.applyContract {
		t.Fatal("candidate did not adopt the published manifest")
	}
	if floor, current := candidate.AdmissibleSchemaGenerations(); floor != g || current != g+1 {
		t.Fatalf("candidate admissible = [%d,%d]", floor, current)
	}
}

// TestManifestTransitionFloorRisesAndNeverFalls: a step may raise the floor
// (once the controller proved no pin of a lower generation is live), after
// which a lower generation is stale again; no step may lower it.
func TestManifestTransitionFloorRisesAndNeverFalls(t *testing.T) {
	f := newRelationBundleFixture(t, true)
	m := f.machine
	g := f.binding.SchemaGeneration
	below := ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("below")), Op: ManifestAddLocalIndex, Relation: 1,
		Index: manifestTestIndex, Floor: g - 1,
	}
	if g > 1 {
		if _, err := m.PrepareManifestTransition(below); err == nil {
			t.Fatal("a floor below the live generation was prepared")
		}
	}
	add := manifestStep(t, m, ManifestAddLocalIndex, manifestTestIndex)
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), add); err != nil {
		t.Fatal(err)
	}
	second := store.IndexDefinition{Name: "by_tag", Kind: store.IndexExact, Paths: []string{"/tag"}}
	raised, err := m.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("raise")), Op: ManifestAddLocalIndex, Relation: 1,
		Index: second, Floor: g + 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := AppendManifestTransition(nil, raised)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), encoded); err != nil || m.state.LastKind != RecordManifest {
		t.Fatalf("raise = kind %d, %v", m.state.LastKind, err)
	}
	if floor, current := m.AdmissibleSchemaGenerations(); floor != g+1 || current != g+2 {
		t.Fatalf("admissible = [%d,%d]", floor, current)
	}
	stale := manifestPut(t, f, g, 1, "stale")
	if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), stale); err != nil ||
		bundleCompletionResult(t, m, stale) != ResultStaleFence {
		t.Fatalf("a generation below the raised floor was admitted: %v", err)
	}
	if _, err := m.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("fall")), Op: ManifestDropLocalIndex, Relation: 1,
		Index: second, Floor: g,
	}); err == nil {
		t.Fatal("a falling floor was prepared")
	}
}

// TestManifestTransitionRefusesUnderAnActiveSplitCapture applies a step while
// a split capture is active. The capture binds the source's schema generation
// and manifest, so every replica refuses the step deterministically and the
// bundle, binding and capture stay as they were.
func TestManifestTransitionRefusesUnderAnActiveSplitCapture(t *testing.T) {
	f := newCapturedRelationBundleFixture(t)
	captures := 0
	f.machine.options.TransitionCaptureFactory = func(SplitCaptureActivation) (TransitionCapture, error) {
		captures++
		return &sessionLeaseCapture{target: TransitionCaptureTarget{Name: TransitionCaptureTableName, Table: f.capture.Table}}, nil
	}
	prototype := commandValue(f.binding, 1)
	prototype.AuthorityClass = replication.CommandAuthorityTopology
	prototype.ClientID = id128(99)
	_, _, epoch := applySessionOpen(t, f.machine, 3, prototype)
	state := cloneState(f.machine.state)
	body, err := splitcapture.AppendCommand(nil, splitcapture.Command{
		Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3},
		RelationManifestDigest: [32]byte{4}, LineageDigest: [32]byte{5},
		BindingDigest: SplitCaptureBindingDigest(state.Binding), PriorEntryDigest: state.LastEntryDigest,
		PriorDataChainDigest: state.DataChainDigest, PriorApplied: state.Applied, PriorTerm: state.LastTerm,
		SourceGeneration: state.Binding.RouteGeneration, SchemaGeneration: state.Binding.SchemaGeneration,
		Spec: []byte("portable"),
	})
	if err != nil {
		t.Fatal(err)
	}
	activate := prototype
	activate.Kind = replication.CommandSplitCaptureActivate
	activate.ClientEpoch = epoch
	activate.ClientSequence = 2
	activate.Batches = nil
	activate.SplitCaptureActivation = body
	activate.Fingerprint = sha256.Sum256([]byte("activate"))
	if _, err := f.machine.ApplyNormal(normalMeta(4), encodeCommand(t, activate)); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.machine.SplitCaptureActivation(); !ok || captures != 1 {
		t.Fatalf("split capture not active: captures=%d", captures)
	}

	step := manifestStep(t, f.machine, ManifestAddLocalIndex, manifestTestIndex)
	if err := f.machine.AdmitCommand(step); err == nil {
		t.Fatal("a step under an active split capture was admitted")
	}
	binding, manifest, contract := f.machine.binding, f.machine.manifestDigest, f.machine.applyContract
	if _, err := f.machine.ApplyNormal(normalMeta(5), step); err != nil {
		t.Fatalf("refused step poisoned the machine: %v", err)
	}
	if f.machine.state.LastKind != RecordTransitionRefused ||
		f.machine.state.TransitionRefusal.Reason != TransitionRefusedActiveSplit {
		t.Fatalf("step under split capture = kind %d reason %d", f.machine.state.LastKind, f.machine.state.TransitionRefusal.Reason)
	}
	if f.machine.binding != binding || f.machine.manifestDigest != manifest || f.machine.applyContract != contract {
		t.Fatal("a refused step changed the bundle")
	}
	if _, ok := f.machine.SplitCaptureActivation(); !ok || captures != 1 {
		t.Fatalf("refusal disturbed the split capture: captures=%d", captures)
	}
}
