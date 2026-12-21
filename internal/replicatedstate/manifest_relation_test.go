package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// relationStepStorage is a RelationStorage over a WAL-backed group: the
// shape the SQL driver gives a replica.
type relationStepStorage struct {
	group   *durable.CheckpointGroup
	dir     string
	created int
	dropped int
}

func relationStepTableOptions() durable.Options {
	return durable.Options{
		Durability: durable.DurabilityBufferedVisible, MaxBatchDocuments: 64,
	}
}

func relationStepLimits(t testing.TB) TableLimits {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "probe.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	probe, err := durable.Create(file, relationStepTableOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	return targetOf(probe).Limits
}

func (s *relationStepStorage) CreateRelation(applied uint64, relation ManifestRelation) (TableTarget, error) {
	s.created++
	_, table, err := s.group.AddMemberAt(
		applied, relation.Name, filepath.Join(s.dir, relation.Name+".vdb"), relationStepTableOptions(),
	)
	if err != nil {
		return TableTarget{}, err
	}
	target := targetOf(table)
	target.ValidationDigest = relation.ValidationDigest
	return target, nil
}

func (s *relationStepStorage) DropRelation(applied uint64, name string) error {
	s.dropped++
	return s.group.RemoveMemberAt(applied, name)
}

type relationStepFixture struct {
	machine *Machine
	group   *durable.CheckpointGroup
	storage *relationStepStorage
	binding Binding
	dir     string
	options Options
}

// openRelationStepFixture opens (or, with fresh, creates) a WAL-backed
// bundle in dir whose caller opens exactly the named relations, in order.
func openRelationStepFixture(t *testing.T, dir string, fresh bool, relations []string) relationStepFixture {
	t.Helper()
	systemOptions := durable.Options{
		Durability: durable.DurabilityBufferedVisible, OpaqueValues: true, MaxBatchDocuments: 64,
	}
	names := append([]string{systemTableName}, relations...)
	var tables []*durable.Table
	var log *durable.TxnLog
	var group *durable.CheckpointGroup
	if fresh {
		log0, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
		if err != nil {
			t.Fatal(err)
		}
		log = log0
		var members []durable.NamedTable
		for i, name := range names {
			file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = file.Close() })
			options := relationStepTableOptions()
			if i == 0 {
				options = systemOptions
			}
			table, err := durable.Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			tables = append(tables, table)
			members = append(members, durable.NamedTable{Name: name, Table: table})
		}
		group, err = durable.NewCheckpointGroup(log, members, durable.CheckpointGroupOptions{
			CheckpointEvery: 1 << 20, WALBacked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
	} else {
		requests := make([]durable.TransactionTableOpen, len(names))
		for i, name := range names {
			file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = file.Close() })
			requests[i] = durable.TransactionTableOpen{File: file, Options: relationStepTableOptions()}
			if i == 0 {
				requests[i].Options = systemOptions
			}
		}
		var err error
		tables, log, group, err = durable.OpenTablesWithWALBackedCheckpointGroup(
			dir, durable.TxnLogOptions{}, requests, names,
			durable.CheckpointGroupOptions{CheckpointEvery: 1 << 20},
		)
		if err != nil {
			t.Fatalf("reopen %v: %v", relations, err)
		}
	}
	for _, table := range tables {
		t.Cleanup(func() { _ = table.Close() })
	}
	t.Cleanup(func() { _ = group.Close(); _ = log.Close() })
	storage := &relationStepStorage{group: group, dir: dir}
	specs := make([]RelationTable, len(relations))
	for i, name := range relations {
		specs[i] = RelationTable{Relation: replication.RelationID(i + 1), Kind: RelationJSON, Name: name, Target: targetOf(tables[i+1])}
		if i != 0 {
			specs[i].Kind = RelationGlobalIndex
			specs[i].GlobalIndex = testGlobalIndexProfile(90+uint64(len(name)), 1, 1, true)
			specs[i].Target.ValidationDigest = sha256.Sum256([]byte(name))
		}
	}
	options := Options{
		TxnLimits:   durable.TxnLimits{MaxTables: len(names), MaxDocuments: 256, MaxBytes: 64 << 20},
		MaxSessions: 128, RetryWindow: 8, CheckpointGroup: group, RelationStorage: storage,
	}
	binding := testBinding()
	machine, err := OpenBundle(binding, testBootstrap(), systemTargetOf(tables[0]), specs, log, options)
	if err != nil {
		t.Fatalf("open bundle %v: %v", relations, err)
	}
	return relationStepFixture{machine: machine, group: group, storage: storage, binding: binding, dir: dir, options: options}
}

func copyRelationStepDir(t *testing.T, from string) string {
	t.Helper()
	to := t.TempDir()
	entries, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(from, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, entry.Name()), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return to
}

func relationStep(t *testing.T, m *Machine, op ManifestOp, relation replication.RelationID, target ManifestRelation) []byte {
	t.Helper()
	prepared, err := m.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte(target.Name)), Op: op, Relation: relation, Target: target,
	})
	if err != nil {
		t.Fatalf("prepare %d: %v", op, err)
	}
	encoded, err := AppendManifestTransition(nil, prepared)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func relationPut(t *testing.T, binding Binding, generation, sequence uint64, relation replication.RelationID, key, value string) []byte {
	t.Helper()
	binding.SchemaGeneration = generation
	command := commandValue(binding, sequence)
	command.Fingerprint = sha256.Sum256([]byte{0x72, byte(sequence), byte(generation), byte(relation)})
	kind := replication.MutationPut
	if relation != 1 {
		kind = replication.MutationPutAbsentOrEqual
	}
	command.Batches = []replication.RelationMutationBatch{{Relation: relation, Mutations: []replication.Mutation{{
		Kind: kind, Key: []byte(key), Value: []byte(value),
	}}}}
	return encodeCommand(t, command)
}

func addedIndexRelation(t *testing.T) ManifestRelation {
	return ManifestRelation{
		Name: "idx", Kind: RelationGlobalIndex, GlobalIndex: testGlobalIndexProfile(93, 1, 1, true),
		ValidationDigest: sha256.Sum256([]byte("idx")), Limits: relationStepLimits(t),
	}
}

func applyRelationStepLog(t *testing.T, m *Machine, log [][]byte) {
	t.Helper()
	for _, entry := range log {
		if _, err := m.ApplyNormal(normalMeta(m.Applied()+1), entry); err != nil {
			t.Fatalf("apply at %d: %v", m.Applied()+1, err)
		}
	}
}

func TestManifestRelationStepCodecRoundTrip(t *testing.T) {
	f := openRelationStepFixture(t, t.TempDir(), true, []string{"base"})
	for _, step := range []struct {
		op       ManifestOp
		relation replication.RelationID
		target   ManifestRelation
	}{
		{ManifestAddRelation, 2, addedIndexRelation(t)},
	} {
		encoded := relationStep(t, f.machine, step.op, step.relation, step.target)
		view, err := OpenManifestTransition(encoded)
		if err != nil || view.Target != step.target || view.Op != step.op || view.Relation != step.relation {
			t.Fatalf("round trip = %+v, %v", view.ManifestTransition, err)
		}
		for i := range encoded {
			corrupt := slices.Clone(encoded)
			corrupt[i] ^= 0x40
			if _, err := OpenManifestTransition(corrupt); err == nil {
				t.Fatalf("flipped byte %d accepted", i)
			}
		}
	}
	// The added slot is the next one; a dropped one names the relation the
	// proposer saw and raises the floor to the step's own generation.
	if _, err := f.machine.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("x")), Op: ManifestAddRelation, Relation: 3, Target: addedIndexRelation(t),
	}); err == nil {
		t.Fatal("an add past the next slot was prepared")
	}
	if _, err := f.machine.PrepareManifestTransition(ManifestTransition{
		OperationDigest: sha256.Sum256([]byte("x")), Op: ManifestDropRelation, Relation: 1,
		Target: ManifestRelation{Name: "base", Kind: RelationGlobalIndex},
	}); err == nil {
		t.Fatal("dropping the user relation was prepared")
	}
	bad := ManifestTransition{
		FromBinding: [32]byte{1}, FromSchemaGeneration: 10, FromManifest: [32]byte{1}, ToManifest: [32]byte{2},
		FromApplyContract: [32]byte{1}, ToApplyContract: [32]byte{2}, OperationDigest: [32]byte{1},
		Floor: 10, Op: ManifestDropRelation, Relation: 2, Target: ManifestRelation{Name: "idx", Kind: RelationGlobalIndex},
	}
	if _, err := AppendManifestTransition(nil, bad); !errors.Is(err, ErrManifestTransition) {
		t.Fatalf("a drop that keeps the floor encoded: %v", err)
	}
	bad.Floor = 11
	if _, err := AppendManifestTransition(nil, bad); err != nil {
		t.Fatalf("a drop raising the floor to its generation: %v", err)
	}
}

// TestManifestRelationStepAddsAndDropsAGroupMember pins that adding and
// dropping a global-index relation is a metadata-only step: the relation's
// member joins (leaves) the WAL-backed group at exactly the step's index,
// every replica derives the same state, and a recovery at any cut opens the
// members its replicated state names and replays to the same state.
func TestManifestRelationStepAddsAndDropsAGroupMember(t *testing.T) {
	replicas := []relationStepFixture{
		openRelationStepFixture(t, t.TempDir(), true, []string{"base"}),
		openRelationStepFixture(t, t.TempDir(), true, []string{"base"}),
	}
	for _, r := range replicas {
		if _, err := r.machine.InstallSnapshot(testBootstrap()); err != nil {
			t.Fatal(err)
		}
		applySessionOpen(t, r.machine, 2, commandValue(r.binding, 1))
		if err := r.group.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	g := replicas[0].binding.SchemaGeneration
	leader := replicas[0].machine
	add := relationStep(t, leader, ManifestAddRelation, 2, addedIndexRelation(t))
	if err := leader.AdmitCommand(add); err != nil {
		t.Fatalf("admit add: %v", err)
	}
	log := [][]byte{
		add,
		relationPut(t, replicas[0].binding, g, 1, 1, "old-gen", `{"v":1}`),
		relationPut(t, replicas[0].binding, g+1, 2, 2, "\x91\x01a", `["doc"]`),
	}
	for _, r := range replicas {
		applyRelationStepLog(t, r.machine, log)
		m := r.machine
		if r.storage.created != 1 || len(m.relations) != 2 || m.relations[1].name != "idx" ||
			m.relations[1].target.Table == nil || m.relations[1].target.Table.Len() != 1 {
			t.Fatalf("after add: created=%d relations=%d write=%d", r.storage.created, len(m.relations), bundleCompletionResult(t, m, log[2]))
		}
		if floor, current := m.AdmissibleSchemaGenerations(); floor != g || current != g+1 {
			t.Fatalf("admissible after add = [%d,%d]", floor, current)
		}
		for i := 1; i < len(log); i++ {
			if code := bundleCompletionResult(t, m, log[i]); code != ResultApplied {
				t.Fatalf("write %d = %d", i, code)
			}
		}
		if m.options.TxnLimits.MaxTables != 3 {
			t.Fatalf("transaction tables = %d, want 3", m.options.TxnLimits.MaxTables)
		}
	}
	if replicas[0].machine.Published().DataChainDigest != replicas[1].machine.Published().DataChainDigest ||
		replicas[0].machine.state.RelationPlacementDigest != replicas[1].machine.state.RelationPlacementDigest {
		t.Fatal("replicas diverged after the add")
	}

	// The same step at a later index is refused deterministically, and the
	// storage is not touched.
	f := replicas[0]
	if _, err := f.machine.ApplyNormal(normalMeta(f.machine.Applied()+1), add); err != nil ||
		f.machine.state.LastKind != RecordTransitionRefused || f.storage.created != 1 {
		t.Fatalf("stale add = kind %d created %d, %v", f.machine.state.LastKind, f.storage.created, err)
	}
	log = append(log, add)

	// Crash before any checkpoint reaches the add: the recovery cut does not
	// name the member, its file is removed, and replay recreates it.
	early := copyRelationStepDir(t, f.dir)
	reopened := openRelationStepFixture(t, early, false, []string{"base"})
	if reopened.machine.Applied() != 2 {
		t.Fatalf("early recovery applied %d", reopened.machine.Applied())
	}
	if _, err := os.Stat(filepath.Join(early, "idx.vdb")); !os.IsNotExist(err) {
		t.Fatalf("unnamed member file survived recovery: %v", err)
	}
	applyRelationStepLog(t, reopened.machine, log)
	if reopened.machine.Published().DataChainDigest != f.machine.Published().DataChainDigest ||
		reopened.machine.applyContract != f.machine.applyContract {
		t.Fatal("replay after an early crash diverged")
	}

	// After a checkpoint the cut names the member: the opener opens it, in
	// any slot order, and the overlay rebinds the slots.
	if err := f.group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	late := copyRelationStepDir(t, f.dir)
	if _, err := OpenBundle(f.binding, testBootstrap(), f.machine.system,
		[]RelationTable{{Relation: 1, Kind: RelationJSON, Name: "base", Target: f.machine.relations[0].target}},
		f.machine.txnLog, f.options); err == nil {
		t.Fatal("opening without a relation the cut names succeeded")
	}
	reopened = openRelationStepFixture(t, late, false, []string{"base", "idx"})
	if reopened.machine.Applied() != f.machine.Applied() ||
		reopened.machine.manifestDigest != f.machine.manifestDigest ||
		reopened.machine.Published().DataChainDigest != f.machine.Published().DataChainDigest ||
		reopened.machine.state.RelationPlacementDigest != f.machine.state.RelationPlacementDigest {
		t.Fatal("reopen after the add did not restore the bundle")
	}

	// Drop: slots move, so the floor rises to the step's generation and an
	// earlier generation is stale afterwards.
	drop := relationStep(t, f.machine, ManifestDropRelation, 2, ManifestRelation{Name: "idx", Kind: RelationGlobalIndex})
	applyRelationStepLog(t, f.machine, [][]byte{drop})
	if f.storage.dropped != 1 || len(f.machine.relations) != 1 || f.machine.state.LastKind != RecordManifest {
		t.Fatalf("after drop: dropped=%d relations=%d kind=%d", f.storage.dropped, len(f.machine.relations), f.machine.state.LastKind)
	}
	if floor, current := f.machine.AdmissibleSchemaGenerations(); floor != g+2 || current != g+2 {
		t.Fatalf("admissible after drop = [%d,%d]", floor, current)
	}
	stale := relationPut(t, f.binding, g+1, 3, 1, "stale", `{"v":3}`)
	current := relationPut(t, f.binding, g+2, 4, 1, "current", `{"v":4}`)
	applyRelationStepLog(t, f.machine, [][]byte{stale, current})
	if bundleCompletionResult(t, f.machine, stale) != ResultStaleFence ||
		bundleCompletionResult(t, f.machine, current) != ResultApplied {
		t.Fatal("generations after the drop")
	}
	if err := f.group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(f.dir, "idx.vdb")); !os.IsNotExist(err) {
		t.Fatalf("dropped member file survived the checkpoint: %v", err)
	}
	reopened = openRelationStepFixture(t, copyRelationStepDir(t, f.dir), false, []string{"base"})
	if reopened.machine.Applied() != f.machine.Applied() ||
		reopened.machine.Published().DataChainDigest != f.machine.Published().DataChainDigest {
		t.Fatal("reopen after the drop did not restore the bundle")
	}
	if floor, current := reopened.machine.AdmissibleSchemaGenerations(); floor != g+2 || current != g+2 {
		t.Fatalf("reopened admissible after drop = [%d,%d]", floor, current)
	}
}

// TestManifestRelationDropRefusesUnderActiveTransactions pins that the floor
// raise of a drop is refused deterministically, without touching storage,
// while the state records an active transaction.
func TestManifestRelationDropRefusesUnderActiveTransactions(t *testing.T) {
	f := openRelationStepFixture(t, t.TempDir(), true, []string{"base"})
	if _, err := f.machine.InstallSnapshot(testBootstrap()); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, f.machine, 2, commandValue(f.binding, 1))
	applyRelationStepLog(t, f.machine, [][]byte{relationStep(t, f.machine, ManifestAddRelation, 2, addedIndexRelation(t))})
	drop := relationStep(t, f.machine, ManifestDropRelation, 2, ManifestRelation{Name: "idx", Kind: RelationGlobalIndex})
	view, err := OpenManifestTransition(drop)
	if err != nil {
		t.Fatal(err)
	}
	f.machine.state.ActiveTransactionCount = 1
	_, reason, err := f.machine.manifestTransitionOutcome(view)
	f.machine.state.ActiveTransactionCount = 0
	if reason != TransitionRefusedActiveTransactions || err == nil {
		t.Fatalf("drop under an active transaction = reason %d, %v", reason, err)
	}
	applyRelationStepLog(t, f.machine, [][]byte{drop})
	if f.machine.state.LastKind != RecordManifest || f.storage.dropped != 1 {
		t.Fatalf("drop after the transaction = kind %d", f.machine.state.LastKind)
	}
}
