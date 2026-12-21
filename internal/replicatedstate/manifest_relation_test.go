package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// relationStepStorage is a RelationStorage over a WAL-backed group: the
// shape the SQL driver gives a replica.
type relationStepStorage struct {
	group   *durable.CheckpointGroup
	dir     string
	created int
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

// placementValidator enables the relation's placement accumulator, so the
// placement digest covers the added relation.
type placementValidator struct{ acceptAllMutationValidator }

func (placementValidator) GlobalIndexPlacementPoint(key []byte) (distribution.KeyspacePoint, bool) {
	var point distribution.KeyspacePoint
	copy(point[:], key)
	return point, true
}

func (placementValidator) GlobalIndexPlacementRange() distribution.KeyRange {
	return distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
}

func indexTargetOf(table *durable.Table, name string) TableTarget {
	target := targetOf(table)
	target.ValidationDigest = sha256.Sum256([]byte(name))
	target.Validator = placementValidator{}
	return target
}

func (s *relationStepStorage) CreateRelation(applied uint64, relation ManifestRelation) (TableTarget, error) {
	s.created++
	_, table, err := s.group.AddMemberAt(
		applied, relation.Name, filepath.Join(s.dir, relation.Name+".vdb"), relationStepTableOptions(),
	)
	if err != nil {
		return TableTarget{}, err
	}
	return indexTargetOf(table, relation.Name), nil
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
			specs[i].Target = indexTargetOf(tables[i+1], name)
		}
	}
	options := Options{
		TxnLimits:   durable.TxnLimits{MaxTables: 2, MaxDocuments: 128, MaxBytes: 64 << 20},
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

func addedIndexRelation(t *testing.T, name string) ManifestRelation {
	return ManifestRelation{
		Name: name, Kind: RelationGlobalIndex, GlobalIndex: testGlobalIndexProfile(90+uint64(len(name)), 1, 1, true),
		ValidationDigest: sha256.Sum256([]byte(name)), Limits: relationStepLimits(t),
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
	target := addedIndexRelation(t, "idx")
	encoded := relationStep(t, f.machine, ManifestAddRelation, 2, target)
	view, err := OpenManifestTransition(encoded)
	if err != nil || view.Target != target || view.Op != ManifestAddRelation || view.Relation != 2 {
		t.Fatalf("round trip = %+v, %v", view.ManifestTransition, err)
	}
	for i := range encoded {
		corrupt := slices.Clone(encoded)
		corrupt[i] ^= 0x40
		if _, err := OpenManifestTransition(corrupt); err == nil {
			t.Fatalf("flipped byte %d accepted", i)
		}
	}
	for _, bad := range []ManifestTransition{
		{Op: ManifestAddRelation, Relation: 3, Target: target},
		{Op: ManifestAddRelation, Relation: 2, Target: ManifestRelation{Name: "base", Kind: RelationGlobalIndex,
			GlobalIndex: target.GlobalIndex, ValidationDigest: target.ValidationDigest, Limits: target.Limits}},
		{Op: ManifestAddRelation, Relation: 2, Target: ManifestRelation{Name: "json", Kind: RelationJSON,
			ValidationDigest: target.ValidationDigest, Limits: target.Limits}},
		{Op: ManifestAddLocalIndex, Relation: 1, Index: manifestTestIndex, Target: target},
	} {
		bad.OperationDigest = sha256.Sum256([]byte("bad"))
		if _, err := f.machine.PrepareManifestTransition(bad); err == nil {
			t.Fatalf("prepared %+v", bad)
		}
	}
}

// TestManifestRelationStepAddsAGroupMember pins that adding a global-index
// relation is a metadata-only step: its member joins the WAL-backed group at
// exactly the step's index, every replica derives the same state through
// either apply entry point, and a recovery at any cut opens the members its
// replicated state names (in any order, with the limits it was provisioned
// with) and replays to the same state.
func TestManifestRelationStepAddsAGroupMember(t *testing.T) {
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
	add := relationStep(t, leader, ManifestAddRelation, 2, addedIndexRelation(t, "idx"))
	if err := leader.AdmitCommand(add); err != nil {
		t.Fatalf("admit add: %v", err)
	}
	b := replicas[0].binding
	log := [][]byte{
		relationPut(t, b, g, 1, 1, "before", `{"v":0}`),
		add,
		relationPut(t, b, g, 2, 1, "old-gen", `{"v":1}`),
		relationPut(t, b, g+1, 3, 2, "\x91\x01a", `["doc"]`),
	}
	// One replica applies singly, the other through the batch lane, which
	// must cut its run at the step so the member joins at exactly its index.
	applyRelationStepLog(t, replicas[0].machine, log)
	// A crash image before any checkpoint reaches the add.
	early := copyRelationStepDir(t, replicas[0].dir)
	batched := replicas[1].machine
	for next := 0; next < len(log); {
		entries := make([]raftmodel.NormalApply, 0, len(log)-next)
		for i := next; i < len(log); i++ {
			entries = append(entries, raftmodel.NormalApply{Meta: normalMeta(batched.Applied() + uint64(i-next) + 1), Data: log[i]})
		}
		applied, _, err := batched.ApplyNormalBatch(entries, make([][32]byte, len(entries)))
		if err != nil {
			t.Fatalf("batch at %d: %v", batched.Applied()+1, err)
		}
		if applied == 0 {
			// A singleton boundary: the caller applies the head alone.
			if !IsManifestTransition(entries[0].Data) {
				t.Fatalf("batch refused a non-boundary head at %d", batched.Applied()+1)
			}
			applyRelationStepLog(t, batched, [][]byte{entries[0].Data})
			applied = 1
		}
		next += applied
	}
	for _, r := range replicas {
		m := r.machine
		if r.storage.created != 1 || len(m.relations) != 2 || m.relations[1].name != "idx" ||
			m.relations[1].target.Table == nil || m.relations[1].target.Table.Len() != 1 {
			t.Fatalf("after add: created=%d relations=%d", r.storage.created, len(m.relations))
		}
		if floor, current := m.AdmissibleSchemaGenerations(); floor != g || current != g+1 {
			t.Fatalf("admissible after add = [%d,%d]", floor, current)
		}
		for i := range log {
			if log[i][0] == add[0] && bytes.Equal(log[i], add) {
				continue
			}
			if code := bundleCompletionResult(t, m, log[i]); code != ResultApplied {
				t.Fatalf("write %d = %d", i, code)
			}
		}
		if m.options.TxnLimits.MaxTables != 3 || m.options.TxnLimits.MaxDocuments < 132 {
			t.Fatalf("transaction limits = %+v", m.options.TxnLimits)
		}
		if m.state.RelationPlacementDigest == ([32]byte{}) {
			t.Fatal("the added relation is outside the placement digest")
		}
		read, err := m.PointReadInto(2, []byte("\x91\x01a"), m.Applied(), m.relations[1].target.Limits.MaxDocumentBytes, nil)
		if err != nil || !read.Found || string(read.Value) != `["doc"]` || read.Fence.RelationManifestDigest != m.manifestDigest {
			t.Fatalf("point read of the added relation = %+v, %v", read, err)
		}
		if _, _, err := m.BuildBundleSnapshotBase(); err != nil {
			t.Fatalf("snapshot base after the add: %v", err)
		}
	}
	if replicas[0].machine.Published().DataChainDigest != replicas[1].machine.Published().DataChainDigest ||
		replicas[0].machine.state.RelationPlacementDigest != replicas[1].machine.state.RelationPlacementDigest ||
		replicas[0].machine.applyContract != replicas[1].machine.applyContract {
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

	// Recovery from the image taken before any checkpoint reached the add:
	// the cut does not name the member, its file is removed, and replay
	// recreates it.
	reopened := openRelationStepFixture(t, early, false, []string{"base"})
	if reopened.machine.Applied() != 2 {
		t.Fatalf("early recovery applied %d", reopened.machine.Applied())
	}
	if _, err := os.Stat(filepath.Join(early, "idx.vdb")); !os.IsNotExist(err) {
		t.Fatalf("unnamed member file survived recovery: %v", err)
	}
	applyRelationStepLog(t, reopened.machine, log)
	if reopened.machine.Published().DataChainDigest != f.machine.Published().DataChainDigest ||
		reopened.machine.applyContract != f.machine.applyContract ||
		reopened.machine.state.RelationPlacementDigest != f.machine.state.RelationPlacementDigest {
		t.Fatal("replay after an early crash diverged")
	}

	// A second relation, then a checkpoint: the cut names both members. The
	// opener lists them in another order; the overlay rebinds the slots.
	second := relationStep(t, f.machine, ManifestAddRelation, 3, addedIndexRelation(t, "idx2"))
	applyRelationStepLog(t, f.machine, [][]byte{second, relationPut(t, b, g, 4, 3, "\x91\x01b", `["doc"]`)})
	if err := f.group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	late := copyRelationStepDir(t, f.dir)
	if _, err := OpenBundle(f.binding, testBootstrap(), f.machine.system,
		[]RelationTable{{Relation: 1, Kind: RelationJSON, Name: "base", Target: f.machine.relations[0].target}},
		f.machine.txnLog, f.options); err == nil {
		t.Fatal("opening without the relations the cut names succeeded")
	}
	reopened = openRelationStepFixture(t, late, false, []string{"base", "idx2", "idx"})
	if reopened.machine.Applied() != f.machine.Applied() ||
		reopened.machine.manifestDigest != f.machine.manifestDigest ||
		reopened.machine.applyContract != f.machine.applyContract ||
		reopened.machine.Published().DataChainDigest != f.machine.Published().DataChainDigest ||
		reopened.machine.state.RelationPlacementDigest != f.machine.state.RelationPlacementDigest ||
		reopened.machine.relations[1].name != "idx" || reopened.machine.relations[2].name != "idx2" {
		t.Fatal("reopen after the adds did not restore the bundle")
	}
	read, err := reopened.machine.PointReadInto(3, []byte("\x91\x01b"), reopened.machine.Applied(),
		reopened.machine.relations[2].target.Limits.MaxDocumentBytes, nil)
	if err != nil || !read.Found {
		t.Fatalf("reopened read of the second relation = %+v, %v", read, err)
	}
}
