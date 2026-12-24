package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type relationBundleFixture struct {
	machine *Machine
	binding Binding
	system  TableTarget
	base    TableTarget
	global  TableTarget
	capture TableTarget
	log     *durable.TxnLog
	group   *durable.CheckpointGroup
	index   store.IndexDefinition
	second  RelationKind
	dir     string
	options Options
}

func testGlobalIndexProfile(
	indexID, incarnation uint64,
	locatorCount uint8,
	unique bool,
) GlobalIndexProfile {
	return GlobalIndexProfile{
		IndexID: indexID, Incarnation: incarnation,
		LocatorCount: locatorCount, Unique: unique,
		KeyEncoding: GlobalIndexKeyCanonicalTuple, KeyArity: 1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}
}

func TestRequiredBundleTransactionDocumentsIsCaptureExact(t *testing.T) {
	for _, test := range []struct {
		name      string
		relations int
		retry     uint16
		capture   bool
		want      int
	}{
		{"data_without_capture", 64, 8, false, 68},
		{"data_with_capture", 64, 8, true, 69},
		{"session_without_capture", 0, 1, false, 13},
		{"session_with_capture", 0, 1, true, 14},
		{"release_without_capture", 0, 8, false, 27},
		{"release_with_capture", 0, 8, true, 28},
		{"release_dominates_data", 22, 8, false, 27},
		{"equal_data_and_release", 23, 8, false, 27},
		{"data_exceeds_release", 24, 8, false, 28},
		{"maximum_release", 0, MaxSessionRetryWindow, false, 3*MaxSessionRetryWindow + 3},
		{"maximum_data", replication.MaxMutations, 1, true, replication.MaxMutations + 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := RequiredBundleTransactionDocuments(
				test.relations, test.retry, test.capture,
			)
			if err != nil || got != test.want {
				t.Fatalf("documents=%d want=%d err=%v", got, test.want, err)
			}
		})
	}
	for _, test := range []struct {
		relations int
		retry     uint16
	}{
		{-1, 1}, {replication.MaxMutations + 1, 1}, {0, 0},
		{0, MaxSessionRetryWindow + 1},
	} {
		if _, err := RequiredBundleTransactionDocuments(
			test.relations, test.retry, true,
		); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("invalid dimensions %+v err=%v", test, err)
		}
	}
}

func TestBundleTransactionProfileHistoricalFenceBounds(t *testing.T) {
	for _, test := range []struct {
		name      string
		relations int
		retry     uint16
	}{
		{"data", 64, 8},
		{"release", 1, MaxSessionRetryWindow},
	} {
		t.Run(test.name, func(t *testing.T) {
			relations := []relationTable{{target: TableTarget{Limits: TableLimits{
				MaxDistinctMutations: test.relations, MaxBatchBytes: 1024,
			}}}}
			fenceBytes := len(sessionFenceKey(0, 0)) + sessionFenceBytes
			hotBytes := len(stateKey) + MaxStateEnvelopeBytes +
				sha256.Size + 1 + MaxAuthorityBindingBytes +
				sha256.Size + 1 + MaxSessionRecordBytes +
				sha256.Size + 3 + MaxSessionSlotRecordBytes + fenceBytes
			releaseBytes := len(stateKey) + MaxStateEnvelopeBytes +
				2*(sha256.Size+1) + int(test.retry)*(sha256.Size+3+fenceBytes+routeGateResultKeyBytes)
			options := Options{
				RetryWindow: test.retry,
				TxnLimits: durable.TxnLimits{
					MaxTables:    2,
					MaxDocuments: max(test.relations+4, 3*int(test.retry)+3, executionSessionReclaimFloor(test.retry)),
					MaxBytes:     int64(max(hotBytes+1024, releaseBytes, sessionOpenBaseBytes()+executionSessionReclaimBytes(test.retry))),
				},
			}
			if err := validateBundleTransactionProfile(TableTarget{}, relations, options); err != nil {
				t.Fatalf("exact fence capacity rejected: %v", err)
			}
			short := options
			short.TxnLimits.MaxDocuments--
			if err := validateBundleTransactionProfile(TableTarget{}, relations, short); !errors.Is(err, ErrInvalidOptions) {
				t.Fatalf("one-short fence documents accepted: %v", err)
			}
			short = options
			short.TxnLimits.MaxBytes--
			if err := validateBundleTransactionProfile(TableTarget{}, relations, short); !errors.Is(err, ErrInvalidOptions) {
				t.Fatalf("one-short fence bytes accepted: %v", err)
			}
		})
	}
}

func newRelationBundleFixture(t testing.TB, checkpoint bool) relationBundleFixture {
	return newRelationBundleFixtureWithTableOptions(
		t, checkpoint, false, durable.Options{}, durable.Options{},
	)
}

func newMultiJSONRelationBundleFixture(t testing.TB, checkpoint bool) relationBundleFixture {
	return newRelationBundleFixtureWithSecondKind(
		t, checkpoint, false, durable.Options{}, durable.Options{}, RelationJSON,
	)
}

func newCapturedRelationBundleFixture(t testing.TB) relationBundleFixture {
	return newRelationBundleFixtureWithTableOptions(
		t, true, true, durable.Options{}, durable.Options{},
	)
}

func newRelationBundleFixtureWithGlobalOptions(
	t testing.TB,
	checkpoint bool,
	globalOptions durable.Options,
) relationBundleFixture {
	return newRelationBundleFixtureWithTableOptions(
		t, checkpoint, false, durable.Options{}, globalOptions,
	)
}

func newRelationBundleFixtureWithTableOptions(
	t testing.TB,
	checkpoint bool,
	reserveCapture bool,
	baseOptions, globalOptions durable.Options,
) relationBundleFixture {
	return newRelationBundleFixtureWithSecondKind(
		t, checkpoint, reserveCapture, baseOptions, globalOptions, RelationGlobalIndex,
	)
}

func newRelationBundleFixtureWithSecondKind(
	t testing.TB,
	checkpoint bool,
	reserveCapture bool,
	baseOptions, globalOptions durable.Options,
	secondKind RelationKind,
	globalValidation ...MutationValidator,
) relationBundleFixture {
	return newRelationBundleFixtureWithSystemOptions(t, checkpoint, reserveCapture,
		baseOptions, globalOptions, secondKind,
		durable.Options{OpaqueValues: true, MaxBatchDocuments: 32}, globalValidation...)
}

func newRelationBundleFixtureWithSystemOptions(
	t testing.TB,
	checkpoint, reserveCapture bool,
	baseOptions, globalOptions durable.Options,
	secondKind RelationKind,
	systemOptions durable.Options,
	globalValidation ...MutationValidator,
) relationBundleFixture {
	t.Helper()
	dir := t.TempDir()
	open := func(name string, options durable.Options) TableTarget {
		file, err := os.OpenFile(
			filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}
	index := store.IndexDefinition{Name: "by_email", Paths: []string{"/email"}}
	system := open("system", systemOptions)
	system = systemTargetOf(system.Table)
	baseOptions.Indexes = []store.IndexDefinition{index}
	base := open("base", baseOptions)
	global := open("global", globalOptions)
	if len(globalValidation) != 0 {
		global.Validation = ValidationDeterministicMutation
		global.ValidationDigest = sha256.Sum256([]byte("canonical-global-placement/full-range"))
		global.Validator = globalValidation[0]
	}
	var capture TableTarget
	if reserveCapture {
		capture = open(TransitionCaptureTableName, durable.Options{
			OpaqueValues: true, MaxKeyBytes: 8,
			MaxDocumentBytes:  MaxTransitionCaptureRecordBytes,
			MaxBatchDocuments: 1, MaxBatchBytes: MaxTransitionCaptureRecordBytes + 8,
		})
	}
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	members := []durable.NamedTable{
		{Name: systemTableName, Table: system.Table},
		{Name: "base", Table: base.Table},
		{Name: "global", Table: global.Table},
	}
	if reserveCapture {
		members = append(members, durable.NamedTable{
			Name: TransitionCaptureTableName, Table: capture.Table,
		})
	}
	var group *durable.CheckpointGroup
	if checkpoint {
		group, err = durable.NewCheckpointGroup(
			log, members, durable.CheckpointGroupOptions{CheckpointEvery: 1024},
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = group.Close() })
	}
	relationDocuments := min(
		base.Limits.MaxDistinctMutations+global.Limits.MaxDistinctMutations,
		replication.MaxMutations,
	)
	maxDocuments, err := RequiredBundleTransactionDocuments(
		relationDocuments, 8, reserveCapture,
	)
	if err != nil {
		t.Fatal(err)
	}
	wantDocuments := max(relationDocuments+4, 2*8+2)
	if reserveCapture {
		wantDocuments++
	}
	if maxDocuments != wantDocuments {
		t.Fatalf(
			"transaction documents = %d for %d relations, want %d",
			maxDocuments, relationDocuments, wantDocuments,
		)
	}
	options := Options{
		TxnLimits: durable.TxnLimits{
			MaxTables:    len(members),
			MaxDocuments: maxDocuments,
			MaxBytes:     64 << 20,
		},
		MaxSessions: 128, RetryWindow: 8, CheckpointGroup: group,
	}
	if reserveCapture {
		options.TransitionCaptureTarget = TransitionCaptureTarget{
			Name: TransitionCaptureTableName, Table: capture.Table,
		}
	}
	binding := testBinding()
	machine, err := OpenBundle(
		binding, testBootstrap(), system,
		relationBundleTables(base, global, index, secondKind),
		log, options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.InstallSnapshot(testBootstrap()); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, machine, 2, commandValue(binding, 1))
	return relationBundleFixture{
		machine: machine, binding: binding, system: system, base: base,
		global: global, capture: capture, log: log, group: group, index: index,
		second: secondKind, dir: dir, options: options,
	}
}

func relationBundleTables(
	base, second TableTarget,
	index store.IndexDefinition,
	secondKind RelationKind,
) []RelationTable {
	relations := []RelationTable{
		{
			Relation: 1, Kind: RelationJSON, Name: "base", Target: base,
			LocalIndexes: []store.IndexDefinition{index},
		},
		{Relation: 2, Kind: secondKind, Name: "global", Target: second},
	}
	if secondKind == RelationGlobalIndex {
		relations[1].GlobalIndex = testGlobalIndexProfile(91, 7, 1, true)
	}
	return relations
}

func TestReplicatedLocalUniqueIndexesFailClosed(t *testing.T) {
	definition := store.IndexDefinition{
		Name: "by_email", Paths: []string{"/email"}, Unique: true,
	}
	if _, err := canonicalLocalIndexes([]store.IndexDefinition{definition}); !errors.Is(err, store.ErrIndexDefinition) {
		t.Fatalf("canonical unique local index = %v, want %v", err, store.ErrIndexDefinition)
	}

	target := createTargetAt(t, t.TempDir(), "unique-user", durable.Options{
		Indexes: []store.IndexDefinition{definition},
	})
	snapshot, err := target.Table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	plain := definition
	plain.Unique = false
	if err := validateRelationIndexCatalog(
		snapshot, []store.IndexDefinition{plain},
	); !errors.Is(err, ErrSchemaProfile) {
		t.Fatalf("unique durable catalog as nonunique = %v, want %v", err, ErrSchemaProfile)
	}
}

// TestReplicatedLocalTinIndexCatalogMatchesDeclaredKind pins that a stored
// full-text index validates against its USING tin declaration, and that an
// exact declaration over the same name and paths does not accept it.
func TestReplicatedLocalTinIndexCatalogMatchesDeclaredKind(t *testing.T) {
	tin := store.IndexDefinition{Name: "by_guide", Paths: []string{"/guide"}, Kind: store.IndexTin}
	declared, err := canonicalLocalIndexes([]store.IndexDefinition{tin})
	if err != nil {
		t.Fatal(err)
	}
	target := createTargetAt(t, t.TempDir(), "tin-user", durable.Options{
		Indexes: []store.IndexDefinition{tin},
	})
	snapshot, err := target.Table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if err := validateRelationIndexCatalog(snapshot, declared); err != nil {
		t.Fatalf("tin durable catalog as tin = %v", err)
	}
	exact := declared[0]
	exact.Kind = store.IndexExact
	if err := validateRelationIndexCatalog(
		snapshot, []store.IndexDefinition{exact},
	); !errors.Is(err, ErrSchemaProfile) {
		t.Fatalf("tin durable catalog as exact = %v, want %v", err, ErrSchemaProfile)
	}
}

func TestCheckpointBundleRejectsUnreservedTransitionCapture(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	file, err := os.OpenFile(
		filepath.Join(t.TempDir(), "unreserved-capture.vdb"),
		os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	collection, err := durable.Create(file, durable.Options{})
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	defer file.Close()
	defer collection.Close()
	capture := &sessionLeaseCapture{target: TransitionCaptureTarget{
		Name: "unreserved-capture", Table: collection,
	}}
	if err = fixture.machine.BeginTransitionCapture(capture); !errors.Is(err, ErrTransitionCapture) {
		t.Fatalf("unreserved checkpoint capture = %v, want ErrTransitionCapture", err)
	}
	if collection.Len() != 0 {
		t.Fatal("unreserved checkpoint capture mutated its target")
	}
}

func TestBaseRelationCaptureExcludesGlobalIndexMutations(t *testing.T) {
	baseFirst := finalMutation{key: []byte("base-a"), value: []byte(`{"id":"a"}`)}
	baseSecond := finalMutation{key: []byte("base-b"), flags: finalMutationDelete | finalMutationBeforeFound,
		before: []byte(`{"id":"b"}`)}
	global := finalMutation{key: []byte("global-by-id/a"), value: []byte(`["a"]`)}
	changes := []finalMutation{baseFirst, baseSecond, global}
	spans := []plannedRelationChanges{
		{ordinal: 0, start: 0, end: 2},
		{ordinal: 1, start: 2, end: 3},
	}

	captured := baseRelationChanges(changes, spans)
	if len(captured) != 2 || !bytes.Equal(captured[0].key, baseFirst.key) ||
		!bytes.Equal(captured[1].key, baseSecond.key) {
		t.Fatalf("base capture = %+v, want only two base-row mutations", captured)
	}
	for i := range captured {
		if bytes.Equal(captured[i].key, global.key) {
			t.Fatal("global-index maintenance escaped into base-row split capture")
		}
	}
	if got := baseRelationChanges(changes, []plannedRelationChanges{{
		ordinal: 1, start: 0, end: 3,
	}}); got != nil {
		t.Fatalf("global-only capture = %+v, want nil", got)
	}
	if got := baseRelationChanges(changes, []plannedRelationChanges{{
		ordinal: 0, start: 0, end: 4,
	}}); got != nil {
		t.Fatalf("out-of-bounds capture = %+v, want nil", got)
	}
}

func (f relationBundleFixture) command(
	t testing.TB,
	sequence uint64,
	batches ...replication.RelationMutationBatch,
) []byte {
	t.Helper()
	command := commandValue(f.binding, sequence)
	command.Fingerprint = sha256.Sum256([]byte{0x62, byte(sequence), byte(sequence >> 8)})
	command.Batches = batches
	return encodeCommand(t, command)
}

func bundleCompletionResult(t testing.TB, machine *Machine, command []byte) uint32 {
	t.Helper()
	lookup, err := machine.LookupCompletion(command)
	if err != nil {
		t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return completion.ResultCode
}

func exactIndexKeys(
	t testing.TB,
	collection *durable.Table,
	name string,
	rawNeedle []byte,
) [][]byte {
	t.Helper()
	var entries [1]vibejson.IndexEntry
	needle, err := vibejson.BuildIndex(rawNeedle, entries[:])
	if err != nil {
		t.Fatal(err)
	}
	cut, err := durable.SnapshotTables([]durable.NamedTable{{Name: "index", Table: collection}})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, ok := cut.Table("index")
	if !ok || snapshot == nil {
		t.Fatal("missing retained index snapshot")
	}
	defer func() {
		if err := cut.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	masks, err := snapshot.AppendIndexMasks(nil, name, needle)
	if err != nil {
		t.Fatal(err)
	}
	var keys [][]byte
	if err := snapshot.RangeMasksRaw(masks, func(key, _ []byte) error {
		keys = append(keys, bytes.Clone(key))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return keys
}

func TestSingletonApplyContractAuthenticatesNativeExactIndexes(t *testing.T) {
	target := TableTarget{
		Validation:       ValidationDeterministicMutation,
		ValidationDigest: [sha256.Size]byte{1},
		Limits: TableLimits{
			MaxKeyBytes: 64, MaxDocumentBytes: 1024,
			MaxDistinctMutations: 8, MaxBatchBytes: 8192,
		},
	}
	var contracts [2][sha256.Size]byte
	for _, indexes := range [][]store.IndexDefinition{
		nil,
		{{Name: "by_email", Paths: []string{"/email"}}},
	} {
		ordinal := 0
		if len(indexes) != 0 {
			ordinal = 1
		}
		relations := []relationTable{{
			id: 1, kind: RelationJSON, name: "base", target: target,
			localIndexes: indexes,
		}}
		contract, digestErr := bundleApplyContractDigest(
			relationManifestDigest(7, relations), relations, 128, 8,
			0, 0, RequestLedgerRange{}, 59,
		)
		if digestErr != nil || contract == ([sha256.Size]byte{}) {
			t.Fatalf("singleton contract indexes=%v = %x, %v", indexes, contract, digestErr)
		}
		contracts[ordinal] = contract
	}
	if contracts[0] == contracts[1] {
		t.Fatal("singleton apply contract did not authenticate the native exact-index manifest")
	}
}

func TestPointReadIntoUsesDenseRelationAndExactPublicationCut(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	baseKey := []byte("doc")
	baseValue := []byte(`{"email":"a","n":1}`)
	globalKey := []byte{0x91, 0x01, 'a'}
	globalValue := []byte(`["doc"]`)
	command := fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: baseKey, Value: baseValue,
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: globalKey, Value: globalValue,
		}}},
	)
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), command)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		relation  replication.RelationID
		key, want []byte
		max       int
	}{{1, baseKey, baseValue, fixture.base.Limits.MaxDocumentBytes},
		{2, globalKey, globalValue, fixture.global.Limits.MaxDocumentBytes}} {
		result, readErr := fixture.machine.PointReadInto(
			test.relation, test.key, publication.Applied, test.max, nil,
		)
		if readErr != nil || !result.Found || !bytes.Equal(result.Value, test.want) ||
			result.Fence.Applied != publication.Applied ||
			result.Fence.Binding != fixture.binding ||
			result.Fence.ReplicaSetVersion != publication.ReplicaSetVersion ||
			result.Fence.RelationManifestDigest != fixture.machine.manifestDigest {
			t.Fatalf("relation %d result=%+v err=%v", test.relation, result, readErr)
		}
	}
	missing, err := fixture.machine.PointReadInto(1, []byte("missing"), publication.Applied,
		fixture.base.Limits.MaxDocumentBytes, nil)
	if err != nil || missing.Found || len(missing.Value) != 0 {
		t.Fatalf("missing=%+v err=%v", missing, err)
	}
	if _, err := fixture.machine.PointReadInto(1, baseKey, publication.Applied+1,
		fixture.base.Limits.MaxDocumentBytes, nil); !errors.Is(err, ErrReadBehind) {
		t.Fatalf("future applied floor error=%v", err)
	}
	if _, err := fixture.machine.PointReadInto(1, baseKey, publication.Applied,
		len(baseValue), nil); !errors.Is(err, ErrReadBufferBound) {
		t.Fatalf("request-relative bound below relation maximum error=%v", err)
	}
	if _, err := fixture.machine.PointReadInto(3, baseKey, publication.Applied,
		fixture.base.Limits.MaxDocumentBytes, nil); !errors.Is(err, ErrInvalidTable) {
		t.Fatalf("unknown relation error=%v", err)
	}
}

func TestPointReadIntoPreGrowsOverflowResultAtAdmissionBoundary(t *testing.T) {
	const maximum = 3_366_913
	fixture := newRelationBundleFixtureWithTableOptions(
		t, true, false,
		durable.Options{
			MaxPageSize: 64 << 10, ResidentBytes: 64 << 20,
			InlineValueBytes: 512, MaxDocumentBytes: maximum,
			MaxBatchDocuments: 1,
		},
		durable.Options{},
	)
	key := []byte("growth-boundary")
	value := make([]byte, maximum)
	prefix := []byte(`{"email":"a","pad":"`)
	suffix := []byte(`"}`)
	copy(value, prefix)
	for index := len(prefix); index < len(value)-len(suffix); index++ {
		value[index] = 'x'
	}
	copy(value[len(value)-len(suffix):], suffix)
	command := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: key, Value: value,
		}},
	})
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), command)
	if err != nil {
		t.Fatal(err)
	}
	result, err := fixture.machine.PointReadInto(
		1, key, publication.Applied, maximum, nil,
	)
	if err != nil || !result.Found || !bytes.Equal(result.Value, value) {
		t.Fatalf("overflow point read = bytes %d found %t err %v",
			len(result.Value), result.Found, err)
	}
	if cap(result.Value) != maximum {
		t.Fatalf("overflow point read capacity = %d, want exact %d",
			cap(result.Value), maximum)
	}
	callerPrefix := []byte("caller-prefix:")
	direct, found, err := fixture.base.Table.AppendRaw(callerPrefix, key)
	if err != nil || !found || len(direct) != len(callerPrefix)+maximum ||
		!bytes.Equal(direct[:len(callerPrefix)], callerPrefix) ||
		!bytes.Equal(direct[len(callerPrefix):], value) {
		t.Fatalf("prefixed overflow read = bytes %d found %t err %v",
			len(direct), found, err)
	}
	if want := len(callerPrefix) + maximum; cap(direct) != want {
		t.Fatalf("prefixed overflow capacity = %d, want exact %d", cap(direct), want)
	}
}

func BenchmarkPointReadIntoDenseRelationMiss(b *testing.B) {
	fixture := newRelationBundleFixture(b, true)
	key := []byte("absent")
	maximum := fixture.base.Limits.MaxDocumentBytes
	// Warm the reusable coherent-cut workspace before measuring.
	if _, err := fixture.machine.PointReadInto(1, key, 2, maximum, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		result, err := fixture.machine.PointReadInto(1, key, 2, maximum, nil)
		if err != nil || result.Found {
			b.Fatalf("result=%+v err=%v", result, err)
		}
	}
}

func TestRelationBundleBatchPublishesOnePhysicalUpdateAndUsesLogicalIndexOverlay(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	sessions := openDistinctBatchSessions(t, fixture.machine, fixture.binding, 3, 2)
	globalKey := []byte{0x91, 0x01, 'a'}
	commands := make([][]byte, len(sessions))
	for i := range sessions {
		command := commandValue(fixture.binding, 1)
		command.ClientID = sessions[i].ClientID
		command.ClientEpoch = sessions[i].ClientEpoch
		command.Fingerprint = sha256.Sum256([]byte{0xb1, byte(i)})
		key := []byte(fmt.Sprintf("doc-%d", i+1))
		document := []byte(fmt.Sprintf(`{"email":"a","n":%d}`, i+1))
		locator := []byte(fmt.Sprintf(`["doc-%d"]`, i+1))
		command.Batches = []replication.RelationMutationBatch{
			{Relation: 1, Mutations: []replication.Mutation{{
				Kind: replication.MutationPut, Key: key, Value: document,
			}}},
			{Relation: 2, Mutations: []replication.Mutation{{
				Kind: replication.MutationPutAbsentOrEqual, Key: globalKey, Value: locator,
			}}},
		}
		commands[i] = encodeCommand(t, command)
	}
	entries := []raftmodel.NormalApply{
		{Meta: normalMeta(5), Data: commands[0]},
		{Meta: normalMeta(6), Data: commands[1]},
	}
	witnesses := make([][sha256.Size]byte, len(entries))
	before := fixture.group.Stats()
	applied, publication, err := fixture.machine.ApplyNormalBatch(entries, witnesses)
	if err != nil || applied != len(entries) || publication.Applied != 6 {
		t.Fatalf("bundle batch = %d, %+v, %v", applied, publication, err)
	}
	after := fixture.group.Stats()
	if after.Updates != before.Updates+1 ||
		after.TransactionHighWater != before.TransactionHighWater+1 {
		t.Fatalf("bundle batch was not one physical update: %+v -> %+v", before, after)
	}
	if witnesses[0] == ([sha256.Size]byte{}) || witnesses[1] != witnesses[0] {
		t.Fatalf("bundle witnesses = %x / %x", witnesses[0], witnesses[1])
	}
	if got := bundleCompletionResult(t, fixture.machine, commands[0]); got != ResultApplied {
		t.Fatalf("first bundle result = %d", got)
	}
	if got := bundleCompletionResult(t, fixture.machine, commands[1]); got != ResultUniqueIndexViolation {
		t.Fatalf("overlay uniqueness result = %d", got)
	}
	if value, found, readErr := fixture.base.Table.AppendRaw(nil, []byte("doc-1")); readErr != nil || !found || !bytes.Equal(value, []byte(`{"email":"a","n":1}`)) {
		t.Fatalf("first base row = %q,%v,%v", value, found, readErr)
	}
	if _, found, readErr := fixture.base.Table.AppendRaw(nil, []byte("doc-2")); readErr != nil || found {
		t.Fatalf("conflicting base row escaped bundle = %v,%v", found, readErr)
	}
	if value, found, readErr := fixture.global.Table.AppendRaw(nil, globalKey); readErr != nil || !found || !bytes.Equal(value, []byte(`["doc-1"]`)) {
		t.Fatalf("global claim = %q,%v,%v", value, found, readErr)
	}
	if keys := exactIndexKeys(
		t, fixture.base.Table, fixture.index.Name, []byte(`"a"`),
	); len(keys) != 1 || !bytes.Equal(keys[0], []byte("doc-1")) {
		t.Fatalf("local exact index keys = %q", keys)
	}
	workspace := normalBatchWorkspacePool.Get().(*normalBatchWorkspace)
	assertNormalBatchWorkspaceReleased(t, workspace)
	normalBatchWorkspacePool.Put(workspace)
}

func TestGlobalConditionalDeleteCompareDoesNotConsumeDocumentCapacity(t *testing.T) {
	fixture := newRelationBundleFixtureWithGlobalOptions(
		t, true, durable.Options{InlineValueBytes: 3, MaxDocumentBytes: 3},
	)
	key := []byte{0x91, 1}
	locator := []byte(`[1]`)
	put := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 2,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: locator,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), put); err != nil ||
		bundleCompletionResult(t, fixture.machine, put) != ResultApplied {
		t.Fatalf("bounded global put = %v", err)
	}
	digest := sha256.Sum256(locator)
	remove := fixture.command(t, 2, replication.RelationMutationBatch{
		Relation: 2,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationDeleteDigestEqual, Key: key,
			ExpectedValueLength: uint64(len(locator)), ExpectedValueDigest: digest,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), remove); err != nil ||
		bundleCompletionResult(t, fixture.machine, remove) != ResultApplied {
		t.Fatalf("bounded global delete = %v", err)
	}
	if _, found, err := fixture.global.Table.AppendRaw(nil, key); err != nil || found {
		t.Fatalf("bounded global delete left row: found=%v err=%v", found, err)
	}
}

func TestGlobalDigestCompareProvesSameLocatorAndReplacesExactOldLocator(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte{0x91, 1, 'a'}
	locator := []byte(`["doc-1"]`)
	seed := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 2,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: locator,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), seed); err != nil ||
		bundleCompletionResult(t, fixture.machine, seed) != ResultApplied {
		t.Fatalf("seed global locator: %v", err)
	}

	digest := sha256.Sum256(locator)
	prove := fixture.command(t, 2, replication.RelationMutationBatch{
		Relation: 2,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutDigestEqual, Key: key, Value: locator,
			ExpectedValueLength: uint64(len(locator)), ExpectedValueDigest: digest,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), prove); err != nil ||
		bundleCompletionResult(t, fixture.machine, prove) != ResultApplied {
		t.Fatalf("same-locator digest proof: %v", err)
	}

	stale := fixture.command(t, 3, replication.RelationMutationBatch{
		Relation: 2,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutDigestEqual, Key: key, Value: locator,
			ExpectedValueLength: uint64(len(locator)),
			ExpectedValueDigest: sha256.Sum256([]byte("stale")),
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(5), stale); err != nil ||
		bundleCompletionResult(t, fixture.machine, stale) != ResultIndexConflict {
		t.Fatalf("stale same-locator proof: %v", err)
	}

	replacement := []byte(`["doc-2"]`)
	replace := fixture.command(t, 4, replication.RelationMutationBatch{
		Relation: 2,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutDigestEqual, Key: key,
			Value: replacement, ExpectedValueLength: uint64(len(locator)),
			ExpectedValueDigest: digest,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(6), replace); err != nil ||
		bundleCompletionResult(t, fixture.machine, replace) != ResultApplied {
		t.Fatalf("exact different-locator replacement: %v", err)
	}
	if value, found, err := fixture.global.Table.AppendRaw(nil, key); err != nil ||
		!found || !bytes.Equal(value, replacement) {
		t.Fatalf("global locator after proofs = %q found=%v err=%v", value, found, err)
	}
}

func TestRelationJSONDigestCompareReplaceAndDelete(t *testing.T) {
	fixture := newRelationBundleFixture(t, false)
	key := []byte("catalog-head")
	first := []byte(`{"generation":1}`)
	second := []byte(`{"generation":2}`)
	seed := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: first,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), seed); err != nil ||
		bundleCompletionResult(t, fixture.machine, seed) != ResultApplied {
		t.Fatalf("seed = %v", err)
	}
	wrong := sha256.Sum256([]byte("stale"))
	stale := fixture.command(t, 2, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutDigestEqual, Key: key, Value: second,
			ExpectedValueLength: uint64(len(first)), ExpectedValueDigest: wrong,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), stale); err != nil ||
		bundleCompletionResult(t, fixture.machine, stale) != ResultIndexConflict {
		t.Fatalf("stale replace = %v", err)
	}
	if value, found, err := fixture.base.Table.AppendRaw(nil, key); err != nil || !found ||
		!bytes.Equal(value, first) {
		t.Fatalf("value after stale replace = %q found=%v err=%v", value, found, err)
	}
	digest := sha256.Sum256(first)
	replace := fixture.command(t, 3, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutDigestEqual, Key: key, Value: second,
			ExpectedValueLength: uint64(len(first)), ExpectedValueDigest: digest,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(5), replace); err != nil ||
		bundleCompletionResult(t, fixture.machine, replace) != ResultApplied {
		t.Fatalf("replace = %v", err)
	}
	secondDigest := sha256.Sum256(second)
	remove := fixture.command(t, 4, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationDeleteDigestEqual, Key: key,
			ExpectedValueLength: uint64(len(second)), ExpectedValueDigest: secondDigest,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(6), remove); err != nil ||
		bundleCompletionResult(t, fixture.machine, remove) != ResultApplied {
		t.Fatalf("remove = %v", err)
	}
	if _, found, err := fixture.base.Table.AppendRaw(nil, key); err != nil || found {
		t.Fatalf("conditional delete found=%v err=%v", found, err)
	}
	third := []byte(`{"generation":3}`)
	reseed := fixture.command(t, 5, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: third,
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(7), reseed); err != nil ||
		bundleCompletionResult(t, fixture.machine, reseed) != ResultApplied {
		t.Fatalf("reseed = %v", err)
	}
	thirdDigest := sha256.Sum256(third)
	lastDelete := fixture.command(t, 6, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{
			{Kind: replication.MutationPut, Key: key, Value: second},
			{
				Kind: replication.MutationDeleteDigestEqual, Key: key,
				ExpectedValueLength: uint64(len(third)), ExpectedValueDigest: thirdDigest,
			},
		},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(8), lastDelete); err != nil ||
		bundleCompletionResult(t, fixture.machine, lastDelete) != ResultApplied {
		t.Fatalf("last conditional delete = %v", err)
	}
	if _, found, err := fixture.base.Table.AppendRaw(nil, key); err != nil || found {
		t.Fatalf("value after last conditional delete found=%v err=%v", found, err)
	}
}

func TestRelationBundleAtomicBaseLocalAndGlobalIndexApply(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	globalKey := []byte{0x91, 0x01, 'a'}
	locator := []byte(`["doc-1"]`)
	put := fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("doc-1"),
			Value: []byte(`{"email":"a","n":1}`),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: globalKey, Value: locator,
		}}},
	)
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), put)
	if err != nil || publication.Applied != 3 || bundleCompletionResult(t, fixture.machine, put) != ResultApplied {
		t.Fatalf("bundle put = %+v, %v", publication, err)
	}
	firstWitness, err := fixture.machine.LookupCompletion(put)
	if err != nil {
		t.Fatal(err)
	}
	secondWitness, err := fixture.machine.LookupCompletion(put)
	if err != nil {
		t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(firstWitness.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	affectedRows, resultErr := OpenMutationCompletionResult(
		completion.ResultCode, completion.InlineResult,
	)
	if !bytes.Equal(firstWitness.Bytes, secondWitness.Bytes) ||
		firstWitness.AppliedSequence != 3 || completion.AppliedSequence != 3 ||
		completion.ResultCode != ResultApplied || completion.ResultFormat != ResultFormatMutation ||
		completion.ResultLength != MutationCompletionResultBytes || affectedRows != 1 || resultErr != nil ||
		completion.ResultDigest != replication.CompletionResultDigest(
			ResultApplied, ResultFormatMutation, completion.InlineResult,
		) {
		t.Fatal("bundle did not settle as one canonical completion witness")
	}
	if value, found, err := fixture.base.Table.AppendRaw(nil, []byte("doc-1")); err != nil || !found || !bytes.Equal(value, []byte(`{"email":"a","n":1}`)) {
		t.Fatalf("base row = %q, %v, %v", value, found, err)
	}
	if value, found, err := fixture.global.Table.AppendRaw(nil, globalKey); err != nil || !found || !bytes.Equal(value, locator) {
		t.Fatalf("global row = %q, %v, %v", value, found, err)
	}
	if keys := exactIndexKeys(t, fixture.base.Table, fixture.index.Name, []byte(`"a"`)); len(keys) != 1 || !bytes.Equal(keys[0], []byte("doc-1")) {
		t.Fatalf("local exact index keys = %q", keys)
	}
	if fixture.group.AppliedIndex() != 3 || fixture.group.Stats().Updates != 3 {
		t.Fatalf("checkpoint group = %+v", fixture.group.Stats())
	}

	conflict := fixture.command(t, 2,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("doc-2"),
			Value: []byte(`{"email":"a","n":2}`),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: globalKey,
			Value: []byte(`["doc-2"]`),
		}}},
	)
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), conflict); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, conflict) != ResultUniqueIndexViolation {
		t.Fatal("global uniqueness conflict did not settle deterministically")
	}
	if _, found, err := fixture.base.Table.AppendRaw(nil, []byte("doc-2")); err != nil || found {
		t.Fatalf("conflicting base mutation escaped atomic bundle: found=%v err=%v", found, err)
	}
	if value, found, err := fixture.global.Table.AppendRaw(nil, globalKey); err != nil || !found || !bytes.Equal(value, locator) {
		t.Fatalf("global row after conflict = %q, %v, %v", value, found, err)
	}

	idempotent := fixture.command(t, 3,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("doc-1"),
			Value: []byte(`{"email":"a","n":1}`),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: globalKey,
			// A different raw spelling is semantically the same locator. The
			// byte-native vibejson comparison must retain the original bytes and
			// avoid a write-amplifying replacement.
			Value: []byte(`["doc\u002d1"]`),
		}}},
	)
	before := fixture.machine.Published().DataChainDigest
	if _, err := fixture.machine.ApplyNormal(normalMeta(5), idempotent); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, idempotent) != ResultApplied ||
		fixture.machine.Published().DataChainDigest != before {
		t.Fatal("equal global locator was not an idempotent applied no-op")
	}

	deleteDigest := sha256.Sum256(locator)
	wrongLengthDelete := fixture.command(t, 4,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationDelete, Key: []byte("doc-1"),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationDeleteDigestEqual, Key: globalKey,
			ExpectedValueLength: uint64(len(locator) + 1), ExpectedValueDigest: deleteDigest,
		}}},
	)
	if _, err := fixture.machine.ApplyNormal(normalMeta(6), wrongLengthDelete); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, wrongLengthDelete) != ResultIndexConflict {
		t.Fatal("same-digest global delete with the wrong length did not conflict")
	}
	if _, found, _ := fixture.base.Table.AppendRaw(nil, []byte("doc-1")); !found {
		t.Fatal("wrong-length global delete partially removed the base row")
	}

	wrongDigest := sha256.Sum256([]byte("stale-locator"))
	staleDelete := fixture.command(t, 5,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationDelete, Key: []byte("doc-1"),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationDeleteDigestEqual, Key: globalKey,
			ExpectedValueLength: uint64(len(locator)), ExpectedValueDigest: wrongDigest,
		}}},
	)
	if _, err := fixture.machine.ApplyNormal(normalMeta(7), staleDelete); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, staleDelete) != ResultIndexConflict {
		t.Fatal("stale global delete did not conflict")
	}
	if _, found, _ := fixture.base.Table.AppendRaw(nil, []byte("doc-1")); !found {
		t.Fatal("stale global delete partially removed the base row")
	}

	deleteCommand := fixture.command(t, 6,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationDelete, Key: []byte("doc-1"),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationDeleteDigestEqual, Key: globalKey,
			ExpectedValueLength: uint64(len(locator)), ExpectedValueDigest: deleteDigest,
		}}},
	)
	if _, err := fixture.machine.ApplyNormal(normalMeta(8), deleteCommand); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, deleteCommand) != ResultApplied {
		t.Fatal("authenticated global delete did not apply")
	}
	if _, found, _ := fixture.base.Table.AppendRaw(nil, []byte("doc-1")); found {
		t.Fatal("base row survived authenticated bundle delete")
	}
	if _, found, _ := fixture.global.Table.AppendRaw(nil, globalKey); found {
		t.Fatal("global row survived authenticated bundle delete")
	}
	if keys := exactIndexKeys(t, fixture.base.Table, fixture.index.Name, []byte(`"a"`)); len(keys) != 0 {
		t.Fatalf("local exact index retained deleted row: %q", keys)
	}
}

func TestRelationBundleUnknownRelationAndSchemaGenerationAreDistinct(t *testing.T) {
	fixture := newRelationBundleFixture(t, false)
	unknown := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 3,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("ghost"), Value: []byte(`{"n":1}`),
		}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), unknown); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, unknown) != ResultUnknownRelation {
		t.Fatal("unknown relation was overloaded as another result")
	}
	if fixture.base.Table.Len() != 0 || fixture.global.Table.Len() != 0 {
		t.Fatal("unknown relation changed a durable image")
	}

	staleSchema := commandValue(fixture.binding, 2)
	staleSchema.SchemaGeneration++
	staleSchema.Fingerprint = sha256.Sum256([]byte("wrong-schema-generation"))
	encoded := encodeCommand(t, staleSchema)
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), encoded); err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, fixture.machine, encoded) != ResultStaleFence {
		t.Fatal("schema-generation mismatch was not rejected by the authenticated fence")
	}
}

func TestRelationBundlePhysicalImagesDoNotEnterReplicatedWitness(t *testing.T) {
	left := newRelationBundleFixture(t, false)
	right := newRelationBundleFixture(t, false)
	if left.dir == right.dir || left.machine.applyContract != right.machine.applyContract ||
		left.machine.manifestDigest != right.machine.manifestDigest {
		t.Fatal("logical bundle contract depends on a replica-local physical image")
	}
	command := left.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("doc-1"),
			Value: []byte(`{"email":"a"}`),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual,
			Key:  []byte{0x91, 0x01, 'a'}, Value: []byte(`["doc-1"]`),
		}}},
	)
	leftPublication, err := left.machine.ApplyNormal(normalMeta(3), command)
	if err != nil {
		t.Fatal(err)
	}
	rightPublication, err := right.machine.ApplyNormal(normalMeta(3), command)
	if err != nil {
		t.Fatal(err)
	}
	leftCompletion, err := left.machine.LookupCompletion(command)
	if err != nil {
		t.Fatal(err)
	}
	rightCompletion, err := right.machine.LookupCompletion(command)
	if err != nil {
		t.Fatal(err)
	}
	if bundleCompletionResult(t, left.machine, command) != ResultApplied ||
		bundleCompletionResult(t, right.machine, command) != ResultApplied ||
		leftPublication.DataChainDigest != rightPublication.DataChainDigest ||
		!bytes.Equal(leftCompletion.Bytes, rightCompletion.Bytes) {
		t.Fatal("healthy replicas produced different bundle witnesses")
	}
}

func TestOpenBundleRejectsAggregateCapacityBeforeImageScan(t *testing.T) {
	dir := t.TempDir()
	open := func(name string, options durable.Options) TableTarget {
		t.Helper()
		file, err := os.OpenFile(
			filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}
	system := open("bounded-system", durable.Options{
		OpaqueValues: true, MaxBatchDocuments: 32,
	})
	system = systemTargetOf(system.Table)
	bounded := durable.Options{
		MaxKeyBytes: 64, MaxDocumentBytes: 1024,
		MaxBatchDocuments: 8, MaxBatchBytes: 16 << 10,
	}
	base := open("bounded-base", bounded)
	global := open("bounded-global", bounded)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	relations := []RelationTable{
		{Relation: 1, Kind: RelationJSON, Name: "bounded-base", Target: base},
		{Relation: 2, Kind: RelationGlobalIndex, Name: "bounded-global", Target: global,
			GlobalIndex: testGlobalIndexProfile(1, 1, 1, true)},
	}
	hotSystemBytes := len(stateKey) + MaxStateEnvelopeBytes +
		sha256.Size + 1 + MaxAuthorityBindingBytes +
		sha256.Size + 1 + MaxSessionRecordBytes +
		sha256.Size + 3 + MaxSessionSlotRecordBytes +
		len(sessionFenceKey(0, 0)) + sessionFenceBytes
	releaseSystemBytes := len(stateKey) + MaxStateEnvelopeBytes +
		sha256.Size + 1 + 8*(sha256.Size+3+len(sessionFenceKey(0, 0))+sessionFenceBytes)
	systemBatchBytes := max(hotSystemBytes, releaseSystemBytes)
	good := Options{
		TxnLimits: durable.TxnLimits{
			MaxTables: 3,
			MaxDocuments: base.Limits.MaxDistinctMutations +
				global.Limits.MaxDistinctMutations + 4,
			MaxBytes: int64(systemBatchBytes + base.Limits.MaxBatchBytes +
				global.Limits.MaxBatchBytes),
		},
		MaxSessions: 128, RetryWindow: 8,
	}
	before := [...]uint64{
		system.Table.Stats().SnapshotFullScanCalls,
		base.Table.Stats().SnapshotFullScanCalls,
		global.Table.Stats().SnapshotFullScanCalls,
	}
	for _, test := range []struct {
		name   string
		mutate func(*Options)
	}{
		{"collections", func(o *Options) { o.TxnLimits.MaxTables-- }},
		{"mutations", func(o *Options) {
			o.TxnLimits.MaxDocuments--
		}},
		{"bytes", func(o *Options) {
			o.TxnLimits.MaxBytes = int64(systemBatchBytes + base.Limits.MaxBatchBytes)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			options := good
			test.mutate(&options)
			if _, err := OpenBundle(
				testBinding(), testBootstrap(), system, relations, log, options,
			); !errors.Is(err, ErrInvalidOptions) {
				t.Fatalf("OpenBundle = %v, want %v", err, ErrInvalidOptions)
			}
			after := [...]uint64{
				system.Table.Stats().SnapshotFullScanCalls,
				base.Table.Stats().SnapshotFullScanCalls,
				global.Table.Stats().SnapshotFullScanCalls,
			}
			if after != before {
				t.Fatalf("capacity refusal scanned an image: before=%v after=%v", before, after)
			}
		})
	}
}

func TestRelationBundleSnapshotCertificateReopenAndManifestRejection(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	locator := []byte(`["doc-1"]`)
	command := fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("doc-1"),
			Value: []byte(`{"email":"a"}`),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual,
			Key:  []byte{0x91, 0x01, 'a'}, Value: locator,
		}}},
	)
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), command); err != nil {
		t.Fatal(err)
	}
	base, manifest, err := fixture.machine.BuildBundleSnapshotBase()
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenSnapshotBase(base)
	if err != nil || !equalSnapshotArtifactManifest(opened.Manifest, manifest) ||
		len(opened.Manifest.Relations) != 2 ||
		opened.Manifest.RelationManifestDigest != fixture.machine.manifestDigest {
		t.Fatalf("open bundle certificate = %+v, %v", opened.Manifest, err)
	}
	shortDescriptors := proto.Clone(base).(*pb.Snapshot)
	shortDescriptors.Data = bytes.Clone(base.GetData())
	binary.LittleEndian.PutUint64(
		shortDescriptors.Data[72:80], replication.MaxRelationsPerBundle,
	)
	sealRecord(shortDescriptors.Data, snapshotBaseChecksumDomain)
	if _, err := OpenSnapshotBase(shortDescriptors); err == nil {
		t.Fatal("aggregate descriptor geometry was accepted before relation allocation")
	}
	publication, err := fixture.machine.InstallSnapshot(base)
	if err != nil || publication.Applied != 3 ||
		fixture.machine.state.SnapshotBaseDigest != opened.Digest {
		t.Fatalf("install bundle certificate = %+v, %v", publication, err)
	}
	if err := fixture.group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenBundle(
		fixture.binding, testBootstrap(), fixture.system,
		[]RelationTable{
			{
				Relation: 1, Kind: RelationJSON, Name: "base", Target: fixture.base,
				LocalIndexes: []store.IndexDefinition{fixture.index},
			},
			{
				Relation: 2, Kind: RelationGlobalIndex, Name: "global", Target: fixture.global,
				GlobalIndex: testGlobalIndexProfile(91, 7, 1, true),
			},
		},
		fixture.log, fixture.machine.options,
	)
	if err != nil || reopened.Applied() != 3 ||
		reopened.state.SnapshotBaseDigest != opened.Digest ||
		reopened.Published().DataChainDigest != fixture.machine.Published().DataChainDigest {
		t.Fatalf("reopen certified bundle = applied %d, err %v", reopened.Applied(), err)
	}

	for _, test := range []struct {
		name   string
		mutate func(*SnapshotArtifactManifest)
	}{
		{"reordered", func(m *SnapshotArtifactManifest) {
			m.Relations[0], m.Relations[1] = m.Relations[1], m.Relations[0]
		}},
		{"duplicate", func(m *SnapshotArtifactManifest) {
			m.Relations[1].Relation = m.Relations[0].Relation
		}},
		{"duplicate_name", func(m *SnapshotArtifactManifest) {
			m.Relations[1].Table = bytes.Clone(m.Relations[0].Table)
		}},
		{"sparse", func(m *SnapshotArtifactManifest) {
			m.Relations[1].Relation = 3
		}},
		{"unknown_generation", func(m *SnapshotArtifactManifest) {
			m.RelationManifestDigest = sha256.Sum256([]byte("other-schema-generation"))
		}},
		{"relation_image", func(m *SnapshotArtifactManifest) {
			m.Relations[1].ImageDigest[0] ^= 1
		}},
		{"capture_rows_without_image", func(m *SnapshotArtifactManifest) {
			m.CaptureRows = 1
		}},
		{"noncanonical_empty_capture", func(m *SnapshotArtifactManifest) {
			m.CaptureImageDigest = sha256.Sum256([]byte("not-the-empty-capture-image"))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := cloneSnapshotArtifactManifest(manifest)
			test.mutate(&candidate)
			if _, err := BuildSnapshotBase(candidate, testBootstrap()); err == nil {
				t.Fatal("malformed relation manifest built a certificate")
			}
		})
	}

	wrongBinding := fixture.binding
	wrongBinding.SchemaGeneration++
	if _, err := OpenBundle(
		wrongBinding, testBootstrap(), fixture.system,
		[]RelationTable{
			{Relation: 1, Kind: RelationJSON, Name: "base", Target: fixture.base,
				LocalIndexes: []store.IndexDefinition{fixture.index}},
			{Relation: 2, Kind: RelationGlobalIndex, Name: "global", Target: fixture.global,
				GlobalIndex: testGlobalIndexProfile(91, 7, 1, true)},
		}, fixture.log, fixture.machine.options,
	); err == nil {
		t.Fatal("reopen accepted an unknown schema generation")
	}

	// A certificate can be internally canonical yet claim a capture member that
	// this exact bundle does not own. Install must independently bind the local
	// target instead of trusting the certificate checksum and manifest digest.
	forgedCapture := cloneSnapshotArtifactManifest(manifest)
	forgedCapture.CaptureImageDigest = snapshotArtifactEmptyCaptureImageDigest()
	stateEnvelope, err := AppendState(nil, forgedCapture.State)
	if err != nil {
		t.Fatal(err)
	}
	forgedCapture.Digest = bundleSnapshotManifestDigest(
		stateEnvelope, forgedCapture.RelationManifestDigest, forgedCapture.SystemRows,
		forgedCapture.Relations, forgedCapture.ImageDigest, forgedCapture.CaptureRows,
		forgedCapture.CaptureImageDigest,
	)
	forgedBase, err := BuildSnapshotBase(forgedCapture, testBootstrap())
	if err != nil {
		t.Fatalf("build canonical foreign capture proof: %v", err)
	}
	if _, err := reopened.InstallSnapshot(forgedBase); !errors.Is(err, ErrSnapshotBase) {
		t.Fatalf("install accepted foreign capture proof: %v", err)
	}
}

func TestRelationBundleSnapshotBindsActiveCaptureAndRejectsSelfConsistentForgeries(t *testing.T) {
	fixture := newCapturedRelationBundleFixture(t)
	encoder := &sessionLeaseCapture{target: TransitionCaptureTarget{
		Name: TransitionCaptureTableName, Table: fixture.capture.Table,
	}}
	if err := fixture.machine.BeginTransitionCapture(encoder); err != nil {
		t.Fatal(err)
	}
	command := fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("captured-doc"),
			Value: []byte(`{"email":"capture"}`),
		}}},
		replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual,
			Key:  []byte{0x91, 0x01, 'c'}, Value: []byte(`["captured-doc"]`),
		}}},
	)
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), command); err != nil {
		t.Fatal(err)
	}
	base, manifest, err := fixture.machine.BuildBundleSnapshotBase()
	if err != nil || manifest.CaptureRows != 2 ||
		manifest.CaptureImageDigest == ([sha256.Size]byte{}) ||
		manifest.CaptureImageDigest == snapshotArtifactEmptyCaptureImageDigest() {
		t.Fatalf("active capture manifest rows=%d digest=%x err=%v",
			manifest.CaptureRows, manifest.CaptureImageDigest, err)
	}
	opened, err := OpenSnapshotBase(base)
	if err != nil || !equalSnapshotArtifactManifest(opened.Manifest, manifest) {
		t.Fatalf("open active capture bundle: %+v, %v", opened.Manifest, err)
	}
	corruptKey := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	captureMember := []durable.NamedTable{{
		Name: TransitionCaptureTableName, Table: fixture.capture.Table,
	}}
	if err := fixture.group.Update(3, captureMember, fixture.options.TxnLimits,
		func(batch *durable.DatabaseBatch) error {
			captureBatch, err := batch.TableHandle(fixture.capture.Table)
			if err != nil {
				return err
			}
			return captureBatch.Put(corruptKey, []byte("substituted-after-certificate"))
		}); err != nil {
		t.Fatalf("substitute local capture image: %v", err)
	}
	if err := fixture.group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint substituted capture image: %v", err)
	}
	if _, err := fixture.machine.InstallSnapshot(base); !errors.Is(err, ErrSnapshotBase) {
		t.Fatalf("install accepted substituted local capture image: %v", err)
	}
	if err := fixture.group.Update(3, captureMember, fixture.options.TxnLimits,
		func(batch *durable.DatabaseBatch) error {
			captureBatch, err := batch.TableHandle(fixture.capture.Table)
			if err != nil {
				return err
			}
			return captureBatch.Delete(corruptKey)
		}); err != nil {
		t.Fatalf("restore exact capture image: %v", err)
	}
	if err := fixture.group.MaybeCheckpoint(); err != nil {
		t.Fatalf("checkpoint restored capture image: %v", err)
	}
	reopened, err := OpenBundle(
		fixture.binding, testBootstrap(), fixture.system,
		[]RelationTable{
			{Relation: 1, Kind: RelationJSON, Name: "base", Target: fixture.base,
				LocalIndexes: []store.IndexDefinition{fixture.index}},
			{Relation: 2, Kind: RelationGlobalIndex, Name: "global", Target: fixture.global,
				GlobalIndex: testGlobalIndexProfile(91, 7, 1, true)},
		}, fixture.log, fixture.options,
	)
	if err != nil {
		t.Fatalf("open restored active capture bundle: %v", err)
	}
	if _, err := reopened.InstallSnapshot(base); err != nil {
		t.Fatalf("install restored exact active capture bundle: %v", err)
	}

	for _, test := range []struct {
		name   string
		mutate func(*SnapshotArtifactManifest)
	}{
		{"missing", func(m *SnapshotArtifactManifest) {
			m.CaptureRows = 0
			m.CaptureImageDigest = [sha256.Size]byte{}
		}},
		{"mismatched_rows", func(m *SnapshotArtifactManifest) { m.CaptureRows++ }},
		{"forged_image", func(m *SnapshotArtifactManifest) { m.CaptureImageDigest[0] ^= 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := cloneSnapshotArtifactManifest(manifest)
			test.mutate(&candidate)
			stateEnvelope, encodeErr := AppendState(nil, candidate.State)
			if encodeErr != nil {
				t.Fatal(encodeErr)
			}
			candidate.Digest = bundleSnapshotManifestDigest(
				stateEnvelope, candidate.RelationManifestDigest, candidate.SystemRows,
				candidate.Relations, candidate.ImageDigest, candidate.CaptureRows,
				candidate.CaptureImageDigest,
			)
			if _, buildErr := BuildSnapshotBase(candidate, testBootstrap()); buildErr != nil {
				t.Fatalf("self-consistent forged certificate did not build: %v", buildErr)
			}
			if verifyErr := reopened.verifySnapshotBaseCapture(candidate); !errors.Is(verifyErr, ErrSnapshotBase) {
				t.Fatalf("local capture accepted self-consistent forgery: %v", verifyErr)
			}
		})
	}

	recovered := &sessionLeaseCapture{target: TransitionCaptureTarget{
		Name: TransitionCaptureTableName, Table: fixture.capture.Table,
	}}
	if err := reopened.BeginTransitionCapture(recovered); err != nil || recovered.current != 3 {
		t.Fatalf("recover active capture at %d: %v", recovered.current, err)
	}
}

func TestSingletonRelationSnapshotCanonicalModelAndReencode(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	base, manifest, err := fixture.machine.BuildBundleSnapshotBase()
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenSnapshotBase(base)
	if err != nil || !equalSnapshotArtifactManifest(opened.Manifest, manifest) {
		t.Fatalf("open singleton relation certificate = %+v, %v", opened.Manifest, err)
	}
	if !opened.Manifest.Bundle || len(opened.Manifest.Relations) != 1 {
		t.Fatalf("singleton relation model = bundle=%t relations=%d",
			opened.Manifest.Bundle, len(opened.Manifest.Relations))
	}
	relation := opened.Manifest.Relations[0]
	if relation.Relation != 1 || relation.Kind != RelationJSON ||
		!bytes.Equal(relation.Table, opened.Manifest.UserTable) ||
		relation.Rows != opened.Manifest.UserRows ||
		relation.ImageDigest != opened.Manifest.ImageDigest ||
		opened.Manifest.RelationManifestDigest != fixture.machine.manifestDigest {
		t.Fatalf("singleton relation descriptor differs from canonical manifest: %+v", relation)
	}
	reencoded, err := BuildSnapshotBase(opened.Manifest, fixture.bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	first, err := proto.MarshalOptions{Deterministic: true}.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	second, err := proto.MarshalOptions{Deterministic: true}.Marshal(reencoded)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatalf("singleton relation certificate canonical re-encode differs: %v", err)
	}
	publication, err := fixture.machine.InstallSnapshot(base)
	if err != nil || publication.Applied != manifest.State.Applied ||
		fixture.machine.state.SnapshotBaseDigest != opened.Digest {
		t.Fatalf("install singleton relation certificate = %+v, %v", publication, err)
	}
	reopened, err := Open(
		fixture.binding, fixture.bootstrap, fixture.system,
		UserTable{Name: "docs", Target: fixture.user}, fixture.log,
		fixture.machine.options,
	)
	if err != nil {
		t.Fatalf("reopen singleton relation certificate: %v", err)
	}
	if reopened.Applied() != manifest.State.Applied ||
		reopened.state.SnapshotBaseDigest != opened.Digest ||
		reopened.Published().DataChainDigest != fixture.machine.Published().DataChainDigest {
		t.Fatalf("reopen singleton relation certificate = applied %d", reopened.Applied())
	}

	wrongManifest := cloneSnapshotArtifactManifest(manifest)
	wrongManifest.RelationManifestDigest[0] ^= 1
	stateEnvelope, err := AppendState(nil, wrongManifest.State)
	if err != nil {
		t.Fatal(err)
	}
	wrongManifest.Digest = bundleSnapshotManifestDigest(
		stateEnvelope, wrongManifest.RelationManifestDigest,
		wrongManifest.SystemRows, wrongManifest.Relations, wrongManifest.ImageDigest,
		wrongManifest.CaptureRows, wrongManifest.CaptureImageDigest,
	)
	wrongBase, err := BuildSnapshotBase(wrongManifest, fixture.bootstrap)
	if err != nil {
		t.Fatalf("build well-formed unknown singleton manifest: %v", err)
	}
	if _, err := reopened.InstallSnapshot(wrongBase); !errors.Is(err, ErrSnapshotBase) {
		t.Fatalf("install unknown singleton manifest = %v", err)
	}
}

func copyRelationBundleCrashDirectory(t testing.TB, source string) string {
	t.Helper()
	destination := t.TempDir()
	entries, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		input, err := os.Open(filepath.Join(source, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		output, createErr := os.OpenFile(
			filepath.Join(destination, entry.Name()),
			os.O_CREATE|os.O_EXCL|os.O_RDWR, info.Mode().Perm(),
		)
		if createErr == nil {
			_, createErr = io.Copy(output, input)
		}
		createErr = errors.Join(createErr, input.Close())
		if output != nil {
			createErr = errors.Join(createErr, output.Sync(), output.Close())
		}
		if createErr != nil {
			t.Fatal(createErr)
		}
	}
	return destination
}

func assertRecoveredRelationBundleCut(
	t testing.TB,
	dir string,
	binding Binding,
	index store.IndexDefinition,
	command []byte,
) {
	t.Helper()
	open := func(name string) *os.File {
		file, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		return file
	}
	files := []*os.File{open("system"), open("base"), open("global")}
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	collections, log, group, err := durable.OpenTablesWithCheckpointGroup(
		dir, durable.TxnLogOptions{},
		[]durable.TransactionTableOpen{
			{File: files[0], Options: durable.Options{OpaqueValues: true, MaxBatchDocuments: 32}},
			{File: files[1], Options: durable.Options{Indexes: []store.IndexDefinition{index}}},
			{File: files[2], Options: durable.Options{}},
		},
		[]string{systemTableName, "base", "global"},
		durable.CheckpointGroupOptions{CheckpointEvery: 1024},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = group.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
	}()
	system := systemTargetOf(collections[0])
	base := targetOf(collections[1])
	global := targetOf(collections[2])
	options := Options{
		TxnLimits: durable.TxnLimits{
			MaxTables: 3,
			MaxDocuments: base.Limits.MaxDistinctMutations +
				global.Limits.MaxDistinctMutations + 4,
			MaxBytes: 64 << 20,
		},
		MaxSessions: 128, RetryWindow: 8, CheckpointGroup: group,
	}
	machine, err := OpenBundle(
		binding, testBootstrap(), system,
		[]RelationTable{
			{Relation: 1, Kind: RelationJSON, Name: "base", Target: base,
				LocalIndexes: []store.IndexDefinition{index}},
			{Relation: 2, Kind: RelationGlobalIndex, Name: "global", Target: global,
				GlobalIndex: testGlobalIndexProfile(91, 7, 1, true)},
		},
		log, options,
	)
	if err != nil {
		t.Fatal(err)
	}
	baseValue, baseFound, baseErr := base.Table.AppendRaw(nil, []byte("doc-crash"))
	globalValue, globalFound, globalErr := global.Table.AppendRaw(nil, []byte{0x91, 0x01, 'c'})
	if baseErr != nil || globalErr != nil || baseFound != globalFound {
		t.Fatalf("recovered relation skew base=(%q,%v,%v) global=(%q,%v,%v)",
			baseValue, baseFound, baseErr, globalValue, globalFound, globalErr)
	}
	switch machine.Applied() {
	case 2:
		if baseFound {
			t.Fatal("old certified cut retained a relation mutation")
		}
		if _, err := machine.LookupCompletion(command); !errors.Is(err, ErrCompletionNotFound) {
			t.Fatalf("old cut completion = %v", err)
		}
	case 3:
		if !baseFound || !bytes.Equal(baseValue, []byte(`{"email":"crash"}`)) ||
			!bytes.Equal(globalValue, []byte(`["doc-crash"]`)) ||
			bundleCompletionResult(t, machine, command) != ResultApplied {
			t.Fatalf("complete cut values = %q/%q", baseValue, globalValue)
		}
		keys := exactIndexKeys(t, base.Table, index.Name, []byte(`"crash"`))
		if len(keys) != 1 || !bytes.Equal(keys[0], []byte("doc-crash")) {
			t.Fatalf("complete cut local index = %q", keys)
		}
	default:
		t.Fatalf("recovered noncanonical applied cut %d", machine.Applied())
	}
}

func TestRelationBundleCheckpointCrashPhasesNeverRecoverSkew(t *testing.T) {
	phases := []struct {
		name        string
		phase       durable.CheckpointGroupFaultPhaseForFacadeTest
		duringApply bool
	}{
		{"prepare_append", durable.CheckpointGroupFaultAfterPrepareAppendForFacadeTest, true},
		{"decision_append", durable.CheckpointGroupFaultAfterDecisionAppendForFacadeTest, true},
		{"journal_sync", durable.CheckpointGroupFaultAfterJournalSyncForFacadeTest, false},
		{"physical_checkpoint", durable.CheckpointGroupFaultAfterPhysicalCheckpointForFacadeTest, false},
		{"certificate_write", durable.CheckpointGroupFaultAfterCertificateWriteForFacadeTest, false},
		{"certificate_sync", durable.CheckpointGroupFaultAfterCertificateSyncForFacadeTest, false},
	}
	for _, test := range phases {
		t.Run(test.name, func(t *testing.T) {
			fixture := newRelationBundleFixture(t, true)
			if err := fixture.group.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			command := fixture.command(t, 1,
				replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
					Kind: replication.MutationPut, Key: []byte("doc-crash"),
					Value: []byte(`{"email":"crash"}`),
				}}},
				replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
					Kind: replication.MutationPutAbsentOrEqual,
					Key:  []byte{0x91, 0x01, 'c'}, Value: []byte(`["doc-crash"]`),
				}}},
			)
			var fired func() bool
			var restore func()
			if test.duringApply {
				fired, restore = durable.InstallCheckpointGroupFaultForFacadeTest(test.phase)
			}
			_, applyErr := fixture.machine.ApplyNormal(normalMeta(3), command)
			if test.duringApply {
				restore()
				if !fired() || applyErr == nil {
					t.Fatalf("apply fault fired=%v err=%v", fired(), applyErr)
				}
			} else {
				if applyErr != nil {
					t.Fatal(applyErr)
				}
				fired, restore = durable.InstallCheckpointGroupFaultForFacadeTest(test.phase)
				checkpointErr := fixture.group.Checkpoint()
				restore()
				if !fired() || checkpointErr == nil {
					t.Fatalf("checkpoint fault fired=%v err=%v", fired(), checkpointErr)
				}
			}
			crash := copyRelationBundleCrashDirectory(t, fixture.dir)
			assertRecoveredRelationBundleCut(t, crash, fixture.binding, fixture.index, command)
		})
	}
}

func BenchmarkMachineAdmitRelationBundleScaling(b *testing.B) {
	for _, relationCount := range []int{1, 2, 8} {
		b.Run(fmt.Sprintf("relations=%d", relationCount), func(b *testing.B) {
			dir := b.TempDir()
			open := func(name string, options durable.Options) TableTarget {
				file, err := os.OpenFile(
					filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
				)
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = file.Close() })
				collection, err := durable.Create(file, options)
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = collection.Close() })
				return targetOf(collection)
			}
			system := systemTargetOf(open("system", durable.Options{
				OpaqueValues: true, MaxBatchDocuments: 32,
			}).Table)
			relations := make([]RelationTable, relationCount)
			batches := make([]replication.RelationMutationBatch, relationCount)
			for ordinal := range relationCount {
				name := fmt.Sprintf("relation-%02d", ordinal+1)
				relations[ordinal] = RelationTable{
					Relation: replication.RelationID(ordinal + 1), Kind: RelationJSON,
					Name: name, Target: open(name, durable.Options{}),
				}
				batches[ordinal] = replication.RelationMutationBatch{
					Relation: replication.RelationID(ordinal + 1),
					Mutations: []replication.Mutation{{
						Kind: replication.MutationPut,
						Key:  []byte("key"), Value: []byte(`{"n":1}`),
					}},
				}
			}
			log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = log.Close() })
			binding := testBinding()
			machine, err := OpenBundle(
				binding, testBootstrap(), system, relations, log, Options{
					TxnLimits: durable.TxnLimits{
						MaxTables:    relationCount + 1,
						MaxDocuments: replication.MaxMutations + 4,
						MaxBytes:     32 << 20,
					},
					MaxSessions: 128, RetryWindow: 8,
				},
			)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := machine.InstallSnapshot(testBootstrap()); err != nil {
				b.Fatal(err)
			}
			applySessionOpen(b, machine, 2, commandValue(binding, 1))
			command := commandValue(binding, 1)
			command.Fingerprint = sha256.Sum256([]byte{0x71, byte(relationCount)})
			command.Batches = batches
			encoded := encodeCommand(b, command)
			b.ReportAllocs()
			b.ReportMetric(float64(relationCount), "relations/op")
			b.SetBytes(int64(len(encoded)))
			b.ResetTimer()
			for b.Loop() {
				if err := machine.AdmitCommand(encoded); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestLostCompareAndSwapAdmitsAsIndexConflict pins that a compare-and-swap
// which loses against already-applied state is admitted and commits the
// same IndexConflict completion as one that loses against a write still in
// flight at admission. Refusing it before proposal reported the lost swap
// as an admission bound, which a compare-and-swap loop cannot tell apart
// from overload and so never reloaded.
func TestLostCompareAndSwapAdmitsAsIndexConflict(t *testing.T) {
	fixture := newRelationBundleFixture(t, false)
	key := []byte("schema/jobs")
	first := []byte(`{"revision":1}`)
	second := []byte(`{"revision":2}`)
	seed := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: first,
		}},
	})
	if err := fixture.machine.AdmitCommand(seed); err != nil {
		t.Fatalf("admit seed: %v", err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), seed); err != nil ||
		bundleCompletionResult(t, fixture.machine, seed) != ResultApplied {
		t.Fatalf("seed = %v", err)
	}
	wrong := sha256.Sum256([]byte("stale"))
	stale := fixture.command(t, 2, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutDigestEqual, Key: key, Value: second,
			ExpectedValueLength: uint64(len(first)), ExpectedValueDigest: wrong,
		}},
	})
	if err := fixture.machine.AdmitCommand(stale); err != nil {
		t.Fatalf("admit lost compare-and-swap = %v, want admitted", err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), stale); err != nil ||
		bundleCompletionResult(t, fixture.machine, stale) != ResultIndexConflict {
		t.Fatalf("lost compare-and-swap apply = %v", err)
	}
	if value, found, err := fixture.base.Table.AppendRaw(nil, key); err != nil || !found ||
		!bytes.Equal(value, first) {
		t.Fatalf("value after lost swap = %q found=%v err=%v", value, found, err)
	}
	// An exact retry of the lost swap settles from the retained completion.
	if err := fixture.machine.AdmitCommand(stale); err != nil {
		t.Fatalf("admit exact retry = %v", err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(5), stale); err != nil ||
		bundleCompletionResult(t, fixture.machine, stale) != ResultIndexConflict {
		t.Fatalf("exact retry apply = %v", err)
	}
}

// TestLostPutAbsentAdmitsAsKeyExists pins that an insert-only put of a key
// already present in applied state is admitted and commits ResultKeyExists,
// the same answer it gets when the competing insert is still in flight,
// rather than being refused at admission as a capacity bound.
func TestLostPutAbsentAdmitsAsKeyExists(t *testing.T) {
	fixture := newRelationBundleFixture(t, false)
	key := []byte("users/1")
	first := []byte(`{"id":1,"v":1}`)
	seed := fixture.command(t, 1, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsent, Key: key, Value: first,
		}},
	})
	if err := fixture.machine.AdmitCommand(seed); err != nil {
		t.Fatalf("admit seed: %v", err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), seed); err != nil ||
		bundleCompletionResult(t, fixture.machine, seed) != ResultApplied {
		t.Fatalf("seed = %v", err)
	}
	lost := fixture.command(t, 2, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsent, Key: key, Value: []byte(`{"id":1,"v":2}`),
		}},
	})
	if err := fixture.machine.AdmitCommand(lost); err != nil {
		t.Fatalf("admit lost put-absent = %v, want admitted", err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), lost); err != nil ||
		bundleCompletionResult(t, fixture.machine, lost) != ResultKeyExists {
		t.Fatalf("lost put-absent apply = %v", err)
	}
	if value, found, err := fixture.base.Table.AppendRaw(nil, key); err != nil || !found ||
		!bytes.Equal(value, first) {
		t.Fatalf("value after lost put-absent = %q found=%v err=%v", value, found, err)
	}
}
