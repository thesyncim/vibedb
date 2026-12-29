package clusterdriver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestReplicatedApplyClaimConnectorLifetime(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "claim-lifetime")
	claim, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	); !errors.Is(err, ErrReplicatedApplyBusy) {
		t.Fatalf("second claim with live session = %v, want busy", err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.Identity(); err != nil {
		t.Fatalf("claim invalidated while connector refs remain: %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatalf("idempotent claim Close: %v", err)
	}
}

func TestReplicatedApplyObserverConservativelyPublishesUnknownOutcome(t *testing.T) {
	_, database, binding, _ := prepareReplicatedTestRoot(t, "observer-unknown", false)
	base := requireReplicatedShardStoreBind(t, database, binding, "docs")
	claim, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = claim.Close()
		_ = database.Close()
	})
	if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	document := []byte(`{"id":"unknown"}`)
	key := testReplicatedApplyKey(t, database, document)
	command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: document,
	})
	// Fault this transition's completed decision append directly. There is no
	// marker Sync on the steady group path, and adding one here would invalidate
	// the durability contract this regression exercises.
	restore := durable.InstallCheckpointGroupDecisionAppendFaultForFacadeTest()
	t.Cleanup(restore)
	opsClaims := mustStoreOps(t, database)
	tblClaims, _ := opsClaims.LookupTableHost("docs")
	before := tblClaims.ConflictsObserve()
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), command); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("decision-append apply = %v, want unknown outcome", err)
	}
	if after := tblClaims.ConflictsObserve(); after <= before {
		t.Fatalf("unknown publication did not advance conflict clock: before=%d after=%d",
			before, after)
	}
}

func TestReplicatedApplyNormalBatchPublishesNetNoopConflictUnion(t *testing.T) {
	_, database, binding, _ := prepareReplicatedTestRoot(t, "observer-batch-net-noop", false)
	base := requireReplicatedShardStoreBind(t, database, binding, "docs")
	claim, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = claim.Close()
		_ = database.Close()
	})
	if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	secondOpen := testReplicatedApplyCommandValue(base, 0, 1, nil)
	secondOpen.ClientID = replication.ID128{10}
	secondOpen.Kind = replication.CommandSessionOpen
	secondOpen.Batches = nil
	secondOpen.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	secondOpen.Fingerprint = sha256.Sum256([]byte("driver/test-second-session-open"))
	secondOpenBytes, err := replication.AppendCommand(nil, secondOpen)
	if err != nil {
		t.Fatal(err)
	}
	if publication, applyErr := claim.ApplyNormal(
		testReplicatedApplyMeta(3), secondOpenBytes,
	); applyErr != nil || publication.Applied != 3 {
		t.Fatalf("second session open = %+v, %v", publication, applyErr)
	}
	document := []byte(`{"id":"batch-net-noop"}`)
	key := testReplicatedApplyKey(t, database, document)
	put := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: document,
	})
	deleteValue := testReplicatedApplyCommandValue(base, 3, 2, []replication.Mutation{{
		Kind: replication.MutationDelete, Key: key,
	}})
	deleteValue.ClientID = secondOpen.ClientID
	deleteCommand, err := replication.AppendCommand(nil, deleteValue)
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftmodel.NormalApply{
		{Meta: testReplicatedApplyMeta(4), Data: put},
		{Meta: testReplicatedApplyMeta(5), Data: deleteCommand},
	}
	core := mustStoreOps(t, database)
	tblBatch, _ := core.LookupTableHost("docs")
	beforeClock := tblBatch.ConflictsObserve()
	beforeStats := core.CheckpointGroup().Stats()
	witnesses := make([][32]byte, len(entries))
	applied, publication, err := claim.ApplyNormalBatch(entries, witnesses)
	if err != nil || applied != len(entries) || publication.Applied != 5 {
		t.Fatalf("ApplyNormalBatch = %d, %+v, %v", applied, publication, err)
	}
	if witnesses[len(entries)-1] != publication.DataChainDigest {
		t.Fatalf("final batch witness = %x, want %x",
			witnesses[len(entries)-1], publication.DataChainDigest)
	}
	if afterClock := tblBatch.ConflictsObserve(); afterClock <= beforeClock {
		t.Fatalf("net-noop batch conflict clock = before %d after %d",
			beforeClock, afterClock)
	}
	afterStats := core.CheckpointGroup().Stats()
	if afterStats.TransactionHighWater != beforeStats.TransactionHighWater+1 ||
		afterStats.Updates != beforeStats.Updates+1 {
		t.Fatalf("batch group stats = before %+v after %+v", beforeStats, afterStats)
	}
	if _, found, err := tblBatch.Durable().AppendRaw(nil, key); err != nil || found {
		t.Fatalf("net-noop user row = found %v, err %v", found, err)
	}
}

func TestReplicatedApplyNormalBatchClearsWitnessesOnEveryWrapperEarlyReturn(t *testing.T) {
	entries := []raftmodel.NormalApply{{}, {}}
	assertCleared := func(t *testing.T, claim *ReplicatedApply) {
		t.Helper()
		witnesses := [][32]byte{{1}, {2}, {3}}
		applied, publication, err := claim.ApplyNormalBatch(entries, witnesses)
		if err == nil || applied != 0 || publication != (raftmodel.Publication{}) {
			t.Fatalf("early ApplyNormalBatch = %d, %+v, %v", applied, publication, err)
		}
		if witnesses[0] != ([32]byte{}) || witnesses[1] != ([32]byte{}) ||
			witnesses[2] != ([32]byte{3}) {
			t.Fatalf("early witnesses = %x %x %x", witnesses[0], witnesses[1], witnesses[2])
		}
	}

	t.Run("nil", func(t *testing.T) {
		assertCleared(t, (*ReplicatedApply)(nil))
	})
	t.Run("missing-database", func(t *testing.T) {
		assertCleared(t, &ReplicatedApply{})
	})

	core := sqldriver.DatabaseCoreStoreOps(&database{})
	claim := &ReplicatedApply{database: core, machine: new(replicatedstate.Machine)}
	core.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, claim)
	t.Run("locked-check", func(t *testing.T) {
		claim.closed = true
		defer func() { claim.closed = false }()
		assertCleared(t, claim)
	})
	t.Run("claim-mismatch", func(t *testing.T) {
		core.Lock()
		owner := core.GetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim)
		core.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, nil)
		core.Unlock()
		defer func() {
			core.Lock()
			core.SetClusterSlot(sqldriver.ClusterSlotReplicatedApplyClaim, owner)
			core.Unlock()
		}()
		assertCleared(t, claim)
	})
	t.Run("nil-machine", func(t *testing.T) {
		core.Lock()
		machine := claim.machine
		claim.machine = nil
		core.Unlock()
		defer func() {
			core.Lock()
			claim.machine = machine
			core.Unlock()
		}()
		assertCleared(t, claim)
	})
	t.Run("activation-base", func(t *testing.T) {
		claim.activationBasePending[0] = 1
		defer func() { claim.activationBasePending = [sha256.Size]byte{} }()
		assertCleared(t, claim)
	})
}

func TestReplicatedApplyRetainsHiddenIncompleteClose(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "hidden-close")
	claim, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	core := mustStoreOps(t, database)
	hidden := core.ReplicatedApplyTable()
	hiddenFile := core.ReplicatedApplyFile()
	injected := errors.New("injected retryable hidden close")
	failed := false
	core.SetCloseTableHook(func(collection *durable.Table) error {
		if collection == hidden && !failed {
			failed = true
			return injected
		}
		return collection.Close()
	})
	if err := core.Close(); !errors.Is(err, injected) {
		t.Fatalf("first close = %v, want injected retryable error", err)
	}
	if core.Closed() || core.ReplicatedApplyTable() != hidden ||
		core.ReplicatedApplyFile() != hiddenFile {
		t.Fatal("retryable hidden close dropped ownership")
	}
	if _, err := hiddenFile.Stat(); err != nil {
		t.Fatalf("retained hidden descriptor: %v", err)
	}
	core.SetCloseTableHook(nil)
	if err := core.Close(); err != nil {
		t.Fatalf("retry hidden close: %v", err)
	}
	if !core.Closed() || core.ReplicatedApplyTable() != nil ||
		core.ReplicatedApplyFile() != nil {
		t.Fatal("successful hidden close retained ownership")
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyConcurrentClaimRetirement(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "claim-race")
	claim, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	document := []byte(`{"id":"race"}`)
	command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut,
		Key:  testReplicatedApplyKey(t, database, document), Value: document,
	})
	start := make(chan struct{})
	errs := make(chan error, 4)
	var workers sync.WaitGroup
	workers.Add(4)
	go func() {
		defer workers.Done()
		<-start
		_, applyErr := claim.ApplyNormal(testReplicatedApplyMeta(3), command)
		if applyErr != nil && !errors.Is(applyErr, ErrReplicatedApplyClosed) {
			errs <- applyErr
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		session, sessionErr := database.NewSession(context.Background())
		if sessionErr == nil {
			sessionErr = session.Close()
		}
		if sessionErr != nil && !errors.Is(sessionErr, ErrDatabaseClosed) {
			errs <- sessionErr
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		if closeErr := database.Close(); closeErr != nil {
			errs <- closeErr
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		if closeErr := claim.Close(); closeErr != nil {
			errs <- closeErr
		}
	}()
	close(start)
	workers.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent retirement: %v", err)
	}
	_ = claim.Close()
	_ = database.Close()
}

func TestReplicatedApplyProfileDigestGoldenAndBindings(t *testing.T) {
	identity := ReplicatedShardStoreIdentity{
		Binding: ReplicatedShardStoreBinding{
			Distribution: "dist", Shard: "shard", AllocationGeneration: 11,
			MemberID: 19, StoreID: [16]byte{20},
			Authority: ReplicatedAuthorityProfile{
				SchemaGeneration: 17, RoutingVersion: 12, RouteGeneration: 13,
			},
		},
		LogID: [16]byte{21}, UserTable: "docs", UserStorage: "local-storage",
		UserPrimaryKeys: []string{"/id"},
		UserLimits: ReplicatedShardStoreLimits{
			MaxKeyBytes: 123, MaxDocumentBytes: 456,
			MaxBatchDocuments: 7, MaxBatchBytes: 890,
		},
		Sidecars:      canonicalReplicatedShardStoreSidecars(),
		RelationCount: 1, RelationSchemaGeneration: 17,
		Relations: make([]ReplicatedShardRelationIdentity, 1),
	}
	identity.Relations[0] = ReplicatedShardRelationIdentity{
		Relation: 1, Kind: ReplicatedShardRelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
		LocalIndexDigest: sha256.Sum256([]byte("by_email:/email")),
	}
	identity.RelationManifestDigest = replicatedRelationManifestDigest(identity)
	placement := ReplicatedPlacementProfile{
		Format: ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{
			Start: distribution.KeyspacePoint{0x10},
			End:   distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x90}},
		},
	}
	got := replicatedApplyProfileDigest(identity, placement)
	const wantDigest = "9c0c6047eda1fc1595913fe13f53b4712a9b42491015631828933c1f8f5be448"
	if gotHex := hex.EncodeToString(got[:]); gotHex != wantDigest {
		t.Fatalf("profile digest = %s, want %s", gotHex, wantDigest)
	}

	boundMutations := []func(*ReplicatedShardStoreIdentity, *ReplicatedPlacementProfile){
		func(i *ReplicatedShardStoreIdentity, _ *ReplicatedPlacementProfile) { i.Binding.Distribution += "x" },
		func(i *ReplicatedShardStoreIdentity, _ *ReplicatedPlacementProfile) { i.Binding.Shard += "x" },
		func(i *ReplicatedShardStoreIdentity, _ *ReplicatedPlacementProfile) { i.Binding.AllocationGeneration++ },
		func(i *ReplicatedShardStoreIdentity, _ *ReplicatedPlacementProfile) {
			i.RelationSchemaGeneration++
		},
		func(i *ReplicatedShardStoreIdentity, _ *ReplicatedPlacementProfile) {
			i.Relations[0].LocalIndexDigest[0]++
		},
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) { p.Format++ },
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) {
			p.ShardKeys = []string{p.ShardKeys[0] + "x"}
		},
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) { p.TupleVersion++ },
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) { p.MapperVersion++ },
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) { p.Range.Start[7]++ },
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) { p.Range.End.Point[7]++ },
		func(_ *ReplicatedShardStoreIdentity, p *ReplicatedPlacementProfile) { p.Range.End.Max = true },
	}
	for index, mutate := range boundMutations {
		changedIdentity, changedPlacement := identity.Clone(), placement
		mutate(&changedIdentity, &changedPlacement)
		if digest := replicatedApplyProfileDigest(changedIdentity, changedPlacement); digest == got {
			t.Fatalf("bound mutation %d did not change digest", index)
		}
	}
	independentMutations := []func(*ReplicatedShardStoreIdentity){
		func(i *ReplicatedShardStoreIdentity) { i.Binding.Authority.OwnershipEpoch++ },
		func(i *ReplicatedShardStoreIdentity) { i.Binding.Authority.RoutingVersion++ },
		func(i *ReplicatedShardStoreIdentity) { i.Binding.Authority.RouteGeneration++ },
		func(i *ReplicatedShardStoreIdentity) { i.Binding.MemberID++ },
		func(i *ReplicatedShardStoreIdentity) { i.Binding.StoreID[0]++ },
		func(i *ReplicatedShardStoreIdentity) { i.LogID[0]++ },
		func(i *ReplicatedShardStoreIdentity) { i.UserStorage += "x" },
		func(i *ReplicatedShardStoreIdentity) { i.Relations[0].Storage += "x" },
	}
	for index, mutate := range independentMutations {
		changed := identity.Clone()
		mutate(&changed)
		if digest := replicatedApplyProfileDigest(changed, placement); digest != got {
			t.Fatalf("independent identity/fence mutation %d changed digest: %x != %x", index, digest, got)
		}
	}
}

func TestReplicatedApplyIdentityJSONGolden(t *testing.T) {
	var validationDigest [32]byte
	for index := range validationDigest {
		validationDigest[index] = byte(index)
	}
	identity := ReplicatedApplyIdentity{
		Format: ReplicatedApplyFormat, Storage: "storage", CaptureStorage: "capture",
		ValidationProfile: uint8(replicatedstate.ValidationDeterministicMutation),
		ValidationDigest:  validationDigest,
		SystemLimits:      replicatedApplySystemLimits(8),
		CaptureLimits: ReplicatedShardStoreLimits{
			MaxKeyBytes: 8, MaxDocumentBytes: 4096, MaxBatchDocuments: 1, MaxBatchBytes: 4104,
		},
		MaxSessions: 5,
		RetryWindow: 8,
		TxnLimits:   durable.TxnLimits{MaxTables: 6, MaxDocuments: 7, MaxBytes: 8},
		Placement: ReplicatedPlacementProfile{
			Format: ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			Range: distribution.KeyRange{
				Start: distribution.KeyspacePoint{0x10},
				End:   distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x90}},
			},
		},
		Sidecars: canonicalReplicatedApplySidecars(),
	}
	encoded, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"format":0,"storage":"storage","capture_storage":"capture","validation_profile":2,"validation_digest":"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f","system_limits":{"max_key_bytes":49,"max_document_bytes":2048,"max_batch_documents":27,"max_batch_bytes":5151},"capture_limits":{"max_key_bytes":8,"max_document_bytes":4096,"max_batch_documents":1,"max_batch_bytes":4104},"max_sessions":5,"retry_window":8,"txn_max_collections":6,"txn_max_documents":7,"txn_max_bytes":8,"request_ledger_capacity_bytes":0,"request_ledger_cleanup_reserve_bytes":0,"request_ledger_range_start":"0000000000000000000000000000000000000000000000000000000000000000","request_ledger_range_end":"0000000000000000000000000000000000000000000000000000000000000000","request_ledger_range_identity":"0000000000000000000000000000000000000000000000000000000000000000","placement":{"format":0,"shard_keys":["/id"],"tuple_version":1,"mapper_version":1,"range_start":"1000000000000000","range_end":"9000000000000000","range_end_max":false},"sidecars":{"system_recovery_journal_bytes":2097152}}`
	if string(encoded) != want {
		t.Fatalf("identity JSON = %s, want %s", encoded, want)
	}
	metaEncoded, err := json.Marshal(replicatedApplyMetaFromIdentity(identity))
	if err != nil || string(metaEncoded) != want {
		t.Fatalf("catalog meta JSON = %s,%v, want %s", metaEncoded, err, want)
	}
	var decoded ReplicatedApplyIdentity
	if err := json.Unmarshal(encoded, &decoded); err != nil || !decoded.Equal(identity) {
		t.Fatalf("identity round trip = %+v,%v", decoded, err)
	}
	maximum := identity
	maximum.RetryWindow = replicatedstate.MaxSessionRetryWindow
	maximum.SystemLimits = replicatedApplySystemLimits(maximum.RetryWindow)
	maximumEncoded, err := json.Marshal(maximum)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(maximumEncoded, &decoded); err != nil || !decoded.Equal(maximum) {
		t.Fatalf("maximum retry-window round trip = %+v,%v", decoded, err)
	}
	invalidMaximum := bytes.Replace(
		maximumEncoded,
		[]byte(`"max_batch_documents":771`),
		[]byte(`"max_batch_documents":770`),
		1,
	)
	if bytes.Equal(invalidMaximum, maximumEncoded) {
		t.Fatal("maximum retry-window system-limit mutation did not match")
	}
	if err := json.Unmarshal(invalidMaximum, new(ReplicatedApplyIdentity)); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatalf("altered maximum retry-window system limits = %v, want mismatch", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		sidecar json.RawMessage
		remove  bool
	}{
		{name: "missing", remove: true},
		{name: "unknown", sidecar: json.RawMessage(`{"unknown":1,"system_recovery_journal_bytes":16777216}`)},
		{name: "nested_missing", sidecar: json.RawMessage(`{}`)},
		{name: "mismatch", sidecar: json.RawMessage(`{"system_recovery_journal_bytes":197120}`)},
	} {
		t.Run("sidecars_"+test.name, func(t *testing.T) {
			changed := make(map[string]json.RawMessage, len(fields))
			for name, value := range fields {
				changed[name] = bytes.Clone(value)
			}
			if test.remove {
				delete(changed, "sidecars")
			} else {
				changed["sidecars"] = test.sidecar
			}
			raw, err := json.Marshal(changed)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, new(ReplicatedApplyIdentity)); err == nil {
				t.Fatalf("accepted noncanonical apply sidecars: %s", raw)
			}
		})
	}
	for name, raw := range map[string][]byte{
		"format_null": bytes.Replace(
			encoded, []byte(`{"format":0`), []byte(`{"format":null`), 1,
		),
		"placement_format_null": bytes.Replace(
			encoded, []byte(`"placement":{"format":0`),
			[]byte(`"placement":{"format":null`), 1,
		),
	} {
		t.Run(name, func(t *testing.T) {
			if bytes.Equal(raw, encoded) {
				t.Fatal("format-null mutation did not match")
			}
			if err := json.Unmarshal(raw, new(ReplicatedApplyIdentity)); err == nil {
				t.Fatalf("accepted null current-format sentinel: %s", raw)
			}
		})
	}
}

func TestReplicatedApplyCaptureTargetCommitsAndRecoversWithCheckpointGroup(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "capture-checkpoint-reopen")
	options := testReplicatedApplyOptions()
	var err error
	options.TxnLimits.MaxBytes, err = ReplicatedApplyTransactionByteFloor(
		base, options.RetryWindow,
	)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := testReplicatedApplyBootstrap()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	partitioner := replicatedApplyCapturePartitioner(t, base)
	capture, err := claim.BeginRangeSplitCapture(partitioner)
	if err != nil || capture.Head() != 2 {
		t.Fatalf("begin capture head=%d err=%v", capture.Head(), err)
	}
	// Crash/reopen directly after the first header publication. The header is a
	// checkpoint-group-owned transition, so recovery must observe it even when
	// no captured Raft entry has followed it yet.
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	database, err = OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	claim, reopenedIdentity, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), options,
	)
	if err != nil || !reopenedIdentity.Equal(identity) {
		t.Fatalf("header-only reopen identity=%+v err=%v", reopenedIdentity, err)
	}
	capture, err = claim.BeginRangeSplitCapture(partitioner)
	if err != nil || capture.Head() != 2 {
		t.Fatalf("recovered header-only capture head=%d err=%v", capture.Head(), err)
	}
	ancestor, err := capture.Descriptor()
	if err != nil {
		t.Fatal(err)
	}
	document := []byte(`{"id":"capture","value":1}`)
	key := testReplicatedApplyKey(t, database, document)
	command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: document,
	})
	if _, err = claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil || capture.Head() != 3 {
		t.Fatalf("captured apply head=%d err=%v", capture.Head(), err)
	}
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedClaim, reopenedIdentity, err := reopened.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), options,
	)
	if err != nil || !reopenedIdentity.Equal(identity) {
		t.Fatalf("reopen identity=%+v err=%v", reopenedIdentity, err)
	}
	defer reopenedClaim.Close()
	recovered, err := reopenedClaim.BeginRangeSplitCapture(partitioner)
	if err != nil || recovered.Head() != 3 {
		t.Fatalf("recovered capture head=%d err=%v", recovered.Head(), err)
	}
	// The cut and the live capture head are read together at one applied
	// index; a lagging controller descriptor recovers the exact live head.
	sourceCut, head, err := reopenedClaim.RangeSplitSourceCut(&ancestor)
	if err != nil || head != 3 || sourceCut.State().Applied != head {
		t.Fatalf("coherent source cut head=%d err=%v", head, err)
	}
	state := sourceCut.State()
	if err := sourceCut.Close(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*replicatedstate.State){
		func(s *replicatedstate.State) { s.Applied-- },
		func(s *replicatedstate.State) { s.LastEntryDigest[0]++ },
		func(s *replicatedstate.State) { s.Binding.OwnershipEpoch++ },
	} {
		forged := state
		mutate(&forged)
		if _, err := rangeSplitCaptureHeadAtLocked(recovered, forged, ancestor); err == nil {
			t.Fatal("mixed source/capture cut was accepted")
		}
	}
	if sourceCut, head, err = reopenedClaim.RangeSplitSourceCut(nil); err != nil || head != 0 {
		t.Fatalf("source cut without a descriptor head=%d err=%v", head, err)
	}
	if err := sourceCut.Close(); err != nil {
		t.Fatal(err)
	}
	otherPlan := ancestor
	otherPlan.PlanDigest[0]++
	if sourceCut, head, err = reopenedClaim.RangeSplitSourceCut(&otherPlan); err != nil || head != 0 {
		t.Fatalf("source cut for another plan head=%d err=%v", head, err)
	}
	if err := sourceCut.Close(); err != nil {
		t.Fatal(err)
	}
	ancestor.Head.EntryDigest[0]++
	if _, _, err := reopenedClaim.RangeSplitSourceCut(&ancestor); err == nil {
		t.Fatal("forged controller descriptor was accepted with a source cut")
	}
}

func replicatedApplyCapturePartitioner(
	t testing.TB, base ReplicatedShardStoreIdentity,
) *rangesplit.Partitioner {
	t.Helper()
	full := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	manifest, err := distribution.NewManifest(
		distribution.DistributionName(base.Binding.Distribution),
		distribution.RoutingVersion(base.Binding.Authority.RoutingVersion),
		[]distribution.Shard{{
			ID:                   distribution.ShardID(base.Binding.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
			Range:                full, Leaders: []distribution.EndpointID{"source"},
			Epoch: distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch),
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{
				Distribution:         distribution.DistributionName(base.Binding.Distribution),
				Shard:                distribution.ShardID(base.Binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
				Range:                full, BucketBits: distribution.DefaultVirtualBucketBits,
				RoutingVersion: distribution.RoutingVersion(base.Binding.Authority.RoutingVersion),
				OwnershipEpoch: distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch),
			},
			Kind:       autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{{0x80}}, BoundaryCount: 1,
			CandidateBin: 32, BenefitPPM: 1,
		},
		RetainChild:         0,
		NextRoutingVersion:  distribution.RoutingVersion(base.Binding.Authority.RoutingVersion + 1),
		AllocationHighWater: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
		Destinations: []autosplit.Destination{{
			Shard:                "capture-right",
			AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration + 1),
			Leaders:              []distribution.EndpointID{"destination"},
			OwnershipEpoch:       distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch + 1),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(
		plan, base.UserTable, []string{"/id"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	return partitioner
}

func TestReplicatedApplyTransactionByteFloorIsMandatoryAndExact(t *testing.T) {
	_, database, binding, local := prepareReplicatedTestRoot(
		t, "capture-transaction-floor", true,
	)
	defer database.Close()
	core := t2aStoreOps(database)
	core.RLock()
	table := t2aTableHost(core, "docs")
	if table == nil || table.Durable() == nil || table.Meta() == nil {
		core.RUnlock()
		t.Fatal("prepared base table is unavailable")
	}
	base := ReplicatedShardStoreIdentity{
		Format: ReplicatedShardStoreFormat, Binding: binding, LogID: local.LogID,
		UserTable: "docs", UserStorage: table.Meta().Storage,
		UserPrimaryKeys: []string{table.Meta().PrimaryKey},
		UserLimits: ReplicatedShardStoreLimits{
			MaxKeyBytes:       table.Durable().MaxKeyBytes(),
			MaxDocumentBytes:  table.Durable().MaxDocumentBytes(),
			MaxBatchDocuments: replicatedMaxDistinctMutations,
			MaxBatchBytes:     replicatedMaxBatchBytes,
		},
		Sidecars:      canonicalReplicatedShardStoreSidecars(),
		RelationCount: 2, RelationSchemaGeneration: binding.Authority.SchemaGeneration,
		Relations: make([]ReplicatedShardRelationIdentity, 2),
	}
	base.Relations[0] = ReplicatedShardRelationIdentity{
		Relation: 1, Kind: ReplicatedShardRelationJSON,
		Table: base.UserTable, Storage: base.UserStorage, Limits: base.UserLimits,
		LocalIndexDigest: replicatedLocalIndexDigest(table.Meta().Indexes),
	}
	base.Relations[1] = ReplicatedShardRelationIdentity{
		Relation: 2, Kind: ReplicatedShardRelationGlobalIndex,
		Table: "email_index", Storage: base.UserStorage, Limits: base.UserLimits,
		IndexID: 91, Incarnation: 7, LocatorCount: 1, Unique: true,
		KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}
	core.RUnlock()
	base.RelationManifestDigest = replicatedRelationManifestDigest(base)
	if err := validateReplicatedShardStoreIdentity(base); err != nil {
		t.Fatalf("synthetic retained identity: %v", err)
	}
	options := testReplicatedApplyOptions()
	floor, err := ReplicatedApplyTransactionByteFloor(base, options.RetryWindow)
	if err != nil {
		t.Fatal(err)
	}
	captureLimits, err := replicatedCaptureLimits()
	if err != nil {
		t.Fatal(err)
	}
	systemLimits := replicatedApplyTransactionSystemLimits(base, options.RetryWindow, false, options.TxnLimits.MaxDocuments)
	want := int64(systemLimits.MaxBatchBytes) +
		int64(captureLimits.MaxBatchBytes)
	for ordinal := 0; ordinal < int(base.RelationCount); ordinal++ {
		want = min(
			int64(replication.MaxCommandBytes)+
				int64(systemLimits.MaxBatchBytes)+
				int64(captureLimits.MaxBatchBytes),
			want+int64(base.Relations[ordinal].Limits.MaxBatchBytes),
		)
	}
	if floor != want || floor > 64<<20 {
		t.Fatalf("transaction floor=%d want=%d and at most 64 MiB", floor, want)
	}
	exact := options
	exact.TxnLimits.MaxBytes = floor
	if err := validateReplicatedApplyOptions(base, exact); err != nil {
		t.Fatalf("exact transaction floor rejected: %v", err)
	}
	oneShort := exact
	oneShort.TxnLimits.MaxBytes--
	if err := validateReplicatedApplyOptions(base, oneShort); !errors.Is(
		err, ErrReplicatedApplyMismatch,
	) {
		t.Fatalf("one-byte-short transaction floor = %v", err)
	}
}

func TestReplicatedApplyPlacementOptionsFailClosed(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "placement-options")
	defer database.Close()
	valid := testReplicatedApplyOptions()
	if err := validateReplicatedApplyOptions(base, valid); err != nil {
		t.Fatalf("valid placement options: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*ReplicatedPlacementProfile)
	}{
		{"zero", func(p *ReplicatedPlacementProfile) { *p = ReplicatedPlacementProfile{} }},
		{"format", func(p *ReplicatedPlacementProfile) { p.Format++ }},
		{"shard key", func(p *ReplicatedPlacementProfile) { p.ShardKeys = []string{p.ShardKeys[0] + "x"} }},
		{"tuple version", func(p *ReplicatedPlacementProfile) { p.TupleVersion++ }},
		{"mapper version", func(p *ReplicatedPlacementProfile) { p.MapperVersion++ }},
		{"empty range", func(p *ReplicatedPlacementProfile) {
			p.Range.End.Max = false
			p.Range.End.Point = p.Range.Start
		}},
		{"noncanonical max", func(p *ReplicatedPlacementProfile) { p.Range.End.Point[7] = 1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := valid
			test.mutate(&options.Placement)
			if err := validateReplicatedApplyOptions(base, options); !errors.Is(err, ErrReplicatedApplyMismatch) {
				t.Fatalf("placement options error = %v", err)
			}
		})
	}
}
