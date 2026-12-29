package clusterdriver

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/pkg/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestReplicatedBatchCeilingFitsConditionalJournal(t *testing.T) {
	if ReplicatedShardStoreFormat != 0 || ReplicatedApplyFormat != 0 ||
		ReplicatedPlacementProfileFormat != 0 {
		t.Fatalf(
			"current replicated formats = shard %d, apply %d, placement %d; want zero sentinels",
			ReplicatedShardStoreFormat, ReplicatedApplyFormat,
			ReplicatedPlacementProfileFormat,
		)
	}
	required := storeio.RecoveryBatchRecordPaddedSizeForPayload(
		storeio.RecoveryJournalMinSectorSize,
		replicatedMaxDistinctMutations,
		replicatedMaxBatchBytes+storeio.RecoveryConditionalHeaderSize,
	)
	if required <= 0 || uint64(required) != ReplicatedUserRecoveryJournalBytes ||
		uint64(required) > storeio.RecoveryJournalMaxCapacityBytes {
		t.Fatalf(
			"replicated batch ceiling record = %d, journal clamp = %d",
			required, storeio.RecoveryJournalMaxCapacityBytes,
		)
	}
	if got := canonicalReplicatedShardStoreSidecars(); got != (ReplicatedShardStoreSidecarProfile{
		UserRecoveryJournalBytes: 16846336,
		TransactionMarkerBytes:   262144,
	}) {
		t.Fatalf("canonical base sidecars = %+v", got)
	}
	markerPadded, ok := storeio.TxnDecisionRecordPaddedSize(2)
	if !ok {
		t.Fatal("current marker grammar rejected two participants")
	}
	if markerPadded > int(ReplicatedTransactionMarkerBytes) ||
		int(ReplicatedTransactionMarkerBytes)/markerPadded != 512 {
		t.Fatalf(
			"two-participant decision = %d padded bytes, marker profile = %d; want 512-decision window",
			markerPadded, ReplicatedTransactionMarkerBytes,
		)
	}
	systemLimits := replicatedApplySystemLimits(replicatedstate.MaxSessionRetryWindow)
	systemRequired := storeio.RecoveryBatchRecordPaddedSizeForPayload(
		storeio.RecoveryJournalMinSectorSize,
		systemLimits.MaxBatchDocuments,
		systemLimits.MaxBatchBytes+storeio.RecoveryConditionalHeaderSize,
	)
	if systemRequired > int(ReplicatedSystemRecoveryJournalBytes) ||
		ReplicatedSystemRecoveryJournalBytes != 2<<20 {
		t.Fatalf(
			"system conditional record = %d, system profile = %d",
			systemRequired, ReplicatedSystemRecoveryJournalBytes,
		)
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes:       replicatedMaxKeyBytes,
		MaxDocumentBytes:  replicatedMaxDocumentBytes,
		MaxBatchDocuments: replicatedMaxDistinctMutations,
		MaxBatchBytes:     replicatedMaxBatchBytes,
	}
	if err := validateReplicatedShardStoreLimits(limits); err != nil {
		t.Fatalf("replicated batch ceiling: %v", err)
	}
	limits.MaxBatchBytes++
	if err := validateReplicatedShardStoreLimits(limits); !errors.Is(err, ErrReplicatedShardStoreProfile) {
		t.Fatalf("replicated batch ceiling + 1 = %v, want profile error", err)
	}
}

func rejectReplicatedStrictAllocationUnsupported(
	t testing.TB,
	database *Database,
	identity ReplicatedShardStoreIdentity,
	err error,
) {
	t.Helper()
	if !errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		return
	}
	ops, hasOps := database.StoreOps()
	if database == nil || !hasOps {
		t.Fatalf("strict-allocation refusal lost the database owner: %v", err)
	}
	core := ops
	core.RLock()
	table, _ := core.LookupTableHost("docs")
	invalid := !identity.IsZero() ||
		core.Catalog().HasReplicatedShardStore() || core.CatalogWritePending() ||
		table == nil || table.Meta().Materialized ||
		table.Meta().SealedRecoveryJournalBytes != 0 ||
		table.Durable() != nil || table.File() != nil ||
		core.TxnLog().Options() != (durable.TxnLogOptions{})
	dataDir := core.DataDir()
	core.RUnlock()
	entries, readErr := os.ReadDir(dataDir)
	_, markerErr := os.Stat(filepath.Join(dataDir, "txn.vtm"))
	if invalid || readErr != nil || len(entries) != 0 || !os.IsNotExist(markerErr) {
		t.Fatalf(
			"strict-allocation refusal retained publication state: identity=%+v invalid=%t entries=%v read=%v marker=%v",
			identity, invalid, entries, readErr, markerErr,
		)
	}
	t.Fatalf("portable replicated sidecars unexpectedly required strict allocation: %v", err)
}

func requireReplicatedShardStoreBind(
	t testing.TB,
	database *Database,
	binding ReplicatedShardStoreBinding,
	userTable string,
) ReplicatedShardStoreIdentity {
	t.Helper()
	identity, err := database.BindReplicatedShardStore(binding, userTable)
	if userTable == "docs" {
		rejectReplicatedStrictAllocationUnsupported(t, database, identity, err)
	} else if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		t.Fatalf("strict-allocation helper only supports the canonical docs fixture: %v", err)
	}
	if err != nil {
		t.Fatalf("BindReplicatedShardStore: %v", err)
	}
	return identity
}

func TestReplicatedShardStorePortableSealedBind(t *testing.T) {
	_, database, binding, _ := prepareReplicatedTestRoot(t, "sealed-portable", false)
	defer database.Close()
	identity, err := database.BindReplicatedShardStore(binding, "docs")
	if err != nil {
		t.Fatalf("portable sealed bind: %v", err)
	}
	if identity.Sidecars != canonicalReplicatedShardStoreSidecars() {
		t.Fatalf("sealed sidecars = %+v", identity.Sidecars)
	}
	core := mustStoreOps(t, database)
	core.RLock()
	defer core.RUnlock()
	table, _ := core.LookupTableHost("docs")
	if table.Durable() == nil || !table.DurableOptions().PortableSealedCapacity || !core.TxnLog().Options().PortableCapacity {
		t.Fatal("RF3 bind did not select portable journals and transaction marker")
	}
}

func TestReplicatedSidecarProfilesStrictCurrentGrammar(t *testing.T) {
	base := canonicalReplicatedShardStoreSidecars()
	baseRaw, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	const wantBase = `{"user_recovery_journal_bytes":16846336,"transaction_marker_bytes":262144}`
	if string(baseRaw) != wantBase {
		t.Fatalf("base sidecar JSON = %s, want %s", baseRaw, wantBase)
	}
	var baseRoundTrip ReplicatedShardStoreSidecarProfile
	if err := json.Unmarshal(baseRaw, &baseRoundTrip); err != nil || baseRoundTrip != base {
		t.Fatalf("base sidecar round trip = %+v, %v", baseRoundTrip, err)
	}
	baseCases := map[string]string{
		"missing_user":   `{"transaction_marker_bytes":262144}`,
		"missing_marker": `{"user_recovery_journal_bytes":16846336}`,
		"unknown":        `{"unknown":1,"user_recovery_journal_bytes":16846336,"transaction_marker_bytes":262144}`,
		"duplicate":      `{"user_recovery_journal_bytes":16846336,"user_recovery_journal_bytes":16846336,"transaction_marker_bytes":262144}`,
		"wrong_user":     `{"user_recovery_journal_bytes":16845824,"transaction_marker_bytes":262144}`,
		"wrong_marker":   `{"user_recovery_journal_bytes":16846336,"transaction_marker_bytes":512}`,
		"null":           `null`,
		"non_object":     `[]`,
	}
	for name, raw := range baseCases {
		t.Run("base_"+name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(raw), new(ReplicatedShardStoreSidecarProfile)); err == nil {
				t.Fatalf("accepted noncanonical base sidecars: %s", raw)
			}
		})
	}
	if _, err := json.Marshal(ReplicatedShardStoreSidecarProfile{}); err == nil {
		t.Fatal("marshaled zero base sidecar profile")
	}

	apply := canonicalReplicatedApplySidecars()
	applyRaw, err := json.Marshal(apply)
	if err != nil {
		t.Fatal(err)
	}
	const wantApply = `{"system_recovery_journal_bytes":2097152}`
	if string(applyRaw) != wantApply {
		t.Fatalf("apply sidecar JSON = %s, want %s", applyRaw, wantApply)
	}
	var applyRoundTrip ReplicatedApplySidecarProfile
	if err := json.Unmarshal(applyRaw, &applyRoundTrip); err != nil || applyRoundTrip != apply {
		t.Fatalf("apply sidecar round trip = %+v, %v", applyRoundTrip, err)
	}
	applyCases := map[string]string{
		"missing":    `{}`,
		"unknown":    `{"unknown":1,"system_recovery_journal_bytes":2097152}`,
		"duplicate":  `{"system_recovery_journal_bytes":2097152,"system_recovery_journal_bytes":2097152}`,
		"wrong":      `{"system_recovery_journal_bytes":197120}`,
		"null":       `null`,
		"non_object": `[]`,
	}
	for name, raw := range applyCases {
		t.Run("apply_"+name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(raw), new(ReplicatedApplySidecarProfile)); err == nil {
				t.Fatalf("accepted noncanonical apply sidecars: %s", raw)
			}
		})
	}
	if _, err := json.Marshal(ReplicatedApplySidecarProfile{}); err == nil {
		t.Fatal("marshaled zero apply sidecar profile")
	}
}

func testReplicatedBinding(seed byte) ReplicatedShardStoreBinding {
	id := func(offset byte) [16]byte {
		var value [16]byte
		value[0] = seed + offset
		value[15] = seed ^ offset ^ 0xa5
		return value
	}
	return ReplicatedShardStoreBinding{
		ClusterID: id(1), ClusterIncarnation: id(2),
		TopologyRecoveryEpoch: 3,
		Distribution:          "accounts",
		Shard:                 "shard-7",
		AllocationGeneration:  5,
		ShardIncarnation:      id(3),
		GroupID:               id(4),
		MemberID:              9,
		StoreID:               id(5),
		Authority: ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 11,
			ProtectionEpoch:        13,
			OwnershipEpoch:         17,
			SchemaGeneration:       19,
			RoutingVersion:         23,
			RouteGeneration:        29,
		},
	}
}

func prepareReplicatedTestRoot(
	t testing.TB,
	name string,
	materialize bool,
) (string, *Database, ReplicatedShardStoreBinding, ShardStoreIdentity) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".vdb")
	binding := testReplicatedBinding(31)
	database, err := InitializeShardStore(path, ShardStoreBinding{
		Distribution:         distribution.DistributionName(binding.Distribution),
		Shard:                distribution.ShardID(binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(binding.AllocationGeneration),
	})
	if err != nil {
		t.Fatalf("InitializeShardStore: %v", err)
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if err := testRuntimeExec(session, `CREATE TABLE docs (PRIMARY KEY (id))`, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if materialize {
		if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"probe"}`)}); err != nil {
			t.Fatalf("materialize INSERT: %v", err)
		}
		if err := testRuntimeExec(session, `DELETE FROM docs WHERE id = ?`, []any{"probe"}); err != nil {
			t.Fatalf("materialize DELETE: %v", err)
		}
	}
	if err := session.Close(); err != nil {
		t.Fatalf("close preparation session: %v", err)
	}
	local, err := database.ShardStoreIdentity()
	if err != nil {
		t.Fatalf("ShardStoreIdentity: %v", err)
	}
	// Fault hooks compare directory identities with the opened catalog's
	// canonical path (macOS temporary directories may have a /var alias).
	return mustStoreOps(t, database).Path(), database, binding, local
}

func TestReplicatedShardStoreBindOpenIdentityAndDirectFence(t *testing.T) {
	path, database, binding, local := prepareReplicatedTestRoot(t, "bound", false)
	identity := requireReplicatedShardStoreBind(t, database, binding, "docs")
	if identity.Format != ReplicatedShardStoreFormat || identity.LogID != local.LogID ||
		identity.Binding != binding || identity.UserTable != "docs" ||
		len(identity.UserStorage) != storageIdentityBytes*2 || len(identity.UserPrimaryKeys) != 1 || identity.UserPrimaryKeys[0] != "/id" ||
		identity.Sidecars != canonicalReplicatedShardStoreSidecars() {
		t.Fatalf("bound identity = %+v, local = %+v", identity, local)
	}
	core := mustStoreOps(t, database)
	core.RLock()
	boundTable, _ := core.LookupTableHost("docs")
	if boundTable == nil || !boundTable.MetaOps().IsColumnar() && !boundTable.Meta().Materialized ||
		boundTable.Meta().Storage != identity.UserStorage ||
		boundTable.Meta().SealedRecoveryJournalBytes != ReplicatedUserRecoveryJournalBytes ||
		boundTable.Durable() == nil ||
		boundTable.Durable().SealedRecoveryJournalBytes() != ReplicatedUserRecoveryJournalBytes ||
		core.TxnLog().Options() != (durable.TxnLogOptions{
			Capacity: ReplicatedTransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
		}) {
		core.RUnlock()
		t.Fatalf("bound storage did not retain exact sealed sidecar profile")
	}
	core.RUnlock()
	if retried, err := database.BindReplicatedShardStore(binding, "docs"); err != nil || !retried.Equal(identity) {
		t.Fatalf("exact bind retry = %+v, %v; want %+v", retried, err, identity)
	}
	if got, err := database.RequireReplicatedShardStore(identity); err != nil || !got.Equal(identity) {
		t.Fatalf("RequireReplicatedShardStore = %+v, %v", got, err)
	}
	if _, err := database.ShardStoreIdentity(); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("legacy ShardStoreIdentity = %v, want direct fence", err)
	}
	if _, err := database.RequireShardStore(local.Binding()); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("legacy RequireShardStore = %v, want direct fence", err)
	}
	if _, err := database.ClaimShardStoreServing(local.Binding(), ShardStoreFence{
		OwnershipEpoch: 1, RoutingVersion: 1,
	}); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("legacy ClaimShardStoreServing = %v, want direct fence", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close bound root: %v", err)
	}

	if _, err := sqldriver.Open(path); !errors.Is(err, ErrShardStoreIdentityMismatch) {
		t.Fatalf("generic Open = %v, want shard identity mismatch", err)
	}
	if _, err := OpenShardStore(path, local.Binding()); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("OpenShardStore = %v, want direct fence", err)
	}
	if _, err := InitializeShardStore(path, local.Binding()); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("InitializeShardStore retry = %v, want direct fence", err)
	}

	mismatches := []struct {
		name   string
		mutate func(*ReplicatedShardStoreIdentity)
		want   error
	}{
		{"sql_log_id", func(i *ReplicatedShardStoreIdentity) { i.LogID[0] ^= 0x40 }, ErrReplicatedShardStoreIdentityMismatch},
		{"wal_store_id", func(i *ReplicatedShardStoreIdentity) { i.Binding.StoreID[0] ^= 0x40 }, ErrReplicatedShardStoreIdentityMismatch},
		{"authority", func(i *ReplicatedShardStoreIdentity) { i.Binding.Authority.RouteGeneration++ }, ErrReplicatedShardStoreIdentityMismatch},
		{"storage", func(i *ReplicatedShardStoreIdentity) {
			if i.UserStorage[0] == '0' {
				i.UserStorage = "1" + i.UserStorage[1:]
			} else {
				i.UserStorage = "0" + i.UserStorage[1:]
			}
			i.Relations[0].Storage = i.UserStorage
			i.RelationManifestDigest = replicatedRelationManifestDigest(*i)
		}, ErrReplicatedShardStoreIdentityMismatch},
		{"primary", func(i *ReplicatedShardStoreIdentity) { i.UserPrimaryKeys = []string{"/other"} }, ErrReplicatedShardStoreIdentityMismatch},
		{"limits", func(i *ReplicatedShardStoreIdentity) {
			i.UserLimits.MaxBatchBytes--
			i.Relations[0].Limits = i.UserLimits
			i.RelationManifestDigest = replicatedRelationManifestDigest(*i)
		}, ErrReplicatedShardStoreIdentityMismatch},
		{"user_journal", func(i *ReplicatedShardStoreIdentity) { i.Sidecars.UserRecoveryJournalBytes-- }, ErrReplicatedShardStoreProfile},
		{"transaction_marker", func(i *ReplicatedShardStoreIdentity) { i.Sidecars.TransactionMarkerBytes++ }, ErrReplicatedShardStoreProfile},
	}
	for _, test := range mismatches {
		t.Run("mismatch_"+test.name, func(t *testing.T) {
			expected := identity.Clone()
			test.mutate(&expected)
			if _, err := OpenReplicatedShardStore(path, expected); !errors.Is(err, test.want) {
				t.Fatalf("OpenReplicatedShardStore = %v, want %v", err, test.want)
			}
		})
	}

	reopened, err := OpenReplicatedShardStore(path, identity)
	if err != nil {
		t.Fatalf("OpenReplicatedShardStore exact: %v", err)
	}
	// Model a trusted replicated apply below the SQL surface, then prove reopen
	// validates the frozen profile without incorrectly requiring the table to
	// remain empty forever.
	if _, err := testTableDurable(mustStoreOps(t, reopened), "docs").Put(
		[]byte("applied"), []byte(`{"id":"applied"}`),
	); err != nil {
		t.Fatalf("trusted test apply: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close after trusted test apply: %v", err)
	}
	reopened, err = OpenReplicatedShardStore(path, identity)
	if err != nil {
		t.Fatalf("reopen replicated root with rows: %v", err)
	}
	defer reopened.Close()
	session, err := reopened.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession replicated: %v", err)
	}
	defer session.Close()

	selectRows, err := session.Prepare(context.Background(), `SELECT COUNT(*) FROM docs`)
	if err != nil {
		t.Fatalf("prepare replicated read: %v", err)
	}
	cursor, err := selectRows.Query(context.Background(), nil)
	if err != nil {
		t.Fatalf("replicated read: %v", err)
	}
	if !cursor.Next() {
		t.Fatal("replicated read returned no row")
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if err := selectRows.Close(); err != nil {
		t.Fatal(err)
	}

	writes := []struct {
		name string
		sql  string
		args []any
	}{
		{"insert", `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"a"}`)}},
		{"update", `UPDATE docs SET "$doc" = ? WHERE id = ?`, []any{[]byte(`{"id":"a"}`), "a"}},
		{"delete", `DELETE FROM docs WHERE id = ?`, []any{"a"}},
		{"create_table", `CREATE TABLE other (PRIMARY KEY (id))`, nil},
		{"drop_table", `DROP TABLE docs`, nil},
		{"truncate", `TRUNCATE docs`, nil},
		{"create_index", `CREATE INDEX by_id ON docs (id)`, nil},
		{"drop_index", `DROP INDEX IF EXISTS by_id ON docs`, nil},
		{"create_view", `CREATE VIEW selected AS SELECT id FROM docs`, nil},
		{"drop_view", `DROP VIEW IF EXISTS selected`, nil},
	}
	for _, write := range writes {
		t.Run("fence_"+write.name, func(t *testing.T) {
			if err := testRuntimeExec(session, write.sql, write.args); !errors.Is(err, ErrDirectWriteFenced) {
				t.Fatalf("%s = %v, want direct fence", write.sql, err)
			}
		})
	}
	returning, err := session.Prepare(context.Background(), `INSERT INTO docs VALUES (?) RETURNING id`)
	if err != nil {
		t.Fatalf("prepare RETURNING: %v", err)
	}
	if _, err := returning.Query(context.Background(), []any{[]byte(`{"id":"returning"}`)}); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("INSERT RETURNING = %v, want direct fence", err)
	}
	_ = returning.Close()
	// EXPLAIN accepts query expressions only; mutations cannot enter its
	// recursive ANALYZE path. The allowed control below proves that recursive
	// read execution remains available in replicated mode.
	analyze, err := session.Prepare(context.Background(),
		`EXPLAIN ANALYZE SELECT id FROM docs`)
	if err != nil {
		t.Fatalf("prepare EXPLAIN ANALYZE read: %v", err)
	}
	analyzeRows, err := analyze.Query(context.Background(), nil)
	if err != nil {
		t.Fatalf("EXPLAIN ANALYZE read: %v", err)
	}
	if !analyzeRows.Next() {
		t.Fatal("EXPLAIN ANALYZE read returned no plan row")
	}
	_ = analyzeRows.Close()
	_ = analyze.Close()
	explain, err := session.Prepare(context.Background(), `EXPLAIN SELECT id FROM docs`)
	if err != nil {
		t.Fatalf("prepare plain EXPLAIN read: %v", err)
	}
	explainRows, err := explain.Query(context.Background(), nil)
	if err != nil {
		t.Fatalf("plain EXPLAIN read: %v", err)
	}
	if !explainRows.Next() {
		t.Fatal("plain EXPLAIN read returned no plan row")
	}
	_ = explainRows.Close()
	_ = explain.Close()

	if err := session.Begin(context.Background(), sqldriver.TxOptions{}); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("read-write Begin = %v, want direct fence", err)
	}
	if err := session.Begin(context.Background(), sqldriver.TxOptions{ReadOnly: true}); err != nil {
		t.Fatalf("read-only Begin: %v", err)
	}
	if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"tx"}`)}); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("read-only transaction mutation = %v, want direct fence", err)
	}
	if err := session.Rollback(context.Background()); err != nil {
		t.Fatalf("rollback read-only transaction: %v", err)
	}
	for _, isolation := range []struct {
		name  string
		level sqldriver.IsolationLevel
	}{
		{"read_committed", sqldriver.IsolationReadCommitted},
		{"repeatable_read", sqldriver.IsolationRepeatableRead},
		{"snapshot", sqldriver.IsolationSnapshot},
		{"serializable", sqldriver.IsolationSerializable},
	} {
		t.Run("typed_read_only_"+isolation.name, func(t *testing.T) {
			if err := session.Begin(context.Background(), sqldriver.TxOptions{
				ReadOnly: true, Isolation: isolation.level,
			}); err != nil {
				t.Fatalf("Begin: %v", err)
			}
			read, err := session.Prepare(context.Background(), `SELECT COUNT(*) FROM docs`)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := read.Query(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				t.Fatal("read-only transaction returned no row")
			}
			_ = rows.Close()
			_ = read.Close()
			if err := session.Commit(context.Background()); err != nil {
				t.Fatalf("clean Commit: %v", err)
			}
		})
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}

	// database/sql and its prepared-statement/transaction adapters retain the
	// same typed fence; the runtime checks above are not a privileged path.
	sqlDB := stdsql.OpenDB(sqldriver.DatabaseConnector(reopened.Core()))
	if _, err := sqlDB.ExecContext(context.Background(),
		`INSERT INTO docs VALUES (?)`, []byte(`{"id":"database-sql"}`),
	); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("database/sql Exec = %v, want direct fence", err)
	}
	preparedSQL, err := sqlDB.PrepareContext(context.Background(),
		`INSERT INTO docs VALUES (?)`)
	if err != nil {
		t.Fatalf("database/sql Prepare: %v", err)
	}
	if _, err := preparedSQL.ExecContext(context.Background(), []byte(`{"id":"prepared"}`)); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("database/sql prepared Exec = %v, want direct fence", err)
	}
	_ = preparedSQL.Close()
	if _, err := sqlDB.BeginTx(context.Background(), nil); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("database/sql read-write Begin = %v, want direct fence", err)
	}
	readOnly, err := sqlDB.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("database/sql read-only Begin: %v", err)
	}
	var count int64
	if err := readOnly.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatalf("database/sql read-only SELECT: %v", err)
	}
	if count != 1 {
		t.Fatalf("database/sql read-only count = %d, want 1", count)
	}
	if err := readOnly.Commit(); err != nil {
		t.Fatalf("database/sql read-only Commit: %v", err)
	}
	for _, isolation := range []struct {
		name  string
		level stdsql.IsolationLevel
	}{
		{"read_committed", stdsql.LevelReadCommitted},
		{"repeatable_read", stdsql.LevelRepeatableRead},
		{"serializable", stdsql.LevelSerializable},
	} {
		t.Run("database_sql_read_only_"+isolation.name, func(t *testing.T) {
			tx, err := sqlDB.BeginTx(context.Background(), &stdsql.TxOptions{
				ReadOnly: true, Isolation: isolation.level,
			})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			var got int64
			if err := tx.QueryRowContext(context.Background(),
				`SELECT COUNT(*) FROM docs`).Scan(&got); err != nil {
				t.Fatalf("SELECT: %v", err)
			}
			if got != 1 {
				t.Fatalf("count = %d, want 1", got)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("clean Commit: %v", err)
			}
		})
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBindReplicatedShardStorePublicationOutcomes(t *testing.T) {
	t.Run("definite", func(t *testing.T) {
		_, db, binding, _ := prepareReplicatedTestRoot(t, "definite", false)
		defer db.Close()
		core := mustStoreOps(t, db)
		core.RLock()
		priorTable, _ := core.LookupTableHost("docs")
		priorStorage := priorTable.Meta().Storage
		priorMarkerOptions := core.TxnLog().Options()
		priorEntries, readErr := os.ReadDir(core.DataDir())
		core.RUnlock()
		if readErr != nil {
			t.Fatal(readErr)
		}
		injected := errors.New("definite bind publication failure")
		identity, err := db.bindReplicatedShardStore(binding, "docs", func(*database) (bool, error) {
			return false, injected
		})
		rejectReplicatedStrictAllocationUnsupported(t, db, identity, err)
		if !errors.Is(err, injected) || !identity.IsZero() {
			t.Fatalf("definite bind = %+v, %v", identity, err)
		}
		if _, err := db.ReplicatedShardStoreIdentity(); !errors.Is(err, ErrReplicatedShardStoreUnbound) {
			t.Fatalf("identity after definite failure = %v", err)
		}
		core.RLock()
		afterTable, _ := core.LookupTableHost("docs")
		afterMarkerOptions := core.TxnLog().Options()
		published := catalogGetReplicatedShardStore(core.Catalog())
		core.RUnlock()
		afterEntries, readErr := os.ReadDir(core.DataDir())
		if readErr != nil {
			t.Fatal(readErr)
		}
		if afterMarkerOptions != priorMarkerOptions || published != nil ||
			afterTable.Meta() != priorTable.Meta() || afterTable.Meta().Storage != priorStorage ||
			afterTable.Meta().Materialized || afterTable.Durable() != nil || afterTable.File() != nil ||
			len(afterEntries) != len(priorEntries) {
			t.Fatalf(
				"definite rollback retained state: options=%+v want=%+v published=%+v table=%+v entries=%d want=%d",
				afterMarkerOptions, priorMarkerOptions, published, afterTable,
				len(afterEntries), len(priorEntries),
			)
		}
		session, err := db.NewSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"still-local"}`)}); err != nil {
			t.Fatalf("local write after definite failure: %v", err)
		}
	})

	t.Run("unknown_hook_same_process_exact_retry", func(t *testing.T) {
		_, db, binding, _ := prepareReplicatedTestRoot(t, "unknown-hook", false)
		defer db.Close()
		identity, err := db.bindReplicatedShardStore(binding, "docs", func(*database) (bool, error) {
			return false, durable.ErrCommitOutcomeUnknown
		})
		rejectReplicatedStrictAllocationUnsupported(t, db, identity, err)
		if !errors.Is(err, durable.ErrCommitOutcomeUnknown) || identity.IsZero() {
			t.Fatalf("unknown hook bind = %+v, %v", identity, err)
		}
		markerPath := filepath.Join(mustStoreOps(t, db).DataDir(), "txn.vtm")
		if _, statErr := os.Stat(markerPath); !os.IsNotExist(statErr) {
			t.Fatalf("unknown catalog outcome minted transaction marker: %v", statErr)
		}
		retried, err := db.BindReplicatedShardStore(binding, "docs")
		if err != nil || !retried.Equal(identity) {
			t.Fatalf("unknown hook exact retry = %+v, %v; want %+v", retried, err, identity)
		}
		markerInfo, err := os.Stat(markerPath)
		if err != nil {
			t.Fatalf("exact retry did not mint sealed transaction marker: %v", err)
		}
		wantMarkerSize := int64(2*storeio.TxnMarkerHeaderSize) +
			int64(ReplicatedTransactionMarkerBytes)
		if markerInfo.Size() != wantMarkerSize ||
			mustStoreOps(t, db).TxnLog().Options() != (durable.TxnLogOptions{
				Capacity: ReplicatedTransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
			}) {
			t.Fatalf(
				"exact retry marker = size %d options %+v; want size %d sealed profile",
				markerInfo.Size(), mustStoreOps(t, db).TxnLog().Options(), wantMarkerSize,
			)
		}
	})

	t.Run("rename_then_directory_fence_unknown", func(t *testing.T) {
		path, database, binding, local := prepareReplicatedTestRoot(t, "unknown", false)
		injected := errors.New("directory fence failure")
		core := mustStoreOps(t, database)
		markerPath := filepath.Join(core.DataDir(), "txn.vtm")
		requireMarkerAbsent := func(label string) {
			t.Helper()
			if _, statErr := os.Lstat(markerPath); !os.IsNotExist(statErr) {
				t.Fatalf("%s changed absent transaction marker: %v", label, statErr)
			}
		}
		catalogParent := filepath.Clean(filepath.Dir(path))
		core.SetDirectorySync(func(candidate string) error {
			if filepath.Clean(candidate) == catalogParent {
				return injected
			}
			return sqldriver.SyncDirectory(candidate)
		})
		identity, err := database.BindReplicatedShardStore(binding, "docs")
		rejectReplicatedStrictAllocationUnsupported(t, database, identity, err)
		if !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, injected) ||
			identity.IsZero() {
			t.Fatalf("unknown bind = %+v, %v", identity, err)
		}
		core.SetDirectorySync(nil)
		if err := database.Close(); err != nil {
			t.Fatalf("close unknown-outcome root: %v", err)
		}
		requireMarkerAbsent("interrupted bind")
		if ordinary, err := OpenReplicatedShardStore(path, identity); ordinary != nil || err == nil {
			if ordinary != nil {
				_ = ordinary.Close()
			}
			t.Fatalf("ordinary exact open with absent marker = %v, %v; want fail closed", ordinary, err)
		}
		requireMarkerAbsent("ordinary exact open")
		wrongLogID := local.LogID
		wrongLogID[0] ^= 0x80
		if wrong, _, err := OpenReplicatedShardStoreForSettlement(
			path, binding, wrongLogID, "docs",
		); wrong != nil || !errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
			if wrong != nil {
				_ = wrong.Close()
			}
			t.Fatalf("settlement with wrong retained LogID = %v", err)
		}
		requireMarkerAbsent("wrong-LogID settlement")
		if wrong, _, err := OpenReplicatedShardStoreForSettlement(
			path, binding, local.LogID, "other",
		); wrong != nil || !errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
			if wrong != nil {
				_ = wrong.Close()
			}
			t.Fatalf("settlement with wrong intended table = %v", err)
		}
		requireMarkerAbsent("wrong-table settlement")
		wrongBinding := binding
		wrongBinding.Authority.SchemaGeneration++
		if wrong, _, err := OpenReplicatedShardStoreForSettlement(
			path, wrongBinding, local.LogID, "docs",
		); wrong != nil || !errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
			if wrong != nil {
				_ = wrong.Close()
			}
			t.Fatalf("settlement with wrong WAL binding = %v", err)
		}
		requireMarkerAbsent("wrong-binding settlement")
		recoveryCalls := 0
		if wrong, err := sqldriver.OpenWithPolicySpec(path, func(string) error {
			recoveryCalls++
			return errors.New("recovery must not run")
		}, sqldriver.OpenPolicy{
			Mode:                        sqldriver.ShardStoreOpenReplicatedSettlement,
			ExpectedReplicated:          ReplicatedShardStoreIdentity{Binding: wrongBinding},
			ExpectedReplicatedLogID:     local.LogID,
			ExpectedReplicatedUserTable: "docs",
		}); wrong != nil || !errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
			if wrong != nil {
				_ = wrong.Close()
			}
			t.Fatalf("private wrong-binding settlement = %v", err)
		}
		if recoveryCalls != 0 {
			t.Fatalf("wrong settlement identity reached %d recovery fence(s)", recoveryCalls)
		}
		requireMarkerAbsent("private wrong-binding settlement")
		reopened, settled, err := OpenReplicatedShardStoreForSettlement(
			path, binding, local.LogID, "docs",
		)
		if err != nil {
			t.Fatalf("settlement reopen without full return identity: %v", err)
		}
		if !settled.Equal(identity) {
			t.Fatalf("settled identity = %+v, want proposed %+v", settled, identity)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBindReplicatedShardStoreRejectsLivePreexistingMarker(t *testing.T) {
	_, db, binding, _ := prepareReplicatedTestRoot(t, "preexisting-marker", false)
	defer db.Close()
	core := mustStoreOps(t, db)
	priorTable, _ := core.LookupTableHost("docs")
	priorStorage := priorTable.Meta().Storage
	priorOptions := core.TxnLog().Options()
	if err := core.TxnLog().EnsureMinted(); err != nil {
		t.Fatalf("mint ordinary marker fixture: %v", err)
	}
	persistCalls := 0
	identity, err := db.bindReplicatedShardStore(
		binding, "docs", func(*database) (bool, error) {
			persistCalls++
			return true, nil
		},
	)
	if !identity.IsZero() ||
		!errors.Is(err, ErrReplicatedShardStoreProfile) ||
		!errors.Is(err, durable.ErrTransactionLogRecoveryRequired) {
		t.Fatalf("bind with live ordinary marker = %+v, %v", identity, err)
	}
	afterLiveTable, _ := core.LookupTableHost("docs")
	if persistCalls != 0 || core.Catalog().HasReplicatedShardStore() ||
		afterLiveTable.Meta() != priorTable.Meta() || priorTable.Meta().Storage != priorStorage ||
		priorTable.Meta().Materialized || priorTable.Durable() != nil || priorTable.File() != nil ||
		core.TxnLog().Options() != priorOptions {
		t.Fatalf(
			"live-marker refusal mutated state: persist=%d catalog=%+v table=%+v options=%+v",
			persistCalls, catalogGetReplicatedShardStore(core.Catalog()), priorTable, core.TxnLog().Options(),
		)
	}
	if _, statErr := os.Stat(filepath.Join(core.DataDir(), "txn.vtm")); statErr != nil {
		t.Fatalf("live-marker refusal removed marker: %v", statErr)
	}
}

func TestBindReplicatedShardStoreMarkerMintResidueSettlesExactly(t *testing.T) {
	path, database, binding, local := prepareReplicatedTestRoot(t, "marker-mint-residue", false)
	core := mustStoreOps(t, database)
	storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{
		Phase: storeio.TxnMarkerFaultCreateParentDirSync,
	})
	t.Cleanup(func() {
		storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
	})

	identity, err := database.BindReplicatedShardStore(binding, "docs")
	if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		if storeio.TxnMarkerCreateFaulted() {
			t.Fatal("marker-create fault fired before unsupported sealed user storage rolled back")
		}
		rejectReplicatedStrictAllocationUnsupported(t, database, identity, err)
	}
	if identity.IsZero() || !errors.Is(err, syscall.EIO) ||
		!storeio.TxnMarkerCreateFaulted() {
		t.Fatalf("post-catalog marker mint fault = %+v, %v; fired=%t",
			identity, err, storeio.TxnMarkerCreateFaulted())
	}
	markerPath := filepath.Join(core.DataDir(), "txn.vtm")
	markerInfo, statErr := os.Stat(markerPath)
	if statErr != nil {
		t.Fatalf("valid marker mint residue is absent: %v", statErr)
	}
	wantMarkerSize := int64(2*storeio.TxnMarkerHeaderSize) +
		int64(ReplicatedTransactionMarkerBytes)
	core.RLock()
	published := catalogGetReplicatedShardStore(core.Catalog())
	table, _ := core.LookupTableHost("docs")
	publishedExactly := published != nil && published.Equal(identity) &&
		table != nil && table.Meta().Materialized &&
		table.Meta().Storage == identity.UserStorage &&
		table.Meta().SealedRecoveryJournalBytes == ReplicatedUserRecoveryJournalBytes &&
		table.Durable() != nil &&
		table.Durable().SealedRecoveryJournalBytes() == ReplicatedUserRecoveryJournalBytes &&
		core.TxnLog().Options() == (durable.TxnLogOptions{
			Capacity: ReplicatedTransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
		})
	core.RUnlock()
	if !publishedExactly || markerInfo.Size() != wantMarkerSize {
		t.Fatalf(
			"marker mint failure did not retain the exact published recovery identity: published=%+v size=%d want=%d",
			published, markerInfo.Size(), wantMarkerSize,
		)
	}

	storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
	if closeErr := database.Close(); closeErr != nil {
		t.Fatalf("close after marker mint residue: %v", closeErr)
	}
	settled, settledIdentity, err := OpenReplicatedShardStoreForSettlement(
		path, binding, local.LogID, "docs",
	)
	if err != nil || !settledIdentity.Equal(identity) {
		if settled != nil {
			_ = settled.Close()
		}
		t.Fatalf("settle valid marker mint residue = %+v, %v; want %+v",
			settledIdentity, err, identity)
	}
	settledCore := mustStoreOps(t, settled)
	if settledCore.TxnLog().Options() != (durable.TxnLogOptions{
		Capacity: ReplicatedTransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}) {
		t.Fatalf("settled marker options = %+v", settledCore.TxnLog().Options())
	}
	settledInfo, err := os.Stat(markerPath)
	if err != nil || settledInfo.Size() != wantMarkerSize {
		t.Fatalf("settled marker = %v, size %d; want %d",
			err, func() int64 {
				if settledInfo == nil {
					return -1
				}
				return settledInfo.Size()
			}(), wantMarkerSize)
	}
	if err := settled.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenReplicatedShardStore(path, identity)
	if err != nil {
		t.Fatalf("exact open after marker residue settlement: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}
