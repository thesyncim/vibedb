package clusterdriver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/pkg/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestReplicatedShardStoreSettlementMarkerMintFaultRetry(t *testing.T) {
	tests := []struct {
		name         string
		phase        storeio.TxnMarkerFaultPhase
		wantErr      error
		validResidue bool
	}{
		{
			name: "header_write_unusable_residue", phase: storeio.TxnMarkerFaultCreateHeaderWrite,
			wantErr: storeio.ErrFaultInjected,
		},
		{
			name: "parent_directory_sync_valid_residue", phase: storeio.TxnMarkerFaultCreateParentDirSync,
			wantErr: syscall.EIO, validResidue: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path, db, binding, local := prepareReplicatedTestRoot(t, "settlement-mint-"+test.name, false)
			identity, err := db.bindReplicatedShardStore(
				binding, "docs", func(core *database) (bool, error) {
					published, persistErr := sqldriver.DatabaseCoreStoreOps(core).PersistCatalogLocked()
					if persistErr != nil {
						return published, persistErr
					}
					return published, durable.ErrCommitOutcomeUnknown
				},
			)
			rejectReplicatedStrictAllocationUnsupported(t, db, identity, err)
			if identity.IsZero() ||
				!errors.Is(err, durable.ErrCommitOutcomeUnknown) {
				t.Fatalf("published unminted bind = %+v, %v", identity, err)
			}
			markerPath := filepath.Join(mustStoreOps(t, db).DataDir(), "txn.vtm")
			if _, statErr := os.Lstat(markerPath); !os.IsNotExist(statErr) {
				t.Fatalf("published unminted bind marker = %v, want absent", statErr)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close published unminted bind: %v", err)
			}

			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{Phase: test.phase})
			t.Cleanup(func() {
				storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			})
			failed, failedIdentity, err := OpenReplicatedShardStoreForSettlement(
				path, binding, local.LogID, "docs",
			)
			if failed != nil {
				_ = failed.Close()
			}
			if errors.Is(err, storeio.ErrStrictAllocationUnsupported) &&
				!storeio.TxnMarkerCreateFaulted() {
				t.Skipf("sealed transaction marker requires strict allocation support: %v", err)
			}
			if failed != nil || !failedIdentity.IsZero() ||
				!errors.Is(err, test.wantErr) ||
				errors.Is(err, durable.ErrCommitOutcomeUnknown) ||
				!storeio.TxnMarkerCreateFaulted() {
				t.Fatalf(
					"faulted exact settlement = %v, %+v, %v; faulted=%t",
					failed, failedIdentity, err, storeio.TxnMarkerCreateFaulted(),
				)
			}

			inspection, decisions, inspectErr := storeio.InspectTxnMarker(markerPath)
			if test.validResidue {
				if inspectErr != nil || inspection == nil || decisions == nil ||
					inspection.Header().Capacity != ReplicatedTransactionMarkerBytes ||
					!inspection.Header().SealedCapacity || decisions.MaxTxnID() != 0 {
					t.Fatalf(
						"valid settlement mint residue = %v, %+v, %v",
						inspection, decisions, inspectErr,
					)
				}
			} else if !errors.Is(inspectErr, storeio.ErrTxnMarkerNoValidHeader) {
				t.Fatalf("early settlement mint residue = %v, want no valid header", inspectErr)
			}
			if inspection != nil {
				if err := inspection.Close(); err != nil {
					t.Fatalf("close settlement mint residue inspection: %v", err)
				}
			}

			storeio.ProgramTxnMarkerCreateFault(storeio.TxnMarkerFaultPlan{})
			settled, settledIdentity, err := OpenReplicatedShardStoreForSettlement(
				path, binding, local.LogID, "docs",
			)
			if err != nil || !settledIdentity.Equal(identity) {
				if settled != nil {
					_ = settled.Close()
				}
				t.Fatalf("exact settlement retry = %+v, %v; want %+v", settledIdentity, err, identity)
			}
			markerInfo, err := os.Stat(markerPath)
			wantMarkerSize := int64(2*storeio.TxnMarkerHeaderSize) +
				int64(ReplicatedTransactionMarkerBytes)
			markerOptions := mustStoreOps(t, settled).TxnLog().Options()
			if err != nil || markerInfo.Size() != wantMarkerSize ||
				markerOptions != (durable.TxnLogOptions{
					Capacity: ReplicatedTransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
				}) {
				_ = settled.Close()
				t.Fatalf(
					"retried settlement marker = %v, size %d, options %+v; want size %d sealed profile",
					err, func() int64 {
						if markerInfo == nil {
							return -1
						}
						return markerInfo.Size()
					}(), markerOptions, wantMarkerSize,
				)
			}
			if err := settled.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenReplicatedShardStore(path, identity)
			if err != nil {
				t.Fatalf("ordinary exact open after settlement retry: %v", err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReplicatedShardStoreProfileAndBindConnectExclusion(t *testing.T) {
	t.Run("mismatched_schema_preflight_has_no_materialization_side_effect", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "schema.vdb")
		binding := testReplicatedBinding(41)
		database, err := InitializeShardStore(path, ShardStoreBinding{
			Distribution:         distribution.DistributionName(binding.Distribution),
			Shard:                distribution.ShardID(binding.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(binding.AllocationGeneration),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		session, _ := database.NewSession(context.Background())
		if err := testRuntimeExec(session, `CREATE TABLE docs (id STRING PRIMARY KEY)`, nil); err != nil {
			t.Fatal(err)
		}
		_ = session.Close()
		if testTableDurable(mustStoreOps(t, database), "docs") != nil {
			t.Fatal("test table unexpectedly materialized")
		}
		// A declaration is supported, but its compiled and retained profiles
		// must agree before any durable materialization.
		tbl, _ := mustStoreOps(t, database).LookupTableHost("docs")
		tbl.SetSchema(nil)
		if _, err := database.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
			t.Fatalf("schemaful bind = %v", err)
		}
		if testTableDurable(mustStoreOps(t, database), "docs") != nil {
			t.Fatal("rejected bind materialized schemaful table")
		}
	})

	t.Run("nonempty", func(t *testing.T) {
		_, database, binding, _ := prepareReplicatedTestRoot(t, "nonempty", false)
		defer database.Close()
		session, _ := database.NewSession(context.Background())
		if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"occupied"}`)}); err != nil {
			t.Fatal(err)
		}
		_ = session.Close()
		if _, err := database.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
			t.Fatalf("nonempty bind = %v", err)
		}
	})

	t.Run("materialized_empty", func(t *testing.T) {
		_, database, binding, _ := prepareReplicatedTestRoot(t, "materialized-empty", true)
		defer database.Close()
		tblCol := testTableDurable(mustStoreOps(t, database), "docs")
		if tblCol == nil || tblCol.Len() != 0 {
			t.Fatal("fixture is not an empty materialized table")
		}
		if _, err := database.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
			t.Fatalf("empty materialized bind = %v, want profile error", err)
		}
	})

	for _, test := range []struct {
		name  string
		setup func(*testing.T, *Session)
	}{
		{"multiple_tables", func(t *testing.T, session *Session) {
			if err := testRuntimeExec(session, `CREATE TABLE other (PRIMARY KEY (id))`, nil); err != nil {
				t.Fatal(err)
			}
		}},
		{"view", func(t *testing.T, session *Session) {
			if err := testRuntimeExec(session, `CREATE VIEW selected AS SELECT id FROM docs`, nil); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, database, binding, _ := prepareReplicatedTestRoot(t, test.name, false)
			defer database.Close()
			session, err := database.NewSession(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			test.setup(t, session)
			if err := session.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := database.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
				t.Fatalf("bind with %s = %v, want profile error", test.name, err)
			}
		})
	}

	t.Run("prior_local_serving_fence", func(t *testing.T) {
		_, database, binding, local := prepareReplicatedTestRoot(t, "served", false)
		defer database.Close()
		claim, err := database.ClaimShardStoreServing(local.Binding(), ShardStoreFence{
			OwnershipEpoch: 1, RoutingVersion: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := claim.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := database.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreBusy) {
			t.Fatalf("bind after local serving = %v, want Busy", err)
		}
	})

	t.Run("connect_race", func(t *testing.T) {
		_, database, binding, _ := prepareReplicatedTestRoot(t, "race", false)
		defer database.Close()
		type bindResult struct {
			identity ReplicatedShardStoreIdentity
			err      error
		}
		connectResult := make(chan struct {
			session *Session
			err     error
		}, 1)
		bindResults := make(chan bindResult, 1)
		database.ConnectorHost().Lock()
		go func() {
			session, err := database.NewSession(context.Background())
			connectResult <- struct {
				session *Session
				err     error
			}{session, err}
		}()
		go func() {
			identity, err := database.BindReplicatedShardStore(binding, "docs")
			bindResults <- bindResult{identity, err}
		}()
		database.ConnectorHost().Unlock()
		connected := <-connectResult
		bound := <-bindResults
		if connected.err != nil {
			t.Fatalf("racing Connect: %v", connected.err)
		}
		unsupported := errors.Is(bound.err, storeio.ErrStrictAllocationUnsupported)
		if bound.err == nil {
			if !connected.session.ConnHost().IsDirectWritesFenced() {
				t.Fatal("bind-first connection did not inherit direct-write fence")
			}
			if err := testRuntimeExec(connected.session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"race"}`)}); !errors.Is(err, ErrDirectWriteFenced) {
				t.Fatalf("bind-first racing session write = %v", err)
			}
		} else if !unsupported {
			if !errors.Is(bound.err, ErrReplicatedShardStoreBusy) {
				t.Fatalf("session-first bind = %v, want Busy", bound.err)
			}
			if connected.session.ConnHost().IsDirectWritesFenced() {
				t.Fatal("session-first connection unexpectedly fenced before bind")
			}
		}
		if err := connected.session.Close(); err != nil {
			t.Fatal(err)
		}
		if unsupported {
			t.Skipf("sealed replicated sidecars require strict allocation support: %v", bound.err)
		}
		if bound.err != nil {
			_ = requireReplicatedShardStoreBind(t, database, binding, "docs")
		}
	})
}

func TestReplicatedShardStoreStrictIdentityDecode(t *testing.T) {
	identity := ReplicatedShardStoreIdentity{
		Format:    ReplicatedShardStoreFormat,
		Binding:   testReplicatedBinding(77),
		LogID:     [16]byte{0xab, 1},
		UserTable: "docs", UserStorage: strings.Repeat("a", storageIdentityBytes*2),
		UserPrimaryKeys: []string{"/id"},
		UserLimits: ReplicatedShardStoreLimits{
			MaxKeyBytes: replicatedMaxKeyBytes, MaxDocumentBytes: replicatedMaxDocumentBytes,
			MaxBatchDocuments: replicatedMaxDistinctMutations, MaxBatchBytes: replicatedMaxBatchBytes,
		},
		Sidecars: canonicalReplicatedShardStoreSidecars(), RelationCount: 1,
		Relations: make([]ReplicatedShardRelationIdentity, 1),
	}
	identity.RelationSchemaGeneration = identity.Binding.Authority.SchemaGeneration
	identity.Relations[0] = ReplicatedShardRelationIdentity{
		Relation: 1, Kind: ReplicatedShardRelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
	}
	identity.RelationManifestDigest = replicatedRelationManifestDigest(identity)
	raw, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	for _, extension := range [][]byte{
		[]byte(`"relation_schema_generation"`),
		[]byte(`"relation_manifest_digest"`),
		[]byte(`"relations"`),
	} {
		if !bytes.Contains(raw, extension) {
			t.Fatalf("singleton identity omitted relation field %s: %s", extension, raw)
		}
	}
	var decoded ReplicatedShardStoreIdentity
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("valid decode: %v", err)
	}
	if !decoded.Equal(identity) {
		t.Fatalf("singleton relation model changed on decode: %+v", decoded)
	}
	if cap(decoded.Relations) != len(decoded.Relations) {
		t.Fatalf("decoded relation capacity = %d, want exact %d", cap(decoded.Relations), len(decoded.Relations))
	}
	cloned := decoded.Clone()
	if cap(cloned.Relations) != len(cloned.Relations) {
		t.Fatalf("cloned relation capacity = %d, want exact %d", cap(cloned.Relations), len(cloned.Relations))
	}
	cloned.Relations[0].Table = "mutated"
	if decoded.Relations[0].Table != identity.Relations[0].Table {
		t.Fatal("identity clone retained caller-owned relation storage")
	}
	if reencoded, err := json.Marshal(decoded); err != nil || !bytes.Equal(reencoded, raw) {
		t.Fatalf("singleton canonical re-encode = %s, %v; want %s", reencoded, err, raw)
	}
	direct, err := identity.MarshalJSON()
	if err != nil || !bytes.Equal(direct, raw) {
		t.Fatalf("direct canonical image = %s, %v; want %s", direct, err, raw)
	}
	if digest := fmt.Sprintf("%x", sha256.Sum256(direct)); digest !=
		"2a1bb5d2873801895fce17dd249abf30c8face7c7423acdad0b82fe3fa009685" {
		t.Fatalf("singleton identity golden digest = %s", digest)
	}
	ownedInput := bytes.Clone(direct)
	var owned ReplicatedShardStoreIdentity
	if err := owned.UnmarshalJSON(ownedInput); err != nil {
		t.Fatalf("direct owned decode: %v", err)
	}
	for index := range ownedInput {
		ownedInput[index] = 'x'
	}
	if !owned.Equal(identity) {
		t.Fatal("decoded identity retained caller-owned catalog bytes")
	}

	var encoded []byte
	var codecErr error
	encodeAllocs := testing.AllocsPerRun(100, func() {
		encoded, codecErr = identity.MarshalJSON()
	})
	if codecErr != nil {
		t.Fatalf("allocation encode: %v", codecErr)
	}
	runtime.KeepAlive(encoded)
	var allocationDecoded ReplicatedShardStoreIdentity
	decodeAllocs := testing.AllocsPerRun(100, func() {
		allocationDecoded = ReplicatedShardStoreIdentity{}
		codecErr = allocationDecoded.UnmarshalJSON(direct)
	})
	if codecErr != nil || !allocationDecoded.Equal(identity) {
		t.Fatalf("allocation decode = %+v, %v", allocationDecoded, codecErr)
	}
	if encodeAllocs > 12 || decodeAllocs > 24 {
		t.Fatalf(
			"singleton identity codec allocations = encode %.1f, decode %.1f",
			encodeAllocs, decodeAllocs,
		)
	}
	var identityFields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &identityFields); err != nil {
		t.Fatal(err)
	}
	delete(identityFields, "sidecars")
	missingSidecars, err := json.Marshal(identityFields)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"unknown":         append([]byte(`{"unknown":1,`), raw[1:]...),
		"duplicate":       []byte(strings.Replace(string(raw), `"format":0`, `"format":0,"format":0`, 1)),
		"missing":         []byte(strings.Replace(string(raw), `"format":0,`, ``, 1)),
		"null_format":     []byte(strings.Replace(string(raw), `"format":0`, `"format":null`, 1)),
		"null":            []byte(`null`),
		"uppercase_hex":   []byte(strings.Replace(string(raw), `"log_id":"ab`, `"log_id":"AB`, 1)),
		"binding_unknown": []byte(strings.Replace(string(raw), `"binding":{`, `"binding":{"unknown":1,`, 1)),
		"authority_duplicate": []byte(strings.Replace(string(raw),
			`"authority":{"active_policy_generation":11`,
			`"authority":{"active_policy_generation":11,"active_policy_generation":11`, 1)),
		"limits_unknown":   []byte(strings.Replace(string(raw), `"user_limits":{`, `"user_limits":{"unknown":1,`, 1)),
		"sidecars_unknown": []byte(strings.Replace(string(raw), `"sidecars":{`, `"sidecars":{"unknown":1,`, 1)),
		"sidecars_missing_member": []byte(strings.Replace(
			string(raw), `"transaction_marker_bytes":262144`, `"unused":262144`, 1,
		)),
		"sidecars_wrong_user_journal": []byte(strings.Replace(
			string(raw), `"user_recovery_journal_bytes":16846336`,
			`"user_recovery_journal_bytes":16845824`, 1,
		)),
		"sidecars_missing": missingSidecars,
		"trailing":         append(bytes.Clone(raw), []byte(` {}`)...),
		"truncated":        bytes.Clone(raw[:len(raw)-1]),
	}
	oversizedBindingText := `"` + strings.Repeat(`\u0061`, maxReplicatedBindingJSONBytes) + `"`
	cases["oversized_binding"] = []byte(strings.Replace(
		string(raw), `"distribution":"accounts"`,
		`"distribution":`+oversizedBindingText, 1,
	))
	relationRaw, err := identity.Relations[0].MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	relationStart := bytes.Index(raw, relationRaw)
	if relationStart < 0 {
		t.Fatalf("canonical relation missing from identity: %s", raw)
	}
	relationEnd := relationStart + len(relationRaw)
	// The relations member is last in the canonical image, so removing its sole
	// element produces an exact, syntactically valid empty-array fixture.
	cases["empty_relations"] = append(
		bytes.Clone(raw[:relationStart]), raw[relationEnd:]...,
	)
	oversizedTable := `"` + strings.Repeat(`\u0061`, maxReplicatedRelationJSONBytes) + `"`
	oversizedRelation := bytes.Replace(
		relationRaw, []byte(`"table":"docs"`), []byte(`"table":`+oversizedTable), 1,
	)
	if len(oversizedRelation) <= maxReplicatedRelationJSONBytes {
		t.Fatal("oversized relation fixture stayed within its byte bound")
	}
	cases["oversized_relation"] = append(
		append(bytes.Clone(raw[:relationStart]), oversizedRelation...), raw[relationEnd:]...,
	)
	repeatedRelations := make([][]byte, replication.MaxRelationsPerBundle+1)
	for index := range repeatedRelations {
		repeatedRelations[index] = relationRaw
	}
	cases["too_many_relations"] = append(
		append(bytes.Clone(raw[:relationStart]), bytes.Join(repeatedRelations, []byte{','})...),
		raw[relationEnd:]...,
	)
	for name, image := range cases {
		t.Run(name, func(t *testing.T) {
			var decoded ReplicatedShardStoreIdentity
			err := decoded.UnmarshalJSON(image)
			if err == nil {
				t.Fatalf("accepted noncanonical image: %s", image)
			}
			if name == "oversized_relation" &&
				!strings.Contains(err.Error(), "relation exceeds its byte bound") {
				t.Fatalf("oversized relation error = %v", err)
			}
			if name == "oversized_binding" &&
				!strings.Contains(err.Error(), "binding exceeds its byte bound") {
				t.Fatalf("oversized binding error = %v", err)
			}
		})
	}
	if err := decoded.UnmarshalJSON(bytes.Repeat(
		[]byte{' '}, maxReplicatedStoreJSONBytes+1,
	)); err == nil || !strings.Contains(err.Error(), "identity exceeds its byte bound") {
		t.Fatalf("oversized identity error = %v", err)
	}
	reserved := identity.Binding
	reserved.MemberID = ^uint64(0)
	if err := validateReplicatedShardStoreBinding(reserved); err == nil {
		t.Fatal("accepted reserved local-message member id")
	}
}

func TestReplicatedShardRelationManifestCanonicalRoundTripAndRejection(t *testing.T) {
	identity := ReplicatedShardStoreIdentity{
		Format: ReplicatedShardStoreFormat, Binding: testReplicatedBinding(78),
		LogID: [16]byte{0xac, 1}, UserTable: "docs",
		UserStorage: strings.Repeat("a", storageIdentityBytes*2), UserPrimaryKeys: []string{"/id"},
		UserLimits: ReplicatedShardStoreLimits{
			MaxKeyBytes: replicatedMaxKeyBytes, MaxDocumentBytes: replicatedMaxDocumentBytes,
			MaxBatchDocuments: replicatedMaxDistinctMutations, MaxBatchBytes: replicatedMaxBatchBytes,
		},
		Sidecars: canonicalReplicatedShardStoreSidecars(), RelationCount: 2,
		Relations: make([]ReplicatedShardRelationIdentity, 2),
	}
	identity.RelationSchemaGeneration = identity.Binding.Authority.SchemaGeneration
	identity.Relations[0] = ReplicatedShardRelationIdentity{
		Relation: 1, Kind: ReplicatedShardRelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
		LocalIndexDigest: sha256.Sum256([]byte("by_email:/email")),
	}
	identity.Relations[1] = ReplicatedShardRelationIdentity{
		Relation: 2, Kind: ReplicatedShardRelationGlobalIndex,
		Table: "email_claims", Storage: strings.Repeat("b", storageIdentityBytes*2),
		Limits: identity.UserLimits, IndexID: 41, Incarnation: 7,
		LocatorCount: 1, Unique: true,
		KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}
	identity.RelationManifestDigest = replicatedRelationManifestDigest(identity)
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		t.Fatal(err)
	}
	logicalManifest := replicatedRelationApplyManifestDigest(identity)
	otherReplica := identity.Clone()
	otherReplica.UserStorage = strings.Repeat("c", storageIdentityBytes*2)
	otherReplica.Relations[0].Storage = otherReplica.UserStorage
	otherReplica.Relations[1].Storage = strings.Repeat("d", storageIdentityBytes*2)
	otherReplica.RelationManifestDigest = replicatedRelationManifestDigest(otherReplica)
	if otherReplica.RelationManifestDigest == identity.RelationManifestDigest ||
		replicatedRelationApplyManifestDigest(otherReplica) != logicalManifest {
		t.Fatal("replica-local storage identity leaked into the portable apply manifest")
	}
	placement := testReplicatedApplyOptions().Placement
	if replicatedApplyProfileDigest(identity, placement) !=
		replicatedApplyProfileDigest(otherReplica, placement) ||
		replicatedGlobalIndexValidationDigest(
			identity, identity.Relations[1], logicalManifest,
		) != replicatedGlobalIndexValidationDigest(
			otherReplica, otherReplica.Relations[1], logicalManifest,
		) {
		t.Fatal("replica-local storage identity changed a replicated validation contract")
	}
	otherSchema := identity.Clone()
	otherSchema.Relations[1].IndexID++
	otherSchema.RelationManifestDigest = replicatedRelationManifestDigest(otherSchema)
	if replicatedRelationApplyManifestDigest(otherSchema) == logicalManifest {
		t.Fatal("logical global-index identity was omitted from the portable apply manifest")
	}
	raw, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ReplicatedShardStoreIdentity
	if err := json.Unmarshal(raw, &decoded); err != nil || !decoded.Equal(identity) {
		t.Fatalf("round trip = %+v, %v", decoded, err)
	}
	if reencoded, err := json.Marshal(decoded); err != nil || !bytes.Equal(reencoded, raw) {
		t.Fatalf("canonical re-encode differs: %s, %v", reencoded, err)
	}

	for _, test := range []struct {
		name   string
		mutate func(*ReplicatedShardStoreIdentity)
	}{
		{"reordered", func(i *ReplicatedShardStoreIdentity) {
			i.Relations[0], i.Relations[1] = i.Relations[1], i.Relations[0]
		}},
		{"duplicate", func(i *ReplicatedShardStoreIdentity) {
			i.Relations[1].Table = i.Relations[0].Table
		}},
		{"sparse", func(i *ReplicatedShardStoreIdentity) { i.Relations[1].Relation = 3 }},
		{"schema_generation", func(i *ReplicatedShardStoreIdentity) {
			i.RelationSchemaGeneration++
		}},
		{"digest", func(i *ReplicatedShardStoreIdentity) { i.RelationManifestDigest[0] ^= 1 }},
		{"count_mismatch", func(i *ReplicatedShardStoreIdentity) {
			i.Relations = append(i.Relations, ReplicatedShardRelationIdentity{Relation: 3})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := identity.Clone()
			test.mutate(&candidate)
			if err := validateReplicatedShardStoreIdentity(candidate); err == nil {
				t.Fatal("accepted malformed relation manifest")
			}
		})
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	delete(fields, "relation_manifest_digest")
	partial, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(partial, new(ReplicatedShardStoreIdentity)); err == nil {
		t.Fatal("accepted partial relation-manifest extension")
	}
}

func TestReplicatedShardStoreIdentityMarshalRejectsOversizedRelationCountWithoutPanic(t *testing.T) {
	identity := ReplicatedShardStoreIdentity{
		Format:    ReplicatedShardStoreFormat,
		Binding:   testReplicatedBinding(79),
		LogID:     [16]byte{0xad, 1},
		UserTable: "docs", UserStorage: strings.Repeat("a", storageIdentityBytes*2),
		UserPrimaryKeys: []string{"/id"},
		UserLimits: ReplicatedShardStoreLimits{
			MaxKeyBytes: replicatedMaxKeyBytes, MaxDocumentBytes: replicatedMaxDocumentBytes,
			MaxBatchDocuments: replicatedMaxDistinctMutations, MaxBatchBytes: replicatedMaxBatchBytes,
		},
		Sidecars:      canonicalReplicatedShardStoreSidecars(),
		RelationCount: replication.MaxRelationsPerBundle + 1,
	}
	deferred := func() (raw []byte, err error, recovered any) {
		defer func() { recovered = recover() }()
		raw, err = json.Marshal(identity)
		return raw, err, nil
	}
	raw, err, recovered := deferred()
	if recovered != nil || err == nil || raw != nil {
		t.Fatalf("oversized relation marshal = %q, %v, panic=%v", raw, err, recovered)
	}
}

func TestBindReplicatedShardStoreBundleRejectsOverlongRelationBeforeMutation(t *testing.T) {
	_, database, binding, _ := prepareReplicatedTestRoot(t, "bundle-long-name", false)
	defer database.Close()
	name := strings.Repeat("g", replication.MaxIdentityBytes+1)
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(
		session, fmt.Sprintf("CREATE TABLE %s (PRIMARY KEY (key))", name), nil,
	); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	core := mustStoreOps(t, database)
	core.RLock()
	beforeOptions := core.TxnLog().Options()
	baseBefore := testTableDurable(core, "docs")
	globalBefore := testTableDurable(core, name)
	core.RUnlock()
	if baseBefore != nil || globalBefore != nil {
		t.Fatal("fixture relations were materialized before bundle bind")
	}
	_, err = database.BindReplicatedShardStoreBundle(
		binding, "docs", []ReplicatedGlobalIndexRelation{{
			Relation: 2, Table: name, IndexID: 41, Incarnation: 7,
			LocatorCount: 1, Unique: true,
			KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    distribution.DefaultVirtualBucketBits,
		}},
	)
	if !errors.Is(err, ErrReplicatedShardStoreProfile) {
		t.Fatalf("overlong bundle relation bind = %v", err)
	}
	core.RLock()
	defer core.RUnlock()
	if core.Catalog().HasReplicatedShardStore() ||
		testTableDurable(core, "docs") != baseBefore ||
		testTableDurable(core, name) != globalBefore ||
		core.TxnLog().Options() != beforeOptions {
		t.Fatal("rejected overlong relation changed catalog, storage, or transaction-log profile")
	}
}

func TestReplicatedCatalogStrictRootAndProfileDecode(t *testing.T) {
	mutations := []struct {
		name string
		edit func(string) string
		want error
	}{
		{"unknown_root", func(raw string) string { return `{"unknown":1,` + raw[1:] }, nil},
		{"duplicate_root", func(raw string) string {
			return strings.Replace(raw, `"version":0`, `"version":0,
  "version": 0`, 1)
		}, nil},
		{"null_version", func(raw string) string {
			return strings.Replace(raw, `"version":0`, `"version":null`, 1)
		}, nil},
		{"profile_primary", func(raw string) string {
			return strings.Replace(raw, `"user_primary_keys":["/id"]`, `"user_primary_keys":["/other"]`, 1)
		}, ErrReplicatedShardStoreProfile},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			path, database, binding, _ := prepareReplicatedTestRoot(t, mutation.name, false)
			identity := requireReplicatedShardStoreBind(t, database, binding, "docs")
			if err := database.Close(); err != nil {
				t.Fatal(err)
			}
			raw, exists, err := readCatalogFile(path)
			if err != nil || !exists {
				t.Fatalf("read catalog: exists=%t err=%v", exists, err)
			}
			changed := mutation.edit(string(raw))
			if changed == string(raw) {
				t.Fatal("catalog mutation pattern did not match")
			}
			if err := os.WriteFile(path, wrapCatalogEnvelope([]byte(changed)), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err = OpenReplicatedShardStore(path, identity)
			if err == nil {
				t.Fatal("corrupt catalog opened")
			}
			if mutation.want != nil && !errors.Is(err, mutation.want) {
				t.Fatalf("corrupt catalog = %v, want %v", err, mutation.want)
			}
		})
	}
}

func TestPrimaryOnlySQLTableHasSchemaFreeDurableProfile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema-free.vdb")
	database, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, `CREATE TABLE docs (PRIMARY KEY (id))`, nil); err != nil {
		t.Fatal(err)
	}
	if table, _ := mustStoreOps(t, WrapDatabase(database)).LookupTableHost("docs"); table == nil || table.Schema() != nil || table.Meta().Schema != nil {
		t.Fatalf("primary-only table durable schema = %+v", table)
	}
	for _, document := range []string{`{"value":1}`, `{"id":null}`, `{"id":{}}`} {
		if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(document)}); err == nil {
			t.Fatalf("primary-only table accepted invalid key document %s", document)
		}
	}
	if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"valid","extra":true}`)}); err != nil {
		t.Fatalf("schema-free primary table rejected flexible document: %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if table, _ := mustStoreOps(t, WrapDatabase(reopened)).LookupTableHost("docs"); table.Schema() != nil || table.Durable().HasSchema() {
		t.Fatal("schema-free primary table reopened with a durable schema")
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedDirtyCommitDefense(t *testing.T) {
	_, database, _, _ := prepareReplicatedTestRoot(t, "dirty-commit", true)
	defer database.Close()
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := session.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, `INSERT INTO docs VALUES (?)`, []any{[]byte(`{"id":"staged"}`)}); err != nil {
		t.Fatal(err)
	}
	session.ConnHost().SetDirectWritesFenced(true)
	if err := session.Commit(context.Background()); !errors.Is(err, ErrDirectWriteFenced) {
		t.Fatalf("dirty Commit = %v, want direct fence", err)
	}
	session.ConnHost().SetDirectWritesFenced(false)
	if got := testTableDurable(mustStoreOps(t, database), "docs").Len(); got != 0 {
		t.Fatalf("dirty fenced Commit published %d rows", got)
	}
}

func TestReplicatedSeparatelyPreparedRootRequiresRetainedSQLIdentity(t *testing.T) {
	binding := testReplicatedBinding(91)
	bindRoot := func(name string) (string, ReplicatedShardStoreIdentity) {
		path := filepath.Join(t.TempDir(), name+".vdb")
		database, err := InitializeShardStore(path, ShardStoreBinding{
			Distribution:         distribution.DistributionName(binding.Distribution),
			Shard:                distribution.ShardID(binding.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(binding.AllocationGeneration),
		})
		if err != nil {
			t.Fatal(err)
		}
		session, sessionErr := database.NewSession(context.Background())
		if sessionErr != nil {
			t.Fatal(sessionErr)
		}
		if err := testRuntimeExec(session, `CREATE TABLE docs (PRIMARY KEY (id))`, nil); err != nil {
			t.Fatal(err)
		}
		_ = session.Close()
		identity := requireReplicatedShardStoreBind(t, database, binding, "docs")
		if err := database.Close(); err != nil {
			t.Fatal(err)
		}
		return path, identity
	}
	firstPath, first := bindRoot("first")
	secondPath, second := bindRoot("second")
	if first.LogID == second.LogID && first.UserStorage == second.UserStorage {
		t.Fatal("separately prepared roots unexpectedly share both SQL identities")
	}
	if _, err := OpenReplicatedShardStore(secondPath, first); !errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
		t.Fatalf("second root under first identity = %v", err)
	}
	opened, err := OpenReplicatedShardStore(firstPath, first)
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	opened, err = OpenReplicatedShardStore(secondPath, second)
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedBindingAcceptsByteIdenticalSQLRootCopy(t *testing.T) {
	path, database, binding, _ := prepareReplicatedTestRoot(t, "original", false)
	identity := requireReplicatedShardStoreBind(t, database, binding, "docs")
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	clonePath := filepath.Join(t.TempDir(), "clone.vdb")
	copyReplicatedTestPath(t, path, clonePath)
	copyReplicatedTestPath(t, path+".tables", clonePath+".tables")

	clone, err := OpenReplicatedShardStore(clonePath, identity)
	if err != nil {
		t.Fatalf("exact byte-copied SQL root was distinguishable: %v", err)
	}
	if err := clone.Close(); err != nil {
		t.Fatal(err)
	}
}

func copyReplicatedTestPath(t testing.TB, source, destination string) {
	t.Helper()
	info, err := os.Lstat(source)
	if err != nil {
		t.Fatal(err)
	}
	if info.IsDir() {
		if err := os.Mkdir(destination, info.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(source)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			copyReplicatedTestPath(t,
				filepath.Join(source, entry.Name()),
				filepath.Join(destination, entry.Name()),
			)
		}
		return
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("copy fixture %s is not a regular file", source)
	}
	input, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm())
	if err != nil {
		_ = input.Close()
		t.Fatal(err)
	}
	_, copyErr := io.Copy(output, input)
	copyErr = errors.Join(copyErr, output.Sync(), output.Close(), input.Close())
	if copyErr != nil {
		t.Fatal(copyErr)
	}
}
