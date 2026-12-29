package clusterdriver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestReplicatedApplySettlementAndStrictIdentity(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "settlement")
	options := testReplicatedApplyOptions()
	claim, identity, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	settled, got, err := OpenReplicatedShardStoreWithApplyForSettlement(path, base, options)
	if err != nil || !got.Equal(identity) {
		t.Fatalf("settlement = %+v,%v; want %+v", got, err, identity)
	}
	if err := settled.Close(); err != nil {
		t.Fatal(err)
	}
	wrongOptions := options
	wrongOptions.MaxSessions++
	if db, _, err := OpenReplicatedShardStoreWithApplyForSettlement(
		path, base, wrongOptions,
	); !errors.Is(err, ErrReplicatedApplyMismatch) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("wrong settlement options = %v, want mismatch", err)
	}
	wrongIdentity := identity
	wrongIdentity.Storage = "0" + wrongIdentity.Storage[1:]
	if wrongIdentity.Storage == identity.Storage {
		wrongIdentity.Storage = "1" + wrongIdentity.Storage[1:]
	}
	if db, err := OpenReplicatedShardStoreWithApply(path, base, wrongIdentity); !errors.Is(
		err, ErrReplicatedApplyMismatch,
	) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("wrong exact identity = %v, want mismatch", err)
	}
	wrongCapture := identity
	wrongCapture.CaptureStorage = "0" + wrongCapture.CaptureStorage[1:]
	if wrongCapture.CaptureStorage == identity.CaptureStorage {
		wrongCapture.CaptureStorage = "1" + wrongCapture.CaptureStorage[1:]
	}
	if db, err := OpenReplicatedShardStoreWithApply(path, base, wrongCapture); !errors.Is(
		err, ErrReplicatedApplyMismatch,
	) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("wrong exact capture identity = %v, want mismatch", err)
	}
	wrongLimits := identity
	wrongLimits.CaptureLimits.MaxBatchBytes--
	if db, err := OpenReplicatedShardStoreWithApply(path, base, wrongLimits); !errors.Is(
		err, ErrReplicatedApplyMismatch,
	) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("wrong exact capture limits = %v, want mismatch", err)
	}

	raw, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	var roundTrip ReplicatedApplyIdentity
	if err := json.Unmarshal(raw, &roundTrip); err != nil || !roundTrip.Equal(identity) {
		t.Fatalf("identity JSON roundtrip = %+v,%v", roundTrip, err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["unknown"] = json.RawMessage("1")
	corrupt, _ := json.Marshal(object)
	if err := json.Unmarshal(corrupt, &roundTrip); err == nil {
		t.Fatal("strict identity decoder accepted an unknown member")
	}

	missingPath := filepath.Join(path+".tables", identity.Storage+".vjc")
	if err := os.Remove(missingPath); err != nil {
		t.Fatalf("remove hidden store: %v", err)
	}
	if db, err := OpenReplicatedShardStoreWithApply(path, base, identity); err == nil {
		if db != nil {
			_ = db.Close()
		}
		t.Fatal("exact open accepted a missing hidden store")
	}

	path2, database2, base2 := bindReplicatedApplyTestRoot(t, "settlement-missing-capture")
	claim2, identity2, err := database2.OpenReplicatedApply(
		base2, testReplicatedApplyBootstrap(), options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim2.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	// Before split capture activates, the capture file must not exist on disk.
	capturePath := filepath.Join(path2+".tables", identity2.CaptureStorage+".vjc")
	if _, statErr := os.Stat(capturePath); !os.IsNotExist(statErr) {
		t.Fatalf("fresh replicated apply created capture file eagerly: %v", statErr)
	}
	// Once split capture is activated, the capture file becomes a required
	// checkpoint-group member and deleting it must fail closed on reopen.
	if _, err := claim2.BeginRangeSplitCapture(replicatedApplyCapturePartitioner(t, base2)); err != nil {
		t.Fatal(err)
	}
	if err = claim2.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database2.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(capturePath); err != nil {
		t.Fatalf("remove hidden capture store: %v", err)
	}
	if db, err := OpenReplicatedShardStoreWithApply(path2, base2, identity2); err == nil {
		if db != nil {
			_ = db.Close()
		}
		t.Fatal("exact open accepted a missing hidden capture store")
	}
}

func TestReplicatedApplyActivationPublicationSettlement(t *testing.T) {
	t.Run("definite cleanup", func(t *testing.T) {
		_, db, base := bindReplicatedApplyTestRoot(t, "definite-apply")
		options := testReplicatedApplyOptions()
		bootstrap := testReplicatedApplyBootstrap()
		claim, identity, err := db.openReplicatedApply(
			base, bootstrap, options,
			func(sqldriver.DriverStoreOps) (bool, error) {
				return false, errors.New("injected definite catalog failure")
			},
		)
		if claim != nil || !identity.IsZero() || err == nil {
			t.Fatalf("definite activation = %p,%+v,%v", claim, identity, err)
		}
		core := t2aStoreOps(db)
		core.RLock()
		if core.Catalog().HasReplicatedApply() || core.ReplicatedApplyTable() != nil ||
			core.ReplicatedApplyFile() != nil || core.ReplicatedCaptureTable() != nil ||
			core.ReplicatedCaptureFile() != nil {
			core.RUnlock()
			t.Fatal("definite failure retained a published apply descriptor or handle")
		}
		core.RUnlock()

		// The failed candidate was adopted into the catalog-scoped transaction
		// log before descriptor persistence. Definite failure must detach it before
		// discard so a later candidate can be adopted and its first cross-store
		// transaction can commit without stale registration or poison.
		claim, identity, err = db.OpenReplicatedApply(base, bootstrap, options)
		if err != nil || claim == nil || identity.Storage == "" {
			t.Fatalf("activation after definite cleanup = %p,%+v,%v", claim, identity, err)
		}
		if _, err := claim.InstallSnapshot(bootstrap); err != nil {
			t.Fatalf("install bootstrap after definite cleanup: %v", err)
		}
		epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
		document := []byte(`{"id":"after-definite-failure","n":1}`)
		key := testReplicatedApplyKey(t, db, document)
		command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
			Kind: replication.MutationPut, Key: key, Value: document,
		})
		if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
			t.Fatalf("transaction after definite cleanup: %v", err)
		}
		if got := completionResultCode(t, claim, command); got != replicatedstate.ResultApplied {
			t.Fatalf("transaction result after definite cleanup = %d, want applied", got)
		}
		stored, found, readErr := t2aTableHost(core, "docs").Durable().AppendRaw(nil, key)
		if readErr != nil || !found || !bytes.Equal(stored, document) {
			t.Fatalf(
				"row after definite cleanup = %q,%v,%v, want %s",
				stored, found, readErr, document,
			)
		}
		if err := claim.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("unknown exact retry", func(t *testing.T) {
		_, db, base := bindReplicatedApplyTestRoot(t, "unknown-apply")
		options := testReplicatedApplyOptions()
		claim, identity, err := db.openReplicatedApply(
			base, testReplicatedApplyBootstrap(), options,
			func(sqldriver.DriverStoreOps) (bool, error) {
				return false, durable.ErrCommitOutcomeUnknown
			},
		)
		if claim != nil || identity.IsZero() ||
			!errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			t.Fatalf("unknown activation = %p,%+v,%v", claim, identity, err)
		}
		claim, retried, err := db.OpenReplicatedApply(
			base, testReplicatedApplyBootstrap(), options,
		)
		if err != nil || claim == nil || !retried.Equal(identity) {
			t.Fatalf("exact retry = %p,%+v,%v; want %+v", claim, retried, err, identity)
		}
		if err := claim.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReplicatedApplyTwoStorePublicationFencesFailClosed(t *testing.T) {
	for failAt := 1; failAt <= 2; failAt++ {
		t.Run(fmt.Sprintf("table_directory_fence_%d", failAt), func(t *testing.T) {
			_, db, base := bindReplicatedApplyTestRoot(t, fmt.Sprintf("two-store-fence-%d", failAt))
			core := mustStoreOps(t, db)
			calls := 0
			fault := errors.New("injected two-store namespace fence failure")
			core.SetDirectorySync(func(path string) error {
				if path == core.DataDir() {
					calls++
					if calls == failAt {
						return fault
					}
				}
				return sqldriver.SyncDirectory(path)
			})
			claim, identity, err := db.OpenReplicatedApply(
				base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
			)
			if claim != nil || !identity.IsZero() ||
				!errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, fault) {
				t.Fatalf("faulted two-store activation = %p,%+v,%v", claim, identity, err)
			}
			core.RLock()
			published := core.Catalog().HasReplicatedApply()
			live := core.ReplicatedApplyTable() != nil || core.ReplicatedApplyFile() != nil ||
				core.ReplicatedCaptureTable() != nil || core.ReplicatedCaptureFile() != nil
			core.RUnlock()
			if published || live {
				t.Fatalf("faulted activation retained catalog=%t live=%t", published, live)
			}
			core.SetDirectorySync(nil)
			claim, identity, err = db.OpenReplicatedApply(
				base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
			)
			if err != nil || claim == nil || identity.Storage == "" || identity.CaptureStorage == "" {
				t.Fatalf("retry after fence failure = %p,%+v,%v", claim, identity, err)
			}
			if err = claim.Close(); err != nil {
				t.Fatal(err)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReplicatedApplySecondAdoptionFailureDetachesAndRecovers(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "apply-adoption-fault")
	core := mustStoreOps(t, database)
	adoptFault := errors.New("injected apply adoption failure")
	core.SetAdoptTableHook(func(*durable.Table) error {
		return adoptFault
	})
	claim, identity, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if claim != nil || !identity.IsZero() || !errors.Is(err, adoptFault) {
		t.Fatalf("failed adoption = %p,%+v,%v", claim, identity, err)
	}
	core.RLock()
	published := core.Catalog().HasReplicatedApply()
	retained := core.ReplicatedApplyTable() != nil || core.ReplicatedApplyFile() != nil ||
		core.ReplicatedCaptureTable() != nil || core.ReplicatedCaptureFile() != nil
	core.RUnlock()
	if published || retained {
		t.Fatalf("failure ownership: published=%t retained=%t, want both false", published, retained)
	}
	core.SetAdoptTableHook(nil)
	claim, identity, err = database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil || claim == nil || identity.Storage == "" || identity.CaptureStorage == "" {
		t.Fatalf("retry after adoption failure = %p,%+v,%v", claim, identity, err)
	}
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyRejectsForeignCaptureStore(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "capture-binding-a")
	options := testReplicatedApplyOptions()
	claim, identity, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.BeginRangeSplitCapture(replicatedApplyCapturePartitioner(t, base)); err != nil {
		t.Fatal(err)
	}
	if err = claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}

	foreignPath, foreignDatabase, foreignBase := bindReplicatedApplyTestRoot(t, "capture-binding-b")
	foreignClaim, foreignIdentity, err := foreignDatabase.OpenReplicatedApply(
		foreignBase, testReplicatedApplyBootstrap(), options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := foreignClaim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
		t.Fatal(err)
	}
	if _, err := foreignClaim.BeginRangeSplitCapture(replicatedApplyCapturePartitioner(t, foreignBase)); err != nil {
		t.Fatal(err)
	}
	if err = foreignClaim.Close(); err != nil {
		t.Fatal(err)
	}
	if err = foreignDatabase.Close(); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(path+".tables", identity.CaptureStorage+".vjc")
	foreign := filepath.Join(foreignPath+".tables", foreignIdentity.CaptureStorage+".vjc")
	if err = os.Remove(target); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(durable.RecoveryJournalPath(target)); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err = os.Rename(foreign, target); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(durable.RecoveryJournalPath(foreign), durable.RecoveryJournalPath(target)); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if opened, openErr := OpenReplicatedShardStoreWithApply(path, base, identity); openErr == nil {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatal("exact open accepted a foreign capture store")
	}
}

func TestReplicatedApplyActivationAdoptsWithoutReopen(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "adopt-without-reopen")
	core := mustStoreOps(t, database)
	closeCalls := 0
	var temporary [1]*durable.Table
	core.SetCloseTableHook(func(collection *durable.Table) error {
		if closeCalls >= len(temporary) {
			return errors.New("activation closed a post-publication hidden table")
		}
		temporary[closeCalls] = collection
		closeCalls++
		return collection.Close()
	})
	claim, identity, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil || claim == nil || identity.Storage == "" {
		t.Fatalf("activation = %p,%+v,%v", claim, identity, err)
	}
	if closeCalls != 1 {
		t.Fatalf("activation close calls = %d, want one temporary close", closeCalls)
	}
	core.RLock()
	if core.ReplicatedApplyTable() == nil || core.ReplicatedApplyFile() == nil ||
		core.ReplicatedCaptureTable() != nil || core.ReplicatedCaptureFile() != nil ||
		core.ReplicatedApplyTable() == temporary[0] ||
		!core.Catalog().HasReplicatedApply() || core.RetiredLen() != 0 {
		core.RUnlock()
		t.Fatal("activation did not directly adopt the published hidden table with lazy capture")
	}
	core.RUnlock()
	core.SetCloseTableHook(nil)
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyPreflightAndPreRecoveryFences(t *testing.T) {
	t.Run("reserved name before mutation", func(t *testing.T) {
		_, database, base := bindReplicatedApplyTestRoot(t, "reserved-apply")
		reserved := base.Clone()
		reserved.UserTable = replicatedstate.SystemTableName
		reserved.Relations[0].Table = reserved.UserTable
		reserved.RelationManifestDigest = replicatedRelationManifestDigest(reserved)
		claim, identity, err := database.OpenReplicatedApply(
			reserved, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
		)
		if claim != nil || !identity.IsZero() ||
			!errors.Is(err, ErrReplicatedApplyMismatch) {
			t.Fatalf("reserved activation = %p,%+v,%v", claim, identity, err)
		}
		core := t2aStoreOps(database)
		core.RLock()
		defer core.RUnlock()
		if core.Catalog().HasReplicatedApply() || core.ReplicatedApplyTable() != nil ||
			core.ReplicatedApplyFile() != nil {
			t.Fatal("reserved name mutated apply catalog or storage ownership")
		}
	})

	t.Run("mismatch before recovery", func(t *testing.T) {
		path, database, base := bindReplicatedApplyTestRoot(t, "pre-recovery")
		options := testReplicatedApplyOptions()
		claim, identity, err := database.OpenReplicatedApply(
			base, testReplicatedApplyBootstrap(), options,
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := claim.Close(); err != nil {
			t.Fatal(err)
		}
		if err := database.Close(); err != nil {
			t.Fatal(err)
		}

		syncCalls := 0
		wrong := identity
		wrong.ValidationDigest[0] ^= 0x80
		// TODO(test-seam): OpenWithPolicySpec needs ExpectedReplicatedApply forwarding
		opened, err := sqldriver.OpenWithPolicySpec(path, func(string) error {
			syncCalls++
			return nil
		}, sqldriver.OpenPolicy{
			Mode:                    sqldriver.ShardStoreOpenReplicatedApplyExisting,
			ExpectedReplicated:      base,
			ExpectedReplicatedApply: wrong,
		})
		if opened != nil {
			_ = opened.Close()
		}
		if !errors.Is(err, ErrReplicatedApplyMismatch) || syncCalls != 0 {
			t.Fatalf("exact mismatch = %v, sync calls=%d", err, syncCalls)
		}

		identityMismatches := []struct {
			name   string
			mutate func(*ReplicatedApplyIdentity, *ReplicatedShardStoreIdentity)
		}{
			{"placement format", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Placement.Format++
			}},
			{"capture storage", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.CaptureStorage = apply.Storage
			}},
			{"capture limits", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.CaptureLimits.MaxDocumentBytes--
			}},
			{"tuple version", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Placement.TupleVersion++
			}},
			{"mapper version", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Placement.MapperVersion++
			}},
			{"shard key", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Placement.ShardKeys = []string{apply.Placement.ShardKeys[0] + "/other"}
			}},
			{"placement range", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Placement.Range.Start[0] = 1
			}},
			{"placement range end", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Placement.Range.End.Point[7] = 1
			}},
			{"placement range end max", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				for i := range apply.Placement.Range.End.Point {
					apply.Placement.Range.End.Point[i] = 0xff
				}
				apply.Placement.Range.End.Max = false
			}},
			{"system journal sidecar", func(apply *ReplicatedApplyIdentity, _ *ReplicatedShardStoreIdentity) {
				apply.Sidecars.SystemRecoveryJournalBytes--
			}},
			{"user journal sidecar", func(_ *ReplicatedApplyIdentity, base *ReplicatedShardStoreIdentity) {
				base.Sidecars.UserRecoveryJournalBytes--
			}},
			{"transaction marker sidecar", func(_ *ReplicatedApplyIdentity, base *ReplicatedShardStoreIdentity) {
				base.Sidecars.TransactionMarkerBytes++
			}},
			{"allocation generation", func(_ *ReplicatedApplyIdentity, base *ReplicatedShardStoreIdentity) {
				base.Binding.AllocationGeneration++
			}},
			{"routing version", func(_ *ReplicatedApplyIdentity, base *ReplicatedShardStoreIdentity) {
				base.Binding.Authority.RoutingVersion++
			}},
			{"route generation", func(_ *ReplicatedApplyIdentity, base *ReplicatedShardStoreIdentity) {
				base.Binding.Authority.RouteGeneration++
			}},
		}
		for _, test := range identityMismatches {
			t.Run(test.name, func(t *testing.T) {
				wrongApply, wrongBase := identity, base
				test.mutate(&wrongApply, &wrongBase)
				syncCalls = 0
				opened, err := sqldriver.OpenWithPolicySpec(path, func(string) error {
					syncCalls++
					return nil
				}, sqldriver.OpenPolicy{
					Mode:                    sqldriver.ShardStoreOpenReplicatedApplyExisting,
					ExpectedReplicated:      wrongBase,
					ExpectedReplicatedApply: wrongApply,
				})
				if opened != nil {
					_ = opened.Close()
				}
				if err == nil || syncCalls != 0 {
					t.Fatalf("pre-recovery mismatch = %v, sync calls=%d", err, syncCalls)
				}
			})
		}

		syncCalls = 0
		wrongOptions := options
		wrongOptions.MaxSessions++
		opened, err = sqldriver.OpenWithPolicySpec(path, func(string) error {
			syncCalls++
			return nil
		}, sqldriver.OpenPolicy{
			Mode:                      sqldriver.ShardStoreOpenReplicatedApplySettlement,
			ExpectedReplicated:        base,
			ExpectedReplicatedOptions: wrongOptions,
		})
		if opened != nil {
			_ = opened.Close()
		}
		if !errors.Is(err, ErrReplicatedApplyMismatch) || syncCalls != 0 {
			t.Fatalf("settlement mismatch = %v, sync calls=%d", err, syncCalls)
		}

		syncCalls = 0
		wrongOptions = options
		wrongOptions.Placement.Range.Start[0] = 1
		opened, err = sqldriver.OpenWithPolicySpec(path, func(string) error {
			syncCalls++
			return nil
		}, sqldriver.OpenPolicy{
			Mode:                      sqldriver.ShardStoreOpenReplicatedApplySettlement,
			ExpectedReplicated:        base,
			ExpectedReplicatedOptions: wrongOptions,
		})
		if opened != nil {
			_ = opened.Close()
		}
		if !errors.Is(err, ErrReplicatedApplyMismatch) || syncCalls != 0 {
			t.Fatalf("settlement placement mismatch = %v, sync calls=%d", err, syncCalls)
		}
	})
}

func TestReplicatedApplyOpenFullScanRejectsPrimaryMismatch(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "full-scan")
	options := testReplicatedApplyOptions()
	bootstrap := testReplicatedApplyBootstrap()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	document := []byte(`{"id":"scan"}`)
	key := testReplicatedApplyKey(t, database, document)
	command := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: document,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a forbidden out-of-band mutation to an individually valid JSON
	// row whose document primary no longer matches its physical key.
	corruptReplicatedApplyTableForTest(
		t, database, base, options.TxnLimits, base.UserTable,
		func(batch *durable.WriteBatch) error {
			return batch.Put(key, []byte(`{"id":"other"}`))
		},
	)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatalf("exact storage open: %v", err)
	}
	badClaim, _, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if badClaim != nil {
		_ = badClaim.Close()
	}
	if err == nil {
		t.Fatal("Machine Open accepted a key/document primary mismatch")
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyOpenFullScanRejectsWrongShard(t *testing.T) {
	probes := testReplicatedPlacementProbes(t)
	inside, upper := probes[1], probes[2]
	path, database, base := bindReplicatedApplyTestRoot(t, "full-scan-placement")
	options := testReplicatedApplyOptions()
	options.Placement.Range = distribution.KeyRange{
		Start: inside.point, End: distribution.KeyspaceEnd{Point: upper.point},
	}
	bootstrap := testReplicatedApplyBootstrap()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	corruptReplicatedApplyTableForTest(
		t, database, base, options.TxnLimits, base.UserTable,
		func(batch *durable.WriteBatch) error { return batch.Put(upper.key, upper.document) },
	)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	badClaim, _, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if badClaim != nil {
		_ = badClaim.Close()
	}
	if !errors.Is(err, replicatedstate.ErrSchemaProfile) {
		t.Fatalf("wrong-shard full scan = %v, want schema-profile refusal", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatedApplyIdentityStrictGrammar(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "identity-grammar")
	claim, identity, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer claim.Close()
	defer database.Close()
	raw, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		raw  []byte
	}{
		{"duplicate", bytes.Replace(raw, []byte(`{"format":`), []byte(`{"format":1,"format":`), 1)},
		{"null_format", bytes.Replace(raw, []byte(`{"format":0`), []byte(`{"format":null`), 1)},
		{"null_digest", bytes.Replace(raw, fields["validation_digest"], []byte("null"), 1)},
		{"uppercase_digest", bytes.Replace(raw, fields["validation_digest"], bytes.ToUpper(fields["validation_digest"]), 1)},
		{"null_placement", bytes.Replace(raw, fields["placement"], []byte("null"), 1)},
		{"nested_duplicate", bytes.Replace(raw, []byte(`"placement":{"format":`), []byte(`"placement":{"format":1,"format":`), 1)},
		{"nested_null_format", bytes.Replace(
			raw, []byte(`"placement":{"format":0`), []byte(`"placement":{"format":null`), 1,
		)},
		{"nested_unknown", bytes.Replace(raw, []byte(`"range_end_max":true`), []byte(`"unknown":0,"range_end_max":true`), 1)},
	}
	missing := make(map[string]json.RawMessage, len(fields)-1)
	for name, value := range fields {
		if name != "txn_max_bytes" {
			missing[name] = value
		}
	}
	missingRaw, _ := json.Marshal(missing)
	tests = append(tests, struct {
		name string
		raw  []byte
	}{"missing", missingRaw})
	missingPlacement := make(map[string]json.RawMessage, len(fields)-1)
	for name, value := range fields {
		if name != "placement" {
			missingPlacement[name] = value
		}
	}
	missingPlacementRaw, _ := json.Marshal(missingPlacement)
	tests = append(tests, struct {
		name string
		raw  []byte
	}{"missing_placement", missingPlacementRaw})

	var placementFields map[string]json.RawMessage
	if err := json.Unmarshal(fields["placement"], &placementFields); err != nil {
		t.Fatal(err)
	}
	placementCases := []struct {
		name   string
		mutate func(map[string]json.RawMessage)
	}{
		{"nested_missing", func(values map[string]json.RawMessage) { delete(values, "mapper_version") }},
		{"profile_format", func(values map[string]json.RawMessage) { values["format"] = []byte("2") }},
		{"profile_shard_key", func(values map[string]json.RawMessage) { values["shard_keys"] = []byte(`["id"]`) }},
		{"profile_tuple_version", func(values map[string]json.RawMessage) { values["tuple_version"] = []byte("2") }},
		{"profile_mapper_version", func(values map[string]json.RawMessage) { values["mapper_version"] = []byte("2") }},
		{"uppercase_start", func(values map[string]json.RawMessage) {
			values["range_start"] = []byte(`"ABCDEF0000000000"`)
		}},
		{"short_end", func(values map[string]json.RawMessage) { values["range_end"] = []byte(`"00"`) }},
		{"empty_range", func(values map[string]json.RawMessage) { values["range_end_max"] = []byte("false") }},
		{"noncanonical_max_end", func(values map[string]json.RawMessage) {
			values["range_end"] = []byte(`"0000000000000001"`)
		}},
	}
	for _, test := range placementCases {
		placementCopy := make(map[string]json.RawMessage, len(placementFields))
		for name, value := range placementFields {
			placementCopy[name] = bytes.Clone(value)
		}
		test.mutate(placementCopy)
		placementRaw, _ := json.Marshal(placementCopy)
		identityCopy := make(map[string]json.RawMessage, len(fields))
		for name, value := range fields {
			identityCopy[name] = bytes.Clone(value)
		}
		identityCopy["placement"] = placementRaw
		caseRaw, _ := json.Marshal(identityCopy)
		tests = append(tests, struct {
			name string
			raw  []byte
		}{test.name, caseRaw})
	}
	unsupportedFormat := make(map[string]json.RawMessage, len(fields))
	for name, value := range fields {
		unsupportedFormat[name] = bytes.Clone(value)
	}
	unsupportedFormat["format"] = []byte("2")
	unsupportedFormatRaw, _ := json.Marshal(unsupportedFormat)
	tests = append(tests, struct {
		name string
		raw  []byte
	}{"unsupported_format", unsupportedFormatRaw})
	unsupportedValidation := make(map[string]json.RawMessage, len(fields))
	for name, value := range fields {
		unsupportedValidation[name] = bytes.Clone(value)
	}
	unsupportedValidation["validation_profile"] = []byte("3")
	unsupportedValidationRaw, _ := json.Marshal(unsupportedValidation)
	tests = append(tests, struct {
		name string
		raw  []byte
	}{"unsupported_validation_profile", unsupportedValidationRaw})
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var decoded ReplicatedApplyIdentity
			if err := json.Unmarshal(test.raw, &decoded); err == nil {
				t.Fatalf("accepted noncanonical identity: %s", test.raw)
			}
		})
	}
}
