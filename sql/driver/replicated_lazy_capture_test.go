//go:build !norepl

package driver

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

func dirTotalBytes(t *testing.T, dir string) (int64, []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var total int64
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Stat(%s): %v", entry.Name(), err)
		}
		total += info.Size()
		names = append(names, entry.Name())
	}
	return total, names
}

func TestReplicatedCaptureOptionsRightSized(t *testing.T) {
	limits, err := replicatedCaptureLimits()
	if err != nil {
		t.Fatalf("replicatedCaptureLimits: %v", err)
	}
	syncOpts := replicatedCaptureDurableOptions(limits)
	if err := durable.ValidateOptions(syncOpts); err != nil {
		t.Fatalf("ValidateOptions(sync): %v", err)
	}
	walOpts := replicatedCaptureWALBackedDurableOptions(limits)
	if err := durable.ValidateOptions(walOpts); err != nil {
		t.Fatalf("ValidateOptions(wal-backed): %v", err)
	}
	if syncOpts.ResidentBytes <= 0 || syncOpts.ResidentBytes >= 24<<20 {
		t.Fatalf("sync capture ResidentBytes = %d, want bounded (0 < n < 24 MiB vs 64 MiB default)", syncOpts.ResidentBytes)
	}
	if walOpts.ResidentBytes <= 0 || walOpts.ResidentBytes >= 24<<20 {
		t.Fatalf("wal-backed capture ResidentBytes = %d, want bounded (0 < n < 24 MiB)", walOpts.ResidentBytes)
	}
	if syncOpts.ReadConcurrency != 1 || walOpts.ReadConcurrency != 1 {
		t.Fatalf("capture ReadConcurrency = sync:%d wal:%d, want 1", syncOpts.ReadConcurrency, walOpts.ReadConcurrency)
	}
	if syncOpts.MaxRetiredExtents != 4096 || walOpts.MaxRetiredExtents != 4096 {
		t.Fatalf("capture MaxRetiredExtents = sync:%d wal:%d, want 4096", syncOpts.MaxRetiredExtents, walOpts.MaxRetiredExtents)
	}
	if syncOpts.MaxSnapshotLeases != 16 || walOpts.MaxSnapshotLeases != 16 {
		t.Fatalf("capture MaxSnapshotLeases = sync:%d wal:%d, want 16", syncOpts.MaxSnapshotLeases, walOpts.MaxSnapshotLeases)
	}
	if walOpts.Durability != durable.DurabilityBufferedVisible || walOpts.SealedRecoveryJournalBytes != 0 {
		t.Fatalf("wal-backed capture must skip .rjournal: durability=%v journal=%d", walOpts.Durability, walOpts.SealedRecoveryJournalBytes)
	}
	t.Logf("capture options right-sized: sync ResidentBytes=%.2f MiB (was 64.00 MiB) journal=%d; wal-backed ResidentBytes=%.2f MiB journal=%d (saved %.2f MiB disk + %.2f MiB cache quota when open, 100%% avoided when idle)",
		float64(syncOpts.ResidentBytes)/(1<<20), syncOpts.SealedRecoveryJournalBytes,
		float64(walOpts.ResidentBytes)/(1<<20), walOpts.SealedRecoveryJournalBytes,
		float64(syncOpts.SealedRecoveryJournalBytes)/(1<<20),
		float64((64<<20)-walOpts.ResidentBytes)/(1<<20))
}

func TestReplicatedApplyLazyCaptureZeroFilesBeforeSplit(t *testing.T) {
	for _, walBacked := range []bool{false, true} {
		mode := "legacy"
		if walBacked {
			mode = "wal_backed"
		}
		t.Run(mode, func(t *testing.T) {
			path, db, base := bindReplicatedApplyTestRoot(t, "lazy-capture-"+mode)
			options := testReplicatedApplyOptions()
			options.WALBacked = walBacked
			bootstrap := testReplicatedApplyBootstrap()

			beforeGoroutines := runtime.NumGoroutine()
			claim, identity, err := db.OpenReplicatedApply(base, bootstrap, options)
			if err != nil {
				t.Fatalf("OpenReplicatedApply: %v", err)
			}
			if _, err := claim.InstallSnapshot(bootstrap); err != nil {
				t.Fatalf("InstallSnapshot: %v", err)
			}

			core := db.connector.db
			tablesDir := path + ".tables"
			capturePath := filepath.Join(tablesDir, identity.CaptureStorage+".vjc")
			captureJournalPath := durable.RecoveryJournalPath(capturePath)

			core.mu.RLock()
			capCol := core.getReplicatedCaptureTable()
			capFile := core.getReplicatedCaptureFile()
			isWALBacked := core.checkpointGroup != nil && core.checkpointGroup.IsWALBacked()
			core.mu.RUnlock()
			if capCol != nil || capFile != nil {
				t.Fatalf("fresh shard eagerly created capture handle: col=%p file=%p", capCol, capFile)
			}
			if isWALBacked != walBacked {
				t.Fatalf("checkpointGroup.IsWALBacked() = %v, want %v", isWALBacked, walBacked)
			}
			if _, err := os.Stat(capturePath); !os.IsNotExist(err) {
				t.Fatalf("fresh shard eagerly created %s: %v", capturePath, err)
			}
			if _, err := os.Stat(captureJournalPath); !os.IsNotExist(err) {
				t.Fatalf("fresh shard eagerly created %s: %v", captureJournalPath, err)
			}

			// Normal reads, writes, resource stats, capture queries, and snapshot export
			// must all succeed without materializing the capture table.
			if count, err := claim.RangeSplitCaptureCount(); err != nil || count != 0 {
				t.Fatalf("RangeSplitCaptureCount = (%d, %v), want (0, nil)", count, err)
			}
			part := replicatedApplyCapturePartitioner(t, base)
			if _, found, err := claim.RangeSplitCaptureHeaderDigest(part); err != nil || found {
				t.Fatalf("RangeSplitCaptureHeaderDigest = (found=%v, err=%v), want (false, nil)", found, err)
			}
			if stats, err := claim.ResourceStats(); err != nil || stats.Capture != (durable.Stats{}) {
				t.Fatalf("ResourceStats = (%+v, %v), want zero Capture stats", stats.Capture, err)
			}

			epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
			doc := []byte(`{"id":"lazy-row-1","n":42}`)
			key := testReplicatedApplyKey(t, db, doc)
			cmd := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
				Kind: replication.MutationPut, Key: key, Value: doc,
			})
			if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), cmd); err != nil {
				t.Fatalf("ApplyNormal: %v", err)
			}
			if code := completionResultCode(t, claim, cmd); code != replicatedstate.ResultApplied {
				t.Fatalf("completion = %d, want ResultApplied", code)
			}
			pointRes, err := claim.PointReadInto(1, key, 3, base.UserLimits.MaxDocumentBytes, nil)
			if err != nil || !pointRes.Found || !bytes.Equal(pointRes.Value, doc) {
				t.Fatalf("PointReadInto = (%+v, %v)", pointRes, err)
			}

			// Snapshot export must succeed with empty capture digest and zero capture file creation.
			cut, err := claim.SnapshotArtifactCut()
			if err != nil {
				t.Fatalf("SnapshotArtifactCut: %v", err)
			}
			manifest, err := replicatedstate.WriteSnapshotArtifact(io.Discard, cut, replicatedstate.SnapshotArtifactOptions{})
			if closeErr := cut.Close(); err != nil || closeErr != nil {
				t.Fatalf("WriteSnapshotArtifact: err=%v close=%v", err, closeErr)
			}
			if manifest.CaptureRows != 0 || manifest.UserRows != 1 {
				t.Fatalf("manifest rows = user:%d capture:%d, want 1/0", manifest.UserRows, manifest.CaptureRows)
			}
			if _, err := os.Stat(capturePath); !os.IsNotExist(err) {
				t.Fatalf("normal writes/snapshot materialized capture file: %v", err)
			}

			idleBytes, idleFiles := dirTotalBytes(t, tablesDir)
			t.Logf("%s idle replicated shard dir: %d bytes (%.2f MiB), files=%v, goroutine_delta=%d",
				mode, idleBytes, float64(idleBytes)/(1<<20), idleFiles, runtime.NumGoroutine()-beforeGoroutines)

			// Close & reopen: STILL zero capture files and data fully preserved.
			if err := claim.Close(); err != nil {
				t.Fatalf("claim.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}
			reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
			if err != nil {
				t.Fatalf("OpenReplicatedShardStoreWithApply: %v", err)
			}
			defer reopened.Close()
			reopenedClaim, reopenedID, err := reopened.OpenReplicatedApply(base, bootstrap, options)
			if err != nil || !reopenedID.Equal(identity) {
				t.Fatalf("reopened OpenReplicatedApply = (%+v, %v)", reopenedID, err)
			}
			defer reopenedClaim.Close()
			if reopenedClaim.Applied() != 3 {
				t.Fatalf("reopened Applied() = %d, want 3", reopenedClaim.Applied())
			}
			if _, err := os.Stat(capturePath); !os.IsNotExist(err) {
				t.Fatalf("reopen materialized capture file: %v", err)
			}
			pointRes, err = reopenedClaim.PointReadInto(1, key, 3, base.UserLimits.MaxDocumentBytes, nil)
			if err != nil || !pointRes.Found || !bytes.Equal(pointRes.Value, doc) {
				t.Fatalf("reopened PointReadInto = (%+v, %v)", pointRes, err)
			}
		})
	}
}

func TestReplicatedApplyLazyCaptureActivatesReopensAndRetires(t *testing.T) {
	for _, walBacked := range []bool{false, true} {
		mode := "legacy"
		if walBacked {
			mode = "wal_backed"
		}
		t.Run(mode, func(t *testing.T) {
			path, db, binding, _ := prepareReplicatedTestRoot(t, "lazy-split-lifecycle-"+mode, false)
			base := requireReplicatedShardStoreBind(t, db, binding, "docs")
			options := testReplicatedApplyOptions()
			options.WALBacked = walBacked
			bootstrap := snapshotStageBootstrap()

			claim, identity, err := db.OpenReplicatedApply(base, bootstrap, options)
			if err != nil {
				t.Fatalf("OpenReplicatedApply: %v", err)
			}
			if _, err := claim.InstallSnapshot(bootstrap); err != nil {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("InstallSnapshot: %v", err)
			}

			tablesDir := path + ".tables"
			capturePath := filepath.Join(tablesDir, identity.CaptureStorage+".vjc")
			captureJournalPath := durable.RecoveryJournalPath(capturePath)
			if _, err := os.Stat(capturePath); !os.IsNotExist(err) {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("capture file existed before split: %v", err)
			}

			log := &splitSourceLog{
				t: t, database: db, reference: claim, base: base,
				data: replication.ID128{0xd1}, topology: replication.ID128{0xd7}, dataSeq: 1, topoSeq: 1,
				partitioner: replicatedApplyCapturePartitioner(t, base),
			}
			log.dataEpoch = log.open(log.data, replication.CommandAuthorityData)
			log.topoEpoch = log.open(log.topology, replication.CommandAuthorityTopology)
			log.write("before-split")

			// Pre-split writes must NOT materialize the capture store.
			if _, err := os.Stat(capturePath); !os.IsNotExist(err) {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("pre-split write materialized capture file: %v", err)
			}

			// Activate split capture via replicated CommandSplitCaptureActivate.
			// This must lazily create & attach <CaptureStorage>.vjc into CheckpointGroup.
			activateRaw := log.activate()
			if code := completionResultCode(t, claim, activateRaw); code != replicatedstate.ResultApplied {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("split capture activation result = %d, want ResultApplied", code)
			}

			// Verify lazy creation succeeded and WAL-backed skipped .rjournal completely!
			if _, err := os.Stat(capturePath); err != nil {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("capture file not materialized on split activation: %v", err)
			}
			if walBacked {
				if _, err := os.Stat(captureJournalPath); !os.IsNotExist(err) {
					_ = claim.Close()
					_ = db.Close()
					t.Fatalf("WAL-backed lazy capture created unexpected .rjournal: %v", err)
				}
			}

			// Apply mutations mid-split so capture records them.
			log.write("mid-split-1")
			preReopenHead := claim.Applied()
			activeCap, err := claim.ActiveRangeSplitCapture(log.partitioner)
			if err != nil || activeCap == nil || activeCap.Head() != preReopenHead {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("ActiveRangeSplitCapture = (%v, %v), want head=%d", activeCap, err, preReopenHead)
			}
			preReopenCount := splitCaptureCount(t, claim)
			if preReopenCount == 0 {
				_ = claim.Close()
				_ = db.Close()
				t.Fatal("expected non-zero capture count after mid-split write")
			}
			headerDigest, found, err := claim.RangeSplitCaptureHeaderDigest(log.partitioner)
			if err != nil || !found {
				_ = claim.Close()
				_ = db.Close()
				t.Fatalf("RangeSplitCaptureHeaderDigest = (%x, %v, %v)", headerDigest, found, err)
			}

			// Close & reopen mid-split -> verify capture survives and continues recording!
			if err := claim.Close(); err != nil {
				_ = db.Close()
				t.Fatalf("mid-split claim.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("mid-split db.Close: %v", err)
			}
			reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
			if err != nil {
				t.Fatalf("mid-split reopen db: %v", err)
			}
			reopenedClaim, _, err := reopened.OpenReplicatedApply(base, bootstrap, options)
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("mid-split reopen claim: %v", err)
			}
			recoveredCap, err := reopenedClaim.ActiveRangeSplitCapture(log.partitioner)
			if err != nil || recoveredCap == nil || recoveredCap.Head() != preReopenHead {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatalf("recovered split capture = (%v, %v), want head=%d", recoveredCap, err, preReopenHead)
			}
			if count := splitCaptureCount(t, reopenedClaim); count != preReopenCount {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatalf("reopened split capture count = %d, want %d", count, preReopenCount)
			}

			// Apply one more row after reopen -> capture head advances and count grows.
			log.database = reopened
			log.reference = reopenedClaim
			log.write("mid-split-2")
			if recoveredCap.Head() != reopenedClaim.Applied() || recoveredCap.Head() <= preReopenHead {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatalf("post-reopen capture head = %d, want %d (> %d)", recoveredCap.Head(), reopenedClaim.Applied(), preReopenHead)
			}
			if count := splitCaptureCount(t, reopenedClaim); count <= preReopenCount {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatalf("post-reopen split capture count = %d, want > %d", count, preReopenCount)
			}

			// Advance ownership epoch (seal) and apply CommandSplitCaptureRetire -> drain cleanly!
			log.seal(splitSourceRetained)
			log.empty()
			log.empty()
			retireRaw := log.retire()
			if code := completionResultCode(t, reopenedClaim, retireRaw); code != replicatedstate.ResultApplied {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatalf("retire result = %d, want ResultApplied", code)
			}
			if reopenedClaim.machine.ActiveTransitionCapture() != nil || splitActivationRecord(t, reopenedClaim) {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatal("replica still holds retired split capture")
			}
			for {
				done, err := reopenedClaim.ReclaimRetiredSplitCapture(headerDigest, base.Binding.Authority.OwnershipEpoch, 64)
				if err != nil {
					_ = reopenedClaim.Close()
					_ = reopened.Close()
					t.Fatalf("ReclaimRetiredSplitCapture: %v", err)
				}
				if done {
					break
				}
			}
			if count := splitCaptureCount(t, reopenedClaim); count != 0 {
				_ = reopenedClaim.Close()
				_ = reopened.Close()
				t.Fatalf("post-retire RangeSplitCaptureCount = %d, want 0", count)
			}

			// Close & reopen after retirement -> clean recovery with 0 capture rows.
			if err := reopenedClaim.Close(); err != nil {
				_ = reopened.Close()
				t.Fatalf("post-retire claim.Close: %v", err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("post-retire db.Close: %v", err)
			}
			finalDB, err := OpenReplicatedShardStoreWithApply(path, base, identity)
			if err != nil {
				t.Fatalf("post-retire reopen db: %v", err)
			}
			defer finalDB.Close()
			finalClaim, _, err := finalDB.OpenReplicatedApply(base, bootstrap, options)
			if err != nil {
				t.Fatalf("post-retire reopen claim: %v", err)
			}
			defer finalClaim.Close()
			if count := splitCaptureCount(t, finalClaim); count != 0 {
				t.Fatalf("final RangeSplitCaptureCount = %d, want 0", count)
			}
			if finalClaim.machine.ActiveTransitionCapture() != nil || splitActivationRecord(t, finalClaim) {
				t.Fatal("final reopened replica unexpectedly reactivated retired capture")
			}
		})
	}
}

func TestReplicatedApplyLazyCaptureOrphanCrashResidueRecovery(t *testing.T) {
	path, db, base := bindReplicatedApplyTestRoot(t, "lazy-capture-orphan-residue")
	options := testReplicatedApplyOptions()
	options.WALBacked = true
	bootstrap := testReplicatedApplyBootstrap()

	claim, identity, err := db.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatalf("OpenReplicatedApply: %v", err)
	}
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if err := claim.Close(); err != nil {
		t.Fatalf("claim.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Plant an empty gen-1 capture file at <CaptureStorage>.vjc simulating a
	// crash right after publishing the file and before AddMember updated
	// checkpoint.roots.
	capturePath := filepath.Join(path+".tables", identity.CaptureStorage+".vjc")
	scratchDir := t.TempDir()
	orphanSrc := filepath.Join(scratchDir, "orphan.vjc")
	orphanFile, err := os.OpenFile(orphanSrc, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	orphanCol, err := durable.Create(orphanFile, replicatedCaptureWALBackedDurableOptions(identity.CaptureLimits))
	if err != nil {
		_ = orphanFile.Close()
		t.Fatal(err)
	}
	if err := orphanCol.Close(); err != nil {
		_ = orphanFile.Close()
		t.Fatal(err)
	}
	if err := orphanFile.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(orphanSrc, capturePath); err != nil {
		t.Fatal(err)
	}

	// Reopen must clean up the empty uncommitted gen-1 residue and succeed!
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatalf("reopen with empty uncommitted capture residue: %v", err)
	}
	if _, statErr := os.Stat(capturePath); !os.IsNotExist(statErr) {
		_ = reopened.Close()
		t.Fatalf("empty residue was not removed on reopen: %v", statErr)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	// Now plant a NON-EMPTY unattached capture file -> reopen MUST fail closed!
	nonEmptySrc := filepath.Join(scratchDir, "nonempty.vjc")
	nonEmptyFile, err := os.OpenFile(nonEmptySrc, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	nonEmptyCol, err := durable.Create(nonEmptyFile, replicatedCaptureWALBackedDurableOptions(identity.CaptureLimits))
	if err != nil {
		_ = nonEmptyFile.Close()
		t.Fatal(err)
	}
	if _, err := nonEmptyCol.Put([]byte("12345678"), []byte("foreign-data")); err != nil {
		_ = nonEmptyCol.Close()
		_ = nonEmptyFile.Close()
		t.Fatal(err)
	}
	if err := nonEmptyCol.Flush(); err != nil {
		_ = nonEmptyCol.Close()
		_ = nonEmptyFile.Close()
		t.Fatal(err)
	}
	if err := nonEmptyCol.Close(); err != nil {
		_ = nonEmptyFile.Close()
		t.Fatal(err)
	}
	if err := nonEmptyFile.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(nonEmptySrc, capturePath); err != nil {
		t.Fatal(err)
	}

	if bad, err := OpenReplicatedShardStoreWithApply(path, base, identity); err == nil {
		if bad != nil {
			_ = bad.Close()
		}
		t.Fatal("reopen accepted a non-empty unattached capture store")
	}
	// Verify the non-empty file was NOT silently deleted.
	if _, statErr := os.Stat(capturePath); statErr != nil {
		t.Fatalf("non-empty unattached capture store was unexpectedly deleted: %v", statErr)
	}
}
