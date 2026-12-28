package rf3cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/rf3bench"
)

type pinnedBackupExporter struct {
	cut    *raftservice.LinearizableSnapshotCut
	cutTS  hlc.Timestamp
	member uint64
}

func (e *pinnedBackupExporter) ExportAt(_ context.Context, req clusterbackup.ConsistentLiveRequest, dst io.Writer) (clusterbackup.ConsistentGroupCut, error) {
	buf := make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
	gcut, _, err := clusterbackup.ExportLinearizableGroupCut(
		dst,
		e.cut.Snapshot(),
		req.Group,
		e.member,
		replicatedstate.DefaultSnapshotArtifactChunkBytes,
		buf,
	)
	if err != nil {
		return clusterbackup.ConsistentGroupCut{}, err
	}
	return clusterbackup.ConsistentGroupCut{
		Cut:               gcut,
		SnapshotTimestamp: req.SnapshotTimestamp,
		CutTimestamp:      e.cutTS,
	}, nil
}

// BackupAndVerifyRestore coordinates a cluster-wide HLC-consistent backup across
// every active range into a real clusterbackup.BackupRepository, verifies the
// certificate & RestoreStagingPermit via VerifyRestoreArtifacts, and streams
// every restored accounts/ledger_entries artifact through VerifySnapshotArtifact
// to verify full conservation-of-money and ledger reconciliation out-of-band.
func (c *Cluster) BackupAndVerifyRestore(
	ctx context.Context,
	expectedTotal int64,
	expectedAccounts int,
	initialBalance int64,
) (rf3bench.BackupVerifyInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	started := time.Now()
	info := rf3bench.BackupVerifyInfo{ExpectedTotal: expectedTotal}

	// Pin consistent immutable LinearizableSnapshotCuts across all ranges under a brief cutover barrier,
	// then immediately release the barrier so live OLTP continues during out-of-band export & restore verify.
	c.cutoverMu.Lock()
	ranges := sortRangesByGroupKey(c.activeRangesSnapshot())
	snapTime := c.currentGateway().clock.Now()
	catGen := c.holder.Current().Generation()

	pinned := make([]*pinnedBackupExporter, len(ranges))
	var pinErr error
	for i, r := range ranges {
		cut, member, err := c.openRangeLeaderSnapshot(ctx, r)
		if err != nil {
			pinErr = fmt.Errorf("pin snapshot %s: %w", r.shardID, err)
			break
		}
		pinned[i] = &pinnedBackupExporter{cut: cut, cutTS: snapTime, member: member}
	}
	c.cutoverMu.Unlock()

	defer func() {
		for _, p := range pinned {
			if p != nil && p.cut != nil {
				_ = p.cut.Close()
			}
		}
	}()
	if pinErr != nil {
		info.Summary = pinErr.Error()
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, pinErr
	}

	backupDir := filepath.Join(c.rootDir, fmt.Sprintf("backup-verify-%d", started.UnixNano()))
	if err := os.MkdirAll(backupDir, 0o700); err != nil {
		return info, err
	}
	defer os.RemoveAll(backupDir)

	repo, err := clusterbackup.OpenBackupRepository(backupDir, clusterbackup.RepositoryLimits{
		MaxBackups:       4,
		MaxArtifacts:     max(len(ranges)*2, 64),
		MaxArtifactBytes: 64 << 20,
		MaxDiskBytes:     512 << 20,
	})
	if err != nil {
		return info, fmt.Errorf("OpenBackupRepository: %w", err)
	}
	defer repo.Close()

	opDigest := sha256.Sum256([]byte(fmt.Sprintf("rf3soak-backup-%d-%d", catGen, started.UnixNano())))
	info.OperationHex = hex.EncodeToString(opDigest[:8])
	info.SnapshotHLCWall = snapTime.WallTime
	info.SnapshotHLCLogic = snapTime.Logical
	info.RangesBackedUp = len(ranges)

	groups := make([]raftmember.GroupKey, len(ranges))
	sources := make([]clusterbackup.ConsistentArtifactSource, len(ranges))
	groupTable := make(map[raftmember.GroupKey]string, len(ranges))
	for i, r := range ranges {
		groups[i] = r.groupKey
		groupTable[r.groupKey] = r.table
		ts := snapTime
		sources[i] = clusterbackup.ConsistentArtifactSource{
			Group:        r.groupKey,
			SourceMember: pinned[i].member,
			Exporter:     pinned[i],
			ProbeClock: func(context.Context) (clusterbackup.ClockProbeResult, error) {
				return clusterbackup.ClockProbeResult{CommitClock: ts, AsOfFloor: ts, AsOfArmed: true}, nil
			},
		}
	}

	authority := clusterbackup.CatalogCut{
		Generation:       catGen,
		Digest:           sha256.Sum256([]byte(fmt.Sprintf("catalog-gen-%d-ranges-%d", catGen, len(ranges)))),
		PolicyGeneration: 5,
		Groups:           groups,
	}
	cc, err := repo.CollectConsistentLive(
		ctx,
		opDigest,
		authority,
		hlc.Timestamp{},
		sources,
		func(context.Context, []clusterbackup.GroupCut) error { return nil },
	)
	if err != nil {
		info.Summary = fmt.Sprintf("CollectConsistentLive failed: %v", err)
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, err
	}
	if err := clusterbackup.VerifyConsistentCertificate(cc); err != nil {
		info.Summary = fmt.Sprintf("VerifyConsistentCertificate failed: %v", err)
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, err
	}
	for _, gcut := range cc.Certificate.Groups {
		info.ArtifactBytes += gcut.ArtifactBytes
	}

	// Out-of-band restore artifact verification into a fresh target cluster identity.
	restoreID := sha256.Sum256(append([]byte("restore-"), opDigest[:]...))
	targetClusterID := c.domain.ClusterID
	targetClusterID[0] ^= 0xFF
	targetClusterInc := c.domain.ClusterIncarnation
	targetClusterInc[0] ^= 0xFF
	payloadBuf := make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
	permit, err := clusterbackup.VerifyRestoreArtifacts(
		ctx,
		cc.Certificate,
		restoreID,
		targetClusterID,
		targetClusterInc,
		clusterbackup.RestoreVerifyOptions{
			Source:           repo,
			MaxArtifactBytes: 64 << 20,
			MaxTotalBytes:    512 << 20,
			PayloadBuffer:    payloadBuf,
		},
	)
	if err != nil {
		info.Summary = fmt.Sprintf("VerifyRestoreArtifacts failed: %v", err)
		info.ElapsedMS = time.Since(started).Milliseconds()
		return info, err
	}
	info.PermitVerified = int(permit.Groups) == len(ranges)

	// Decode every accounts & ledger_entries row straight out of the verified backup
	// artifacts and prove the restored snapshot satisfies conservation-of-money!
	var (
		restoredAccounts []rf3bench.AccountRecord
		restoredLedgers  []rf3bench.LedgerRecord
	)
	for _, gcut := range cc.Certificate.Groups {
		table := groupTable[gcut.Group]
		if table != "accounts" && table != "ledger_entries" {
			continue
		}
		reader, err := repo.OpenBackupArtifact(ctx, cc.Certificate.Operation, gcut.Group)
		if err != nil {
			info.Summary = fmt.Sprintf("OpenBackupArtifact(%s): %v", table, err)
			info.ElapsedMS = time.Since(started).Milliseconds()
			return info, err
		}
		_, verifyErr := replicatedstate.VerifySnapshotArtifact(reader, replicatedstate.SnapshotArtifactCallbacks{
			PayloadBuffer: payloadBuf[:0],
			Rows: func(_ replicatedstate.SnapshotArtifactCheckpoint, rows replicatedstate.SnapshotArtifactRows) error {
				if rows.Table() != replicatedstate.SnapshotArtifactUser {
					return nil
				}
				it := rows.Iterator()
				for {
					_, val, ok := it.Next()
					if !ok {
						break
					}
					switch table {
					case "accounts":
						var acct rf3bench.AccountRecord
						if err := json.Unmarshal(val, &acct); err != nil {
							return err
						}
						restoredAccounts = append(restoredAccounts, acct)
					case "ledger_entries":
						var entry rf3bench.LedgerRecord
						if err := json.Unmarshal(val, &entry); err != nil {
							return err
						}
						restoredLedgers = append(restoredLedgers, entry)
					}
				}
				return nil
			},
		})
		closeErr := reader.Close()
		if verifyErr != nil || closeErr != nil {
			info.Summary = fmt.Sprintf("restore decode(%s): %v", table, errors.Join(verifyErr, closeErr))
			info.ElapsedMS = time.Since(started).Milliseconds()
			return info, errors.Join(verifyErr, closeErr)
		}
	}

	inv := rf3bench.EvaluateConsistencySnapshot(
		"backup_restore",
		time.Since(started).Milliseconds(),
		rf3bench.ConsistencySnapshot{
			Accounts:       restoredAccounts,
			LedgerEntries:  restoredLedgers,
			PendingIntents: 0,
			ActiveRanges:   len(ranges),
		},
		expectedAccounts,
		initialBalance,
		nil,
		nil,
	)
	info.RestoredAccounts = inv.AccountCount
	info.RestoredLedger = inv.LedgerCount
	info.RestoredTotal = inv.TotalBalance
	info.ConservationOK = inv.Passed && inv.TotalBalance == expectedTotal
	info.LedgerReconciled = inv.LedgerReconciled
	info.ElapsedMS = time.Since(started).Milliseconds()
	info.Summary = inv.Summary
	return info, nil
}
