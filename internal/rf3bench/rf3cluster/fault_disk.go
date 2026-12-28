package rf3cluster

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/rf3bench"
)

// InjectDiskPressureENOSPC drives the cluster's resourceguard.DiskSpaceGuard
// through a full Normal -> SoftPressure -> HardReserve -> Normal ENOSPC cycle:
//   - SoftPressure: rejects bulk writes with retryable SQLSTATE 53100, triggers
//     live WAL/checkpoint reclamation hooks, and keeps user DML admitted.
//   - HardReserve: rejects user DML/DDL writes cleanly with retryable SQLSTATE
//     53100 (ErrDiskHardReserve) while reads, Raft WAL appends, checkpoints,
//     reclamation, and 3/3 quorum heartbeats remain 100% alive.
//   - Normal: clears pressure past hysteresis and proves live user writes
//     immediately resume succeeding with zero corruption or wedged state.
func (c *Cluster) InjectDiskPressureENOSPC(ctx context.Context, hold time.Duration) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	target := rf3bench.FaultTargetInfo{Target: "cluster-disk-guard"}
	if c.diskGuard == nil || c.diskProbe == nil {
		return target, errors.New("rf3cluster: disk space guard not configured")
	}

	// Always restore disk headroom to Normal on exit so cancellation or error
	// can never leave the cluster wedged in HardReserve.
	defer func() {
		c.diskProbe.setNormal()
		c.diskGuard.Refresh()
	}()

	beforeSnap := c.diskGuard.Snapshot()

	// Phase 1: Normal -> SoftPressure.
	c.diskProbe.setSoftPressure()
	c.diskGuard.Refresh()
	if got := c.diskGuard.Tier(); got != resourceguard.DiskTierSoftPressure {
		return target, fmt.Errorf("expected DiskTierSoftPressure, got %s", got)
	}
	bulkErr := c.diskGuard.AdmitBulkWrite()
	if err := verifyDiskPressure53100(bulkErr, resourceguard.ErrDiskSoftPressure, "soft_pressure bulk write"); err != nil {
		return target, err
	}
	if err := c.diskGuard.AdmitUserWrite(); err != nil {
		return target, fmt.Errorf("user write rejected prematurely in SoftPressure: %w", err)
	}
	softSnap := c.diskGuard.Snapshot()
	if softSnap.ReclaimTriggers <= beforeSnap.ReclaimTriggers {
		return target, fmt.Errorf("OnReclaim hook did not fire in SoftPressure (before=%d after=%d)",
			beforeSnap.ReclaimTriggers, softSnap.ReclaimTriggers)
	}

	// Phase 2: SoftPressure -> HardReserve.
	c.diskProbe.setHardReserve()
	c.diskGuard.Refresh()
	if got := c.diskGuard.Tier(); got != resourceguard.DiskTierHardReserve {
		return target, fmt.Errorf("expected DiskTierHardReserve, got %s", got)
	}
	if err := verifyDiskPressure53100(c.diskGuard.AdmitUserWrite(), resourceguard.ErrDiskHardReserve, "hard_reserve guard AdmitUserWrite"); err != nil {
		return target, err
	}
	if err := c.diskGuard.AdmitCriticalWrite(); err != nil {
		return target, fmt.Errorf("critical write rejected in HardReserve: %w", err)
	}

	// Verify live distributed transfer, batch upsert, and gateway SQL Exec all
	// fail cleanly with retryable SQLSTATE 53100 (ErrDiskHardReserve).
	probeCtx, cancelProbe := context.WithTimeout(ctx, 5*time.Second)
	defer cancelProbe()

	transferOutcome, transferErr := c.ExecuteTransfer(probeCtx, rf3bench.TransferOp{
		TransferID:  "enospc-probe-transfer",
		FromAccount: "acct-00000",
		ToAccount:   "acct-00001",
		Amount:      1,
		Seq:         1,
	})
	if transferOutcome != rf3bench.TransferOutcomeAbortedDiskFull {
		return target, fmt.Errorf("ExecuteTransfer under HardReserve outcome=%v err=%v, want TransferOutcomeAbortedDiskFull", transferOutcome, transferErr)
	}
	if err := verifyDiskPressure53100(transferErr, resourceguard.ErrDiskHardReserve, "hard_reserve ExecuteTransfer"); err != nil {
		return target, err
	}

	batchErr := c.BatchUpsertCustomers(probeCtx, []rf3bench.CustomerRecord{
		{ID: "cust-00000", Name: "Customer 00000", Tier: "gold", Version: 1},
	})
	if err := verifyDiskPressure53100(batchErr, resourceguard.ErrDiskHardReserve, "hard_reserve BatchUpsertCustomers"); err != nil {
		return target, err
	}

	authCtx, err := c.authContext(probeCtx)
	if err != nil {
		return target, err
	}
	_, execErr := c.executor.Exec(authCtx, gateway.Query{
		SQL: `UPDATE customers SET tier = 'gold' WHERE id = 'cust-00000'`,
	})
	if err := verifyDiskPressure53100(execErr, resourceguard.ErrDiskHardReserve, "hard_reserve gateway.Exec"); err != nil {
		return target, err
	}

	// Reads must continue succeeding cleanly while user writes are fenced by HardReserve.
	// Retry briefly only if a pre-existing in-flight 2PC transaction still holds a
	// transient intent on acct-00000 while finishing its commit/release.
	var readErr error
	for attempt := 0; attempt < 10; attempt++ {
		_, _, readErr = c.PointReadAccount(probeCtx, "acct-00000")
		if readErr == nil {
			break
		}
		if !errors.Is(readErr, gateway.ErrReplicatedReadIntentActive) {
			return target, fmt.Errorf("PointReadAccount failed during HardReserve: %w", readErr)
		}
		select {
		case <-probeCtx.Done():
			return target, fmt.Errorf("PointReadAccount timed out waiting for in-flight intent during HardReserve: %w", probeCtx.Err())
		case <-time.After(15 * time.Millisecond):
		}
	}
	if readErr != nil {
		return target, fmt.Errorf("PointReadAccount remained blocked by active intent during HardReserve: %w", readErr)
	}

	// Prove critical Raft WAL appends (catalog checkpoint publication through
	// NodeSubmissionSequencer), checkpoint reclamation, and quorum heartbeats
	// stay 100% alive under HardReserve.
	for i := 0; i < rf3Voters; i++ {
		node := c.nodes[i]
		node.mu.Lock()
		store := node.store
		down := node.down
		node.mu.Unlock()
		if down || store == nil {
			return target, fmt.Errorf("node-%d unexpectedly down during HardReserve", i+1)
		}
		if cpErr := store.CheckpointDescriptorCatalog(); cpErr != nil {
			return target, fmt.Errorf("node-%d critical CheckpointDescriptorCatalog failed during HardReserve: %w", i+1, cpErr)
		}
		if gcErr := store.ReclaimCheckpoints(); gcErr != nil {
			return target, fmt.Errorf("node-%d critical ReclaimCheckpoints failed during HardReserve: %w", i+1, gcErr)
		}
		if recErr := store.StartReclaimDeadNodeLogPrefix(); recErr != nil && !errors.Is(recErr, raftstore.ErrBounds) {
			return target, fmt.Errorf("node-%d critical StartReclaimDeadNodeLogPrefix failed during HardReserve: %w", i+1, recErr)
		}
	}
	if healthErr := c.WaitClusterHealthy(probeCtx); healthErr != nil {
		return target, fmt.Errorf("cluster quorum unhealthy during HardReserve: %w", healthErr)
	}

	// Hold HardReserve briefly so concurrent OLTP workers actively encounter
	// retryable 53100 rejections while Raft heartbeats continue running.
	effectiveHold := max(hold, 80*time.Millisecond)
	holdTimer := time.NewTimer(effectiveHold)
	select {
	case <-holdTimer.C:
	case <-ctx.Done():
		holdTimer.Stop()
	}

	// Phase 3: HardReserve -> Normal recovery past hysteresis.
	c.diskProbe.setNormal()
	c.diskGuard.Refresh()
	if got := c.diskGuard.Tier(); got != resourceguard.DiskTierNormal {
		return target, fmt.Errorf("expected DiskTierNormal after space freed, got %s", got)
	}
	if err := c.diskGuard.AdmitUserWrite(); err != nil {
		return target, fmt.Errorf("AdmitUserWrite still failing after recovery: %w", err)
	}
	if err := c.diskGuard.AdmitBulkWrite(); err != nil {
		return target, fmt.Errorf("AdmitBulkWrite still failing after recovery: %w", err)
	}

	// Prove live 2PC user writes immediately resume succeeding post-recovery
	// (retrying briefly on retriable 40001 write conflicts with live workers).
	recCtx, cancelRec := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancelRec()
	var recoveryErr error
	for attempt := 0; attempt < 8; attempt++ {
		recoveryErr = c.BatchUpsertCustomers(recCtx, []rf3bench.CustomerRecord{
			{ID: "cust-00000", Name: "Customer 00000", Tier: "platinum", Version: time.Now().UnixNano()},
		})
		if recoveryErr == nil {
			break
		}
		if !isConflictError(recoveryErr) {
			return target, fmt.Errorf("live user write failed to resume after ENOSPC recovery: %w", recoveryErr)
		}
		select {
		case <-recCtx.Done():
			return target, fmt.Errorf("live user write recovery timed out: %w", recCtx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if recoveryErr != nil {
		return target, fmt.Errorf("live user write conflicted through all retries after ENOSPC recovery: %w", recoveryErr)
	}

	afterSnap := c.diskGuard.Snapshot()
	return rf3bench.FaultTargetInfo{
		Target: "cluster-disk-guard",
		Details: map[string]string{
			"transitions":        "normal->soft_pressure->hard_reserve->normal",
			"sqlstate":           resourceguard.SQLStateDiskFull,
			"hold_ms":            fmt.Sprintf("%d", effectiveHold.Milliseconds()),
			"user_rejections":    fmt.Sprintf("%d", afterSnap.UserRejections-beforeSnap.UserRejections),
			"bulk_rejections":    fmt.Sprintf("%d", afterSnap.BulkRejections-beforeSnap.BulkRejections),
			"reclaim_triggers":   fmt.Sprintf("%d", afterSnap.ReclaimTriggers-beforeSnap.ReclaimTriggers),
			"critical_wal_alive": "true",
			"recovery_write_ok":  "true",
		},
	}, nil
}

func verifyDiskPressure53100(err error, wantSentinel error, label string) error {
	if err == nil {
		return fmt.Errorf("%s: succeeded unexpectedly, want %v", label, wantSentinel)
	}
	if !errors.Is(err, wantSentinel) {
		return fmt.Errorf("%s: err=%v, want errors.Is(_, %v)", label, err, wantSentinel)
	}
	if !errors.Is(err, resourceguard.ErrDiskWatermarkExceeded) {
		return fmt.Errorf("%s: err=%v does not unwrap to ErrDiskWatermarkExceeded", label, err)
	}
	var coded interface {
		SQLState() string
		Retryable() bool
	}
	if !errors.As(err, &coded) {
		return fmt.Errorf("%s: err=%v missing SQLState()/Retryable() contract", label, err)
	}
	if coded.SQLState() != resourceguard.SQLStateDiskFull || !coded.Retryable() {
		return fmt.Errorf("%s: SQLState=%q Retryable=%t, want %q/true",
			label, coded.SQLState(), coded.Retryable(), resourceguard.SQLStateDiskFull)
	}
	return nil
}

// CrashWithTornWALAndRestartNode simulates sudden power loss on a single
// non-quorum-breaking RF3 node: stops the node, appends torn trailing bytes to
// its active seglog Raft WAL segment file on disk, holds the node offline while
// the surviving 2/3 quorum continues committing live OLTP writes, reopens
// NodeStore verifying seglog truncates the torn tail cleanly without losing any
// committed entry, and waits for full replica catch-up across all active ranges.
func (c *Cluster) CrashWithTornWALAndRestartNode(
	ctx context.Context,
	nodeIdx int,
	hold time.Duration,
	seq uint64,
) (rf3bench.FaultTargetInfo, error) {
	c.faultOpMu.Lock()
	defer c.faultOpMu.Unlock()

	nodeIdx = normalizeNodeIdx(nodeIdx)
	targetName := fmt.Sprintf("node-%d", nodeIdx+1)
	node := c.nodes[nodeIdx]

	releaseHold := c.holdCheckpoints()
	defer releaseHold()

	if err := c.stopNode(nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("stop %s: %w", targetName, err)
	}

	// Ensure surviving 2/3 quorum serves all ranges while nodeIdx is offline.
	if err := c.ensureQuorumFailover(ctx); err != nil {
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, err
	}

	// Locate the exact active Raft WAL segment from seglog META and append a
	// realistic power-loss torn tail before reopening from disk.
	activeSegPath, activeCapacity, locErr := locateActiveRaftWALSegment(node.storeDir)
	if locErr != nil {
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("locate active WAL on %s: %w", targetName, locErr)
	}
	origSize, tornBytes, tornPattern, tearErr := injectTornRaftWALTail(activeSegPath, activeCapacity, seq)
	if tearErr != nil {
		_ = c.restartNodeFromDisk(context.Background(), nodeIdx)
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("inject torn WAL tail on %s: %w", targetName, tearErr)
	}

	if hold > 0 {
		timer := time.NewTimer(hold)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}

	restartCtx, cancelRestart := context.WithTimeout(context.WithoutCancel(ctx), 25*time.Second)
	defer cancelRestart()
	recoveredSize, err := c.restartNodeFromDiskWithWALCheck(restartCtx, nodeIdx, activeSegPath)
	if err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("torn-WAL restart %s (%s): %w", targetName, tornPattern, err)
	}
	tailTruncated := tornBytes == 0 || (recoveredSize >= 0 && recoveredSize <= origSize)
	if !tailTruncated {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf(
			"torn WAL tail was not truncated on %s: orig=%d torn=%d recovered=%d",
			targetName, origSize, tornBytes, recoveredSize,
		)
	}

	if err := c.waitNodeCaughtUp(restartCtx, nodeIdx); err != nil {
		return rf3bench.FaultTargetInfo{Target: targetName}, fmt.Errorf("catchup after torn-WAL restart %s: %w", targetName, err)
	}

	return rf3bench.FaultTargetInfo{
		Target: targetName,
		Details: map[string]string{
			"active_segment":  filepath.Base(activeSegPath),
			"torn_pattern":    tornPattern,
			"orig_bytes":      fmt.Sprintf("%d", origSize),
			"torn_bytes":      fmt.Sprintf("%d", tornBytes),
			"recovered_bytes": fmt.Sprintf("%d", recoveredSize),
			"tail_truncated":  fmt.Sprintf("%t", tailTruncated),
			"hold_ms":         fmt.Sprintf("%d", hold.Milliseconds()),
			"ranges_reopened": fmt.Sprintf("%d", len(c.activeRangesSnapshot())),
		},
	}, nil
}

// locateActiveRaftWALSegment reads the dual-slot seglog META file inside a
// stopped NodeStore's log directory to find the exact active segment-*.dat
// path and its immutable segment capacity.
func locateActiveRaftWALSegment(storeDir string) (string, uint64, error) {
	const (
		slotBytes       = 4096
		slotCRCOffset   = slotBytes - 4
		activeDescStart = 184
	)
	metaPath := filepath.Join(storeDir, "log", "META")
	f, err := os.Open(metaPath)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()

	var (
		slotBuf        [slotBytes]byte
		bestGen        uint64
		bestFileID     [16]byte
		bestCapacity   uint64
		foundValidSlot bool
	)
	for slot := 0; slot < 2; slot++ {
		if _, err := f.ReadAt(slotBuf[:], int64(slot*slotBytes)); err != nil {
			continue
		}
		if string(slotBuf[:8]) != "VDBSMETA" {
			continue
		}
		wantCRC := binary.LittleEndian.Uint32(slotBuf[slotCRCOffset:])
		if crc32c.Checksum(slotBuf[:slotCRCOffset]) != wantCRC {
			continue
		}
		gen := binary.LittleEndian.Uint64(slotBuf[16:24])
		var fileID [16]byte
		copy(fileID[:], slotBuf[activeDescStart:activeDescStart+16])
		capBytes := binary.LittleEndian.Uint64(slotBuf[activeDescStart+72 : activeDescStart+80])
		if gen == 0 || fileID == ([16]byte{}) || capBytes == 0 {
			continue
		}
		if !foundValidSlot || gen > bestGen {
			foundValidSlot = true
			bestGen = gen
			bestFileID = fileID
			bestCapacity = capBytes
		}
	}
	if !foundValidSlot {
		return "", 0, fmt.Errorf("no valid seglog META slot in %s", metaPath)
	}
	segPath := filepath.Join(storeDir, "log", "segment-"+hex.EncodeToString(bestFileID[:])+".dat")
	if _, err := os.Stat(segPath); err != nil {
		return "", 0, err
	}
	return segPath, bestCapacity, nil
}

// injectTornRaftWALTail appends realistic power-loss torn trailing bytes to the
// EOF of a stopped node's active seglog WAL segment while staying within
// capacity, cycling across partial-header and zero-filled EOF growth patterns.
func injectTornRaftWALTail(segPath string, capacity uint64, seq uint64) (origSize int64, tornBytes int64, pattern string, err error) {
	info, err := os.Stat(segPath)
	if err != nil {
		return 0, 0, "", err
	}
	origSize = info.Size()
	if origSize < 0 || uint64(origSize) >= capacity {
		return origSize, 0, "at_capacity_skip", nil
	}
	avail := capacity - uint64(origSize)

	var scratch [512]byte
	var payload []byte
	switch seq % 3 {
	case 0:
		n := int(min(avail, 23))
		payload = scratch[:n]
		if n >= 8 {
			binary.LittleEndian.PutUint32(payload[0:4], 512) // claimed wave length
			binary.LittleEndian.PutUint16(payload[4:6], 1)   // RecordWave
			binary.LittleEndian.PutUint16(payload[6:8], 1)   // canonicalFormatMarker
		}
		for i := 8; i < n; i++ {
			payload[i] = 0xA5
		}
		pattern = "partial_header_23b"
	case 1:
		if avail >= 512 {
			payload = scratch[:512] // all zeros: simulated inode EOF growth before payload flush
			pattern = "zero_eof_growth_512b"
		} else {
			n := int(min(avail, 23))
			payload = scratch[:n]
			pattern = "zero_eof_short"
		}
	default:
		if avail >= 512 {
			payload = scratch[:512]
			binary.LittleEndian.PutUint32(payload[0:4], 512)
			binary.LittleEndian.PutUint16(payload[4:6], 1)
			binary.LittleEndian.PutUint16(payload[6:8], 1)
			payload[8], payload[9], payload[10], payload[11] = 0xDE, 0xAD, 0xBE, 0xEF
			// Remaining bytes [12:512] stay zeroed: torn header + unwritten payload tail.
			pattern = "partial_header_zero_payload_512b"
		} else {
			n := int(min(avail, 23))
			payload = scratch[:n]
			for i := range payload {
				payload[i] = 0x5A
			}
			pattern = "partial_header_short"
		}
	}

	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return origSize, 0, pattern, err
	}
	n, writeErr := f.Write(payload)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return origSize, 0, pattern, err
	}
	return origSize, int64(n), pattern, nil
}
