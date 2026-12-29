package durable

import "github.com/thesyncim/vibedb/internal/storeio"

// CheckpointGroupFaultPhaseForFacadeTest names one post-I/O crash seam for
// cross-package recovery qualification; production code must never install it.
type CheckpointGroupFaultPhaseForFacadeTest uint8

const (
	CheckpointGroupFaultAfterPrepareAppendForFacadeTest CheckpointGroupFaultPhaseForFacadeTest = iota + 1
	CheckpointGroupFaultAfterDecisionAppendForFacadeTest
	CheckpointGroupFaultAfterJournalSyncForFacadeTest
	CheckpointGroupFaultAfterMarkerSyncForFacadeTest
	CheckpointGroupFaultAfterCertificateWriteForFacadeTest
	CheckpointGroupFaultAfterCertificateSyncForFacadeTest
	CheckpointGroupFaultAfterPhysicalCheckpointForFacadeTest
)

var checkpointGroupFacadePoints = [...]checkpointGroupFaultPoint{
	CheckpointGroupFaultAfterPrepareAppendForFacadeTest:      checkpointGroupAfterPrepareAppend,
	CheckpointGroupFaultAfterDecisionAppendForFacadeTest:     checkpointGroupAfterDecisionAppend,
	CheckpointGroupFaultAfterJournalSyncForFacadeTest:        checkpointGroupAfterJournalSync,
	CheckpointGroupFaultAfterMarkerSyncForFacadeTest:         checkpointGroupAfterMarkerSync,
	CheckpointGroupFaultAfterCertificateWriteForFacadeTest:   checkpointGroupAfterCertificateWrite,
	CheckpointGroupFaultAfterCertificateSyncForFacadeTest:    checkpointGroupAfterCertificateSync,
	CheckpointGroupFaultAfterPhysicalCheckpointForFacadeTest: checkpointGroupAfterPhysicalCheckpoint,
}

func installOneShotCheckpointGroupFault(point checkpointGroupFaultPoint) (func() bool, func()) {
	previous, didFire := checkpointGroupFaultHook, false
	checkpointGroupFaultHook = func(p checkpointGroupFaultPoint) error {
		if !didFire && p == point {
			didFire = true
			return ErrCommitOutcomeUnknown
		}
		return nil
	}
	return func() bool { return didFire }, func() { checkpointGroupFaultHook = previous }
}

// InstallCheckpointGroupFaultForFacadeTest fails once after the selected phase.
func InstallCheckpointGroupFaultForFacadeTest(phase CheckpointGroupFaultPhaseForFacadeTest) (func() bool, func()) {
	if int(phase) >= len(checkpointGroupFacadePoints) || checkpointGroupFacadePoints[phase] == 0 {
		return func() bool { return false }, func() {}
	}
	return installOneShotCheckpointGroupFault(checkpointGroupFacadePoints[phase])
}

// InstallTxnMarkerSyncFaultForFacadeTest fails the next minted marker's first Sync.
func InstallTxnMarkerSyncFaultForFacadeTest() func() {
	previous := databaseTxnAfterMintHook
	databaseTxnAfterMintHook = func(l *TxnLog) {
		fm := storeio.NewFaultTxnMarker(l.marker)
		fm.Program(storeio.TxnMarkerFaultPlan{Phase: storeio.TxnMarkerFaultSyncError, SyncIndex: 0})
	}
	return func() { databaseTxnAfterMintHook = previous }
}

// InstallCheckpointGroupDecisionAppendFaultForFacadeTest fails the next decision append.
func InstallCheckpointGroupDecisionAppendFaultForFacadeTest() func() {
	_, restore := installOneShotCheckpointGroupFault(checkpointGroupAfterDecisionAppend)
	return restore
}

// InstallCheckpointGroupInitialCertificatePostRenameFaultForFacadeTest fails
// the next initial certificate rename barrier.
func InstallCheckpointGroupInitialCertificatePostRenameFaultForFacadeTest() func() {
	_, restore := installOneShotCheckpointGroupFault(checkpointGroupAfterCertificateRename)
	return restore
}

// InstallJournalFaultForSessionLifecycleTest wraps one live table's journal for
// cross-package recovery qualification tests.
func (collection *Table) InstallJournalFaultForSessionLifecycleTest(plan storeio.JournalFaultPlan) *storeio.FaultJournal {
	if collection == nil || collection.journal == nil {
		return nil
	}
	fault := storeio.NewFaultJournal(collection.journal)
	fault.Program(plan)
	return fault
}

// InstallMarkerFaultForSessionLifecycleTest wraps an already-minted marker for
// cross-package replicated-state crash qualification tests.
func (log *TxnLog) InstallMarkerFaultForSessionLifecycleTest(plan storeio.TxnMarkerFaultPlan) *storeio.FaultTxnMarker {
	if log == nil || log.marker == nil {
		return nil
	}
	fault := storeio.NewFaultTxnMarker(log.marker)
	fault.Program(plan)
	return fault
}
