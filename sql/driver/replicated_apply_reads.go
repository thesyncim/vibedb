//go:build !norepl

package driver

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	pb "go.etcd.io/raft/v3/raftpb"
)

// BeginRangeSplitCapture installs or recovers the exact source transition log.
func (a *ReplicatedApply) BeginRangeSplitCapture(partitioner *replapply.Partitioner) (*replapply.SourceCapture, error) {
	return replapply.BeginRangeSplitCapture(a.replApplyHost(), partitioner)
}

// RangeSplitSourceCut returns one coherent apply cut and optional capture head.
func (a *ReplicatedApply) RangeSplitSourceCut(ancestor *replapply.SourceCaptureDescriptor) (*replapply.ReadSnapshot, uint64, error) {
	return replapply.RangeSplitSourceCut(a.replApplyHost(), ancestor)
}

func rangeSplitCaptureHeadAtLocked(
	capture *replapply.SourceCapture, state replapply.State, ancestor replapply.SourceCaptureDescriptor,
) (uint64, error) {
	return replapply.RangeSplitCaptureHeadAt(capture, state, ancestor)
}

// PointReadInto serves one dense relation from an exact replicated publication cut.
func (a *ReplicatedApply) PointReadInto(
	relation replapply.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
) (replapply.PointReadResult, error) {
	return a.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, nil)
}

// PointReadAdmittedInto is PointReadInto with the machine's exact response admission.
func (a *ReplicatedApply) PointReadAdmittedInto(
	relation replapply.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
	admission replapply.PointReadAdmission,
) (replapply.PointReadResult, error) {
	return replicatedApplyRead(a, false, func() (replapply.PointReadResult, error) {
		return a.machine.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, admission)
	})
}

// TransactionRecoveryReadInto forwards the closed hidden-state recovery read.
func (a *ReplicatedApply) TransactionRecoveryReadInto(
	request replapply.TransactionRecoveryReadRequest,
	records []replapply.TransactionRecoveryRecord,
	payload []byte,
) (replapply.TransactionRecoveryReadResult, error) {
	return replicatedApplyRead(a, false, func() (replapply.TransactionRecoveryReadResult, error) {
		return a.machine.TransactionRecoveryReadInto(request, records, payload)
	})
}

func replicatedApplyRead[R any](a *ReplicatedApply, activeOnly bool, fn func() (R, error)) (R, error) {
	return replapply.ApplyRead(a.replApplyHost(), activeOnly, fn)
}

// RequestLedgerReadInto forwards one full-key hidden request-ledger read.
func (a *ReplicatedApply) RequestLedgerReadInto(
	request replapply.RequestLedgerReadRequest,
	dst []byte,
) (replapply.RequestLedgerReadResult, error) {
	return replicatedApplyRead(a, false, func() (replapply.RequestLedgerReadResult, error) {
		return a.machine.RequestLedgerReadInto(request, dst)
	})
}

// DataReadCutInto captures a data-only cut under the live apply and activation fences.
func (a *ReplicatedApply) DataReadCutInto(
	relations []replapply.RelationID, minimumApplied uint64, dst *replapply.DataReadCut,
) error {
	_, err := replicatedApplyRead(a, true, func() (struct{}, error) {
		return struct{}{}, a.machine.DataReadCutInto(relations, minimumApplied, dst)
	})
	return err
}

// CommittedReadCutInto is DataReadCutInto of every relation under read's intent rule.
func (a *ReplicatedApply) CommittedReadCutInto(
	read replapply.CommittedRead, minimumApplied uint64, dst *replapply.DataReadCut,
) error {
	_, err := replicatedApplyRead(a, true, func() (struct{}, error) {
		return struct{}{}, a.machine.CommittedReadCutInto(read, minimumApplied, dst)
	})
	return err
}

// ArmAsOf arms the state machine's before-image history window.
func (a *ReplicatedApply) ArmAsOf() (hlc.Timestamp, error) {
	return replicatedApplyRead(a, true, func() (hlc.Timestamp, error) {
		return a.machine.ArmAsOf()
	})
}

// AsOfFloor reports the state machine's before-image history floor and armed state.
func (a *ReplicatedApply) AsOfFloor() (hlc.Timestamp, bool) {
	type res struct {
		ts    hlc.Timestamp
		armed bool
	}
	v, err := replicatedApplyRead(a, true, func() (res, error) {
		ts, armed := a.machine.AsOfFloor()
		return res{ts: ts, armed: armed}, nil
	})
	if err != nil {
		return hlc.Timestamp{}, false
	}
	return v.ts, v.armed
}

// DataReadCutAsOfInto captures a timestamped historical cut at at.
func (a *ReplicatedApply) DataReadCutAsOfInto(
	relations []replapply.RelationID, at hlc.Timestamp, minimumApplied uint64, dst *replapply.AsOfReadCut,
) error {
	_, err := replicatedApplyRead(a, true, func() (struct{}, error) {
		return struct{}{}, a.machine.DataReadCutAsOfInto(relations, at, minimumApplied, dst)
	})
	return err
}

// SnapshotArtifactCut captures one coherent, read-only cut for streaming snapshot export.
func (a *ReplicatedApply) SnapshotArtifactCut() (*replapply.ReadSnapshot, error) {
	return replapply.SnapshotArtifactCut(a.replApplyHost())
}

// SnapshotArtifactCutAt is the live-backup source boundary requiring minimumApplied.
func (a *ReplicatedApply) SnapshotArtifactCutAt(minimumApplied uint64) (*replapply.ReadSnapshot, error) {
	return replapply.SnapshotArtifactCutAt(a.replApplyHost(), minimumApplied)
}

// RangeSplitSnapshot returns the same coherent full apply cut for range splits.
func (a *ReplicatedApply) RangeSplitSnapshot() (*replapply.ReadSnapshot, error) {
	return replapply.SnapshotArtifactCut(a.replApplyHost())
}

// RangeSplitRelationManifestDigest returns the machine-authenticated logical relation bundle identity.
func (a *ReplicatedApply) RangeSplitRelationManifestDigest() ([sha256.Size]byte, error) {
	return replapply.ApplyRead(a.replApplyHost(), false, func() ([sha256.Size]byte, error) {
		return a.machine.RelationManifestDigest()
	})
}

// SchemaApplyContractDigest returns the exact replicated command/result contract digest.
func (a *ReplicatedApply) SchemaApplyContractDigest() ([sha256.Size]byte, error) {
	return replapply.ApplyRead(a.replApplyHost(), false, func() ([sha256.Size]byte, error) {
		return a.machine.ApplyContractDigest()
	})
}

// RangeSplitCaptureCount is an O(1) recovery guard for a persisted capture descriptor.
func (a *ReplicatedApply) RangeSplitCaptureCount() (uint64, error) {
	return replapply.RangeSplitCaptureCount(a.replApplyHost())
}

// ActiveRangeSplitCapture returns the currently attached split capture when matching partitioner.
func (a *ReplicatedApply) ActiveRangeSplitCapture(partitioner *replapply.Partitioner) (*replapply.SourceCapture, error) {
	return replapply.ActiveRangeSplitCapture(a.replApplyHost(), partitioner)
}

// ReclaimRetiredSplitCapture removes one bounded batch of records from the retired capture table.
func (a *ReplicatedApply) ReclaimRetiredSplitCapture(header [32]byte, sourceOwnershipEpoch uint64, limit int) (bool, error) {
	return replapply.ReclaimRetiredSplitCapture(a.replApplyHost(), header, sourceOwnershipEpoch, limit)
}

// RangeSplitCaptureHeaderDigest verifies the persisted split capture header against partitioner.
func (a *ReplicatedApply) RangeSplitCaptureHeaderDigest(partitioner *replapply.Partitioner) ([32]byte, bool, error) {
	return replapply.RangeSplitCaptureHeaderDigest(a.replApplyHost(), partitioner)
}

// BuildBundleSnapshotBase captures and certifies the bundle snapshot base.
func (a *ReplicatedApply) BuildBundleSnapshotBase() (*pb.Snapshot, replapply.SnapshotArtifactManifest, error) {
	return replapply.BuildBundleSnapshotBase(a.replApplyHost())
}
