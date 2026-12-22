package replicatedstate

import (
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	// ErrReadBehind reports that the exact local publication has not reached
	// the caller's explicit applied-index floor.
	ErrReadBehind = errors.New("replicatedstate: publication is below read floor")
	// ErrReadBufferBound reports that the caller-provided response ceiling is
	// smaller than the frozen maximum value size of the selected relation.
	ErrReadBufferBound = errors.New("replicatedstate: point-read response bound is too small")
	// ErrPointReadNotAdmitted reports that the caller's PointReadAdmission
	// refused the located value before any of it was copied. The machine is
	// not poisoned; the caller maps it to its own resource refusal.
	ErrPointReadNotAdmitted = durable.ErrReadNotAdmitted
)

// PointReadAdmission charges a point read for the exact value it is about to
// copy; see durable.ReadAdmission.
type PointReadAdmission = durable.ReadAdmission

// PointReadAdmissionScratchBytes is the fixed decode scratch an admitted
// point read uses before the exact charge; see durable.ReadAdmissionScratchBytes.
const PointReadAdmissionScratchBytes = durable.ReadAdmissionScratchBytes

// PointReadResult is one detached byte-native lookup from a coherent bundle
// cut. Empty is meaningful when Found is true; missing is represented only by
// Found=false. Value is owned by the caller through dst.
type PointReadResult struct {
	Fence SnapshotFence
	Found bool
	Value []byte
}

// PointReadInto reads the hidden intent and selected row under the machine's
// publication read lock. Every table is exclusively mutated by this
// machine, so independent live reads can share the lock while both still
// belong to the same completed applied state. No detached snapshot escapes and
// no physical checkpoint is needed to materialize one.
// The minimum is an applied-index contract, never a wall-clock staleness claim.
func (m *Machine) PointReadInto(
	relation replication.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
) (PointReadResult, error) {
	return m.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, nil)
}

// PointReadAdmittedInto is PointReadInto with an exact response admission:
// once the row is located, admission receives its value length before the
// value is copied. A refusal returns ErrPointReadNotAdmitted without copying
// and without poisoning the machine. A nil admission makes this PointReadInto.
func (m *Machine) PointReadAdmittedInto(
	relation replication.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
	admission PointReadAdmission,
) (PointReadResult, error) {
	if m == nil || relation == 0 || int(relation) > len(m.relations) ||
		len(key) == 0 || minimumApplied == 0 || maxValueBytes < 0 {
		return PointReadResult{}, ErrInvalidTable
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return PointReadResult{}, err
	}
	selected := m.relations[int(relation)-1]
	if selected.id != relation || len(key) > selected.target.Limits.MaxKeyBytes {
		return PointReadResult{}, ErrInvalidTable
	}
	if !relationOwnsPoint(selected, key, m.state.Binding.OwnedRange) {
		return PointReadResult{}, ErrWrongBinding
	}
	// Admission precedes snapshot acquisition and payload materialization.
	if maxValueBytes < selected.target.Limits.MaxDocumentBytes {
		return PointReadResult{}, ErrReadBufferBound
	}
	if m.publication.Applied < minimumApplied {
		return PointReadResult{}, ErrReadBehind
	}
	// Apply and activation hold m.mu until the entire bundle is published. The
	// live primary router includes acknowledged overlay mutations even when
	// the rooted physical graph still belongs to an older checkpoint. When the
	// machine exclusively owns its tables via CheckpointGroup and tracks
	// zero active intent rows, no intent key can exist in system.Table.
	if m.checkpointGroup == nil || m.state.TransactionIntentRows != 0 {
		owner, blocked, intentErr := lookupTransactionIntentOwner(
			pointSnapshot{live: m.system.Table}, relation, key,
		)
		if intentErr != nil {
			return PointReadResult{}, m.fail(intentErr)
		}
		if blocked {
			return PointReadResult{}, &TransactionIntentActiveError{Owner: owner, Wait: m.waitForIntentKey(relation, key)}
		}
	}
	value, found, err := selected.target.Table.AppendRawAdmitted(dst[:0], key, admission)
	if err != nil {
		if errors.Is(err, ErrPointReadNotAdmitted) {
			return PointReadResult{}, err
		}
		return PointReadResult{}, m.fail(err)
	}
	if len(value) > maxValueBytes {
		return PointReadResult{}, ErrReadBufferBound
	}
	result := PointReadResult{
		Fence: SnapshotFence{
			Binding: m.state.Binding, RelationManifestDigest: m.manifestDigest,
			ReplicaSetVersion: m.publication.ReplicaSetVersion,
			Applied:           m.state.Applied, LastTerm: m.state.LastTerm,
			LastEntryDigest:    m.state.LastEntryDigest,
			DataChainDigest:    m.state.DataChainDigest,
			SnapshotBaseDigest: m.state.SnapshotBaseDigest,
		},
		Found: found, Value: value,
	}
	return result, nil
}

// relationOwnsPoint fails closed after a split whenever a relation's key
// grammar cannot prove the mapped placement point. Range-less validators are
// safe only while the group still owns the complete keyspace; retaining that
// compatibility keeps unsplit global-index images readable without allowing a
// narrowed source to serve keys that may belong to a child.
func relationOwnsPoint(
	relation relationTable,
	key []byte,
	owned distribution.KeyRange,
) bool {
	validator, ok := relation.target.Validator.(OwnershipPointValidator)
	if ok {
		return validator.ValidatePointOwnership(key, owned) == MutationValidationAccept
	}
	return completeOwnershipRange(owned)
}

func completeOwnershipRange(owned distribution.KeyRange) bool {
	return owned.Start == (distribution.KeyspacePoint{}) && owned.End.Max &&
		owned.End.Point == (distribution.KeyspacePoint{})
}
