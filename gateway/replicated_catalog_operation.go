package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	vibejson "github.com/thesyncim/vibejson"
)

const (
	// An operation row carries its immutable plan intent and at most one
	// kind-specific opaque field: a split's current remote-execution wave or
	// a move's bound snapshot base, each base64 in the canonical payload. The
	// document bound is derived from the intent and the wider of the two, so
	// a record whose fields are each admissible always fits; a bound chosen
	// beside them would strand an admitted operation at the first wave that,
	// with its intent, exceeds it.
	maxReplicatedOperationIntentBytes = 40 << 10
	// MaxReplicatedOperationExecutionBytes bounds one remote-execution wave.
	MaxReplicatedOperationExecutionBytes = 64 << 10
	// MaxReplicatedOperationMoveBaseBytes bounds a move's snapshot-base
	// evidence: one certificate digest and the replicated state it certifies.
	// It is below the execution bound, so it adds nothing to the row bound.
	MaxReplicatedOperationMoveBaseBytes = 4 << 10
	// replicatedOperationScalarBytes covers the envelope, identifier, member
	// names, the proof and intent digest, and every scalar at its widest.
	replicatedOperationScalarBytes = 1 << 10
	MaxReplicatedOperationBytes    = replicatedOperationScalarBytes +
		(maxReplicatedOperationIntentBytes+2)/3*4 +
		(max(MaxReplicatedOperationExecutionBytes, MaxReplicatedOperationMoveBaseBytes)+2)/3*4
	maxReplicatedOperations              = 64
	maxReplicatedOperationDirectoryBytes = 16 << 10
)

type ReplicatedOperationKind uint8
type ReplicatedOperationState uint8

const (
	ReplicatedOperationSplit ReplicatedOperationKind = iota + 1
	ReplicatedOperationMove
	// ReplicatedOperationSchema is the durable prepare/activate/abort witness
	// for one exact relation-manifest rollout. It extends the one current
	// operation grammar; there is no parallel protocol generation.
	ReplicatedOperationSchema
	// ReplicatedOperationBackup is the catalog-RF3 lifecycle witness for one
	// complete certified group-vector export and non-serving restore boundary.
	ReplicatedOperationBackup
)

const (
	ReplicatedOperationPlanned ReplicatedOperationState = iota + 1
	ReplicatedOperationRunning
	ReplicatedOperationComplete
	ReplicatedOperationCancelled
)

// ReplicatedOperationRecord is a compact, string-free resumable controller
// witness. Cursor scalars are operation-kind-defined deterministic stage data.
type ReplicatedOperationRecord struct {
	ID                [32]byte                 `json:"id"`
	Kind              ReplicatedOperationKind  `json:"kind"`
	State             ReplicatedOperationState `json:"state"`
	Revision          uint64                   `json:"revision"`
	CatalogGeneration uint64                   `json:"catalog_generation"`
	Cursor            [8]uint64                `json:"cursor"`
	Proof             [32]byte                 `json:"proof"`
	IntentDigest      [32]byte                 `json:"intent_digest"`
	Intent            []byte                   `json:"intent"`
	// Execution retains one bounded exact action wave before any external
	// effect. It is replaced only after settlement or an observed phase change.
	Execution         []byte `json:"execution,omitempty"`
	ExecutionRevision uint64 `json:"execution_revision,omitempty"`
	ExecutionSettled  bool   `json:"execution_settled,omitempty"`
	// MoveBase is a replica move's bound snapshot base: the certificate
	// digest and the learner state it certifies. The move writes it once,
	// with the first witness that commits to that digest, and never changes
	// it, so recovery does not depend on a replica still retaining the
	// certificate after a later checkpoint replaces its WAL base.
	MoveBase []byte `json:"move_base,omitempty"`
}

func validReplicatedOperation(record ReplicatedOperationRecord) bool {
	return record.ID != ([32]byte{}) &&
		record.Kind >= ReplicatedOperationSplit && record.Kind <= ReplicatedOperationBackup &&
		record.State >= ReplicatedOperationPlanned && record.State <= ReplicatedOperationCancelled &&
		record.Revision != 0 && record.CatalogGeneration != 0 && record.Proof != ([32]byte{}) &&
		record.IntentDigest != ([32]byte{}) && len(record.Intent) != 0 &&
		len(record.Intent) <= maxReplicatedOperationIntentBytes &&
		sha256.Sum256(record.Intent) == record.IntentDigest && validReplicatedOperationExecution(record) &&
		(len(record.MoveBase) == 0 || record.Kind == ReplicatedOperationMove &&
			len(record.MoveBase) <= MaxReplicatedOperationMoveBaseBytes)
}

func validReplicatedOperationExecution(record ReplicatedOperationRecord) bool {
	if len(record.Execution) == 0 {
		return record.ExecutionRevision == 0 && !record.ExecutionSettled
	}
	return record.Kind == ReplicatedOperationSplit && len(record.Execution) <= MaxReplicatedOperationExecutionBytes &&
		record.ExecutionRevision != 0 && record.ExecutionRevision <= record.Revision &&
		record.State == ReplicatedOperationRunning
}

// Valid applies the same bounded record contract used by catalog-Raft
// admission. It grants no authority; callers still need conditional Submit.
func (record ReplicatedOperationRecord) Valid() bool { return validReplicatedOperation(record) }

// Equal reports exact logical and byte identity without making the record
// comparable merely for tests or settlement checks.
func (record ReplicatedOperationRecord) Equal(other ReplicatedOperationRecord) bool {
	return record.ID == other.ID && record.Kind == other.Kind && record.State == other.State &&
		record.Revision == other.Revision &&
		record.CatalogGeneration == other.CatalogGeneration && record.Cursor == other.Cursor &&
		record.Proof == other.Proof && record.IntentDigest == other.IntentDigest &&
		bytes.Equal(record.Intent, other.Intent) && bytes.Equal(record.Execution, other.Execution) &&
		record.ExecutionRevision == other.ExecutionRevision && record.ExecutionSettled == other.ExecutionSettled &&
		bytes.Equal(record.MoveBase, other.MoveBase)
}

// ReplicatedOperationDigest binds the exact canonical durable operation
// record. Callers use it as a compact witness only after the record reached a
// terminal state; it does not grant authority to advance that record.
func ReplicatedOperationDigest(record ReplicatedOperationRecord) [sha256.Size]byte {
	raw, err := appendReplicatedOperation(nil, record)
	if err != nil {
		return [sha256.Size]byte{}
	}
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("vibedb/replicated-operation-record/1\x00"))
	_, _ = hasher.Write(raw)
	var digest [sha256.Size]byte
	hasher.Sum(digest[:0])
	return digest
}

type replicatedOperationPayload struct {
	Kind              ReplicatedOperationKind  `json:"kind"`
	State             ReplicatedOperationState `json:"state"`
	Revision          uint64                   `json:"revision"`
	CatalogGeneration uint64                   `json:"catalog_generation"`
	Cursor            [8]uint64                `json:"cursor"`
	Proof             []byte                   `json:"proof"`
	IntentDigest      []byte                   `json:"intent_digest"`
	Intent            []byte                   `json:"intent"`
	Execution         []byte                   `json:"execution,omitempty"`
	ExecutionRevision uint64                   `json:"execution_revision,omitempty"`
	ExecutionSettled  bool                     `json:"execution_settled,omitempty"`
	MoveBase          []byte                   `json:"move_base,omitempty"`
}

func appendReplicatedOperation(dst []byte, record ReplicatedOperationRecord) ([]byte, error) {
	if !validReplicatedOperation(record) {
		return dst, ErrReplicatedCatalog
	}
	canonicalIntent, err := vibejson.AppendCanonicalize(nil, record.Intent)
	if err != nil || !bytes.Equal(canonicalIntent, record.Intent) {
		return dst, errors.Join(err, ErrReplicatedCatalog)
	}
	payload := replicatedOperationPayload{
		Kind: record.Kind, State: record.State, Revision: record.Revision,
		CatalogGeneration: record.CatalogGeneration, Cursor: record.Cursor,
		Proof: record.Proof[:], IntentDigest: record.IntentDigest[:], Intent: record.Intent,
		Execution: record.Execution, ExecutionRevision: record.ExecutionRevision, ExecutionSettled: record.ExecutionSettled,
		MoveBase: record.MoveBase,
	}
	raw, err := vibejson.Marshal(&payload)
	if err != nil {
		return dst, err
	}
	var identifierStorage [controlPlaneOperationIDBytes]byte
	identifier := appendReplicatedOperationDocumentID(identifierStorage[:0], record.ID)
	return appendControlPlaneDocument(dst, identifier, raw, MaxReplicatedOperationBytes)
}

func openReplicatedOperation(raw []byte) (ReplicatedOperationRecord, error) {
	if len(raw) == 0 || len(raw) > MaxReplicatedOperationBytes {
		return ReplicatedOperationRecord{}, ErrReplicatedCatalog
	}
	id, payloadBytes, err := openReplicatedOperationDocumentID(raw)
	if err != nil {
		return ReplicatedOperationRecord{}, err
	}
	var payload replicatedOperationPayload
	if err = vibejson.Unmarshal(payloadBytes, &payload); err != nil ||
		len(payload.Proof) != len(id) || len(payload.IntentDigest) != len(id) {
		return ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedCatalog)
	}
	record := ReplicatedOperationRecord{
		ID: id, Kind: payload.Kind, State: payload.State, Revision: payload.Revision,
		CatalogGeneration: payload.CatalogGeneration, Cursor: payload.Cursor,
		Intent: payload.Intent, Execution: payload.Execution,
		ExecutionRevision: payload.ExecutionRevision, ExecutionSettled: payload.ExecutionSettled,
		MoveBase: payload.MoveBase,
	}
	copy(record.Proof[:], payload.Proof)
	copy(record.IntentDigest[:], payload.IntentDigest)
	if !validReplicatedOperation(record) {
		return ReplicatedOperationRecord{}, ErrReplicatedCatalog
	}
	canonical, err := appendReplicatedOperation(nil, record)
	if err != nil || !bytes.Equal(raw, canonical) {
		return ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedCatalog)
	}
	return record, nil
}

type replicatedOperationDirectory struct {
	IDs [][]byte `json:"ids"`
}

func appendReplicatedOperationDirectory(dst []byte, ids [][32]byte) ([]byte, error) {
	if len(ids) > maxReplicatedOperations {
		return dst, ErrReplicatedCatalog
	}
	directory := replicatedOperationDirectory{IDs: make([][]byte, len(ids))}
	for index := range ids {
		if ids[index] == ([32]byte{}) || index != 0 && bytes.Compare(ids[index-1][:], ids[index][:]) >= 0 {
			return dst, ErrReplicatedCatalog
		}
		directory.IDs[index] = ids[index][:]
	}
	raw, err := vibejson.Marshal(&directory)
	if err != nil {
		return dst, err
	}
	return appendControlPlaneDocument(
		dst, replicatedOperationDirectoryDocumentID[:], raw,
		maxReplicatedOperationDirectoryBytes,
	)
}

func openReplicatedOperationDirectory(raw []byte) ([][32]byte, error) {
	if len(raw) == 0 || len(raw) > maxReplicatedOperationDirectoryBytes {
		return nil, ErrReplicatedCatalog
	}
	payload, err := openTypedControlPlaneDocument(
		raw, replicatedOperationDirectoryDocumentID[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil {
		return nil, err
	}
	var directory replicatedOperationDirectory
	if err = vibejson.Unmarshal(payload, &directory); err != nil || len(directory.IDs) > maxReplicatedOperations {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	ids := make([][32]byte, len(directory.IDs))
	for index := range directory.IDs {
		if len(directory.IDs[index]) != len(ids[index]) {
			return nil, ErrReplicatedCatalog
		}
		copy(ids[index][:], directory.IDs[index])
		if ids[index] == ([32]byte{}) || index != 0 && bytes.Compare(ids[index-1][:], ids[index][:]) >= 0 {
			return nil, ErrReplicatedCatalog
		}
	}
	canonical, err := appendReplicatedOperationDirectory(nil, ids)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	return ids, nil
}

// ReadOperationIDs returns the bounded, sorted replicated work directory.
// Absence is the canonical empty directory during bootstrap.
func (authority *ReplicatedCatalogAuthority) ReadOperationIDs(
	ctx context.Context,
) ([][32]byte, error) {
	result, err := authority.readRaw(
		ctx, replicatedOperationDirectoryKey[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil {
		return nil, err
	}
	if !result.Found {
		return nil, nil
	}
	return openReplicatedOperationDirectory(result.Value)
}

func (authority *ReplicatedCatalogAuthority) ReadOperation(
	ctx context.Context, id [32]byte,
) (ReplicatedOperationRecord, error) {
	key := replicatedOperationKey(id)
	result, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return ReplicatedOperationRecord{}, err
	}
	if !result.Found {
		return ReplicatedOperationRecord{}, ErrReplicatedOperationMissing
	}
	record, err := openReplicatedOperation(result.Value)
	if err != nil || record.ID != id {
		return ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedCatalog)
	}
	return record, nil
}

// SubmitOperation atomically creates the first immutable operation revision
// and inserts its identity into the replicated sorted work directory. A crash
// cannot strand an undiscoverable record or expose a directory entry without
// its plan. Exact retries are accepted by the same conditional batch.
func (authority *ReplicatedCatalogAuthority) SubmitOperation(
	ctx context.Context, record ReplicatedOperationRecord,
) error {
	return authority.SubmitOperations(ctx, []ReplicatedOperationRecord{record})
}

// SubmitOperations atomically admits a bounded move set into the replicated
// work directory. Every record and the complete sorted directory are one
// conditional replicated batch: controllers can observe all children or none,
// and an outcome-unknown retry reuses byte-identical command material. The
// children remain independent Raft-group sagas after admission, allowing
// snapshot/catch-up work to overlap while each catalog topology publication is
// serialized by its existing generation CAS.
func (authority *ReplicatedCatalogAuthority) SubmitOperations(
	ctx context.Context, records []ReplicatedOperationRecord,
) error {
	return authority.submitOperations(ctx, records, nil, false)
}

// SubmitOperationsIfDirectory admits records only against the directory used
// to check for overlapping work. The directory CAS also fences concurrent
// admissions between that check and replicated application.
func (authority *ReplicatedCatalogAuthority) SubmitOperationsIfDirectory(
	ctx context.Context, records []ReplicatedOperationRecord, expected [][32]byte,
) error {
	return authority.submitOperations(ctx, records, expected, true)
}

func (authority *ReplicatedCatalogAuthority) submitOperations(
	ctx context.Context, records []ReplicatedOperationRecord, expected [][32]byte, checkDirectory bool,
) error {
	if authority == nil || authority.session == nil || ctx == nil || len(records) == 0 ||
		len(records) > maxReplicatedOperations {
		return ErrReplicatedCatalog
	}
	ordered := slices.Clone(records)
	for index := range ordered {
		record := ordered[index]
		if !validReplicatedOperation(record) || record.Revision != 1 ||
			record.State != ReplicatedOperationPlanned {
			return ErrReplicatedCatalog
		}
	}
	slices.SortFunc(ordered, func(left, right ReplicatedOperationRecord) int {
		return bytes.Compare(left.ID[:], right.ID[:])
	})
	for index := 1; index < len(ordered); index++ {
		if ordered[index-1].ID == ordered[index].ID {
			return ErrReplicatedCatalog
		}
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	mutations, err := authority.prepareOperationAdmission(ctx, ordered, expected, checkDirectory)
	if err != nil {
		return err
	}
	result, err := authority.session.MutateBatch(ctx, mutations)
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}

// prepareOperationAdmission builds a directory-fenced admission batch while
// authority.mu is held. It is shared with enrollment handoff so the move and
// its parent reference become visible at the same durable boundary.
func (authority *ReplicatedCatalogAuthority) prepareOperationAdmission(
	ctx context.Context, ordered []ReplicatedOperationRecord, expected [][32]byte, checkDirectory bool,
) ([]NativeMutation, error) {
	directoryResult, err := authority.readRaw(
		ctx, replicatedOperationDirectoryKey[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil {
		return nil, err
	}
	var ids [][32]byte
	if directoryResult.Found {
		ids, err = openReplicatedOperationDirectory(directoryResult.Value)
		if err != nil {
			return nil, err
		}
	}
	if checkDirectory && !slices.Equal(ids, expected) {
		return nil, ErrReplicatedCatalogConflict
	}
	for _, record := range ordered {
		position := 0
		for position < len(ids) && bytes.Compare(ids[position][:], record.ID[:]) < 0 {
			position++
		}
		if position == len(ids) || ids[position] != record.ID {
			if len(ids) == maxReplicatedOperations {
				return nil, ErrReplicatedCatalog
			}
			ids = append(ids, [32]byte{})
			copy(ids[position+1:], ids[position:])
			ids[position] = record.ID
		}
	}
	authority.scratch = authority.scratch[:0]
	ends := make([]int, len(ordered))
	for index, record := range ordered {
		authority.scratch, err = appendReplicatedOperation(authority.scratch, record)
		if err != nil {
			return nil, err
		}
		ends[index] = len(authority.scratch)
	}
	recordBytes := len(authority.scratch)
	authority.scratch, err = appendReplicatedOperationDirectory(authority.scratch, ids)
	if err != nil {
		return nil, err
	}
	directoryBytes := authority.scratch[recordBytes:]
	directoryMutation := NativeMutation{
		Kind: replication.MutationPutAbsentOrEqual,
		Key:  replicatedOperationDirectoryKey[:], Value: directoryBytes,
	}
	if directoryResult.Found {
		digest := sha256.Sum256(directoryResult.Value)
		directoryMutation.Kind = replication.MutationPutDigestEqual
		directoryMutation.ExpectedValueLength = uint64(len(directoryResult.Value))
		directoryMutation.ExpectedValueDigest = replication.Digest(digest)
	}
	mutations := make([]NativeMutation, 0, len(ordered)+1)
	start := 0
	for index, record := range ordered {
		key := replicatedOperationKey(record.ID)
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
			Key: key[:], Value: authority.scratch[start:ends[index]]})
		start = ends[index]
	}
	mutations = append(mutations, directoryMutation)
	return mutations, nil
}

// PublishOperation creates revision one idempotently or CAS-replaces exactly
// the prior revision. Complete/cancelled records may only be retried unchanged.
func (authority *ReplicatedCatalogAuthority) PublishOperation(
	ctx context.Context, expectedRevision uint64, record ReplicatedOperationRecord,
) error {
	if authority == nil || authority.session == nil || ctx == nil ||
		!validReplicatedOperation(record) || record.Revision != expectedRevision+1 {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := replicatedOperationKey(record.ID)
	current, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return err
	}
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedOperation(authority.scratch, record)
	if err != nil {
		return err
	}
	var result NativeResult
	if !current.Found {
		if expectedRevision != 0 {
			return ErrReplicatedCatalogConflict
		}
		result, err = authority.session.PutIfAbsentOrEqual(ctx, key[:], authority.scratch)
	} else {
		prior, openErr := openReplicatedOperation(current.Value)
		if openErr != nil || prior.ID != record.ID || prior.Revision != expectedRevision ||
			prior.Kind != record.Kind || prior.State >= ReplicatedOperationComplete ||
			prior.IntentDigest != record.IntentDigest || !bytes.Equal(prior.Intent, record.Intent) {
			return errors.Join(openErr, ErrReplicatedCatalogConflict)
		}
		if !ValidReplicatedOperationSuccessor(prior, record) {
			return ErrReplicatedCatalogConflict
		}
		digest := sha256.Sum256(current.Value)
		result, err = authority.session.ComparePut(
			ctx, key[:], authority.scratch, uint64(len(current.Value)), replication.Digest(digest),
		)
	}
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}

// Split operation cursor slots. Slots 0-2 name the action (kind, child,
// catalog generation); a zero kind is the committed-preparation cursor.
const (
	// SplitCursorPhase is the phase high-water mark. It never decreases once
	// the cursor names an action.
	SplitCursorPhase = 3
	// SplitCursorOwner is the source evidence-owner member. Once nonzero it
	// never changes.
	SplitCursorOwner = 4
	// SplitCursorBarrier is the reason the split last waited instead of
	// acting; zero while it acts. It is the only slot a barrier writes.
	SplitCursorBarrier = 5
	// MaxSplitOperationPhase is the Complete phase.
	MaxSplitOperationPhase = 11
)

// ValidReplicatedOperationSuccessor is the catalog's successor rule for one
// operation row. An outcome-unknown wave can only be settled, never replaced.
// A split cursor that names an action keeps a non-decreasing phase and a
// write-once evidence owner, and never returns to preparation. A move's
// snapshot base is written once and then kept.
func ValidReplicatedOperationSuccessor(prior, next ReplicatedOperationRecord) bool {
	if len(prior.MoveBase) != 0 && !bytes.Equal(prior.MoveBase, next.MoveBase) {
		// A move's bound snapshot base is written once and never replaced.
		return false
	}
	if prior.Kind == ReplicatedOperationSplit && !validSplitCursorSuccessor(prior.Cursor, next.Cursor) {
		return false
	}
	if len(prior.Execution) != 0 && !prior.ExecutionSettled {
		// Observing an effect cannot discard an outcome-unknown request: every
		// destination must first settle the exact retained wave. A split may
		// still record why it waits.
		return sameOperationCursor(prior, next) && next.Proof == prior.Proof &&
			next.ExecutionRevision == prior.ExecutionRevision && bytes.Equal(next.Execution, prior.Execution)
	}
	if len(next.Execution) == 0 {
		return true
	}
	if next.ExecutionRevision == prior.ExecutionRevision {
		return prior.ExecutionSettled && next.ExecutionSettled && sameOperationCursor(prior, next) &&
			next.Proof == prior.Proof && bytes.Equal(next.Execution, prior.Execution)
	}
	return next.ExecutionRevision == next.Revision && !next.ExecutionSettled
}

func validSplitCursorSuccessor(prior, next [8]uint64) bool {
	if next[0] != 0 && (next[SplitCursorPhase] == 0 || next[SplitCursorPhase] > MaxSplitOperationPhase ||
		next[6] != 0 || next[7] != 0) {
		return false
	}
	if prior[0] == 0 {
		return true
	}
	return next[0] != 0 && next[SplitCursorPhase] >= prior[SplitCursorPhase] &&
		(prior[SplitCursorOwner] == 0 || next[SplitCursorOwner] == prior[SplitCursorOwner])
}

// sameOperationCursor compares the cursors a retained wave depends on. A
// split's barrier slot is not part of its action.
func sameOperationCursor(prior, next ReplicatedOperationRecord) bool {
	if prior.Kind == ReplicatedOperationSplit {
		return splitCursorWithoutBarrier(prior.Cursor) == splitCursorWithoutBarrier(next.Cursor)
	}
	return prior.Cursor == next.Cursor
}

func splitCursorWithoutBarrier(cursor [8]uint64) [8]uint64 {
	cursor[SplitCursorBarrier] = 0
	return cursor
}

// PublishReplicaMoveAbandonment is the sole exception to immutable operation
// intent: it atomically replaces a live move intent with the exact canonical
// abandonment witness while transitioning to Cancelled. The terminal record
// cannot be rewritten, and ordinary PublishOperation continues to reject
// intent replacement.
func (authority *ReplicatedCatalogAuthority) PublishReplicaMoveAbandonment(
	ctx context.Context, expectedRevision uint64, record ReplicatedOperationRecord,
) error {
	if authority == nil || authority.session == nil || ctx == nil ||
		!validReplicatedOperation(record) || record.Kind != ReplicatedOperationMove ||
		record.State != ReplicatedOperationCancelled || record.Revision != expectedRevision+1 {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := replicatedOperationKey(record.ID)
	current, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return err
	}
	if !current.Found {
		return ErrReplicatedCatalogConflict
	}
	prior, openErr := openReplicatedOperation(current.Value)
	if openErr != nil || prior.ID != record.ID || prior.Revision != expectedRevision ||
		prior.Kind != ReplicatedOperationMove || prior.State >= ReplicatedOperationComplete {
		return errors.Join(openErr, ErrReplicatedCatalogConflict)
	}
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedOperation(authority.scratch, record)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(current.Value)
	result, err := authority.session.ComparePut(ctx, key[:], authority.scratch,
		uint64(len(current.Value)), replication.Digest(digest))
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}

// DeleteOperation garbage-collects only a terminal record with the exact
// revision observed by the controller. Concurrent resume/advance cannot be
// erased; an already absent record is idempotent success.
func (authority *ReplicatedCatalogAuthority) DeleteOperation(
	ctx context.Context, id [32]byte, expectedRevision uint64,
) error {
	if authority == nil || authority.session == nil || ctx == nil ||
		id == ([32]byte{}) || expectedRevision == 0 {
		return ErrReplicatedCatalog
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := replicatedOperationKey(id)
	current, err := authority.readRaw(ctx, key[:], MaxReplicatedOperationBytes)
	if err != nil {
		return err
	}
	if !current.Found {
		directory, directoryErr := authority.ReadOperationIDs(ctx)
		if directoryErr != nil {
			return directoryErr
		}
		for index := range directory {
			if directory[index] == id {
				return ErrReplicatedCatalogConflict
			}
		}
		return nil
	}
	record, err := openReplicatedOperation(current.Value)
	if err != nil || record.ID != id || record.Revision != expectedRevision ||
		record.State < ReplicatedOperationComplete {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	directoryResult, err := authority.readRaw(
		ctx, replicatedOperationDirectoryKey[:], maxReplicatedOperationDirectoryBytes,
	)
	if err != nil || !directoryResult.Found {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	ids, err := openReplicatedOperationDirectory(directoryResult.Value)
	if err != nil {
		return err
	}
	position := 0
	for position < len(ids) && ids[position] != id {
		position++
	}
	if position == len(ids) {
		return ErrReplicatedCatalogConflict
	}
	copy(ids[position:], ids[position+1:])
	ids = ids[:len(ids)-1]
	authority.scratch = authority.scratch[:0]
	authority.scratch, err = appendReplicatedOperationDirectory(authority.scratch, ids)
	if err != nil {
		return err
	}
	recordDigest := sha256.Sum256(current.Value)
	directoryDigest := sha256.Sum256(directoryResult.Value)
	result, err := authority.session.MutateBatch(ctx, []NativeMutation{
		{Kind: replication.MutationDeleteDigestEqual, Key: key[:],
			ExpectedValueLength: uint64(len(current.Value)),
			ExpectedValueDigest: replication.Digest(recordDigest)},
		{Kind: replication.MutationPutDigestEqual, Key: replicatedOperationDirectoryKey[:],
			Value: authority.scratch, ExpectedValueLength: uint64(len(directoryResult.Value)),
			ExpectedValueDigest: replication.Digest(directoryDigest)},
	})
	if err != nil {
		if authority.session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return ErrReplicatedCatalog
	}
	return nil
}
