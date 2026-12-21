package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// SnapshotCursorPersistence must durably replace the receiver's cursor before
// returning. raw is borrowed only for the call. The stager orders every named
// table update before invoking this function, so a crash can replay at
// most one uncheckpointed artifact chunk.
type SnapshotCursorPersistence func(raw []byte) error

const DefaultSnapshotStageCheckpointBytes = 64 << 20

// SnapshotArtifactStageOptions bounds how much already-durable data a crash
// may replay. Zero selects DefaultSnapshotStageCheckpointBytes. The cursor is
// also forced at every Receive return, so short ranges never wait for the
// threshold.
type SnapshotArtifactStageOptions struct {
	CheckpointBytes uint64
	// Capture is the private opaque transition-capture destination authenticated
	// by the third artifact table.
	Capture TableTarget
	// LocalIndexes is the exact singleton relation profile. Bundle stages
	// carry this profile in each RelationTable instead.
	LocalIndexes []store.IndexDefinition
}

// SnapshotArtifactStage applies verified chunks only to caller-owned,
// non-serving durable tables. It never publishes routing, ownership, Raft
// storage, or a serving Machine. One stage is serial; concurrent Receive or
// OpenCandidate calls are rejected by its mutex and terminal state.
type SnapshotArtifactStage struct {
	mu sync.Mutex

	expected     SnapshotArtifactManifest
	system       TableTarget
	user         TableTarget
	localIndexes []store.IndexDefinition
	relations    []relationTable
	capture      TableTarget
	cursor       *SnapshotArtifactCursor

	payloadBuffer   []byte
	cursorBuffer    []byte
	checkpointBytes uint64
	persistedOffset uint64
	complete        bool
	opened          bool
}

// NewSnapshotArtifactStage validates a destination and optional persisted
// cursor. Existing rows are allowed only within the expected final counts:
// they can be the idempotent result of a crash after data sync but before cursor
// replacement. Final Machine open validates their exact contents.
func NewSnapshotArtifactStage(
	expected SnapshotArtifactManifest,
	system TableTarget,
	user TableTarget,
	persistedCursor []byte,
) (*SnapshotArtifactStage, error) {
	return NewSnapshotArtifactStageWithOptions(
		expected, system, user, persistedCursor, SnapshotArtifactStageOptions{},
	)
}

// NewSnapshotArtifactStageWithOptions is NewSnapshotArtifactStage with an
// explicit replay/checkpoint budget.
func NewSnapshotArtifactStageWithOptions(
	expected SnapshotArtifactManifest,
	system TableTarget,
	user TableTarget,
	persistedCursor []byte,
	options SnapshotArtifactStageOptions,
) (*SnapshotArtifactStage, error) {
	if expected.Bundle {
		return nil, fmt.Errorf("%w: bundle artifact requires bundle stage", ErrSnapshotStage)
	}
	return newSnapshotArtifactStage(
		expected, system, user, nil, persistedCursor, options,
	)
}

// NewBundleSnapshotArtifactStage constructs a bounded receiver for one
// coherent dense relation bundle. Relation IDs are the only hot chunk-routing
// identity; names remain cold authenticated open metadata.
func NewBundleSnapshotArtifactStage(
	expected SnapshotArtifactManifest,
	system TableTarget,
	relations []RelationTable,
	persistedCursor []byte,
) (*SnapshotArtifactStage, error) {
	return NewBundleSnapshotArtifactStageWithOptions(
		expected, system, relations, persistedCursor, SnapshotArtifactStageOptions{},
	)
}

// NewBundleSnapshotArtifactStageWithOptions is
// NewBundleSnapshotArtifactStage with an explicit replay/checkpoint budget and
// optional proven transition-capture destination.
func NewBundleSnapshotArtifactStageWithOptions(
	expected SnapshotArtifactManifest,
	system TableTarget,
	relations []RelationTable,
	persistedCursor []byte,
	options SnapshotArtifactStageOptions,
) (*SnapshotArtifactStage, error) {
	if !expected.Bundle {
		return nil, fmt.Errorf("%w: singleton artifact requires singleton stage", ErrSnapshotStage)
	}
	// The caller's catalog may lag a metadata-only manifest step the artifact
	// cut is past: the step's declarations travel in the artifact's hidden
	// overlay row, so the manifest digest is authenticated when the candidate
	// opens (OpenCandidateBundle) instead of here. Relation identities and
	// kinds are still checked against the certificate below.
	prepared, _, err := prepareRelationTables(expected.State.Binding, relations)
	if err != nil || len(prepared) != len(expected.Relations) {
		return nil, errors.Join(
			fmt.Errorf("%w: relation manifest", ErrSnapshotStage), err,
		)
	}
	for index := range prepared {
		relation, certificate := &prepared[index], &expected.Relations[index]
		if relation.id != certificate.Relation || relation.kind != certificate.Kind ||
			!bytes.Equal([]byte(relation.name), certificate.Table) ||
			certificate.ImageDigest == ([32]byte{}) {
			return nil, fmt.Errorf("%w: relation %d certificate", ErrSnapshotStage, index+1)
		}
		for prior := 0; prior < index; prior++ {
			if relation.target.Table == prepared[prior].target.Table {
				return nil, fmt.Errorf("%w: duplicate relation target", ErrSnapshotStage)
			}
		}
	}
	return newSnapshotArtifactStage(
		expected, system, TableTarget{}, prepared, persistedCursor, options,
	)
}

func newSnapshotArtifactStage(
	expected SnapshotArtifactManifest,
	system TableTarget,
	user TableTarget,
	relations []relationTable,
	persistedCursor []byte,
	options SnapshotArtifactStageOptions,
) (*SnapshotArtifactStage, error) {
	checkpointBytes := options.CheckpointBytes
	if len(relations) != 0 && len(options.LocalIndexes) != 0 {
		return nil, fmt.Errorf("%w: singleton indexes on bundle stage", ErrSnapshotStage)
	}
	indexes, indexErr := canonicalLocalIndexes(options.LocalIndexes)
	if indexErr != nil {
		return nil, errors.Join(ErrSnapshotStage, indexErr)
	}
	if checkpointBytes == 0 {
		checkpointBytes = DefaultSnapshotStageCheckpointBytes
	}
	if checkpointBytes < MaxSnapshotArtifactChunkBytes {
		return nil, fmt.Errorf("%w: checkpoint bytes %d", ErrSnapshotStage, checkpointBytes)
	}
	if err := validateExpectedSnapshotArtifact(expected); err != nil {
		return nil, err
	}
	if err := system.validate(); err != nil ||
		system.Validation != ValidationOpaqueBinary ||
		system.ValidationDigest != ([32]byte{}) || system.Validator != nil ||
		system.ObserveMutationAttempt != nil {
		return nil, fmt.Errorf("%w: system target: %v", ErrSnapshotStage, err)
	}
	if len(relations) == 0 {
		if err := user.validate(); err != nil ||
			user.Validation != ValidationDeterministicMutation ||
			user.ValidationDigest == ([32]byte{}) || user.Validator == nil {
			return nil, fmt.Errorf("%w: user target: %v", ErrSnapshotStage, err)
		}
	}
	capture := options.Capture
	captureOptional := capture.Table == nil && expected.CaptureRows == 0 &&
		expected.CaptureImageDigest == snapshotArtifactEmptyCaptureImageDigest()
	if err := capture.validate(); !captureOptional && (err != nil || capture.Validation != ValidationOpaqueBinary ||
		capture.ValidationDigest != ([32]byte{}) || capture.Validator != nil ||
		capture.ObserveMutationAttempt != nil ||
		capture.Limits.MaxDocumentBytes > MaxTransitionCaptureRecordBytes) {
		return nil, fmt.Errorf("%w: capture target: %v", ErrSnapshotStage, err)
	}
	if len(relations) == 0 && (system.Table == user.Table ||
		user.Table == capture.Table ||
		user.Limits.MaxKeyBytes > replication.MaxMutationKeyBytes ||
		user.Limits.MaxDocumentBytes > replication.MaxMutationValueBytes) ||
		!captureOptional && system.Table == capture.Table {
		return nil, fmt.Errorf("%w: collection targets", ErrSnapshotStage)
	}
	for index := range relations {
		target := relations[index].target.Table
		if target == system.Table || !captureOptional && target == capture.Table {
			return nil, fmt.Errorf("%w: relation target aliases private target", ErrSnapshotStage)
		}
	}
	var cursor *SnapshotArtifactCursor
	var err error
	if len(persistedCursor) != 0 {
		cursor, err = OpenSnapshotArtifactCursor(persistedCursor)
		if err != nil {
			return nil, err
		}
		if err := snapshotArtifactPrefixMatchesExpected(cursor.PrefixManifest(), expected); err != nil {
			return nil, err
		}
	}
	systemRows, userRows, captureRows := system.Table.Len(), uint64(0), uint64(0)
	if len(relations) == 0 {
		userRows = user.Table.Len()
	} else {
		for index := range relations {
			rows := relations[index].target.Table.Len()
			if rows > expected.Relations[index].Rows ||
				userRows > ^uint64(0)-rows {
				return nil, fmt.Errorf("%w: destination relation row counts exceed artifact", ErrSnapshotStage)
			}
			userRows += rows
		}
	}
	if capture.Table != nil {
		captureRows = capture.Table.Len()
	}
	if systemRows > expected.SystemRows || userRows > expected.UserRows || captureRows > expected.CaptureRows {
		return nil, fmt.Errorf("%w: destination row counts exceed artifact", ErrSnapshotStage)
	}
	if cursor != nil {
		prefix := cursor.PrefixManifest()
		if systemRows < prefix.SystemRows || userRows < prefix.UserRows ||
			captureRows < prefix.CaptureRows {
			return nil, fmt.Errorf("%w: cursor advances beyond durable rows", ErrSnapshotStage)
		}
		if len(relations) != 0 {
			if len(prefix.Relations) != len(relations) {
				return nil, fmt.Errorf("%w: cursor relation geometry", ErrSnapshotStage)
			}
			for index := range relations {
				if relations[index].target.Table.Len() < prefix.Relations[index].Rows {
					return nil, fmt.Errorf("%w: cursor advances beyond durable relation rows", ErrSnapshotStage)
				}
			}
		}
	}
	stage := &SnapshotArtifactStage{
		expected: cloneSnapshotArtifactManifest(expected), system: system, user: user, capture: capture,
		localIndexes: indexes,
		relations:    relations,
		cursor:       cursor, payloadBuffer: make([]byte, 0, DefaultSnapshotArtifactChunkBytes),
		checkpointBytes: checkpointBytes,
	}
	if cursor != nil {
		stage.persistedOffset = cursor.Offset()
	}
	return stage, nil
}

// Offset returns the next required source byte. Zero means the receiver needs
// the artifact header; a nonzero value is an exact resumable range boundary.
func (s *SnapshotArtifactStage) Offset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursor == nil {
		return 0
	}
	return s.cursor.Offset()
}

// Receive verifies and applies the artifact range beginning at Offset. Each
// chunk may use several bounded durable batches, but persist is called only
// after all of them acknowledge. On any failure, the returned offset remains a
// safe replay point and duplicate puts are exact/idempotent.
func (s *SnapshotArtifactStage) Receive(
	r io.Reader,
	persist SnapshotCursorPersistence,
) (SnapshotArtifactManifest, error) {
	if s == nil || r == nil || persist == nil {
		return SnapshotArtifactManifest{}, fmt.Errorf("%w: nil receive input", ErrSnapshotStage)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.opened {
		return SnapshotArtifactManifest{}, fmt.Errorf("%w: candidate already opened", ErrSnapshotStage)
	}
	if s.complete {
		return cloneSnapshotArtifactManifest(s.expected), nil
	}
	persistCursor := func(next *SnapshotArtifactCursor) error {
		encoded, encodeErr := AppendSnapshotArtifactCursor(s.cursorBuffer[:0], next)
		if encodeErr != nil {
			return encodeErr
		}
		s.cursorBuffer = encoded
		if persistErr := persist(encoded); persistErr != nil {
			return persistErr
		}
		s.persistedOffset = next.Offset()
		return nil
	}
	manifest, cursor, err := ContinueSnapshotArtifact(r, s.cursor, SnapshotArtifactCallbacks{
		PayloadBuffer: s.payloadBuffer,
		Rows: func(_ SnapshotArtifactCheckpoint, rows SnapshotArtifactRows) error {
			return s.applyRows(rows)
		},
		Chunk: func(_ SnapshotArtifactCheckpoint, next *SnapshotArtifactCursor) error {
			if next.Offset()-s.persistedOffset >= s.checkpointBytes {
				return persistCursor(next)
			}
			return nil
		},
	})
	if cursor != nil {
		s.cursor = cursor
		if cursor.Offset() > s.persistedOffset {
			if persistErr := persistCursor(cursor); persistErr != nil {
				if err != nil {
					return SnapshotArtifactManifest{}, errors.Join(err, persistErr)
				}
				return SnapshotArtifactManifest{}, persistErr
			}
		}
	}
	if err != nil {
		return SnapshotArtifactManifest{}, err
	}
	if !equalSnapshotArtifactManifest(manifest, s.expected) {
		return SnapshotArtifactManifest{}, fmt.Errorf("%w: completed artifact differs from expectation", ErrSnapshotStage)
	}
	s.complete = true
	return cloneSnapshotArtifactManifest(manifest), nil
}

func (s *SnapshotArtifactStage) applyRows(rows SnapshotArtifactRows) error {
	var collection *durable.Table
	relation := rows.Relation()
	switch rows.Table() {
	case SnapshotArtifactSystem:
		if relation != 0 {
			return fmt.Errorf("%w: private chunk relation", ErrSnapshotStage)
		}
		collection = s.system.Table
	case SnapshotArtifactUser:
		if len(s.relations) == 0 {
			if relation != 0 {
				return fmt.Errorf("%w: singleton chunk relation", ErrSnapshotStage)
			}
			collection = s.user.Table
		} else {
			ordinal := int(relation) - 1
			if relation == 0 || ordinal < 0 || ordinal >= len(s.relations) ||
				s.relations[ordinal].id != relation {
				return fmt.Errorf("%w: bundle chunk relation", ErrSnapshotStage)
			}
			collection = s.relations[ordinal].target.Table
		}
	case SnapshotArtifactCapture:
		if relation != 0 {
			return fmt.Errorf("%w: private chunk relation", ErrSnapshotStage)
		}
		if s.capture.Table == nil {
			return fmt.Errorf("%w: absent capture target", ErrSnapshotStage)
		}
		collection = s.capture.Table
	default:
		return fmt.Errorf("%w: chunk collection", ErrSnapshotStage)
	}
	iterator := rows.Iterator()
	var pendingKey, pendingValue []byte
	pending := false
	for pending || iterator.remaining != 0 {
		added := 0
		err := collection.Update(func(batch *durable.WriteBatch) error {
			for pending || iterator.remaining != 0 {
				if !pending {
					var ok bool
					pendingKey, pendingValue, ok = iterator.Next()
					if !ok {
						break
					}
					pending = true
				}
				if err := batch.Put(pendingKey, pendingValue); err != nil {
					if errors.Is(err, durable.ErrBatchTooLarge) && added != 0 {
						return nil
					}
					return err
				}
				pending = false
				added++
			}
			return nil
		})
		if err != nil {
			return err
		}
		if added == 0 {
			return fmt.Errorf("%w: destination batch made no progress", ErrSnapshotStage)
		}
	}
	return nil
}

// OpenCandidate performs the expensive final proof over all three completed
// files: system records, retained completions, user placement, canonical user
// image, and the exact opaque transition-capture image. Success returns a non-serving
// Machine at the exact expected publication. The caller still needs learner
// membership, log-tail catch-up, and topology cutover before serving it.
func (s *SnapshotArtifactStage) OpenCandidate(
	bootstrap *pb.Snapshot,
	txnLog *durable.TxnLog,
	options Options,
) (*Machine, error) {
	return s.openCandidate(bootstrap, txnLog, options, false)
}

// OpenCandidateBundle performs the final cross-relation image and publication
// proof through OpenBundle. The returned machine remains non-serving until the
// caller completes learner catch-up and the topology cutover.
func (s *SnapshotArtifactStage) OpenCandidateBundle(
	bootstrap *pb.Snapshot,
	txnLog *durable.TxnLog,
	options Options,
) (*Machine, error) {
	return s.openCandidate(bootstrap, txnLog, options, true)
}

func (s *SnapshotArtifactStage) openCandidate(
	bootstrap *pb.Snapshot,
	txnLog *durable.TxnLog,
	options Options,
	bundle bool,
) (*Machine, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: nil stage", ErrSnapshotStage)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.complete {
		return nil, ErrSnapshotStageIncomplete
	}
	if s.opened {
		return nil, fmt.Errorf("%w: candidate already opened", ErrSnapshotStage)
	}
	if bundle != (len(s.relations) != 0) || bundle != s.expected.Bundle {
		return nil, fmt.Errorf("%w: candidate artifact shape", ErrSnapshotStage)
	}
	// The stage's capture target is the independently verified destination.
	// Never let caller options redirect the opened Machine to another opaque
	// table or bind a different member name after image proof.
	if s.capture.Table == nil {
		if options.TransitionCaptureTarget.Table != nil ||
			options.TransitionCaptureTarget.Name != "" {
			return nil, fmt.Errorf("%w: candidate capture target mismatch", ErrSnapshotStage)
		}
		options.TransitionCaptureTarget = TransitionCaptureTarget{}
	} else {
		want := TransitionCaptureTarget{
			Name: TransitionCaptureTableName, Table: s.capture.Table,
		}
		if supplied := options.TransitionCaptureTarget; (supplied.Table != nil || supplied.Name != "") && supplied != want {
			return nil, fmt.Errorf("%w: candidate capture target mismatch", ErrSnapshotStage)
		}
		options.TransitionCaptureTarget = want
	}
	options.candidateProof = options.TransitionCaptureFactory == nil
	var machine *Machine
	var err error
	if bundle {
		specs := make([]RelationTable, len(s.relations))
		for index := range s.relations {
			relation := &s.relations[index]
			specs[index] = RelationTable{
				Relation: relation.id, Kind: relation.kind, Name: relation.name,
				Target: relation.target, LocalIndexes: relation.localIndexes,
				GlobalIndex: relation.globalIndex,
			}
		}
		machine, err = OpenBundle(
			s.expected.State.Binding, bootstrap, s.system, specs, txnLog, options,
		)
	} else {
		machine, err = Open(
			s.expected.State.Binding, bootstrap, s.system,
			UserTable{Name: string(s.expected.UserTable), Target: s.user, LocalIndexes: s.localIndexes},
			txnLog, options,
		)
	}
	if err != nil {
		return nil, err
	}
	if s.capture.Table != nil {
		captureSnapshot, err := s.capture.Table.Snapshot()
		if err != nil {
			return nil, err
		}
		captureDigest, digestErr := snapshotArtifactOpaqueImageDigest(captureSnapshot)
		closeErr := captureSnapshot.Close()
		if digestErr != nil || closeErr != nil || s.capture.Table.Len() != s.expected.CaptureRows ||
			captureDigest != s.expected.CaptureImageDigest {
			return nil, errors.Join(fmt.Errorf("%w: candidate capture image", ErrSnapshotStage), digestErr, closeErr)
		}
	}
	if bundle {
		if machine.manifestDigest != s.expected.RelationManifestDigest ||
			len(machine.relations) != len(s.expected.Relations) {
			return nil, fmt.Errorf("%w: candidate relation manifest", ErrSnapshotStage)
		}
		for index := range machine.relations {
			relation, certificate := &machine.relations[index], &s.expected.Relations[index]
			if relation.id != certificate.Relation || relation.kind != certificate.Kind ||
				!bytes.Equal([]byte(relation.name), certificate.Table) ||
				relation.target.Table.Len() != certificate.Rows ||
				relation.openedImage != certificate.ImageDigest {
				return nil, fmt.Errorf("%w: candidate relation %d image", ErrSnapshotStage, index+1)
			}
		}
	}
	if machine.openedImageApplied != s.expected.State.Applied ||
		machine.openedImageDigest != s.expected.ImageDigest {
		return nil, fmt.Errorf("%w: candidate image digest", ErrSnapshotStage)
	}
	publication := machine.Published()
	if !equalStatePublication(
		s.expected.State, publication.Applied, publication.DataChainDigest,
		publication.ConfState, publication.ReplicaSetVersion,
	) {
		return nil, fmt.Errorf("%w: candidate publication", ErrSnapshotStage)
	}
	s.opened = true
	if machine.captureDeferred {
		// Without its split capture this machine must never apply: every
		// later entry would go unrecorded.
		machine.fail(fmt.Errorf("%w: proof-only candidate defers its split capture", ErrSplitCaptureActivation))
	}
	return machine, nil
}

// AppendSeedEnvelope appends the exact authenticated State row carried by the
// completed artifact. It is available only after OpenCandidate has proved the
// final system, user, and capture images.
func (s *SnapshotArtifactStage) AppendSeedEnvelope(dst []byte) []byte {
	if s == nil {
		return dst
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.complete || !s.opened {
		return dst
	}
	envelope, err := AppendState(nil, s.expected.State)
	if err != nil {
		return dst
	}
	return append(dst, envelope...)
}

// AppendSeedKey appends the fixed hidden State key after final image proof.
func (s *SnapshotArtifactStage) AppendSeedKey(dst []byte) []byte {
	if s == nil {
		return dst
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.complete || !s.opened {
		return dst
	}
	return append(dst, stateKey...)
}

// AppendRecoveredSeed returns the exact State key/envelope only when an
// already-published checkpoint-group certificate independently authenticates
// them. This is the crash-resume counterpart to OpenCandidate: artifact receipt
// alone never exposes activation material.
func (s *SnapshotArtifactStage) AppendRecoveredSeed(
	keyDst, envelopeDst []byte,
	group *durable.CheckpointGroup,
	member string,
) (key, envelope []byte, err error) {
	if s == nil || group == nil {
		return keyDst, envelopeDst, ErrSnapshotStage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.complete {
		return keyDst, envelopeDst, ErrSnapshotStageIncomplete
	}
	encoded, encodeErr := AppendState(nil, s.expected.State)
	seeded, proofErr := group.ValidateSeedState(s.expected.State.Applied, member, encoded)
	if encodeErr != nil || proofErr != nil || !seeded {
		return keyDst, envelopeDst, errors.Join(ErrSnapshotStage, encodeErr, proofErr)
	}
	return append(keyDst, stateKey...), append(envelopeDst, encoded...), nil
}

// activatedState is the State an activated replica of the artifact serves:
// the artifact's State bound to snapshotBase, the certificate built from the
// same manifest.
func (s *SnapshotArtifactStage) activatedStateLocked(snapshotBase *pb.Snapshot) ([]byte, error) {
	certificate, err := OpenSnapshotBase(snapshotBase)
	if err != nil {
		return nil, errors.Join(ErrSnapshotStage, err)
	}
	if !equalSnapshotArtifactManifest(certificate.Manifest, s.expected) ||
		!equalState(certificate.Manifest.State, s.expected.State) {
		return nil, fmt.Errorf("%w: snapshot base certifies another artifact", ErrSnapshotStage)
	}
	state := cloneState(s.expected.State)
	state.SnapshotBaseDigest = certificate.Digest
	return AppendState(nil, state)
}

// WriteActivatedState writes the activated State row into the stage's own
// system table, after OpenCandidate proved the image. A WAL-backed replica
// activates in one durable step, the first root vector naming this image, so
// the row the machine reopens on must already be the activated one; the
// candidate proof ignores SnapshotBaseDigest, so a crash before that vector
// resumes through OpenCandidate again. It returns the State key and envelope.
func (s *SnapshotArtifactStage) WriteActivatedState(snapshotBase *pb.Snapshot) (key, envelope []byte, err error) {
	if s == nil {
		return nil, nil, ErrSnapshotStage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.complete || !s.opened {
		return nil, nil, ErrSnapshotStageIncomplete
	}
	envelope, err = s.activatedStateLocked(snapshotBase)
	if err != nil {
		return nil, nil, err
	}
	if err := s.system.Table.Update(func(batch *durable.WriteBatch) error {
		return batch.Put(stateKey, envelope)
	}); err != nil {
		return nil, nil, err
	}
	return append([]byte(nil), stateKey...), envelope, nil
}

// AppendRecoveredActivatedState is the crash-resume counterpart of
// WriteActivatedState once the WAL-backed group exists: its root vector
// authenticates the members, and the system table must hold exactly the
// activated State row.
func (s *SnapshotArtifactStage) AppendRecoveredActivatedState(
	keyDst, envelopeDst []byte, snapshotBase *pb.Snapshot,
) (key, envelope []byte, err error) {
	if s == nil {
		return keyDst, envelopeDst, ErrSnapshotStage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.complete {
		return keyDst, envelopeDst, ErrSnapshotStageIncomplete
	}
	want, err := s.activatedStateLocked(snapshotBase)
	if err != nil {
		return keyDst, envelopeDst, err
	}
	got, found, err := s.system.Table.AppendRaw(nil, stateKey)
	if err != nil || !found || !bytes.Equal(got, want) {
		return keyDst, envelopeDst, errors.Join(
			fmt.Errorf("%w: recovered activated State row", ErrSnapshotStage), err)
	}
	return append(keyDst, stateKey...), append(envelopeDst, want...), nil
}

func validateExpectedSnapshotArtifact(expected SnapshotArtifactManifest) error {
	wantSystemRows, systemRowsOK := stateSystemRowCount(expected.State)
	if err := validateState(expected.State); err != nil ||
		expected.Seeded ||
		len(expected.UserTable) == 0 ||
		len(expected.UserTable) > replication.MaxTableBytes ||
		!utf8.Valid(expected.UserTable) || bytes.IndexByte(expected.UserTable, 0) >= 0 ||
		bytes.Equal(expected.UserTable, []byte(systemTableName)) ||
		expected.TargetChunkBytes < MinSnapshotArtifactChunkBytes ||
		expected.TargetChunkBytes > MaxSnapshotArtifactChunkBytes ||
		expected.Chunks == 0 || !systemRowsOK || !snapshotSystemRowsBounded(expected.State, expected.SystemRows, wantSystemRows) ||
		expected.PayloadBytes == 0 || expected.EncodedBytes == 0 ||
		expected.HeaderDigest == ([32]byte{}) ||
		expected.LastChunkDigest == ([32]byte{}) || expected.ImageDigest == ([32]byte{}) ||
		expected.CaptureImageDigest == ([32]byte{}) ||
		expected.Digest == ([32]byte{}) {
		return fmt.Errorf("%w: expected artifact", ErrSnapshotStage)
	}
	if expected.Bundle {
		if len(expected.Relations) < 2 ||
			len(expected.Relations) > replication.MaxRelationsPerBundle ||
			expected.RelationManifestDigest == ([32]byte{}) {
			return fmt.Errorf("%w: expected relation manifest", ErrSnapshotStage)
		}
		var rows uint64
		for index := range expected.Relations {
			relation := &expected.Relations[index]
			if relation.Relation != replication.RelationID(index+1) ||
				(relation.Kind != RelationJSON && relation.Kind != RelationGlobalIndex) ||
				len(relation.Table) == 0 ||
				len(relation.Table) > replication.MaxIdentityBytes ||
				!utf8.Valid(relation.Table) ||
				bytes.IndexByte(relation.Table, 0) >= 0 ||
				relation.ImageDigest == ([32]byte{}) || rows > ^uint64(0)-relation.Rows {
				return fmt.Errorf("%w: expected relation %d", ErrSnapshotStage, index+1)
			}
			for prior := 0; prior < index; prior++ {
				if bytes.Equal(relation.Table, expected.Relations[prior].Table) {
					return fmt.Errorf("%w: duplicate expected relation", ErrSnapshotStage)
				}
			}
			rows += relation.Rows
		}
		if expected.Relations[0].Kind != RelationJSON ||
			!bytes.Equal(expected.Relations[0].Table, expected.UserTable) ||
			rows != expected.UserRows {
			return fmt.Errorf("%w: expected relation geometry", ErrSnapshotStage)
		}
	} else if len(expected.Relations) != 0 ||
		expected.RelationManifestDigest != ([32]byte{}) {
		return fmt.Errorf("%w: singleton relation manifest", ErrSnapshotStage)
	}
	stateEnvelope, err := AppendState(nil, expected.State)
	if err != nil {
		return fmt.Errorf("%w: expected state", ErrSnapshotStage)
	}
	headerRelations := make([]SnapshotArtifactRelation, len(expected.Relations))
	for index := range expected.Relations {
		headerRelations[index] = SnapshotArtifactRelation{
			Relation: expected.Relations[index].Relation,
			Kind:     expected.Relations[index].Kind,
			Table:    expected.Relations[index].Table,
		}
	}
	header, headerDigest, err := matchSnapshotArtifactHeaderForRelations(
		stateEnvelope, string(expected.UserTable), int(expected.TargetChunkBytes),
		expected.RelationManifestDigest, headerRelations, expected.Bundle, expected.HeaderDigest,
	)
	wantEncodedBytes, encodedBytesOK := snapshotArtifactEncodedBytes(
		uint64(len(header)), expected.Chunks, expected.PayloadBytes, true,
	)
	if expected.Bundle {
		certificates := uint64(len(expected.Relations)) * snapshotArtifactRelationBytes
		if !encodedBytesOK || wantEncodedBytes > ^uint64(0)-certificates {
			encodedBytesOK = false
		} else {
			wantEncodedBytes += certificates
		}
	}
	_, wantFooterDigest := makeSnapshotArtifactFooter(
		expected.Chunks, expected.SystemRows, expected.UserRows, expected.CaptureRows,
		expected.PayloadBytes, expected.EncodedBytes,
		expected.LastChunkDigest, expected.HeaderDigest, expected.ImageDigest,
		expected.CaptureImageDigest,
	)
	if err != nil || headerDigest != expected.HeaderDigest ||
		!encodedBytesOK || expected.EncodedBytes != wantEncodedBytes ||
		expected.Digest != wantFooterDigest {
		return fmt.Errorf("%w: expected artifact identity", ErrSnapshotStage)
	}
	return nil
}

// Route-gate heads, pins, and result slots are authenticated in the streamed
// system image, but are not included in State's ordinary row counters. Each
// applied command can create at most one pin and one result, plus the single
// head. The artifact decoder still requires the exact base + decoded gate row
// count, validates every key/value, and checks the footer digest before staging
// can complete; this manifest-only check must not reject those valid rows.
func snapshotSystemRowsBounded(state State, rows, base uint64) bool {
	if rows < base {
		return false
	}
	return (rows-base)/2 <= state.Applied
}

func snapshotArtifactPrefixMatchesExpected(
	prefix SnapshotArtifactManifest,
	expected SnapshotArtifactManifest,
) error {
	if !equalState(prefix.State, expected.State) ||
		!bytes.Equal(prefix.UserTable, expected.UserTable) ||
		prefix.Bundle != expected.Bundle ||
		prefix.RelationManifestDigest != expected.RelationManifestDigest ||
		len(prefix.Relations) != len(expected.Relations) ||
		prefix.TargetChunkBytes != expected.TargetChunkBytes ||
		prefix.HeaderDigest != expected.HeaderDigest ||
		prefix.Chunks > expected.Chunks || prefix.SystemRows > expected.SystemRows ||
		prefix.UserRows > expected.UserRows || prefix.CaptureRows > expected.CaptureRows ||
		prefix.PayloadBytes > expected.PayloadBytes {
		return fmt.Errorf("%w: cursor belongs to another artifact", ErrSnapshotStage)
	}
	for index := range prefix.Relations {
		got, want := &prefix.Relations[index], &expected.Relations[index]
		if got.Relation != want.Relation || got.Kind != want.Kind ||
			!bytes.Equal(got.Table, want.Table) || got.Rows > want.Rows ||
			(got.ImageDigest != ([32]byte{}) && got.ImageDigest != want.ImageDigest) {
			return fmt.Errorf("%w: cursor relation belongs to another artifact", ErrSnapshotStage)
		}
	}
	return nil
}

func equalSnapshotArtifactManifest(left, right SnapshotArtifactManifest) bool {
	if !equalState(left.State, right.State) ||
		!bytes.Equal(left.UserTable, right.UserTable) ||
		left.Bundle != right.Bundle ||
		left.RelationManifestDigest != right.RelationManifestDigest ||
		len(left.Relations) != len(right.Relations) {
		return false
	}
	for i := range left.Relations {
		if left.Relations[i].Relation != right.Relations[i].Relation ||
			left.Relations[i].Kind != right.Relations[i].Kind ||
			!bytes.Equal(left.Relations[i].Table, right.Relations[i].Table) ||
			left.Relations[i].Rows != right.Relations[i].Rows ||
			left.Relations[i].ImageDigest != right.Relations[i].ImageDigest {
			return false
		}
	}
	return left.Seeded == right.Seeded &&
		left.TargetChunkBytes == right.TargetChunkBytes &&
		left.Chunks == right.Chunks && left.SystemRows == right.SystemRows &&
		left.UserRows == right.UserRows && left.CaptureRows == right.CaptureRows &&
		left.PayloadBytes == right.PayloadBytes &&
		left.EncodedBytes == right.EncodedBytes &&
		left.HeaderDigest == right.HeaderDigest &&
		left.LastChunkDigest == right.LastChunkDigest &&
		left.ImageDigest == right.ImageDigest &&
		left.CaptureImageDigest == right.CaptureImageDigest && left.Digest == right.Digest
}
