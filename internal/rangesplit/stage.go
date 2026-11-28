package rangesplit

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	ErrChildStage = errors.New("rangesplit: invalid child stage")
	// ErrChildStageOutcomeUnknown means cursor replacement did not return a
	// definite outcome. An uncertain preimage receipt requires reopening the
	// cursor store before any tail writes; later failures allow exact replay.
	ErrChildStageOutcomeUnknown = errors.New("rangesplit: child stage cursor outcome unknown")
)

const DefaultChildStageCheckpointBytes = 64 << 20

// ChildStageCursorPersistence must durably replace the cursor before it
// returns. raw is borrowed for the call. Tail preimage receipts precede all
// destination writes; completed cursors follow synchronous destination writes.
type ChildStageCursorPersistence func(raw []byte) error

// ChildStageOptions bounds artifact bytes that a crash can replay. Zero uses
// DefaultChildStageCheckpointBytes. ReceiveArtifact also persists its latest
// applied prefix before every return.
type ChildStageOptions struct {
	CheckpointBytes uint64
}

// ChildStage owns one serial, non-serving durable child collection. It applies
// verified artifact rows, validates the complete collection against the exact
// artifact digest, and then accepts consecutive translated tail batches. It
// does not publish routing or ownership.
type ChildStage struct {
	mu sync.Mutex

	partitioner *Partitioner
	expected    ChildArtifactManifest
	collection  *durable.Collection
	collections []*durable.Collection
	cursor      *ChildStageCursor
	// A receipt-save error requires an actual persisted-cursor reload. A
	// successful later callback cannot establish what an earlier failure saved.
	cursorUncertain bool
	// sealedVerified records either the incremental proof completed at seal or
	// the full recovery audit performed while reopening a sealed cursor.
	// Activation reuses that proof instead of scanning the image again.
	sealedVerified bool
	// sealedRoot is the order-independent logical image root authenticated by
	// imageDigest. sealedIdentity / sealedIdentities fence that proof to the exact
	// durable store generation and rooted physical graph through activation.
	sealedRoot       [sha256.Size]byte
	sealedIdentity   durable.ImageIdentity
	sealedIdentities []durable.ImageIdentity

	checkpointBytes uint64
	persistedOffset uint64
	cursorBuffer    []byte
	cursorCodec     ChildStageCursorWorkspace
	scanBuffer      []byte
	verify          ChildArtifactVerifyWorkspace
	validator       childArtifactWriter
	tailVerify      TailBatchVerifyWorkspace
	image           childStageImageWorkspace
	activation      CutoverVerifyWorkspace
}

// NewChildStage creates one stage with the default artifact replay bound.
func NewChildStage(
	partitioner *Partitioner,
	expected ChildArtifactManifest,
	collection *durable.Collection,
	persistedCursor []byte,
) (*ChildStage, error) {
	return NewChildStageWithOptions(
		partitioner, expected, collection, persistedCursor, ChildStageOptions{},
	)
}

// NewChildStageWithOptions creates one stage with an explicit replay bound.
func NewChildStageWithOptions(
	partitioner *Partitioner,
	expected ChildArtifactManifest,
	collection *durable.Collection,
	persistedCursor []byte,
	options ChildStageOptions,
) (*ChildStage, error) {
	if partitioner == nil || partitioner.RelationCount() != 1 {
		return nil, ErrChildStage
	}
	return NewChildStageBundleWithOptions(
		partitioner, expected, []*durable.Collection{collection}, persistedCursor, options,
	)
}

// NewChildStageBundle creates one multi-relation stage with the default
// artifact replay bound. collections must match partitioner.RelationCount() in
// dense relation order (Relation 1 at index 0, Relation 2 at index 1, ...).
func NewChildStageBundle(
	partitioner *Partitioner,
	expected ChildArtifactManifest,
	collections []*durable.Collection,
	persistedCursor []byte,
) (*ChildStage, error) {
	return NewChildStageBundleWithOptions(
		partitioner, expected, collections, persistedCursor, ChildStageOptions{},
	)
}

// NewChildStageBundleWithOptions creates one stage over one or more dense
// relations with an explicit replay bound.
func NewChildStageBundleWithOptions(
	partitioner *Partitioner,
	expected ChildArtifactManifest,
	collections []*durable.Collection,
	persistedCursor []byte,
	options ChildStageOptions,
) (*ChildStage, error) {
	checkpointBytes := options.CheckpointBytes
	if checkpointBytes == 0 {
		checkpointBytes = DefaultChildStageCheckpointBytes
	}
	if checkpointBytes < MaxChildArtifactChunkBytes ||
		validateExpectedChildArtifact(partitioner, expected) != nil ||
		len(collections) == 0 || len(collections) != partitioner.RelationCount() {
		return nil, ErrChildStage
	}
	owned := make([]*durable.Collection, len(collections))
	var rows uint64
	for i, col := range collections {
		relProfile, ok := partitioner.Relation(replication.RelationID(i + 1))
		if !ok || col == nil || !col.SupportsUpdate() || !col.HasSynchronousDurability() ||
			col.HasOpaqueValues() ||
			(relProfile.Kind == replicatedstate.RelationGlobalIndex && (col.HasIndexes() || col.HasSchema())) {
			return nil, ErrChildStage
		}
		for prior := 0; prior < i; prior++ {
			if owned[prior] == col {
				return nil, ErrChildStage
			}
		}
		owned[i] = col
		colRows := col.Len()
		if rows > math.MaxUint64-colRows {
			return nil, ErrChildStage
		}
		rows += colRows
	}
	var cursor *ChildStageCursor
	var err error
	if len(persistedCursor) != 0 {
		cursor, err = OpenChildStageCursor(persistedCursor)
		if err != nil || !childStageCursorMatchesExpected(partitioner, cursor, expected) {
			return nil, ErrChildStage
		}
	}
	if cursor == nil || cursor.phase == ChildStageArtifact {
		if rows > expected.Rows || cursor != nil && rows < cursor.artifactRows {
			return nil, ErrChildStage
		}
	}
	stage := &ChildStage{
		partitioner: partitioner, expected: expected, collection: owned[0], collections: owned,
		cursor: cursor, checkpointBytes: checkpointBytes,
	}
	if cursor != nil {
		stage.persistedOffset = cursor.artifactOffset
		if cursor.phase == ChildStageSealed && stage.verifySealedImage(cursor) != nil {
			return nil, ErrChildStage
		}
		if cursor.phase == ChildStageSealed {
			if !stage.captureSealedIdentitiesLocked() {
				return nil, ErrChildStage
			}
			stage.sealedVerified = true
		}
	}
	return stage, nil
}

func (s *ChildStage) captureSealedIdentitiesLocked() bool {
	if len(s.collections) == 0 {
		return false
	}
	identities := make([]durable.ImageIdentity, len(s.collections))
	for i, col := range s.collections {
		identity, ok := col.DurableImageIdentity()
		if !ok {
			return false
		}
		identities[i] = identity
	}
	s.sealedIdentities = identities
	s.sealedIdentity = identities[0]
	return true
}

func (s *ChildStage) matchesSealedIdentitiesLocked() bool {
	if len(s.sealedIdentities) != len(s.collections) || len(s.collections) == 0 {
		return false
	}
	for i, col := range s.collections {
		if !col.MatchesDurableImage(s.sealedIdentities[i]) {
			return false
		}
	}
	return true
}

// Cursor returns a detached current durable cursor.
func (s *ChildStage) Cursor() (ChildStageCursor, bool) {
	if s == nil {
		return ChildStageCursor{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursor == nil {
		return ChildStageCursor{}, false
	}
	return *s.cursor, true
}

// ArtifactComplete reports whether the exact child image was validated and
// the durable cursor entered tail catch-up.
func (s *ChildStage) ArtifactComplete() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor != nil &&
		(s.cursor.phase == ChildStageTail || s.cursor.phase == ChildStageSealed)
}

// ReceiveArtifact verifies one complete artifact stream. It skips callbacks
// for an already durable prefix only after the verifier proves that prefix
// again. It forces a cursor at return, even below CheckpointBytes.
func (s *ChildStage) ReceiveArtifact(
	r io.Reader,
	persist ChildStageCursorPersistence,
) (ChildArtifactManifest, error) {
	if s == nil || r == nil || persist == nil {
		return ChildArtifactManifest{}, ErrChildStage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursor != nil &&
		(s.cursor.phase == ChildStageTail || s.cursor.phase == ChildStageSealed) {
		return s.expected, nil
	}
	working := s.initialCursor()
	if s.cursor != nil {
		working = *s.cursor
	}
	persistedChunks := working.artifactChunks
	verifiedRows, verifiedPayload := uint64(0), uint64(0)
	manifest, verifyErr := s.partitioner.VerifyChildArtifact(
		r, s.expected.Child,
		ChildArtifactCallbacks{Rows: func(
			checkpoint ChildArtifactCheckpoint,
			rows ChildArtifactRows,
		) error {
			if checkpoint.Sequence >= s.expected.Chunks ||
				verifiedRows > math.MaxUint64-checkpoint.Rows ||
				verifiedPayload > math.MaxUint64-checkpoint.PayloadBytes {
				return ErrChildStage
			}
			verifiedRows += checkpoint.Rows
			verifiedPayload += checkpoint.PayloadBytes
			if verifiedRows > s.expected.Rows || verifiedPayload > s.expected.PayloadBytes ||
				checkpoint.EndOffset >= s.expected.EncodedBytes {
				return ErrChildStage
			}
			if checkpoint.Sequence < persistedChunks {
				if checkpoint.Sequence+1 == persistedChunks &&
					(checkpoint.Digest != working.lastChunkDigest ||
						checkpoint.EndOffset != working.artifactOffset ||
						verifiedRows != working.artifactRows ||
						verifiedPayload != working.artifactPayload) {
					return ErrChildStage
				}
				return nil
			}
			if checkpoint.Sequence != working.artifactChunks {
				return ErrChildStage
			}
			if err := s.applyArtifactRows(checkpoint.Relation, rows); err != nil {
				return err
			}
			if err := s.accumulateArtifactRows(&working, checkpoint.Relation, rows); err != nil {
				return err
			}
			working.artifactChunks++
			working.artifactRows = verifiedRows
			working.artifactPayload = verifiedPayload
			working.artifactOffset = checkpoint.EndOffset
			working.lastChunkDigest = checkpoint.Digest
			if working.artifactOffset-s.persistedOffset >= s.checkpointBytes {
				return s.persistCursor(&working, persist)
			}
			return nil
		}},
		&s.verify,
	)
	if working.artifactChunks > persistedChunks &&
		(s.cursor == nil || working.artifactChunks > s.cursor.artifactChunks) {
		if persistErr := s.persistCursor(&working, persist); persistErr != nil {
			if verifyErr != nil {
				return ChildArtifactManifest{}, errors.Join(verifyErr, persistErr)
			}
			return ChildArtifactManifest{}, persistErr
		}
	}
	if verifyErr != nil {
		return ChildArtifactManifest{}, verifyErr
	}
	if !equalChildArtifactManifest(manifest, s.expected) {
		return ChildArtifactManifest{}, ErrChildStage
	}
	if err := s.validateDestinationArtifact(); err != nil {
		return ChildArtifactManifest{}, err
	}
	tail := s.initialCursor()
	tail.phase = ChildStageTail
	tail.artifactChunks = s.expected.Chunks
	tail.artifactRows = s.expected.Rows
	tail.artifactPayload = s.expected.PayloadBytes
	tail.artifactOffset = s.expected.EncodedBytes
	tail.lastChunkDigest = s.expected.LastChunkDigest
	tail.imageRows = working.imageRows
	tail.imageBytes = working.imageBytes
	tail.imageDigest = working.imageDigest
	if err := s.persistCursor(&tail, persist); err != nil {
		return ChildArtifactManifest{}, err
	}
	return manifest, nil
}

// ApplyTailBatch applies one exact child batch and then advances the durable
// cursor. Before changing rows it verifies their preimages and durably records
// the exact batch receipt. Recovery can replay only that entry's before/after
// images while the child remains non-serving and serial.
func (s *ChildStage) ApplyTailBatch(
	batch TailBatch,
	persist ChildStageCursorPersistence,
) error {
	if s == nil || persist == nil {
		return ErrChildStage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursorUncertain {
		return ErrChildStageOutcomeUnknown
	}
	if s.cursor == nil ||
		(s.cursor.phase != ChildStageTail && s.cursor.phase != ChildStageSealed) ||
		s.partitioner.VerifyTailBatch(batch, &s.tailVerify) != nil ||
		batch.Child != s.expected.Child ||
		batch.SourceBaseDigest != s.expected.Source.BaseDigest ||
		batch.ChildBaseDigest != s.expected.Digest {
		return ErrChildStage
	}
	current := s.cursor
	if current.pendingBatchDigest != ([sha256.Size]byte{}) && current.pendingBatchDigest != batch.Digest {
		return ErrChildStage
	}
	if batch.Applied == current.applied {
		if current.lastBatchDigest != ([sha256.Size]byte{}) &&
			batch.Digest == current.lastBatchDigest && batch.Term == current.term &&
			batch.EntryDigest == current.entryDigest &&
			batch.AfterDataChainDigest == current.dataChainDigest &&
			batch.AfterRouteGeneration == current.routeGeneration {
			return nil
		}
		return ErrChildStage
	}
	if current.phase == ChildStageSealed {
		return ErrChildStage
	}
	if current.applied == math.MaxUint64 || batch.Applied != current.applied+1 ||
		batch.Term < current.term ||
		batch.PreviousEntryDigest != current.entryDigest ||
		batch.BeforeDataChainDigest != current.dataChainDigest ||
		!s.validTailBatchCoordinates(batch, current.routeGeneration) {
		return ErrChildStage
	}
	if err := s.verifyTailPreimages(batch, current.pendingBatchDigest != ([sha256.Size]byte{})); err != nil {
		return err
	}
	next := *current
	if err := s.accumulateTailBatch(&next, batch); err != nil {
		return err
	}
	if batch.Operations != 0 && current.pendingBatchDigest == ([sha256.Size]byte{}) {
		receipt := *current
		receipt.pendingBatchDigest = batch.Digest
		if err := s.persistCursor(&receipt, persist); err != nil {
			s.cursorUncertain = true
			return err
		}
	}
	if err := s.applyTailOperations(batch); err != nil {
		return err
	}
	next.pendingBatchDigest = [sha256.Size]byte{}
	next.applied = batch.Applied
	next.term = batch.Term
	next.entryDigest = batch.EntryDigest
	next.dataChainDigest = batch.AfterDataChainDigest
	next.routeGeneration = batch.AfterRouteGeneration
	next.lastBatchDigest = batch.Digest
	sealed := batch.beforeCoordinates() != batch.afterCoordinates()
	if sealed {
		next.phase = ChildStageSealed
		if err := s.sealAccumulatedImage(&next); err != nil {
			return err
		}
		// Bind the seal to the final physical root, not a durable redo overlay.
		// Checkpoint-group activation must discharge that overlay before it
		// publishes its descriptor; folding it later would invalidate the exact
		// image identity retained below. This folds only the bounded journal,
		// without rescanning the child rows or weakening the image fence.
		for _, col := range s.collections {
			if err := col.Flush(); err != nil {
				return err
			}
		}
	}
	if err := s.persistCursor(&next, persist); err != nil {
		return err
	}
	if sealed {
		if !s.captureSealedIdentitiesLocked() {
			return ErrChildStage
		}
		s.sealedVerified = true
	}
	return nil
}

func (s *ChildStage) validTailBatchCoordinates(
	batch TailBatch,
	currentRouteGeneration uint64,
) bool {
	before, after := batch.beforeCoordinates(), batch.afterCoordinates()
	if before != s.partitioner.initialCoordinates(currentRouteGeneration) ||
		before.RouteGeneration != currentRouteGeneration {
		return false
	}
	if after == before {
		return true
	}
	retained := s.partitioner.children[s.partitioner.retained]
	return s.partitioner.sealCoordinates(before) == after && batch.TransitionCount == 0 &&
		after.OwnershipEpoch == uint64(retained.OwnershipEpoch) &&
		after.RoutingVersion == uint64(s.partitioner.target)
}

func (s *ChildStage) initialCursor() ChildStageCursor {
	return ChildStageCursor{
		phase: ChildStageArtifact, child: s.expected.Child,
		planDigest: s.expected.PlanDigest, placementDigest: s.expected.PlacementDigest,
		artifactDigest: s.expected.Digest, headerDigest: s.expected.HeaderDigest,
		lastChunkDigest: s.expected.HeaderDigest,
		dataChainDigest: s.expected.Source.DataChainDigest,
		baseDigest:      s.expected.Source.BaseDigest,
		entryDigest:     s.expected.Source.EntryDigest,
		applied:         s.expected.Source.Applied, term: s.expected.Source.Term,
		routeGeneration: s.expected.Source.RouteGeneration,
	}
}

func (s *ChildStage) persistCursor(
	next *ChildStageCursor,
	persist ChildStageCursorPersistence,
) error {
	encoded, err := AppendChildStageCursorWithWorkspace(
		s.cursorBuffer[:0], next, &s.cursorCodec,
	)
	if err != nil {
		return err
	}
	s.cursorBuffer = encoded
	if err := persist(encoded); err != nil {
		return errors.Join(ErrChildStageOutcomeUnknown, err)
	}
	copy := *next
	s.cursor = &copy
	s.persistedOffset = next.artifactOffset
	return nil
}

func (s *ChildStage) applyArtifactRows(relation replication.RelationID, rows ChildArtifactRows) error {
	if relation == 0 || int(relation) > len(s.collections) || s.collections[relation-1] == nil {
		return ErrChildStage
	}
	target := s.collections[relation-1]
	iterator := rows.Iterator()
	var pendingKey, pendingValue []byte
	pending := false
	for pending || iterator.remaining != 0 {
		added := 0
		err := target.Update(func(batch *durable.WriteBatch) error {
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
			return ErrChildStage
		}
	}
	return nil
}

func (s *ChildStage) applyTailOperations(batch TailBatch) error {
	iterator := batch.Iterator()
	var pending TailOperation
	hasPending := false
	for {
		if !hasPending {
			if !iterator.Next() {
				return nil
			}
			pending = iterator.Operation()
			hasPending = true
		}
		targetRel := pending.Relation
		if targetRel == 0 || int(targetRel) > len(s.collections) || s.collections[targetRel-1] == nil {
			return ErrChildStage
		}
		target := s.collections[targetRel-1]
		added := 0
		err := target.Update(func(write *durable.WriteBatch) error {
			for hasPending && pending.Relation == targetRel {
				var err error
				switch pending.Kind {
				case replication.MutationPut:
					err = write.Put(pending.Key, pending.Value)
				case replication.MutationDelete:
					err = write.Delete(pending.Key)
				default:
					return ErrChildStage
				}
				if err != nil {
					if errors.Is(err, durable.ErrBatchTooLarge) && added != 0 {
						return nil
					}
					return err
				}
				hasPending = false
				added++
				if iterator.Next() {
					pending = iterator.Operation()
					hasPending = true
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if added == 0 {
			return ErrChildStage
		}
	}
}

func (s *ChildStage) validateDestinationArtifact() error {
	writer := &s.validator
	if err := writer.prepare(
		s.partitioner, s.expected.Child, s.expected.Source,
		int(s.expected.TargetChunkBytes), io.Discard, nil,
	); err != nil {
		return err
	}
	if err := writer.writeHeader(); err != nil {
		return err
	}
	for ordinal, col := range s.collections {
		if err := writer.setRelation(replication.RelationID(ordinal + 1)); err != nil {
			return err
		}
		buffer, err := col.RangeRawCurrentBuffer(s.scanBuffer, writer.accept)
		s.scanBuffer = buffer
		if err != nil {
			return err
		}
	}
	manifest, err := writer.finish(s.partitioner, s.expected.Source)
	if err != nil {
		return err
	}
	if !equalChildArtifactManifest(manifest, s.expected) {
		return ErrChildStage
	}
	return nil
}

func validateExpectedChildArtifact(
	p *Partitioner,
	expected ChildArtifactManifest,
) error {
	if p == nil || !expected.Present || int(expected.Child) >= int(p.childCount) ||
		expected.Child == p.retained || expected.PlanDigest != p.digest ||
		expected.PlacementDigest != p.program.Digest() ||
		expected.TargetRoutingVersion != p.target ||
		expected.Descriptor != p.artifactDescriptor(expected.Child) ||
		expected.Digest == ([sha256.Size]byte{}) {
		return ErrChildStage
	}
	target, err := normalizeChildArtifactTarget(int(expected.TargetChunkBytes))
	if err != nil || target != int(expected.TargetChunkBytes) {
		return ErrChildStage
	}
	hasher := sha256.New()
	var computed [sha256.Size]byte
	header, headerDigest, err := makeChildArtifactHeader(
		p, expected.Child, expected.Source, target, nil, hasher, &computed,
	)
	if err != nil || headerDigest != expected.HeaderDigest {
		return ErrChildStage
	}
	if expected.Rows > math.MaxUint64/childArtifactRowHeaderBytes ||
		expected.RowBytes > math.MaxUint64-expected.Rows*childArtifactRowHeaderBytes ||
		expected.PayloadBytes != expected.RowBytes+expected.Rows*childArtifactRowHeaderBytes ||
		expected.Chunks > expected.Rows ||
		expected.Chunks > (math.MaxUint64-uint64(len(header))-childArtifactFooterBytes)/
			(childArtifactChunkHeaderBytes+sha256.Size) {
		return ErrChildStage
	}
	overhead := expected.Chunks * (childArtifactChunkHeaderBytes + sha256.Size)
	if expected.PayloadBytes > math.MaxUint64-uint64(len(header))-overhead-childArtifactFooterBytes ||
		expected.EncodedBytes != uint64(len(header))+overhead+
			expected.PayloadBytes+childArtifactFooterBytes ||
		expected.PayloadBytes >= expected.EncodedBytes {
		return ErrChildStage
	}
	if expected.Chunks == 0 {
		if expected.Rows != 0 || expected.RowBytes != 0 || expected.PayloadBytes != 0 ||
			expected.LastChunkDigest != expected.HeaderDigest {
			return ErrChildStage
		}
	} else if expected.Rows == 0 || expected.PayloadBytes == 0 ||
		expected.LastChunkDigest == ([sha256.Size]byte{}) {
		return ErrChildStage
	}
	var footer [childArtifactFooterBytes]byte
	copy(footer[0:8], childArtifactFooterMagic[:])
	binary.LittleEndian.PutUint16(footer[8:10], childArtifactFormat)
	binary.LittleEndian.PutUint16(footer[10:12], childArtifactFooterBytes)
	binary.LittleEndian.PutUint32(footer[12:16], childArtifactFooterBytes)
	binary.LittleEndian.PutUint64(footer[16:24], expected.Chunks)
	binary.LittleEndian.PutUint64(footer[24:32], expected.Rows)
	binary.LittleEndian.PutUint64(footer[32:40], expected.RowBytes)
	binary.LittleEndian.PutUint64(footer[40:48], expected.PayloadBytes)
	binary.LittleEndian.PutUint64(footer[48:56], expected.EncodedBytes)
	binary.LittleEndian.PutUint64(footer[56:64], uint64(expected.Child))
	copy(footer[64:96], expected.LastChunkDigest[:])
	copy(footer[96:128], expected.HeaderDigest[:])
	if childArtifactDigest(childArtifactFooterDomain, footer[:128]) != expected.Digest {
		return ErrChildStage
	}
	return nil
}

// ValidateChildStageCursor binds recovered destination progress to one exact
// child artifact and this immutable partition plan. It performs no I/O and
// grants neither serving nor cutover authority.
func (p *Partitioner) ValidateChildStageCursor(
	expected ChildArtifactManifest,
	cursor ChildStageCursor,
) error {
	if validateExpectedChildArtifact(p, expected) != nil ||
		!childStageCursorMatchesExpected(p, &cursor, expected) {
		return ErrChildStage
	}
	return nil
}

func childStageCursorMatchesExpected(
	p *Partitioner,
	cursor *ChildStageCursor,
	expected ChildArtifactManifest,
) bool {
	if p == nil || cursor == nil || cursor.child != expected.Child ||
		cursor.planDigest != expected.PlanDigest ||
		cursor.placementDigest != expected.PlacementDigest ||
		cursor.artifactDigest != expected.Digest ||
		cursor.headerDigest != expected.HeaderDigest ||
		cursor.baseDigest != expected.Source.BaseDigest ||
		cursor.artifactChunks > expected.Chunks || cursor.artifactRows > expected.Rows ||
		cursor.artifactPayload > expected.PayloadBytes ||
		cursor.artifactOffset > expected.EncodedBytes {
		return false
	}
	if cursor.phase == ChildStageArtifact {
		return cursor.routeGeneration == expected.Source.RouteGeneration &&
			cursor.imageRows == cursor.artifactRows &&
			cursor.imageRows <= expected.Rows && cursor.imageBytes <= expected.RowBytes &&
			cursor.applied == expected.Source.Applied &&
			cursor.term == expected.Source.Term &&
			cursor.dataChainDigest == expected.Source.DataChainDigest &&
			cursor.entryDigest == expected.Source.EntryDigest &&
			cursor.artifactOffset < expected.EncodedBytes &&
			(cursor.artifactChunks != expected.Chunks ||
				cursor.lastChunkDigest == expected.LastChunkDigest)
	}
	if cursor.phase != ChildStageTail && cursor.phase != ChildStageSealed ||
		cursor.artifactChunks != expected.Chunks ||
		cursor.artifactRows != expected.Rows ||
		cursor.artifactPayload != expected.PayloadBytes ||
		cursor.artifactOffset != expected.EncodedBytes ||
		cursor.lastChunkDigest != expected.LastChunkDigest ||
		cursor.applied < expected.Source.Applied || cursor.term < expected.Source.Term {
		return false
	}
	if cursor.phase == ChildStageTail &&
		cursor.routeGeneration != expected.Source.RouteGeneration {
		return false
	}
	if cursor.phase == ChildStageSealed &&
		(expected.Source.RouteGeneration == math.MaxUint64 ||
			cursor.routeGeneration != p.sealCoordinates(p.initialCoordinates(expected.Source.RouteGeneration)).RouteGeneration) {
		return false
	}
	if cursor.applied == expected.Source.Applied {
		return cursor.term == expected.Source.Term &&
			cursor.dataChainDigest == expected.Source.DataChainDigest &&
			cursor.entryDigest == expected.Source.EntryDigest &&
			cursor.lastBatchDigest == ([sha256.Size]byte{})
	}
	return cursor.lastBatchDigest != ([sha256.Size]byte{})
}

func equalChildArtifactManifest(left, right ChildArtifactManifest) bool {
	return left.Present == right.Present && left.Child == right.Child &&
		left.PlanDigest == right.PlanDigest &&
		left.PlacementDigest == right.PlacementDigest && left.Source == right.Source &&
		left.TargetRoutingVersion == right.TargetRoutingVersion &&
		left.Descriptor == right.Descriptor &&
		left.TargetChunkBytes == right.TargetChunkBytes &&
		left.Chunks == right.Chunks && left.Rows == right.Rows &&
		left.RowBytes == right.RowBytes && left.PayloadBytes == right.PayloadBytes &&
		left.EncodedBytes == right.EncodedBytes &&
		left.HeaderDigest == right.HeaderDigest &&
		left.LastChunkDigest == right.LastChunkDigest && left.Digest == right.Digest
}
