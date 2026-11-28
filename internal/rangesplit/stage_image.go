package rangesplit

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

var (
	childStageImageDomain = []byte("vibedb/range-split/child-stage-image\x00")
	childStageRowDomain   = []byte("vibedb/range-split/child-stage-row\x00")
	childStageEmptyDomain = []byte("vibedb/range-split/child-stage-empty\x00")
)

// childStageImageAccumulator is a constant-space authenticated multiset of
// rows. Each row contributes SHA-256(domain, key, value length, value digest)
// to a 256-bit modular sum. Keys are unique in the collection, so a logical
// replace subtracts the authenticated before witness and adds the after row.
// The construction retains SHA-256's 128-bit collision target while allowing
// O(1) insert, replace, and delete updates without an auxiliary index.
type childStageImageAccumulator struct {
	rows  uint64
	bytes uint64
	root  [sha256.Size]byte
}

type childStageImageWorkspace struct {
	snapshot         durable.Snapshot
	document         distribution.DocumentPointWorkspace
	scan             childStageImageScan
	visit            func(key, document []byte) error
	bound            *childStageImageScan
	scratch          []byte
	hasher           hash.Hash
	digest           [sha256.Size]byte
	value            [sha256.Size]byte
	size             [8]byte
	fixed            [56]byte
	canonicalEntries []vibejson.IndexEntry
	canonical        storeio.CanonicalWorkspace
}

type childStageImageScan struct {
	stage       *ChildStage
	relation    replication.RelationID
	workspace   *childStageImageWorkspace
	cursor      *ChildStageCursor
	accumulator childStageImageAccumulator
}

func (s *ChildStage) accumulateArtifactRows(
	cursor *ChildStageCursor,
	relation replication.RelationID,
	rows ChildArtifactRows,
) error {
	if s == nil || cursor == nil || cursor.phase != ChildStageArtifact ||
		relation == 0 || int(relation) > s.partitioner.RelationCount() {
		return ErrChildStage
	}
	multiRelation := s.partitioner.RelationCount() > 1
	accumulator := childStageImageAccumulator{
		rows: cursor.imageRows, bytes: cursor.imageBytes, root: cursor.imageDigest,
	}
	iterator := rows.Iterator()
	for iterator.remaining != 0 {
		key, value, ok := iterator.Next()
		if !ok || accumulator.addRelationRow(&s.image, relation, multiRelation, key, value) != nil {
			return ErrChildStage
		}
	}
	cursor.imageRows, cursor.imageBytes = accumulator.rows, accumulator.bytes
	cursor.imageDigest = accumulator.root
	return nil
}

func (s *ChildStage) accumulateTailBatch(cursor *ChildStageCursor, batch TailBatch) error {
	if s == nil || cursor == nil || cursor.phase != ChildStageTail {
		return ErrChildStage
	}
	multiRelation := s.partitioner.RelationCount() > 1
	accumulator := childStageImageAccumulator{
		rows: cursor.imageRows, bytes: cursor.imageBytes, root: cursor.imageDigest,
	}
	iterator := batch.Iterator()
	for iterator.Next() {
		operation := iterator.Operation()
		before := operation.BeforeWitness
		if before.Present {
			if err := accumulator.removeRelationWitness(
				&s.image, operation.Relation, multiRelation, operation.Key, before.DocumentBytes, before.Digest,
			); err != nil {
				return errors.Join(ErrChildStage, err)
			}
		}
		if operation.Value != nil {
			if accumulator.addRelationRow(&s.image, operation.Relation, multiRelation, operation.Key, operation.Value) != nil {
				return ErrChildStage
			}
		}
	}
	if iterator.wireInvalid {
		return ErrChildStage
	}
	cursor.imageRows, cursor.imageBytes = accumulator.rows, accumulator.bytes
	cursor.imageDigest = accumulator.root
	return nil
}

func (a *childStageImageAccumulator) addRow(workspace *childStageImageWorkspace, key, value []byte) error {
	return a.addRelationRow(workspace, 1, false, key, value)
}

func (a *childStageImageAccumulator) addRelationRow(
	workspace *childStageImageWorkspace,
	relation replication.RelationID,
	multiRelation bool,
	key, value []byte,
) error {
	if workspace == nil || len(value) == 0 {
		return ErrChildStage
	}
	workspace.value = sha256.Sum256(value)
	return a.addWitness(workspace, relation, multiRelation, key, uint32(len(value)), workspace.value)
}

func (a *childStageImageAccumulator) addWitness(
	workspace *childStageImageWorkspace,
	relation replication.RelationID,
	multiRelation bool,
	key []byte, valueBytes uint32,
	valueDigest [sha256.Size]byte,
) error {
	rowBytes := uint64(len(key)) + uint64(valueBytes)
	if a == nil || len(key) == 0 || valueBytes == 0 ||
		a.rows == math.MaxUint64 || a.bytes > math.MaxUint64-rowBytes {
		return ErrChildStage
	}
	digest := childStageRowDigest(workspace, relation, multiRelation, key, valueBytes, valueDigest)
	addChildStageDigest(&a.root, digest)
	a.rows++
	a.bytes += rowBytes
	return nil
}

func (a *childStageImageAccumulator) removeWitness(
	workspace *childStageImageWorkspace, key []byte, valueBytes uint32,
	valueDigest [sha256.Size]byte,
) error {
	return a.removeRelationWitness(workspace, 1, false, key, valueBytes, valueDigest)
}

func (a *childStageImageAccumulator) removeRelationWitness(
	workspace *childStageImageWorkspace,
	relation replication.RelationID,
	multiRelation bool,
	key []byte, valueBytes uint32,
	valueDigest [sha256.Size]byte,
) error {
	rowBytes := uint64(len(key)) + uint64(valueBytes)
	if a == nil || len(key) == 0 || valueBytes == 0 || a.rows == 0 || a.bytes < rowBytes {
		return ErrChildStage
	}
	digest := childStageRowDigest(workspace, relation, multiRelation, key, valueBytes, valueDigest)
	subtractChildStageDigest(&a.root, digest)
	a.rows--
	a.bytes -= rowBytes
	return nil
}

func childStageRowDigest(
	workspace *childStageImageWorkspace,
	relation replication.RelationID,
	multiRelation bool,
	key []byte, valueBytes uint32,
	valueDigest [sha256.Size]byte,
) [sha256.Size]byte {
	if workspace.hasher == nil {
		workspace.hasher = sha256.New()
	}
	h := workspace.hasher
	h.Reset()
	_, _ = h.Write(childStageRowDomain)
	if multiRelation {
		binary.LittleEndian.PutUint16(workspace.size[:2], uint16(relation))
		_, _ = h.Write(workspace.size[:2])
	}
	hashTailFrame(h, &workspace.size, key)
	binary.LittleEndian.PutUint64(workspace.size[:], uint64(valueBytes))
	_, _ = h.Write(workspace.size[:])
	_, _ = h.Write(valueDigest[:])
	_ = h.Sum(workspace.digest[:0])
	return workspace.digest
}

func addChildStageDigest(target *[sha256.Size]byte, value [sha256.Size]byte) {
	carry := uint64(0)
	for offset := 0; offset < sha256.Size; offset += 8 {
		next, nextCarry := bits.Add64(
			binary.LittleEndian.Uint64(target[offset:offset+8]),
			binary.LittleEndian.Uint64(value[offset:offset+8]), carry,
		)
		binary.LittleEndian.PutUint64(target[offset:offset+8], next)
		carry = nextCarry
	}
}

func subtractChildStageDigest(target *[sha256.Size]byte, value [sha256.Size]byte) {
	borrow := uint64(0)
	for offset := 0; offset < sha256.Size; offset += 8 {
		next, nextBorrow := bits.Sub64(
			binary.LittleEndian.Uint64(target[offset:offset+8]),
			binary.LittleEndian.Uint64(value[offset:offset+8]), borrow,
		)
		binary.LittleEndian.PutUint64(target[offset:offset+8], next)
		borrow = nextBorrow
	}
}

// sealAccumulatedImage is O(1): artifact receipt and every tail apply already
// advanced the authenticated root stored in the durable cursor.
func (s *ChildStage) sealAccumulatedImage(cursor *ChildStageCursor) error {
	if s == nil || cursor == nil || cursor.phase != ChildStageSealed ||
		cursor.lastBatchDigest == ([sha256.Size]byte{}) ||
		(cursor.imageRows == 0) != (cursor.imageBytes == 0) {
		return ErrChildStage
	}
	root := cursor.imageDigest
	if cursor.imageRows == 0 {
		root = sha256.Sum256(childStageEmptyDomain)
	}
	s.sealedRoot = root
	cursor.imageDigest = s.terminalImageDigest(cursor, root)
	if cursor.imageDigest == ([sha256.Size]byte{}) {
		return ErrChildStage
	}
	return nil
}

func (s *ChildStage) terminalImageDigest(
	cursor *ChildStageCursor, root [sha256.Size]byte,
) [sha256.Size]byte {
	workspace := &s.image
	if workspace.hasher == nil {
		workspace.hasher = sha256.New()
	}
	h := workspace.hasher
	h.Reset()
	_, _ = h.Write(childStageImageDomain)
	_, _ = h.Write(cursor.planDigest[:])
	_, _ = h.Write(cursor.placementDigest[:])
	_, _ = h.Write(cursor.artifactDigest[:])
	_, _ = h.Write(cursor.lastBatchDigest[:])
	_, _ = h.Write(cursor.dataChainDigest[:])
	_, _ = h.Write(cursor.baseDigest[:])
	_, _ = h.Write(cursor.entryDigest[:])
	clear(workspace.fixed[:])
	workspace.fixed[0] = cursor.child
	binary.LittleEndian.PutUint64(workspace.fixed[8:16], cursor.applied)
	binary.LittleEndian.PutUint64(workspace.fixed[16:24], cursor.term)
	binary.LittleEndian.PutUint64(workspace.fixed[24:32], cursor.routeGeneration)
	binary.LittleEndian.PutUint64(
		workspace.fixed[32:40], uint64(s.partitioner.children[cursor.child].OwnershipEpoch),
	)
	binary.LittleEndian.PutUint64(workspace.fixed[40:48], uint64(s.partitioner.target))
	_, _ = h.Write(workspace.fixed[:48])
	binary.LittleEndian.PutUint64(workspace.fixed[0:8], cursor.imageRows)
	binary.LittleEndian.PutUint64(workspace.fixed[8:16], cursor.imageBytes)
	_, _ = h.Write(workspace.fixed[:16])
	_, _ = h.Write(root[:])
	_ = h.Sum(workspace.digest[:0])
	return workspace.digest
}

// A sealed cursor recovered after a crash is audited against the physical
// collection once. This is recovery work, not cutover work, and detects store
// corruption or out-of-band mutation without putting an O(rows) scan on the
// normal split seal path.
func (s *ChildStage) verifySealedImage(cursor *ChildStageCursor) (resultErr error) {
	if s == nil || len(s.collections) == 0 {
		return ErrChildStage
	}
	workspace := &s.image
	if err := s.beginImageProof(cursor); err != nil {
		return err
	}
	defer s.cancelImageProof()
	for ordinal, collection := range s.collections {
		if collection == nil {
			return ErrChildStage
		}
		workspace.scan.relation = replication.RelationID(ordinal + 1)
		if err := collection.SnapshotInto(&workspace.snapshot); err != nil {
			return err
		}
		buffer, err := workspace.snapshot.RangeRawBuffer(workspace.scratch, workspace.visit)
		workspace.scratch = buffer
		closeErr := workspace.snapshot.Close()
		if err != nil || closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return s.finishImageProof()
}

func (s *ChildStage) beginImageProof(cursor *ChildStageCursor) error {
	if s == nil || cursor == nil || cursor.phase != ChildStageSealed ||
		cursor.lastBatchDigest == ([sha256.Size]byte{}) {
		return ErrChildStage
	}
	workspace := &s.image
	workspace.scan = childStageImageScan{stage: s, workspace: workspace, cursor: cursor}
	if workspace.visit == nil || workspace.bound != &workspace.scan {
		workspace.visit = workspace.scan.visitRow
		workspace.bound = &workspace.scan
	}
	return nil
}

func (s *ChildStage) finishImageProof() error {
	if s == nil {
		return ErrChildStage
	}
	workspace := &s.image
	scan := &workspace.scan
	if scan.stage != s || scan.workspace != workspace || scan.cursor == nil {
		return ErrChildStage
	}
	cursor, accumulator := scan.cursor, scan.accumulator
	scan.stage, scan.workspace, scan.cursor = nil, nil, nil
	root := accumulator.root
	if accumulator.rows == 0 {
		root = sha256.Sum256(childStageEmptyDomain)
	}
	got := s.terminalImageDigest(cursor, root)
	if accumulator.rows != cursor.imageRows || accumulator.bytes != cursor.imageBytes ||
		got != cursor.imageDigest {
		return ErrChildStage
	}
	s.sealedRoot = root
	return nil
}

func (s *ChildStage) cancelImageProof() {
	if s == nil {
		return
	}
	s.image.scan.stage, s.image.scan.workspace, s.image.scan.cursor = nil, nil, nil
}

func (s *childStageImageScan) visitRow(key, document []byte) error {
	if s.stage == nil || s.workspace == nil || s.cursor == nil || s.relation == 0 {
		return ErrChildStage
	}
	point, err := s.stage.partitioner.RelationPoint(s.relation, key, document, &s.workspace.document)
	if err != nil || s.stage.partitioner.childFor(point) != int(s.stage.expected.Child) {
		return errors.Join(ErrChildStage, err)
	}
	return s.accumulator.addRelationRow(s.workspace, s.relation, s.stage.partitioner.RelationCount() > 1, key, document)
}
