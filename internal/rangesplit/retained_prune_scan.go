package rangesplit

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (p *RetainedPruner) advanceRetainedVerification(
	snapshot *replicatedstate.ReadSnapshot,
	capture *SourceCapture,
	limits RetainedPruneLimits,
	persist RetainedPruneCursorPersistence,
	workspace *RetainedPruneWorkspace,
) (RetainedPruneBatch, bool, error) {
	collection, ok := snapshot.Relation(p.cursor.relation)
	if !ok || collection == nil || !fenceMatchesRetainedCursor(snapshot.Fence(), &p.cursor) ||
		!captureMatchesRetainedCursor(capture, &p.cursor) {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	h := retainedPruneHasher(workspace)
	_, _ = h.Write(retainedPruneProofDomain)
	_, _ = h.Write(p.cursor.retainedDigest[:])
	workspace.resume = append(workspace.resume[:0], p.cursor.scanAfter...)
	var rows, byteCount uint64
	stopped := false
	buffer, scanErr := collection.RangeAfterDocuments(
		p.cursor.scanAfter, workspace.scanRaw, func(key, document []byte) error {
			if rows >= limits.MaxScanRows {
				stopped = true
				return errRetainedPruneScanStop
			}
			point, pointErr := p.partitioner.RelationPoint(p.cursor.relation, key, document, &workspace.document)
			if pointErr != nil || p.partitioner.childFor(point) != int(p.partitioner.retained) {
				return errors.Join(ErrRetainedPrune, pointErr)
			}
			rowBytes := uint64(len(key)) + uint64(len(document))
			if rows == math.MaxUint64 || byteCount > math.MaxUint64-rowBytes {
				return ErrRetainedPrune
			}
			rows++
			byteCount += rowBytes
			workspace.resume = append(workspace.resume[:0], key...)
			binary.LittleEndian.PutUint16(workspace.fixed[:2], uint16(p.cursor.relation))
			_, _ = h.Write(workspace.fixed[:2])
			hashTailFrame(h, &workspace.size, key)
			hashTailFrame(h, &workspace.size, document)
			return nil
		},
	)
	workspace.scanRaw = buffer
	if scanErr != nil && !errors.Is(scanErr, errRetainedPruneScanStop) {
		return RetainedPruneBatch{}, false, scanErr
	}
	next := p.cursor
	if !addRetainedProgress(&next.remainingRows, rows) ||
		!addRetainedProgress(&next.remainingBytes, byteCount) {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	next.scanAfter = workspace.resume
	if p.cursor.relation == 1 {
		next.snapshotGeneration = collection.Generation()
	}
	_ = h.Sum(next.retainedDigest[:0])
	if !stopped && scanErr == nil {
		if uint16(next.relation) < next.relationCount {
			next.relation++
			next.scanAfter = nil
		} else {
			next.phase = RetainedPruneComplete
		}
	}
	return RetainedPruneBatch{}, false, p.persistCursor(next, persist)
}

type retainedPruneScanned struct {
	rows  uint64
	bytes uint64
}

type retainedPruneScan struct {
	partitioner *Partitioner
	relation    replication.RelationID
	workspace   *RetainedPruneWorkspace
	limits      RetainedPruneLimits
	scanned     retainedPruneScanned
	keyBytes    uint64
	stopped     bool
}

func (p *RetainedPruner) scan(
	snapshot *replicatedstate.ReadSnapshot,
	limits RetainedPruneLimits,
	workspace *RetainedPruneWorkspace,
) (RetainedPruneBatch, retainedPruneScanned, bool, error) {
	collection, ok := snapshot.Relation(p.cursor.relation)
	if !ok || collection == nil {
		return RetainedPruneBatch{}, retainedPruneScanned{}, false, ErrRetainedPrune
	}
	if cap(workspace.keys) < limits.MaxKeys {
		workspace.keys = make([][]byte, 0, limits.MaxKeys)
		workspace.documents = make([][]byte, 0, limits.MaxKeys)
	} else {
		workspace.keys = workspace.keys[:0]
		workspace.documents = workspace.documents[:0]
	}
	if cap(workspace.arena) < limits.MaxKeyBytes {
		workspace.arena = make([]byte, 0, limits.MaxKeyBytes)
	} else {
		workspace.arena = workspace.arena[:0]
	}
	workspace.docArena = workspace.docArena[:0]
	workspace.resume = append(workspace.resume[:0], p.cursor.scanAfter...)
	workspace.scan = retainedPruneScan{
		partitioner: p.partitioner, relation: p.cursor.relation, workspace: workspace, limits: limits,
	}
	if workspace.visit == nil || workspace.bound != &workspace.scan {
		workspace.visit = workspace.scan.visitRow
		workspace.bound = &workspace.scan
	}
	buffer, scanErr := collection.RangeAfterDocuments(
		p.cursor.scanAfter, workspace.scanRaw, workspace.visit,
	)
	workspace.scanRaw = buffer
	scanned, keyBytes, stopped := workspace.scan.scanned,
		workspace.scan.keyBytes, workspace.scan.stopped
	workspace.scan.partitioner = nil
	workspace.scan.workspace = nil
	if scanErr != nil && !errors.Is(scanErr, errRetainedPruneScanStop) {
		return RetainedPruneBatch{}, retainedPruneScanned{}, false, scanErr
	}
	batch := RetainedPruneBatch{
		relation: p.cursor.relation,
		Count:    uint64(len(workspace.keys)), KeyBytes: keyBytes,
		DocumentBytes: uint64(len(workspace.docArena)),
		keys:          workspace.keys, documents: workspace.documents,
	}
	if batch.Count != 0 {
		batch.Digest = p.hashPruneBatchAt(p.cursor.applied, &p.cursor.entry, workspace.resume, workspace)
	}
	return batch, scanned, !stopped && scanErr == nil, nil
}

func (s *retainedPruneScan) visitRow(key, document []byte) error {
	workspace := s.workspace
	if s.partitioner == nil || workspace == nil {
		return ErrRetainedPrune
	}
	if s.scanned.rows >= s.limits.MaxScanRows {
		s.stopped = true
		return errRetainedPruneScanStop
	}
	point, err := s.partitioner.RelationPoint(s.relation, key, document, &workspace.document)
	if err != nil {
		return errors.Join(ErrRetainedPrune, err)
	}
	child := s.partitioner.childFor(point)
	if child < 0 {
		return ErrRetainedPrune
	}
	used := len(workspace.arena) + len(workspace.docArena) + pendingPruneRowOverhead*len(workspace.keys)
	if child != int(s.partitioner.retained) &&
		(len(workspace.keys) >= s.limits.MaxKeys || len(key) > s.limits.MaxKeyBytes-len(workspace.arena) ||
			used > s.limits.MaxBatchBytes || len(key)+len(document)+pendingPruneRowOverhead > s.limits.MaxBatchBytes-used) {
		if len(workspace.keys) == 0 {
			return ErrRetainedPrune
		}
		s.stopped = true
		return errRetainedPruneScanStop
	}
	rowBytes := uint64(len(key)) + uint64(len(document))
	if s.scanned.rows == math.MaxUint64 || s.scanned.bytes > math.MaxUint64-rowBytes {
		return ErrRetainedPrune
	}
	s.scanned.rows++
	s.scanned.bytes += rowBytes
	workspace.resume = append(workspace.resume[:0], key...)
	if child == int(s.partitioner.retained) {
		return nil
	}
	start := len(workspace.arena)
	workspace.arena = append(workspace.arena, key...)
	workspace.keys = append(workspace.keys, workspace.arena[start:len(workspace.arena)])
	documentStart := len(workspace.docArena)
	workspace.docArena = append(workspace.docArena, document...)
	workspace.documents = append(
		workspace.documents, workspace.docArena[documentStart:len(workspace.docArena)],
	)
	s.keyBytes += uint64(len(key))
	if len(workspace.keys) == s.limits.MaxKeys ||
		len(workspace.arena) == s.limits.MaxKeyBytes ||
		len(workspace.arena)+len(workspace.docArena)+pendingPruneRowOverhead*len(workspace.keys) >= s.limits.MaxBatchBytes {
		s.stopped = true
		return errRetainedPruneScanStop
	}
	return nil
}

func normalizeRetainedPruneLimits(limits RetainedPruneLimits) (RetainedPruneLimits, error) {
	if limits.MaxKeys == 0 {
		limits.MaxKeys = DefaultRetainedPruneKeys
	}
	if limits.MaxKeyBytes == 0 {
		limits.MaxKeyBytes = DefaultRetainedPruneKeyBytes
	}
	if limits.MaxBatchBytes == 0 {
		limits.MaxBatchBytes = DefaultRetainedPruneBatchBytes
	}
	if limits.MaxScanRows == 0 {
		limits.MaxScanRows = DefaultRetainedPruneScanRows
	}
	if limits.MaxKeys < 1 || limits.MaxKeys > replication.MaxMutations ||
		limits.MaxKeyBytes < 1 || limits.MaxKeyBytes > replication.MaxCommandBytes ||
		limits.MaxBatchBytes < 1 || limits.MaxBatchBytes > replication.MaxCommandBytes ||
		limits.MaxKeyBytes > limits.MaxBatchBytes-pendingPruneRowOverhead*limits.MaxKeys ||
		limits.MaxScanRows == 0 || limits.MaxScanRows > MaxRetainedPruneScanRows {
		return RetainedPruneLimits{}, ErrRetainedPrune
	}
	return limits, nil
}
