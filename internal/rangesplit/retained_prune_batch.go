package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/replication"
)

// RetainedPruneBatch is one exact ordered set of out-of-range source keys in
// one immutable physical relation. The controller must replicate the deletes
// in one command at the certificate's post-seal serving fences. Keys and
// documents borrow the scan buffers or the pending cursor until the next use.
type RetainedPruneBatch struct {
	relation      replication.RelationID
	Digest        [sha256.Size]byte
	Count         uint64
	KeyBytes      uint64
	DocumentBytes uint64
	keys          [][]byte
	documents     [][]byte
}

func (b RetainedPruneBatch) Iterator() RetainedPruneKeyIterator {
	return RetainedPruneKeyIterator{relation: b.relation, keys: b.keys, documents: b.documents}
}

// Relation is the package-bound physical relation of every row in this batch.
// Callers cannot relabel a certified batch to delete a same-key index row.
func (b RetainedPruneBatch) Relation() replication.RelationID { return b.relation }

type RetainedPruneKeyIterator struct {
	relation  replication.RelationID
	keys      [][]byte
	documents [][]byte
	next      int
}

// Document returns the exact old stored value captured with Key. Global-index
// values are opaque bytes, not JSON or derived locators. It aliases workspace.
func (i *RetainedPruneKeyIterator) Document() []byte {
	if i == nil || i.next == 0 || i.next > len(i.documents) {
		return nil
	}
	return i.documents[i.next-1]
}

func (i *RetainedPruneKeyIterator) Next() bool {
	if i == nil || i.next >= len(i.keys) {
		return false
	}
	i.next++
	return true
}

func (i *RetainedPruneKeyIterator) Key() []byte {
	if i == nil || i.next == 0 || i.next > len(i.keys) {
		return nil
	}
	return i.keys[i.next-1]
}

func (i *RetainedPruneKeyIterator) Relation() replication.RelationID {
	if i == nil || i.next == 0 || i.next > len(i.keys) {
		return 0
	}
	return i.relation
}

func (p *RetainedPruner) confirmOrAdvancePending(
	capture *SourceCapture,
	persist RetainedPruneCursorPersistence,
	workspace *RetainedPruneWorkspace,
) error {
	entry, ok, err := p.nextCapturedEntry(capture, workspace)
	if err != nil || !ok {
		return errors.Join(ErrRetainedPrune, err)
	}
	keyBytes := uint64(0)
	pruneEntry := uint64(len(entry.Transitions)) == p.cursor.pendingCount
	if pruneEntry {
		pending, pendingErr := p.openPendingBatch(workspace)
		if pendingErr != nil {
			return pendingErr
		}
		for index := range entry.Transitions {
			transition := &entry.Transitions[index]
			relation, relOK := p.partitioner.resolveTransitionRelation(transition.Relation)
			if !relOK || relation != p.cursor.relation || !transition.BeforeWitness.Present || transition.After != nil {
				pruneEntry = false
				break
			}
			if p.partitioner.childFor(transition.BeforeWitness.Point) == int(p.partitioner.retained) {
				pruneEntry = false
				break
			}
			if index >= len(pending.keys) || index >= len(pending.documents) ||
				!bytes.Equal(transition.Key, pending.keys[index]) ||
				transition.BeforeWitness.DocumentBytes != uint32(len(pending.documents[index])) ||
				transition.BeforeWitness.Digest != sha256.Sum256(pending.documents[index]) {
				pruneEntry = false
				break
			}
			keyBytes += uint64(len(transition.Key))
		}
		if pruneEntry && (keyBytes != p.cursor.pendingKeyBytes || pending.Digest != p.cursor.pending) {
			pruneEntry = false
		}
	}
	if !pruneEntry {
		if !p.retainedEntry(entry, workspace) {
			return ErrRetainedPrune
		}
		next := p.cursor
		advanceRetainedCursorPublication(&next, entry)
		return p.persistCursor(next, persist)
	}
	next := p.cursor
	next.phase = RetainedPruneScan
	advanceRetainedCursorPublication(&next, entry)
	next.scanAfter = p.cursor.resumeAfter
	next.resumeAfter = nil
	next.pendingKeys = nil
	next.pending = [sha256.Size]byte{}
	next.pendingEntry = [sha256.Size]byte{}
	next.pendingApplied = 0
	next.pendingCount, next.pendingKeyBytes = 0, 0
	if !addRetainedProgress(&next.deletedRows, uint64(len(entry.Transitions))) ||
		!addRetainedProgress(&next.deletedKeyBytes, keyBytes) {
		return ErrRetainedPrune
	}
	return p.persistCursor(next, persist)
}

func appendPendingPruneRows(dst []byte, relation replication.RelationID, keys, documents [][]byte) []byte {
	if relation == 0 || relation > replication.MaxRelationsPerBundle || len(keys) != len(documents) {
		return nil
	}
	for index, key := range keys {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(relation))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(key)))
		dst = append(dst, key...)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(documents[index])))
		dst = append(dst, documents[index]...)
	}
	return dst
}

// Each row carries the relation ID and two length-prefixed fields.
const pendingPruneRowOverhead = 2 + 4 + 4

// Validate the unsigned length before narrowing it to a host index.
// Both keys and old documents must be nonempty.
func pendingPruneFieldSize(raw []byte, limit uint32) int {
	if len(raw) < 4 {
		return 0
	}
	size := binary.LittleEndian.Uint32(raw[:4])
	if size > limit || uint64(size) > uint64(len(raw)-4) {
		return 0
	}
	return int(size)
}

// Keep only offsets into pendingKeys. Validating a cursor never retains
// its bytes. Only openPendingBatch borrows slices for the caller.
type pendingPruneRows struct {
	keyStart, keyEnd, end int
	keyBytes              uint64
}

func (r *pendingPruneRows) next(cursor *RetainedPruneCursor) bool {
	raw := cursor.pendingKeys
	row := raw[r.end:]
	if len(row) < pendingPruneRowOverhead ||
		replication.RelationID(binary.LittleEndian.Uint16(row[:2])) != cursor.relation {
		return false
	}
	size := pendingPruneFieldSize(row[2:], replication.MaxMutationKeyBytes)
	if size == 0 {
		return false
	}
	start := r.end + 6
	end := start + size
	if r.end != 0 && bytes.Compare(raw[r.keyStart:r.keyEnd], raw[start:end]) >= 0 {
		return false
	}
	docSize := pendingPruneFieldSize(raw[end:], replication.MaxMutationValueBytes)
	if docSize == 0 {
		return false
	}
	r.keyStart, r.keyEnd, r.end = start, end, end+4+docSize
	r.keyBytes += uint64(size)
	return true
}

func (r *pendingPruneRows) complete(cursor *RetainedPruneCursor) bool {
	return r.end == len(cursor.pendingKeys) && r.keyBytes == cursor.pendingKeyBytes
}

func (cursor *RetainedPruneCursor) hasPendingRows() bool {
	return cursor != nil && cursor.relation != 0 &&
		cursor.pendingCount != 0 && cursor.pendingCount <= replication.MaxMutations
}

func validPendingPruneKeys(cursor *RetainedPruneCursor) bool {
	if !cursor.hasPendingRows() {
		return false
	}
	var rows pendingPruneRows
	for range cursor.pendingCount {
		if !rows.next(cursor) {
			return false
		}
	}
	return rows.complete(cursor)
}

func (p *RetainedPruner) openPendingBatch(workspace *RetainedPruneWorkspace) (RetainedPruneBatch, error) {
	workspace.keys = workspace.keys[:0]
	workspace.documents = workspace.documents[:0]
	cursor := &p.cursor
	if !cursor.hasPendingRows() {
		return RetainedPruneBatch{}, ErrRetainedPrune
	}
	var rows pendingPruneRows
	for range cursor.pendingCount {
		if !rows.next(cursor) {
			return RetainedPruneBatch{}, ErrRetainedPrune
		}
		workspace.keys = append(workspace.keys, cursor.pendingKeys[rows.keyStart:rows.keyEnd])
		workspace.documents = append(workspace.documents, cursor.pendingKeys[rows.keyEnd+4:rows.end])
	}
	if !rows.complete(cursor) {
		return RetainedPruneBatch{}, ErrRetainedPrune
	}
	return RetainedPruneBatch{
		relation: cursor.relation,
		Count:    cursor.pendingCount, KeyBytes: cursor.pendingKeyBytes,
		DocumentBytes: uint64(len(cursor.pendingKeys)) - pendingPruneRowOverhead*cursor.pendingCount - cursor.pendingKeyBytes,
		keys:          workspace.keys, documents: workspace.documents,
		Digest: p.hashPruneBatchAt(cursor.pendingApplied, &cursor.pendingEntry, cursor.resumeAfter, workspace),
	}, nil
}

func (p *RetainedPruner) hashPruneBatchAt(
	applied uint64,
	entry *[sha256.Size]byte,
	resumeAfter []byte,
	workspace *RetainedPruneWorkspace,
) [sha256.Size]byte {
	keys, documents := workspace.keys, workspace.documents
	if len(keys) != len(documents) {
		return [sha256.Size]byte{}
	}
	h := retainedPruneHasher(workspace)
	_, _ = h.Write(retainedPruneBatchDomain)
	_, _ = h.Write(p.cursor.plan[:])
	_, _ = h.Write(p.cursor.cutover[:])
	workspace.fixed = [40]byte{}
	binary.LittleEndian.PutUint64(workspace.fixed[0:8], applied)
	binary.LittleEndian.PutUint64(workspace.fixed[8:16], uint64(len(keys)))
	binary.LittleEndian.PutUint16(workspace.fixed[16:18], uint16(p.cursor.relation))
	_, _ = h.Write(workspace.fixed[:18])
	_, _ = h.Write(entry[:])
	hashTailFrame(h, &workspace.size, resumeAfter)
	for index, key := range keys {
		hashTailFrame(h, &workspace.size, key)
		hashTailFrame(h, &workspace.size, documents[index])
	}
	_ = h.Sum(workspace.digest[:0])
	return workspace.digest
}
