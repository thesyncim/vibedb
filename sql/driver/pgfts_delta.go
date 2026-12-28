package driver

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (e *pgftsIndexEntry) canUseBP128DeltaLocked() bool {
	if e.idx != nil || e.bp128 == nil || e.bp128Stale || len(e.bp128DocIDs) != 0 {
		return false
	}
	return e.nextDocID == uint64(e.bp128.NumDocs())+uint64(e.bp128Delta.DeltaDocs())
}

func (e *pgftsIndexEntry) ensureBP128DeltaLocked() *pgfts.BP128DeltaOverlay {
	if e.bp128Delta == nil {
		e.bp128Delta = pgfts.NewBP128DeltaOverlay(e.bp128.NumDocs())
	}
	return e.bp128Delta
}

func (e *pgftsIndexEntry) setBP128Locked(bp *pgfts.BP128Index) {
	e.bp128 = bp
	if bp != nil && bp.NumDocs() > 0 && bp.NumTerms() > 0 {
		e.bp128BMW = pgfts.BuildBP128BMW(bp)
	} else {
		e.bp128BMW = nil
	}
}

func (e *pgftsIndexEntry) mergeBP128DeltaLocked() {
	if e.bp128Delta == nil || e.bp128Delta.IsEmpty() {
		return
	}
	hadDead := e.bp128HasDead || e.bp128Delta.HasDead()
	merged, mergedBMW := pgfts.MergeBP128DeltaReuse(e.bp128, e.bp128Delta, e.bp128BMW, &e.mergeScratch)
	e.bp128 = merged
	e.bp128BMW = mergedBMW
	e.bp128DocIDs = nil
	clear(e.bp128Dead)
	e.bp128Dead = e.bp128Dead[:0]
	e.bp128HasDead = hadDead
	e.bp128Stale = false
	e.bp128Delta.Reset(merged.NumDocs())
	e.bp128DirtyOps = 0
}

func (e *pgftsIndexEntry) binarySearchBaseKeyLocked(key []byte) uint64 {
	lo, hi := 1, e.docIDBaseSorted+1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		p := mid
		for p < hi && len(docIDSlabKey(e.docIDToKey, e.docIDDead, uint64(p))) == 0 {
			p++
		}
		if p == hi {
			hi = mid
			continue
		}
		cmp := bytes.Compare(e.docIDToKey.Get(p), key)
		if cmp < 0 {
			lo = p + 1
		} else if cmp > 0 {
			hi = mid
		} else {
			return uint64(p)
		}
	}
	return 0
}

func (e *pgftsIndexEntry) lookupDocIDNoTINLocked(key []byte) uint64 {
	if e.keyToDocID != nil {
		id, _ := e.keyToDocID.Get(key)
		return id
	}
	if e.bp128DeltaKeys != nil {
		if id, ok := e.bp128DeltaKeys.Get(key); ok {
			return id
		}
	}
	if e.docIDBaseSorted > 0 {
		return e.binarySearchBaseKeyLocked(key)
	}
	if e.docIDBaseSorted == 0 && e.bp128 != nil && e.bp128.NumDocs() == 0 && e.bp128DeltaKeys != nil {
		// All live documents reside solely in bp128DeltaKeys; skip keyToDocID allocation.
		return 0
	}
	if e.docIDToKey != nil && e.docIDToKey.Len() > 1 {
		e.ensureKeyMapLocked()
		id, _ := e.keyToDocID.Get(key)
		return id
	}
	return 0
}

func (e *pgftsIndexEntry) killBP128DeltaIDLocked(oldID uint64, key []byte) {
	if oldID == 0 {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	if e.bp128DeltaKeys != nil {
		e.bp128DeltaKeys.Delete(key)
	}
	if e.keyToDocID != nil {
		e.keyToDocID.Delete(key)
	}
	delta := e.ensureBP128DeltaLocked()
	bpID := uint32(oldID - 1)
	delta.Kill(bpID, e.bp128.DocLen(bpID))
	e.bp128HasDead = true
	e.deadDocs++
}

func (e *pgftsIndexEntry) upsertDeltaTSVLocked(key []byte, tsv *pgfts.TSVector, knownNew bool) {
	if tsv == nil || len(tsv.Entries) == 0 {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if !knownNew {
		if oldID := e.lookupDocIDNoTINLocked(key); oldID > 0 {
			e.killBP128DeltaIDLocked(oldID, key)
		}
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(key)
	if e.bp128DeltaKeys == nil {
		e.bp128DeltaKeys = bytemap.NewTable[uint64](64)
	}
	e.bp128DeltaKeys.Put(key, docID)
	if e.keyToDocID != nil {
		e.keyToDocID.Put(key, docID)
	}
	delta := e.ensureBP128DeltaLocked()
	delta.AddTSVector(tsv)
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
	if delta.ShouldMerge(pgfts.DefaultBP128DeltaMaxDocs) {
		e.mergeBP128DeltaLocked()
	}
}

func (d *database) pgftsOnPutNewTSVLocked(tableName string, t *table, key []byte, colPath string, tsv *pgfts.TSVector, doc []byte) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			if e.meta.ColumnPath == colPath && tsv != nil {
				e.upsertDeltaTSVLocked(key, tsv, true)
			} else {
				e.upsertDeltaDocLocked(key, doc, true)
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		e.upsertDocLocked(key, doc)
		e.mu.Unlock()
	}
}

// pgftsOnPutNewTSVBatchLocked applies a wave of newly inserted rows to each
// pgfts index on tableName under a single e.mu acquisition per index.
func (d *database) pgftsOnPutNewTSVBatchLocked(tableName string, t *table, reqs []*directWriteReq, pub []bool) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			colPath := e.meta.ColumnPath
			for i, r := range reqs {
				if !pub[i] {
					continue
				}
				if r.hasGen && colPath == r.genColPath && r.tsv != nil {
					e.upsertDeltaTSVLocked(r.key, r.tsv, true)
				} else {
					e.upsertDeltaDocLocked(r.key, r.doc, true)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i, r := range reqs {
			if !pub[i] {
				continue
			}
			e.upsertDocLocked(r.key, r.doc)
		}
		e.mu.Unlock()
	}
}

// pgftsOnPutNewTSVEntriesBatchLocked applies a batch of newly inserted
// entries to each pgfts index on tableName under a single e.mu acquisition
// per index.
func (d *database) pgftsOnPutNewTSVEntriesBatchLocked(
	tableName string,
	t *table,
	entries []durable.TypedInsertEntry,
	pub []bool,
	rows []int,
	hasGen bool,
	genColPath string,
	tsvs []pgfts.TSVector,
) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	pgftsEntries := d.pgftsIdx.tableEntries(tableName)
	for i := range pgftsEntries.len() {
		e := pgftsEntries.at(i)
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			colPath := e.meta.ColumnPath
			for i := range entries {
				if !pub[i] {
					continue
				}
				if hasGen && colPath == genColPath {
					e.upsertDeltaTSVLocked(entries[i].Key, &tsvs[rows[i]], true)
				} else {
					e.upsertDeltaDocLocked(entries[i].Key, entries[i].Doc, true)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i := range entries {
			if !pub[i] {
				continue
			}
			e.upsertDocLocked(entries[i].Key, entries[i].Doc)
		}
		e.mu.Unlock()
	}
}

func (e *pgftsIndexEntry) upsertDeltaDocLocked(key []byte, doc []byte, knownNew bool) {
	var hasStr bool
	var err error
	e.strBuf, hasStr, err = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
	if err != nil || !hasStr || len(e.strBuf) == 0 {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if len(e.tsvScratch.Entries) == 0 {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if !knownNew {
		if oldID := e.lookupDocIDNoTINLocked(key); oldID > 0 {
			e.killBP128DeltaIDLocked(oldID, key)
		}
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(key)
	if e.bp128DeltaKeys == nil {
		e.bp128DeltaKeys = bytemap.NewTable[uint64](64)
	}
	e.bp128DeltaKeys.Put(key, docID)
	if e.keyToDocID != nil {
		e.keyToDocID.Put(key, docID)
	}
	delta := e.ensureBP128DeltaLocked()
	delta.AddTSVector(&e.tsvScratch)
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
	if delta.ShouldMerge(pgfts.DefaultBP128DeltaMaxDocs) {
		e.mergeBP128DeltaLocked()
	}
}

func (e *pgftsIndexEntry) deleteDeltaKeyLocked(key []byte) {
	oldID := e.lookupDocIDNoTINLocked(key)
	if oldID == 0 {
		return
	}
	e.killBP128DeltaIDLocked(oldID, key)
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
}

func (e *pgftsIndexEntry) markBP128DeadLocked(docID uint64) {
	if e.bp128 == nil {
		return
	}
	if len(e.bp128DocIDs) != 0 {
		e.bp128Stale = true
		return
	}
	if docID == 0 {
		return
	}
	bpID := docID - 1
	if bpID >= uint64(e.bp128.NumDocs()) {
		e.bp128Stale = true
		return
	}
	word := int(bpID >> 6)
	if word >= len(e.bp128Dead) {
		grow := make([]uint64, word+1)
		copy(grow, e.bp128Dead)
		e.bp128Dead = grow
	}
	e.bp128Dead[word] |= 1 << (bpID & 63)
	e.bp128HasDead = true
}

func (e *pgftsIndexEntry) bp128IsDeadLocked(bpID uint32) bool {
	if !e.bp128HasDead {
		return false
	}
	word := int(bpID >> 6)
	if word >= len(e.bp128Dead) {
		return false
	}
	return (e.bp128Dead[word] & (1 << (bpID & 63))) != 0
}

func (e *pgftsIndexEntry) rebuildBP128Locked(t *table) error {
	if t == nil || t.collection == nil {
		e.setBP128Locked(pgfts.NewBP128Builder(pgfts.ConfigSimple).Build())
		e.bp128DocIDs = nil
		e.bp128Dead = e.bp128Dead[:0]
		e.bp128HasDead = false
		e.bp128Stale = false
		e.bp128DirtyOps = 0
		return nil
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	e.ensureKeyMapLocked()
	builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	docIDs := make([]uint32, 0, e.keyToDocID.Len())
	dense := true
	err = t.rangeSnapshotRaw(snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		docID, ok := e.keyToDocID.Get(key)
		if !ok || docID == 0 || docID > uint64(^uint32(0)) {
			return nil
		}
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr || len(e.strBuf) == 0 {
			return nil
		}
		if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
			return nil
		}
		if e.tsvScratch.Len() == 0 {
			return nil
		}
		bpID := builder.AddTSVector(&e.tsvScratch)
		docIDs = append(docIDs, uint32(docID))
		if uint64(bpID)+1 != docID {
			dense = false
		}
		return nil
	})
	if err != nil {
		return err
	}
	e.setBP128Locked(builder.Build())
	if dense && uint64(len(docIDs)) == e.nextDocID {
		e.bp128DocIDs = nil
	} else {
		e.bp128DocIDs = docIDs
	}
	clear(e.bp128Dead)
	e.bp128Dead = e.bp128Dead[:0]
	e.bp128HasDead = false
	e.bp128Stale = false
	e.bp128DirtyOps = 0
	e.bp128Delta = nil
	e.bp128DeltaKeys = nil
	e.docIDBaseSorted = sortedDocIDKeyPrefix(e.docIDToKey, e.docIDDead)
	return nil
}
