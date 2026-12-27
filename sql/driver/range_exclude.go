//go:build !noext

package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// sentinelEqualityRange is stored in PartitionedRangeIndex for pure-equality
// EXCLUDE USING gist (col1 WITH =, col2 WITH =) constraints so any duplicate
// partition key triggers a range overlap exclusion conflict.
var sentinelEqualityRange = rangeidx.DateRange{Lower: 0, Upper: 1}

func (e *rangeIndexEntry) resetPartStorage() {
	if e.partSlab == nil {
		e.partSlab = bytemap.NewOrderedSlab(0, 0)
	} else {
		e.partSlab.Reset()
	}
	e.docPartSlot = make([]int32, 1)
	e.partDeadBytes = 0
}

func (e *rangeIndexEntry) getDocPart(docID uint64) []byte {
	if int(docID) >= len(e.docPartSlot) {
		return nil
	}
	slot := e.docPartSlot[docID]
	if slot <= 0 {
		return nil
	}
	return e.partSlab.Get(int(slot - 1))
}

func (e *rangeIndexEntry) compactPartStorageLocked() {
	next := bytemap.NewOrderedSlab(len(e.docPartSlot), max(e.partSlab.Bytes()-e.partDeadBytes, 64))
	for docID := 1; docID < len(e.docPartSlot); docID++ {
		slot := e.docPartSlot[docID]
		if slot <= 0 {
			continue
		}
		pk := e.partSlab.Get(int(slot - 1))
		newIdx := next.Len()
		next.Append(pk)
		e.docPartSlot[docID] = int32(newIdx + 1)
	}
	e.partSlab = next
	e.partDeadBytes = 0
}

func (e *rangeIndexEntry) setDocPart(docID uint64, partKey []byte) {
	for uint64(len(e.docPartSlot)) <= docID {
		e.docPartSlot = append(e.docPartSlot, 0)
	}
	if prev := e.docPartSlot[docID]; prev > 0 {
		e.partDeadBytes += len(e.partSlab.Get(int(prev - 1)))
	}
	if len(partKey) == 0 {
		e.docPartSlot[docID] = 0
		return
	}
	if e.partSlab == nil {
		e.partSlab = bytemap.NewOrderedSlab(16, 256)
	} else if e.partDeadBytes > e.partSlab.Bytes()/2 && e.partDeadBytes >= 4096 {
		e.compactPartStorageLocked()
	}
	slot := e.partSlab.Len()
	e.partSlab.Append(partKey)
	e.docPartSlot[docID] = int32(slot + 1)
}

// saveMapLocked persists docID <-> storageKey (and partitionKey for
// exclude entries) alongside the .vrng binary sidecar.
func (e *rangeIndexEntry) saveMapLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.meta.Kind != "exclude" {
		return saveSidecarMapSlab(e.mapPath, rangeMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.docIDDead, e.keyMap, syncDirFn)
	}
	// For exclude entries, store (docID, key, partKey) per live doc.
	totalBytes := 0
	var docCount uint64
	if e.docIDToKey != nil {
		docCount = uint64(e.docIDToKey.Len())
	}
	for docID := uint64(1); docID < docCount; docID++ {
		k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
		if len(k) == 0 {
			continue
		}
		if cur, ok := e.keyMap.Get(k); !ok || cur != docID {
			continue
		}
		pk := e.getDocPart(docID)
		totalBytes += 8 + 4 + len(k) + 4 + len(pk)
	}
	w := newSidecarMapWriter(rangeMapMagic, 2, tableGen, e.nextDocID, totalBytes)
	for docID := uint64(1); docID < docCount; docID++ {
		k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
		if len(k) == 0 {
			continue
		}
		if cur, ok := e.keyMap.Get(k); !ok || cur != docID {
			continue
		}
		w.add(docID, k)
		w.appendKey(e.getDocPart(docID))
	}
	return w.save(e.mapPath, syncDirFn)
}

func loadRangeExcludeMapFile(path string) (tableGen, nextDocID uint64, docIDToKey *bytemap.OrderedSlab, partSlab *bytemap.OrderedSlab, docPartSlot []int32, keyMap *bytemap.Table[uint64], err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	const minSize = sidecarMapHeaderSize + sha256.Size
	if len(raw) < minSize {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map file")
	}
	payloadEnd := len(raw) - sha256.Size
	sum := sha256.Sum256(raw[:payloadEnd])
	if !bytes.Equal(sum[:], raw[payloadEnd:]) || !bytes.Equal(raw[0:8], rangeMapMagic[:]) {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: invalid range exclude map file")
	}
	if binary.LittleEndian.Uint32(raw[8:12]) != 2 {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: unsupported range exclude map version")
	}
	tableGen = binary.LittleEndian.Uint64(raw[12:20])
	nextDocID = binary.LittleEndian.Uint64(raw[20:28])
	count := binary.LittleEndian.Uint32(raw[28:32])
	if nextDocID > 1<<28 {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: range exclude map nextDocID exceeds bounds")
	}
	totalKeyBytes := 0
	sorted := true
	prevID := uint64(0)
	off := sidecarMapHeaderSize
	for i := uint32(0); i < count; i++ {
		if payloadEnd-off < 12 {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map entry")
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || klen > payloadEnd-off-4 {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map key")
		}
		off += klen
		plen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if plen < 0 || plen > payloadEnd-off {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map partKey")
		}
		off += plen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: range exclude map docID out of range")
		}
		if docID <= prevID {
			sorted = false
		}
		prevID = docID
		totalKeyBytes += klen
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: trailing bytes in range exclude map")
	}
	docIDToKey = newDocIDKeySlab(int(nextDocID)+1, totalKeyBytes)
	partSlab = bytemap.NewOrderedSlab(int(count), int(count)*16)
	docPartSlot = make([]int32, nextDocID+1)
	keyMap = bytemap.NewTable[uint64](int(count))
	if sorted {
		off = sidecarMapHeaderSize
		for i := uint32(0); i < count; i++ {
			docID := binary.LittleEndian.Uint64(raw[off : off+8])
			off += 8
			klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
			off += 4
			kb := raw[off : off+klen]
			off += klen
			plen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
			off += 4
			pkb := raw[off : off+plen]
			off += plen
			for uint64(docIDToKey.Len()) < docID {
				docIDToKey.Append(nil)
			}
			docIDToKey.Append(kb)
			if plen > 0 {
				slot := partSlab.Len()
				partSlab.Append(pkb)
				docPartSlot[docID] = int32(slot + 1)
			}
			keyMap.Put(kb, docID)
		}
		for uint64(docIDToKey.Len()) <= nextDocID {
			docIDToKey.Append(nil)
		}
		return tableGen, nextDocID, docIDToKey, partSlab, docPartSlot, keyMap, nil
	}
	type exclSpan struct {
		kOff, kLen uint32
		pOff, pLen uint32
	}
	spans := make([]exclSpan, nextDocID+1)
	off = sidecarMapHeaderSize
	for i := uint32(0); i < count; i++ {
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := uint32(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		kOff := uint32(off)
		off += int(klen)
		plen := uint32(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		pOff := uint32(off)
		off += int(plen)
		spans[docID] = exclSpan{kOff: kOff, kLen: klen, pOff: pOff, pLen: plen}
	}
	for docID := uint64(1); docID <= nextDocID; docID++ {
		sp := spans[docID]
		if sp.kLen == 0 {
			docIDToKey.Append(nil)
			continue
		}
		kb := raw[sp.kOff : sp.kOff+sp.kLen]
		docIDToKey.Append(kb)
		if sp.pLen > 0 {
			slot := partSlab.Len()
			partSlab.Append(raw[sp.pOff : sp.pOff+sp.pLen])
			docPartSlot[docID] = int32(slot + 1)
		}
		keyMap.Put(kb, docID)
	}
	return tableGen, nextDocID, docIDToKey, partSlab, docPartSlot, keyMap, nil
}

// appendExcludePartitionKey encodes all WITH = partition columns of doc into a
// canonical length-framed key in dst[:0]. Returns (dst, false, nil) if any
// partition column is NULL or absent (PostgreSQL NULL never triggers EXCLUDE).
func appendExcludePartitionKey(dst []byte, doc []byte, ptrs []vibejson.CompiledPointer) ([]byte, bool, error) {
	out := dst[:0]
	for _, ptr := range ptrs {
		val, found, err := ptr.GetRaw(doc)
		if err != nil {
			return out[:0], false, err
		}
		if !found || val.IsNull() {
			return out[:0], false, nil
		}
		raw := val.Bytes()
		kind := byte(val.Kind())
		out = append(out, kind)
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(raw)))
		out = append(out, lenBuf[:]...)
		out = append(out, raw...)
	}
	return out, true, nil
}

func buildExcludeMeta(tableName string, def sqlast.ExcludeConstraintDef, existing []*rangeIndexEntry) (rangeIndexMeta, error) {
	var partCols []string
	var rangeCol string
	for _, el := range def.Elements {
		if el.Path == nil || len(el.Path.Segments) == 0 {
			return rangeIndexMeta{}, errors.New("vibedb: EXCLUDE element requires a column path")
		}
		ptr := string(el.Path.AppendPointer(nil))
		switch el.Operator {
		case "=":
			partCols = append(partCols, ptr)
		case "&&":
			if rangeCol != "" {
				return rangeIndexMeta{}, errors.New("vibedb: EXCLUDE USING gist supports at most one range overlap (&&) column")
			}
			rangeCol = ptr
		default:
			// Treat additional scalar operators as partition equality keys unless unsupported.
			partCols = append(partCols, ptr)
		}
	}
	if len(partCols) == 0 && rangeCol == "" {
		return rangeIndexMeta{}, errors.New("vibedb: EXCLUDE constraint requires at least one element")
	}
	name := def.Name
	if name == "" {
		base := tableName + "_excl"
		name = base
		for suffix := 1; ; suffix++ {
			collision := false
			for _, ex := range existing {
				if ex.meta.Name == name {
					collision = true
					break
				}
			}
			if !collision {
				break
			}
			name = fmt.Sprintf("%s%d", base, suffix)
		}
	}
	return rangeIndexMeta{
		Kind:             "exclude",
		Table:            tableName,
		Name:             name,
		PartitionColumns: partCols,
		RangeColumn:      rangeCol,
		WhereSQL:         def.WhereSQL,
		FileBase:         sidecarFileBase("rngexcl", tableName, name),
	}, nil
}

func (d *database) registerTableExcludeConstraintsLocked(tableName string, t *table, defs []sqlast.ExcludeConstraintDef) error {
	if len(defs) == 0 {
		return nil
	}
	reg, err := d.rangeRegistryLocked()
	if err != nil {
		return err
	}
	var added []*rangeIndexEntry
	for _, def := range defs {
		existing := reg.tableExcludes(tableName)
		meta, err := buildExcludeMeta(tableName, def, existing)
		if err != nil {
			for _, a := range added {
				reg.removeByKey(rangeRegistryKey(a.meta))
			}
			return err
		}
		entry, err := newRangeIndexEntry(d.dataDir, meta, t.meta)
		if err != nil {
			for _, a := range added {
				reg.removeByKey(rangeRegistryKey(a.meta))
			}
			return err
		}
		if t != nil && t.collection != nil {
			if err := d.rebuildRangeEntryLocked(entry, t); err != nil {
				for _, a := range added {
					reg.removeByKey(rangeRegistryKey(a.meta))
				}
				return err
			}
		}
		var tableGen uint64
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		if err := entry.persistLocked(tableGen, d.directorySync); err != nil {
			for _, a := range added {
				reg.removeByKey(rangeRegistryKey(a.meta))
			}
			return err
		}
		reg.addEntry(entry)
		added = append(added, entry)
	}
	return d.persistRangeCatalogLocked()
}

func (d *database) dropExcludeConstraintLocked(tableName, constraintName string) (bool, error) {
	if d.rangeIdx == nil || constraintName == "" {
		return false, nil
	}
	key := tableName + "\x00exclude\x00" + constraintName
	removed := d.rangeIdx.removeByKey(key)
	if removed == nil {
		return false, nil
	}
	if err := d.persistRangeCatalogLocked(); err != nil {
		d.rangeIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vrngPath)
	_ = os.Remove(removed.mapPath)
	return true, nil
}

// --- Write-Time Exclusion Enforcement (SQLSTATE 23P01) -----------------------

type stagedExcludeCheck struct {
	partSlot int
	dr       rangeidx.DateRange
}

// validateExcludeConstraintsLocked checks every EXCLUDE USING gist constraint
// on tableName against the batch of candidate postimages in seeds.
// replacedKeys lists existing storage keys being overwritten (UPDATE) and
// allowSelfKey allows a seed to replace its own existing key (ON CONFLICT DO UPDATE).
func (d *database) validateExcludeConstraintsLocked(
	tableName string,
	seeds []seedDocument,
	replacedKeys []string,
	allowSelfKey bool,
) error {
	if d.rangeIdx == nil || len(seeds) == 0 || !d.rangeIdx.hasExcludes(tableName) {
		return nil
	}
	entries := d.rangeIdx.tableExcludes(tableName)
	for _, e := range entries {
		if err := validateExcludeEntryBatch(e, seeds, replacedKeys, allowSelfKey); err != nil {
			return err
		}
	}
	return nil
}

func validateExcludeEntryBatch(
	e *rangeIndexEntry,
	seeds []seedDocument,
	replacedKeys []string,
	allowSelfKey bool,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	var replacedDocIDs map[uint64]struct{}
	if len(replacedKeys) > 0 {
		replacedDocIDs = make(map[uint64]struct{}, len(replacedKeys))
		for _, k := range replacedKeys {
			if id, ok := e.keyMap.Get(byteview.Bytes(k)); ok {
				replacedDocIDs[id] = struct{}{}
			}
		}
	}
	if allowSelfKey {
		for i := range seeds {
			if id, ok := e.keyMap.Get(byteview.Bytes(seeds[i].key)); ok {
				if replacedDocIDs == nil {
					replacedDocIDs = make(map[uint64]struct{}, len(seeds))
				}
				replacedDocIDs[id] = struct{}{}
			}
		}
	}

	var batch []stagedExcludeCheck
	var batchParts *bytemap.OrderedSlab
	if len(seeds) > 1 {
		batch = make([]stagedExcludeCheck, 0, len(seeds))
		batchParts = bytemap.NewOrderedSlab(len(seeds), len(seeds)*16)
	}

	for i := range seeds {
		partKey, dr, include, err := extractRangeTuple(e, seeds[i].document)
		if err != nil {
			return err
		}
		if !include {
			continue
		}
		// 1. Check against committed PartitionedRangeIndex (sub-30ns SIMD!).
		if len(replacedDocIDs) == 0 {
			if _, conflict := e.partIdx.CheckExclude(partKey, dr, 0); conflict {
				return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
			}
		} else if len(replacedDocIDs) == 1 {
			var skipID uint64
			for id := range replacedDocIDs {
				skipID = id
			}
			if _, conflict := e.partIdx.CheckExclude(partKey, dr, skipID); conflict {
				return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
			}
		} else {
			hits := e.partIdx.LookupOverlapInto(partKey, dr, e.overlapBuf[:0])
			e.overlapBuf = hits
			for _, cid := range hits {
				if _, ignored := replacedDocIDs[cid]; !ignored {
					return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
				}
			}
		}
		// 2. Check intra-batch overlaps.
		if len(seeds) > 1 {
			for j := range batch {
				if bytes.Equal(batchParts.Get(batch[j].partSlot), partKey) && batch[j].dr.Overlaps(dr) {
					return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
				}
			}
			slot := batchParts.Len()
			batchParts.Append(partKey)
			batch = append(batch, stagedExcludeCheck{partSlot: slot, dr: dr})
		}
	}
	return nil
}

// validateTxExcludeLocked checks EXCLUDE constraints against the committed
// PartitionedRangeIndex merged with pending transaction writes/deletes.
func (d *database) validateTxExcludeLocked(tableName string, state *txTable, staged []stagedTxMutation) error {
	if d.rangeIdx == nil || !d.rangeIdx.hasExcludes(tableName) {
		return nil
	}
	entries := d.rangeIdx.tableExcludes(tableName)
	for _, e := range entries {
		e.mu.Lock()
		// Build set of docIDs masked by tx pending/deleted/truncated state.
		var maskedDocIDs map[uint64]struct{}
		if state != nil && !state.truncated {
			if state.writes.count() > 0 || len(staged) > 0 {
				maskedDocIDs = make(map[uint64]struct{}, state.writes.count()+len(staged))
				for wi := range state.writes.count() {
					k, _ := state.writes.at(wi)
					if id, ok := e.keyMap.Get(byteview.Bytes(k)); ok {
						maskedDocIDs[id] = struct{}{}
					}
				}
				for i := range staged {
					if id, ok := e.keyMap.Get(byteview.Bytes(staged[i].key)); ok {
						maskedDocIDs[id] = struct{}{}
					}
				}
			}
		}

		// Collect live effective pending postimages (existing state.pending overlaid with staged).
		stagedByKey := bytemap.NewSet(len(staged))
		for i := range staged {
			stagedByKey.Add(byteview.Bytes(staged[i].key))
		}
		var livePending []stagedExcludeCheck
		pendingParts := bytemap.NewOrderedSlab(len(staged), len(staged)*16)
		if state != nil {
			for wi := range state.writes.count() {
				k, mut := state.writes.at(wi)
				if stagedByKey.Has(byteview.Bytes(k)) {
					continue
				}
				if mut.remove || len(mut.document()) == 0 {
					continue
				}
				pk, dr, inc, err := extractRangeTuple(e, mut.document())
				if err != nil {
					e.mu.Unlock()
					return err
				}
				if inc {
					slot := pendingParts.Len()
					pendingParts.Append(pk)
					livePending = append(livePending, stagedExcludeCheck{partSlot: slot, dr: dr})
				}
			}
		}

		// Validate each staged (or commit-time) postimage.
		checkDoc := func(doc []byte) error {
			pk, dr, inc, err := extractRangeTuple(e, doc)
			if err != nil || !inc {
				return err
			}
			// Check committed index unless table was truncated in this tx.
			if state == nil || !state.truncated {
				hits := e.partIdx.LookupOverlapInto(pk, dr, e.overlapBuf[:0])
				e.overlapBuf = hits
				for _, cid := range hits {
					if _, masked := maskedDocIDs[cid]; !masked {
						return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
					}
				}
			}
			for i := range livePending {
				if bytes.Equal(pendingParts.Get(livePending[i].partSlot), pk) && livePending[i].dr.Overlaps(dr) {
					return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
				}
			}
			slot := pendingParts.Len()
			pendingParts.Append(pk)
			livePending = append(livePending, stagedExcludeCheck{partSlot: slot, dr: dr})
			return nil
		}

		if len(staged) > 0 {
			for i := range staged {
				if staged[i].remove || len(staged[i].document) == 0 {
					continue
				}
				if err := checkDoc(staged[i].document); err != nil {
					e.mu.Unlock()
					return err
				}
			}
		} else if state != nil && state.writes.count() > 0 {
			// Commit-time re-check of all live pending writes against current committed index.
			livePending = livePending[:0]
			pendingParts.Reset()
			for wi := range state.writes.count() {
				_, mut := state.writes.at(wi)
				if mut.remove || len(mut.document()) == 0 {
					continue
				}
				if err := checkDoc(mut.document()); err != nil {
					e.mu.Unlock()
					return err
				}
			}
		}
		e.mu.Unlock()
	}
	return nil
}
