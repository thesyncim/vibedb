package durable

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func (e *SOTAEngine) leafPath(seq uint64) string {
	return filepath.Join(e.dir, fmt.Sprintf("%s%016x%s", sotaLeafPrefix, seq, sotaLeafSuffix))
}

func (e *SOTAEngine) cleanupOrphans(validSeqs map[uint64]bool) {
	entries, err := os.ReadDir(e.dir)
	if err != nil {
		return
	}
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(e.dir, name))
			continue
		}
		if strings.HasPrefix(name, sotaLeafPrefix) && strings.HasSuffix(name, sotaLeafSuffix) {
			hexStr := strings.TrimSuffix(strings.TrimPrefix(name, sotaLeafPrefix), sotaLeafSuffix)
			var seq uint64
			if _, err := fmt.Sscanf(hexStr, "%016x", &seq); err == nil {
				if validSeqs == nil || !validSeqs[seq] {
					_ = os.Remove(filepath.Join(e.dir, name))
				}
			}
		}
	}
}

func (e *SOTAEngine) replayRecordLocked(rec storeio.VJWRecord, tmpRow *SOTARow) error {
	switch rec.Op {
	case storeio.VJWOpPut:
		if err := decodeSOTARowPayloadInto(tmpRow, e.schema, rec.Key, rec.Val); err != nil {
			return err
		}
		e.applyPutLocked(tmpRow.Ints[0], tmpRow, rec.LSN)
		return nil
	case storeio.VJWOpDelete:
		if len(rec.Key) != 8 {
			return storeio.ErrVJWCorrupt
		}
		pk := int64(binary.LittleEndian.Uint64(rec.Key))
		e.applyDeleteLocked(pk, rec.LSN)
		return nil
	case storeio.VJWOpBatch:
		// Format: count(u32 LE) | repeated [op(u8) | keyLen(u32) | valLen(u32) | key | val].
		if len(rec.Val) < 4 {
			return storeio.ErrVJWCorrupt
		}
		cnt := int(binary.LittleEndian.Uint32(rec.Val[0:4]))
		pos := 4
		for range cnt {
			if pos+9 > len(rec.Val) {
				return storeio.ErrVJWCorrupt
			}
			op := storeio.VJWOp(rec.Val[pos])
			kLen := int(binary.LittleEndian.Uint32(rec.Val[pos+1 : pos+5]))
			vLen := int(binary.LittleEndian.Uint32(rec.Val[pos+5 : pos+9]))
			pos += 9
			if pos+kLen+vLen > len(rec.Val) {
				return storeio.ErrVJWCorrupt
			}
			sub := storeio.VJWRecord{
				Op:  op,
				LSN: rec.LSN,
				Key: rec.Val[pos : pos+kLen],
				Val: rec.Val[pos+kLen : pos+kLen+vLen],
			}
			pos += kLen + vLen
			if err := e.replayRecordLocked(sub, tmpRow); err != nil {
				return err
			}
		}
		if pos != len(rec.Val) {
			return storeio.ErrVJWCorrupt
		}
		return nil
	default:
		return storeio.ErrVJWCorrupt
	}
}

func (e *SOTAEngine) applyPutLocked(pk int64, row *SOTARow, lsn uint64) {
	if lsn > e.maxAppliedLSN {
		e.maxAppliedLSN = lsn
	}
	target, existingSlot, existingLSN, tag := e.delta.pkIndex.probeForWrite(pk)
	if tag != 0 && lsn < existingLSN {
		return
	}
	if tag == 1 {
		e.delta.overwriteRow(existingSlot, row)
		e.delta.pkIndex.recordSlotLSN(existingSlot, lsn)
		e.deltaDirty.Store(true)
		return
	}
	slot := e.delta.appendRow(row)
	if tag == 2 {
		// Replacing a tombstone in delta.
		e.delta.tombCount--
	} else {
		if e.delta.pkIndex.entries[target].tag == 0 {
			e.delta.pkIndex.used++
		}
		if e.existsInHotOrColdLocked(pk) {
			e.delta.hasOverrides = true
		}
	}
	e.delta.pkIndex.entries[target] = sotaPKEntry{pk: pk, slot: slot, tag: 1}
	e.delta.pkIndex.live++
	e.delta.pkIndex.recordSlotLSN(slot, lsn)
	e.deltaDirty.Store(true)
}

func (e *SOTAEngine) applyDeleteLocked(pk int64, lsn uint64) {
	if lsn > e.maxAppliedLSN {
		e.maxAppliedLSN = lsn
	}
	target, existingSlot, existingLSN, tag := e.delta.pkIndex.probeForWrite(pk)
	if tag != 0 && lsn < existingLSN {
		return
	}
	wasLive := tag == 1
	if wasLive {
		e.delta.live[existingSlot] = false
		e.delta.pkIndex.live--
	}
	prevTomb := sotaDeltaEmpty
	if tag == 2 {
		prevTomb = existingSlot
	} else if tag == 0 && e.delta.pkIndex.entries[target].tag == 0 {
		e.delta.pkIndex.used++
	}
	tSlot := e.delta.pkIndex.recordTombLSN(prevTomb, lsn)
	e.delta.pkIndex.entries[target] = sotaPKEntry{pk: pk, slot: tSlot, tag: 2}
	if tag != 2 && (wasLive || e.existsInHotOrColdLocked(pk)) {
		e.delta.tombCount++
		e.delta.hasOverrides = true
	}
	e.deltaDirty.Store(true)
}

// Checkpoint durably merges all live rows (cold VPK1 leaves + hot + delta) into
// new CRC32C-authenticated immutable VPK1 binary leaf files, atomically updates
// MANIFEST.sota with fsync + dirSync, truncates wal.vjw2, removes obsolete
// leaves, and optionally refreshes the wait-free InMemColumnarTable snapshot.
func (e *SOTAEngine) Checkpoint() error {
	e.walMu.Lock()
	defer e.walMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrSOTAClosed
	}

	// Ensure buffered WAL frames are written before recording checkpointLSN.
	if e.syncMode == SOTASyncBuffered {
		if err := e.flushWALBufLocked(); err != nil {
			return err
		}
		if err := pageio.DataSync(e.walFile); err != nil {
			return err
		}
	}

	// Collect all live PKs sorted ascending, keeping the latest version from delta > cold.
	ckptLSN := e.maxAppliedLSN
	rows := e.collectAllLiveRowsLocked()

	oldLeaves := e.leaves
	var newLeaves []sotaVPK1Leaf
	var newMeta []sotaManifestLeaf
	var totalCold uint64

	if len(rows) > 0 {
		colCount := len(e.schema.Cols)
		cols := make([]storeio.VPK1ColumnInput, colCount)
		for start := 0; start < len(rows); start += e.maxLeaf {
			end := min(start+e.maxLeaf, len(rows))
			batch := rows[start:end]
			n := len(batch)
			for c, cs := range e.schema.Cols {
				valid := make([]bool, n)
				allValid := true
				switch cs.Kind {
				case storeio.VPK1Int64:
					vals := make([]int64, n)
					for i, r := range batch {
						vals[i] = r.Ints[c]
						valid[i] = r.Valid[c]
						if !valid[i] {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Ints: vals, Valid: valid}
				case storeio.VPK1Float64:
					vals := make([]float64, n)
					for i, r := range batch {
						vals[i] = r.Floats[c]
						valid[i] = r.Valid[c]
						if !valid[i] {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Floats: vals, Valid: valid}
				case storeio.VPK1Bool:
					vals := make([]bool, n)
					for i, r := range batch {
						vals[i] = r.Bools[c]
						valid[i] = r.Valid[c]
						if !valid[i] {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Bools: vals, Valid: valid}
				case storeio.VPK1String:
					vals := make([][]byte, n)
					for i, r := range batch {
						valid[i] = r.Valid[c]
						if valid[i] {
							vals[i] = r.StringBytes(c)
						} else {
							allValid = false
						}
					}
					if allValid {
						valid = nil
					}
					cols[c] = storeio.VPK1ColumnInput{Strings: vals, Valid: valid}
				}
			}

			var err error
			e.vpkOutBuf, err = storeio.EncodeVPK1Into(e.vpkOutBuf[:0], e.schema, true, cols, &e.vpkEncSc)
			if err != nil {
				return err
			}
			leafCopy := make([]byte, len(e.vpkOutBuf))
			copy(leafCopy, e.vpkOutBuf)

			var view storeio.VPK1View
			if err := storeio.OpenVPK1Into(leafCopy, e.schemaHash, &view); err != nil {
				return err
			}

			seq := e.nextLeafSeq
			e.nextLeafSeq++
			lp := e.leafPath(seq)
			if err := writeFileAtomicSync(lp, leafCopy); err != nil {
				return err
			}
			meta := sotaManifestLeaf{
				seq:      seq,
				minPK:    batch[0].Ints[0],
				maxPK:    batch[n-1].Ints[0],
				rows:     uint32(n),
				fileSize: uint32(len(leafCopy)),
				fileCRC:  storeio.PageChecksum(leafCopy),
			}
			newMeta = append(newMeta, meta)
			newLeaves = append(newLeaves, sotaVPK1Leaf{meta: meta, raw: leafCopy, view: view})
			totalCold += uint64(n)
		}
	}

	// Atomically write & fsync MANIFEST.sota BEFORE truncating WAL or removing old leaves.
	m := sotaManifest{
		schemaHash:    e.schemaHash,
		checkpointLSN: ckptLSN,
		nextLeafSeq:   e.nextLeafSeq,
		leaves:        newMeta,
	}
	manifestBytes := encodeSOTAManifest(&m)
	if err := writeFileAtomicSync(filepath.Join(e.dir, sotaManifestName), manifestBytes); err != nil {
		return err
	}
	if err := syncDir(e.dir); err != nil {
		return err
	}

	// MANIFEST.sota is now durable on disk; commit in-memory metadata before
	// truncating WAL or refreshing the hot snapshot so a later error cannot
	// leave delta/leaves out of sync with the durable manifest.
	e.leaves = newLeaves
	e.coldCount = totalCold
	e.checkpointLSN = ckptLSN
	e.delta.reset()
	e.hotMergedDelta = false
	// Keep deltaDirty=true until the replacement hot snapshot is published so
	// wait-free readers never observe a stale pre-checkpoint snapshot.
	e.deltaDirty.Store(true)

	// Safe to reset/truncate wal.vjw2 now that MANIFEST.sota is durable.
	if err := e.truncateWALLocked(); err != nil {
		return err
	}

	// Remove obsolete VPK1 leaf files.
	for _, old := range oldLeaves {
		_ = os.Remove(e.leafPath(old.meta.seq))
	}

	if e.keepHot {
		if err := e.publishHotSnapshotFromRowsLocked(rows, false); err != nil {
			e.hotFast.Store(nil)
			return err
		}
	} else {
		// Clear hot snapshot if cold-only mode was requested.
		emptyHot, err := store.NewInMemColumnarTable(toInMemSchema(e.schema))
		if err != nil {
			e.hotFast.Store(nil)
			return err
		}
		e.hot.Store(emptyHot)
		e.hotFast.Store(nil)
		e.hasHotRows.Store(false)
		e.deltaDirty.Store(false)
	}
	return nil
}

type sotaPKOrder struct {
	pk  int64
	idx uint32
}

func (e *SOTAEngine) collectAllLiveRowsLocked() []SOTARow {
	totalHint := int(e.coldCount) + e.delta.rows
	// Fast path: when delta is empty, cold VPK1 leaves are already strictly
	// sorted ascending by [minPK, maxPK] with zero duplicates.
	if e.delta.rows == 0 && e.delta.tombCount == 0 {
		out := make([]SOTARow, 0, totalHint)
		for li := range e.leaves {
			lv := &e.leaves[li].view
			for r := range lv.Rows() {
				var row SOTARow
				for c, cs := range e.schema.Cols {
					e.readColdColInto(li, r, c, cs.Kind, &row)
				}
				out = append(out, row)
			}
		}
		return out
	}

	// Pointer-free dedup + 16-byte index sort (avoids Go map[int64]SOTARow and
	// avoids swapping ~1.7 KB SOTARow structs during sorting).
	var pkIdx sotaPKMap
	pkIdx.init(max(64, totalHint))
	pool := make([]SOTARow, 0, totalHint)

	// 1. Seed from cold VPK1 leaves.
	for li := range e.leaves {
		lv := &e.leaves[li].view
		for r := range lv.Rows() {
			var row SOTARow
			for c, cs := range e.schema.Cols {
				e.readColdColInto(li, r, c, cs.Kind, &row)
			}
			slot := uint32(len(pool))
			pool = append(pool, row)
			pkIdx.putNoLSNCheck(row.Ints[0], slot)
		}
	}

	// 2. Apply delta live rows and tombstones (strictly newer than cold).
	for i := range e.delta.pkIndex.entries {
		ent := &e.delta.pkIndex.entries[i]
		if ent.tag == 0 {
			continue
		}
		target, existingSlot, _, tag := pkIdx.probeForWrite(ent.pk)
		if ent.tag == 2 {
			if tag == 1 {
				pkIdx.entries[target].tag = 2
				pkIdx.live--
			}
			continue
		}
		if tag == 1 {
			e.delta.readRowInto(ent.slot, &pool[existingSlot])
			continue
		}
		slot := uint32(len(pool))
		pool = append(pool, SOTARow{})
		e.delta.readRowInto(ent.slot, &pool[slot])
		if pkIdx.entries[target].tag == 0 {
			pkIdx.used++
		}
		pkIdx.entries[target] = sotaPKEntry{pk: ent.pk, slot: slot, tag: 1}
		pkIdx.live++
	}

	order := make([]sotaPKOrder, 0, pkIdx.live)
	for i := range pkIdx.entries {
		ent := &pkIdx.entries[i]
		if ent.tag == 1 {
			order = append(order, sotaPKOrder{pk: ent.pk, idx: ent.slot})
		}
	}
	slices.SortFunc(order, func(a, b sotaPKOrder) int {
		if a.pk < b.pk {
			return -1
		}
		if a.pk > b.pk {
			return 1
		}
		return 0
	})
	out := make([]SOTARow, len(order))
	for i, o := range order {
		out[i] = pool[o.idx]
	}
	return out
}

func (e *SOTAEngine) publishHotSnapshotLocked() error {
	rows := e.collectAllLiveRowsLocked()
	return e.publishHotSnapshotFromRowsLocked(rows, e.delta.rows > 0 || e.delta.tombCount > 0)
}

func (e *SOTAEngine) publishHotSnapshotFromRowsLocked(rows []SOTARow, mergedDelta bool) error {
	tbl, err := store.NewInMemColumnarTable(toInMemSchema(e.schema))
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		b := tbl.NewBuilder()
		for i := range rows {
			r := &rows[i]
			for c, cs := range e.schema.Cols {
				if !r.Valid[c] {
					continue
				}
				switch cs.Kind {
				case storeio.VPK1Int64:
					b.SetInt64(c, r.Ints[c])
				case storeio.VPK1Float64:
					b.SetFloat64(c, r.Floats[c])
				case storeio.VPK1Bool:
					b.SetBool(c, r.Bools[c])
				case storeio.VPK1String:
					b.SetDictBytes(c, r.StringBytes(c))
				}
			}
			b.CommitRow()
		}
		if _, err := b.Publish(); err != nil {
			return err
		}
	}
	e.hot.Store(tbl)
	e.hotFast.Store(buildSotaHotFast(e.schema, rows))
	e.hasHotRows.Store(len(rows) > 0)
	e.hotMergedDelta = mergedDelta
	e.deltaDirty.Store(false)
	return nil
}

func (e *SOTAEngine) truncateWALLocked() error {
	if e.groupWAL != nil {
		if err := e.groupWAL.Close(); err != nil {
			return err
		}
		e.groupWAL = nil
	}
	if e.walFile != nil {
		if err := e.walFile.Truncate(0); err != nil {
			return err
		}
		if _, err := e.walFile.Seek(0, 0); err != nil {
			return err
		}
		if err := pageio.DataSync(e.walFile); err != nil {
			return err
		}
	}
	e.walBufPos = 0
	e.walBytes = 0
	if e.syncMode != SOTASyncBuffered {
		gw, err := storeio.NewVJWGroupWAL(e.walFile, storeio.VJWOptions{
			RingBytes: storeio.DefaultVJWRingBytes,
			MaxSlots:  storeio.DefaultVJWMaxSlots,
			PowerSafe: e.syncMode == SOTASyncPowerSafe,
			OwnsFile:  false,
		})
		if err != nil {
			return err
		}
		e.groupWAL = gw
	}
	return syncDir(e.dir)
}
