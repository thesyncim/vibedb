package durable

import (
	"bytes"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// stampDirectSlotWriter publishes an already-initialized record index into the
// generation-stamped direct hash-slot cache. Called strictly by the serialized
// writer inside publish/publishBatch BEFORE advancing o.heads[headSlot], so
// readers can trust a matching slot without re-reading o.heads[headSlot] and
// without any reader-vs-writer ABA/lost-update race.
func (o *primaryUnifiedOverlay) stampDirectSlotWriter(index uint32, folds uint64) {
	if len(o.directSlots) == 0 || int(index) >= len(o.records) {
		return
	}
	rec := &o.records[index]
	if rec.generation == 0 {
		return
	}
	ds := &o.directSlots[rec.hash&primaryUnifiedOverlayDirectMask]
	seq := ds.seq.Load()
	ds.seq.Store(seq + 1)
	meta := uint64(rec.bucket) | uint64(rec.keyLen)<<32 | uint64(rec.kind)<<48 | uint64(rec.slot)<<56
	keyOffValOff := uint64(rec.keyOffset) | uint64(rec.valueOff)<<32
	valLenRecIdx := uint64(rec.valueLen) | uint64(index+1)<<32
	ds.hash.Store(rec.hash)
	ds.generation.Store(rec.generation)
	ds.folds.Store(folds)
	ds.bucketKeyMeta.Store(meta)
	ds.keyOffValOff.Store(keyOffValOff)
	ds.valLenRecIdx.Store(valLenRecIdx)
	ds.flags.Store(uint64(rec.reservationWide & 1))
	ds.seq.Store(seq + 2)
}

func (o *primaryUnifiedOverlay) probeDirectSlot(
	bucket32 uint32,
	hash uint64,
	key []byte,
	checkMaxGen bool,
	maxGen uint64,
) (
	value []byte,
	disp primaryUnifiedOverlayDisposition,
	slot uint8,
	wide bool,
	recGen uint64,
	keyOff uint32,
	valOff uint32,
	recIdx1 uint32,
	folds uint64,
	ok bool,
) {
	if len(o.directSlots) == 0 || len(key) == 0 || len(key) > math.MaxUint16 {
		return nil, primaryUnifiedOverlayMissing, 0, false, 0, 0, 0, 0, 0, false
	}
	ds := &o.directSlots[hash&primaryUnifiedOverlayDirectMask]
	seq1 := ds.seq.Load()
	if seq1 == 0 || seq1&1 != 0 || ds.hash.Load() != hash {
		return nil, primaryUnifiedOverlayMissing, 0, false, 0, 0, 0, 0, 0, false
	}
	dsGen := ds.generation.Load()
	dsFolds := ds.folds.Load()
	meta := ds.bucketKeyMeta.Load()
	keyOffValOff := ds.keyOffValOff.Load()
	valLenRecIdx := ds.valLenRecIdx.Load()
	flags := ds.flags.Load()
	if ds.seq.Load() != seq1 ||
		uint32(meta) != bucket32 ||
		uint16(meta>>32) != uint16(len(key)) ||
		(checkMaxGen && dsGen > maxGen) ||
		o.folds.Load() != dsFolds {
		return nil, primaryUnifiedOverlayMissing, 0, false, 0, 0, 0, 0, 0, false
	}
	arena := o.arena
	arenaLen := uint64(len(arena))
	kOff := uint32(keyOffValOff)
	kLen := uint16(meta >> 32)
	kEnd := uint64(kOff) + uint64(kLen)
	if kEnd > arenaLen || !bytes.Equal(arena[kOff:uint32(kEnd)], key) {
		return nil, primaryUnifiedOverlayMissing, 0, false, 0, 0, 0, 0, 0, false
	}
	kind := uint8(meta >> 48)
	slot = uint8(meta >> 56)
	wide = flags&1 != 0
	recIdx1 = uint32(valLenRecIdx >> 32)
	if kind == primaryUnifiedOverlayDelete {
		return nil, primaryUnifiedOverlayDeleted, slot, wide, dsGen, kOff, 0, recIdx1, dsFolds, true
	}
	if kind != primaryUnifiedOverlayPut {
		return nil, primaryUnifiedOverlayMissing, 0, false, 0, 0, 0, 0, 0, false
	}
	vOff := uint32(keyOffValOff >> 32)
	vLen := uint32(valLenRecIdx)
	vEnd := uint64(vOff) + uint64(vLen)
	if vEnd > arenaLen {
		return nil, primaryUnifiedOverlayMissing, 0, false, 0, 0, 0, 0, 0, false
	}
	return arena[vOff:uint32(vEnd):uint32(vEnd)], primaryUnifiedOverlayValue, slot, wide, dsGen, kOff, vOff, recIdx1, dsFolds, true
}

// lookupChainWithMetaHead walks the hash chain starting from head and returns
// the matching record's slice plus metadata needed to lazily stamp scalarSlots.
func (o *primaryUnifiedOverlay) lookupChainWithMetaHead(
	head uint32,
	bucket storeio.BucketID,
	hash uint64,
	key []byte,
	generation uint64,
) (
	value []byte,
	disp primaryUnifiedOverlayDisposition,
	slot uint8,
	recGen uint64,
	keyOff uint32,
	valOff uint32,
	folds uint64,
	stampable bool,
) {
	if o == nil || head == 0 || !o.directoryReady.Load() || len(key) == 0 || len(key) > math.MaxUint16 {
		return nil, primaryUnifiedOverlayMissing, 0, 0, 0, 0, 0, false
	}
	foldsBefore := o.folds.Load()
	globalFolded := o.folded.Load()
	globalStale := globalFolded
	stale := globalStale
	if generation <= stale {
		globalStale = o.staleBoundaryBefore(generation)
		stale = globalStale
	}
	var bucketFolded uint64
	hasBF := o.hasBucketFold.Load()
	if hasBF {
		if bStale := o.bucketStaleBefore(bucket, generation); bStale > stale {
			stale = bStale
		}
		bucketFolded = o.bucketFoldedGen(bucket)
	}
	records := o.records
	arena := o.arena
	arenaLen := uint64(len(arena))
	bucket32 := uint32(bucket)
	keyLen := uint16(len(key))
	cur := head
	for cur != 0 {
		if int(cur) > len(records) {
			return nil, primaryUnifiedOverlayMissing, 0, 0, 0, 0, 0, false
		}
		record := &records[cur-1]
		if record.generation <= globalStale {
			break
		}
		if record.generation <= stale {
			cur = record.previous
			continue
		}
		if record.hash == hash &&
			record.bucket == bucket32 &&
			record.keyLen == keyLen &&
			record.generation <= generation &&
			uint64(record.keyOffset)+uint64(record.keyLen) <= arenaLen &&
			bytes.Equal(
				arena[record.keyOffset:record.keyOffset+uint32(record.keyLen)],
				key,
			) {
			end := uint64(record.valueOff) + uint64(record.valueLen)
			if end > arenaLen {
				return nil, primaryUnifiedOverlayMissing, 0, 0, 0, 0, 0, false
			}
			canStamp := cur == head &&
				record.generation > globalFolded &&
				(!hasBF || record.generation > bucketFolded) &&
				o.folds.Load() == foldsBefore &&
				o.heads[hash&(primaryUnifiedOverlayTable-1)].Load() == head
			if record.kind == primaryUnifiedOverlayDelete {
				return nil, primaryUnifiedOverlayDeleted, record.slot, record.generation, record.keyOffset, 0, foldsBefore, canStamp
			}
			if record.kind != primaryUnifiedOverlayPut {
				return nil, primaryUnifiedOverlayMissing, 0, 0, 0, 0, 0, false
			}
			return arena[record.valueOff:uint32(end):uint32(end)],
				primaryUnifiedOverlayValue, record.slot, record.generation, record.keyOffset, record.valueOff, foldsBefore, canStamp
		}
		cur = record.previous
	}
	return nil, primaryUnifiedOverlayMissing, 0, 0, 0, 0, 0, false
}

func matchPackedScalarName(words [5]uint64, off int, want string) bool {
	for j := 0; j < len(want); j++ {
		p := off + j
		if byte(words[p>>3]>>uint((p&7)*8)) != want[j] {
			return false
		}
	}
	return true
}

func decodePackedScalarVal(kind PointFieldKind, flags uint8, bit uint, raw uint64) PointFieldValue {
	switch kind {
	case PointFieldInt64:
		return PointFieldValue{Kind: PointFieldInt64, IntVal: int64(raw)}
	case PointFieldBool:
		return PointFieldValue{Kind: PointFieldBool, BoolVal: flags&(1<<bit) != 0}
	case PointFieldNull:
		return PointFieldValue{Kind: PointFieldNull}
	default:
		return PointFieldValue{Kind: PointFieldMissing}
	}
}

func (o *primaryUnifiedOverlay) lookupScalarDeltaFastWithHead(
	head uint32,
	bucket storeio.BucketID,
	hash uint64,
	key []byte,
	generation uint64,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
	keyVerified bool,
	knownFolds uint64,
	knownKeyOff uint32,
) (whereVal PointFieldValue, found, ok bool) {
	if o == nil || head == 0 || len(o.scalarSlots) == 0 ||
		len(key) == 0 || len(key) > math.MaxUint16 ||
		len(projKeys) > primaryUnifiedOverlayScalarMaxProj || len(projKeys) > len(dst) {
		return PointFieldValue{}, false, false
	}
	ss := &o.scalarSlots[hash&primaryUnifiedOverlayScalarMask]
	seq1 := ss.seq.Load()
	if seq1 == 0 || seq1&1 != 0 || ss.hash.Load() != hash {
		return PointFieldValue{}, false, false
	}
	ssGen := ss.generation.Load()
	ssFolds := ss.folds.Load()
	meta := ss.bucketKeyMeta.Load()
	keyOffRecIdx := ss.keyOffRecIdx.Load()
	kindsLens := ss.kindsLens.Load()
	v0 := ss.intVals[0].Load()
	v1 := ss.intVals[1].Load()
	v2 := ss.intVals[2].Load()
	v3 := ss.intVals[3].Load()
	var nw [5]uint64
	nw[0] = ss.nameWords[0].Load()
	nw[1] = ss.nameWords[1].Load()
	nw[2] = ss.nameWords[2].Load()
	nw[3] = ss.nameWords[3].Load()
	nw[4] = ss.nameWords[4].Load()
	if ss.seq.Load() != seq1 {
		return PointFieldValue{}, false, false
	}
	projCount := int(uint8(meta >> 48))
	flags := uint8(meta >> 56)
	wherePresent := flags&overlayScalarFlagWherePresent != 0
	if uint32(keyOffRecIdx>>32) != head ||
		uint32(meta) != uint32(bucket) ||
		uint16(meta>>32) != uint16(len(key)) ||
		ssGen > generation ||
		projCount != len(projKeys) ||
		wherePresent != (whereKey != "") ||
		(flags&overlayScalarFlagHasRaw != 0 && (sc == nil || !sc.KeepRaw)) {
		return PointFieldValue{}, false, false
	}
	if keyVerified {
		if ssFolds != knownFolds || uint32(keyOffRecIdx) != knownKeyOff {
			return PointFieldValue{}, false, false
		}
	} else if o.folds.Load() != ssFolds {
		return PointFieldValue{}, false, false
	}
	// Verify packed column names exactly (no hash collisions).
	whereNameLen := int(uint8(kindsLens >> 32))
	if whereNameLen != len(whereKey) || !matchPackedScalarName(nw, 0, whereKey) {
		return PointFieldValue{}, false, false
	}
	off := whereNameLen
	for i := 0; i < projCount; i++ {
		nLen := int(uint8(kindsLens >> uint(32+(i+1)*8)))
		if nLen != len(projKeys[i]) || !matchPackedScalarName(nw, off, projKeys[i]) {
			return PointFieldValue{}, false, false
		}
		off += nLen
	}
	arena := o.arena
	arenaLen := uint64(len(arena))
	if !keyVerified {
		kOff := uint32(keyOffRecIdx)
		kLen := uint16(meta >> 32)
		kEnd := uint64(kOff) + uint64(kLen)
		if kEnd > arenaLen || !bytes.Equal(arena[kOff:uint32(kEnd)], key) {
			return PointFieldValue{}, false, false
		}
	}
	whereFound := flags&overlayScalarFlagWhereFound != 0
	if !whereFound {
		return PointFieldValue{}, false, true
	}
	// Compute total bytes needed if any cached field is String/Raw.
	rawVals := [4]uint64{v0, v1, v2, v3}
	var kinds [4]PointFieldKind
	totalCopy := 0
	if wherePresent {
		kinds[0] = PointFieldKind(uint8(kindsLens))
		if kinds[0] == PointFieldString || kinds[0] == PointFieldRaw {
			s, e := uint32(rawVals[0]), uint32(rawVals[0]>>32)
			if e < s || uint64(e) > arenaLen || (kinds[0] == PointFieldString && e-s < 2) {
				return PointFieldValue{}, false, false
			}
			totalCopy += int(e - s)
		}
	}
	for i := 0; i < projCount; i++ {
		k := PointFieldKind(uint8(kindsLens >> uint((i+1)*8)))
		kinds[i+1] = k
		if k == PointFieldString || k == PointFieldRaw {
			s, e := uint32(rawVals[i+1]), uint32(rawVals[i+1]>>32)
			if e < s || uint64(e) > arenaLen || (k == PointFieldString && e-s < 2) {
				return PointFieldValue{}, false, false
			}
			totalCopy += int(e - s)
		}
	}
	var buf []byte
	bufOff := 0
	if totalCopy > 0 {
		if sc == nil {
			return PointFieldValue{}, false, false
		}
		sb := overlayPointScratchBuffer(sc)
		if cap(sb.buf) < totalCopy {
			sb.buf = make([]byte, totalCopy)
		} else {
			sb.buf = sb.buf[:totalCopy]
		}
		buf = sb.buf
	}
	if wherePresent {
		k := kinds[0]
		if k == PointFieldString || k == PointFieldRaw {
			s, e := uint32(rawVals[0]), uint32(rawVals[0]>>32)
			n := int(e - s)
			copied := buf[bufOff : bufOff+n]
			copy(copied, arena[s:e])
			bufOff += n
			whereVal = PointFieldValue{Kind: k, Raw: copied}
			if k == PointFieldString {
				whereVal.Text = copied[1 : n-1]
			}
		} else {
			whereVal = decodePackedScalarVal(k, flags, overlayScalarFlagBoolShift, rawVals[0])
		}
	}
	for i := 0; i < projCount; i++ {
		k := kinds[i+1]
		if k == PointFieldString || k == PointFieldRaw {
			s, e := uint32(rawVals[i+1]), uint32(rawVals[i+1]>>32)
			n := int(e - s)
			copied := buf[bufOff : bufOff+n]
			copy(copied, arena[s:e])
			bufOff += n
			val := PointFieldValue{Kind: k, Raw: copied}
			if k == PointFieldString {
				val.Text = copied[1 : n-1]
			}
			dst[i] = val
		} else {
			dst[i] = decodePackedScalarVal(k, flags, overlayScalarFlagBoolShift+uint(i+1), rawVals[i+1])
		}
	}
	return whereVal, true, true
}

func (o *primaryUnifiedOverlay) tryStampScalarDelta(
	bucket storeio.BucketID,
	hash uint64,
	key []byte,
	recGen uint64,
	head uint32,
	keyOff uint32,
	folds uint64,
	whereKey string,
	whereVal PointFieldValue,
	whereFound bool,
	projKeys []string,
	vals []PointFieldValue,
	rawSpans [4]uint64,
) {
	if o == nil || head == 0 || recGen == 0 || len(o.scalarSlots) == 0 ||
		len(key) == 0 || len(key) > math.MaxUint16 ||
		len(projKeys) > primaryUnifiedOverlayScalarMaxProj || len(projKeys) > len(vals) {
		return
	}
	totalNameBytes := len(whereKey)
	for i := range projKeys {
		totalNameBytes += len(projKeys[i])
	}
	if totalNameBytes > primaryUnifiedOverlayScalarNameBytes {
		return
	}
	if o.folds.Load() != folds || o.heads[hash&(primaryUnifiedOverlayTable-1)].Load() != head {
		return
	}
	var flags uint8
	if whereKey != "" {
		flags |= overlayScalarFlagWherePresent
	}
	if whereFound {
		flags |= overlayScalarFlagWhereFound
	}
	var kindsLens uint64
	var intVals [4]uint64
	if whereFound && whereKey != "" {
		kindsLens |= uint64(whereVal.Kind)
		switch whereVal.Kind {
		case PointFieldString, PointFieldRaw:
			intVals[0] = rawSpans[0]
			if whereVal.Kind == PointFieldRaw {
				flags |= overlayScalarFlagHasRaw
			}
		case PointFieldBool:
			if whereVal.BoolVal {
				flags |= 1 << overlayScalarFlagBoolShift
			}
		default:
			intVals[0] = uint64(whereVal.IntVal)
		}
	}
	kindsLens |= uint64(len(whereKey)) << 32
	var nw [5]uint64
	pos := 0
	for j := 0; j < len(whereKey); j++ {
		nw[pos>>3] |= uint64(whereKey[j]) << uint((pos&7)*8)
		pos++
	}
	for i := range projKeys {
		if whereFound {
			kindsLens |= uint64(vals[i].Kind) << uint((i+1)*8)
			switch vals[i].Kind {
			case PointFieldString, PointFieldRaw:
				intVals[i+1] = rawSpans[i+1]
				if vals[i].Kind == PointFieldRaw {
					flags |= overlayScalarFlagHasRaw
				}
			case PointFieldBool:
				if vals[i].BoolVal {
					flags |= 1 << (overlayScalarFlagBoolShift + uint(i+1))
				}
			default:
				intVals[i+1] = uint64(vals[i].IntVal)
			}
		}
		kindsLens |= uint64(len(projKeys[i])) << uint(32+(i+1)*8)
		pk := projKeys[i]
		for j := 0; j < len(pk); j++ {
			nw[pos>>3] |= uint64(pk[j]) << uint((pos&7)*8)
			pos++
		}
	}
	ss := &o.scalarSlots[hash&primaryUnifiedOverlayScalarMask]
	seq := ss.seq.Load()
	if seq&1 != 0 || !ss.seq.CompareAndSwap(seq, seq+1) {
		return
	}
	meta := uint64(uint32(bucket)) | uint64(uint16(len(key)))<<32 | uint64(uint8(len(projKeys)))<<48 | uint64(flags)<<56
	ss.hash.Store(hash)
	ss.generation.Store(recGen)
	ss.folds.Store(folds)
	ss.bucketKeyMeta.Store(meta)
	ss.keyOffRecIdx.Store(uint64(keyOff) | uint64(head)<<32)
	ss.kindsLens.Store(kindsLens)
	ss.intVals[0].Store(intVals[0])
	ss.intVals[1].Store(intVals[1])
	ss.intVals[2].Store(intVals[2])
	ss.intVals[3].Store(intVals[3])
	ss.nameWords[0].Store(nw[0])
	ss.nameWords[1].Store(nw[1])
	ss.nameWords[2].Store(nw[2])
	ss.nameWords[3].Store(nw[3])
	ss.nameWords[4].Store(nw[4])
	ss.seq.Store(seq + 2)
}
