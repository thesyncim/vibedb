package storeio

import (
	"encoding/binary"
	"strconv"
)

const (
	compactPrimaryScanShapes  = compactStreamRestart
	compactPrimaryScanStreams = 128
	compactPrimaryScanHoles   = 16
	// Dictionary boundaries are decoded once per leaf into one shared bounded
	// pool. A stream that would overflow the pool simply keeps the admitted
	// random-rank decoder; other streams in the leaf still specialize.
	compactPrimaryScanDictionaryBounds = 512
	// Dictionary fragments combine the static bytes preceding a hole with each
	// dictionary spelling. The common 4K-row shape set needs 6,717 bytes; keep a
	// bounded power-of-two pool and let unusual leaves fall back per stream.
	compactPrimaryScanDictionaryFragmentBytes = 8 << 10
)

const (
	scanHoleGeneric uint8 = iota
	scanHoleDictFrag
	scanHoleDictFrag16
	scanHoleDictFrag32
	scanHoleRankAffine
	scanHoleFOR
	scanHoleDate
)

var canonicalDecimalPairU16 = func() (out [100]uint16) {
	for i := range 100 {
		out[i] = uint16(canonicalDecimalPairs[i*2]) | uint16(canonicalDecimalPairs[i*2+1])<<8
	}
	return
}()

type compactPrimaryScanShape struct {
	first  uint16
	holes  uint16
	ends   [compactPrimaryScanHoles + 1]uint32
	static []byte
}

type compactPrimaryScanStream struct {
	dictionaryFirst uint16
	dictionaryCount uint16
}

type compactScanHoleOp struct {
	data   []byte
	prefix []byte
	suffix []byte
	mask   uint64
	base   int64
	step   int64
	kind   uint8
	pad    uint8
	width  uint8
	dCount uint16
	dFirst uint16
}

type compactPrimaryScanFast struct {
	kind        uint8
	pad         uint8
	width       uint8
	extraIdx    uint8
	staticStart uint16
	staticEnd   uint16
}

type compactPrimaryScanExtra struct {
	base   int64
	step   int64
	prefix []byte
	suffix []byte
}

const compactPrimaryScanExtras = 16

// CompactPrimaryScanDecoder retains bounded sequential scalar state for one
// ordered compact leaf. It is caller-owned and allocates no heap storage; its
// prepared slice views borrow the immutable leaf lease and must not outlive it.
// Structurally unusual leaves with more shapes or scalar streams fall back to
// bounded random-rank decoding. The on-disk representation and point-read
// restart bound are unchanged.
type CompactPrimaryScanDecoder struct {
	bucket        BucketID
	generation    uint64
	lastRow       int
	prepared      bool
	supported     bool
	hasRankAffine bool
	shapes        [compactPrimaryScanShapes]compactPrimaryScanShape
	shapeMaxRow   [compactPrimaryScanShapes]uint32
	shapeRows     [compactPrimaryScanShapes]int32
	leafRows      int32
	streamView    [compactPrimaryScanStreams]compactStreamView
	streamPlan    [compactPrimaryScanStreams]compactPrimaryScanStream
	streamFast    [compactPrimaryScanStreams]compactPrimaryScanFast
	holeOps       [compactPrimaryScanStreams]compactScanHoleOp
	extras        [compactPrimaryScanExtras]compactPrimaryScanExtra
	streams       [compactPrimaryScanStreams]compactStreamSequentialState
	dictionary    [compactPrimaryScanDictionaryBounds]uint16
	fragments     [compactPrimaryScanDictionaryFragmentBytes]byte
	key           compactStreamView
	keyState      compactStreamSequentialState
	keyPrior      [CommonPrimaryLeafMaxKeyBytes]byte
	shapesUsed    uint8
	streamsUsed   uint8
	extrasUsed    uint8
	keyArith      bool
	keyPad        bool
	keyWidth      uint8
	keyBase       int64
	keyStep       int64
	keyPrefix     []byte
	keySuffix     []byte
}

// ClearBorrowed drops every borrowed slice view into a leaf page lease and
// resets preparation state without zeroing the fixed-size scratch arrays.
// Callers pooling CompactPrimaryScanDecoder invoke this before returning it.
func (d *CompactPrimaryScanDecoder) ClearBorrowed() {
	if d == nil {
		return
	}
	d.prepared = false
	d.supported = false
	d.hasRankAffine = false
	d.lastRow = -1
	d.key = compactStreamView{}
	d.keyArith = false
	d.keyPad = false
	d.keyWidth = 0
	d.keyBase = 0
	d.keyStep = 0
	d.keyPrefix = nil
	d.keySuffix = nil
	if d.shapesUsed != 0 {
		clear(d.shapes[:d.shapesUsed])
		d.shapesUsed = 0
	}
	if d.streamsUsed != 0 {
		clear(d.streamView[:d.streamsUsed])
		clear(d.holeOps[:d.streamsUsed])
		d.streamsUsed = 0
	}
	if d.extrasUsed != 0 {
		clear(d.extras[:d.extrasUsed])
		d.extrasUsed = 0
	}
}

func (d *CompactPrimaryScanDecoder) prepare(
	v *CompactPrimaryStripeView,
	bucket BucketID,
) {
	if d == nil || v == nil {
		return
	}
	if d.prepared && d.bucket == bucket && d.generation == v.header.Generation {
		return
	}
	d.bucket = bucket
	d.generation = v.header.Generation
	d.lastRow = -1
	d.prepared = true
	d.supported = false
	d.hasRankAffine = false
	d.leafRows = int32(v.rows)
	d.key = v.key
	d.keyState = compactStreamSequentialState{}
	d.keyArith = false
	d.keyPad = false
	d.keyWidth = 0
	d.keyBase = 0
	d.keyStep = 0
	d.keyPrefix = nil
	d.keySuffix = nil
	if d.key.kind == compactStreamPrefixInt && len(d.key.data) == 18 && d.key.data[0]&2 != 0 {
		if kp, ok1 := d.key.dictionaryEntry(0); ok1 {
			if ks, ok2 := d.key.dictionaryEntry(1); ok2 {
				d.keyArith = true
				d.keyPad = d.key.data[0]&1 != 0
				d.keyWidth = d.key.data[1]
				d.keyBase = int64(binary.LittleEndian.Uint64(d.key.data[2:]))
				d.keyStep = int64(binary.LittleEndian.Uint64(d.key.data[10:]))
				d.keyPrefix = kp
				d.keySuffix = ks
			}
		}
	}
	if v.shapeCount > len(d.shapes) {
		return
	}
	streamCount := 0
	dictionaryCount := 0
	fragmentCount := 0
	extraCount := 0
	defer func() {
		if v.shapeCount <= len(d.shapes) && uint8(v.shapeCount) > d.shapesUsed {
			d.shapesUsed = uint8(v.shapeCount)
		}
		if d.streamsUsed < uint8(len(d.streamView)) && streamCount+compactPrimaryScanHoles > int(d.streamsUsed) {
			if n := streamCount + compactPrimaryScanHoles; n <= len(d.streamView) {
				d.streamsUsed = uint8(n)
			} else {
				d.streamsUsed = uint8(len(d.streamView))
			}
		}
		if extraCount <= len(d.extras) && uint8(extraCount) > d.extrasUsed {
			d.extrasUsed = uint8(extraCount)
		}
	}()
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, ok := v.shapeEntry(shape)
		if !ok || entry.template.holes > compactPrimaryScanHoles ||
			entry.template.holes > len(d.streams)-streamCount {
			return
		}
		meta := compactPrimaryScanShape{
			first: uint16(streamCount), holes: uint16(entry.template.holes),
			static: entry.template.static,
		}
		for segment := 0; segment <= entry.template.holes; segment++ {
			meta.ends[segment] = binary.LittleEndian.Uint32(
				entry.template.ends[segment*4:],
			)
		}
		allFast := entry.template.holes <= compactPrimaryScanHoles
		var maxRow uint64
		streamRaw := entry.streamRaw
		for hole := 0; hole < entry.template.holes; hole++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted || !stream.matchesShapeRows(entry.rows, v.rows) {
				return
			}
			plan := &d.streamPlan[streamCount+hole]
			*plan = compactPrimaryScanStream{}
			fast := &d.streamFast[streamCount+hole]
			*fast = compactPrimaryScanFast{}
			d.streamView[streamCount+hole] = stream
			prefixStart := uint32(0)
			if hole != 0 {
				prefixStart = meta.ends[hole-1]
			}
			prefixEnd := meta.ends[hole]
			prefixBytes := int(prefixEnd - prefixStart)
			fragmentBytes := prefixBytes*stream.dictCount + len(stream.dictData)
			if prefixStart <= 65535 && prefixEnd <= 65535 {
				fast.staticStart = uint16(prefixStart)
				fast.staticEnd = uint16(prefixEnd)
			}
			switch {
			case stream.kind == compactStreamDictionary &&
				stream.dictCount > 0 &&
				stream.dictCount+1 <= len(d.dictionary)-dictionaryCount &&
				fragmentBytes <= len(d.fragments)-fragmentCount:
				plan.dictionaryFirst = uint16(dictionaryCount)
				plan.dictionaryCount = uint16(stream.dictCount)
				d.dictionary[dictionaryCount] = uint16(fragmentCount)
				dictionaryStart := 0
				maxFrag := 0
				for id := 0; id < stream.dictCount; id++ {
					dictionaryEnd := int(binary.LittleEndian.Uint16(stream.dictDir[id*2:]))
					fragStart := fragmentCount
					fragmentCount += copy(
						d.fragments[fragmentCount:], meta.static[prefixStart:prefixEnd],
					)
					fragmentCount += copy(
						d.fragments[fragmentCount:], stream.dictData[dictionaryStart:dictionaryEnd],
					)
					if fl := fragmentCount - fragStart; fl > maxFrag {
						maxFrag = fl
					}
					d.dictionary[dictionaryCount+id+1] = uint16(fragmentCount)
					dictionaryStart = dictionaryEnd
				}
				dictionaryCount += stream.dictCount + 1
				if stream.width <= 16 {
					switch {
					case maxFrag <= 16:
						fast.kind = scanHoleDictFrag16
					case maxFrag <= 32:
						fast.kind = scanHoleDictFrag32
					default:
						fast.kind = scanHoleDictFrag
					}
					fast.width = uint8(stream.width)
					maxRow += uint64(maxFrag)
				} else {
					allFast = false
				}
			case stream.kind == compactStreamRankAffine && len(stream.data) == 18:
				d.hasRankAffine = true
				prefixValue, ok1 := stream.dictionaryEntry(0)
				suffixValue, ok2 := stream.dictionaryEntry(1)
				if ok1 && ok2 && extraCount < len(d.extras) && prefixEnd <= 65535 {
					fast.kind = scanHoleRankAffine
					fast.pad = stream.data[0] & 1
					fast.width = stream.data[1]
					fast.extraIdx = uint8(extraCount)
					ex := &d.extras[extraCount]
					ex.base = int64(binary.LittleEndian.Uint64(stream.data[2:]))
					ex.step = int64(binary.LittleEndian.Uint64(stream.data[10:]))
					ex.suffix = suffixValue
					fusedLen := prefixBytes + len(prefixValue)
					if fusedLen <= len(d.fragments)-fragmentCount {
						fragStart := fragmentCount
						fragmentCount += copy(d.fragments[fragmentCount:], meta.static[prefixStart:prefixEnd])
						fragmentCount += copy(d.fragments[fragmentCount:], prefixValue)
						ex.prefix = d.fragments[fragStart:fragmentCount]
						fast.staticStart = 0
						fast.staticEnd = 0
					} else {
						ex.prefix = prefixValue
					}
					extraCount++
					digitsMax := uint64(20)
					if fast.pad != 0 && uint64(fast.width) > digitsMax {
						digitsMax = uint64(fast.width)
					}
					maxRow += uint64(fusedLen) + digitsMax + uint64(len(suffixValue))
				} else {
					allFast = false
				}
			case stream.kind == compactStreamFOR && len(stream.data) >= 8 && stream.width <= 56 && extraCount < len(d.extras) && prefixEnd <= 65535:
				fast.kind = scanHoleFOR
				fast.width = uint8(stream.width)
				fast.extraIdx = uint8(extraCount)
				d.extras[extraCount].base = int64(binary.LittleEndian.Uint64(stream.data))
				extraCount++
				maxRow += uint64(prefixBytes) + 21
			case stream.kind == compactStreamDate && len(stream.data) >= 4 && stream.width <= 56 && extraCount < len(d.extras) && prefixEnd <= 65535:
				fast.kind = scanHoleDate
				fast.width = uint8(stream.width)
				fast.extraIdx = uint8(extraCount)
				d.extras[extraCount].base = int64(int32(binary.LittleEndian.Uint32(stream.data)))
				extraCount++
				maxRow += uint64(prefixBytes) + 12
			default:
				allFast = false
			}
			streamRaw = streamRaw[stream.encoded:]
		}
		if len(streamRaw) != 0 {
			return
		}
		d.shapeMaxRow[shape] = 0
		d.shapeRows[shape] = int32(entry.rows)
		if allFast {
			tailStart := uint32(0)
			if entry.template.holes != 0 {
				tailStart = meta.ends[entry.template.holes-1]
			}
			maxRow += uint64(meta.ends[entry.template.holes] - tailStart)
			if maxRow <= 65536 {
				d.shapeMaxRow[shape] = uint32(maxRow)
				for hole := 0; hole < entry.template.holes; hole++ {
					streamAt := streamCount + hole
					fast := &d.streamFast[streamAt]
					sv := &d.streamView[streamAt]
					plan := d.streamPlan[streamAt]
					op := compactScanHoleOp{
						kind:   fast.kind,
						pad:    fast.pad,
						width:  fast.width,
						dFirst: plan.dictionaryFirst,
						dCount: plan.dictionaryCount,
						mask:   uint64(1)<<uint(fast.width) - 1,
					}
					switch fast.kind {
					case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
						op.data = sv.data
					case scanHoleRankAffine:
						ex := &d.extras[fast.extraIdx]
						op.data = meta.static[fast.staticStart:fast.staticEnd]
						op.prefix = ex.prefix
						op.suffix = ex.suffix
						op.base = ex.base
						op.step = ex.step
					case scanHoleFOR:
						op.data = sv.data[8:]
						op.prefix = meta.static[fast.staticStart:fast.staticEnd]
						op.base = d.extras[fast.extraIdx].base
					case scanHoleDate:
						op.data = sv.data[4:]
						op.prefix = meta.static[fast.staticStart:fast.staticEnd]
						op.base = d.extras[fast.extraIdx].base
					}
					d.holeOps[streamAt] = op
				}
			}
		}
		d.shapes[shape] = meta
		streamCount += entry.template.holes
	}
	clear(d.streams[:streamCount])
	d.supported = true
}

// appendKey reconstructs the ordered key stream without restarting its front
// decoder from the beginning of the 64-row block for every row. A bounded
// private prefix copy keeps the next key independent from callback mutations.
// Bounded starts prime the nearest restart once; numeric keys use the scalar
// sequential decoder. Other representations retain admitted random-rank decoding.
func (d *CompactPrimaryScanDecoder) appendKeyAndValue(
	dst []byte,
	v *CompactPrimaryStripeView,
	bucket BucketID,
	row, shape, ordinal int,
) ([]byte, int, bool) {
	if d.prepared && d.bucket == bucket &&
		d.generation == v.header.Generation && row > d.lastRow {
		if d.keyArith && row >= 0 && row < d.key.count && row == d.keyState.next && d.supported && shape >= 0 && shape < v.shapeCount {
			if need := d.shapeMaxRow[shape]; need != 0 {
				value := d.keyBase + int64(row)*d.keyStep
				if value >= 0 && d.keyPad && d.keyWidth == 8 && value < 100_000_000 {
					start := len(dst)
					keyNeed := len(d.keyPrefix) + 8 + len(d.keySuffix)
					if cap(dst)-start < keyNeed+int(need) {
						grown := make([]byte, start, max(cap(dst)*2, start+keyNeed+int(need)))
						copy(grown, dst[:start])
						dst = grown
					}
					out := dst[:start+keyNeed]
					pos := start + copy(out[start:], d.keyPrefix)
					scanWriteFixedUint8(out[pos:], uint32(value))
					pos += 8
					pos += copy(out[pos:], d.keySuffix)
					d.keyState.value = value
					d.keyState.next++
					d.lastRow = row
					keyEnd := pos
					res, ok := d.appendFastRow(out[:pos], &d.shapes[shape], need, shape, row, ordinal)
					return res, keyEnd, ok
				}
			}
		}
	}
	var ok bool
	dst, ok = d.appendKey(dst, v, bucket, row)
	if !ok {
		return dst, 0, false
	}
	keyEnd := len(dst)
	dst, ok = d.appendValue(dst, v, bucket, row, shape, ordinal)
	return dst, keyEnd, ok
}

func (d *CompactPrimaryScanDecoder) appendKey(
	dst []byte,
	v *CompactPrimaryStripeView,
	bucket BucketID,
	row int,
) ([]byte, bool) {
	if d == nil || v == nil {
		return v.AppendKey(dst, row)
	}
	if d.prepared && d.bucket == bucket &&
		d.generation == v.header.Generation && row <= d.lastRow {
		// A retained decoder started another traversal of this immutable leaf.
		d.prepared = false
	}
	d.prepare(v, bucket)
	var out []byte
	var ok bool
	if d.keyArith && row >= 0 && row < d.key.count && row == d.keyState.next {
		value := d.keyBase + int64(row)*d.keyStep
		if value < 0 {
			return dst, false
		}
		d.keyState.value = value
		d.keyState.next++
		if d.keyPad && d.keyWidth == 8 && value < 100_000_000 {
			start := len(dst)
			need := len(d.keyPrefix) + 8 + len(d.keySuffix)
			if cap(dst)-start >= need {
				out := dst[:start+need]
				pos := start + copy(out[start:], d.keyPrefix)
				scanWriteFixedUint8(out[pos:], uint32(value))
				pos += 8
				pos += copy(out[pos:], d.keySuffix)
				return out[:pos], true
			}
		}
		return d.appendCachedArithmeticKey(dst, value)
	}
	if d.key.kind == compactStreamFront {
		if row >= 0 && row < d.key.count && row != d.keyState.next {
			d.keyState = compactStreamSequentialState{next: row / compactStreamRestart * compactStreamRestart}
			for d.keyState.next < row {
				prior, valid := d.keyState.appendFrontKey(d.keyPrior[:0], &d.key,
					d.keyState.next, d.keyPrior[:d.keyState.previousLen])
				if !valid || len(prior) > len(d.keyPrior) {
					return dst, false
				}
			}
		}
		out, ok = d.keyState.appendFrontKey(dst, &d.key, row, d.keyPrior[:d.keyState.previousLen])
	} else if d.key.kind == compactStreamPrefixInt &&
		len(d.key.data) == 18 && d.key.data[0]&2 != 0 {
		out, ok = d.keyState.appendArithmeticPrefixKey(dst, &d.key, row)
	} else {
		if row != d.keyState.next {
			d.keyState.seek(&d.key, row)
		}
		out, ok = d.keyState.appendValue(dst, &d.key, row)
	}
	// dst may already hold earlier rows: only the appended key is prior.
	if !ok || len(out)-len(dst) > len(d.keyPrior) {
		return dst, false
	}
	copy(d.keyPrior[:], out[len(dst):])
	return out, true
}

func (d *CompactPrimaryScanDecoder) appendValue(
	dst []byte,
	v *CompactPrimaryStripeView,
	bucket BucketID,
	row, shape, ordinal int,
) ([]byte, bool) {
	if d == nil || v == nil {
		return v.appendValueOrdinal(dst, row, shape, ordinal)
	}
	if d.prepared && d.bucket == bucket &&
		d.generation == v.header.Generation && row <= d.lastRow {
		// A decoder may be retained and reused for another traversal of the
		// same immutable leaf. A non-increasing lexical row starts a new pass.
		d.prepared = false
	}
	d.prepare(v, bucket)
	d.lastRow = row
	if !d.supported || shape < 0 || shape >= v.shapeCount {
		return v.appendValueOrdinal(dst, row, shape, ordinal)
	}
	// Borrow decoder-owned metadata for this synchronous render. On 64-bit
	// targets the shape is 96 bytes and each stream view is 104 bytes, so copying
	// either inside the row/hole loop would turn metadata into scan bandwidth.
	meta := &d.shapes[shape]
	if need := d.shapeMaxRow[shape]; need != 0 {
		return d.appendFastRow(dst, meta, need, shape, row, ordinal)
	}
	holes := int(meta.holes)
	if holes > compactPrimaryScanHoles {
		return dst, false
	}
	if len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.appendValueOrdinal(dst, row, shape, ordinal)
	}
	start := len(dst)
	if !d.hasRankAffine {
		previous := uint32(0)
		for hole := 0; hole < holes; hole++ {
			end := meta.ends[hole]
			streamAt := int(meta.first) + hole
			stream := &d.streamView[streamAt]
			var ok bool
			plan := d.streamPlan[streamAt]
			if plan.dictionaryCount != 0 {
				dst, ok = d.appendDictionaryFragment(dst, streamAt, ordinal)
			} else {
				dst = append(dst, meta.static[previous:end]...)
				state := &d.streams[streamAt]
				if ordinal != state.next {
					state.seek(stream, ordinal)
				}
				dst, ok = state.appendValue(dst, stream, ordinal)
			}
			previous = end
			if !ok {
				return dst[:start], false
			}
		}
		end := meta.ends[holes]
		return append(dst, meta.static[previous:end]...), true
	}
	return d.appendRankAffineValue(dst, meta, row, ordinal)
}

func (d *CompactPrimaryScanDecoder) appendCachedArithmeticKey(dst []byte, value int64) ([]byte, bool) {
	digitsMax := 20
	if d.keyPad && int(d.keyWidth) > digitsMax {
		digitsMax = int(d.keyWidth)
	}
	need := len(d.keyPrefix) + digitsMax + len(d.keySuffix)
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start, max(cap(dst)*2, start+need))
		copy(grown, dst[:start])
		dst = grown
	}
	out := dst[:start+need]
	pos := start
	pos += scanBlitBytes(out[pos:], d.keyPrefix)
	digits := pos
	if d.keyPad && d.keyWidth == 8 && value < 100_000_000 {
		scanWriteFixedUint8(out[pos:], uint32(value))
		pos += 8
	} else if value < 1_000_000 {
		pos += scanWriteCanonicalUint6(out[pos:], uint64(value))
	} else {
		pos = len(strconv.AppendUint(out[:pos], uint64(value), 10))
	}
	if d.keyPad && d.keyWidth != 8 {
		width := int(d.keyWidth)
		n := pos - digits
		if n > width {
			return out[:start], false
		}
		if n < width {
			gap := width - n
			copy(out[digits+gap:pos+gap], out[digits:pos])
			for at := digits; at < digits+gap; at++ {
				out[at] = '0'
			}
			pos += gap
		}
	}
	pos += scanBlitBytes(out[pos:], d.keySuffix)
	return out[:pos], true
}

// skipValue advances sequential stream state for one row without rendering its
// JSON bytes. Used by ConsumeCurrentLeafBaseDecoded when an overlay entry
// replaces or deletes a base row.
func (d *CompactPrimaryScanDecoder) skipValue(
	v *CompactPrimaryStripeView,
	bucket BucketID,
	row, shape, ordinal int,
) bool {
	if d == nil || v == nil {
		return true
	}
	if d.prepared && d.bucket == bucket &&
		d.generation == v.header.Generation && row <= d.lastRow {
		d.prepared = false
	}
	d.prepare(v, bucket)
	if !d.supported || shape < 0 || shape >= v.shapeCount {
		var discard [256]byte
		_, ok := d.appendValue(discard[:0], v, bucket, row, shape, ordinal)
		return ok
	}
	meta := &d.shapes[shape]
	if d.shapeMaxRow[shape] != 0 {
		d.lastRow = row
		firstStream := int(meta.first)
		holes := int(meta.holes)
		for hole := range holes {
			streamAt := firstStream + hole
			fast := &d.streamFast[streamAt]
			sv := &d.streamView[streamAt]
			if fast.kind == scanHoleRankAffine {
				if row < 0 || row >= sv.count {
					return false
				}
				d.streams[streamAt].next = row + 1
			} else {
				if ordinal < 0 || ordinal >= sv.count {
					return false
				}
				d.streams[streamAt].next = ordinal + 1
			}
		}
		return true
	}
	if len(v.payload) >= 12 && v.payload[11]&compactPrimaryHasVCC1 != 0 {
		d.lastRow = row
		return true
	}
	var discard [256]byte
	_, ok := d.appendValue(discard[:0], v, bucket, row, shape, ordinal)
	return ok
}

// Keep the rank-aware renderer out of the legacy scan loop's frame and
// instruction footprint. Most leaves need only the original stream codecs.
func (d *CompactPrimaryScanDecoder) appendRankAffineValue(
	dst []byte, meta *compactPrimaryScanShape, row, ordinal int,
) ([]byte, bool) {
	start := len(dst)
	holes := int(meta.holes)

	previous := uint32(0)
	for hole := 0; hole < holes; hole++ {
		end := meta.ends[hole]
		streamAt := int(meta.first) + hole
		stream := &d.streamView[streamAt]
		var ok bool
		plan := d.streamPlan[streamAt]
		if plan.dictionaryCount != 0 {
			dst, ok = d.appendDictionaryFragment(dst, streamAt, ordinal)
		} else {
			dst = append(dst, meta.static[previous:end]...)
			state := &d.streams[streamAt]
			if stream.kind == compactStreamRankAffine {
				dst, ok = state.appendRankAffine(dst, stream, row)
			} else {
				if ordinal != state.next {
					state.seek(stream, ordinal)
				}
				dst, ok = state.appendValue(dst, stream, ordinal)
			}
		}
		previous = end
		if !ok {
			return dst[:start], false
		}
	}
	end := meta.ends[holes]
	return append(dst, meta.static[previous:end]...), true
}

func (d *CompactPrimaryScanDecoder) appendDictionaryFragment(
	dst []byte,
	streamAt int,
	row int,
) ([]byte, bool) {
	v := &d.streamView[streamAt]
	s := &d.streams[streamAt]
	if row != s.next {
		s.seek(v, row)
		if row != s.next {
			return dst, false
		}
	}
	// prepare admitted the complete immutable stream, decoded every dictionary
	// boundary, and installed this plan only when both bounded pools fit. Keep
	// the row loop to state synchronization and packed-ID consumption; repeating
	// the stream grammar and fragment geometry checks for every value made those
	// already-proven branches a material fraction of scan time.
	plan := d.streamPlan[streamAt]
	first := int(plan.dictionaryFirst)
	width := int(v.width)
	reservoir := uint64(s.value)
	available := s.bit
	cursor := s.cursor
	for available < width {
		reservoir |= uint64(v.data[cursor]) << uint(available)
		cursor++
		available += 8
	}
	id := 0
	if width != 0 {
		id = int(reservoir & (uint64(1)<<uint(width) - 1))
	}
	start, end := int(d.dictionary[first+id]), int(d.dictionary[first+id+1])
	reservoir >>= uint(width)
	available -= width
	s.value = int64(reservoir)
	s.bit = available
	s.cursor = cursor
	s.next++
	fragmentLen := end - start
	// The admitted corpus is dominated by 15-byte fragments. A fixed copy
	// lowers to one unaligned vector load/store instead of runtime.memmove.
	if fragmentLen <= 16 && cap(dst)-len(dst) >= 16 {
		at := len(dst)
		dst = dst[:at+16]
		*(*[16]byte)(dst[at:]) = *(*[16]byte)(d.fragments[start:])
		return dst[:at+fragmentLen], true
	}
	return append(dst, d.fragments[start:end]...), true
}
