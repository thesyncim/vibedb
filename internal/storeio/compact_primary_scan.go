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

type compactStreamSequentialState struct {
	next         int
	cursor       int
	bit          int
	lengthBit    int
	value        int64
	width        int
	alphabetEnd  int
	prefixEnd    int
	previousLen  int32
	alphabetBase uint16 // Base+1 for a contiguous alphabet; zero keeps scalar lookup.
}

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

func (s *compactStreamSequentialState) appendArithmeticPrefixKey(
	dst []byte,
	v *compactStreamView,
	row int,
) ([]byte, bool) {
	if row < 0 || row >= v.count || row != s.next {
		return v.appendValue(dst, row)
	}
	first := int64(binary.LittleEndian.Uint64(v.data[2:]))
	delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
	value := first + int64(row)*delta
	if value < 0 {
		return dst, false
	}
	s.value = value
	s.next++
	prefixValue, _ := v.dictionaryEntry(0)
	suffixValue, _ := v.dictionaryEntry(1)
	dst = append(dst, prefixValue...)
	digits := len(dst)
	width := int(v.data[1])
	if v.data[0]&1 != 0 && width == 8 && value < 100_000_000 {
		dst = appendFixedUint8(dst, uint32(value))
	} else if value < 1_000_000 {
		dst = appendCanonicalUint6(dst, uint64(value))
	} else {
		dst = strconv.AppendUint(dst, uint64(value), 10)
	}
	if v.data[0]&1 != 0 && width != 8 {
		n := len(dst) - digits
		if n > width {
			return dst, false
		}
		if n < width {
			gap := width - n
			for range gap {
				dst = append(dst, 0)
			}
			copy(dst[digits+gap:], dst[digits:digits+n])
			for at := digits; at < digits+gap; at++ {
				dst[at] = '0'
			}
		}
	}
	return append(dst, suffixValue...), true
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

func scanBlitSmall(dst, src []byte) int {
	n := len(src)
	if n <= 16 {
		if n >= 8 {
			binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src))
			binary.LittleEndian.PutUint64(dst[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
			return n
		}
		if n >= 4 {
			binary.LittleEndian.PutUint32(dst, binary.LittleEndian.Uint32(src))
			binary.LittleEndian.PutUint32(dst[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
			return n
		}
		if n >= 2 {
			binary.LittleEndian.PutUint16(dst, binary.LittleEndian.Uint16(src))
			binary.LittleEndian.PutUint16(dst[n-2:], binary.LittleEndian.Uint16(src[n-2:]))
			return n
		}
		if n == 1 {
			dst[0] = src[0]
		}
		return n
	}
	if n <= 32 {
		*(*[16]byte)(dst) = *(*[16]byte)(src)
		*(*[16]byte)(dst[n-16:]) = *(*[16]byte)(src[n-16:])
		return n
	}
	return scanBlitLarge(dst, src)
}

func scanBlitLarge(dst, src []byte) int {
	n := len(src)
	if n <= 32 {
		return scanCopyFast(dst, src)
	}
	if n <= 64 {
		*(*[32]byte)(dst) = *(*[32]byte)(src)
		*(*[32]byte)(dst[n-32:]) = *(*[32]byte)(src[n-32:])
		return n
	}
	if n <= 128 {
		*(*[32]byte)(dst) = *(*[32]byte)(src)
		*(*[32]byte)(dst[32:]) = *(*[32]byte)(src[32:])
		if n > 96 {
			*(*[32]byte)(dst[64:]) = *(*[32]byte)(src[64:])
		}
		*(*[32]byte)(dst[n-32:]) = *(*[32]byte)(src[n-32:])
		return n
	}
	if n <= 256 {
		_ = dst[n-1]
		i := 0
		for ; i+32 < n; i += 32 {
			*(*[32]byte)(dst[i:]) = *(*[32]byte)(src[i:])
		}
		*(*[32]byte)(dst[n-32:]) = *(*[32]byte)(src[n-32:])
		return n
	}
	return copy(dst[:n], src)
}

func scanBlitBytes(dst, src []byte) int {
	return scanBlitSmall(dst, src)
}

func scanWriteFixedUint8(dst []byte, v uint32) {
	_ = dst[7]
	hi := v / 10_000
	lo := v - hi*10_000
	a := hi / 100
	c := lo / 100
	binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[a])
	binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[hi-a*100])
	binary.LittleEndian.PutUint16(dst[4:], canonicalDecimalPairU16[c])
	binary.LittleEndian.PutUint16(dst[6:], canonicalDecimalPairU16[lo-c*100])
}

func scanWriteCanonicalUint6(dst []byte, v uint64) int {
	if v < 100 {
		if v < 10 {
			dst[0] = byte(v) + '0'
			return 1
		}
		binary.LittleEndian.PutUint16(dst, canonicalDecimalPairU16[v])
		return 2
	}
	if v < 10_000 {
		q := v / 100
		if v < 1_000 {
			dst[0] = byte(q) + '0'
			binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[v-q*100])
			return 3
		}
		binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[q])
		binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[v-q*100])
		return 4
	}
	leading := v / 10_000
	rest := v - leading*10_000
	mid := rest / 100
	if v < 100_000 {
		dst[0] = byte(leading) + '0'
		binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[mid])
		binary.LittleEndian.PutUint16(dst[3:], canonicalDecimalPairU16[rest-mid*100])
		return 5
	}
	binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[leading])
	binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[mid])
	binary.LittleEndian.PutUint16(dst[4:], canonicalDecimalPairU16[rest-mid*100])
	return 6
}

func scanWriteCanonicalInt(dst []byte, v int64) int {
	if v >= 0 {
		if v < 1_000_000 {
			return scanWriteCanonicalUint6(dst, uint64(v))
		}
		return len(strconv.AppendUint(dst[:0], uint64(v), 10))
	}
	if v > -1_000_000 {
		dst[0] = '-'
		return 1 + scanWriteCanonicalUint6(dst[1:], uint64(-v))
	}
	return len(strconv.AppendInt(dst[:0], v, 10))
}

func scanWriteCompactDate12(dst []byte, ordinal int32) {
	writeCompactDate12Fast(dst, ordinal)
}

func scanReadBitsAt(data []byte, bitPos, width int) (uint64, bool) {
	if width == 0 {
		return 0, true
	}
	byteAt := bitPos >> 3
	shift := uint(bitPos & 7)
	mask := uint64(1)<<uint(width) - 1
	if byteAt+8 <= len(data) {
		return (binary.LittleEndian.Uint64(data[byteAt:]) >> shift) & mask, true
	}
	var out uint64
	rem := width
	got := uint(0)
	cur := byteAt
	s := shift
	for rem > 0 {
		if cur >= len(data) {
			return 0, false
		}
		out |= uint64(data[cur]>>s) << got
		take := 8 - int(s)
		if take > rem {
			take = rem
		}
		got += uint(take)
		rem -= take
		s = 0
		cur++
	}
	return out & mask, true
}

func scanCopyFast(dst, src []byte) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	if n <= 16 {
		if n >= 8 {
			binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src))
			binary.LittleEndian.PutUint64(dst[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
			return n
		}
		if n >= 4 {
			binary.LittleEndian.PutUint32(dst, binary.LittleEndian.Uint32(src))
			binary.LittleEndian.PutUint32(dst[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
			return n
		}
		dst[0] = src[0]
		if n > 1 {
			dst[n-1] = src[n-1]
			if n == 3 {
				dst[1] = src[1]
			}
		}
		return n
	}
	if n <= 32 {
		*(*[16]byte)(dst) = *(*[16]byte)(src)
		*(*[16]byte)(dst[n-16:]) = *(*[16]byte)(src[n-16:])
		return n
	}
	return scanBlitLarge(dst, src)
}

func (d *CompactPrimaryScanDecoder) appendFastRow(
	dst []byte,
	meta *compactPrimaryScanShape,
	maxRow uint32,
	shape, row, ordinal int,
) ([]byte, bool) {
	if row < 0 || row >= int(d.leafRows) || ordinal < 0 || ordinal >= int(d.shapeRows[shape]) {
		return dst, false
	}
	start := len(dst)
	need := int(maxRow)
	if cap(dst)-start < need {
		grown := make([]byte, start, max(cap(dst)*2, start+need))
		copy(grown, dst[:start])
		dst = grown
	}
	out := dst[:start+need]
	pos := start
	holes := int(meta.holes)
	ops := d.holeOps[meta.first : int(meta.first)+holes]
	static := meta.static
	dateLimit := int32(compactDaysBeforeYear(10_000))
	frags := d.fragments[:]
	fragsLen := len(frags)
	outLen := len(out)
	dict := d.dictionary[:]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case scanHoleDictFrag16:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
					id = int(rawID)
				}
			}
			if id >= int(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + id
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			if fs+16 <= fragsLen && pos+16 <= outLen {
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fe - fs
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fe])
			}
		case scanHoleDictFrag32:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
					id = int(rawID)
				}
			}
			if id >= int(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + id
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			if fs+32 <= fragsLen && pos+32 <= outLen {
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fe - fs
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fe])
			}
		case scanHoleDictFrag:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
					id = int(rawID)
				}
			}
			if id >= int(op.dCount) {
				return out[:start], false
			}
			dictAt := int(op.dFirst) + id
			fs, fe := int(dict[dictAt]), int(dict[dictAt+1])
			fragLen := fe - fs
			if fragLen <= 128 && fs+fragLen <= fragsLen {
				pos += scanBlitLarge(out[pos:], frags[fs:fe])
			} else {
				pos += copy(out[pos:], frags[fs:fe])
			}
		case scanHoleRankAffine:
			value := op.base + op.step*int64(row)
			if value < 0 {
				return out[:start], false
			}
			if len(op.data) != 0 {
				pos += scanCopyFast(out[pos:], op.data)
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			digits := pos
			if op.pad != 0 && op.width == 8 && value < 100_000_000 {
				scanWriteFixedUint8(out[pos:], uint32(value))
				pos += 8
			} else if value < 1_000_000 {
				pos += scanWriteCanonicalUint6(out[pos:], uint64(value))
			} else {
				pos = len(strconv.AppendUint(out[:pos], uint64(value), 10))
			}
			if op.pad != 0 && op.width != 8 {
				width := int(op.width)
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
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanHoleFOR:
			var offset uint64
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
				} else {
					var ok bool
					offset, ok = scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
				}
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			pos += scanWriteCanonicalInt(out[pos:], op.base+int64(offset))
		case scanHoleDate:
			var offset uint64
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
				} else {
					var ok bool
					offset, ok = scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out[:start], false
					}
				}
			}
			pos += scanCopyFast(out[pos:], op.prefix)
			day := int32(op.base) + int32(offset)
			if day >= 0 && day < dateLimit {
				scanWriteCompactDate12(out[pos:], day)
				pos += 12
			} else {
				tmp := appendCompactDateArithmetic(out[:pos], day)
				if len(tmp) > len(out) {
					out = tmp
				}
				pos = len(tmp)
			}
		default:
			return out[:start], false
		}
	}
	tailStart := uint32(0)
	if holes != 0 {
		tailStart = meta.ends[holes-1]
	}
	pos += scanCopyFast(out[pos:], static[tailStart:meta.ends[holes]])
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

func (s *compactStreamSequentialState) appendDictionary(
	dst []byte,
	v *compactStreamView,
	row int,
	bounds []uint16,
) ([]byte, bool) {
	if v.kind != compactStreamDictionary || row < 0 || row >= v.count ||
		row != s.next || len(bounds) != v.dictCount+1 {
		return v.appendValue(dst, row)
	}
	width := int(v.width)
	// Dictionary geometry admits widths 0..16. The stream has already passed
	// the complete compact grammar, but keep this local gate so a malformed
	// direct view cannot overflow the reservoir or index beyond its data.
	if v.dictCount <= 0 || width > 16 {
		return dst, false
	}
	// Carry unused little-endian ID bits between sequential rows instead of
	// recomputing an absolute bit offset and crossing bytes from scratch. These
	// fields are otherwise unused by dictionary streams, so the scan decoder's
	// bounded footprint remains unchanged: value is the low-bit reservoir, bit
	// is its available-bit count, and cursor is the next source byte.
	reservoir := uint64(s.value)
	available := s.bit
	cursor := s.cursor
	for available < width {
		if cursor >= len(v.data) {
			return dst, false
		}
		reservoir |= uint64(v.data[cursor]) << uint(available)
		cursor++
		available += 8
	}
	id := 0
	if width != 0 {
		id = int(reservoir & (uint64(1)<<uint(width) - 1))
	}
	if id < 0 || id >= v.dictCount {
		return dst, false
	}
	start, end := int(bounds[id]), int(bounds[id+1])
	if end < start || end > len(v.dictData) {
		return dst, false
	}
	reservoir >>= uint(width)
	available -= width
	s.value = int64(reservoir)
	s.bit = available
	s.cursor = cursor
	s.next++
	return append(dst, v.dictData[start:end]...), true
}

func (s *compactStreamSequentialState) appendFrontKey(
	dst []byte,
	v *compactStreamView,
	row int,
	previous []byte,
) ([]byte, bool) {
	if v.kind != compactStreamFront || row < 0 || row >= v.count ||
		row != s.next {
		return v.appendValue(dst, row)
	}
	start := len(dst)
	if row%compactStreamRestart == 0 {
		block := row / compactStreamRestart
		if block*4+4 > len(v.data) {
			return dst, false
		}
		s.cursor = int(binary.LittleEndian.Uint32(v.data[block*4:]))
		length, n, ok := readCompactUvarint(v.data[s.cursor:])
		if !ok || length > uint64(len(v.data)) {
			return dst, false
		}
		s.cursor += n
		if int(length) > len(v.data)-s.cursor {
			return dst, false
		}
		dst = append(dst, v.data[s.cursor:s.cursor+int(length)]...)
		s.cursor += int(length)
	} else {
		if s.cursor >= len(v.data) {
			return dst, false
		}
		packed := v.data[s.cursor]
		s.cursor++
		prefix, suffix := int(packed>>4), int(packed&15)
		if packed == 0xff {
			p, n, ok := readCompactUvarint(v.data[s.cursor:])
			if !ok {
				return dst, false
			}
			s.cursor += n
			suf, n, ok := readCompactUvarint(v.data[s.cursor:])
			if !ok {
				return dst, false
			}
			s.cursor += n
			if p > uint64(^uint(0)>>1) || suf > uint64(^uint(0)>>1) {
				return dst, false
			}
			prefix, suffix = int(p), int(suf)
		}
		if prefix > len(previous) ||
			suffix > len(v.data)-s.cursor {
			return dst, false
		}
		dst = append(dst, previous[:prefix]...)
		dst = append(dst, v.data[s.cursor:s.cursor+suffix]...)
		s.cursor += suffix
	}
	s.previousLen = int32(len(dst) - start)
	s.next++
	return dst, true
}

func (s *compactStreamSequentialState) appendValue(
	dst []byte,
	v *compactStreamView,
	row int,
) ([]byte, bool) {
	if v.kind == compactStreamAlphabet {
		if row < 0 || row >= v.count || row != s.next {
			return v.appendValue(dst, row)
		}
		return s.appendAlphabet(dst, v, row)
	}
	prefix := 0
	switch v.kind {
	case compactStreamFOR:
		if row < 0 || row >= v.count || row != s.next {
			return v.appendValue(dst, row)
		}
		if len(v.data) < 8 {
			return dst, false
		}
		if v.width > 56 {
			return v.appendValue(dst, row)
		}
		width := int(v.width)
		data := v.data[8:]
		reservoir := uint64(s.value)
		available := s.bit
		cursor := s.cursor
		for available < width {
			if cursor >= len(data) {
				return dst, false
			}
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		offset := reservoir & (uint64(1)<<uint(width) - 1)
		reservoir >>= uint(width)
		available -= width
		s.value = int64(reservoir)
		s.bit = available
		s.cursor = cursor
		s.next++
		base := int64(binary.LittleEndian.Uint64(v.data))
		return AppendCanonicalInt(dst, base+int64(offset)), true
	case compactStreamDate:
		if row < 0 || row >= v.count || row != s.next {
			return v.appendValue(dst, row)
		}
		if len(v.data) < 4 {
			return dst, false
		}
		if v.width > 56 {
			return v.appendValue(dst, row)
		}
		width := int(v.width)
		data := v.data[4:]
		reservoir := uint64(s.value)
		available := s.bit
		cursor := s.cursor
		for available < width {
			if cursor >= len(data) {
				return dst, false
			}
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		offset := reservoir & (uint64(1)<<uint(width) - 1)
		reservoir >>= uint(width)
		available -= width
		s.value = int64(reservoir)
		s.bit = available
		s.cursor = cursor
		s.next++
		base := int32(binary.LittleEndian.Uint32(v.data))
		return appendCompactDate(dst, base+int32(offset)), true
	case compactStreamDelta:
	case compactStreamDeltaPack:
	case compactStreamPrefixInt:
		if len(v.data) < 2 {
			return v.appendValue(dst, row)
		}
		if v.data[0]&2 != 0 {
			if row < 0 || row >= v.count || len(v.data) != 18 {
				return v.appendValue(dst, row)
			}
			first := int64(binary.LittleEndian.Uint64(v.data[2:]))
			delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
			value := first + int64(row)*delta
			if value < 0 {
				return dst, false
			}
			prefixValue, ok1 := v.dictionaryEntry(0)
			suffixValue, ok2 := v.dictionaryEntry(1)
			if !ok1 || !ok2 {
				return dst, false
			}
			s.value = value
			s.next = row + 1
			dst = append(dst, prefixValue...)
			digits := len(dst)
			if v.data[0]&1 != 0 && v.data[1] == 8 && value < 100_000_000 {
				dst = appendFixedUint8(dst, uint32(value))
			} else if value < 1_000_000 {
				dst = appendCanonicalUint6(dst, uint64(value))
			} else {
				dst = strconv.AppendUint(dst, uint64(value), 10)
			}
			if v.data[0]&1 != 0 && v.data[1] != 8 {
				width := int(v.data[1])
				n := len(dst) - digits
				if n > width {
					return dst, false
				}
				if n < width {
					gap := width - n
					for range gap {
						dst = append(dst, 0)
					}
					copy(dst[digits+gap:], dst[digits:digits+n])
					for at := digits; at < digits+gap; at++ {
						dst[at] = '0'
					}
				}
			}
			return append(dst, suffixValue...), true
		}
		prefix = 2
	default:
		return v.appendValue(dst, row)
	}
	if row < 0 || row >= v.count || row != s.next {
		return v.appendValue(dst, row)
	}
	packedDelta := v.kind == compactStreamDeltaPack ||
		v.kind == compactStreamPrefixInt && v.data[0]&4 != 0
	if packedDelta {
		if row%compactStreamRestart == 0 {
			block := row / compactStreamRestart
			at := prefix + block*4
			if at < 0 || len(v.data)-at < 4 {
				return dst, false
			}
			s.cursor = int(binary.LittleEndian.Uint32(v.data[at:]))
			if s.cursor < 0 || len(v.data)-s.cursor < 9 {
				return dst, false
			}
			s.value = int64(binary.LittleEndian.Uint64(v.data[s.cursor:]))
			s.width = int(v.data[s.cursor+8])
			if s.width > 64 {
				return dst, false
			}
			s.cursor += 9
		} else {
			within := row%compactStreamRestart - 1
			if s.cursor < 0 || s.cursor > len(v.data) || s.width < 0 || s.width > 64 {
				return dst, false
			}
			if uint64(within)*uint64(s.width) > uint64(len(v.data)-s.cursor)*8 {
				return dst, false
			}
			u := compactReadBits(v.data[s.cursor:], within*s.width, s.width)
			s.value += int64(u>>1) ^ -int64(u&1)
		}
	} else if row%compactStreamRestart == 0 {
		block := row / compactStreamRestart
		at := prefix + block*4
		if len(v.data)-at < 4 {
			return dst, false
		}
		s.cursor = int(binary.LittleEndian.Uint32(v.data[at:]))
		if len(v.data)-s.cursor < 8 {
			return dst, false
		}
		s.value = int64(binary.LittleEndian.Uint64(v.data[s.cursor:]))
		s.cursor += 8
	} else {
		u, n, ok := readCompactUvarint(v.data[s.cursor:])
		if !ok {
			return dst, false
		}
		s.cursor += n
		s.value += int64(u>>1) ^ -int64(u&1)
	}
	s.next++
	if v.kind == compactStreamDelta || v.kind == compactStreamDeltaPack {
		return AppendCanonicalInt(dst, s.value), true
	}
	if s.value < 0 {
		return dst, false
	}
	prefixValue, _ := v.dictionaryEntry(0)
	suffixValue, _ := v.dictionaryEntry(1)
	dst = append(dst, prefixValue...)
	digits := len(dst)
	if s.value < 1_000_000 {
		dst = appendCanonicalUint6(dst, uint64(s.value))
	} else {
		dst = strconv.AppendUint(dst, uint64(s.value), 10)
	}
	if v.data[0]&1 != 0 {
		width := int(v.data[1])
		n := len(dst) - digits
		if n > width {
			return dst, false
		}
		if n < width {
			gap := width - n
			for range gap {
				dst = append(dst, 0)
			}
			copy(dst[digits+gap:], dst[digits:digits+n])
			for at := digits; at < digits+gap; at++ {
				dst[at] = '0'
			}
		}
	}
	return append(dst, suffixValue...), true
}

// appendRankAffine evaluates the admitted physical-rank arithmetic directly.
// Rank-affine streams are complete leaf domains, so the row is already the
// physical rank. Keeping this path pointer-based avoids copying the 104-byte
// stream view and renders the shared prefix/suffix without the generic
// random-rank decoder.
func (s *compactStreamSequentialState) appendRankAffine(
	dst []byte,
	v *compactStreamView,
	row int,
) ([]byte, bool) {
	if v.kind != compactStreamRankAffine || row < 0 || row >= v.count ||
		len(v.data) != 18 {
		return v.appendValue(dst, row)
	}
	base := int64(binary.LittleEndian.Uint64(v.data[2:]))
	step := int64(binary.LittleEndian.Uint64(v.data[10:]))
	value := base + step*int64(row)
	if value < 0 {
		return dst, false
	}
	// Physical ranks contain shape gaps, so this stream cannot use the
	// ordinal-style next-row synchronization. Retain the last rank only for
	// diagnostics; every admitted rank is independently arithmetic.
	prefixValue, prefixOK := v.dictionaryEntry(0)
	suffixValue, suffixOK := v.dictionaryEntry(1)
	if !prefixOK || !suffixOK {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, prefixValue...)
	digits := len(dst)
	width := 0
	if v.data[0]&1 != 0 {
		width = int(v.data[1])
	}
	if width == 8 && value < 100_000_000 {
		dst = appendFixedUint8(dst, uint32(value))
	} else if value < 1_000_000 {
		dst = appendCanonicalUint6(dst, uint64(value))
	} else {
		dst = strconv.AppendUint(dst, uint64(value), 10)
	}
	if width != 0 {
		n := len(dst) - digits
		if n > width {
			return dst[:start], false
		}
		if n < width {
			gap := width - n
			for range gap {
				dst = append(dst, 0)
			}
			copy(dst[digits+gap:], dst[digits:digits+n])
			for at := digits; at < digits+gap; at++ {
				dst[at] = '0'
			}
		}
	}
	s.value = value
	s.next = row + 1
	return append(dst, suffixValue...), true
}

// compactSpreadAlphabet5 expands eight packed five-bit codes into byte lanes.
// Mask before shifting: the source and destination groups overlap.
func compactSpreadAlphabet5(packed uint64) uint64 {
	x := packed&0xfffff | ((packed>>20)&0xfffff)<<32
	x = x&0x000003ff000003ff | (x&0x000ffc00000ffc00)<<6
	return x&0x001f001f001f001f | (x&0x03e003e003e003e0)<<3
}

// appendAlphabet renders an admitted alphabet at the state's current ordinal.
// Both callers check kind, row bounds, and synchronization before entering.
// Keeping this renderer independent of random-decode fallback avoids a recursive
// call graph that would force caller-owned scan state onto the heap.
func (s *compactStreamSequentialState) appendAlphabet(dst []byte, v *compactStreamView, row int) ([]byte, bool) {
	if row%compactStreamRestart == 0 {
		block := row / compactStreamRestart
		at := block * 4
		if at < 0 || len(v.data)-at < 4 {
			return dst, false
		}
		s.cursor = int(binary.LittleEndian.Uint32(v.data[at:]))
		if s.cursor < 0 || s.cursor > len(v.data) {
			return dst, false
		}
		base, n, ok := readCompactUvarint(v.data[s.cursor:])
		if !ok {
			return dst, false
		}
		s.value = int64(base)
		s.cursor += n
		if s.cursor >= len(v.data) {
			return dst, false
		}
		s.width = int(v.data[s.cursor])
		s.cursor++
		rows := min(compactStreamRestart, v.count-block*compactStreamRestart)
		lengthBytes := (rows*s.width + 7) / 8
		if lengthBytes > len(v.data)-s.cursor {
			return dst, false
		}
		s.lengthBit = s.cursor * 8
		s.bit = (s.cursor + lengthBytes) * 8
	}
	if s.alphabetEnd == 0 {
		if len(v.dictDir) < 2 {
			return dst, false
		}
		s.alphabetEnd = int(binary.LittleEndian.Uint16(v.dictDir))
		s.prefixEnd = s.alphabetEnd
		if v.dictCount == 3 {
			if len(v.dictDir) < 4 {
				return dst, false
			}
			s.prefixEnd = int(binary.LittleEndian.Uint16(v.dictDir[2:]))
		}
		if s.alphabetEnd <= 0 || s.alphabetEnd > len(v.dictData) ||
			s.prefixEnd < s.alphabetEnd || s.prefixEnd > len(v.dictData) {
			return dst, false
		}
		// Admission requires strictly increasing symbols. Equal endpoint span
		// and cardinality therefore prove every symbol is contiguous.
		if int(v.dictData[s.alphabetEnd-1])-int(v.dictData[0]) == s.alphabetEnd-1 {
			s.alphabetBase = uint16(v.dictData[0]) + 1
		}
	}
	if s.alphabetEnd <= 0 || s.alphabetEnd > len(v.dictData) ||
		s.prefixEnd < s.alphabetEnd || s.prefixEnd > len(v.dictData) {
		return dst, false
	}
	alphabet := v.dictData[:s.alphabetEnd]
	prefix := v.dictData[s.alphabetEnd:s.prefixEnd]
	suffix := v.dictData[s.prefixEnd:]
	length := uint64(s.value) + compactReadBits(v.data, s.lengthBit, s.width)
	s.lengthBit += s.width
	if length > CommonPrimaryLeafMaxExtentBytes {
		return dst, false
	}
	endBit := s.bit + int(length)*int(v.width)
	if endBit > len(v.data)*8 {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, prefix...)
	middle := len(dst)
	middleLen := int(length)
	// The decoder overwrites every middle byte, so a warm scan can extend
	// its retained buffer without paying to clear the same bytes first.
	if middleLen <= cap(dst)-len(dst) {
		dst = dst[:middle+middleLen]
	} else {
		grown := make([]byte, middle+middleLen, max(cap(dst)*2, middle+middleLen))
		copy(grown, dst[:middle])
		dst = grown
	}
	if v.width == 0 {
		for char := range middleLen {
			dst[middle+char] = alphabet[0]
		}
		s.next++
		return append(dst, suffix...), true
	}
	width := int(v.width)
	mask := uint64(1<<v.width) - 1
	char := 0
	bit := s.bit
	if middleLen >= 32 && s.alphabetBase != 0 {
		var ok bool
		char, ok = compactScanAlphabetSIMD(dst[middle:middle+middleLen], v.data, bit, width, len(alphabet), byte(s.alphabetBase-1))
		if !ok {
			return dst[:start], false
		}
		bit += char * width
	}
	// Eight symbols occupy at most 48 bits. One bounded load replaces
	// eight byte-reservoir refills; a scalar tail handles the page edge.
	for char+8 <= middleLen && bit/8+8 <= len(v.data) {
		packed := binary.LittleEndian.Uint64(v.data[bit/8:]) >> uint(bit&7)
		if width == 5 && s.alphabetBase != 0 {
			codes := compactSpreadAlphabet5(packed)
			if (codes+uint64(128-len(alphabet))*0x0101010101010101)&0x8080808080808080 != 0 {
				return dst[:start], false
			}
			binary.LittleEndian.PutUint64(dst[middle+char:], codes+uint64(s.alphabetBase-1)*0x0101010101010101)
			char += 8
			bit += 40
			continue
		}
		a := int(packed & mask)
		b := int(packed >> uint(width) & mask)
		c := int(packed >> uint(2*width) & mask)
		d := int(packed >> uint(3*width) & mask)
		e := int(packed >> uint(4*width) & mask)
		f := int(packed >> uint(5*width) & mask)
		g := int(packed >> uint(6*width) & mask)
		h := int(packed >> uint(7*width) & mask)
		if max(a, b, c, d, e, f, g, h) >= len(alphabet) {
			return dst[:start], false
		}
		out := dst[middle+char : middle+char+8]
		out[0], out[1], out[2], out[3] = alphabet[a], alphabet[b], alphabet[c], alphabet[d]
		out[4], out[5], out[6], out[7] = alphabet[e], alphabet[f], alphabet[g], alphabet[h]
		char += 8
		bit += 8 * width
	}
	byteAt := bit >> 3
	shift := bit & 7
	if char < middleLen && byteAt+8 <= len(v.data) {
		packed := binary.LittleEndian.Uint64(v.data[byteAt:]) >> uint(shift)
		tail := dst[middle+char : middle+middleLen]
		if width == 5 && s.alphabetBase != 0 {
			codes := compactSpreadAlphabet5(packed & (uint64(1)<<uint(len(tail)*5) - 1))
			if (codes+uint64(128-len(alphabet))*0x0101010101010101)&0x8080808080808080 != 0 {
				return dst[:start], false
			}
			var rendered [8]byte
			binary.LittleEndian.PutUint64(rendered[:], codes+uint64(s.alphabetBase-1)*0x0101010101010101)
			copy(tail, rendered[:len(tail)])
			s.bit = endBit
			s.next++
			return append(dst, suffix...), true
		}
		for i := range tail {
			code := int(packed & mask)
			if code >= len(alphabet) {
				return dst[:start], false
			}
			tail[i] = alphabet[code]
			packed >>= uint(width)
		}
		s.bit = endBit
		s.next++
		return append(dst, suffix...), true
	}
	var packed uint64
	available := 0
	if char < middleLen && shift != 0 {
		packed = uint64(v.data[byteAt]) >> shift
		available = 8 - shift
		byteAt++
	}
	for ; char < middleLen; char++ {
		for available < width {
			packed |= uint64(v.data[byteAt]) << available
			available += 8
			byteAt++
		}
		code := int(packed & mask)
		if code >= len(alphabet) {
			return dst[:start], false
		}
		dst[middle+char] = alphabet[code]
		packed >>= width
		available -= width
	}
	s.bit = endBit
	s.next++
	return append(dst, suffix...), true
}
