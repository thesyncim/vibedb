package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
)

// Compact scalar streams are the independently decodable columns inside the
// production VCS1 primary-stripe format. The codec is schema-free: the caller
// supplies exact canonical scalar spellings in row order, and the planner
// chooses the smallest reversible representation. Every sequential codec has
// bounded restart points so a point read never replays an unbounded stripe prefix.
const (
	compactStreamRestart = 64
	compactStreamHeader  = 12

	compactStreamDictionary uint8 = iota
	compactStreamFront
	compactStreamFOR
	compactStreamDelta
	compactStreamDate
	compactStreamPrefixInt
	compactStreamDeltaPack
	compactStreamAlphabet
	compactStreamRankAffine
	compactStreamStructural
	compactStreamDictFSST
	compactStreamCrossDelta
	compactStreamCrossFD
	compactStreamKindLimit
	compactDictionaryHashThreshold = 16
	compactDictionaryScanPreferred = 128
)

// UnifiedIntegerOrder names the four exact signed-integer predicates accepted
// by the storage-native ordered COUNT lane. It is intentionally shared with
// durable and kept separate from query's parser operators.
type UnifiedIntegerOrder uint8

const (
	UnifiedIntegerLess UnifiedIntegerOrder = iota
	UnifiedIntegerLessEqual
	UnifiedIntegerGreater
	UnifiedIntegerGreaterEqual
)

func validUnifiedIntegerOrder(op UnifiedIntegerOrder) bool {
	return op <= UnifiedIntegerGreaterEqual
}

// UnifiedIntegerInterval is the normalized form of two ordered integer
// comparisons. Lower is inclusive; Upper is exclusive when UpperUnbounded is
// false. An unbounded upper endpoint represents values through MaxInt64.
// Keeping the normalized form in the storage layer avoids doing endpoint
// arithmetic while a compact stream is being scanned.
type UnifiedIntegerInterval struct {
	Lower          int64
	Upper          int64
	UpperUnbounded bool
}

type compactStreamEncoding struct {
	kind  uint8
	width uint8
	count int
	data  []byte
	dict  [][]byte
	// stored is the encoding of another leaf that this one repeats.
	stored *compactStreamView
}

type compactAlphabetPlan struct {
	width      int
	prefix     int
	suffix     int
	totalBytes int
	encoded    int
}

// compactStreamScratch retains every candidate's backing storage while the
// planner chooses the smallest representation. A stripe emits the winner
// before reusing this workspace for the next column, so one fixed candidate
// set serves every stream without per-column allocation churn.
type compactStreamScratch struct {
	candidates       [8]compactStreamEncoding
	data             [8][]byte
	dict             [8][][]byte
	dictRowIDs       []uint32
	dictOrder        []uint32
	dictRemap        []uint32
	alphabet         [8][]byte
	integers         []int64
	dates            []int32
	parsed           []uint64
	dictionaryTable  []uint32
	dictionaryStamp  []uint32
	dictionaryEpoch  uint32
	dictionarySeed   uint64
	dictionaryReady  bool
	noStructural     bool
	skipFSST         bool
	skipHighCardDict bool
	fsstHintView     *CompactPrimaryStripeView
	fsstHintBody     []byte
	structuralBuf    []byte
	structuralRows   [][]byte
	structural       *StructuralScratch
	tableDict        *TableDict
	tableDictScratch *TableDictScratch
}

func (e compactStreamEncoding) encodedBytes() int {
	if e.stored != nil {
		return e.stored.encoded
	}
	n := compactStreamHeader + 2*len(e.dict) + len(e.data)
	for _, value := range e.dict {
		n += len(value)
	}
	return n
}

// appendBinary appends one self-delimiting stream. Dictionary ends are
// cumulative uint16 offsets into the spelling bytes.
func (e compactStreamEncoding) appendBinary(dst []byte) ([]byte, error) {
	if e.kind >= compactStreamKindLimit || e.count < 0 || len(e.dict) > int(^uint16(0)) {
		return dst, fmt.Errorf("%w: compact stream encoding", ErrInvalidWrite)
	}
	if len(e.data) > int(^uint16(0)) {
		return dst, ErrCommonPrimaryLeafFull
	}
	if e.stored != nil {
		return e.stored.appendBinary(dst), nil
	}
	start := len(dst)
	headerLen := compactStreamHeader + 2*len(e.dict)
	dst = slices.Grow(dst, headerLen+len(e.data))
	dst = dst[:start+headerLen]
	dst[start] = e.kind
	dst[start+1] = e.width
	binary.LittleEndian.PutUint16(dst[start+2:], uint16(len(e.dict)))
	binary.LittleEndian.PutUint32(dst[start+4:], uint32(e.count))
	dictionaryBytes := 0
	for id, value := range e.dict {
		dictionaryBytes += len(value)
		if dictionaryBytes > int(^uint16(0)) {
			return dst[:start], ErrCommonPrimaryLeafFull
		}
		binary.LittleEndian.PutUint16(
			dst[start+compactStreamHeader+id*2:], uint16(dictionaryBytes),
		)
	}
	binary.LittleEndian.PutUint16(dst[start+8:], uint16(dictionaryBytes))
	binary.LittleEndian.PutUint16(dst[start+10:], uint16(len(e.data)))
	for _, value := range e.dict {
		dst = append(dst, value...)
	}
	dst = append(dst, e.data...)
	return dst, nil
}

// encoding returns the encoding of the same stream in another leaf.
func (v *compactStreamView) encoding() compactStreamEncoding {
	return compactStreamEncoding{kind: v.kind, width: v.width, count: v.count, data: v.data, stored: v}
}

// appendBinary appends the stream as it is stored.
func (v *compactStreamView) appendBinary(dst []byte) []byte {
	var header [compactStreamHeader]byte
	header[0], header[1] = v.kind, v.width
	binary.LittleEndian.PutUint16(header[2:], uint16(v.dictCount))
	binary.LittleEndian.PutUint32(header[4:], uint32(v.count))
	binary.LittleEndian.PutUint16(header[8:], uint16(len(v.dictData)))
	binary.LittleEndian.PutUint16(header[10:], uint16(len(v.data)))
	dst = slices.Grow(dst, len(header)+len(v.dictDir)+len(v.dictData)+len(v.data))
	dst = append(dst, header[:]...)
	dst = append(dst, v.dictDir...)
	dst = append(dst, v.dictData...)
	return append(dst, v.data...)
}

func encodeCompactScalarStream(values [][]byte) compactStreamEncoding {
	var scratch compactStreamScratch
	return scratch.encode(values)
}

func (s *compactStreamScratch) encode(values [][]byte) compactStreamEncoding {
	return s.encodeShape(values, nil, 0)
}

func (s *compactStreamScratch) encodeKeys(values [][]byte) compactStreamEncoding {
	prev := s.noStructural
	s.noStructural = true
	enc := s.encodeShape(values, nil, 0)
	s.noStructural = prev
	return enc
}

func (s *compactStreamScratch) encodeShape(values [][]byte, ranks []uint16, leafRows int) compactStreamEncoding {
	return s.encodeShapeWithRankContext(values, ranks, leafRows, nil, nil)
}

func (s *compactStreamScratch) encodeShapeWithRankContext(
	values [][]byte,
	ranks []uint16,
	leafRows int,
	rankContext *compactRankContext,
	rankView *CompactPrimaryStripeView,
) compactStreamEncoding {
	if len(values) == 0 {
		return compactStreamEncoding{kind: compactStreamDictionary}
	}
	// One short spelling needs only a two-byte dictionary end and the
	// spelling itself. No IDs are stored. FOR needs eight bytes, dates
	// require 12-byte input, and front, alphabet and delta cost more.
	// The existing tie rule favors the dictionary.
	if len(values[0]) <= 6 && constantStream(values) {
		// The caller emits this encoding before reusing the input.
		return compactStreamEncoding{kind: compactStreamDictionary, count: len(values), dict: values[:1:1]}
	}
	frontBytes := measureCompactFront(values)
	var dictionaryBytes int
	if s.skipHighCardDict && len(values) > 128 && highCardinalitySample(values, 64, 48) {
		dictionaryBytes = int(^uint(0) >> 2)
		s.dict[0] = s.dict[0][:0]
	} else {
		// Dictionary can only win (or trigger preferDictionaryScan) when its
		// exact encoded size is <= frontBytes + frontBytes/4.
		dictLimit := frontBytes + frontBytes/4
		dictionaryBytes = s.measureDictionaryWithLimit(values, dictLimit)
	}
	n := 3
	alphabetLimit := min(
		dictionaryBytes,
		frontBytes,
	)
	// The alphabet plan's row geometry still depends on every value in order,
	// but its symbol set only depends on the distinct spellings. Reuse the
	// dictionary census already built above when duplicates are present, while
	// keeping the original slice as the common all-unique case.
	alphabetSpellings := values
	if len(s.dict[0]) > 0 && len(s.dict[0]) < len(values) {
		alphabetSpellings = s.dict[0]
	}
	alphabet, hasAlphabet := s.measureAlphabetWithSpellings(
		2, values, alphabetSpellings, alphabetLimit,
	)
	// Reserve the last backing slot for the prefix candidate so constructing
	// the ordinary numeric alternatives below cannot overwrite its bytes.
	numeric, hasPrefix := s.encodePrefixIntShapeWithRankContext(
		7, values, ranks, leafRows, rankContext, rankView,
	)
	rankNumber := hasPrefix && numeric.kind == compactStreamRankAffine &&
		numeric.data[0] == 2 && len(numeric.dict[0]) == 0 && len(numeric.dict[1]) == 0
	allIntegers := !rankNumber && len(values[0]) > 0 && (values[0][0] == '-' || values[0][0] >= '0' && values[0][0] <= '9')
	if allIntegers {
		s.integers = slices.Grow(s.integers[:0], len(values))[:len(values)]
		for i := range values {
			s.integers[i], allIntegers = CanonicalIntValue(values[i])
			if !allIntegers {
				break
			}
		}
	}
	// A bare rank descriptor is exactly 34 bytes and proves at least 64
	// distinct integers. FOR and varint delta need at least 68/87 bytes.
	// Packed delta needs at least 41 bytes: its only smaller 64-row case,
	// constant -1 deltas, already selected the local-affine prefix form.
	// Dictionary/front/alphabet choices and their tie policy still compete.
	if allIntegers {
		s.candidates[n] = s.encodeFOR(n, s.integers)
		n++
		s.candidates[n] = s.encodeDelta(n, s.integers)
		n++
		s.candidates[n] = s.encodeDeltaPack(n, s.integers)
		n++
	}
	allDates := !rankNumber && len(values[0]) == 12 && values[0][0] == '"'
	if allDates {
		s.dates = slices.Grow(s.dates[:0], len(values))[:len(values)]
		for i := range values {
			s.dates[i], allDates = compactDateOrdinal(values[i])
			if !allDates {
				break
			}
		}
	}
	if allDates {
		s.candidates[n] = s.encodeDate(n, s.dates)
		n++
	}
	if hasPrefix {
		s.candidates[n] = numeric
		n++
	}
	bestBytes := frontBytes
	bestSlot := -1
	if hasAlphabet && alphabet.encoded < bestBytes {
		bestBytes = alphabet.encoded
		bestSlot = 2
	}
	for slot := 3; slot < n; slot++ {
		candidate := s.candidates[slot]
		if candidate.encodedBytes() < bestBytes {
			bestBytes = candidate.encodedBytes()
			bestSlot = slot
		}
	}
	// Dictionary was historically the first candidate, so an exact-size tie
	// must still select it. Defer its sort and row-ID stream until that work can
	// affect the result; high-cardinality columns normally choose alphabet or
	// front coding and otherwise paid for a discarded O(rows log rows) build.
	// A small dictionary scans packed IDs much faster than spelling-oriented
	// codecs. Keep it when its exact size is within 25% of the byte minimum;
	// this is a representation choice, not a posting index or row-skipping path.
	preferDictionaryScan := len(s.dict[0]) > 0 && len(s.dict[0]) <= compactDictionaryScanPreferred &&
		dictionaryBytes <= bestBytes+bestBytes/4
	if !s.noStructural && len(values) >= 4 && !allDates &&
		!(len(s.dict[0]) > 0 && len(s.dict[0]) <= compactDictionaryHashThreshold && preferDictionaryScan) {
		structuralLimit := min(bestBytes, dictionaryBytes)
		if len(values[0]) >= 2 && values[0][0] == '"' && values[0][len(values[0])-1] == '"' {
			if st, ok := s.tryEncodeStructuralOrDictFSST(values, structuralLimit); ok {
				return st
			}
		} else if len(values[0]) >= vrt1TupleHeaderBytes &&
			values[0][0] == 'V' && values[0][1] == 'R' && values[0][2] == 'T' && values[0][3] == '1' {
			if st, ok := s.tryEncodeStructuralVRT1(values, structuralLimit); ok {
				return st
			}
		} else if !allIntegers && len(values[0]) > 0 &&
			(values[0][0] == '-' || values[0][0] >= '0' && values[0][0] <= '9') {
			if st, ok := s.tryEncodeStructuralALP(values, structuralLimit); ok {
				return st
			}
		}
	}
	if len(s.dict[0]) > 0 && (dictionaryBytes <= bestBytes || preferDictionaryScan) {
		return s.finishDictionary(values)
	}
	if bestSlot < 0 {
		// The sizing pass already knows the exact serialized length. Grow
		// once, before emitting the restart directory and suffix stream.
		s.data[1] = slices.Grow(s.data[1][:0], frontBytes-compactStreamHeader)
		return s.encodeFront(1, values)
	}
	if bestSlot == 2 {
		return s.finishAlphabet(2, values, alphabet)
	}
	return s.candidates[bestSlot]
}

// tryEncodeStructuralOrDictFSST checks specialized binary string encoders
// (Timestamp, UUID, IP) first, then prefers a shared TableDict VFD1 FSST
// column (zero per-leaf training, 10 B header) before falling back to local
// per-leaf FSST training.
func (s *compactStreamScratch) tryEncodeStructuralOrDictFSST(values [][]byte, limit int) (compactStreamEncoding, bool) {
	if s.tableDict == nil || s.tableDict.FSSTCount() == 0 {
		return s.tryEncodeStructural(values, limit)
	}
	maxPayload := min(limit-compactStreamHeader, int(^uint16(0))+1)
	if maxPayload <= structuralHdrLen {
		return compactStreamEncoding{}, false
	}
	s.structuralRows = slices.Grow(s.structuralRows[:0], len(values))[:len(values)]
	rows := s.structuralRows
	for i, v := range values {
		if len(v) < 2 || v[0] != '"' || v[len(v)-1] != '"' {
			return compactStreamEncoding{}, false
		}
		rows[i] = v[1 : len(v)-1]
	}
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	bestLen := maxPayload
	bestKind := StructuralRaw
	dst := s.structuralBuf[:0]
	if enc, ok := tryEncodeTimestamps(s.structural.candBuf[:0], rows, s.structural); ok {
		s.structural.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:0], enc...)
			bestLen = len(enc)
			bestKind = StructuralTimestamp
		}
	}
	if enc, ok := tryEncodeUUIDs(s.structural.candBuf[:0], rows, s.structural); ok {
		s.structural.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:0], enc...)
			bestLen = len(enc)
			bestKind = StructuralUUID
		}
	}
	if enc, ok := tryEncodeIPs(s.structural.candBuf[:0], rows, s.structural); ok {
		s.structural.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:0], enc...)
			bestLen = len(enc)
			bestKind = StructuralIP
		}
	}
	if bestKind != StructuralRaw {
		s.structuralBuf = dst
		if len(dst) > int(^uint16(0)) {
			return compactStreamEncoding{}, false
		}
		return compactStreamEncoding{
			kind:  compactStreamStructural,
			count: len(values),
			data:  dst,
		}, true
	}
	var dictID uint16
	var dictOK bool
	s.structural.candBuf, dictID, dictOK = s.tableDict.PickFSSTID(rows, s.structural.candBuf[:0])
	if dictOK {
		if s.tableDictScratch == nil {
			s.tableDictScratch = new(TableDictScratch)
		}
		enc, err := s.tableDict.EncodeFSSTColumnInto(s.structuralBuf[:0], dictID, rows, s.tableDictScratch)
		s.structuralBuf = enc
		if err == nil && len(enc) < maxPayload && len(enc) <= int(^uint16(0)) {
			return compactStreamEncoding{
				kind:  compactStreamDictFSST,
				count: len(values),
				data:  enc,
			}, true
		}
	}
	if s.skipFSST {
		return compactStreamEncoding{}, false
	}
	if len(s.fsstHintBody) > 0 {
		s.structural.fsst.hintBody = s.fsstHintBody
	}
	enc, ok := tryEncodeFSSTBounded(s.structuralBuf[:0], rows, maxPayload, &s.structural.fsst)
	s.structural.fsst.hintBody = nil
	s.structuralBuf = enc
	if ok && len(enc) < maxPayload && len(enc) <= int(^uint16(0)) {
		return compactStreamEncoding{
			kind:  compactStreamStructural,
			count: len(values),
			data:  enc,
		}, true
	}
	return compactStreamEncoding{}, false
}

// tryEncodeStructural compresses JSON-quoted string columns using Timestamp,
// UUID, IP, or FSST encoding only when the complete stream is strictly smaller
// than limit bytes. Inner string bytes are kept verbatim (no unescape/re-escape)
// for exact byte-for-byte round-trip fidelity.
func (s *compactStreamScratch) tryEncodeStructural(values [][]byte, limit int) (compactStreamEncoding, bool) {
	maxPayload := min(limit-compactStreamHeader, int(^uint16(0))+1)
	if maxPayload <= structuralHdrLen {
		return compactStreamEncoding{}, false
	}
	s.structuralRows = slices.Grow(s.structuralRows[:0], len(values))[:len(values)]
	rows := s.structuralRows
	for i, v := range values {
		if len(v) < 2 || v[0] != '"' || v[len(v)-1] != '"' {
			return compactStreamEncoding{}, false
		}
		rows[i] = v[1 : len(v)-1]
	}
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	bestLen := maxPayload
	bestKind := StructuralRaw
	dst := s.structuralBuf[:0]
	if enc, ok := tryEncodeTimestamps(s.structural.candBuf[:0], rows, s.structural); ok {
		s.structural.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:0], enc...)
			bestLen = len(enc)
			bestKind = StructuralTimestamp
		}
	}
	if enc, ok := tryEncodeUUIDs(s.structural.candBuf[:0], rows, s.structural); ok {
		s.structural.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:0], enc...)
			bestLen = len(enc)
			bestKind = StructuralUUID
		}
	}
	if enc, ok := tryEncodeIPs(s.structural.candBuf[:0], rows, s.structural); ok {
		s.structural.candBuf = enc
		if len(enc) < bestLen {
			dst = append(dst[:0], enc...)
			bestLen = len(enc)
			bestKind = StructuralIP
		}
	}
	if bestKind == StructuralRaw && !s.skipFSST {
		if len(s.fsstHintBody) > 0 {
			s.structural.fsst.hintBody = s.fsstHintBody
		}
		// dst is empty when no earlier structural codec matched, so encode
		// directly into structuralBuf without a second buffer or copy.
		enc, ok := tryEncodeFSSTBounded(dst[:0], rows, bestLen, &s.structural.fsst)
		s.structural.fsst.hintBody = nil
		dst = enc
		if ok && len(enc) < bestLen {
			bestKind = StructuralFSST
		}
	}
	s.structuralBuf = dst
	if bestKind == StructuralRaw || len(dst) > int(^uint16(0)) {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: len(values),
		data:  dst,
	}, true
}

// tryEncodeStructuralALP compresses unquoted exact JSON decimal columns using
// ALP1 (dominant scale + FOR / FOR-delta mantissas + exact raw exceptions) only
// when the complete stream is strictly smaller than limit bytes.
func (s *compactStreamScratch) tryEncodeStructuralALP(values [][]byte, limit int) (compactStreamEncoding, bool) {
	maxPayload := min(limit-compactStreamHeader, int(^uint16(0))+1)
	if maxPayload <= structuralHdrLen+alpHdrLen {
		return compactStreamEncoding{}, false
	}
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	enc, ok := tryEncodeALP(s.structuralBuf[:0], values, &s.structural.alp)
	s.structuralBuf = enc
	if !ok || len(enc) >= maxPayload || len(enc) > int(^uint16(0)) {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: len(values),
		data:  enc,
	}, true
}

func constantStream(values [][]byte) bool {
	for _, v := range values[1:] {
		if !bytes.Equal(v, values[0]) {
			return false
		}
	}
	return true
}

// highCardinalitySample checks the first sample values and returns true when
// more than threshold distinct values are observed, allowing bulk encoders to
// skip full open-addressed dictionary hashing on high-cardinality columns.
func highCardinalitySample(values [][]byte, sample, threshold int) bool {
	if sample > len(values) {
		sample = len(values)
	}
	var seen [64][]byte
	distinct := 0
	for i := range sample {
		v := values[i]
		dup := false
		for j := range distinct {
			if len(seen[j]) == len(v) && bytes.Equal(seen[j], v) {
				dup = true
				break
			}
		}
		if !dup {
			if distinct >= threshold {
				return true
			}
			if distinct < len(seen) {
				seen[distinct] = v
			}
			distinct++
		}
	}
	return distinct > threshold
}
