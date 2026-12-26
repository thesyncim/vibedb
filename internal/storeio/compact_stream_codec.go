package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/jsoncmp"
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

func (s *compactStreamScratch) measureDictionary(values [][]byte) int {
	return s.measureDictionaryWithLimit(values, int(^uint(0)>>2))
}

func (s *compactStreamScratch) measureDictionaryWithLimit(values [][]byte, limit int) int {
	// Keep the linear census small even for a long, low-cardinality
	// column. Reserve space for every row only when hashing starts.
	dictionary := slices.Grow(s.dict[0][:0], min(len(values), compactDictionaryHashThreshold))
	s.dict[0] = dictionary
	rowIDs := slices.Grow(s.dictRowIDs[:0], len(values))[:len(values)]
	s.dictRowIDs = rowIDs
	dictionaryBytes := 0
	hashed := false
	nValues := len(values)
	for row, value := range values {
		if hashed {
			id, found := s.dictionaryFindOrInsert(value, uint32(len(dictionary)))
			rowIDs[row] = id
			if found {
				continue
			}
			dictionary = append(dictionary, value)
			s.dict[0] = dictionary
			dictionaryBytes += len(value)
			nDict := len(dictionary)
			if nDict > compactDictionaryHashThreshold &&
				compactStreamHeader+2*nDict+dictionaryBytes+(nValues*bits.Len(uint(nDict-1))+7)/8 > limit {
				s.dict[0] = s.dict[0][:0]
				return int(^uint(0) >> 2)
			}
			continue
		}
		found := false
		for id, existing := range dictionary {
			if len(existing) == len(value) && bytes.Equal(existing, value) {
				rowIDs[row] = uint32(id)
				found = true
				break
			}
		}
		if found {
			continue
		}
		id := uint32(len(dictionary))
		dictionary = append(dictionary, value)
		s.dict[0] = dictionary
		rowIDs[row] = id
		dictionaryBytes += len(value)
		if len(dictionary) == compactDictionaryHashThreshold {
			if compactStreamHeader+2*len(dictionary)+dictionaryBytes+(nValues*bits.Len(uint(len(dictionary)-1))+7)/8 > limit {
				s.dict[0] = s.dict[0][:0]
				return int(^uint(0) >> 2)
			}
			dictionary = slices.Grow(dictionary, len(values)-len(dictionary))
			s.dict[0] = dictionary
			s.resetDictionaryTable(len(values))
			for existingID, existing := range dictionary {
				s.dictionaryInsert(existing, uint32(existingID))
			}
			hashed = true
		}
	}
	width := bits.Len(uint(max(0, len(dictionary)-1)))
	return compactStreamHeader + 2*len(dictionary) + dictionaryBytes +
		(len(values)*width+7)/8
}

// Keep one source row per spelling. Sorting row numbers lets us rebuild
// the dictionary directly from the input without a second array of pointers.
func (s *compactStreamScratch) sortDictionary(values [][]byte, rowIDs []uint32) []uint32 {
	dictionary := s.dict[0]
	order := slices.Grow(s.dictOrder[:0], len(dictionary))
	for row, id := range rowIDs {
		// The census assigns IDs in order of first occurrence.
		if int(id) == len(order) {
			order = append(order, uint32(row))
			if len(order) == len(dictionary) {
				break
			}
		}
	}
	slices.SortFunc(order, func(a, b uint32) int { return bytes.Compare(values[a], values[b]) })
	remap := slices.Grow(s.dictRemap[:0], len(dictionary))[:len(dictionary)]
	for newID, row := range order {
		dictionary[newID] = values[row]
		remap[rowIDs[row]] = uint32(newID)
	}
	s.dictOrder, s.dictRemap = order, remap
	return remap
}

func (s *compactStreamScratch) finishDictionary(values [][]byte) compactStreamEncoding {
	dictionary := s.dict[0]
	nDict := len(dictionary)
	width := bits.Len(uint(max(0, nDict-1)))
	dataBytes := (len(values)*width + 7) / 8
	data := slices.Grow(s.data[0][:0], dataBytes)[:dataBytes]
	if nDict <= 1 {
		clear(data)
		s.data[0] = data
		return compactStreamEncoding{
			kind: compactStreamDictionary, width: uint8(width), count: len(values),
			data: data, dict: dictionary,
		}
	}
	rowIDs := s.dictRowIDs[:len(values)]
	remap := s.sortDictionary(values, rowIDs)
	var reservoir uint64
	bufferedBits, packedAt := 0, 0
	for _, oldID := range rowIDs {
		reservoir |= uint64(remap[oldID]) << uint(bufferedBits)
		bufferedBits += width
		if bufferedBits >= 56 && packedAt+8 <= len(data) {
			binary.LittleEndian.PutUint64(data[packedAt:], reservoir)
			flushBytes := bufferedBits >> 3
			packedAt += flushBytes
			reservoir >>= uint(flushBytes << 3)
			bufferedBits &= 7
		} else {
			for bufferedBits >= 8 {
				data[packedAt] = byte(reservoir)
				packedAt++
				reservoir >>= 8
				bufferedBits -= 8
			}
		}
	}
	for bufferedBits >= 8 {
		data[packedAt] = byte(reservoir)
		packedAt++
		reservoir >>= 8
		bufferedBits -= 8
	}
	if bufferedBits != 0 {
		data[packedAt] = byte(reservoir)
		packedAt++
	}
	if packedAt != dataBytes {
		panic("compact dictionary bit-pack sizing drift")
	}
	s.data[0] = data
	return compactStreamEncoding{
		kind: compactStreamDictionary, width: uint8(width), count: len(values),
		data: data, dict: dictionary,
	}
}

func (s *compactStreamScratch) resetDictionaryTable(entries int) {
	size := 2
	for size < entries*2 {
		size <<= 1
	}
	if len(s.dictionaryTable) < size {
		s.dictionaryTable = make([]uint32, size)
		s.dictionaryStamp = make([]uint32, size)
		s.dictionaryEpoch = 1
	} else {
		s.dictionaryEpoch++
		if s.dictionaryEpoch == 0 {
			clear(s.dictionaryStamp)
			s.dictionaryEpoch = 1
		}
	}
	if !s.dictionaryReady {
		var h maphash.Hash
		h.SetSeed(maphash.MakeSeed())
		s.dictionarySeed = h.Sum64() ^ 0x9e3779b97f4a7c15
		s.dictionaryReady = true
	}
}

func compactDictHash(seed uint64, b []byte) uint64 {
	n := len(b)
	h := seed ^ uint64(n)*0x9e3779b97f4a7c15
	if n <= 8 {
		h ^= loadUpTo8(b)
	} else if n <= 16 {
		h ^= binary.LittleEndian.Uint64(b) * 0xbf58476d1ce4e5b9
		h ^= binary.LittleEndian.Uint64(b[n-8:]) * 0x94d049bb133111eb
	} else {
		i := 0
		for i+8 <= n {
			h = (h ^ binary.LittleEndian.Uint64(b[i:])) * 0x9e3779b97f4a7c15
			h ^= h >> 32
			i += 8
		}
		h ^= binary.LittleEndian.Uint64(b[n-8:])
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h ^ (h >> 31)
}

func (s *compactStreamScratch) dictionaryFindOrInsert(value []byte, nextID uint32) (uint32, bool) {
	mask := uint64(len(s.dictionaryTable) - 1)
	at := compactDictHash(s.dictionarySeed, value) & mask
	for s.dictionaryStamp[at] == s.dictionaryEpoch {
		id := s.dictionaryTable[at]
		existing := s.dict[0][id]
		if len(existing) == len(value) && bytes.Equal(existing, value) {
			return id, true
		}
		at = (at + 1) & mask
	}
	s.dictionaryTable[at] = nextID
	s.dictionaryStamp[at] = s.dictionaryEpoch
	return nextID, false
}

func (s *compactStreamScratch) dictionaryInsert(value []byte, id uint32) {
	mask := uint64(len(s.dictionaryTable) - 1)
	at := compactDictHash(s.dictionarySeed, value) & mask
	for s.dictionaryStamp[at] == s.dictionaryEpoch {
		at = (at + 1) & mask
	}
	s.dictionaryTable[at] = id
	s.dictionaryStamp[at] = s.dictionaryEpoch
}

func (s *compactStreamScratch) encodeFront(slot int, values [][]byte) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := slices.Grow(s.data[slot][:0], 4*restarts)[:4*restarts]
	clear(data)
	var previous []byte
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			data = appendCompactUvarint(data, uint64(len(value)))
			data = append(data, value...)
		} else {
			prefix := compactCommonPrefix(previous, value)
			suffix := len(value) - prefix
			if prefix < 15 && suffix < 15 {
				data = append(data, byte(prefix<<4|suffix))
			} else {
				data = append(data, 0xff)
				data = appendCompactUvarint(data, uint64(prefix))
				data = appendCompactUvarint(data, uint64(suffix))
			}
			data = append(data, value[prefix:]...)
		}
		previous = value
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{kind: compactStreamFront, count: len(values), data: data}
}

func measureCompactFront(values [][]byte) int {
	dataBytes := 4 * ((len(values) + compactStreamRestart - 1) / compactStreamRestart)
	var previous []byte
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			dataBytes += compactUvarintLen(uint64(len(value))) + len(value)
		} else {
			prefix := compactCommonPrefix(previous, value)
			suffix := len(value) - prefix
			dataBytes += 1 + suffix
			if prefix >= 15 || suffix >= 15 {
				dataBytes += compactUvarintLen(uint64(prefix)) +
					compactUvarintLen(uint64(suffix))
			}
		}
		previous = value
	}
	return compactStreamHeader + dataBytes
}

func compactUvarintLen(value uint64) int {
	n := 1
	for value >= 0x80 {
		value >>= 7
		n++
	}
	return n
}

func (s *compactStreamScratch) encodeAlphabet(
	slot int,
	values [][]byte,
	limit int,
) (compactStreamEncoding, bool) {
	plan, ok := s.measureAlphabet(slot, values, limit)
	if !ok {
		return compactStreamEncoding{}, false
	}
	return s.finishAlphabet(slot, values, plan), true
}

func (s *compactStreamScratch) measureAlphabet(
	slot int,
	values [][]byte,
	limit int,
) (compactAlphabetPlan, bool) {
	return s.measureAlphabetWithSpellings(slot, values, values, limit)
}

// measureAlphabetWithSpellings measures ordered row geometry from values and
// the byte alphabet from spellings. spellings must be a complete set of exact
// representatives drawn from values; the planner passes its already-built
// dictionary census here so repeated spellings do not need to be scanned again.
func (s *compactStreamScratch) measureAlphabetWithSpellings(
	slot int,
	values [][]byte,
	spellings [][]byte,
	limit int,
) (compactAlphabetPlan, bool) {
	if len(values) >= 2 && len(spellings) <= 1 {
		return compactAlphabetPlan{}, false
	}
	blocks := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	prefix, suffix := 0, 0
	if len(values) >= 2 {
		prefix, suffix = compactSharedAffixes(spellings)
	}
	var present [256]bool
	count := 0
	for _, value := range spellings {
		middle := value[prefix : len(value)-suffix]
		for _, b := range middle {
			if !present[b] {
				present[b] = true
				count++
				if count > 64 {
					return compactAlphabetPlan{}, false
				}
			}
		}
	}
	if count == 0 {
		return compactAlphabetPlan{}, false
	}
	width := bits.Len(uint(count - 1))
	totalBytes := 4 * blocks
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		lo, hi, characters := 0, 0, 0
		for row, value := range values[first:last] {
			middle := len(value) - prefix - suffix
			if row == 0 {
				lo, hi = middle, middle
			} else {
				lo, hi = min(lo, middle), max(hi, middle)
			}
			characters += middle
		}
		lengthWidth := bits.Len(uint(hi - lo))
		totalBytes += compactUvarintLen(uint64(lo)) + 1 +
			((last-first)*lengthWidth+7)/8
		totalBytes += (characters*width + 7) / 8
	}
	dictionaryEntries, affixBytes := 1, 0
	if prefix != 0 || suffix != 0 {
		dictionaryEntries = 3
		affixBytes = prefix + suffix
	}
	encodedBytes := compactStreamHeader + 2*dictionaryEntries + count +
		affixBytes + totalBytes
	if limit > 0 && encodedBytes >= limit {
		return compactAlphabetPlan{}, false
	}
	alphabet := slices.Grow(s.alphabet[slot][:0], count)[:0]
	for b := range present {
		if present[b] {
			alphabet = append(alphabet, byte(b))
		}
	}
	s.alphabet[slot] = alphabet
	return compactAlphabetPlan{
		width: width, prefix: prefix, suffix: suffix,
		totalBytes: totalBytes, encoded: encodedBytes,
	}, true
}

func compactSharedAffixes(values [][]byte) (prefix, suffix int) {
	if len(values) < 2 {
		return 0, 0
	}
	first := values[0]
	prefix = len(first)
	for _, value := range values[1:] {
		if prefix == 0 {
			break
		}
		limit := min(prefix, len(value))
		prefix = compactCommonPrefix(first[:limit], value[:limit])
	}
	suffix = len(first) - prefix
	for _, value := range values[1:] {
		if suffix == 0 {
			break
		}
		limit := min(suffix, len(value)-prefix)
		shared := 0
		for shared < limit &&
			first[len(first)-1-shared] == value[len(value)-1-shared] {
			shared++
		}
		suffix = shared
	}
	return prefix, suffix
}

func (s *compactStreamScratch) finishAlphabet(
	slot int,
	values [][]byte,
	plan compactAlphabetPlan,
) compactStreamEncoding {
	alphabet := s.alphabet[slot]
	var code [256]uint8
	for id, b := range alphabet {
		code[b] = uint8(id)
	}
	blocks := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	width, totalBytes := plan.width, plan.totalBytes
	data := slices.Grow(s.data[slot][:0], totalBytes)[:4*blocks]
	clear(data)
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		block := first / compactStreamRestart
		binary.LittleEndian.PutUint32(data[block*4:], uint32(len(data)))
		lo, hi, characters := 0, 0, 0
		for row, value := range values[first:last] {
			middle := len(value) - plan.prefix - plan.suffix
			if row == 0 {
				lo, hi = middle, middle
			} else {
				lo, hi = min(lo, middle), max(hi, middle)
			}
			characters += middle
		}
		lengthWidth := bits.Len(uint(hi - lo))
		data = appendCompactUvarint(data, uint64(lo))
		data = append(data, byte(lengthWidth))
		lengthBytes := ((last-first)*lengthWidth + 7) / 8
		lengthStart := len(data)
		data = data[:lengthStart+lengthBytes]
		clear(data[lengthStart:])
		for row, value := range values[first:last] {
			middle := len(value) - plan.prefix - plan.suffix
			compactPutBits(
				data[lengthStart:], row*lengthWidth, lengthWidth,
				uint64(middle-lo),
			)
		}
		start := len(data)
		packedBytes := (characters*width + 7) / 8
		data = data[:start+packedBytes]
		if width != 0 {
			// The reservoir is LSB-first and spans adjacent rows. Localizing it
			// here resets packing only at the restart boundary above.
			dst := data[start : start+packedBytes]
			var reservoir uint64
			bufferedBits, packedAt := 0, 0
			if width == 6 {
				for _, value := range values[first:last] {
					middle := value[plan.prefix : len(value)-plan.suffix]
					i := 0
					for i+8 <= len(middle) && packedAt+8 <= len(dst) {
						if bufferedBits >= 16 {
							binary.LittleEndian.PutUint64(dst[packedAt:], reservoir)
							flushBytes := bufferedBits >> 3
							packedAt += flushBytes
							reservoir >>= uint(flushBytes << 3)
							bufferedBits &= 7
							if packedAt+8 > len(dst) {
								break
							}
						}
						chunk := uint64(code[middle[i]]) |
							uint64(code[middle[i+1]])<<6 |
							uint64(code[middle[i+2]])<<12 |
							uint64(code[middle[i+3]])<<18 |
							uint64(code[middle[i+4]])<<24 |
							uint64(code[middle[i+5]])<<30 |
							uint64(code[middle[i+6]])<<36 |
							uint64(code[middle[i+7]])<<42
						reservoir |= chunk << uint(bufferedBits)
						bufferedBits += 48
						i += 8
					}
					for bufferedBits >= 8 {
						dst[packedAt] = byte(reservoir)
						packedAt++
						reservoir >>= 8
						bufferedBits -= 8
					}
					for ; i < len(middle); i++ {
						reservoir |= uint64(code[middle[i]]) << uint(bufferedBits)
						bufferedBits += 6
						if bufferedBits >= 8 {
							dst[packedAt] = byte(reservoir)
							packedAt++
							reservoir >>= 8
							bufferedBits -= 8
						}
					}
				}
			} else {
				w := uint(width)
				step := 8 * width
				for _, value := range values[first:last] {
					middle := value[plan.prefix : len(value)-plan.suffix]
					i := 0
					for i+8 <= len(middle) && packedAt+8 <= len(dst) {
						if bufferedBits >= 16 {
							binary.LittleEndian.PutUint64(dst[packedAt:], reservoir)
							flushBytes := bufferedBits >> 3
							packedAt += flushBytes
							reservoir >>= uint(flushBytes << 3)
							bufferedBits &= 7
							if packedAt+8 > len(dst) {
								break
							}
						}
						chunk := uint64(code[middle[i]]) |
							uint64(code[middle[i+1]])<<w |
							uint64(code[middle[i+2]])<<(2*w) |
							uint64(code[middle[i+3]])<<(3*w) |
							uint64(code[middle[i+4]])<<(4*w) |
							uint64(code[middle[i+5]])<<(5*w) |
							uint64(code[middle[i+6]])<<(6*w) |
							uint64(code[middle[i+7]])<<(7*w)
						reservoir |= chunk << uint(bufferedBits)
						bufferedBits += step
						i += 8
					}
					for bufferedBits >= 8 {
						dst[packedAt] = byte(reservoir)
						packedAt++
						reservoir >>= 8
						bufferedBits -= 8
					}
					for ; i < len(middle); i++ {
						reservoir |= uint64(code[middle[i]]) << uint(bufferedBits)
						bufferedBits += width
						if bufferedBits >= 8 {
							dst[packedAt] = byte(reservoir)
							packedAt++
							reservoir >>= 8
							bufferedBits -= 8
						}
					}
				}
			}
			for bufferedBits >= 8 {
				dst[packedAt] = byte(reservoir)
				packedAt++
				reservoir >>= 8
				bufferedBits -= 8
			}
			if bufferedBits != 0 {
				dst[packedAt] = byte(reservoir)
				packedAt++
			}
			if packedAt != packedBytes {
				panic("compact alphabet bit-pack sizing drift")
			}
		}
	}
	if len(data) != totalBytes {
		panic("compact alphabet sizing drift")
	}
	dictionaryEntries := 1
	if plan.prefix != 0 || plan.suffix != 0 {
		dictionaryEntries = 3
	}
	dictionary := slices.Grow(s.dict[slot][:0], dictionaryEntries)[:dictionaryEntries]
	dictionary[0] = alphabet
	if dictionaryEntries == 3 {
		dictionary[1] = values[0][:plan.prefix]
		dictionary[2] = values[0][len(values[0])-plan.suffix:]
	}
	s.data[slot], s.dict[slot] = data, dictionary
	return compactStreamEncoding{
		kind: compactStreamAlphabet, width: uint8(width), count: len(values),
		data: data, dict: dictionary,
	}
}

func (s *compactStreamScratch) encodeFOR(slot int, values []int64) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len64(uint64(hi - lo))
	dataBytes := 8 + (len(values)*width+7)/8
	data := slices.Grow(s.data[slot][:0], dataBytes)[:dataBytes]
	clear(data)
	binary.LittleEndian.PutUint64(data, uint64(lo))
	for row, value := range values {
		compactPutBits(data[8:], row*width, width, uint64(value-lo))
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{
		kind: compactStreamFOR, width: uint8(width), count: len(values), data: data,
	}
}

func (s *compactStreamScratch) encodeDelta(slot int, values []int64) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := slices.Grow(s.data[slot][:0], 4*restarts)[:4*restarts]
	clear(data)
	var previous int64
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			var fixed [8]byte
			binary.LittleEndian.PutUint64(fixed[:], uint64(value))
			data = append(data, fixed[:]...)
		} else {
			delta := value - previous
			data = appendCompactUvarint(data, uint64(delta<<1)^uint64(delta>>63))
		}
		previous = value
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{kind: compactStreamDelta, count: len(values), data: data}
}

func (s *compactStreamScratch) encodeDeltaPack(slot int, values []int64) compactStreamEncoding {
	blocks := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	totalBytes := 4 * blocks
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		width := 0
		previous := values[first]
		for row := first + 1; row < last; row++ {
			delta := values[row] - previous
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			width = max(width, bits.Len64(zigzag))
			previous = values[row]
		}
		totalBytes += 9 + ((last-first-1)*width+7)/8
	}
	data := slices.Grow(s.data[slot][:0], totalBytes)[:totalBytes]
	clear(data)
	cursor := 4 * blocks
	for first := 0; first < len(values); first += compactStreamRestart {
		last := min(first+compactStreamRestart, len(values))
		width := 0
		previous := values[first]
		for row := first + 1; row < last; row++ {
			delta := values[row] - previous
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			width = max(width, bits.Len64(zigzag))
			previous = values[row]
		}
		block := first / compactStreamRestart
		binary.LittleEndian.PutUint32(data[block*4:], uint32(cursor))
		blockStart := cursor
		packedBytes := ((last-first-1)*width + 7) / 8
		cursor += 9 + packedBytes
		binary.LittleEndian.PutUint64(data[blockStart:], uint64(values[first]))
		data[blockStart+8] = byte(width)
		previous = values[first]
		for row := first + 1; row < last; row++ {
			delta := values[row] - previous
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			compactPutBits(data[blockStart+9:], (row-first-1)*width, width, zigzag)
			previous = values[row]
		}
	}
	if cursor != len(data) {
		panic("compact packed delta sizing drift")
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{kind: compactStreamDeltaPack, count: len(values), data: data}
}

func (s *compactStreamScratch) encodeDate(slot int, values []int32) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len32(uint32(hi - lo))
	dataBytes := 4 + (len(values)*width+7)/8
	data := slices.Grow(s.data[slot][:0], dataBytes)[:dataBytes]
	clear(data)
	binary.LittleEndian.PutUint32(data, uint32(lo))
	for row, value := range values {
		compactPutBits(data[4:], row*width, width, uint64(value-lo))
	}
	s.data[slot] = data
	s.dict[slot] = s.dict[slot][:0]
	return compactStreamEncoding{
		kind: compactStreamDate, width: uint8(width), count: len(values), data: data,
	}
}

func encodeCompactDictionary(values [][]byte) compactStreamEncoding {
	if len(values) == 0 {
		return compactStreamEncoding{kind: compactStreamDictionary}
	}
	hint := min(len(values), 256)
	ids := bytemap.NewTable[int](hint)
	defer ids.Close()
	rawIDs := make([]int, len(values))
	dictArena := make([]byte, 0, hint*16)
	dictOff := make([]int, 1, hint+1)
	for row, value := range values {
		if id, ok := ids.Get(value); ok {
			rawIDs[row] = id
			continue
		}
		id := len(dictOff) - 1
		ids.Put(value, id)
		dictArena = append(dictArena, value...)
		dictOff = append(dictOff, len(dictArena))
		rawIDs[row] = id
	}
	nDict := len(dictOff) - 1
	order := make([]int, nDict)
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		return bytes.Compare(dictArena[dictOff[a]:dictOff[a+1]], dictArena[dictOff[b]:dictOff[b+1]])
	})
	dictionary := make([][]byte, nDict)
	remap := make([]uint64, nDict)
	for rank, origID := range order {
		dictionary[rank] = dictArena[dictOff[origID]:dictOff[origID+1]:dictOff[origID+1]]
		remap[origID] = uint64(rank)
	}
	width := bits.Len(uint(max(0, nDict-1)))
	data := make([]byte, (len(values)*width+7)/8)
	for row, rawID := range rawIDs {
		compactPutBits(data, row*width, width, remap[rawID])
	}
	return compactStreamEncoding{
		kind: compactStreamDictionary, width: uint8(width), count: len(values),
		data: data, dict: dictionary,
	}
}

func encodeCompactFront(values [][]byte) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := make([]byte, 4*restarts)
	var previous []byte
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			data = appendCompactUvarint(data, uint64(len(value)))
			data = append(data, value...)
		} else {
			prefix := compactCommonPrefix(previous, value)
			suffix := len(value) - prefix
			if prefix < 15 && suffix < 15 {
				data = append(data, byte(prefix<<4|suffix))
			} else {
				data = append(data, 0xff)
				data = appendCompactUvarint(data, uint64(prefix))
				data = appendCompactUvarint(data, uint64(suffix))
			}
			data = append(data, value[prefix:]...)
		}
		previous = value
	}
	return compactStreamEncoding{kind: compactStreamFront, count: len(values), data: data}
}

func encodeCompactFOR(values []int64) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len64(uint64(hi - lo))
	data := make([]byte, 8+(len(values)*width+7)/8)
	binary.LittleEndian.PutUint64(data, uint64(lo))
	for row, value := range values {
		compactPutBits(data[8:], row*width, width, uint64(value-lo))
	}
	return compactStreamEncoding{
		kind: compactStreamFOR, width: uint8(width), count: len(values), data: data,
	}
}

func encodeCompactDelta(values []int64) compactStreamEncoding {
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	data := make([]byte, 4*restarts)
	var previous int64
	for row, value := range values {
		if row%compactStreamRestart == 0 {
			binary.LittleEndian.PutUint32(data[(row/compactStreamRestart)*4:], uint32(len(data)))
			var fixed [8]byte
			binary.LittleEndian.PutUint64(fixed[:], uint64(value))
			data = append(data, fixed[:]...)
		} else {
			delta := value - previous
			data = appendCompactUvarint(data, uint64(delta<<1)^uint64(delta>>63))
		}
		previous = value
	}
	return compactStreamEncoding{kind: compactStreamDelta, count: len(values), data: data}
}

func encodeCompactDate(values []int32) compactStreamEncoding {
	lo, hi := values[0], values[0]
	for _, value := range values[1:] {
		lo = min(lo, value)
		hi = max(hi, value)
	}
	width := bits.Len32(uint32(hi - lo))
	data := make([]byte, 4+(len(values)*width+7)/8)
	binary.LittleEndian.PutUint32(data, uint32(lo))
	for row, value := range values {
		compactPutBits(data[4:], row*width, width, uint64(value-lo))
	}
	return compactStreamEncoding{
		kind: compactStreamDate, width: uint8(width), count: len(values), data: data,
	}
}

type compactPrefixIntValue struct {
	prefix, suffix []byte
	value          uint64
	width          int
	canonical      bool
}

func parseCompactPrefixInt(src []byte) (compactPrefixIntValue, bool) {
	start := 0
	for start < len(src) && (src[start] < '0' || src[start] > '9') {
		start++
	}
	if start == len(src) {
		return compactPrefixIntValue{}, false
	}
	end := start
	for end < len(src) && src[end] >= '0' && src[end] <= '9' {
		end++
	}
	for at := end; at < len(src); at++ {
		if src[at] >= '0' && src[at] <= '9' {
			return compactPrefixIntValue{}, false
		}
	}
	width := end - start
	var value uint64
	if width <= 18 {
		for _, digit := range src[start:end] {
			value = value*10 + uint64(digit-'0')
		}
	} else {
		const maxInt64Prefix = uint64(1<<63-1) / 10
		const maxInt64Remainder = uint64(1<<63-1) % 10
		for _, digit := range src[start:end] {
			n := uint64(digit - '0')
			if value >= maxInt64Prefix &&
				(value != maxInt64Prefix || n > maxInt64Remainder) {
				return compactPrefixIntValue{}, false
			}
			value = value*10 + n
		}
	}
	return compactPrefixIntValue{
		prefix: src[:start], suffix: src[end:], value: value, width: width,
		canonical: width == 1 || src[start] != '0',
	}, true
}

func encodeCompactPrefixInt(values [][]byte) (compactStreamEncoding, bool) {
	var scratch compactStreamScratch
	return scratch.encodePrefixInt(0, values)
}

func (s *compactStreamScratch) encodePrefixInt(
	slot int,
	values [][]byte,
) (compactStreamEncoding, bool) {
	return s.encodePrefixIntShape(slot, values, nil, 0)
}

func (s *compactStreamScratch) encodePrefixIntShape(slot int, values [][]byte, ranks []uint16, leafRows int) (compactStreamEncoding, bool) {
	return s.encodePrefixIntShapeWithRankContext(slot, values, ranks, leafRows, nil, nil)
}

func parseCompactPrefixIntDigits(digits []byte) (value uint64, canonical, ok bool) {
	width := len(digits)
	if width == 0 {
		return 0, false, false
	}
	if width <= 18 {
		for _, ch := range digits {
			if ch < '0' || ch > '9' {
				return 0, false, false
			}
			value = value*10 + uint64(ch-'0')
		}
	} else {
		const maxInt64Prefix = uint64(1<<63-1) / 10
		const maxInt64Remainder = uint64(1<<63-1) % 10
		for _, ch := range digits {
			if ch < '0' || ch > '9' {
				return 0, false, false
			}
			n := uint64(ch - '0')
			if value >= maxInt64Prefix &&
				(value != maxInt64Prefix || n > maxInt64Remainder) {
				return 0, false, false
			}
			value = value*10 + n
		}
	}
	return value, width == 1 || digits[0] != '0', true
}

func (s *compactStreamScratch) encodePrefixIntShapeWithRankContext(
	slot int,
	values [][]byte,
	ranks []uint16,
	leafRows int,
	rankContext *compactRankContext,
	rankView *CompactPrimaryStripeView,
) (compactStreamEncoding, bool) {
	first, ok := parseCompactPrefixInt(values[0])
	if !ok {
		return compactStreamEncoding{}, false
	}
	s.parsed = slices.Grow(s.parsed[:0], len(values))[:len(values)]
	parsed := s.parsed
	parsed[0] = first.value
	allCanonical, fixedWidth := first.canonical, true
	prefixLen, suffixLen := len(first.prefix), len(first.suffix)
	minLen := prefixLen + suffixLen
	for row := 1; row < len(values); row++ {
		raw := values[row]
		if len(raw) <= minLen ||
			!bytes.Equal(raw[:prefixLen], first.prefix) ||
			!bytes.Equal(raw[len(raw)-suffixLen:], first.suffix) {
			return compactStreamEncoding{}, false
		}
		digits := raw[prefixLen : len(raw)-suffixLen]
		val, canonical, ok := parseCompactPrefixIntDigits(digits)
		if !ok {
			return compactStreamEncoding{}, false
		}
		parsed[row] = val
		allCanonical = allCanonical && canonical
		fixedWidth = fixedWidth && len(digits) == first.width
	}
	if !allCanonical && !fixedWidth {
		return compactStreamEncoding{}, false
	}
	linear := true
	delta := int64(0)
	if len(parsed) > 1 {
		delta = int64(parsed[1] - parsed[0])
		for row := 2; row < len(parsed); row++ {
			if int64(parsed[row]-parsed[row-1]) != delta {
				linear = false
				break
			}
		}
	}
	if linear {
		data := slices.Grow(s.data[slot][:0], 18)[:18]
		clear(data)
		if fixedWidth {
			if first.width > int(^uint8(0)) {
				return compactStreamEncoding{}, false
			}
			data[0], data[1] = 1, byte(first.width)
		}
		data[0] |= 2
		binary.LittleEndian.PutUint64(data[2:], parsed[0])
		binary.LittleEndian.PutUint64(data[10:], uint64(delta))
		dictionary := slices.Grow(s.dict[slot][:0], 2)[:2]
		dictionary[0], dictionary[1] = first.prefix, first.suffix
		s.data[slot], s.dict[slot] = data, dictionary
		return compactStreamEncoding{
			kind: compactStreamPrefixInt, count: len(values), data: data,
			dict: dictionary,
		}, true
	}
	if affine, ok := s.encodeRankAffineParsed(
		slot, first, allCanonical, fixedWidth, ranks, leafRows, rankContext, rankView,
	); ok {
		return affine, true
	}
	restarts := (len(values) + compactStreamRestart - 1) / compactStreamRestart
	if fixedWidth {
		if first.width > int(^uint8(0)) {
			return compactStreamEncoding{}, false
		}
	}
	headerBytes := 2 + 4*restarts
	varintBytes, packedBytes := headerBytes, headerBytes
	for blockFirst := 0; blockFirst < len(parsed); blockFirst += compactStreamRestart {
		last := min(blockFirst+compactStreamRestart, len(parsed))
		width := 0
		previous := parsed[blockFirst]
		varintBytes += 8
		for row := blockFirst + 1; row < last; row++ {
			delta := int64(parsed[row] - previous)
			zigzag := uint64(delta<<1) ^ uint64(delta>>63)
			varintBytes += (bits.Len64(zigzag|1) + 6) / 7
			width = max(width, bits.Len64(zigzag))
			previous = parsed[row]
		}
		packedBytes += 9 + ((last-blockFirst-1)*width+7)/8
	}
	var data []byte
	if packedBytes < varintBytes {
		data = slices.Grow(s.data[slot][:0], packedBytes)[:packedBytes]
		clear(data)
		if fixedWidth {
			data[0], data[1] = 1, byte(first.width)
		}
		data[0] |= 4
		cursor := headerBytes
		for blockFirst := 0; blockFirst < len(parsed); blockFirst += compactStreamRestart {
			last := min(blockFirst+compactStreamRestart, len(parsed))
			width := 0
			previous := parsed[blockFirst]
			for row := blockFirst + 1; row < last; row++ {
				delta := int64(parsed[row] - previous)
				zigzag := uint64(delta<<1) ^ uint64(delta>>63)
				width = max(width, bits.Len64(zigzag))
				previous = parsed[row]
			}
			block := blockFirst / compactStreamRestart
			binary.LittleEndian.PutUint32(data[2+block*4:], uint32(cursor))
			blockStart := cursor
			cursor += 9 + ((last-blockFirst-1)*width+7)/8
			binary.LittleEndian.PutUint64(data[blockStart:], parsed[blockFirst])
			data[blockStart+8] = byte(width)
			previous = parsed[blockFirst]
			for row := blockFirst + 1; row < last; row++ {
				delta := int64(parsed[row] - previous)
				zigzag := uint64(delta<<1) ^ uint64(delta>>63)
				compactPutBits(data[blockStart+9:], (row-blockFirst-1)*width, width, zigzag)
				previous = parsed[row]
			}
		}
	} else {
		data = slices.Grow(s.data[slot][:0], varintBytes)[:varintBytes]
		clear(data[:headerBytes])
		if fixedWidth {
			data[0], data[1] = 1, byte(first.width)
		}
		cursor := headerBytes
		for blockFirst := 0; blockFirst < len(parsed); blockFirst += compactStreamRestart {
			last := min(blockFirst+compactStreamRestart, len(parsed))
			block := blockFirst / compactStreamRestart
			binary.LittleEndian.PutUint32(data[2+block*4:], uint32(cursor))
			previous := parsed[blockFirst]
			binary.LittleEndian.PutUint64(data[cursor:], previous)
			cursor += 8
			for row := blockFirst + 1; row < last; row++ {
				delta := int64(parsed[row] - previous)
				zigzag := uint64(delta<<1) ^ uint64(delta>>63)
				for zigzag >= 0x80 {
					data[cursor] = byte(zigzag) | 0x80
					cursor++
					zigzag >>= 7
				}
				data[cursor] = byte(zigzag)
				cursor++
				previous = parsed[row]
			}
		}
	}
	dictionary := slices.Grow(s.dict[slot][:0], 2)[:2]
	dictionary[0], dictionary[1] = first.prefix, first.suffix
	s.data[slot], s.dict[slot] = data, dictionary
	return compactStreamEncoding{
		kind: compactStreamPrefixInt, count: len(values), data: data,
		dict: dictionary,
	}, true
}

func compactCommonPrefix(a, b []byte) int {
	if len(a) == 0 || len(b) == 0 || a[0] != b[0] {
		return 0
	}
	return compactCommonPrefixEqualHead(a, b)
}

// Keep the immediate mismatch case in the small, inlinable caller.
func compactCommonPrefixEqualHeadScalar(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	// Canonical scalar strings often share long payloads. Compare whole words
	// without reading beyond either slice; little-endian bit order identifies
	// the first different byte on every architecture, including unaligned data.
	for n-i >= 32 {
		x0 := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:])
		x1 := binary.LittleEndian.Uint64(a[i+8:]) ^ binary.LittleEndian.Uint64(b[i+8:])
		x2 := binary.LittleEndian.Uint64(a[i+16:]) ^ binary.LittleEndian.Uint64(b[i+16:])
		x3 := binary.LittleEndian.Uint64(a[i+24:]) ^ binary.LittleEndian.Uint64(b[i+24:])
		if x0|x1|x2|x3 != 0 {
			switch {
			case x0 != 0:
				return i + bits.TrailingZeros64(x0)/8
			case x1 != 0:
				return i + 8 + bits.TrailingZeros64(x1)/8
			case x2 != 0:
				return i + 16 + bits.TrailingZeros64(x2)/8
			default:
				return i + 24 + bits.TrailingZeros64(x3)/8
			}
		}
		i += 32
	}
	for n-i >= 8 {
		different := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:])
		if different != 0 {
			return i + bits.TrailingZeros64(different)/8
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func appendCompactUvarint(dst []byte, value uint64) []byte {
	if value < 0x80 {
		return append(dst, byte(value))
	}
	for value >= 0x80 {
		dst = append(dst, byte(value)|0x80)
		value >>= 7
	}
	return append(dst, byte(value))
}

func readCompactUvarint(src []byte) (uint64, int, bool) {
	if len(src) == 0 {
		return 0, 0, false
	}
	b0 := src[0]
	if b0 < 0x80 {
		return uint64(b0), 1, true
	}
	if len(src) < 2 {
		return 0, 0, false
	}
	b1 := src[1]
	value := uint64(b0&0x7f) | uint64(b1&0x7f)<<7
	if b1 < 0x80 {
		return value, 2, true
	}
	limit := min(len(src), 10)
	for i := 2; i < limit; i++ {
		b := src[i]
		if i == 9 && b > 1 {
			return 0, 0, false
		}
		value |= uint64(b&0x7f) << uint(7*i)
		if b < 0x80 {
			return value, i + 1, true
		}
	}
	return 0, 0, false
}

func compactPutBits(dst []byte, bit, width int, value uint64) {
	if width <= 0 {
		return
	}
	byteIndex := bit >> 3
	shift := bit & 7
	if byteIndex+8 <= len(dst) && shift+width <= 64 {
		if width < 64 {
			value &= (uint64(1) << width) - 1
		}
		word := binary.LittleEndian.Uint64(dst[byteIndex:]) | (value << shift)
		binary.LittleEndian.PutUint64(dst[byteIndex:], word)
		return
	}
	for width > 0 {
		byteIndex := bit >> 3
		shift := bit & 7
		take := min(width, 8-shift)
		mask := uint64(1<<take) - 1
		dst[byteIndex] |= byte(value&mask) << shift
		value >>= take
		bit += take
		width -= take
	}
}

func compactReadBits(src []byte, bit, width int) uint64 {
	if width <= 0 {
		return 0
	}
	byteIndex := bit >> 3
	shift := bit & 7
	n := len(src)
	if byteIndex+8 <= n && shift+width <= 64 {
		v := binary.LittleEndian.Uint64(src[byteIndex:]) >> uint(shift)
		if width == 64 {
			return v
		}
		return v & ((uint64(1) << uint(width)) - 1)
	}
	if byteIndex+4 <= n && shift+width <= 32 {
		v := uint64(binary.LittleEndian.Uint32(src[byteIndex:]) >> uint(shift))
		if width == 32 {
			return v
		}
		return v & ((uint64(1) << uint(width)) - 1)
	}
	if byteIndex+2 <= n && shift+width <= 16 {
		v := uint64(binary.LittleEndian.Uint16(src[byteIndex:]) >> uint(shift))
		return v & ((uint64(1) << uint(width)) - 1)
	}
	if byteIndex < n && shift+width <= 8 {
		return uint64((src[byteIndex] >> uint(shift)) & ((1 << uint(width)) - 1))
	}
	var value uint64
	written := 0
	for width > 0 {
		byteIndex = bit >> 3
		shift = bit & 7
		take := min(width, 8-shift)
		mask := byte(1<<uint(take)) - 1
		value |= uint64((src[byteIndex]>>uint(shift))&mask) << uint(written)
		written += take
		bit += take
		width -= take
	}
	return value
}

// decodePackedDeltaSteps applies steps zigzag-encoded packed deltas of bit
// width w starting from value using a 64-bit bit-buffer refill loop with 4x
// unrolling to eliminate per-element compactReadBits calls and multiplies.
func decodePackedDeltaSteps(value int64, packed []byte, width, steps int) int64 {
	if steps <= 0 || width <= 0 {
		return value
	}
	if width <= 32 && len(packed) >= 8 {
		w := uint(width)
		w4 := width * 4
		mask := (uint64(1) << w) - 1
		var buf uint64
		have := 0
		bitOff := 0
		n := len(packed)
		for steps >= 4 {
			if have < w4 {
				pos := bitOff >> 3
				if pos+8 > n {
					break
				}
				sh := uint(bitOff & 7)
				buf = binary.LittleEndian.Uint64(packed[pos:]) >> sh
				have = 64 - int(sh)
				if have < w4 {
					break
				}
			}
			u := buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			u = buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			u = buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			u = buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			have -= w4
			bitOff += w4
			steps -= 4
		}
		for steps > 0 {
			if have < width {
				pos := bitOff >> 3
				if pos+8 > n {
					break
				}
				sh := uint(bitOff & 7)
				buf = binary.LittleEndian.Uint64(packed[pos:]) >> sh
				have = 64 - int(sh)
			}
			u := buf & mask
			value += int64(u>>1) ^ -int64(u&1)
			buf >>= w
			have -= width
			bitOff += width
			steps--
		}
		for steps > 0 {
			u := compactReadBits(packed, bitOff, width)
			value += int64(u>>1) ^ -int64(u&1)
			bitOff += width
			steps--
		}
		return value
	}
	bitOff := 0
	for range steps {
		u := compactReadBits(packed, bitOff, width)
		value += int64(u>>1) ^ -int64(u&1)
		bitOff += width
	}
	return value
}

func compactDateOrdinal(value []byte) (int32, bool) {
	if len(value) != 12 || value[0] != '"' || value[11] != '"' ||
		value[5] != '-' || value[8] != '-' {
		return 0, false
	}
	digit := func(at int) (int, bool) {
		if value[at] < '0' || value[at] > '9' {
			return 0, false
		}
		return int(value[at] - '0'), true
	}
	read2 := func(at int) (int, bool) {
		a, ok := digit(at)
		if !ok {
			return 0, false
		}
		b, ok := digit(at + 1)
		return a*10 + b, ok
	}
	y0, ok0 := read2(1)
	y1, ok1 := read2(3)
	month, ok2 := read2(6)
	day, ok3 := read2(9)
	if !ok0 || !ok1 || !ok2 || !ok3 {
		return 0, false
	}
	year := y0*100 + y1
	if month < 1 || month > 12 {
		return 0, false
	}
	monthDays := [...]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	leap := year%4 == 0 && (year%100 != 0 || year%400 == 0)
	limit := monthDays[month-1]
	if month == 2 && leap {
		limit++
	}
	if day < 1 || day > limit {
		return 0, false
	}
	days := compactDaysBeforeYear(year)
	for m := 1; m < month; m++ {
		days += monthDays[m-1]
		if m == 2 && leap {
			days++
		}
	}
	return int32(days + day - 1), true
}

func compactDaysBeforeYear(year int) int {
	return year*365 + (year+3)/4 - (year+99)/100 + (year+399)/400
}

func appendCompactDateArithmetic(dst []byte, ordinal int32) []byte {
	// Shift the ordinal's 0000-01-01 origin to a March-based 400-year era.
	// March makes leap day the final day of a year, allowing direct division
	// instead of a year search and month loop. The negative-era branch covers
	// only 0000-01-01 through 0000-02-29 under Go's truncating division.
	z := int64(ordinal) - 60
	era := z / 146097
	if z < 0 {
		era = (z - 146096) / 146097
	}
	dayOfEra := z - era*146097
	yearOfEra := (dayOfEra - dayOfEra/1460 + dayOfEra/36524 - dayOfEra/146096) / 365
	year := yearOfEra + era*400
	dayOfYear := dayOfEra - (365*yearOfEra + yearOfEra/4 - yearOfEra/100)
	monthPrime := (5*dayOfYear + 2) / 153
	day := dayOfYear - (153*monthPrime+2)/5 + 1
	month := monthPrime + 3
	if monthPrime >= 10 {
		month -= 12
	}
	if month <= 2 {
		year++
	}
	return append(dst,
		'"', byte('0'+year/1000), byte('0'+year/100%10),
		byte('0'+year/10%10), byte('0'+year%10), '-',
		byte('0'+month/10), byte('0'+month%10), '-',
		byte('0'+day/10), byte('0'+day%10), '"',
	)
}

type compactStreamView struct {
	kind      uint8
	width     uint8
	count     int
	dictCount int
	dictDir   []byte
	dictData  []byte
	data      []byte
	encoded   int
	dict      *TableDict
}

func openCompactStream(src []byte) (compactStreamView, error) {
	return openCompactStreamWithDict(src, nil)
}

func openCompactStreamWithDict(src []byte, dict *TableDict) (compactStreamView, error) {
	corrupt := func(what string) (compactStreamView, error) {
		return compactStreamView{}, fmt.Errorf("%w: compact stream %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if len(src) < compactStreamHeader {
		return corrupt("header")
	}
	kind := src[0]
	width := src[1]
	if kind >= compactStreamKindLimit {
		return corrupt("kind")
	}
	count := int(binary.LittleEndian.Uint32(src[4:]))
	dictCount := int(binary.LittleEndian.Uint16(src[2:]))
	dictBytes := int(binary.LittleEndian.Uint16(src[8:]))
	dataBytes := int(binary.LittleEndian.Uint16(src[10:]))
	dirBytes := 2 * dictCount
	total64 := uint64(compactStreamHeader) + uint64(dirBytes) +
		uint64(dictBytes) + uint64(dataBytes)
	if total64 > uint64(len(src)) {
		return corrupt("section bounds")
	}
	total := int(total64)
	v := compactStreamView{
		kind: kind, width: width, count: count, dictCount: dictCount,
		dictDir:  src[compactStreamHeader : compactStreamHeader+dirBytes],
		dictData: src[compactStreamHeader+dirBytes : compactStreamHeader+dirBytes+dictBytes],
		data:     src[compactStreamHeader+dirBytes+dictBytes : total], encoded: total,
		dict: dict,
	}
	previous := uint32(0)
	for id := 0; id < dictCount; id++ {
		end := uint32(binary.LittleEndian.Uint16(v.dictDir[id*2:]))
		if end < previous || uint64(end) > uint64(len(v.dictData)) {
			return corrupt("dictionary directory")
		}
		previous = end
	}
	if dictCount == 0 && len(v.dictData) != 0 ||
		dictCount != 0 && int(previous) != len(v.dictData) {
		return corrupt("dictionary length")
	}
	if err := v.validate(); err != nil {
		return compactStreamView{}, err
	}
	return v, nil
}

// admittedCompactStream reconstructs a stream whose complete grammar was
// already proven by CompactPrimaryStripe admission. It repeats only bounded
// section arithmetic so point reads and scans do not re-walk the stream.
func admittedCompactStream(src []byte) (compactStreamView, bool) {
	return admittedCompactStreamWithDict(src, nil)
}

func admittedCompactStreamWithDict(src []byte, dict *TableDict) (compactStreamView, bool) {
	if len(src) < compactStreamHeader {
		return compactStreamView{}, false
	}
	dictCount := int(binary.LittleEndian.Uint16(src[2:]))
	dictBytes := int(binary.LittleEndian.Uint16(src[8:]))
	dataBytes := int(binary.LittleEndian.Uint16(src[10:]))
	dirBytes := 2 * dictCount
	total64 := uint64(compactStreamHeader) + uint64(dirBytes) +
		uint64(dictBytes) + uint64(dataBytes)
	if total64 > uint64(len(src)) {
		return compactStreamView{}, false
	}
	total := int(total64)
	return compactStreamView{
		kind: src[0], width: src[1],
		count: int(binary.LittleEndian.Uint32(src[4:])), dictCount: dictCount,
		dictDir:  src[compactStreamHeader : compactStreamHeader+dirBytes],
		dictData: src[compactStreamHeader+dirBytes : compactStreamHeader+dirBytes+dictBytes],
		data:     src[compactStreamHeader+dirBytes+dictBytes : total], encoded: total,
		dict: dict,
	}, true
}

func (v *compactStreamView) dictionaryEntry(id int) ([]byte, bool) {
	if id < 0 || id >= v.dictCount {
		return nil, false
	}
	start := uint32(0)
	if id != 0 {
		start = uint32(binary.LittleEndian.Uint16(v.dictDir[(id-1)*2:]))
	}
	end := uint32(binary.LittleEndian.Uint16(v.dictDir[id*2:]))
	if end < start || uint64(end) > uint64(len(v.dictData)) {
		return nil, false
	}
	return v.dictData[start:end:end], true
}

func (v compactStreamView) validate() error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact stream %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	bitsBytes := func(prefix, width int) (int, bool) {
		if width < 0 || width > 64 {
			return 0, false
		}
		n := uint64(prefix) + (uint64(v.count)*uint64(width)+7)/8
		return int(n), n <= uint64(^uint(0)>>1)
	}
	switch v.kind {
	case compactStreamDictionary:
		if v.dictCount == 0 && v.count != 0 ||
			v.width != uint8(bits.Len(uint(max(0, v.dictCount-1)))) {
			return corrupt("dictionary geometry")
		}
		need, ok := bitsBytes(0, int(v.width))
		if !ok || need != len(v.data) {
			return corrupt("dictionary ids")
		}
		for row := 0; row < v.count; row++ {
			if compactReadBits(v.data, row*int(v.width), int(v.width)) >= uint64(v.dictCount) {
				return corrupt("dictionary id")
			}
		}
	case compactStreamFront:
		if v.width != 0 || v.dictCount != 0 {
			return corrupt("front metadata")
		}
		restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
		cursor := 4 * restarts
		if cursor > len(v.data) {
			return corrupt("front restart table")
		}
		previousLength := 0
		for row := 0; row < v.count; row++ {
			if row%compactStreamRestart == 0 {
				if int(binary.LittleEndian.Uint32(v.data[(row/compactStreamRestart)*4:])) != cursor {
					return corrupt("front restart offset")
				}
				length, n, ok := readCompactUvarint(v.data[cursor:])
				if !ok || length > uint64(len(v.data)-cursor-n) {
					return corrupt("front restart value")
				}
				cursor += n + int(length)
				previousLength = int(length)
				continue
			}
			if cursor >= len(v.data) {
				return corrupt("front tuple")
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				p, n, ok := readCompactUvarint(v.data[cursor:])
				if !ok {
					return corrupt("front prefix")
				}
				cursor += n
				s, n, ok := readCompactUvarint(v.data[cursor:])
				if !ok {
					return corrupt("front suffix")
				}
				cursor += n
				if p > uint64(^uint(0)>>1) || s > uint64(^uint(0)>>1) {
					return corrupt("front tuple width")
				}
				prefix, suffix = int(p), int(s)
			}
			if prefix > previousLength || suffix > len(v.data)-cursor {
				return corrupt("front value bounds")
			}
			cursor += suffix
			previousLength = prefix + suffix
		}
		if cursor != len(v.data) {
			return corrupt("front trailing bytes")
		}
	case compactStreamFOR:
		if v.dictCount != 0 {
			return corrupt("FOR dictionary")
		}
		need, ok := bitsBytes(8, int(v.width))
		if !ok || need != len(v.data) {
			return corrupt("FOR data")
		}
	case compactStreamDelta:
		if v.width != 0 || v.dictCount != 0 || !validateCompactRestartVarints(v.data, v.count, 0) {
			return corrupt("delta data")
		}
	case compactStreamDeltaPack:
		if v.width != 0 || v.dictCount != 0 || !validateCompactPackedDeltas(v.data, v.count, 0) {
			return corrupt("packed delta data")
		}
	case compactStreamDate:
		if v.dictCount != 0 || v.width > 32 {
			return corrupt("date metadata")
		}
		need, ok := bitsBytes(4, int(v.width))
		if !ok || need != len(v.data) {
			return corrupt("date data")
		}
		if v.count != 0 {
			base := uint64(binary.LittleEndian.Uint32(v.data))
			maxDelta := uint64(0)
			if v.width != 0 {
				maxDelta = uint64(1)<<v.width - 1
			}
			if base+maxDelta >= uint64(compactDaysBeforeYear(10_000)) {
				return corrupt("date range")
			}
		}
	case compactStreamRankAffine:
		if !v.validRankAffine() {
			return corrupt("rank-affine data")
		}
	case compactStreamStructural:
		if v.width != 0 || v.dictCount != 0 {
			return corrupt("structural metadata")
		}
		var col StructuralColumn
		if err := openStructuralColumnInto(&col, v.data, true); err != nil || col.rows != v.count || col.kind == StructuralRaw {
			return corrupt("structural data")
		}
	case compactStreamDictFSST:
		if v.width != 0 || v.dictCount != 0 || v.dict == nil {
			return corrupt("dict-fsst metadata")
		}
		var col TableDictFSSTColumn
		if err := v.dict.OpenFSSTColumn(v.data, &col); err != nil || col.rows != v.count {
			return corrupt("dict-fsst data")
		}
	case compactStreamCrossDelta:
		if !v.validateCrossDeltaSyntax() {
			return corrupt("cross-delta data")
		}
	case compactStreamCrossFD:
		if !v.validateCrossFDSyntax() {
			return corrupt("cross-fd data")
		}
	case compactStreamPrefixInt:
		if v.width != 0 || v.dictCount != 2 || len(v.data) < 2 ||
			v.data[0] > 7 || v.data[0]&6 == 6 ||
			v.data[0]&1 == 0 && v.data[1] != 0 ||
			v.data[0]&1 != 0 && v.data[1] == 0 {
			return corrupt("prefix-integer data")
		}
		if !v.prefixIntAffixesValid() {
			return corrupt("prefix-integer affix")
		}
		if v.data[0]&2 != 0 {
			if len(v.data) != 18 {
				return corrupt("linear prefix-integer data")
			}
			if !v.prefixIntLinearValuesValid() {
				return corrupt("linear prefix-integer value")
			}
		} else {
			if v.data[0]&4 != 0 {
				if !validateCompactPackedDeltas(v.data, v.count, 2) {
					return corrupt("packed prefix-integer data")
				}
			} else if !validateCompactRestartVarints(v.data, v.count, 2) {
				return corrupt("prefix-integer restart data")
			}
			if !v.prefixIntValuesValid() {
				return corrupt("prefix-integer value")
			}
		}
	case compactStreamAlphabet:
		alphabet, _, _, ok := v.alphabetParts()
		if !ok || len(alphabet) == 0 || len(alphabet) > 64 ||
			v.width != uint8(bits.Len(uint(len(alphabet)-1))) {
			return corrupt("alphabet metadata")
		}
		for at := 1; at < len(alphabet); at++ {
			if alphabet[at-1] >= alphabet[at] {
				return corrupt("alphabet order")
			}
		}
		if !validateCompactAlphabet(v.data, v.count, int(v.width), len(alphabet)) {
			return corrupt("alphabet data")
		}
	default:
		return corrupt("kind")
	}
	return nil
}

func (v compactStreamView) alphabetParts() (
	alphabet, prefix, suffix []byte,
	ok bool,
) {
	if v.kind != compactStreamAlphabet || v.dictCount != 1 && v.dictCount != 3 {
		return nil, nil, nil, false
	}
	alphabetEnd := int(binary.LittleEndian.Uint16(v.dictDir))
	alphabet = v.dictData[:alphabetEnd:alphabetEnd]
	if v.dictCount == 3 {
		prefixEnd := int(binary.LittleEndian.Uint16(v.dictDir[2:]))
		prefix = v.dictData[alphabetEnd:prefixEnd:prefixEnd]
		suffix = v.dictData[prefixEnd:len(v.dictData):len(v.dictData)]
	}
	return alphabet, prefix, suffix, true
}

func (v compactStreamView) alphabetBlock(
	block int,
) (base uint64, lengths []byte, packedBit, rows, width int) {
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	base, n, _ := readCompactUvarint(v.data[cursor:])
	cursor += n
	width = int(v.data[cursor])
	cursor++
	rows = min(compactStreamRestart, v.count-block*compactStreamRestart)
	lengthBytes := (rows*width + 7) / 8
	lengths = v.data[cursor : cursor+lengthBytes]
	packedBit = (cursor + lengthBytes) * 8
	return base, lengths, packedBit, rows, width
}

func validateCompactAlphabet(data []byte, count, width, alphabet int) bool {
	blocks := (count + compactStreamRestart - 1) / compactStreamRestart
	cursor := 4 * blocks
	if cursor > len(data) {
		return false
	}
	// A full 2^width alphabet admits every packed code by construction. Keep
	// validating each block's offsets, lengths, and packed-byte bounds, but
	// avoid the per-character range scan in that case. Non-power-of-two
	// alphabets still require the complete code check below.
	fullDomain := width >= 0 && width < 64 && uint64(alphabet) == uint64(1)<<uint(width)
	for block := 0; block < blocks; block++ {
		if int(binary.LittleEndian.Uint32(data[block*4:])) != cursor {
			return false
		}
		base, n, ok := readCompactUvarint(data[cursor:])
		if !ok || base > CommonPrimaryLeafMaxExtentBytes {
			return false
		}
		cursor += n
		if cursor >= len(data) {
			return false
		}
		lengthWidth := int(data[cursor])
		cursor++
		rows := min(compactStreamRestart, count-block*compactStreamRestart)
		lengthBytes := (rows*lengthWidth + 7) / 8
		if lengthWidth > 64 || lengthBytes > len(data)-cursor {
			return false
		}
		lengths := data[cursor : cursor+lengthBytes]
		cursor += lengthBytes
		characters := 0
		for row := range rows {
			length := base + compactReadBits(lengths, row*lengthWidth, lengthWidth)
			if length > CommonPrimaryLeafMaxExtentBytes ||
				length > uint64(^uint(0)>>1)-uint64(characters) {
				return false
			}
			characters += int(length)
		}
		packed := (characters*width + 7) / 8
		if packed > len(data)-cursor {
			return false
		}
		if !fullDomain {
			for at := 0; at < characters; at++ {
				if compactReadBits(data[cursor:cursor+packed], at*width, width) >= uint64(alphabet) {
					return false
				}
			}
		}
		cursor += packed
	}
	return cursor == len(data)
}

func validateCompactPackedDeltas(data []byte, count, prefix int) bool {
	blocks := (count + compactStreamRestart - 1) / compactStreamRestart
	cursor := prefix + 4*blocks
	if cursor > len(data) {
		return false
	}
	for block := 0; block < blocks; block++ {
		if int(binary.LittleEndian.Uint32(data[prefix+block*4:])) != cursor || len(data)-cursor < 9 {
			return false
		}
		width := int(data[cursor+8])
		if width > 64 {
			return false
		}
		rows := min(compactStreamRestart, count-block*compactStreamRestart)
		cursor += 9 + ((rows-1)*width+7)/8
		if cursor > len(data) {
			return false
		}
	}
	return cursor == len(data)
}

func validateCompactRestartVarints(data []byte, count, prefix int) bool {
	restarts := (count + compactStreamRestart - 1) / compactStreamRestart
	cursor := prefix + 4*restarts
	if cursor > len(data) {
		return false
	}
	for row := 0; row < count; row++ {
		if row%compactStreamRestart == 0 {
			if int(binary.LittleEndian.Uint32(data[prefix+(row/compactStreamRestart)*4:])) != cursor ||
				len(data)-cursor < 8 {
				return false
			}
			cursor += 8
			continue
		}
		_, n, ok := readCompactUvarint(data[cursor:])
		if !ok {
			return false
		}
		cursor += n
	}
	return cursor == len(data)
}

func (v compactStreamView) appendValue(dst []byte, row int) ([]byte, bool) {
	if row < 0 || row >= v.count {
		return dst, false
	}
	start := len(dst)
	switch v.kind {
	case compactStreamDictionary:
		id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
		value, ok := v.dictionaryEntry(id)
		if !ok {
			return dst, false
		}
		return append(dst, value...), true
	case compactStreamFront:
		block := row / compactStreamRestart
		cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
		length, n, _ := readCompactUvarint(v.data[cursor:])
		cursor += n
		dst = append(dst, v.data[cursor:cursor+int(length)]...)
		cursor += int(length)
		for at := block * compactStreamRestart; at < row; at++ {
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				p, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				s, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				prefix, suffix = int(p), int(s)
			}
			dst = dst[:start+prefix]
			dst = append(dst, v.data[cursor:cursor+suffix]...)
			cursor += suffix
		}
		return dst, true
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		value := base + int64(compactReadBits(v.data[8:], row*int(v.width), int(v.width)))
		return AppendCanonicalInt(dst, value), true
	case compactStreamDelta:
		value := int64(0)
		if decoded, ok := v.restartInteger(row, 0); ok {
			value = decoded
		} else {
			return dst, false
		}
		return AppendCanonicalInt(dst, value), true
	case compactStreamDeltaPack:
		value, ok := v.packedDeltaInteger(row)
		if !ok {
			return dst, false
		}
		return AppendCanonicalInt(dst, value), true
	case compactStreamDate:
		base := int32(binary.LittleEndian.Uint32(v.data))
		value := base + int32(compactReadBits(v.data[4:], row*int(v.width), int(v.width)))
		return appendCompactDate(dst, value), true
	case compactStreamPrefixInt, compactStreamRankAffine:
		value, ok := v.prefixInteger(row)
		if !ok {
			return dst, false
		}
		return v.appendPrefixInteger(dst, value)
	case compactStreamAlphabet:
		return v.appendAlphabetValue(dst, row)
	case compactStreamStructural:
		if out, handled, ok := appendStructuralFSSTQuotedAdmitted(dst, v.data, row); handled {
			if !ok {
				return out[:start], false
			}
			return out, true
		}
		var col StructuralColumn
		if err := openStructuralColumnInto(&col, v.data, false); err != nil {
			return dst[:start], false
		}
		quoted := col.kind != StructuralALP && col.kind != StructuralVRT1
		if quoted {
			dst = append(dst, '"')
		}
		var err error
		if dst, err = col.DecodeRow(dst, row); err != nil {
			return dst[:start], false
		}
		if quoted {
			dst = append(dst, '"')
		}
		return dst, true
	case compactStreamDictFSST:
		if v.dict == nil {
			return dst[:start], false
		}
		var col TableDictFSSTColumn
		if !v.dict.openFSSTColumnAdmitted(v.data, &col) {
			return dst[:start], false
		}
		dst = append(dst, '"')
		var err error
		if dst, err = col.DecodeRowInto(dst, row); err != nil {
			return dst[:start], false
		}
		return append(dst, '"'), true
	}
	return dst, false
}

func (v compactStreamView) appendAlphabetValue(dst []byte, row int) ([]byte, bool) {
	if v.kind != compactStreamAlphabet || row < 0 || row >= v.count {
		return dst, false
	}
	if _, _, _, ok := v.alphabetParts(); !ok {
		return dst, false
	}
	// Prime only the lengths preceding this row, then share the bounded
	// word/SIMD renderer with scans. A failed seek leaves the sentinel intact;
	// never re-enter random decoding through the sequential fallback.
	state := compactStreamSequentialState{next: -1}
	state.seek(&v, row)
	if state.next != row {
		return dst, false
	}
	return state.appendAlphabet(dst, &v, row)
}

// appendPrefixInteger appends the text of a stream of numbered names for one
// of its numbers.
func (v *compactStreamView) appendPrefixInteger(dst []byte, value int64) ([]byte, bool) {
	if value < 0 {
		return dst, false
	}
	prefix, _ := v.dictionaryEntry(0)
	suffix, _ := v.dictionaryEntry(1)
	if v.data[0]&1 != 0 {
		width := int(v.data[1])
		if width > 0 && width <= 20 {
			start := len(dst)
			total := len(prefix) + width + len(suffix)
			if cap(dst)-start < total {
				dst = slices.Grow(dst, total)
			}
			dst = dst[:start+total]
			copy(dst[start:], prefix)
			u := uint64(value)
			floor := start + len(prefix)
			pos := floor + width
			for pos-floor >= 2 {
				pair := u % 100
				u /= 100
				pos -= 2
				dst[pos] = canonicalDecimalPairs[pair*2]
				dst[pos+1] = canonicalDecimalPairs[pair*2+1]
			}
			if pos > floor {
				dst[floor] = byte('0' + u%10)
				u /= 10
			}
			if u != 0 {
				return dst[:start], false
			}
			copy(dst[floor+width:], suffix)
			return dst, true
		}
	}
	start := len(dst)
	dst = append(dst, prefix...)
	digits := len(dst)
	dst = strconv.AppendUint(dst, uint64(value), 10)
	if v.data[0]&1 != 0 {
		width := int(v.data[1])
		n := len(dst) - digits
		if n > width {
			return dst[:start], false
		}
		if n < width {
			gap := width - n
			dst = slices.Grow(dst, gap)[:digits+width]
			copy(dst[digits+gap:digits+width], dst[digits:digits+n])
			for at := digits; at < digits+gap; at++ {
				dst[at] = '0'
			}
		}
	}
	return append(dst, suffix...), true
}

func (v compactStreamView) prefixInteger(row int) (int64, bool) {
	if v.kind != compactStreamPrefixInt {
		return v.rankAffineInteger(row)
	}
	if row < 0 || row >= v.count || len(v.data) < 2 {
		return 0, false
	}
	if v.data[0]&2 == 0 {
		if v.data[0]&4 != 0 {
			return v.packedDeltaIntegerAt(row, 2)
		}
		return v.restartInteger(row, 2)
	}
	if len(v.data) != 18 {
		return 0, false
	}
	first := int64(binary.LittleEndian.Uint64(v.data[2:]))
	delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
	return first + int64(row)*delta, true
}

func (v compactStreamView) findPrefixInteger(needle []byte) (int, bool) {
	if v.kind != compactStreamPrefixInt || v.count == 0 {
		return 0, false
	}
	parsed, ok := parseCompactPrefixInt(needle)
	if !ok {
		return 0, false
	}
	prefix, _ := v.dictionaryEntry(0)
	suffix, _ := v.dictionaryEntry(1)
	if !bytes.Equal(parsed.prefix, prefix) || !bytes.Equal(parsed.suffix, suffix) ||
		v.data[0]&1 != 0 && parsed.width != int(v.data[1]) ||
		v.data[0]&1 == 0 && !parsed.canonical {
		return 0, false
	}
	if v.data[0]&2 != 0 {
		first := int64(binary.LittleEndian.Uint64(v.data[2:]))
		delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
		value := int64(parsed.value)
		if delta == 0 {
			return 0, value == first
		}
		difference := value - first
		if difference%delta != 0 {
			return 0, false
		}
		row := difference / delta
		return int(row), row >= 0 && row < int64(v.count)
	}
	// Rows are in byte order. Binary-search the absolute restart heads, then
	// decode one block in row order, as findRestartKey does for the other
	// restart codecs. Admission guarantees the affixes hold no digit and every
	// value is nonnegative and fits its width, so a fixed-width stream orders
	// numerically and a variable-width one by canonical spelling.
	order := compactPrefixIntOrder{
		want: parsed.value, digits: parsed.width,
		spelled:     v.data[0]&1 == 0,
		suffixBelow: len(suffix) == 0 || suffix[0] < '0',
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	if len(v.data) < 2+4*blocks {
		return 0, false
	}
	loBlock, hiBlock := 0, blocks
	for loBlock < hiBlock {
		mid := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(v.data[2+mid*4:]))
		if cursor < 0 || len(v.data)-cursor < 8 {
			return 0, false
		}
		cmp := order.compare(binary.LittleEndian.Uint64(v.data[cursor:]))
		if cmp == 0 {
			return mid * compactStreamRestart, true
		}
		if cmp < 0 {
			loBlock = mid + 1
		} else {
			hiBlock = mid
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	block := loBlock - 1
	rowStart := block * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.count)
	cursor := int(binary.LittleEndian.Uint32(v.data[2+block*4:]))
	value := binary.LittleEndian.Uint64(v.data[cursor:])
	cursor += 8
	if v.data[0]&4 != 0 {
		if cursor >= len(v.data) {
			return 0, false
		}
		width := int(v.data[cursor])
		deltas := v.data[cursor+1:]
		if width > 64 || len(deltas)*8 < (rowEnd-rowStart-1)*width {
			return 0, false
		}
		for row := rowStart + 1; row < rowEnd; row++ {
			u := compactReadBits(deltas, (row-rowStart-1)*width, width)
			value += uint64(int64(u>>1) ^ -int64(u&1))
			cmp := order.compare(value)
			if cmp == 0 {
				return row, true
			}
			if cmp > 0 {
				return 0, false
			}
		}
		return 0, false
	}
	for row := rowStart + 1; row < rowEnd; row++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok {
			return 0, false
		}
		cursor += n
		value += uint64(int64(u>>1) ^ -int64(u&1))
		cmp := order.compare(value)
		if cmp == 0 {
			return row, true
		}
		if cmp > 0 {
			return 0, false
		}
	}
	return 0, false
}

// compactPow10 holds every power of ten a uint64 can represent.
var compactPow10 = [20]uint64{
	1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

// compactDecimalDigits is the length of value's canonical decimal spelling.
func compactDecimalDigits(value uint64) int {
	// bits*1233>>12 is floor(log10(2^bits)): the answer or one below it.
	// value|1 spells zero with one digit like one; it changes no other
	// answer because every power of ten from 10 up is even.
	guess := bits.Len64(value|1) * 1233 >> 12
	if value|1 < compactPow10[guess] {
		return guess
	}
	return guess + 1
}

// compactPrefixIntOrder compares stored values of one prefix-integer stream
// with a needle's value, as the byte order of the spelled keys would. All
// keys share the prefix and the suffix, and neither holds a digit.
type compactPrefixIntOrder struct {
	want   uint64
	digits int
	// spelled selects canonical-spelling order (a variable-width stream);
	// otherwise every row has one zero-padded width and orders numerically.
	spelled bool
	// suffixBelow reports that the byte after a shorter digit run sorts
	// below any digit: the suffix is empty or starts below '0'.
	suffixBelow bool
}

// compare returns -1, 0 or +1 as the key spelling value sorts before, equal
// to or after the needle. Equal digit counts compare numerically. Otherwise
// the shorter run compares with the longer one's leading digits; on a tie the
// shorter key's next byte is the suffix's first byte (or its end) against a
// digit of the longer key, so "13" sorts before "2" and "1" before "10".
func (o compactPrefixIntOrder) compare(value uint64) int {
	if !o.spelled {
		return compactCompareUint(value, o.want)
	}
	digits := compactDecimalDigits(value)
	switch {
	case digits == o.digits:
		return compactCompareUint(value, o.want)
	case digits < o.digits:
		if cmp := compactCompareUint(value, o.want/compactPow10[o.digits-digits]); cmp != 0 {
			return cmp
		}
		if o.suffixBelow {
			return -1
		}
		return 1
	default:
		if cmp := compactCompareUint(value/compactPow10[digits-o.digits], o.want); cmp != 0 {
			return cmp
		}
		if o.suffixBelow {
			return 1
		}
		return -1
	}
}

func compactCompareUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// prefixIntAffixesValid enforces the writer's grammar for the shared prefix
// and suffix: the integer is the key's only digit run, so neither affix holds
// a digit. Point lookup parses a needle the same way and relies on it.
func (v compactStreamView) prefixIntAffixesValid() bool {
	if len(v.dictDir) != 4 {
		return false
	}
	for id := range 2 {
		affix, ok := v.dictionaryEntry(id)
		if !ok {
			return false
		}
		for _, b := range affix {
			if b >= '0' && b <= '9' {
				return false
			}
		}
	}
	return true
}

// prefixIntValueValid reports whether a decoded value has a key spelling the
// writer could have produced: nonnegative, and at most the declared digits of
// a fixed-width stream. A variable-width value is spelled canonically, so
// nonnegative is its whole condition.
func (v compactStreamView) prefixIntValueValid(value int64) bool {
	return value >= 0 &&
		(v.data[0]&1 == 0 || compactDecimalDigits(uint64(value)) <= int(v.data[1]))
}

// prefixIntLinearValuesValid admits a linear descriptor whose every row is a
// valid value. The rows are monotone, so the endpoints bound them all.
func (v compactStreamView) prefixIntLinearValuesValid() bool {
	if v.count == 0 {
		return true
	}
	first := int64(binary.LittleEndian.Uint64(v.data[2:]))
	if !v.prefixIntValueValid(first) {
		return false
	}
	if v.count == 1 {
		return true
	}
	step := int64(binary.LittleEndian.Uint64(v.data[10:]))
	steps := int64(v.count - 1)
	if step > 0 && step > (math.MaxInt64-first)/steps ||
		step < 0 && (step == math.MinInt64 || -step > first/steps) {
		return false
	}
	return v.prefixIntValueValid(first + step*steps)
}

// prefixIntValuesValid decodes every row of an already bounds-checked
// restart stream, packed or varint, and admits each value.
func (v compactStreamView) prefixIntValuesValid() bool {
	packed := v.data[0]&4 != 0
	for blockFirst := 0; blockFirst < v.count; blockFirst += compactStreamRestart {
		last := min(blockFirst+compactStreamRestart, v.count)
		cursor := int(binary.LittleEndian.Uint32(v.data[2+blockFirst/compactStreamRestart*4:]))
		value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		cursor += 8
		if !v.prefixIntValueValid(value) {
			return false
		}
		width := 0
		if packed {
			width = int(v.data[cursor])
			cursor++
		}
		for row := blockFirst + 1; row < last; row++ {
			var u uint64
			if packed {
				u = compactReadBits(v.data[cursor:], (row-blockFirst-1)*width, width)
			} else {
				var n int
				u, n, _ = readCompactUvarint(v.data[cursor:])
				cursor += n
			}
			value += int64(u>>1) ^ -int64(u&1)
			if !v.prefixIntValueValid(value) {
				return false
			}
		}
	}
	return true
}

func (v compactStreamView) restartInteger(row, prefix int) (int64, bool) {
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	if len(v.data)-cursor < 8 {
		return 0, false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	cursor += 8
	for at := block * compactStreamRestart; at < row; at++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok {
			return 0, false
		}
		cursor += n
		value += int64(u>>1) ^ -int64(u&1)
	}
	return value, true
}

func (v compactStreamView) packedDeltaInteger(row int) (int64, bool) {
	if v.kind != compactStreamDeltaPack || row < 0 || row >= v.count {
		return 0, false
	}
	return v.packedDeltaIntegerAt(row, 0)
}

func (v compactStreamView) packedDeltaIntegerAt(row, prefix int) (int64, bool) {
	if row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	width := int(v.data[cursor+8])
	steps := row - block*compactStreamRestart
	if steps == 0 || width == 0 {
		return value, true
	}
	return decodePackedDeltaSteps(value, v.data[cursor+9:], width, steps), true
}

// prefixIntegerArithmeticDomain admits the exact linear PrefixInt descriptor
// whose rows can be evaluated as nonnegative signed integers. It deliberately
// does not inspect dictionary affixes or fixed-width padding: spelling
// equality has already checked those, while numeric equality applies stricter
// bare/no-padding admission below. PrefixInt admission already refuses a
// descriptor with a row outside this domain; the check is repeated here so the
// arithmetic lanes stay safe on a view that skipped admission.
func (v compactStreamView) prefixIntegerArithmeticDomain() (first, step int64, supported bool) {
	if v.kind != compactStreamPrefixInt || v.count < 0 || len(v.data) != 18 ||
		(v.data[0] != 2 && v.data[0] != 3) ||
		v.data[0] == 3 && v.data[1] == 0 {
		return 0, 0, false
	}
	const maxInt64Value = uint64(1<<63 - 1)
	firstBits := binary.LittleEndian.Uint64(v.data[2:])
	if firstBits > maxInt64Value {
		return 0, 0, false
	}
	first = int64(firstBits)
	step = int64(binary.LittleEndian.Uint64(v.data[10:]))
	if v.count > 1 {
		steps := uint64(v.count - 1)
		if step > 0 {
			if uint64(step) > (maxInt64Value-uint64(first))/steps {
				return 0, 0, false
			}
		} else if step < 0 {
			if step == -1<<63 || uint64(-step) > uint64(first)/steps {
				return 0, 0, false
			}
		}
	}
	if v.data[0] == 3 {
		width := int(v.data[1])
		if width <= 0 || width > 19 {
			return 0, 0, false
		}
	}
	return first, step, true
}

// barePrefixIntegerArithmetic adds the numeric lane's stricter admission to
// the shared arithmetic-domain proof: both dictionary entries must be empty,
// and fixed-width endpoints must already have their declared canonical width.
// Monotonicity then proves that no row relies on zero padding.
func (v compactStreamView) barePrefixIntegerArithmetic() (first, step int64, supported bool) {
	if v.kind != compactStreamPrefixInt || v.dictCount != 2 || len(v.dictDir) != 4 {
		return 0, 0, false
	}
	prefix, prefixOK := v.dictionaryEntry(0)
	suffix, suffixOK := v.dictionaryEntry(1)
	if !prefixOK || !suffixOK || len(prefix) != 0 || len(suffix) != 0 {
		return 0, 0, false
	}
	first, step, supported = v.prefixIntegerArithmeticDomain()
	if !supported {
		return 0, 0, false
	}
	if v.data[0] == 3 && v.count > 0 {
		width := int(v.data[1])
		last := first
		if v.count > 1 {
			last += step * int64(v.count-1)
		}
		if canonicalIntRenderedLen(first) != width ||
			canonicalIntRenderedLen(last) != width {
			return 0, 0, false
		}
	}
	return first, step, true
}

func countPrefixIntegerArithmetic(first, step int64, count int, needle int64) int {
	if count <= 0 || needle < 0 {
		return 0
	}
	if step == 0 {
		if needle == first {
			return count
		}
		return 0
	}
	if step > 0 {
		if needle < first {
			return 0
		}
		difference := uint64(needle - first)
		stepMagnitude := uint64(step)
		if difference%stepMagnitude != 0 {
			return 0
		}
		row := difference / stepMagnitude
		if row < uint64(count) {
			return 1
		}
		return 0
	}
	if needle > first {
		return 0
	}
	difference := uint64(first - needle)
	stepMagnitude := uint64(-step)
	if difference%stepMagnitude != 0 {
		return 0
	}
	row := difference / stepMagnitude
	if row < uint64(count) {
		return 1
	}
	return 0
}

// countBarePrefixIntegerEqual answers a valid bare arithmetic PrefixInt with
// the same exact arithmetic used by its encoder. A nonzero step has at most
// one match, so the quotient check avoids reconstructing every row; a zero
// step is the valid constant-stream case.
func (v compactStreamView) countBarePrefixIntegerEqual(needle int64) (matched int, supported bool) {
	first, step, supported := v.barePrefixIntegerArithmetic()
	if !supported {
		return 0, false
	}
	return countPrefixIntegerArithmetic(first, step, v.count, needle), true
}

// countIntegerEqual answers exact integer equality without formatting values
// back into JSON. FOR compares packed offsets, delta streams consume every
// restart and varint in row order, and a bare arithmetic PrefixInt uses its
// checked first/step descriptor directly.
func (v compactStreamView) countIntegerEqual(needle int64) (matched int, supported bool) {
	switch v.kind {
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		delta := uint64(needle) - uint64(base)
		if v.width < 64 {
			limit := uint64(1) << v.width
			if needle < base || delta >= limit {
				// An impossible packed value preserves the full encoded-row scan
				// for an out-of-range predicate without a separate branch per row.
				delta = limit
			}
		} else if needle < base {
			// A 64-bit packed lane has no impossible sentinel. Keep this rare
			// boundary on the general path rather than claiming a scan we did
			// not perform.
			return 0, false
		}
		return countCompactPackedEqual(
			v.data[8:], v.count, int(v.width), delta,
		), true
	case compactStreamDelta:
		restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
		cursor := 4 * restarts
		var value int64
		for row := 0; row < v.count; row++ {
			if row%compactStreamRestart == 0 {
				value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
				cursor += 8
			} else {
				u, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if value == needle {
				matched++
			}
		}
		return matched, true
	case compactStreamDeltaPack:
		blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
		for block := 0; block < blocks; block++ {
			cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
			value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
			width := int(v.data[cursor+8])
			packed := v.data[cursor+9:]
			rows := min(compactStreamRestart, v.count-block*compactStreamRestart)
			if value == needle {
				matched++
			}
			for row := 1; row < rows; row++ {
				u := compactReadBits(packed, (row-1)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
				if value == needle {
					matched++
				}
			}
		}
		return matched, true
	case compactStreamPrefixInt:
		return v.countBarePrefixIntegerEqual(needle)
	default:
		return 0, false
	}
}

func (v compactStreamView) validIntegerFORData() bool {
	if v.kind != compactStreamFOR || v.count < 0 || v.width > 64 || len(v.data) < 8 {
		return false
	}
	packedBytes := (uint64(v.count)*uint64(v.width) + 7) / 8
	return packedBytes == uint64(len(v.data)-8)
}

// countIntegerLess scans one exact FOR stream for values below an exclusive
// signed threshold. For widths below 64 the signed ordering lets us compare
// packed unsigned deltas directly; a threshold outside the representable
// range becomes an all-zero or all-one result without touching the data. A
// full-width or structurally valid wrapping FOR stream reconstructs each
// signed value in the scalar bounded reader.
func (v compactStreamView) countIntegerLess(needle int64) (matched int, supported bool) {
	if !v.validIntegerFORData() {
		return 0, false
	}
	base := int64(binary.LittleEndian.Uint64(v.data))
	// Writer-produced FOR streams choose the signed minimum as base, so a
	// sub-64-bit span cannot wrap. The admitted binary grammar does not depend
	// on writer provenance, though: reconstruct a structurally valid wrapped
	// span exactly instead of applying the ordinary unsigned-delta shortcut.
	limit := uint64(0)
	if v.width < 64 {
		limit = uint64(1) << v.width
	}
	wrapped := v.width > 0 && v.width < 64 &&
		base > int64(1<<63-1)-int64(limit-1)
	if v.width == 64 || wrapped {
		for row := 0; row < v.count; row++ {
			delta := compactReadBits(v.data[8:], row*int(v.width), int(v.width))
			value := int64(uint64(base) + delta)
			if value < needle {
				matched++
			}
		}
		return matched, true
	}
	if needle <= base {
		return 0, true
	}
	delta := uint64(needle) - uint64(base)
	if delta >= limit {
		return v.count, true
	}
	return countCompactPackedLess(v.data[8:], v.count, int(v.width), delta), true
}

func prefixIntegerOrderedMatch(
	first, step int64, row int, needle int64, op UnifiedIntegerOrder,
) bool {
	value := first + step*int64(row)
	switch op {
	case UnifiedIntegerLess:
		return value < needle
	case UnifiedIntegerLessEqual:
		return value <= needle
	case UnifiedIntegerGreater:
		return value > needle
	default:
		return value >= needle
	}
}

// countPrefixIntegerOrdered uses the checked arithmetic descriptor to find
// the one predicate boundary over ordinary shape ordinals. The domain proof
// makes the sequence monotone and keeps every endpoint/interior value inside
// the nonnegative signed range, so the binary search needs no signed division
// or ceiling arithmetic.
func countPrefixIntegerOrdered(
	first, step int64, count int, needle int64, op UnifiedIntegerOrder,
) int {
	if count <= 0 {
		return 0
	}
	if step == 0 {
		if prefixIntegerOrderedMatch(first, 0, 0, needle, op) {
			return count
		}
		return 0
	}
	firstMatch := prefixIntegerOrderedMatch(first, step, 0, needle, op)
	lastMatch := prefixIntegerOrderedMatch(first, step, count-1, needle, op)
	if firstMatch == lastMatch {
		if firstMatch {
			return count
		}
		return 0
	}
	lo, hi := 0, count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if prefixIntegerOrderedMatch(first, step, mid, needle, op) == firstMatch {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if firstMatch {
		return lo
	}
	return count - lo
}

func (v compactStreamView) countPrefixIntegerOrdered(
	needle int64, op UnifiedIntegerOrder,
) (matched int, supported bool) {
	first, step, supported := v.barePrefixIntegerArithmetic()
	if !supported {
		return 0, false
	}
	return countPrefixIntegerOrdered(first, step, v.count, needle, op), true
}

// countIntegerOrdered uses the exact less-than scan for FOR streams and a
// checked monotone ordinal boundary for bare PrefixInt streams. The FOR
// boundary checks avoid overflowing MinInt64/MaxInt64; complements are taken
// only after a complete exact scan.
func (v compactStreamView) countIntegerOrdered(
	needle int64, op UnifiedIntegerOrder,
) (matched int, supported bool) {
	if !validUnifiedIntegerOrder(op) {
		return 0, false
	}
	if v.kind == compactStreamPrefixInt {
		return v.countPrefixIntegerOrdered(needle, op)
	}
	const maxInt64Value = int64(1<<63 - 1)
	switch op {
	case UnifiedIntegerLess:
		return v.countIntegerLess(needle)
	case UnifiedIntegerLessEqual:
		if needle == maxInt64Value {
			if !v.validIntegerFORData() {
				return 0, false
			}
			return v.count, true
		}
		return v.countIntegerLess(needle + 1)
	case UnifiedIntegerGreater:
		if needle == maxInt64Value {
			if !v.validIntegerFORData() {
				return 0, false
			}
			return 0, true
		}
		matched, supported = v.countIntegerLess(needle + 1)
		return v.count - matched, supported
	case UnifiedIntegerGreaterEqual:
		matched, supported = v.countIntegerLess(needle)
		return v.count - matched, supported
	default:
		return 0, false
	}
}

// countIntegerInterval scans one exact FOR stream for the normalized signed
// interval [interval.Lower, interval.Upper). The packed lane is decoded once
// and both bounds are intersected by countCompactPackedBetween. Full-width or
// wrapping FOR streams use exact wrapped reconstruction because their
// unsigned deltas do not preserve signed ordering.
func (v compactStreamView) countIntegerInterval(
	interval UnifiedIntegerInterval,
) (matched int, supported bool) {
	if v.kind == compactStreamPrefixInt {
		first, step, supported := v.barePrefixIntegerArithmetic()
		if !supported {
			return 0, false
		}
		if v.count == 0 || !interval.UpperUnbounded && interval.Upper <= interval.Lower {
			return 0, true
		}
		matched = countPrefixIntegerOrdered(
			first, step, v.count, interval.Lower, UnifiedIntegerGreaterEqual,
		)
		if interval.UpperUnbounded {
			return matched, true
		}
		upper := countPrefixIntegerOrdered(
			first, step, v.count, interval.Upper, UnifiedIntegerGreaterEqual,
		)
		return matched - upper, true
	}
	if !v.validIntegerFORData() {
		return 0, false
	}
	if !interval.UpperUnbounded && interval.Upper <= interval.Lower {
		return 0, true
	}
	base := int64(binary.LittleEndian.Uint64(v.data))
	limit := uint64(0)
	if v.width < 64 {
		limit = uint64(1) << v.width
	}
	wrapped := v.width > 0 && v.width < 64 &&
		base > int64(1<<63-1)-int64(limit-1)
	if v.width == 64 || wrapped {
		for row := 0; row < v.count; row++ {
			delta := compactReadBits(v.data[8:], row*int(v.width), int(v.width))
			value := int64(uint64(base) + delta)
			if value >= interval.Lower &&
				(interval.UpperUnbounded || value < interval.Upper) {
				matched++
			}
		}
		return matched, true
	}

	lower := uint64(0)
	if interval.Lower > base {
		lower = uint64(interval.Lower) - uint64(base)
	}
	if lower >= limit {
		return 0, true
	}
	upper := limit
	if !interval.UpperUnbounded && interval.Upper > base {
		upper = uint64(interval.Upper) - uint64(base)
		if upper > limit {
			upper = limit
		}
	} else if !interval.UpperUnbounded {
		return 0, true
	}
	if upper <= lower {
		return 0, true
	}
	return countCompactPackedBetween(v.data[8:], v.count, int(v.width), lower, upper), true
}

// countSpellingEqual scans one complete scalar stream for an exact canonical
// JSON spelling. scratch is retained by the caller for front-coded values so
// repeated scans remain allocation-free.
func (v compactStreamView) countSpellingEqual(
	needle, scratch []byte,
) (matched int, out []byte, supported bool) {
	switch v.kind {
	case compactStreamDictionary:
		matched, supported = v.countDictionaryEqual(needle)
		return matched, scratch, supported
	case compactStreamFront:
		matched, scratch = v.countFrontEqual(needle, scratch, false)
		return matched, scratch, true
	case compactStreamAlphabet:
		matched, scratch = v.countAlphabetEqual(needle, scratch)
		return matched, scratch, true
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack:
		value, ok := CanonicalIntValue(needle)
		if !ok {
			return 0, scratch, false
		}
		matched, supported = v.countIntegerEqual(value)
		return matched, scratch, supported
	case compactStreamDate:
		ordinal, ok := compactDateOrdinal(needle)
		if !ok {
			return 0, scratch, false
		}
		base := int32(binary.LittleEndian.Uint32(v.data))
		delta := uint64(uint32(ordinal - base))
		limit := uint64(1) << v.width
		if ordinal < base || delta >= limit {
			delta = limit
		}
		return countCompactPackedEqual(
			v.data[4:], v.count, int(v.width), delta,
		), scratch, true
	case compactStreamPrefixInt:
		matched, supported = v.countPrefixIntegerEqual(needle)
		return matched, scratch, supported
	case compactStreamStructural:
		if len(needle) < 2 || needle[0] != '"' || needle[len(needle)-1] != '"' {
			return 0, scratch, false
		}
		var col StructuralColumn
		if err := openStructuralColumnInto(&col, v.data, false); err != nil || col.kind != StructuralTimestamp {
			return 0, scratch, false
		}
		nanos, sep, frac, suffix, ok := parseTimestampStrict(needle[1 : len(needle)-1])
		if !ok {
			return 0, scratch, false
		}
		if sep != col.tsSep || frac != col.tsFrac || !bytes.Equal(suffix, col.tsSuffix) {
			return 0, scratch, true
		}
		cnt, err := col.CountTimestampEqual(nanos)
		if err != nil {
			return 0, scratch, false
		}
		return cnt, scratch, true
	default:
		return 0, scratch, false
	}
}

// countNumberEqual scans one complete scalar stream with exact JSON decimal
// semantics. ids is reusable dictionary-match storage owned by the filter.
func (v compactStreamView) countNumberEqual(
	needle []byte,
	needleInt int64,
	needleIsInt bool,
	scratch []byte,
	ids []uint64,
) (matched int, out []byte, outIDs []uint64, supported bool) {
	switch v.kind {
	case compactStreamDictionary:
		words := (v.dictCount + 63) / 64
		ids = slices.Grow(ids[:0], words)[:words]
		clear(ids)
		for id := 0; id < v.dictCount; id++ {
			value, _ := v.dictionaryEntry(id)
			if compactJSONNumberEqual(value, needle) {
				ids[id>>6] |= uint64(1) << (id & 63)
			}
		}
		for row := 0; row < v.count; row++ {
			id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
			if ids[id>>6]&(uint64(1)<<(id&63)) != 0 {
				matched++
			}
		}
		return matched, scratch, ids, true
	case compactStreamFront:
		matched, scratch = v.countFrontEqual(needle, scratch, true)
		return matched, scratch, ids, true
	case compactStreamAlphabet:
		matched, scratch = v.countAlphabetNumberEqual(needle, scratch)
		return matched, scratch, ids, true
	case compactStreamFOR:
		if needleIsInt {
			matched, supported = v.countIntegerEqual(needleInt)
			return matched, scratch, ids, supported
		}
		base := int64(binary.LittleEndian.Uint64(v.data))
		_, supported = v.countIntegerEqual(base)
		return 0, scratch, ids, supported
	case compactStreamDelta, compactStreamDeltaPack:
		if needleIsInt {
			matched, supported = v.countIntegerEqual(needleInt)
			return matched, scratch, ids, supported
		}
		_, supported = v.countIntegerEqual(0)
		return 0, scratch, ids, supported
	case compactStreamPrefixInt:
		if !needleIsInt {
			_, _, supported = v.barePrefixIntegerArithmetic()
			return 0, scratch, ids, supported
		}
		matched, supported = v.countBarePrefixIntegerEqual(needleInt)
		return matched, scratch, ids, supported
	default:
		return 0, scratch, ids, false
	}
}

func compactJSONNumberEqual(value, needle []byte) bool {
	if len(value) == 0 ||
		(value[0] != '-' && (value[0] < '0' || value[0] > '9')) {
		return false
	}
	return jsoncmp.NumberEqual(value, needle)
}

func (v compactStreamView) countAlphabetEqual(
	needle, scratch []byte,
) (matched int, out []byte) {
	alphabet, prefix, suffix, _ := v.alphabetParts()
	var codes [256]uint8
	var admitted [256]bool
	for code, b := range alphabet {
		codes[b] = uint8(code)
		admitted[b] = true
	}
	possible := len(needle) >= len(prefix)+len(suffix) &&
		bytes.HasPrefix(needle, prefix) && bytes.HasSuffix(needle, suffix)
	var middle []byte
	if possible {
		middle = needle[len(prefix) : len(needle)-len(suffix)]
	}
	width := int(v.width)
	needleBytes := (len(middle)*width + 7) / 8
	scratch = slices.Grow(scratch[:0], needleBytes)[:needleBytes]
	clear(scratch)
	for at, b := range middle {
		if !admitted[b] {
			possible = false
			continue
		}
		compactPutBits(scratch, at*width, width, uint64(codes[b]))
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	for block := 0; block < blocks; block++ {
		base, lengths, bit, rows, lengthWidth := v.alphabetBlock(block)
		for row := range rows {
			length := base + compactReadBits(lengths, row*lengthWidth, lengthWidth)
			equal := possible && int(length) == len(middle) &&
				compactPackedBitsEqual(
					v.data, bit, scratch, int(length)*width,
				)
			if equal {
				matched++
			}
			bit += int(length) * width
		}
	}
	return matched, scratch
}

func compactPackedBitsEqual(data []byte, bit int, want []byte, nbits int) bool {
	wantAt := 0
	for nbits >= 64 {
		byteAt := bit >> 3
		shift := bit & 7
		got := binary.LittleEndian.Uint64(data[byteAt:]) >> shift
		if shift != 0 {
			got |= uint64(data[byteAt+8]) << (64 - shift)
		}
		if got != binary.LittleEndian.Uint64(want[wantAt:]) {
			return false
		}
		bit += 64
		wantAt += 8
		nbits -= 64
	}
	if nbits == 0 {
		return true
	}
	return compactReadBits(data, bit, nbits) ==
		compactReadBits(want[wantAt:], 0, nbits)
}

func (v compactStreamView) countAlphabetNumberEqual(
	needle, scratch []byte,
) (matched int, out []byte) {
	alphabet, prefix, suffix, _ := v.alphabetParts()
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	width := int(v.width)
	for block := 0; block < blocks; block++ {
		base, lengths, bit, rows, lengthWidth := v.alphabetBlock(block)
		for row := range rows {
			length := base + compactReadBits(lengths, row*lengthWidth, lengthWidth)
			fullLength := len(prefix) + int(length) + len(suffix)
			scratch = slices.Grow(scratch[:0], fullLength)[:fullLength]
			copy(scratch, prefix)
			middle := len(prefix)
			for char := 0; char < int(length); char++ {
				scratch[middle+char] = alphabet[int(compactReadBits(
					v.data, bit+char*width, width,
				))]
			}
			copy(scratch[middle+int(length):], suffix)
			if compactJSONNumberEqual(scratch, needle) {
				matched++
			}
			bit += int(length) * width
		}
	}
	return matched, scratch
}

func (v compactStreamView) countFrontEqual(
	needle, scratch []byte,
	numbersByValue bool,
) (matched int, out []byte) {
	restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
	cursor := 4 * restarts
	for row := 0; row < v.count; row++ {
		if row%compactStreamRestart == 0 {
			length, n, _ := readCompactUvarint(v.data[cursor:])
			cursor += n
			scratch = append(scratch[:0], v.data[cursor:cursor+int(length)]...)
			cursor += int(length)
		} else {
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				p, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				s, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				prefix, suffix = int(p), int(s)
			}
			scratch = append(scratch[:prefix], v.data[cursor:cursor+suffix]...)
			cursor += suffix
		}
		equal := bytes.Equal(scratch, needle)
		if numbersByValue {
			equal = compactJSONNumberEqual(scratch, needle)
		}
		if equal {
			matched++
		}
	}
	return matched, scratch
}

func (v compactStreamView) countPrefixIntegerEqual(needle []byte) (matched int, supported bool) {
	parsed, ok := parseCompactPrefixInt(needle)
	if !ok {
		return 0, false
	}
	prefix, _ := v.dictionaryEntry(0)
	suffix, _ := v.dictionaryEntry(1)
	if !bytes.Equal(parsed.prefix, prefix) || !bytes.Equal(parsed.suffix, suffix) ||
		v.data[0]&1 != 0 && parsed.width != int(v.data[1]) ||
		v.data[0]&1 == 0 && !parsed.canonical {
		return 0, false
	}
	want := int64(parsed.value)
	if v.data[0]&2 != 0 {
		if v.count >= compactStreamRestart {
			if first, delta, ok := v.prefixIntegerArithmeticDomain(); ok {
				return countPrefixIntegerArithmetic(first, delta, v.count, want), true
			}
		}
		first := int64(binary.LittleEndian.Uint64(v.data[2:]))
		delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
		for row := 0; row < v.count; row++ {
			if first+int64(row)*delta == want {
				matched++
			}
		}
		return matched, true
	}
	if v.data[0]&4 != 0 {
		blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
		for block := 0; block < blocks; block++ {
			cursor := int(binary.LittleEndian.Uint32(v.data[2+block*4:]))
			value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
			width := int(v.data[cursor+8])
			packed := v.data[cursor+9:]
			rows := min(compactStreamRestart, v.count-block*compactStreamRestart)
			if value == want {
				matched++
			}
			for row := 1; row < rows; row++ {
				u := compactReadBits(packed, (row-1)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
				if value == want {
					matched++
				}
			}
		}
		return matched, true
	}
	restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
	cursor := 2 + 4*restarts
	var value int64
	for row := 0; row < v.count; row++ {
		if row%compactStreamRestart == 0 {
			value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
			cursor += 8
		} else {
			u, n, _ := readCompactUvarint(v.data[cursor:])
			cursor += n
			value += int64(u>>1) ^ -int64(u&1)
		}
		if value == want {
			matched++
		}
	}
	return matched, true
}

// countDictionaryEqual performs a complete encoded-id scan. supported is
// false for non-dictionary streams; callers may decode those streams or take a
// generic comparison path. No row index, pruning metadata, or candidate list
// participates.
func (v compactStreamView) countDictionaryEqual(needle []byte) (matched int, supported bool) {
	if v.kind != compactStreamDictionary {
		return 0, false
	}
	id := -1
	for at := 0; at < v.dictCount; at++ {
		value, _ := v.dictionaryEntry(at)
		if bytes.Equal(value, needle) {
			id = at
			break
		}
	}
	if id < 0 {
		return 0, true
	}
	return countCompactPackedEqual(
		v.data, v.count, int(v.width), uint64(id),
	), true
}

// countCompactPackedEqual consumes every fixed-width dictionary id in lexical
// row order through one little-endian bit reservoir. Unlike compactReadBits,
// which is optimized for random access, this scan carries unused bits across
// rows and avoids recomputing a bit offset and crossing bytes from scratch for
// every value. Padding after count is deliberately ignored.
func countCompactPackedEqual(
	data []byte,
	count, width int,
	want uint64,
) (matched int) {
	if count <= 0 || width < 0 || width > 64 {
		return 0
	}
	if width == 0 {
		if want == 0 {
			return count
		}
		return 0
	}
	if width == 7 {
		return countCompactPacked7EqualImpl(data, count, want)
	}
	if width == 8 {
		return countCompactPacked8EqualImpl(data, count, want)
	}
	if width == 10 {
		return countCompactPacked10EqualImpl(data, count, want)
	}
	if width == 16 {
		return countCompactPacked16EqualImpl(data, count, want)
	}
	if width > 56 {
		for row := 0; row < count; row++ {
			if compactReadBits(data, row*width, width) == want {
				matched++
			}
		}
		return matched
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available := 0
	cursor := 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		if reservoir&mask == want {
			matched++
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// countCompactPackedLess counts packed unsigned lanes below an exclusive
// threshold. The caller handles thresholds outside the lane's representable
// range, so the SIMD entry points only need to compare ordinary lane values.
// Keeping this operation separate from equality lets ordered FOR predicates
// derive all four SQL operators from one exact threshold scan.
func countCompactPackedLess(
	data []byte,
	count, width int,
	threshold uint64,
) (matched int) {
	if count <= 0 || width < 0 || width > 64 || threshold == 0 {
		return 0
	}
	if width == 0 {
		return count
	}
	if width < 64 && threshold >= uint64(1)<<uint(width) {
		return count
	}
	switch width {
	case 7:
		return countCompactPacked7LessImpl(data, count, threshold)
	case 8:
		return countCompactPacked8LessImpl(data, count, threshold)
	case 10:
		return countCompactPacked10LessImpl(data, count, threshold)
	case 16:
		return countCompactPacked16LessImpl(data, count, threshold)
	}
	if width > 56 {
		for row := 0; row < count; row++ {
			if compactReadBits(data, row*width, width) < threshold {
				matched++
			}
		}
		return matched
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available := 0
	cursor := 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		if reservoir&mask < threshold {
			matched++
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// countCompactPackedBetween counts packed unsigned lanes in the half-open
// interval [lower, upper). The caller has already normalized the signed FOR
// bounds and established that both endpoints fit the lane domain. Empty and
// whole-domain intervals are answered without touching the data; one-sided
// intervals reuse the existing SIMD less-than counter, while finite intervals
// dispatch to a fused counter that decodes each packed lane once.
func countCompactPackedBetween(
	data []byte,
	count, width int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || width < 0 || width > 64 || upper <= lower {
		return 0
	}
	if width == 0 {
		if lower == 0 && upper > 0 {
			return count
		}
		return 0
	}
	if width < 64 {
		limit := uint64(1) << uint(width)
		if lower >= limit {
			return 0
		}
		if upper > limit {
			upper = limit
		}
		if upper <= lower {
			return 0
		}
		if lower == 0 {
			return countCompactPackedLess(data, count, width, upper)
		}
		if upper == limit {
			return count - countCompactPackedLess(data, count, width, lower)
		}
	}
	if width == 64 {
		// Full-width intervals are not used by the strict packed FOR lane, but
		// retain an exact bounded fallback for direct codec callers.
		for row := 0; row < count; row++ {
			value := compactReadBits(data, row*width, width)
			if value >= lower && value < upper {
				matched++
			}
		}
		return matched
	}
	switch width {
	case 7:
		return countCompactPacked7BetweenImpl(data, count, lower, upper)
	case 8:
		return countCompactPacked8BetweenImpl(data, count, lower, upper)
	case 10:
		return countCompactPacked10BetweenImpl(data, count, lower, upper)
	case 16:
		return countCompactPacked16BetweenImpl(data, count, lower, upper)
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available := 0
	cursor := 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		value := reservoir & mask
		if value >= lower && value < upper {
			matched++
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// Byte-aligned widths compare whole 64-bit words via branchless SWAR without
// a bit reservoir. Keep the full uint64 needle so out-of-range values return
// zero without matching.
func countCompactPacked8EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0xff {
		return 0
	}
	data = data[:count]
	wantRep := want * 0x0101010101010101
	const low7 = uint64(0x7f7f7f7f7f7f7f7f)
	const hi1 = uint64(0x8080808080808080)
	row := 0
	for ; row+8 <= count; row += 8 {
		x := binary.LittleEndian.Uint64(data[row:]) ^ wantRep
		z := ((x & low7) + low7) | x
		matched += bits.OnesCount64(^z & hi1)
	}
	wantB := byte(want)
	for ; row < count; row++ {
		if data[row] == wantB {
			matched++
		}
	}
	return matched
}

func countCompactPacked16EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0xffff {
		return 0
	}
	data = data[:count*2]
	wantRep := want * 0x0001000100010001
	const low15 = uint64(0x7fff7fff7fff7fff)
	const hi1 = uint64(0x8000800080008000)
	row := 0
	for ; row+4 <= count; row += 4 {
		x := binary.LittleEndian.Uint64(data[row*2:]) ^ wantRep
		z := ((x & low15) + low15) | x
		matched += bits.OnesCount64(^z & hi1)
	}
	wantU := uint16(want)
	for ; row < count; row++ {
		if binary.LittleEndian.Uint16(data[row*2:]) == wantU {
			matched++
		}
	}
	return matched
}

func countCompactPacked8LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0xff {
		return count
	}
	data = data[:count]
	t := byte(threshold)
	row := 0
	for ; row+4 <= count; row += 4 {
		if data[row] < t {
			matched++
		}
		if data[row+1] < t {
			matched++
		}
		if data[row+2] < t {
			matched++
		}
		if data[row+3] < t {
			matched++
		}
	}
	for ; row < count; row++ {
		if data[row] < t {
			matched++
		}
	}
	return matched
}

func countCompactPacked16LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0xffff {
		return count
	}
	data = data[:count*2]
	t := uint16(threshold)
	row := 0
	for ; row+4 <= count; row += 4 {
		w := binary.LittleEndian.Uint64(data[row*2:])
		if uint16(w) < t {
			matched++
		}
		if uint16(w>>16) < t {
			matched++
		}
		if uint16(w>>32) < t {
			matched++
		}
		if uint16(w>>48) < t {
			matched++
		}
	}
	for ; row < count; row++ {
		if binary.LittleEndian.Uint16(data[row*2:]) < t {
			matched++
		}
	}
	return matched
}

func countCompactPacked8BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0xff {
		return 0
	}
	if upper > 0x100 {
		upper = 0x100
	}
	data = data[:count]
	lo := byte(lower)
	span := upper - lower
	for row := 0; row < count; row++ {
		if uint64(data[row]-lo) < span {
			matched++
		}
	}
	return matched
}

func countCompactPacked16BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0xffff {
		return 0
	}
	if upper > 0x10000 {
		upper = 0x10000
	}
	data = data[:count*2]
	lo := uint16(lower)
	span := uint32(upper - lower)
	row := 0
	for ; row+4 <= count; row += 4 {
		w := binary.LittleEndian.Uint64(data[row*2:])
		if uint32(uint16(w)-lo) < span {
			matched++
		}
		if uint32(uint16(w>>16)-lo) < span {
			matched++
		}
		if uint32(uint16(w>>32)-lo) < span {
			matched++
		}
		if uint32(uint16(w>>48)-lo) < span {
			matched++
		}
	}
	for ; row < count; row++ {
		if uint32(binary.LittleEndian.Uint16(data[row*2:])-lo) < span {
			matched++
		}
	}
	return matched
}

// Eight 7-bit ids occupy exactly seven bytes. This width is common for
// low-cardinality columns with 65-128 values, and SWAR tests all eight lanes
// in parallel with zero branches.
func countCompactPacked7EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0x7f {
		return 0
	}
	const (
		mul7 = uint64(1 | 1<<7 | 1<<14 | 1<<21 | 1<<28 | 1<<35 | 1<<42 | 1<<49)
		low6 = uint64(0x3f) * mul7
		bit6 = uint64(0x40) * mul7
	)
	wantRep := want * mul7
	row := 0
	cursor := 0
	for ; row+8 <= count && cursor+8 <= len(data); row, cursor = row+8, cursor+7 {
		x := binary.LittleEndian.Uint64(data[cursor:]) ^ wantRep
		z := ((x & low6) + low6) | x
		matched += bits.OnesCount64(^z & bit6)
	}
	for ; row+8 <= count; row, cursor = row+8, cursor+7 {
		packed := uint64(data[cursor]) |
			uint64(data[cursor+1])<<8 |
			uint64(data[cursor+2])<<16 |
			uint64(data[cursor+3])<<24 |
			uint64(data[cursor+4])<<32 |
			uint64(data[cursor+5])<<40 |
			uint64(data[cursor+6])<<48
		x := packed ^ wantRep
		z := ((x & low6) + low6) | x
		matched += bits.OnesCount64(^z & bit6)
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*7, 7) == want {
			matched++
		}
	}
	return matched
}

// countCompactPacked7LessScalar consumes eight 7-bit lanes per seven-byte
// group. It is also the short-input and portable oracle for the SIMD lane.
func countCompactPacked7LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0x7f {
		return count
	}
	row := 0
	cursor := 0
	for ; row+8 <= count; row, cursor = row+8, cursor+7 {
		var packed uint64
		if cursor+8 <= len(data) {
			packed = binary.LittleEndian.Uint64(data[cursor:])
		} else {
			packed = uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32 |
				uint64(data[cursor+5])<<40 |
				uint64(data[cursor+6])<<48
		}
		if packed&0x7f < threshold {
			matched++
		}
		if packed>>7&0x7f < threshold {
			matched++
		}
		if packed>>14&0x7f < threshold {
			matched++
		}
		if packed>>21&0x7f < threshold {
			matched++
		}
		if packed>>28&0x7f < threshold {
			matched++
		}
		if packed>>35&0x7f < threshold {
			matched++
		}
		if packed>>42&0x7f < threshold {
			matched++
		}
		if packed>>49&0x7f < threshold {
			matched++
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*7, 7) < threshold {
			matched++
		}
	}
	return matched
}

// countCompactPacked7BetweenScalar consumes eight 7-bit lanes per seven-byte
// group and applies both bounds while each packed word is decoded once.
func countCompactPacked7BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0x7f {
		return 0
	}
	if upper > 0x80 {
		upper = 0x80
	}
	span := upper - lower
	row := 0
	cursor := 0
	for ; row+8 <= count; row, cursor = row+8, cursor+7 {
		var packed uint64
		if cursor+8 <= len(data) {
			packed = binary.LittleEndian.Uint64(data[cursor:])
		} else {
			packed = uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32 |
				uint64(data[cursor+5])<<40 |
				uint64(data[cursor+6])<<48
		}
		if (packed&0x7f)-lower < span {
			matched++
		}
		if (packed>>7&0x7f)-lower < span {
			matched++
		}
		if (packed>>14&0x7f)-lower < span {
			matched++
		}
		if (packed>>21&0x7f)-lower < span {
			matched++
		}
		if (packed>>28&0x7f)-lower < span {
			matched++
		}
		if (packed>>35&0x7f)-lower < span {
			matched++
		}
		if (packed>>42&0x7f)-lower < span {
			matched++
		}
		if (packed>>49&0x7f)-lower < span {
			matched++
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*7, 7)-lower < span {
			matched++
		}
	}
	return matched
}

// Four 10-bit values occupy exactly five bytes. This is the ordinary packed
// width for integer ranges and dictionaries with 513-1024 distinct values.
func countCompactPacked10EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0x3ff {
		return 0
	}
	const (
		mul10 = uint64(1 | 1<<10 | 1<<20 | 1<<30)
		low9  = uint64(0x1ff) * mul10
		bit9  = uint64(0x200) * mul10
	)
	wantRep := want * mul10
	row := 0
	cursor := 0
	for ; row+4 <= count && cursor+8 <= len(data); row, cursor = row+4, cursor+5 {
		x := binary.LittleEndian.Uint64(data[cursor:]) ^ wantRep
		z := ((x & low9) + low9) | x
		matched += bits.OnesCount64(^z & bit9)
	}
	for ; row+4 <= count; row, cursor = row+4, cursor+5 {
		packed := uint64(data[cursor]) |
			uint64(data[cursor+1])<<8 |
			uint64(data[cursor+2])<<16 |
			uint64(data[cursor+3])<<24 |
			uint64(data[cursor+4])<<32
		x := packed ^ wantRep
		z := ((x & low9) + low9) | x
		matched += bits.OnesCount64(^z & bit9)
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*10, 10) == want {
			matched++
		}
	}
	return matched
}

// countCompactPacked10LessScalar consumes four 10-bit lanes per five-byte
// group. It deliberately keeps threshold as uint64 so direct tests can prove
// that an out-of-range threshold does not truncate into a false match.
func countCompactPacked10LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0x3ff {
		return count
	}
	row := 0
	cursor := 0
	for ; row+4 <= count; row, cursor = row+4, cursor+5 {
		var packed uint64
		if cursor+8 <= len(data) {
			packed = binary.LittleEndian.Uint64(data[cursor:])
		} else {
			packed = uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32
		}
		if packed&0x3ff < threshold {
			matched++
		}
		if packed>>10&0x3ff < threshold {
			matched++
		}
		if packed>>20&0x3ff < threshold {
			matched++
		}
		if packed>>30&0x3ff < threshold {
			matched++
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*10, 10) < threshold {
			matched++
		}
	}
	return matched
}

// countCompactPacked10BetweenScalar consumes four 10-bit lanes per five-byte
// group and applies both bounds to the decoded lanes.
func countCompactPacked10BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0x3ff {
		return 0
	}
	if upper > 0x400 {
		upper = 0x400
	}
	span := upper - lower
	row := 0
	cursor := 0
	for ; row+4 <= count; row, cursor = row+4, cursor+5 {
		var packed uint64
		if cursor+8 <= len(data) {
			packed = binary.LittleEndian.Uint64(data[cursor:])
		} else {
			packed = uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32
		}
		if (packed&0x3ff)-lower < span {
			matched++
		}
		if (packed>>10&0x3ff)-lower < span {
			matched++
		}
		if (packed>>20&0x3ff)-lower < span {
			matched++
		}
		if (packed>>30&0x3ff)-lower < span {
			matched++
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*10, 10)-lower < span {
			matched++
		}
	}
	return matched
}
