package query

import (
	"errors"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/jsonb"
)

const (
	mmMaxMembers   = 8
	mmMaxPosTerms  = 32
	mmMaxNegTerms  = 16
	mmChunkBits    = 16
	mmChunkWords   = 1024
	mmMaxArrayCard = 4096
	mmSparseProbe  = 1024
)

// ErrMultiMemberLimit reports a query exceeding the bounded member or term caps.
var ErrMultiMemberLimit = errors.New("query: multi-member bitmap query exceeds term limit")

// MultiMemberEntity is one entity row loaded into a MultiMemberIndex.
type MultiMemberEntity struct {
	EntityID      uint64
	TenantID      string
	Kind          string
	AttrsJSON     []byte
	Timestamp     int64
	TimestampNull bool
}

// MultiMemberLink is one (entity_id, account_id) membership edge.
type MultiMemberLink struct {
	EntityID  uint64
	AccountID string
}

// MultiMemberRow is one projected result row ordered by
// ts DESC NULLS LAST, entity_id ASC.
type MultiMemberRow struct {
	EntityID      uint64
	Timestamp     int64
	TimestampNull bool
}

// MultiMemberQuery describes:
//
//	tenant_id = $1 AND kind = $2
//	  AND attrs @> ContainsJSON
//	  AND attrs ? HasKeys...
//	  AND NOT (attrs ? NotHasKeys...)
//	  AND account_id IN (Members...) HAVING COUNT(DISTINCT account_id) = HavingCount
//	ORDER BY ts DESC NULLS LAST, entity_id ASC
//	LIMIT Limit
//
// When HavingCount is 0, all deduplicated Members are required.
type MultiMemberQuery struct {
	TenantID     string
	Kind         string
	ContainsJSON []byte
	HasKeys      []string
	NotHasKeys   []string
	Members      []string
	HavingCount  int
	Limit        int
}

// MultiMemberStats records bitmap-space work counters for one query execution.
type MultiMemberStats struct {
	TermsMatched      int
	ChunksScanned     int
	ChunksSkipped     int
	CandidatesChecked int
	JSONBVerified     int
	EarlyAborted      bool
}

// MultiMemberScratch owns reusable buffers so QueryInto runs at 0 B/op,
// 0 allocs/op warm.
type MultiMemberScratch struct {
	workWords [mmChunkWords]uint64
	hitBuf    []uint16
	posTerms  [mmMaxPosTerms]*mmBitmap
	negTerms  [mmMaxNegTerms]*mmBitmap
	memTerms  [mmMaxMembers]*mmBitmap
	dedupMem  [mmMaxMembers]string
	heap      []MultiMemberRow
	jsonbBuf  []byte
	keyBuf    []byte
	Stats     MultiMemberStats
}

func (sc *MultiMemberScratch) reset() {
	sc.Stats = MultiMemberStats{}
	sc.hitBuf = sc.hitBuf[:0]
	sc.heap = sc.heap[:0]
	sc.jsonbBuf = sc.jsonbBuf[:0]
	sc.keyBuf = sc.keyBuf[:0]
}

type mmChunkKind uint8

const (
	mmChunkArray mmChunkKind = iota
	mmChunkBitmap
	mmChunkRun
)

type mmChunk struct {
	key    uint16
	kind   mmChunkKind
	card   uint32
	arrOff uint32
	arrLen uint16
	bmpOff uint32
	runOff uint32
	runLen uint16
}

// mmBitmap stores a sorted set of uint32 doc IDs partitioned into 64K-doc
// adaptive chunks backed by flat pointer-free slabs.
type mmBitmap struct {
	card   uint32
	chunks []mmChunk
	arrs   []uint16
	bmps   []uint64
	runs   []uint32 // packed start | ((end-start) << 16)
}

func buildMMBitmap(rawIDs []uint32) *mmBitmap {
	if len(rawIDs) == 0 {
		return nil
	}
	slices.Sort(rawIDs)
	// Deduplicate in place.
	n := 1
	for i := 1; i < len(rawIDs); i++ {
		if rawIDs[i] != rawIDs[n-1] {
			rawIDs[n] = rawIDs[i]
			n++
		}
	}
	ids := rawIDs[:n]
	bm := &mmBitmap{card: uint32(n)}
	var runBuf []uint32
	i := 0
	for i < n {
		ck := uint16(ids[i] >> mmChunkBits)
		j := i + 1
		for j < n && uint16(ids[j]>>mmChunkBits) == ck {
			j++
		}
		card := j - i
		// Count runs inside chunk [i, j).
		runBuf = runBuf[:0]
		start := uint16(ids[i])
		prev := start
		for k := i + 1; k < j; k++ {
			v := uint16(ids[k])
			if v == prev+1 {
				prev = v
				continue
			}
			runBuf = append(runBuf, uint32(start)|uint32(prev-start)<<16)
			start, prev = v, v
		}
		runBuf = append(runBuf, uint32(start)|uint32(prev-start)<<16)

		runBytes := len(runBuf) * 4
		arrBytes := card * 2
		bmpBytes := mmChunkWords * 8

		ch := mmChunk{key: ck, card: uint32(card)}
		switch {
		case runBytes <= arrBytes && runBytes <= bmpBytes:
			ch.kind = mmChunkRun
			ch.runOff = uint32(len(bm.runs))
			ch.runLen = uint16(len(runBuf))
			bm.runs = append(bm.runs, runBuf...)
		case card <= mmMaxArrayCard:
			ch.kind = mmChunkArray
			ch.arrOff = uint32(len(bm.arrs))
			ch.arrLen = uint16(card)
			for k := i; k < j; k++ {
				bm.arrs = append(bm.arrs, uint16(ids[k]))
			}
		default:
			ch.kind = mmChunkBitmap
			ch.bmpOff = uint32(len(bm.bmps))
			bm.bmps = append(bm.bmps, make([]uint64, mmChunkWords)...)
			words := bm.bmps[ch.bmpOff : ch.bmpOff+mmChunkWords]
			for k := i; k < j; k++ {
				lo := uint16(ids[k])
				words[lo>>6] |= 1 << (lo & 63)
			}
		}
		bm.chunks = append(bm.chunks, ch)
		i = j
	}
	return bm
}

func (b *mmBitmap) findChunk(key uint16) int {
	lo, hi := 0, len(b.chunks)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if b.chunks[mid].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(b.chunks) && b.chunks[lo].key == key {
		return lo
	}
	return -1
}

func (b *mmBitmap) chunkContains(cIdx int, lo uint16) bool {
	ch := &b.chunks[cIdx]
	switch ch.kind {
	case mmChunkArray:
		arr := b.arrs[ch.arrOff : ch.arrOff+uint32(ch.arrLen)]
		l, r := 0, len(arr)
		for l < r {
			m := int(uint(l+r) >> 1)
			if arr[m] < lo {
				l = m + 1
			} else {
				r = m
			}
		}
		return l < len(arr) && arr[l] == lo
	case mmChunkBitmap:
		return b.bmps[ch.bmpOff+uint32(lo>>6)]&(1<<(lo&63)) != 0
	case mmChunkRun:
		runs := b.runs[ch.runOff : ch.runOff+uint32(ch.runLen)]
		l, r := 0, len(runs)
		for l < r {
			m := int(uint(l+r) >> 1)
			if uint16(runs[m]) <= lo {
				l = m + 1
			} else {
				r = m
			}
		}
		if l == 0 {
			return false
		}
		packed := runs[l-1]
		s := uint16(packed)
		e := s + uint16(packed>>16)
		return lo <= e
	default:
		return false
	}
}

func (b *mmBitmap) contains(docID uint32) bool {
	cIdx := b.findChunk(uint16(docID >> mmChunkBits))
	if cIdx < 0 {
		return false
	}
	return b.chunkContains(cIdx, uint16(docID))
}

func (b *mmBitmap) loadChunkInto(dst *[mmChunkWords]uint64, cIdx int) {
	ch := &b.chunks[cIdx]
	switch ch.kind {
	case mmChunkBitmap:
		copy(dst[:], b.bmps[ch.bmpOff:ch.bmpOff+mmChunkWords])
	case mmChunkArray:
		clear(dst[:])
		arr := b.arrs[ch.arrOff : ch.arrOff+uint32(ch.arrLen)]
		for _, lo := range arr {
			dst[lo>>6] |= 1 << (lo & 63)
		}
	case mmChunkRun:
		clear(dst[:])
		runs := b.runs[ch.runOff : ch.runOff+uint32(ch.runLen)]
		for _, packed := range runs {
			setRunBits(dst, int(uint16(packed)), int(uint16(packed)+uint16(packed>>16)))
		}
	}
}

func (b *mmBitmap) andChunkInto(dst *[mmChunkWords]uint64, cIdx int, hitBuf []uint16) ([]uint16, bool) {
	ch := &b.chunks[cIdx]
	switch ch.kind {
	case mmChunkBitmap:
		src := b.bmps[ch.bmpOff : ch.bmpOff+mmChunkWords]
		var any uint64
		for i := range mmChunkWords {
			w := dst[i] & src[i]
			dst[i] = w
			any |= w
		}
		return hitBuf, any != 0
	case mmChunkArray:
		// Collect surviving positions into reusable hitBuf instead of zeroing
		// and copying a second 8 KiB stack bitmap.
		arr := b.arrs[ch.arrOff : ch.arrOff+uint32(ch.arrLen)]
		hits := hitBuf[:0]
		for _, lo := range arr {
			if dst[lo>>6]&(uint64(1)<<(lo&63)) != 0 {
				hits = append(hits, lo)
			}
		}
		if len(hits) == 0 {
			return hits, false
		}
		clear(dst[:])
		for _, lo := range hits {
			dst[lo>>6] |= uint64(1) << (lo & 63)
		}
		return hits, true
	case mmChunkRun:
		// Mask out gaps directly in place in dst without a second 8 KiB buffer.
		runs := b.runs[ch.runOff : ch.runOff+uint32(ch.runLen)]
		var any uint64
		prevWord := 0
		prevMask := uint64(0)
		for _, packed := range runs {
			s := int(uint16(packed))
			e := s + int(uint16(packed>>16))
			w0, w1 := s>>6, e>>6
			if prevWord < w0 {
				w := dst[prevWord] & prevMask
				dst[prevWord] = w
				any |= w
				clear(dst[prevWord+1 : w0])
				prevMask = 0
				prevWord = w0
			}
			if w0 == w1 {
				prevMask |= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
				continue
			}
			w := dst[w0] & (prevMask | (^uint64(0) << uint(s&63)))
			dst[w0] = w
			any |= w
			for wi := w0 + 1; wi < w1; wi++ {
				any |= dst[wi]
			}
			prevWord = w1
			prevMask = ^uint64(0) >> uint(63-(e&63))
		}
		if prevWord < mmChunkWords {
			w := dst[prevWord] & prevMask
			dst[prevWord] = w
			any |= w
			clear(dst[prevWord+1:])
		}
		return hitBuf, any != 0
	default:
		return hitBuf, false
	}
}

func (b *mmBitmap) andNotChunkInto(dst *[mmChunkWords]uint64, cIdx int) {
	ch := &b.chunks[cIdx]
	switch ch.kind {
	case mmChunkBitmap:
		src := b.bmps[ch.bmpOff : ch.bmpOff+mmChunkWords]
		for i := range mmChunkWords {
			dst[i] &^= src[i]
		}
	case mmChunkArray:
		arr := b.arrs[ch.arrOff : ch.arrOff+uint32(ch.arrLen)]
		for _, lo := range arr {
			dst[lo>>6] &^= 1 << (lo & 63)
		}
	case mmChunkRun:
		runs := b.runs[ch.runOff : ch.runOff+uint32(ch.runLen)]
		for _, packed := range runs {
			clearRunBits(dst, int(uint16(packed)), int(uint16(packed)+uint16(packed>>16)))
		}
	}
}

func setRunBits(dst *[mmChunkWords]uint64, s, e int) {
	w0, w1 := s>>6, e>>6
	if w0 == w1 {
		dst[w0] |= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
		return
	}
	dst[w0] |= ^uint64(0) << uint(s&63)
	for wi := w0 + 1; wi < w1; wi++ {
		dst[wi] = ^uint64(0)
	}
	dst[w1] |= ^uint64(0) >> uint(63-(e&63))
}

func clearRunBits(dst *[mmChunkWords]uint64, s, e int) {
	w0, w1 := s>>6, e>>6
	if w0 == w1 {
		dst[w0] &^= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
		return
	}
	dst[w0] &^= ^uint64(0) << uint(s&63)
	for wi := w0 + 1; wi < w1; wi++ {
		dst[wi] = 0
	}
	dst[w1] &^= ^uint64(0) >> uint(63-(e&63))
}

// MultiMemberIndex indexes entities and membership links with compressed
// hybrid bitmaps for zero-row-touch JSONB containment, key-existence negation,
// and multi-member intersection followed by Top-K selection.
type MultiMemberIndex struct {
	numEntities uint32
	entityIDs   []uint64
	tsValues    []int64
	tsValid     []uint64
	attrsOff    []uint32
	attrsSlab   []byte

	objectDocs    *mmBitmap
	tenantBitmaps map[string]*mmBitmap
	kindBitmaps   map[string]*mmBitmap
	memberBitmaps map[string]*mmBitmap
	keyExists     map[string]*mmBitmap
	keyVal        map[string]*mmBitmap
	keyArrayElem  map[string]*mmBitmap
}

// NumEntities returns the number of indexed entities.
func (idx *MultiMemberIndex) NumEntities() int { return int(idx.numEntities) }

// BuildMultiMemberIndex builds a MultiMemberIndex from entity rows and
// membership links. Duplicate (entity_id, account_id) links are deduplicated.
func BuildMultiMemberIndex(entities []MultiMemberEntity, links []MultiMemberLink) (*MultiMemberIndex, error) {
	n := len(entities)
	idx := &MultiMemberIndex{
		numEntities:   uint32(n),
		entityIDs:     make([]uint64, n),
		tsValues:      make([]int64, n),
		tsValid:       make([]uint64, (n+63)>>6),
		attrsOff:      make([]uint32, n+1),
		tenantBitmaps: make(map[string]*mmBitmap),
		kindBitmaps:   make(map[string]*mmBitmap),
		memberBitmaps: make(map[string]*mmBitmap),
		keyExists:     make(map[string]*mmBitmap),
		keyVal:        make(map[string]*mmBitmap),
		keyArrayElem:  make(map[string]*mmBitmap),
	}

	entityToDoc := make(map[uint64]uint32, n)
	tenantRaw := make(map[string][]uint32)
	kindRaw := make(map[string][]uint32)
	keyExistsRaw := make(map[string][]uint32)
	keyValRaw := make(map[string][]uint32)
	keyArrRaw := make(map[string][]uint32)
	var objDocs []uint32
	var encBuf []byte
	var keyBuf []byte

	for i := range entities {
		e := &entities[i]
		docID := uint32(i)
		idx.entityIDs[i] = e.EntityID
		entityToDoc[e.EntityID] = docID
		if !e.TimestampNull {
			idx.tsValues[i] = e.Timestamp
			idx.tsValid[i>>6] |= 1 << (uint(i) & 63)
		}
		tenantRaw[e.TenantID] = append(tenantRaw[e.TenantID], docID)
		kindRaw[e.Kind] = append(kindRaw[e.Kind], docID)

		idx.attrsOff[i] = uint32(len(idx.attrsSlab))
		var err error
		encBuf, err = jsonb.Encode(encBuf[:0], e.AttrsJSON)
		if err != nil {
			return nil, err
		}
		idx.attrsSlab = append(idx.attrsSlab, encBuf...)

		v := jsonb.Value(encBuf)
		switch v.Kind() {
		case jsonb.Object:
			objDocs = append(objDocs, docID)
			cnt := v.Len()
			for p := range cnt {
				k, val, ok := v.Pair(p)
				if !ok {
					continue
				}
				ks := string(k)
				// Exact PG16 ? semantics: JSON null values DO exist as keys.
				keyExistsRaw[ks] = append(keyExistsRaw[ks], docID)
				switch val.Kind() {
				case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
					keyBuf = appendAttrKeyVal(keyBuf[:0], k, val)
					keyValRaw[string(keyBuf)] = append(keyValRaw[string(keyBuf)], docID)
				case jsonb.Array:
					alen := val.Len()
					for ai := range alen {
						elem, ok := val.Index(ai)
						if !ok {
							continue
						}
						switch elem.Kind() {
						case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
							keyBuf = appendAttrKeyVal(keyBuf[:0], k, elem)
							keyArrRaw[string(keyBuf)] = append(keyArrRaw[string(keyBuf)], docID)
						}
					}
				}
			}
		case jsonb.Array:
			alen := v.Len()
			for ai := range alen {
				elem, ok := v.Index(ai)
				if !ok {
					continue
				}
				if s, ok := elem.Str(); ok {
					keyExistsRaw[string(s)] = append(keyExistsRaw[string(s)], docID)
				}
			}
		case jsonb.String:
			if s, ok := v.Str(); ok {
				keyExistsRaw[string(s)] = append(keyExistsRaw[string(s)], docID)
			}
		}
	}
	idx.attrsOff[n] = uint32(len(idx.attrsSlab))

	memberRaw := make(map[string][]uint32)
	for i := range links {
		docID, ok := entityToDoc[links[i].EntityID]
		if !ok {
			continue
		}
		acct := links[i].AccountID
		memberRaw[acct] = append(memberRaw[acct], docID)
	}

	idx.objectDocs = buildMMBitmap(objDocs)
	for k, ids := range tenantRaw {
		idx.tenantBitmaps[k] = buildMMBitmap(ids)
	}
	for k, ids := range kindRaw {
		idx.kindBitmaps[k] = buildMMBitmap(ids)
	}
	for k, ids := range memberRaw {
		idx.memberBitmaps[k] = buildMMBitmap(ids)
	}
	for k, ids := range keyExistsRaw {
		idx.keyExists[k] = buildMMBitmap(ids)
	}
	for k, ids := range keyValRaw {
		idx.keyVal[k] = buildMMBitmap(ids)
	}
	for k, ids := range keyArrRaw {
		idx.keyArrayElem[k] = buildMMBitmap(ids)
	}
	return idx, nil
}

// EstimatedBytes returns the approximate heap footprint of the compressed
// bitmap index and column slabs.
func (idx *MultiMemberIndex) EstimatedBytes() int {
	total := len(idx.entityIDs)*8 + len(idx.tsValues)*8 + len(idx.tsValid)*8 + len(idx.attrsOff)*4 + len(idx.attrsSlab)
	addMap := func(m map[string]*mmBitmap) {
		for _, bm := range m {
			if bm == nil {
				continue
			}
			total += len(bm.chunks)*24 + len(bm.arrs)*2 + len(bm.bmps)*8 + len(bm.runs)*4
		}
	}
	if idx.objectDocs != nil {
		total += len(idx.objectDocs.chunks)*24 + len(idx.objectDocs.arrs)*2 + len(idx.objectDocs.bmps)*8 + len(idx.objectDocs.runs)*4
	}
	addMap(idx.tenantBitmaps)
	addMap(idx.kindBitmaps)
	addMap(idx.memberBitmaps)
	addMap(idx.keyExists)
	addMap(idx.keyVal)
	addMap(idx.keyArrayElem)
	return total
}

func appendAttrKeyVal(dst, key []byte, val jsonb.Value) []byte {
	dst = append(dst, key...)
	dst = append(dst, 0)
	return appendCanonicalScalar(dst, val)
}

func appendCanonicalScalar(dst []byte, val jsonb.Value) []byte {
	switch val.Kind() {
	case jsonb.Null:
		return append(dst, 'N')
	case jsonb.Bool:
		if b, _ := val.Bool(); b {
			return append(dst, 'T')
		}
		return append(dst, 'F')
	case jsonb.String:
		s, _ := val.Str()
		dst = append(dst, 'S')
		return append(dst, s...)
	case jsonb.Number:
		var numBuf [64]byte
		raw := val.AppendText(numBuf[:0])
		dst = append(dst, '#')
		return appendCanonicalJSONNumber(dst, raw)
	default:
		return append(dst, '?')
	}
}

// appendCanonicalJSONNumber normalizes any JSON number spelling into an exact
// lossless canonical form: "0" for all zeros (including -0.0, 0e5), or
// [-]<sigdigits>e<exp> where sigdigits has no leading/trailing zeros.
func appendCanonicalJSONNumber(dst, raw []byte) []byte {
	if len(raw) == 0 {
		return append(dst, '0')
	}
	i := 0
	neg := false
	if raw[i] == '-' {
		neg = true
		i++
	}
	var sig [128]byte
	sigLen := 0
	useHeap := false
	var heapSig []byte
	pushDigit := func(b byte) {
		if !useHeap {
			if sigLen < len(sig) {
				sig[sigLen] = b
				sigLen++
				return
			}
			useHeap = true
			heapSig = append(heapSig, sig[:]...)
		}
		heapSig = append(heapSig, b)
	}
	seenDot := false
	fracDigits := 0
	for i < len(raw) {
		c := raw[i]
		if c >= '0' && c <= '9' {
			pushDigit(c)
			if seenDot {
				fracDigits++
			}
			i++
			continue
		}
		if c == '.' {
			seenDot = true
			i++
			continue
		}
		break
	}
	exp := -fracDigits
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		eneg := false
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			eneg = raw[i] == '-'
			i++
		}
		ev := 0
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			ev = ev*10 + int(raw[i]-'0')
			i++
		}
		if eneg {
			exp -= ev
		} else {
			exp += ev
		}
	}
	digits := sig[:sigLen]
	if useHeap {
		digits = heapSig
	}
	// Strip leading zeros.
	lo := 0
	for lo < len(digits) && digits[lo] == '0' {
		lo++
	}
	if lo == len(digits) {
		return append(dst, '0')
	}
	// Strip trailing zeros and adjust exponent.
	hi := len(digits)
	for hi > lo && digits[hi-1] == '0' {
		hi--
		exp++
	}
	if neg {
		dst = append(dst, '-')
	}
	dst = append(dst, digits[lo:hi]...)
	dst = append(dst, 'e')
	var eb [20]byte
	return append(dst, formatInt64Small(eb[:], int64(exp))...)
}

func formatInt64Small(buf []byte, v int64) []byte {
	if v == 0 {
		buf[0] = '0'
		return buf[:1]
	}
	neg := v < 0
	u := uint64(v)
	if neg {
		u = uint64(-v)
	}
	i := len(buf)
	for u != 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return buf[i:]
}

func (idx *MultiMemberIndex) attrsValue(docID uint32) jsonb.Value {
	s := idx.attrsOff[docID]
	e := idx.attrsOff[docID+1]
	return jsonb.Value(idx.attrsSlab[s:e])
}

func (idx *MultiMemberIndex) rowAt(docID uint32) MultiMemberRow {
	valid := idx.tsValid[docID>>6]&(1<<(docID&63)) != 0
	var ts int64
	if valid {
		ts = idx.tsValues[docID]
	}
	return MultiMemberRow{
		EntityID:      idx.entityIDs[docID],
		Timestamp:     ts,
		TimestampNull: !valid,
	}
}

// betterMMRow reports whether a ranks strictly ahead of b under
// ORDER BY ts DESC NULLS LAST, entity_id ASC.
func betterMMRow(a, b MultiMemberRow) bool {
	if a.TimestampNull != b.TimestampNull {
		return !a.TimestampNull
	}
	if !a.TimestampNull && a.Timestamp != b.Timestamp {
		return a.Timestamp > b.Timestamp
	}
	return a.EntityID < b.EntityID
}

func pushMMTopK(heap []MultiMemberRow, limit int, cand MultiMemberRow) []MultiMemberRow {
	if len(heap) < limit {
		heap = append(heap, cand)
		i := len(heap) - 1
		// Min-heap by betterMMRow: root holds the worst element currently kept.
		for i > 0 {
			p := (i - 1) >> 1
			if betterMMRow(heap[p], heap[i]) {
				heap[p], heap[i] = heap[i], heap[p]
				i = p
				continue
			}
			break
		}
		return heap
	}
	if !betterMMRow(cand, heap[0]) {
		return heap
	}
	heap[0] = cand
	i := 0
	n := len(heap)
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && betterMMRow(heap[worst], heap[r]) {
			worst = r
		}
		if betterMMRow(heap[i], heap[worst]) {
			heap[i], heap[worst] = heap[worst], heap[i]
			i = worst
			continue
		}
		break
	}
	return heap
}

func drainMMTopK(dst, heap []MultiMemberRow) []MultiMemberRow {
	n := len(heap)
	if n == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-start < n {
		grown := make([]MultiMemberRow, start+n)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[start+out] = heap[0]
		last := len(heap) - 1
		heap[0] = heap[last]
		heap = heap[:last]
		i := 0
		for {
			l := (i << 1) + 1
			if l >= last {
				break
			}
			worst := l
			if r := l + 1; r < last && betterMMRow(heap[worst], heap[r]) {
				worst = r
			}
			if betterMMRow(heap[i], heap[worst]) {
				heap[i], heap[worst] = heap[worst], heap[i]
				i = worst
				continue
			}
			break
		}
	}
	return dst
}

// QueryInto executes q strictly in compressed bitmap space before reading any
// row payload, appending up to q.Limit ordered rows to dst. With a pre-warmed
// sc and dst capacity >= q.Limit, it allocates 0 B / 0 objects per call.
func (idx *MultiMemberIndex) QueryInto(dst []MultiMemberRow, q MultiMemberQuery, sc *MultiMemberScratch) ([]MultiMemberRow, error) {
	if sc == nil {
		sc = &MultiMemberScratch{}
	}
	sc.reset()
	if q.Limit <= 0 || idx == nil || idx.numEntities == 0 {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}
	if len(q.Members) > mmMaxMembers {
		return dst, ErrMultiMemberLimit
	}

	// Deduplicate required member account IDs.
	memCount := 0
	for _, acct := range q.Members {
		dup := false
		for j := range memCount {
			if sc.dedupMem[j] == acct {
				dup = true
				break
			}
		}
		if !dup {
			sc.dedupMem[memCount] = acct
			memCount++
		}
	}
	having := q.HavingCount
	if having == 0 {
		having = memCount
	}
	if having < 0 || having > memCount {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}

	posN := 0
	addPos := func(bm *mmBitmap) bool {
		if bm == nil || bm.card == 0 {
			return false
		}
		sc.posTerms[posN] = bm
		posN++
		return true
	}

	// 1. tenant_id = $1
	if posN >= mmMaxPosTerms {
		return dst, ErrMultiMemberLimit
	}
	if !addPos(idx.tenantBitmaps[q.TenantID]) {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}

	// 2. kind = $2
	if posN >= mmMaxPosTerms {
		return dst, ErrMultiMemberLimit
	}
	if !addPos(idx.kindBitmaps[q.Kind]) {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}

	// 3. attrs ? key (positive existence)
	for _, hk := range q.HasKeys {
		if posN >= mmMaxPosTerms {
			return dst, ErrMultiMemberLimit
		}
		if !addPos(idx.keyExists[hk]) {
			sc.Stats.EarlyAborted = true
			return dst, nil
		}
	}

	// 4. NOT (attrs ? key) (negative existence; JSON null IS present in keyExists)
	negN := 0
	for _, nk := range q.NotHasKeys {
		bm := idx.keyExists[nk]
		if bm == nil || bm.card == 0 {
			continue
		}
		if negN >= mmMaxNegTerms {
			return dst, ErrMultiMemberLimit
		}
		sc.negTerms[negN] = bm
		negN++
	}

	// 5. attrs @> ContainsJSON
	needVerify := false
	var needle jsonb.Value
	if len(q.ContainsJSON) != 0 {
		var err error
		sc.jsonbBuf, err = jsonb.Encode(sc.jsonbBuf[:0], q.ContainsJSON)
		if err != nil {
			return dst, err
		}
		needle = jsonb.Value(sc.jsonbBuf)
		if needle.Kind() == jsonb.Object {
			if posN >= mmMaxPosTerms {
				return dst, ErrMultiMemberLimit
			}
			if !addPos(idx.objectDocs) {
				sc.Stats.EarlyAborted = true
				return dst, nil
			}
			cnt := needle.Len()
			for p := range cnt {
				k, val, ok := needle.Pair(p)
				if !ok {
					continue
				}
				switch val.Kind() {
				case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
					if posN >= mmMaxPosTerms {
						return dst, ErrMultiMemberLimit
					}
					sc.keyBuf = appendAttrKeyVal(sc.keyBuf[:0], k, val)
					if !addPos(idx.keyVal[string(sc.keyBuf)]) {
						sc.Stats.EarlyAborted = true
						return dst, nil
					}
				case jsonb.Array:
					// Use indexed array scalar elements as necessary conditions,
					// and verify full array containment on surviving docs only.
					needVerify = true
					if posN >= mmMaxPosTerms {
						return dst, ErrMultiMemberLimit
					}
					if !addPos(idx.keyExists[string(k)]) {
						sc.Stats.EarlyAborted = true
						return dst, nil
					}
					alen := val.Len()
					for ai := range alen {
						elem, ok := val.Index(ai)
						if !ok {
							continue
						}
						switch elem.Kind() {
						case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
							if posN >= mmMaxPosTerms {
								continue
							}
							sc.keyBuf = appendAttrKeyVal(sc.keyBuf[:0], k, elem)
							if !addPos(idx.keyArrayElem[string(sc.keyBuf)]) {
								sc.Stats.EarlyAborted = true
								return dst, nil
							}
						}
					}
				default:
					// Nested object: prune on key existence, verify exact @>.
					needVerify = true
					if posN >= mmMaxPosTerms {
						return dst, ErrMultiMemberLimit
					}
					if !addPos(idx.keyExists[string(k)]) {
						sc.Stats.EarlyAborted = true
						return dst, nil
					}
				}
			}
		} else {
			needVerify = true
		}
	}

	// 6. Multi-member filter.
	useHavingCheck := false
	memPresent := 0
	if memCount > 0 {
		for i := range memCount {
			bm := idx.memberBitmaps[sc.dedupMem[i]]
			if bm != nil && bm.card > 0 {
				sc.memTerms[memPresent] = bm
				memPresent++
			}
		}
		if memPresent < having {
			sc.Stats.EarlyAborted = true
			return dst, nil
		}
		if having == memCount {
			for i := range memCount {
				if posN >= mmMaxPosTerms {
					return dst, ErrMultiMemberLimit
				}
				if !addPos(sc.memTerms[i]) {
					sc.Stats.EarlyAborted = true
					return dst, nil
				}
			}
		} else {
			useHavingCheck = true
		}
	}

	sc.Stats.TermsMatched = posN + negN

	// Sort positive terms ascending by cardinality (rarest-first early exit).
	pos := sc.posTerms[:posN]
	for i := 1; i < posN; i++ {
		cur := pos[i]
		j := i - 1
		for j >= 0 && pos[j].card > cur.card {
			pos[j+1] = pos[j]
			j--
		}
		pos[j+1] = cur
	}
	neg := sc.negTerms[:negN]
	mem := sc.memTerms[:memPresent]

	rarest := pos[0]
	var cIdx [mmMaxPosTerms]int
	var negIdx [mmMaxNegTerms]int
	for rc := range rarest.chunks {
		ck := rarest.chunks[rc].key
		cIdx[0] = rc
		missing := false
		driverPos := 0
		minCard := rarest.chunks[rc].card
		for t := 1; t < posN; t++ {
			ci := pos[t].findChunk(ck)
			if ci < 0 {
				missing = true
				break
			}
			cIdx[t] = ci
			if cCard := pos[t].chunks[ci].card; cCard < minCard {
				minCard = cCard
				driverPos = t
			}
		}
		if missing {
			sc.Stats.ChunksSkipped++
			continue
		}
		sc.Stats.ChunksScanned++
		for ni := range neg {
			negIdx[ni] = neg[ni].findChunk(ck)
		}

		driverBM := pos[driverPos]
		driverCh := &driverBM.chunks[cIdx[driverPos]]
		baseDoc := uint32(ck) << mmChunkBits

		// Sparse driver: avoid clearing 8 KiB. When a second Array chunk is
		// present, merge both sorted arrays linearly before probing the rest.
		if driverCh.kind == mmChunkArray && driverCh.card <= mmSparseProbe {
			secondPos := -1
			var secondCard uint32
			for t := range posN {
				if t == driverPos {
					continue
				}
				ch := &pos[t].chunks[cIdx[t]]
				if ch.kind == mmChunkArray && (secondPos < 0 || ch.card < secondCard) {
					secondPos = t
					secondCard = ch.card
				}
			}
			arrA := driverBM.arrs[driverCh.arrOff : driverCh.arrOff+uint32(driverCh.arrLen)]
			if secondPos >= 0 {
				secondBM := pos[secondPos]
				secondCh := &secondBM.chunks[cIdx[secondPos]]
				arrB := secondBM.arrs[secondCh.arrOff : secondCh.arrOff+uint32(secondCh.arrLen)]
				ia, ib := 0, 0
				for ia < len(arrA) && ib < len(arrB) {
					va, vb := arrA[ia], arrB[ib]
					if va < vb {
						ia++
						continue
					}
					if vb < va {
						ib++
						continue
					}
					ia++
					ib++
					ok := true
					for t := range posN {
						if t == driverPos || t == secondPos {
							continue
						}
						if !pos[t].chunkContains(cIdx[t], va) {
							ok = false
							break
						}
					}
					if !ok {
						continue
					}
					excluded := false
					for ni := range neg {
						if negIdx[ni] >= 0 && neg[ni].chunkContains(negIdx[ni], va) {
							excluded = true
							break
						}
					}
					if excluded {
						continue
					}
					idx.considerDoc(sc, baseDoc|uint32(va), mem, having, useHavingCheck, needVerify, needle, q.Limit)
				}
				continue
			}
			for _, lo := range arrA {
				ok := true
				for t := range posN {
					if t == driverPos {
						continue
					}
					if !pos[t].chunkContains(cIdx[t], lo) {
						ok = false
						break
					}
				}
				if !ok {
					continue
				}
				excluded := false
				for ni := range neg {
					if negIdx[ni] >= 0 && neg[ni].chunkContains(negIdx[ni], lo) {
						excluded = true
						break
					}
				}
				if excluded {
					continue
				}
				idx.considerDoc(sc, baseDoc|uint32(lo), mem, having, useHavingCheck, needVerify, needle, q.Limit)
			}
			continue
		}

		// Dense driver: intersect in reusable L1D word-bitset scratch.
		driverBM.loadChunkInto(&sc.workWords, cIdx[driverPos])
		nonEmpty := true
		for t := range posN {
			if t == driverPos {
				continue
			}
			var ok bool
			sc.hitBuf, ok = pos[t].andChunkInto(&sc.workWords, cIdx[t], sc.hitBuf)
			if !ok {
				nonEmpty = false
				break
			}
		}
		if !nonEmpty {
			continue
		}
		for ni := range neg {
			if negIdx[ni] >= 0 {
				neg[ni].andNotChunkInto(&sc.workWords, negIdx[ni])
			}
		}
		for wi := range mmChunkWords {
			w := sc.workWords[wi]
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				idx.considerDoc(sc, baseDoc|uint32(wi<<6|tz), mem, having, useHavingCheck, needVerify, needle, q.Limit)
				w &= w - 1
			}
		}
	}

	return drainMMTopK(dst, sc.heap), nil
}

func (idx *MultiMemberIndex) considerDoc(
	sc *MultiMemberScratch,
	docID uint32,
	mem []*mmBitmap,
	having int,
	useHavingCheck, needVerify bool,
	needle jsonb.Value,
	limit int,
) {
	sc.Stats.CandidatesChecked++
	if useHavingCheck {
		hits := 0
		rem := len(mem)
		for i := range mem {
			if mem[i].contains(docID) {
				hits++
				if hits >= having {
					break
				}
			}
			rem--
			if hits+rem < having {
				return
			}
		}
		if hits < having {
			return
		}
	}
	if needVerify {
		sc.Stats.JSONBVerified++
		if !jsonb.Contains(idx.attrsValue(docID), needle) {
			return
		}
	}
	sc.heap = pushMMTopK(sc.heap, limit, idx.rowAt(docID))
}
