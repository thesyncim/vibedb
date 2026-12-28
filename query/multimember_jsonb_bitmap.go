package query

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bitmap"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/jsonb"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	mmMaxMembers  = 8
	mmMaxPosTerms = 32
	mmMaxNegTerms = 16
	mmSparseProbe = 1024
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
	workWords [bitmap.ChunkWords]uint64
	hitBuf    []uint16
	posTerms  [mmMaxPosTerms]*bitmap.Bitmap
	negTerms  [mmMaxNegTerms]*bitmap.Bitmap
	memTerms  [mmMaxMembers]*bitmap.Bitmap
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

	objectDocs    *bitmap.Bitmap
	tenantBitmaps bytemap.Table[*bitmap.Bitmap]
	kindBitmaps   bytemap.Table[*bitmap.Bitmap]
	memberBitmaps bytemap.Table[*bitmap.Bitmap]
	keyExists     bytemap.Table[*bitmap.Bitmap]
	keyVal        bytemap.Table[*bitmap.Bitmap]
	keyArrayElem  bytemap.Table[*bitmap.Bitmap]
}

func appendMMRawDocID(tbl *bytemap.Table[[]uint32], key []byte, docID uint32) {
	if ids, ok := tbl.GetPtr(key); ok {
		*ids = append(*ids, docID)
		return
	}
	tbl.Put(key, []uint32{docID})
}

func buildMMBitmapTable(dst *bytemap.Table[*bitmap.Bitmap], src *bytemap.Table[[]uint32]) {
	if src.Len() == 0 {
		return
	}
	dst.Reserve(src.Len())
	src.Iterate(func(key []byte, ids []uint32) bool {
		dst.Put(key, bitmap.Build(ids))
		return true
	})
}

func lookupMMBitmap(tbl *bytemap.Table[*bitmap.Bitmap], key []byte) *bitmap.Bitmap {
	bm, _ := tbl.Get(key)
	return bm
}

// NumEntities returns the number of indexed entities.
func (idx *MultiMemberIndex) NumEntities() int { return int(idx.numEntities) }

// BuildMultiMemberIndex builds a MultiMemberIndex from entity rows and
type mmU64Map struct {
	keys    []uint64
	vals    []uint32
	hasZero bool
	zeroVal uint32
	mask    uint64
}

func newMMU64Map(hint int) mmU64Map {
	sz := 16
	need := (hint*10)/7 + 1
	for sz < need {
		sz <<= 1
	}
	return mmU64Map{
		keys: make([]uint64, sz),
		vals: make([]uint32, sz),
		mask: uint64(sz - 1),
	}
}

func mmHashU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func (m *mmU64Map) put(k uint64, v uint32) {
	if k == 0 {
		m.hasZero = true
		m.zeroVal = v
		return
	}
	for pos := mmHashU64(k) & m.mask; ; pos = (pos + 1) & m.mask {
		cur := m.keys[pos]
		if cur == k || cur == 0 {
			m.keys[pos] = k
			m.vals[pos] = v
			return
		}
	}
}

func (m *mmU64Map) get(k uint64) (uint32, bool) {
	if k == 0 {
		return m.zeroVal, m.hasZero
	}
	for pos := mmHashU64(k) & m.mask; ; pos = (pos + 1) & m.mask {
		cur := m.keys[pos]
		if cur == k {
			return m.vals[pos], true
		}
		if cur == 0 {
			return 0, false
		}
	}
}

// membership links. Duplicate (entity_id, account_id) links are deduplicated.
func BuildMultiMemberIndex(entities []MultiMemberEntity, links []MultiMemberLink) (*MultiMemberIndex, error) {
	n := len(entities)
	idx := &MultiMemberIndex{
		numEntities: uint32(n),
		entityIDs:   make([]uint64, n),
		tsValues:    make([]int64, n),
		tsValid:     make([]uint64, (n+63)>>6),
		attrsOff:    make([]uint32, n+1),
	}

	entityToDoc := newMMU64Map(n)
	var tenantRaw bytemap.Table[[]uint32]
	var kindRaw bytemap.Table[[]uint32]
	var keyExistsRaw bytemap.Table[[]uint32]
	var keyValRaw bytemap.Table[[]uint32]
	var keyArrRaw bytemap.Table[[]uint32]
	var objDocs []uint32
	var encBuf []byte
	var keyBuf []byte

	for i := range entities {
		e := &entities[i]
		docID := uint32(i)
		idx.entityIDs[i] = e.EntityID
		entityToDoc.put(e.EntityID, docID)
		if !e.TimestampNull {
			idx.tsValues[i] = e.Timestamp
			idx.tsValid[i>>6] |= 1 << (uint(i) & 63)
		}
		appendMMRawDocID(&tenantRaw, byteview.Bytes(e.TenantID), docID)
		appendMMRawDocID(&kindRaw, byteview.Bytes(e.Kind), docID)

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
				// Exact PG16 ? semantics: JSON null values DO exist as keys.
				appendMMRawDocID(&keyExistsRaw, k, docID)
				switch val.Kind() {
				case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
					keyBuf = appendAttrKeyVal(keyBuf[:0], k, val)
					appendMMRawDocID(&keyValRaw, keyBuf, docID)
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
							appendMMRawDocID(&keyArrRaw, keyBuf, docID)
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
					appendMMRawDocID(&keyExistsRaw, s, docID)
				}
			}
		case jsonb.String:
			if s, ok := v.Str(); ok {
				appendMMRawDocID(&keyExistsRaw, s, docID)
			}
		}
	}
	idx.attrsOff[n] = uint32(len(idx.attrsSlab))

	var memberRaw bytemap.Table[[]uint32]
	for i := range links {
		docID, ok := entityToDoc.get(links[i].EntityID)
		if !ok {
			continue
		}
		appendMMRawDocID(&memberRaw, byteview.Bytes(links[i].AccountID), docID)
	}

	idx.objectDocs = bitmap.Build(objDocs)
	buildMMBitmapTable(&idx.tenantBitmaps, &tenantRaw)
	buildMMBitmapTable(&idx.kindBitmaps, &kindRaw)
	buildMMBitmapTable(&idx.memberBitmaps, &memberRaw)
	buildMMBitmapTable(&idx.keyExists, &keyExistsRaw)
	buildMMBitmapTable(&idx.keyVal, &keyValRaw)
	buildMMBitmapTable(&idx.keyArrayElem, &keyArrRaw)
	return idx, nil
}

// EstimatedBytes returns the approximate heap footprint of the compressed
// bitmap index and column slabs.
func (idx *MultiMemberIndex) EstimatedBytes() int {
	total := len(idx.entityIDs)*8 + len(idx.tsValues)*8 + len(idx.tsValid)*8 + len(idx.attrsOff)*4 + len(idx.attrsSlab)
	addTable := func(tbl *bytemap.Table[*bitmap.Bitmap]) {
		total += tbl.ArenaBytes()
		tbl.Iterate(func(_ []byte, bm *bitmap.Bitmap) bool {
			total += bm.EstimatedBytes()
			return true
		})
	}
	total += idx.objectDocs.EstimatedBytes()
	addTable(&idx.tenantBitmaps)
	addTable(&idx.kindBitmaps)
	addTable(&idx.memberBitmaps)
	addTable(&idx.keyExists)
	addTable(&idx.keyVal)
	addTable(&idx.keyArrayElem)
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
	return DefaultRecencyOrder().Outranks(a.Timestamp, !a.TimestampNull, a.EntityID, b.Timestamp, !b.TimestampNull, b.EntityID)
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
	addPos := func(bm *bitmap.Bitmap) bool {
		if bm == nil || bm.Card == 0 {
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
	if !addPos(lookupMMBitmap(&idx.tenantBitmaps, byteview.Bytes(q.TenantID))) {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}

	// 2. kind = $2
	if posN >= mmMaxPosTerms {
		return dst, ErrMultiMemberLimit
	}
	if !addPos(lookupMMBitmap(&idx.kindBitmaps, byteview.Bytes(q.Kind))) {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}

	// 3. attrs ? key (positive existence)
	for _, hk := range q.HasKeys {
		if posN >= mmMaxPosTerms {
			return dst, ErrMultiMemberLimit
		}
		if !addPos(lookupMMBitmap(&idx.keyExists, byteview.Bytes(hk))) {
			sc.Stats.EarlyAborted = true
			return dst, nil
		}
	}

	// 4. NOT (attrs ? key) (negative existence; JSON null IS present in keyExists)
	negN := 0
	for _, nk := range q.NotHasKeys {
		bm := lookupMMBitmap(&idx.keyExists, byteview.Bytes(nk))
		if bm == nil || bm.Card == 0 {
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
					if !addPos(lookupMMBitmap(&idx.keyVal, sc.keyBuf)) {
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
					if !addPos(lookupMMBitmap(&idx.keyExists, k)) {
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
							if !addPos(lookupMMBitmap(&idx.keyArrayElem, sc.keyBuf)) {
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
					if !addPos(lookupMMBitmap(&idx.keyExists, k)) {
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
			bm := lookupMMBitmap(&idx.memberBitmaps, byteview.Bytes(sc.dedupMem[i]))
			if bm != nil && bm.Card > 0 {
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
		for j >= 0 && pos[j].Card > cur.Card {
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
	for rc := range rarest.Chunks {
		ck := rarest.Chunks[rc].Key
		cIdx[0] = rc
		missing := false
		driverPos := 0
		minCard := rarest.Chunks[rc].Card
		for t := 1; t < posN; t++ {
			ci := pos[t].FindChunk(ck)
			if ci < 0 {
				missing = true
				break
			}
			cIdx[t] = ci
			if cCard := pos[t].Chunks[ci].Card; cCard < minCard {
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
			negIdx[ni] = neg[ni].FindChunk(ck)
		}

		driverBM := pos[driverPos]
		driverCh := &driverBM.Chunks[cIdx[driverPos]]
		baseDoc := uint32(ck) << bitmap.ChunkBits

		// Sparse driver: avoid clearing 8 KiB. When a second Array chunk is
		// present, merge both sorted arrays linearly before probing the rest.
		if driverCh.Kind == bitmap.ChunkArray && driverCh.Card <= mmSparseProbe {
			secondPos := -1
			var secondCard uint32
			for t := range posN {
				if t == driverPos {
					continue
				}
				ch := &pos[t].Chunks[cIdx[t]]
				if ch.Kind == bitmap.ChunkArray && (secondPos < 0 || ch.Card < secondCard) {
					secondPos = t
					secondCard = ch.Card
				}
			}
			arrA := driverBM.Arrays[driverCh.ArrOff : driverCh.ArrOff+uint32(driverCh.ArrLen)]
			if secondPos >= 0 {
				secondBM := pos[secondPos]
				secondCh := &secondBM.Chunks[cIdx[secondPos]]
				arrB := secondBM.Arrays[secondCh.ArrOff : secondCh.ArrOff+uint32(secondCh.ArrLen)]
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
						if !pos[t].ChunkContains(cIdx[t], va) {
							ok = false
							break
						}
					}
					if !ok {
						continue
					}
					excluded := false
					for ni := range neg {
						if negIdx[ni] >= 0 && neg[ni].ChunkContains(negIdx[ni], va) {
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
					if !pos[t].ChunkContains(cIdx[t], lo) {
						ok = false
						break
					}
				}
				if !ok {
					continue
				}
				excluded := false
				for ni := range neg {
					if negIdx[ni] >= 0 && neg[ni].ChunkContains(negIdx[ni], lo) {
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
		driverBM.LoadChunkInto(&sc.workWords, cIdx[driverPos])
		nonEmpty := true
		for t := range posN {
			if t == driverPos {
				continue
			}
			var ok bool
			sc.hitBuf, ok = pos[t].AndChunkInto(&sc.workWords, cIdx[t], sc.hitBuf)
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
				neg[ni].AndNotChunkInto(&sc.workWords, negIdx[ni])
			}
		}
		for wi := range bitmap.ChunkWords {
			w := sc.workWords[wi]
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				idx.considerDoc(sc, baseDoc|uint32(wi<<6|tz), mem, having, useHavingCheck, needVerify, needle, q.Limit)
				w &= w - 1
			}
		}
	}

	return TopKDrainAppend(dst, sc.heap, betterMMRow), nil
}

func (idx *MultiMemberIndex) considerDoc(
	sc *MultiMemberScratch,
	docID uint32,
	mem []*bitmap.Bitmap,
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
			if mem[i].Contains(docID) {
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
	sc.heap, _ = TopKPush(sc.heap, limit, idx.rowAt(docID), betterMMRow)
}
