package query

import (
	"errors"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/jsonb"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bitmap"
	"github.com/thesyncim/vibekit/bytemap"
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

// MultiMemberRow is one projected row ordered by ts DESC NULLS LAST, entity_id ASC.
type MultiMemberRow struct {
	EntityID      uint64
	Timestamp     int64
	TimestampNull bool
}

// MultiMemberQuery describes tenant/kind/JSONB containment/existence/multi-member Top-K.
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

// MultiMemberScratch owns reusable buffers so QueryInto runs at 0 B/op warm.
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

// MultiMemberIndex indexes entities and membership links with compressed hybrid bitmaps.
type MultiMemberIndex struct {
	numEntities   uint32
	entityIDs     []uint64
	tsValues      []int64
	tsValid       []uint64
	attrsOff      []uint32
	attrsSlab     []byte
	objectDocs    *bitmap.Bitmap
	tenantBitmaps bytemap.Table[*bitmap.Bitmap]
	kindBitmaps   bytemap.Table[*bitmap.Bitmap]
	memberBitmaps bytemap.Table[*bitmap.Bitmap]
	keyExists     bytemap.Table[*bitmap.Bitmap]
	keyVal        bytemap.Table[*bitmap.Bitmap]
	keyArrayElem  bytemap.Table[*bitmap.Bitmap]
}

// NumEntities returns the number of indexed entities.
func (idx *MultiMemberIndex) NumEntities() int { return int(idx.numEntities) }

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

// BuildMultiMemberIndex builds a MultiMemberIndex from entity rows and links.
func BuildMultiMemberIndex(entities []MultiMemberEntity, links []MultiMemberLink) (*MultiMemberIndex, error) {
	n := len(entities)
	idx := &MultiMemberIndex{
		numEntities: uint32(n),
		entityIDs:   make([]uint64, n),
		tsValues:    make([]int64, n),
		tsValid:     make([]uint64, (n+63)>>6),
		attrsOff:    make([]uint32, n+1),
	}
	entityToDoc := newTKU64Map(n)
	var tenantRaw, kindRaw, keyExistsRaw, keyValRaw, keyArrRaw, memberRaw bytemap.Table[[]uint32]
	var objDocs []uint32
	var encBuf, keyBuf []byte

	for i := range entities {
		e, docID := &entities[i], uint32(i)
		idx.entityIDs[i] = e.EntityID
		entityToDoc.put(e.EntityID, docID, false)
		if !e.TimestampNull {
			idx.tsValues[i] = e.Timestamp
			SetBit(idx.tsValid, i)
		}
		appendMMRawDocID(&tenantRaw, byteview.Bytes(e.TenantID), docID)
		appendMMRawDocID(&kindRaw, byteview.Bytes(e.Kind), docID)

		idx.attrsOff[i] = uint32(len(idx.attrsSlab))
		var err error
		if encBuf, err = jsonb.Encode(encBuf[:0], e.AttrsJSON); err != nil {
			return nil, err
		}
		idx.attrsSlab = append(idx.attrsSlab, encBuf...)
		v := jsonb.Value(encBuf)
		switch v.Kind() {
		case jsonb.Object:
			objDocs = append(objDocs, docID)
			for p := range v.Len() {
				k, val, ok := v.Pair(p)
				if !ok {
					continue
				}
				appendMMRawDocID(&keyExistsRaw, k, docID)
				switch val.Kind() {
				case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
					keyBuf = appendAttrKeyVal(keyBuf[:0], k, val)
					appendMMRawDocID(&keyValRaw, keyBuf, docID)
				case jsonb.Array:
					for ai := range val.Len() {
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
			for ai := range v.Len() {
				if elem, ok := v.Index(ai); ok {
					if s, ok := elem.Str(); ok {
						appendMMRawDocID(&keyExistsRaw, s, docID)
					}
				}
			}
		case jsonb.String:
			if s, ok := v.Str(); ok {
				appendMMRawDocID(&keyExistsRaw, s, docID)
			}
		}
	}
	idx.attrsOff[n] = uint32(len(idx.attrsSlab))
	for i := range links {
		if docID, ok := entityToDoc.get(links[i].EntityID); ok {
			appendMMRawDocID(&memberRaw, byteview.Bytes(links[i].AccountID), docID)
		}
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

// EstimatedBytes returns the approximate heap footprint of the index.
func (idx *MultiMemberIndex) EstimatedBytes() int {
	total := len(idx.entityIDs)*8 + len(idx.tsValues)*8 + len(idx.tsValid)*8 + len(idx.attrsOff)*4 + len(idx.attrsSlab) + idx.objectDocs.EstimatedBytes()
	for _, tbl := range []*bytemap.Table[*bitmap.Bitmap]{&idx.tenantBitmaps, &idx.kindBitmaps, &idx.memberBitmaps, &idx.keyExists, &idx.keyVal, &idx.keyArrayElem} {
		total += tbl.ArenaBytes()
		tbl.Iterate(func(_ []byte, bm *bitmap.Bitmap) bool { total += bm.EstimatedBytes(); return true })
	}
	return total
}

func appendAttrKeyVal(dst, key []byte, val jsonb.Value) []byte {
	dst = append(append(dst, key...), 0)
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
		return append(append(dst, 'S'), s...)
	case jsonb.Number:
		var numBuf [64]byte
		return appendCanonicalJSONNumber(append(dst, '#'), val.AppendText(numBuf[:0]))
	default:
		return append(dst, '?')
	}
}

// appendCanonicalJSONNumber normalizes JSON numbers to lossless "0" or [-]<sig>e<exp>.
func appendCanonicalJSONNumber(dst, raw []byte) []byte {
	if len(raw) == 0 {
		return append(dst, '0')
	}
	i, neg := 0, false
	if raw[i] == '-' {
		neg, i = true, i+1
	}
	var sig [128]byte
	sigLen, useHeap := 0, false
	var heapSig []byte
	seenDot, fracDigits := false, 0
	for ; i < len(raw); i++ {
		c := raw[i]
		if c >= '0' && c <= '9' {
			if !useHeap && sigLen < len(sig) {
				sig[sigLen], sigLen = c, sigLen+1
			} else {
				if !useHeap {
					useHeap, heapSig = true, append(heapSig, sig[:]...)
				}
				heapSig = append(heapSig, c)
			}
			if seenDot {
				fracDigits++
			}
		} else if c == '.' {
			seenDot = true
		} else {
			break
		}
	}
	exp := -fracDigits
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		eneg := i < len(raw) && raw[i] == '-'
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			i++
		}
		ev := 0
		for ; i < len(raw) && raw[i] >= '0' && raw[i] <= '9'; i++ {
			ev = ev*10 + int(raw[i]-'0')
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
	lo, hi := 0, len(digits)
	for lo < hi && digits[lo] == '0' {
		lo++
	}
	if lo == hi {
		return append(dst, '0')
	}
	for hi > lo && digits[hi-1] == '0' {
		hi--
		exp++
	}
	if neg {
		dst = append(dst, '-')
	}
	dst = append(append(dst, digits[lo:hi]...), 'e')
	return strconv.AppendInt(dst, int64(exp), 10)
}

func (idx *MultiMemberIndex) rowAt(docID uint32) MultiMemberRow {
	valid := tkBitIsSet(idx.tsValid, docID)
	var ts int64
	if valid {
		ts = idx.tsValues[docID]
	}
	return MultiMemberRow{EntityID: idx.entityIDs[docID], Timestamp: ts, TimestampNull: !valid}
}

func betterMMRow(a, b MultiMemberRow) bool {
	return DefaultRecencyOrder().Outranks(a.Timestamp, !a.TimestampNull, a.EntityID, b.Timestamp, !b.TimestampNull, b.EntityID)
}

type multiMemberPlan struct {
	posN, negN, memPresent, having int
	useHavingCheck, needVerify     bool
	needle                         jsonb.Value
}

// QueryInto executes q in compressed bitmap space, appending up to q.Limit rows to dst.
func (idx *MultiMemberIndex) QueryInto(dst []MultiMemberRow, q MultiMemberQuery, sc *MultiMemberScratch) ([]MultiMemberRow, error) {
	if sc == nil {
		sc = &MultiMemberScratch{}
	}
	sc.Stats = MultiMemberStats{}
	sc.hitBuf, sc.heap, sc.jsonbBuf, sc.keyBuf = sc.hitBuf[:0], sc.heap[:0], sc.jsonbBuf[:0], sc.keyBuf[:0]
	if q.Limit <= 0 || idx == nil || idx.numEntities == 0 {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}
	if len(q.Members) > mmMaxMembers {
		return dst, ErrMultiMemberLimit
	}
	plan, earlyAbort, err := idx.collectTerms(q, sc)
	if err != nil {
		return dst, err
	}
	if earlyAbort {
		sc.Stats.EarlyAborted = true
		return dst, nil
	}
	idx.intersectChunks(sc, &plan, q.Limit)
	return TopKDrainAppend(dst, sc.heap, betterMMRow), nil
}

func (idx *MultiMemberIndex) collectTerms(q MultiMemberQuery, sc *MultiMemberScratch) (multiMemberPlan, bool, error) {
	var plan multiMemberPlan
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
			sc.dedupMem[memCount], memCount = acct, memCount+1
		}
	}
	having := q.HavingCount
	if having == 0 {
		having = memCount
	}
	if having < 0 || having > memCount {
		return plan, true, nil
	}
	plan.having = having

	addPos := func(bm *bitmap.Bitmap) (bool, error) {
		if plan.posN >= mmMaxPosTerms {
			return false, ErrMultiMemberLimit
		}
		if bm == nil || bm.Card == 0 {
			return false, nil
		}
		sc.posTerms[plan.posN], plan.posN = bm, plan.posN+1
		return true, nil
	}
	for _, bm := range []*bitmap.Bitmap{lookupMMBitmap(&idx.tenantBitmaps, byteview.Bytes(q.TenantID)), lookupMMBitmap(&idx.kindBitmaps, byteview.Bytes(q.Kind))} {
		if ok, err := addPos(bm); err != nil || !ok {
			return plan, !ok && err == nil, err
		}
	}
	for _, hk := range q.HasKeys {
		if ok, err := addPos(lookupMMBitmap(&idx.keyExists, byteview.Bytes(hk))); err != nil || !ok {
			return plan, !ok && err == nil, err
		}
	}
	for _, nk := range q.NotHasKeys {
		if bm := lookupMMBitmap(&idx.keyExists, byteview.Bytes(nk)); bm != nil && bm.Card > 0 {
			if plan.negN >= mmMaxNegTerms {
				return plan, false, ErrMultiMemberLimit
			}
			sc.negTerms[plan.negN], plan.negN = bm, plan.negN+1
		}
	}
	if len(q.ContainsJSON) != 0 {
		var err error
		if sc.jsonbBuf, err = jsonb.Encode(sc.jsonbBuf[:0], q.ContainsJSON); err != nil {
			return plan, false, err
		}
		plan.needle = jsonb.Value(sc.jsonbBuf)
		if plan.needle.Kind() != jsonb.Object {
			plan.needVerify = true
		} else {
			if ok, err := addPos(idx.objectDocs); err != nil || !ok {
				return plan, !ok && err == nil, err
			}
			for p := range plan.needle.Len() {
				k, val, ok := plan.needle.Pair(p)
				if !ok {
					continue
				}
				switch val.Kind() {
				case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
					sc.keyBuf = appendAttrKeyVal(sc.keyBuf[:0], k, val)
					if ok, err := addPos(lookupMMBitmap(&idx.keyVal, sc.keyBuf)); err != nil || !ok {
						return plan, !ok && err == nil, err
					}
				case jsonb.Array:
					plan.needVerify = true
					if ok, err := addPos(lookupMMBitmap(&idx.keyExists, k)); err != nil || !ok {
						return plan, !ok && err == nil, err
					}
					for ai := range val.Len() {
						elem, ok := val.Index(ai)
						if !ok || plan.posN >= mmMaxPosTerms {
							continue
						}
						switch elem.Kind() {
						case jsonb.Null, jsonb.Bool, jsonb.String, jsonb.Number:
							sc.keyBuf = appendAttrKeyVal(sc.keyBuf[:0], k, elem)
							if ok, err := addPos(lookupMMBitmap(&idx.keyArrayElem, sc.keyBuf)); err != nil || !ok {
								return plan, !ok && err == nil, err
							}
						}
					}
				default:
					plan.needVerify = true
					if ok, err := addPos(lookupMMBitmap(&idx.keyExists, k)); err != nil || !ok {
						return plan, !ok && err == nil, err
					}
				}
			}
		}
	}
	if memCount > 0 {
		for i := range memCount {
			if bm := lookupMMBitmap(&idx.memberBitmaps, byteview.Bytes(sc.dedupMem[i])); bm != nil && bm.Card > 0 {
				sc.memTerms[plan.memPresent], plan.memPresent = bm, plan.memPresent+1
			}
		}
		if plan.memPresent < having {
			return plan, true, nil
		}
		if having == memCount {
			for i := range memCount {
				if ok, err := addPos(sc.memTerms[i]); err != nil || !ok {
					return plan, !ok && err == nil, err
				}
			}
		} else {
			plan.useHavingCheck = true
		}
	}
	sc.Stats.TermsMatched = plan.posN + plan.negN
	pos := sc.posTerms[:plan.posN]
	for i := 1; i < plan.posN; i++ {
		cur, j := pos[i], i-1
		for ; j >= 0 && pos[j].Card > cur.Card; j-- {
			pos[j+1] = pos[j]
		}
		pos[j+1] = cur
	}
	return plan, false, nil
}

func (idx *MultiMemberIndex) intersectChunks(sc *MultiMemberScratch, plan *multiMemberPlan, limit int) {
	pos, neg, mem := sc.posTerms[:plan.posN], sc.negTerms[:plan.negN], sc.memTerms[:plan.memPresent]
	rarest := pos[0]
	var cIdx [mmMaxPosTerms]int
	var negIdx [mmMaxNegTerms]int
	check := func(docOff uint16, baseDoc uint32, driverPos, secondPos int) {
		for t := range plan.posN {
			if t != driverPos && t != secondPos && !pos[t].ChunkContains(cIdx[t], docOff) {
				return
			}
		}
		for ni := range neg {
			if negIdx[ni] >= 0 && neg[ni].ChunkContains(negIdx[ni], docOff) {
				return
			}
		}
		idx.considerDoc(sc, baseDoc|uint32(docOff), mem, plan, limit)
	}
	for rc := range rarest.Chunks {
		ck, driverPos, minCard := rarest.Chunks[rc].Key, 0, rarest.Chunks[rc].Card
		cIdx[0] = rc
		missing := false
		for t := 1; t < plan.posN; t++ {
			ci := pos[t].FindChunk(ck)
			if ci < 0 {
				missing = true
				break
			}
			cIdx[t] = ci
			if c := pos[t].Chunks[ci].Card; c < minCard {
				minCard, driverPos = c, t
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
		driverBM, baseDoc := pos[driverPos], uint32(ck)<<bitmap.ChunkBits
		driverCh := &driverBM.Chunks[cIdx[driverPos]]
		if driverCh.Kind == bitmap.ChunkArray && driverCh.Card <= mmSparseProbe {
			secondPos, secondCard := -1, uint32(0)
			for t := range plan.posN {
				if t != driverPos {
					if ch := &pos[t].Chunks[cIdx[t]]; ch.Kind == bitmap.ChunkArray && (secondPos < 0 || ch.Card < secondCard) {
						secondPos, secondCard = t, ch.Card
					}
				}
			}
			arrA := driverBM.Arrays[driverCh.ArrOff : driverCh.ArrOff+uint32(driverCh.ArrLen)]
			if secondPos >= 0 {
				sBM := pos[secondPos]
				sCh := &sBM.Chunks[cIdx[secondPos]]
				arrB := sBM.Arrays[sCh.ArrOff : sCh.ArrOff+uint32(sCh.ArrLen)]
				for ia, ib := 0, 0; ia < len(arrA) && ib < len(arrB); {
					if arrA[ia] < arrB[ib] {
						ia++
					} else if arrB[ib] < arrA[ia] {
						ib++
					} else {
						check(arrA[ia], baseDoc, driverPos, secondPos)
						ia, ib = ia+1, ib+1
					}
				}
			} else {
				for _, lo := range arrA {
					check(lo, baseDoc, driverPos, -1)
				}
			}
			continue
		}
		driverBM.LoadChunkInto(&sc.workWords, cIdx[driverPos])
		nonEmpty := true
		for t := range plan.posN {
			if t == driverPos {
				continue
			}
			var ok bool
			if sc.hitBuf, ok = pos[t].AndChunkInto(&sc.workWords, cIdx[t], sc.hitBuf); !ok {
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
			for w := sc.workWords[wi]; w != 0; w &= w - 1 {
				idx.considerDoc(sc, baseDoc|uint32(wi<<6|bits.TrailingZeros64(w)), mem, plan, limit)
			}
		}
	}
}

func (idx *MultiMemberIndex) considerDoc(sc *MultiMemberScratch, docID uint32, mem []*bitmap.Bitmap, plan *multiMemberPlan, limit int) {
	sc.Stats.CandidatesChecked++
	if plan.useHavingCheck {
		hits, rem := 0, len(mem)
		for i := range mem {
			if mem[i].Contains(docID) {
				if hits++; hits >= plan.having {
					break
				}
			}
			if rem--; hits+rem < plan.having {
				return
			}
		}
		if hits < plan.having {
			return
		}
	}
	if plan.needVerify {
		sc.Stats.JSONBVerified++
		s, e := idx.attrsOff[docID], idx.attrsOff[docID+1]
		if !jsonb.Contains(jsonb.Value(idx.attrsSlab[s:e]), plan.needle) {
			return
		}
	}
	sc.heap, _ = TopKPush(sc.heap, limit, idx.rowAt(docID), betterMMRow)
}
