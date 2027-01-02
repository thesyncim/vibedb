package driver

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/jsonb"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maxJSONBShredKeys     = 16
	maxJSONBFallbackKeys  = max(32, exprjit.MaxCols)
	maxJSONBContainsCache = 16
)

type jsonbKeyMode uint8

const (
	jsonbModeNone jsonbKeyMode = iota
	jsonbModeTag
	jsonbModePresent
	jsonbModeI64
	jsonbModeF64
	jsonbModeBool
	jsonbModeStr
	jsonbModeStrRaw
	jsonbModeBitmap
	jsonbModeStrPrefixBE
)

// jsonbBindMeta describes a single JSONB sub-column or predicate bitmap binding
// carried inside durableBoundNode so it flows through directColumnarScan,
// multiAgg, groupBy, and topK without global registries or scan-file changes.
type jsonbBindMeta struct {
	mode          jsonbKeyMode
	key           string
	exprCol       uint8
	strCol        uint8
	bitsetSlot    uint8
	isRawStr      bool
	isExistsParam bool
	hasExprCol    bool
	hasStrCol     bool
	needleRaw     []byte // encoded vibeexpr/jsonb needle for literal @>
	argIdx        int    // >= 0 for dynamic param ($1) in @> / ?
	dynOwner      *directJSONBCol
	dynEnc        jsonb.Encoder
	dynParam      []byte
	dynArgBuf     []byte
	dynNeedle     []byte
	dynBits       []uint64
}

type jsonbKeyData struct {
	key            string
	keyBytes       []byte
	tags           []int64
	present        []int64
	i64s           []int64
	i64Nulls       []uint64
	f64s           []float64
	f64Nulls       []uint64
	bools          []int64
	boolNulls      []uint64
	strViews       []exprjit.StringView16
	strArena       exprjit.StringArena
	strNulls       []uint64
	allASCII       bool
	rawStrViews    []exprjit.StringView16
	rawStrArena    exprjit.StringArena
	rawStrNulls    []uint64
	rawStrAllASCII bool
	strPrefixBE    []int64
	hasBigNum      bool
	strBuilt       bool
	rawStrBuilt    bool
	prefixBuilt    bool
	numParseBuilt  bool
	numParseI64    []int64
	numParseF64    []float64
	numParseNulls  []uint64
	numParseAllInt bool
	numParseOK     bool
	tagsBuilt      bool
	presentBuilt   bool
	i64Built       bool
	f64Built       bool
	boolBuilt      bool
	fbMask         []uint64
	fbNulls        []uint64
	fbStrEqMask    []uint64
	fbStrEqNulls   []uint64
	fbStrEqTarget  []byte
	fbStrEqPrefix  bool
	fbStrEqGen     uint64
}

type jsonbContainsCacheEntry struct {
	needle []byte
	bits   []uint64
}

type directJSONBCol struct {
	mu            sync.RWMutex
	ok            bool
	allObjects    bool
	rows          int
	gen           uint64
	col           exprjit.JSONBCol
	enc           jsonb.Encoder
	rowNulls      []uint64
	rowIDs        []int64
	tmpBuf        []byte
	shred         []jsonbKeyData
	shredIdx      map[string]int
	fbKeys        []*jsonbKeyData
	fbIdx         map[string]int
	fbEvict       int
	contains      []jsonbContainsCacheEntry
	containsEvict int
}

func growI64Slice(dst []int64, n int) []int64 {
	if cap(dst) < n {
		return make([]int64, n)
	}
	return dst[:n]
}

func growF64Slice(dst []float64, n int) []float64 {
	if cap(dst) < n {
		return make([]float64, n)
	}
	return dst[:n]
}

func growU64Cleared(dst []uint64, n int) []uint64 {
	if cap(dst) < n {
		return make([]uint64, n)
	}
	dst = dst[:n]
	clear(dst)
	return dst
}

func setBit(bits []uint64, row int) {
	bits[row>>6] |= uint64(1) << uint(row&63)
}

func getBit(bits []uint64, row int) bool {
	w := row >> 6
	return w < len(bits) && (bits[w]&(uint64(1)<<uint(row&63))) != 0
}

func bytesAllASCIIFast(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&0x8080808080808080 != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= 0x80 {
			return false
		}
	}
	return true
}

func compareJSONBKey(a, b string) int {
	if len(a) != len(b) {
		return cmp.Compare(len(a), len(b))
	}
	return cmp.Compare(a, b)
}

func compareJSONBKeyBytes(a []byte, b string) int {
	if len(a) != len(b) {
		return cmp.Compare(len(a), len(b))
	}
	return cmp.Compare(byteview.String(a), b)
}

func jsonbNumberExactFloat64(v jsonb.Value) (f float64, exactI64 int64, isInt, exactF64 bool) {
	if iv, ok := v.Int64(); ok {
		f = float64(iv)
		abs := uint64(iv)
		if iv < 0 {
			abs = 0 - abs
		}
		return f, iv, true, abs <= (uint64(1) << 53)
	}
	f, ok := v.Float64()
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, 0, false, false
	}
	// Verify fractional decimal has at most 15 significant digits so float64
	// never conflates distinct high-precision PostgreSQL numeric values.
	var rawBuf [64]byte
	txt := v.AppendText(rawBuf[:0])
	if len(txt) <= 18 {
		sig := 0
		started := false
		for _, ch := range txt {
			if ch == 'e' || ch == 'E' {
				break
			}
			if ch < '0' || ch > '9' {
				continue
			}
			if ch != '0' {
				started = true
			}
			if started {
				sig++
			}
		}
		if sig <= 15 {
			return f, 0, false, true
		}
	}
	return 0, 0, false, false
}

func jsonbDocValueAt(col exprjit.JSONBCol, row int) (jsonb.Value, bool) {
	if row < 0 || row+1 >= len(col.Offsets) {
		return nil, false
	}
	start, end := int(col.Offsets[row]), int(col.Offsets[row+1])
	if start < 0 || end < start || end > len(col.Data) {
		return nil, false
	}
	return jsonb.Value(col.Data[start:end]), true
}

func jsonbKindToTypeCode(k jsonb.Kind) int64 {
	switch k {
	case jsonb.Null:
		return exprjit.JSONBTypeNull
	case jsonb.Bool:
		return exprjit.JSONBTypeBool
	case jsonb.Number:
		return exprjit.JSONBTypeNumber
	case jsonb.String:
		return exprjit.JSONBTypeString
	case jsonb.Array:
		return exprjit.JSONBTypeArray
	case jsonb.Object:
		return exprjit.JSONBTypeObject
	default:
		return exprjit.JSONBTypeMissing
	}
}

func (c *directColumnarCol) ensureJSONB(rows int) (*directJSONBCol, bool) {
	if c.typ != columnbatch.TypeDynamic {
		return nil, false
	}
	c.jsonbOnce.Do(func() {
		j := &directJSONBCol{
			allObjects: true,
			rows:       rows,
			gen:        1,
		}
		c.jsonb = j
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			return
		}
		j.col.Offsets = make([]uint32, rows+1)
		j.rowIDs = getSharedArrayRowIdx(rows)
		if c.hasNulls {
			nw := columnbatch.NullWords(rows)
			j.rowNulls = make([]uint64, nw)
			copy(j.rowNulls, c.nulls[:min(len(c.nulls), nw)])
		}
		var freq map[string]int
		arena := c.arena
		arenaLen := uint64(len(arena))
		// Pre-size and grow j.col.Data geometrically: jsonb.Encoder.Encode
		// reallocates exact-fit (len+total), which is O(N^2) across rows.
		if arenaLen > 0 {
			initCap := min(arenaLen+arenaLen/4+64, uint64(math.MaxUint32))
			j.col.Data = make([]byte, 0, initCap)
		}
		for r := range rows {
			j.col.Offsets[r] = uint32(len(j.col.Data))
			if c.hasNulls && c.isNull(r) {
				continue
			}
			off := uint64(c.byteOff[r])
			ln := uint64(c.byteLen[r])
			if off > arenaLen || ln > arenaLen-off {
				return
			}
			if rem := uint64(cap(j.col.Data) - len(j.col.Data)); rem < ln+64 {
				need := uint64(len(j.col.Data)) + ln + 64
				newCap := max(need, uint64(cap(j.col.Data))*2)
				if need <= math.MaxUint32 && newCap > math.MaxUint32 {
					newCap = math.MaxUint32
				}
				if newCap <= math.MaxUint32 {
					grown := make([]byte, len(j.col.Data), newCap)
					copy(grown, j.col.Data)
					j.col.Data = grown
				}
			}
			prevLen := len(j.col.Data)
			var err error
			j.col.Data, err = j.enc.Encode(j.col.Data, arena[off:off+ln])
			if err != nil || uint64(len(j.col.Data)) > math.MaxUint32 {
				return
			}
			doc := jsonb.Value(j.col.Data[prevLen:])
			if doc.Kind() != jsonb.Object {
				j.allObjects = false
				continue
			}
			if freq == nil {
				freq = make(map[string]int, 32)
			}
			accumulateJSONBKeyFreq(doc, freq)
		}
		j.col.Offsets[rows] = uint32(len(j.col.Data))
		j.shredHotKeys(freq, rows)
		j.ok = true
	})
	j := c.jsonb
	if j == nil || !j.ok {
		return j, false
	}
	return j, true
}

func accumulateJSONBKeyFreq(doc jsonb.Value, freq map[string]int) {
	nPairs := doc.Len()
	for pi := range nPairs {
		kb, _, ok := doc.Pair(pi)
		if !ok {
			break
		}
		ks := byteview.String(kb)
		if cnt, exists := freq[ks]; exists {
			freq[ks] = cnt + 1
		} else if len(freq) < 256 {
			freq[string(kb)] = 1
		}
	}
}

func (j *directJSONBCol) shredHotKeys(freq map[string]int, rows int) {
	if len(freq) == 0 || rows == 0 {
		return
	}
	type kv struct {
		key  string
		freq int
	}
	items := make([]kv, 0, len(freq))
	for k, f := range freq {
		items = append(items, kv{key: k, freq: f})
	}
	slices.SortFunc(items, func(a, b kv) int {
		if a.freq != b.freq {
			return cmp.Compare(b.freq, a.freq)
		}
		return cmp.Compare(a.key, b.key)
	})
	if len(items) > maxJSONBShredKeys {
		items = items[:maxJSONBShredKeys]
	}
	// Sort hot keys in PostgreSQL jsonb storage order (length, then bytes) so
	// shredRow can merge-walk object pairs in O(nPairs + nKeys) instead of
	// calling binary search for every shredded key on every row.
	slices.SortFunc(items, func(a, b kv) int {
		return compareJSONBKey(a.key, b.key)
	})
	nKeys := len(items)
	j.shredIdx = make(map[string]int, nKeys)
	j.shred = make([]jsonbKeyData, nKeys)
	nw := columnbatch.NullWords(rows)
	// Allocate backing arrays as 4 slabs instead of 9*nKeys heap objects.
	keyLen := 0
	for _, it := range items {
		keyLen += len(it.key)
	}
	keySlab := make([]byte, 0, keyLen)
	i64Slab := make([]int64, nKeys*rows*4)
	f64Slab := make([]float64, nKeys*rows)
	nullSlab := make([]uint64, nKeys*nw*3)
	iOff, fOff, nOff := 0, 0, 0
	for i, it := range items {
		sk := &j.shred[i]
		sk.key = it.key
		kStart := len(keySlab)
		keySlab = append(keySlab, it.key...)
		sk.keyBytes = keySlab[kStart:len(keySlab):len(keySlab)]
		sk.tags = i64Slab[iOff : iOff+rows : iOff+rows]
		iOff += rows
		sk.present = i64Slab[iOff : iOff+rows : iOff+rows]
		iOff += rows
		sk.i64s = i64Slab[iOff : iOff+rows : iOff+rows]
		iOff += rows
		sk.bools = i64Slab[iOff : iOff+rows : iOff+rows]
		iOff += rows
		sk.f64s = f64Slab[fOff : fOff+rows : fOff+rows]
		fOff += rows
		sk.i64Nulls = nullSlab[nOff : nOff+nw : nOff+nw]
		nOff += nw
		sk.f64Nulls = nullSlab[nOff : nOff+nw : nOff+nw]
		nOff += nw
		sk.boolNulls = nullSlab[nOff : nOff+nw : nOff+nw]
		nOff += nw
		sk.tagsBuilt = true
		sk.presentBuilt = true
		sk.i64Built = true
		sk.f64Built = true
		sk.boolBuilt = true
		j.shredIdx[it.key] = i
	}
	hasNulls := len(j.rowNulls) > 0
	for r := range rows {
		j.shredRow(r, hasNulls)
	}
}

func markShreddedKeyMissing(sk *jsonbKeyData, r int, present int64) {
	sk.tags[r] = exprjit.JSONBTypeMissing
	sk.present[r] = present
	sk.i64s[r] = 0
	sk.f64s[r] = 0
	sk.bools[r] = 0
	setBit(sk.i64Nulls, r)
	setBit(sk.f64Nulls, r)
	setBit(sk.boolNulls, r)
}

func (j *directJSONBCol) shredRow(r int, hasNulls bool) {
	shred := j.shred
	if hasNulls && getBit(j.rowNulls, r) {
		for i := range shred {
			markShreddedKeyMissing(&shred[i], r, 0)
		}
		return
	}
	doc, ok := jsonbDocValueAt(j.col, r)
	if !ok || doc.Kind() != jsonb.Object {
		for i := range shred {
			sk := &shred[i]
			var pres int64
			if ok && doc.Exists(sk.keyBytes) {
				pres = 1
			}
			markShreddedKeyMissing(sk, r, pres)
		}
		return
	}
	nPairs := doc.Len()
	if nPairs > len(shred)*4 {
		for i := range shred {
			sk := &shred[i]
			sub, found := doc.GetString(sk.key)
			if !found {
				markShreddedKeyMissing(sk, r, 0)
				continue
			}
			shredKeyValue(sk, r, sub)
		}
		return
	}
	pi, si := 0, 0
	for pi < nPairs && si < len(shred) {
		kb, sub, okP := doc.Pair(pi)
		if !okP {
			break
		}
		sk := &shred[si]
		c := compareJSONBKeyBytes(kb, sk.key)
		if c == 0 {
			shredKeyValue(sk, r, sub)
			pi++
			si++
		} else if c < 0 {
			pi++
		} else {
			markShreddedKeyMissing(sk, r, 0)
			si++
		}
	}
	for ; si < len(shred); si++ {
		markShreddedKeyMissing(&shred[si], r, 0)
	}
}

func shredKeyValue(sk *jsonbKeyData, r int, sub jsonb.Value) {
	sk.present[r] = 1
	kind := sub.Kind()
	sk.tags[r] = jsonbKindToTypeCode(kind)
	switch kind {
	case jsonb.Number:
		f, iv, isInt, exactF64 := jsonbNumberExactFloat64(sub)
		if isInt {
			sk.i64s[r] = iv
			if !exactF64 {
				sk.hasBigNum = true
			}
		} else {
			sk.i64s[r] = 0
			setBit(sk.i64Nulls, r)
		}
		if exactF64 {
			sk.f64s[r] = f
		} else {
			sk.hasBigNum = true
			sk.f64s[r] = 0
			setBit(sk.f64Nulls, r)
		}
		sk.bools[r] = 0
		setBit(sk.boolNulls, r)
	case jsonb.Bool:
		if bv, _ := sub.Bool(); bv {
			sk.bools[r] = 1
		} else {
			sk.bools[r] = 0
		}
		sk.i64s[r] = 0
		sk.f64s[r] = 0
		setBit(sk.i64Nulls, r)
		setBit(sk.f64Nulls, r)
	default:
		sk.i64s[r] = 0
		sk.f64s[r] = 0
		sk.bools[r] = 0
		setBit(sk.i64Nulls, r)
		setBit(sk.f64Nulls, r)
		setBit(sk.boolNulls, r)
	}
}

func (j *directJSONBCol) getKeyData(key string) *jsonbKeyData {
	j.mu.RLock()
	if idx, ok := j.shredIdx[key]; ok {
		kd := &j.shred[idx]
		j.mu.RUnlock()
		return kd
	}
	if idx, ok := j.fbIdx[key]; ok {
		kd := j.fbKeys[idx]
		j.mu.RUnlock()
		return kd
	}
	j.mu.RUnlock()

	j.mu.Lock()
	defer j.mu.Unlock()
	if idx, ok := j.shredIdx[key]; ok {
		return &j.shred[idx]
	}
	if j.fbIdx == nil {
		j.fbIdx = make(map[string]int, 8)
	}
	if idx, ok := j.fbIdx[key]; ok {
		return j.fbKeys[idx]
	}
	kd := &jsonbKeyData{
		key:      key,
		keyBytes: []byte(key),
	}
	if len(j.fbKeys) >= maxJSONBFallbackKeys {
		// Replace evicted slot with a fresh struct so pointers and slices
		// already handed out to concurrent callers are never mutated in place.
		idx := j.fbEvict % len(j.fbKeys)
		j.fbEvict++
		delete(j.fbIdx, j.fbKeys[idx].key)
		j.fbKeys[idx] = kd
		j.fbIdx[key] = idx
		return kd
	}
	idx := len(j.fbKeys)
	j.fbKeys = append(j.fbKeys, kd)
	j.fbIdx[key] = idx
	return kd
}
