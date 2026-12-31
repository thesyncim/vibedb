package driver

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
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
	freq           int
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
	hasNonIntNum   bool
	hasBigNum      bool
	hasNonStr      bool
	hasNonBool     bool
	hasNonNum      bool
	hasNonNumParse bool
	allNonNullStr  bool
	strBuilt       bool
	rawStrBuilt    bool
	prefixBuilt    bool
	numParseBuilt  bool
	numParseI64    []int64
	numParseF64    []float64
	numParseNulls  []uint64
	numParseAllInt bool
	numParseOK     bool
	isFallback     bool
	tagsBuilt      bool
	presentBuilt   bool
	i64Built       bool
	f64Built       bool
	boolBuilt      bool
	fbMask         []uint64
	fbNulls        []uint64
	fbStrEqMask    []uint64
	fbStrEqNulls   []uint64
	fbStrEqKey     []byte
	fbStrEqTarget  []byte
	fbStrEqPrefix  bool
	fbStrEqGen     uint64
}

func (k *jsonbKeyData) reset() {
	k.key = ""
	k.keyBytes = k.keyBytes[:0]
	k.freq = 0
	k.tags = k.tags[:0]
	k.present = k.present[:0]
	k.i64s = k.i64s[:0]
	k.i64Nulls = k.i64Nulls[:0]
	k.f64s = k.f64s[:0]
	k.f64Nulls = k.f64Nulls[:0]
	k.bools = k.bools[:0]
	k.boolNulls = k.boolNulls[:0]
	k.strViews = k.strViews[:0]
	k.strArena.Reset()
	k.strNulls = k.strNulls[:0]
	k.allASCII = true
	k.rawStrViews = k.rawStrViews[:0]
	k.rawStrArena.Reset()
	k.rawStrNulls = k.rawStrNulls[:0]
	k.rawStrAllASCII = true
	k.strPrefixBE = k.strPrefixBE[:0]
	k.hasNonIntNum = false
	k.hasBigNum = false
	k.hasNonStr = false
	k.hasNonBool = false
	k.hasNonNum = false
	k.hasNonNumParse = false
	k.allNonNullStr = true
	k.strBuilt = false
	k.rawStrBuilt = false
	k.prefixBuilt = false
	k.numParseBuilt = false
	k.numParseI64 = k.numParseI64[:0]
	k.numParseF64 = k.numParseF64[:0]
	k.numParseNulls = k.numParseNulls[:0]
	k.numParseAllInt = false
	k.numParseOK = false
	k.isFallback = false
	k.tagsBuilt = false
	k.presentBuilt = false
	k.i64Built = false
	k.f64Built = false
	k.boolBuilt = false
	k.fbMask = k.fbMask[:0]
	k.fbNulls = k.fbNulls[:0]
	k.fbStrEqMask = k.fbStrEqMask[:0]
	k.fbStrEqNulls = k.fbStrEqNulls[:0]
	k.fbStrEqTarget = k.fbStrEqTarget[:0]
	k.fbStrEqPrefix = false
	k.fbStrEqGen = 0
}

type jsonbContainsCacheEntry struct {
	needle []byte
	bits   []uint64
}

type directJSONBCol struct {
	mu            sync.Mutex
	built         bool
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

func (j *directJSONBCol) reset() {
	j.built = false
	j.ok = false
	j.allObjects = true
	j.rows = 0
	j.col.Data = j.col.Data[:0]
	j.col.Offsets = j.col.Offsets[:0]
	j.rowNulls = j.rowNulls[:0]
	j.rowIDs = j.rowIDs[:0]
	j.tmpBuf = j.tmpBuf[:0]
	for i := range j.shred {
		j.shred[i].reset()
	}
	j.shred = j.shred[:0]
	clear(j.shredIdx)
	for i := range j.fbKeys {
		j.fbKeys[i].reset()
	}
	j.fbKeys = j.fbKeys[:0]
	clear(j.fbIdx)
	for i := range j.contains {
		j.contains[i].needle = j.contains[i].needle[:0]
		j.contains[i].bits = j.contains[i].bits[:0]
	}
	j.contains = j.contains[:0]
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
	for _, ch := range b {
		if ch >= 0x80 {
			return false
		}
	}
	return true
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
			built:      true,
			allObjects: true,
			rows:       rows,
			gen:        1,
		}
		c.jsonb = j
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			return
		}
		j.col.Offsets = make([]uint32, rows+1)
		j.rowIDs = growI64Slice(j.rowIDs, rows)
		if c.hasNulls {
			nw := columnbatch.NullWords(rows)
			j.rowNulls = make([]uint64, nw)
			copy(j.rowNulls, c.nulls[:min(len(c.nulls), nw)])
		}
		var freq map[string]int
		arena := c.arena
		arenaLen := uint64(len(arena))
		for r := range rows {
			j.rowIDs[r] = int64(r)
			j.col.Offsets[r] = uint32(len(j.col.Data))
			if c.hasNulls && c.isNull(r) {
				continue
			}
			off := uint64(c.byteOff[r])
			ln := uint64(c.byteLen[r])
			if off > arenaLen || ln > arenaLen-off {
				return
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
	if j.shredIdx == nil {
		j.shredIdx = make(map[string]int, len(items))
	} else {
		clear(j.shredIdx)
	}
	if cap(j.shred) < len(items) {
		j.shred = make([]jsonbKeyData, len(items))
	} else {
		j.shred = j.shred[:len(items)]
	}
	nw := columnbatch.NullWords(rows)
	for i, it := range items {
		sk := &j.shred[i]
		sk.reset()
		sk.key = it.key
		sk.keyBytes = append(sk.keyBytes[:0], it.key...)
		sk.freq = it.freq
		sk.tags = growI64Slice(sk.tags, rows)
		sk.present = growI64Slice(sk.present, rows)
		sk.i64s = growI64Slice(sk.i64s, rows)
		sk.i64Nulls = growU64Cleared(sk.i64Nulls, nw)
		sk.f64s = growF64Slice(sk.f64s, rows)
		sk.f64Nulls = growU64Cleared(sk.f64Nulls, nw)
		sk.bools = growI64Slice(sk.bools, rows)
		sk.boolNulls = growU64Cleared(sk.boolNulls, nw)
		sk.tagsBuilt = true
		sk.presentBuilt = true
		sk.i64Built = true
		sk.f64Built = true
		sk.boolBuilt = true
		j.shredIdx[it.key] = i
	}
	hasNulls := len(j.rowNulls) > 0
	for r := range rows {
		if hasNulls && getBit(j.rowNulls, r) {
			for i := range j.shred {
				sk := &j.shred[i]
				sk.tags[r] = exprjit.JSONBTypeMissing
				sk.present[r] = 0
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
				setBit(sk.boolNulls, r)
			}
			continue
		}
		doc, ok := jsonbDocValueAt(j.col, r)
		if !ok || doc.Kind() != jsonb.Object {
			for i := range j.shred {
				sk := &j.shred[i]
				sk.tags[r] = exprjit.JSONBTypeMissing
				if ok && doc.Exists(sk.keyBytes) {
					sk.present[r] = 1
				} else {
					sk.present[r] = 0
				}
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
				setBit(sk.boolNulls, r)
			}
			continue
		}
		for i := range j.shred {
			sk := &j.shred[i]
			sub, found := doc.Get(sk.keyBytes)
			if !found {
				sk.tags[r] = exprjit.JSONBTypeMissing
				sk.present[r] = 0
				sk.i64s[r] = 0
				sk.f64s[r] = 0
				sk.bools[r] = 0
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
				setBit(sk.boolNulls, r)
				continue
			}
			sk.present[r] = 1
			kind := sub.Kind()
			sk.tags[r] = jsonbKindToTypeCode(kind)
			switch kind {
			case jsonb.Number:
				sk.hasNonBool = true
				sk.hasNonStr = true
				sk.allNonNullStr = false
				f, iv, isInt, exactF64 := jsonbNumberExactFloat64(sub)
				if isInt {
					sk.i64s[r] = iv
					if !exactF64 {
						sk.hasBigNum = true
					}
				} else {
					sk.hasNonIntNum = true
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
				sk.hasNonNum = true
				sk.hasNonStr = true
				sk.allNonNullStr = false
				bv, _ := sub.Bool()
				if bv {
					sk.bools[r] = 1
				} else {
					sk.bools[r] = 0
				}
				sk.i64s[r] = 0
				sk.f64s[r] = 0
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
			case jsonb.String:
				sk.hasNonNum = true
				sk.hasNonBool = true
				sk.i64s[r] = 0
				sk.f64s[r] = 0
				sk.bools[r] = 0
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
				setBit(sk.boolNulls, r)
			case jsonb.Null:
				sk.i64s[r] = 0
				sk.f64s[r] = 0
				sk.bools[r] = 0
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
				setBit(sk.boolNulls, r)
			default:
				sk.hasNonNum = true
				sk.hasNonBool = true
				sk.hasNonStr = true
				sk.allNonNullStr = false
				sk.i64s[r] = 0
				sk.f64s[r] = 0
				sk.bools[r] = 0
				setBit(sk.i64Nulls, r)
				setBit(sk.f64Nulls, r)
				setBit(sk.boolNulls, r)
			}
		}
	}
}

func (j *directJSONBCol) getKeyData(key string) *jsonbKeyData {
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
	if len(j.fbKeys) >= maxJSONBFallbackKeys {
		// Replace evicted slot with a fresh struct so pointers and slices
		// already handed out to concurrent callers are never mutated in place.
		idx := j.fbEvict % len(j.fbKeys)
		j.fbEvict++
		delete(j.fbIdx, j.fbKeys[idx].key)
		kd := &jsonbKeyData{
			key:        key,
			keyBytes:   []byte(key),
			isFallback: true,
		}
		j.fbKeys[idx] = kd
		j.fbIdx[key] = idx
		return kd
	}
	idx := len(j.fbKeys)
	kd := &jsonbKeyData{
		key:        key,
		keyBytes:   []byte(key),
		isFallback: true,
	}
	j.fbKeys = append(j.fbKeys, kd)
	j.fbIdx[key] = idx
	return kd
}

func (j *directJSONBCol) ensureTags(kd *jsonbKeyData) ([]int64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.ensureTagsLocked(kd)
}

func (j *directJSONBCol) ensureTagsLocked(kd *jsonbKeyData) ([]int64, bool) {
	if kd.tagsBuilt {
		return kd.tags[:j.rows], true
	}
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	kd.tags = growI64Slice(kd.tags, rows)
	kd.fbNulls = growU64Cleared(kd.fbNulls, nw)
	if _, err := exprjit.EvalJSONBTypeOfBatch(j.col, kd.keyBytes, j.rowNulls, kd.tags, kd.fbNulls); err != nil {
		return nil, false
	}
	kd.tagsBuilt = true
	return kd.tags[:rows], true
}

func (j *directJSONBCol) ensurePresent(kd *jsonbKeyData) ([]int64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if kd.presentBuilt {
		return kd.present[:j.rows], true
	}
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	kd.present = growI64Slice(kd.present, rows)
	if j.allObjects {
		kd.fbMask = growU64Cleared(kd.fbMask, nw)
		kd.fbNulls = growU64Cleared(kd.fbNulls, nw)
		if _, err := exprjit.EvalJSONBHasKeyBatch(j.col, kd.keyBytes, j.rowNulls, kd.fbMask, kd.fbNulls); err != nil {
			return nil, false
		}
		for r := range rows {
			if getBit(kd.fbMask, r) {
				kd.present[r] = 1
			} else {
				kd.present[r] = 0
			}
		}
	} else {
		hasNulls := len(j.rowNulls) > 0
		for r := range rows {
			if hasNulls && getBit(j.rowNulls, r) {
				kd.present[r] = 0
				continue
			}
			doc, ok := jsonbDocValueAt(j.col, r)
			if ok && doc.Exists(kd.keyBytes) {
				kd.present[r] = 1
			} else {
				kd.present[r] = 0
			}
		}
	}
	kd.presentBuilt = true
	return kd.present[:rows], true
}

func (j *directJSONBCol) ensureI64(kd *jsonbKeyData) ([]int64, []uint64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if kd.i64Built {
		return kd.i64s[:j.rows], kd.i64Nulls, true
	}
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	kd.i64s = growI64Slice(kd.i64s, rows)
	kd.i64Nulls = growU64Cleared(kd.i64Nulls, nw)
	if _, err := exprjit.EvalJSONBGetI64Batch(j.col, kd.keyBytes, j.rowNulls, kd.i64s, kd.i64Nulls); err != nil {
		return nil, nil, false
	}
	// Check whether any row has a non-integer number so CASE WHEN type='number' chooses f64 when needed.
	tags, ok := j.ensureTagsLocked(kd)
	if !ok {
		return nil, nil, false
	}
	for r := range rows {
		if tags[r] == exprjit.JSONBTypeNumber && getBit(kd.i64Nulls, r) {
			kd.hasNonIntNum = true
			break
		}
	}
	kd.i64Built = true
	return kd.i64s[:rows], kd.i64Nulls, true
}

func (j *directJSONBCol) ensureF64(kd *jsonbKeyData) ([]float64, []uint64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if kd.f64Built {
		return kd.f64s[:j.rows], kd.f64Nulls, !kd.hasBigNum
	}
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	kd.f64s = growF64Slice(kd.f64s, rows)
	kd.f64Nulls = growU64Cleared(kd.f64Nulls, nw)
	if _, err := exprjit.EvalJSONBGetF64Batch(j.col, kd.keyBytes, j.rowNulls, kd.f64s, kd.f64Nulls); err != nil {
		return nil, nil, false
	}
	hasNulls := len(j.rowNulls) > 0
	for r := range rows {
		if getBit(kd.f64Nulls, r) || (hasNulls && getBit(j.rowNulls, r)) {
			continue
		}
		f := kd.f64s[r]
		if math.IsNaN(f) || math.IsInf(f, 0) {
			kd.hasBigNum = true
			setBit(kd.f64Nulls, r)
			continue
		}
		doc, ok := jsonbDocValueAt(j.col, r)
		if !ok || doc.Kind() != jsonb.Object {
			continue
		}
		sub, found := doc.Get(kd.keyBytes)
		if found && sub.Kind() == jsonb.Number {
			if _, _, _, exact := jsonbNumberExactFloat64(sub); !exact {
				kd.hasBigNum = true
				break
			}
		}
	}
	kd.f64Built = true
	return kd.f64s[:rows], kd.f64Nulls, !kd.hasBigNum
}

func (j *directJSONBCol) ensureBool(kd *jsonbKeyData) ([]int64, []uint64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if kd.boolBuilt {
		return kd.bools[:j.rows], kd.boolNulls, true
	}
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	kd.bools = growI64Slice(kd.bools, rows)
	kd.boolNulls = growU64Cleared(kd.boolNulls, nw)
	if _, err := exprjit.EvalJSONBGetBoolBatch(j.col, kd.keyBytes, j.rowNulls, kd.bools, kd.boolNulls); err != nil {
		return nil, nil, false
	}
	kd.boolBuilt = true
	return kd.bools[:rows], kd.boolNulls, true
}

func (j *directJSONBCol) ensureStrViews(kd *jsonbKeyData, rawOnly bool) ([]exprjit.StringView16, []byte, []uint64, bool, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.ensureStrViewsLocked(kd, rawOnly)
}

func (j *directJSONBCol) ensureStrViewsLocked(kd *jsonbKeyData, rawOnly bool) ([]exprjit.StringView16, []byte, []uint64, bool, bool) {
	if rawOnly && kd.rawStrBuilt {
		return kd.rawStrViews[:j.rows], kd.rawStrArena.Bytes(), kd.rawStrNulls, kd.rawStrAllASCII, true
	}
	if !rawOnly && kd.strBuilt {
		return kd.strViews[:j.rows], kd.strArena.Bytes(), kd.strNulls, kd.allASCII, true
	}
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	hasNulls := len(j.rowNulls) > 0
	var views []exprjit.StringView16
	var nulls []uint64
	var arena *exprjit.StringArena
	if rawOnly {
		if cap(kd.rawStrViews) < rows {
			kd.rawStrViews = make([]exprjit.StringView16, rows)
		} else {
			kd.rawStrViews = kd.rawStrViews[:rows]
		}
		kd.rawStrArena.Reset()
		kd.rawStrNulls = growU64Cleared(kd.rawStrNulls, nw)
		kd.rawStrAllASCII = true
		views, arena, nulls = kd.rawStrViews, &kd.rawStrArena, kd.rawStrNulls
	} else {
		if cap(kd.strViews) < rows {
			kd.strViews = make([]exprjit.StringView16, rows)
		} else {
			kd.strViews = kd.strViews[:rows]
		}
		kd.strArena.Reset()
		kd.strNulls = growU64Cleared(kd.strNulls, nw)
		kd.allASCII = true
		views, arena, nulls = kd.strViews, &kd.strArena, kd.strNulls
	}
	allASCII := true
	for r := range rows {
		if hasNulls && getBit(j.rowNulls, r) {
			views[r] = exprjit.StringView16{}
			setBit(nulls, r)
			continue
		}
		doc, ok := jsonbDocValueAt(j.col, r)
		if !ok || doc.Kind() != jsonb.Object {
			views[r] = exprjit.StringView16{}
			setBit(nulls, r)
			continue
		}
		sub, found := doc.Get(kd.keyBytes)
		if !found {
			views[r] = exprjit.StringView16{}
			setBit(nulls, r)
			continue
		}
		kind := sub.Kind()
		if kind == jsonb.Null {
			views[r] = exprjit.StringView16{}
			setBit(nulls, r)
			continue
		}
		if rawOnly {
			if kind != jsonb.String {
				views[r] = exprjit.StringView16{}
				setBit(nulls, r)
				continue
			}
			s, _ := sub.Str()
			if allASCII && !bytesAllASCIIFast(s) {
				allASCII = false
			}
			views[r] = arena.Append(s)
			continue
		}
		var raw []byte
		if kind == jsonb.String {
			raw, _ = sub.Str()
		} else if kind == jsonb.Object || kind == jsonb.Array {
			// Bail so ->> formatting matches func_json.go's compact JSON output.
			return nil, nil, nil, false, false
		} else {
			j.tmpBuf = sub.AppendUnquoted(j.tmpBuf[:0])
			raw = j.tmpBuf
		}
		if allASCII && !bytesAllASCIIFast(raw) {
			allASCII = false
		}
		views[r] = arena.Append(raw)
	}
	if rawOnly {
		kd.rawStrAllASCII = allASCII
		kd.rawStrBuilt = true
	} else {
		kd.allASCII = allASCII
		kd.strBuilt = true
	}
	return views[:rows], arena.Bytes(), nulls, allASCII, true
}

func (j *directJSONBCol) evalUnshreddedStrPred(kd *jsonbKeyData, target []byte, prefix bool) ([]uint64, []uint64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	rows := j.rows
	nw := max(1, columnbatch.NullWords(rows))
	if kd.fbStrEqGen == j.gen && kd.fbStrEqPrefix == prefix && bytes.Equal(kd.fbStrEqTarget, target) && len(kd.fbStrEqMask) >= nw {
		return kd.fbStrEqMask[:nw], kd.fbStrEqNulls[:nw], true
	}
	kd.fbStrEqMask = growU64Cleared(kd.fbStrEqMask, nw)
	kd.fbStrEqNulls = growU64Cleared(kd.fbStrEqNulls, nw)
	var err error
	if prefix {
		_, err = exprjit.EvalJSONBStrPrefixBatch(j.col, kd.keyBytes, target, j.rowNulls, kd.fbStrEqMask, kd.fbStrEqNulls)
	} else {
		_, err = exprjit.EvalJSONBStrEqBatch(j.col, kd.keyBytes, target, j.rowNulls, kd.fbStrEqMask, kd.fbStrEqNulls)
	}
	if err != nil {
		return nil, nil, false
	}
	kd.fbStrEqTarget = append(kd.fbStrEqTarget[:0], target...)
	kd.fbStrEqPrefix = prefix
	kd.fbStrEqGen = j.gen
	return kd.fbStrEqMask[:nw], kd.fbStrEqNulls[:nw], true
}

func encodeStrPrefixBEBiased(raw []byte) int64 {
	var buf [8]byte
	copy(buf[:], raw)
	return int64(binary.BigEndian.Uint64(buf[:]) ^ (uint64(1) << 63))
}

func (j *directJSONBCol) ensureStrPrefixBE(kd *jsonbKeyData) ([]int64, []exprjit.StringView16, []byte, []uint64, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	views, arena, nulls, _, ok := j.ensureStrViewsLocked(kd, false)
	if !ok {
		return nil, nil, nil, nil, false
	}
	if kd.prefixBuilt {
		return kd.strPrefixBE[:j.rows], views, arena, nulls, true
	}
	rows := j.rows
	kd.strPrefixBE = growI64Slice(kd.strPrefixBE, rows)
	var buf [exprjit.StringView16MaxInline]byte
	for r := range rows {
		if getBit(nulls, r) {
			kd.strPrefixBE[r] = 0
			continue
		}
		kd.strPrefixBE[r] = encodeStrPrefixBEBiased(strView16Bytes(views[r], arena, &buf))
	}
	kd.prefixBuilt = true
	return kd.strPrefixBE[:rows], views, arena, nulls, true
}

func (j *directJSONBCol) ensureNumericCast(kd *jsonbKeyData) ([]int64, []float64, []uint64, bool, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if kd.numParseBuilt {
		return kd.numParseI64, kd.numParseF64, kd.numParseNulls, kd.numParseAllInt, kd.numParseOK
	}
	kd.numParseBuilt = true
	kd.numParseOK = false
	rows := j.rows
	nw := columnbatch.NullWords(rows)
	kd.numParseI64 = growI64Slice(kd.numParseI64, rows)
	kd.numParseF64 = growF64Slice(kd.numParseF64, rows)
	kd.numParseNulls = growU64Cleared(kd.numParseNulls, nw)
	allInt := true
	hasNulls := len(j.rowNulls) > 0
	for r := range rows {
		if hasNulls && getBit(j.rowNulls, r) {
			setBit(kd.numParseNulls, r)
			continue
		}
		doc, ok := jsonbDocValueAt(j.col, r)
		if !ok || doc.Kind() != jsonb.Object {
			setBit(kd.numParseNulls, r)
			continue
		}
		sub, found := doc.Get(kd.keyBytes)
		if !found || sub.Kind() == jsonb.Null {
			setBit(kd.numParseNulls, r)
			continue
		}
		switch sub.Kind() {
		case jsonb.Number:
			f, iv, isInt, exactF64 := jsonbNumberExactFloat64(sub)
			if !exactF64 {
				return nil, nil, nil, false, false
			}
			kd.numParseF64[r] = f
			if isInt {
				kd.numParseI64[r] = iv
			} else {
				allInt = false
			}
		case jsonb.String:
			s, _ := sub.Str()
			txt := strings.TrimSpace(byteview.String(s))
			fv, iv, isInt, okP := parsePGExactFloat64(txt)
			if !okP {
				return nil, nil, nil, false, false
			}
			kd.numParseF64[r] = fv
			if isInt {
				kd.numParseI64[r] = iv
			} else {
				allInt = false
			}
		default:
			return nil, nil, nil, false, false
		}
	}
	kd.numParseAllInt = allInt
	kd.numParseOK = true
	return kd.numParseI64[:rows], kd.numParseF64[:rows], kd.numParseNulls, allInt, true
}

func (j *directJSONBCol) evalContainsBitmap(needle jsonb.Value, dst []uint64) []uint64 {
	rows := j.rows
	nw := max(1, columnbatch.NullWords(rows))
	dst = growU64Cleared(dst, nw)
	hasNulls := len(j.rowNulls) > 0
	for r := range rows {
		if hasNulls && getBit(j.rowNulls, r) {
			continue
		}
		doc, ok := jsonbDocValueAt(j.col, r)
		if !ok {
			continue
		}
		if jsonb.Contains(doc, needle) {
			setBit(dst, r)
		}
	}
	return dst
}

func (j *directJSONBCol) ensureContainsCached(needleRaw []byte) []uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	for i := range j.contains {
		if bytes.Equal(j.contains[i].needle, needleRaw) {
			return j.contains[i].bits
		}
	}
	bits := j.evalContainsBitmap(jsonb.Value(needleRaw), nil)
	entry := jsonbContainsCacheEntry{
		needle: append([]byte(nil), needleRaw...),
		bits:   bits,
	}
	if len(j.contains) >= maxJSONBContainsCache {
		idx := j.containsEvict % len(j.contains)
		j.containsEvict++
		j.contains[idx] = entry
		return bits
	}
	j.contains = append(j.contains, entry)
	return bits
}

func (j *directJSONBCol) evalExistsBitmap(key []byte, dst []uint64) []uint64 {
	rows := j.rows
	nw := max(1, columnbatch.NullWords(rows))
	dst = growU64Cleared(dst, nw)
	if j.allObjects {
		if _, err := exprjit.EvalJSONBHasKeyBatch(j.col, key, j.rowNulls, dst, nil); err == nil {
			return dst
		}
	}
	hasNulls := len(j.rowNulls) > 0
	for r := range rows {
		if hasNulls && getBit(j.rowNulls, r) {
			continue
		}
		doc, ok := jsonbDocValueAt(j.col, r)
		if ok && doc.Exists(key) {
			setBit(dst, r)
		}
	}
	return dst
}

// --- AST matching helpers ---

func columnarJSONBCols(meta *tableMeta, cSchema *query.ColumnarSchema) []bool {
	if meta == nil || meta.Schema == nil || cSchema == nil || len(cSchema.Columns) == 0 {
		return nil
	}
	var out []bool
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if len(f.Path) < 2 || f.Path[0] != '/' || !eqFoldASCII(f.SQLType, "JSONB") {
			continue
		}
		idx := cSchema.IndexOf(f.Path[1:])
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeDynamic {
			continue
		}
		if out == nil {
			out = make([]bool, len(cSchema.Columns))
		}
		out[idx] = true
	}
	return out
}

func isASCIIIntString(s string) bool {
	if len(s) == 0 {
		return false
	}
	i := 0
	if s[0] == '-' || s[0] == '+' {
		if len(s) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parsePGExactFloat64(txt string) (f float64, iv int64, isInt, ok bool) {
	if len(txt) == 0 {
		return 0, 0, false, false
	}
	i := 0
	if txt[i] == '+' || txt[i] == '-' {
		i++
		if i >= len(txt) {
			return 0, 0, false, false
		}
	}
	hasDot := false
	hasExp := false
	hasDigit := false
	sig := 0
	started := false
	for i < len(txt) {
		ch := txt[i]
		switch {
		case ch >= '0' && ch <= '9':
			hasDigit = true
			if ch != '0' {
				started = true
			}
			if started {
				sig++
			}
			i++
		case ch == '.' && !hasDot:
			hasDot = true
			i++
		case ch == 'e' || ch == 'E':
			if !hasDigit {
				return 0, 0, false, false
			}
			hasExp = true
			i++
			if i < len(txt) && (txt[i] == '+' || txt[i] == '-') {
				i++
			}
			expDigits := 0
			for i < len(txt) && txt[i] >= '0' && txt[i] <= '9' {
				expDigits++
				i++
			}
			if expDigits == 0 || i != len(txt) {
				return 0, 0, false, false
			}
		default:
			return 0, 0, false, false
		}
	}
	if !hasDigit || sig > 15 {
		return 0, 0, false, false
	}
	if !hasDot && !hasExp {
		if v, err := strconv.ParseInt(txt, 10, 64); err == nil {
			if absU64(v) > uint64(1)<<53 {
				return 0, 0, false, false
			}
			return float64(v), v, true, true
		}
		return 0, 0, false, false
	}
	fv, err := strconv.ParseFloat(txt, 64)
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
		return 0, 0, false, false
	}
	return fv, 0, false, true
}

func (b *durableWhereBuilder) isJSONBCol(phys int) bool {
	return b.ext != nil && phys >= 0 && phys < len(b.ext.jsonbCols) && b.ext.jsonbCols[phys]
}

func (b *durableWhereBuilder) jsonbColPhys(path *sqlast.PathExpr) (int, bool) {
	if path == nil || path.JSONStep || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return -1, false
	}
	phys := b.cSchema.IndexOf(path.Segments[0].Key)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeDynamic || !b.isJSONBCol(phys) {
		return -1, false
	}
	return phys, true
}

func (b *durableWhereBuilder) jsonbExtractKey(path *sqlast.PathExpr, wantJSONStep bool) (phys int, key string, ok bool) {
	if path == nil || path.JSONStep != wantJSONStep || len(path.Segments) != 2 {
		return -1, "", false
	}
	if path.Segments[0].IsIndex || path.Segments[1].IsIndex {
		return -1, "", false
	}
	phys = b.cSchema.IndexOf(path.Segments[0].Key)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeDynamic || !b.isJSONBCol(phys) {
		return -1, "", false
	}
	return phys, path.Segments[1].Key, true
}

func (b *durableWhereBuilder) jsonbMetaForExprCol(exprCol uint8) *jsonbBindMeta {
	for i := range b.bounds {
		if m := b.bounds[i].jsonb; m != nil && m.hasExprCol && m.exprCol == exprCol {
			return m
		}
	}
	return nil
}

func (b *durableWhereBuilder) jsonbMetaForStrCol(strCol uint8) *jsonbBindMeta {
	for i := range b.bounds {
		if m := b.bounds[i].jsonb; m != nil && m.hasStrCol && m.strCol == strCol {
			return m
		}
	}
	return nil
}

func (b *durableWhereBuilder) bindJSONBExprCol(phys int, mode jsonbKeyMode, key string) (uint8, bool) {
	for i, p := range b.exprPhys {
		k := dColDefault
		if i < len(b.exprKinds) {
			k = b.exprKinds[i]
		}
		if p == phys && k == dColJSONB {
			if m := b.jsonbMetaForExprCol(uint8(i)); m != nil && m.mode == mode && m.key == key && m.argIdx < 0 && len(m.needleRaw) == 0 {
				return uint8(i), true
			}
		}
	}
	if len(b.exprPhys) >= exprjit.MaxCols {
		return 0, false
	}
	idx := len(b.exprPhys)
	for len(b.exprKinds) < idx {
		b.exprKinds = append(b.exprKinds, dColDefault)
	}
	b.exprPhys = append(b.exprPhys, phys)
	b.exprKinds = append(b.exprKinds, dColJSONB)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	meta := &jsonbBindMeta{mode: mode, key: key, exprCol: uint8(idx), hasExprCol: true, argIdx: -1}
	if _, ok := b.pushBound(durableBoundNode{kind: dBoundJSONBMeta, jsonb: meta}); !ok {
		return 0, false
	}
	b.hasArith = true
	return uint8(idx), true
}

func (b *durableWhereBuilder) bindJSONBStrCol(phys int, key string, isRawStr bool) (uint8, bool) {
	for i, p := range b.strPhys {
		if p != phys {
			continue
		}
		if m := b.jsonbMetaForStrCol(uint8(i)); m != nil && m.key == key && m.isRawStr == isRawStr {
			return uint8(i), true
		}
	}
	if len(b.strPhys) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	idx := len(b.strPhys)
	b.strPhys = append(b.strPhys, phys)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	mode := jsonbModeStr
	if isRawStr {
		mode = jsonbModeStrRaw
	}
	meta := &jsonbBindMeta{mode: mode, key: key, strCol: uint8(idx), hasStrCol: true, isRawStr: isRawStr, argIdx: -1}
	if _, ok := b.pushBound(durableBoundNode{kind: dBoundJSONBMeta, jsonb: meta}); !ok {
		return 0, false
	}
	b.hasArith = true
	return uint8(idx), true
}

func (b *durableWhereBuilder) allocJSONBBitsetSlot() (uint8, bool) {
	return b.allocTopBitsetSlot()
}

func (b *durableWhereBuilder) emitJSONBBitmapPred(phys int, meta *jsonbBindMeta) (int32, bool) {
	slot, ok := b.allocJSONBBitsetSlot()
	if !ok {
		return -1, false
	}
	if len(b.exprPhys) >= exprjit.MaxCols {
		return -1, false
	}
	idx := len(b.exprPhys)
	for len(b.exprKinds) < idx {
		b.exprKinds = append(b.exprKinds, dColDefault)
	}
	b.exprPhys = append(b.exprPhys, phys)
	b.exprKinds = append(b.exprKinds, dColJSONB)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	meta.mode = jsonbModeBitmap
	meta.exprCol = uint8(idx)
	meta.hasExprCol = true
	meta.bitsetSlot = slot
	if _, ok := b.pushBound(durableBoundNode{kind: dBoundJSONBMeta, jsonb: meta}); !ok {
		return -1, false
	}
	b.hasArith = true
	rowIDNode, ok := b.push(exprjit.ColRef(uint8(idx)))
	if !ok {
		return -1, false
	}
	return b.push(exprjit.BitsetSlot(slot, rowIDNode))
}

func (b *durableWhereBuilder) jsonbNode(phys int, mode jsonbKeyMode, key string) (int32, bool) {
	slot, ok := b.bindJSONBExprCol(phys, mode, key)
	if !ok {
		return -1, false
	}
	if mode == jsonbModeF64 {
		b.usesFloat = true
		return b.push(exprjit.F64ColRef(slot))
	}
	return b.push(exprjit.ColRef(slot))
}

// --- Runtime binding helpers called from direct_read_columnar_expr.go ---

func findJSONBMetaByExprCol(bounds []durableBoundNode, exprCol uint8) *jsonbBindMeta {
	for i := range bounds {
		if m := bounds[i].jsonb; m != nil && m.hasExprCol && m.exprCol == exprCol {
			return m
		}
	}
	return nil
}

func findJSONBMetaByStrCol(bounds []durableBoundNode, strCol uint8) *jsonbBindMeta {
	for i := range bounds {
		if m := bounds[i].jsonb; m != nil && m.hasStrCol && m.strCol == strCol {
			return m
		}
	}
	return nil
}

func bindJSONBExprInputCol(
	cc *directColumnarCache, pos int, exprCol int, bounds []durableBoundNode, args []any, in *exprjit.EvalInput,
) (anyNulls bool, ok bool) {
	meta := findJSONBMetaByExprCol(bounds, uint8(exprCol))
	if meta == nil {
		return false, false
	}
	col := cc.cols[pos]
	j, okJ := col.ensureJSONB(cc.rows)
	if !okJ {
		return false, false
	}
	switch meta.mode {
	case jsonbModeTag:
		kd := j.getKeyData(meta.key)
		tags, okT := j.ensureTags(kd)
		if !okT {
			return false, false
		}
		in.Cols[exprCol] = tags
		if len(j.rowNulls) > 0 {
			in.ColNulls[exprCol] = j.rowNulls
			anyNulls = true
		}
		return anyNulls, true
	case jsonbModePresent:
		kd := j.getKeyData(meta.key)
		pres, okP := j.ensurePresent(kd)
		if !okP {
			return false, false
		}
		in.Cols[exprCol] = pres
		if len(j.rowNulls) > 0 {
			in.ColNulls[exprCol] = j.rowNulls
			anyNulls = true
		}
		return anyNulls, true
	case jsonbModeI64:
		kd := j.getKeyData(meta.key)
		vals, nulls, okI := j.ensureI64(kd)
		if !okI {
			return false, false
		}
		in.Cols[exprCol] = vals
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeF64:
		kd := j.getKeyData(meta.key)
		vals, nulls, okF := j.ensureF64(kd)
		if !okF {
			return false, false
		}
		in.F64Cols[exprCol] = vals
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeBool:
		kd := j.getKeyData(meta.key)
		vals, nulls, okB := j.ensureBool(kd)
		if !okB {
			return false, false
		}
		in.Cols[exprCol] = vals
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeStrPrefixBE:
		kd := j.getKeyData(meta.key)
		pfx, _, _, nulls, okP := j.ensureStrPrefixBE(kd)
		if !okP {
			return false, false
		}
		in.Cols[exprCol] = pfx
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeBitmap:
		bits, okM := resolveJSONBBitmap(j, meta, args)
		if !okM {
			return false, false
		}
		in.Bitsets[meta.bitsetSlot] = bits
		in.BitsetSlotsBits[meta.bitsetSlot] = uint64(cc.rows)
		in.Cols[exprCol] = j.rowIDs[:cc.rows]
		if len(j.rowNulls) > 0 {
			in.ColNulls[exprCol] = j.rowNulls
			anyNulls = true
		}
		return anyNulls, true
	default:
		return false, false
	}
}

func resolveJSONBBitmap(j *directJSONBCol, meta *jsonbBindMeta, args []any) ([]uint64, bool) {
	if meta.argIdx < 0 {
		return j.ensureContainsCached(meta.needleRaw), true
	}
	if meta.argIdx >= len(args) {
		return nil, false
	}
	raw, ok := coerceDurableStringArg(args[meta.argIdx], meta.dynArgBuf)
	if !ok {
		return nil, false
	}
	meta.dynArgBuf = raw
	if meta.dynOwner == j && bytes.Equal(meta.dynParam, raw) && len(meta.dynBits) > 0 {
		return meta.dynBits, true
	}
	meta.dynParam = append(meta.dynParam[:0], raw...)
	if meta.isExistsParam {
		// Dynamic attrs ? $1
		meta.dynBits = j.evalExistsBitmap(raw, meta.dynBits)
	} else {
		// Dynamic attrs @> $1
		var err error
		meta.dynNeedle, err = meta.dynEnc.Encode(meta.dynNeedle[:0], raw)
		if err != nil {
			return nil, false
		}
		meta.dynBits = j.evalContainsBitmap(jsonb.Value(meta.dynNeedle), meta.dynBits)
	}
	meta.dynOwner = j
	return meta.dynBits, true
}

func bindJSONBStrViewCol(
	cc *directColumnarCache, pos int, bounds []durableBoundNode, strCol int,
) (views []exprjit.StringView16, arena []byte, nulls []uint64, allASCII, isJSONB, ok bool) {
	meta := findJSONBMetaByStrCol(bounds, uint8(strCol))
	if meta == nil {
		return nil, nil, nil, false, false, false
	}
	j, okJ := cc.cols[pos].ensureJSONB(cc.rows)
	if !okJ {
		return nil, nil, nil, false, true, false
	}
	kd := j.getKeyData(meta.key)
	views, arena, nulls, allASCII, ok = j.ensureStrViews(kd, meta.isRawStr)
	return views, arena, nulls, allASCII, true, ok
}

// --- Lowering of all 5 JSONB predicate families ---

func (b *durableWhereBuilder) lowerJSONBTextCompare(ex *sqlast.Expr, phys int, key string) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	tgtSlot, _, ok := b.bindStrOperand(&ex.Value, false, false, false)
	if !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBTextIn(phys int, key string, list []sqlast.Operand, negated bool) (int32, bool) {
	if len(list) == 0 || len(list) > exprjit.MaxStrViewCols || len(b.strTgts)+len(list) > exprjit.MaxStrViewCols {
		return -1, false
	}
	for i := range list {
		if list[i].Kind == sqlast.OperandNull || list[i].Kind != sqlast.OperandString {
			return -1, false
		}
	}
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	acc := int32(-1)
	for i := range list {
		tgtSlot, okT := b.bindStrLit([]byte(list[i].Text))
		if !okT {
			return -1, false
		}
		cmpNode, okC := b.push(exprjit.StrView16Cmp(colSlot, exprjit.StrOpEq, int(tgtSlot)))
		if !okC {
			return -1, false
		}
		if acc < 0 {
			acc = cmpNode
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, cmpNode)); !ok {
			return -1, false
		}
	}
	return b.negateIf(acc, acc >= 0, negated)
}

func (b *durableWhereBuilder) lowerJSONBTextLike(ex *sqlast.Expr, phys int, key string) (int32, bool) {
	if ex.RightPath != nil || ex.ScalarRight != nil {
		return -1, false
	}
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	tgtSlot, likeKind, ok := b.bindStrOperand(&ex.Value, true, ex.Insensitive, false)
	if !ok {
		return -1, false
	}
	if ex.Insensitive {
		b.strTgts[tgtSlot].ciColMask |= uint8(1) << colSlot
	}
	sop := strOpForLike(likeKind, ex.Insensitive)
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBTextIsNull(phys int, key string, negated bool) (int32, bool) {
	colSlot, ok := b.bindJSONBStrCol(phys, key, false)
	if !ok {
		return -1, false
	}
	sop := exprjit.StrOpIsNull
	if negated {
		sop = exprjit.StrOpIsNotNull
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, 0))
}

func (b *durableWhereBuilder) lowerJSONBExists(ex *sqlast.Expr) (int32, bool) {
	phys, ok := b.jsonbColPhys(ex.Path)
	if !ok {
		return -1, false
	}
	if len(ex.List) == 0 {
		idx, okE := b.lowerJSONBSingleExists(phys, &ex.Value)
		return b.negateIf(idx, okE, ex.Negated)
	}
	comb := exprjit.OpOr
	if ex.Insensitive {
		comb = exprjit.OpAnd
	}
	acc := int32(-1)
	for i := range ex.List {
		sub, okE := b.lowerJSONBSingleExists(phys, &ex.List[i])
		if !okE {
			return -1, false
		}
		if acc < 0 {
			acc = sub
		} else if acc, okE = b.push(exprjit.Binary(comb, acc, sub)); !okE {
			return -1, false
		}
	}
	return b.negateIf(acc, acc >= 0, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBSingleExists(phys int, op *sqlast.Operand) (int32, bool) {
	if op.Kind == sqlast.OperandString {
		presNode, ok := b.jsonbNode(phys, jsonbModePresent, op.Text)
		if !ok {
			return -1, false
		}
		one, ok := b.push(exprjit.ConstI64(1))
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpEq, presNode, one))
	}
	if op.Kind == sqlast.OperandParam {
		argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
		if !ok {
			return -1, false
		}
		meta := &jsonbBindMeta{mode: jsonbModeBitmap, isExistsParam: true, argIdx: argIdx}
		return b.emitJSONBBitmapPred(phys, meta)
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerJSONBContains(ex *sqlast.Expr) (int32, bool) {
	phys, ok := b.jsonbColPhys(ex.Path)
	if !ok {
		return -1, false
	}
	if ex.Value.Kind == sqlast.OperandParam {
		argIdx, okP := resolveDirectParamIdx(b.s, ex.Value.Ordinal)
		if !okP {
			return -1, false
		}
		meta := &jsonbBindMeta{mode: jsonbModeBitmap, argIdx: argIdx}
		idx, okE := b.emitJSONBBitmapPred(phys, meta)
		return b.negateIf(idx, okE, ex.Negated)
	}
	if ex.Value.Kind != sqlast.OperandJSON && ex.Value.Kind != sqlast.OperandString {
		return -1, false
	}
	encoded, err := jsonb.Encode(nil, []byte(ex.Value.Text))
	if err != nil {
		return -1, false
	}
	needle := jsonb.Value(encoded)
	// Fast decomposition for flat JSON object containment (strings, bools, nulls, exact numbers).
	if needle.Kind() == jsonb.Object && needle.Len() > 0 && needle.Len() <= 6 {
		if idx, decomposed := b.tryDecomposeJSONBObjectContains(phys, needle); decomposed {
			return b.negateIf(idx, true, ex.Negated)
		}
	}
	// Fallback for empty object, array containment (e.g. '{"k": [scalar]}'),
	// nested objects, or high-precision numbers: exact jsonb.Contains bitmap.
	meta := &jsonbBindMeta{mode: jsonbModeBitmap, needleRaw: encoded, argIdx: -1}
	idx, okE := b.emitJSONBBitmapPred(phys, meta)
	return b.negateIf(idx, okE, ex.Negated)
}

func (b *durableWhereBuilder) tryDecomposeJSONBObjectContains(phys int, needle jsonb.Value) (int32, bool) {
	n := needle.Len()
	// Check if every value is a flat scalar (null, bool, string, or lossless float64/int64 number).
	for i := range n {
		_, v, ok := needle.Pair(i)
		if !ok {
			return -1, false
		}
		switch v.Kind() {
		case jsonb.Null, jsonb.Bool, jsonb.String:
		case jsonb.Number:
			if _, _, _, exact := jsonbNumberExactFloat64(v); !exact {
				return -1, false
			}
		default:
			// Nested object or array (e.g. '{"tags": ["x"]}'): use exact jsonb.Contains bitmap!
			return -1, false
		}
	}
	savedNodes := len(b.nodes)
	savedExprPhys := len(b.exprPhys)
	savedExprKinds := len(b.exprKinds)
	savedStrPhys := len(b.strPhys)
	savedStrTgts := len(b.strTgts)
	savedBounds := len(b.bounds)
	savedUsesFloat := b.usesFloat
	rollback := func() (int32, bool) {
		b.nodes = b.nodes[:savedNodes]
		b.exprPhys = b.exprPhys[:savedExprPhys]
		b.exprKinds = b.exprKinds[:savedExprKinds]
		b.strPhys = b.strPhys[:savedStrPhys]
		b.strTgts = b.strTgts[:savedStrTgts]
		b.bounds = b.bounds[:savedBounds]
		b.usesFloat = savedUsesFloat
		return -1, false
	}

	acc := int32(-1)
	for i := range n {
		kb, v, ok := needle.Pair(i)
		if !ok {
			return rollback()
		}
		key := string(kb)
		tagNode, okT := b.jsonbNode(phys, jsonbModeTag, key)
		if !okT {
			return rollback()
		}
		var cond int32
		switch v.Kind() {
		case jsonb.Null:
			cTag, ok1 := b.push(exprjit.ConstI64(exprjit.JSONBTypeNull))
			if !ok1 {
				return rollback()
			}
			cond, ok = b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
		case jsonb.Bool:
			bv, _ := v.Bool()
			var want int64
			if bv {
				want = 1
			}
			bNode, ok1 := b.jsonbNode(phys, jsonbModeBool, key)
			cTag, ok2 := b.push(exprjit.ConstI64(exprjit.JSONBTypeBool))
			cWant, ok3 := b.push(exprjit.ConstI64(want))
			if !ok1 || !ok2 || !ok3 {
				return rollback()
			}
			tEq, ok4 := b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
			vEq, ok5 := b.push(exprjit.Binary(exprjit.OpEq, bNode, cWant))
			if !ok4 || !ok5 {
				return rollback()
			}
			cond, ok = b.push(exprjit.Binary(exprjit.OpAnd, tEq, vEq))
		case jsonb.String:
			s, _ := v.Str()
			colSlot, ok1 := b.bindJSONBStrCol(phys, key, true)
			tgtSlot, ok2 := b.bindStrLit(s)
			cTag, ok3 := b.push(exprjit.ConstI64(exprjit.JSONBTypeString))
			if !ok1 || !ok2 || !ok3 {
				return rollback()
			}
			tEq, ok4 := b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
			sEq, ok5 := b.push(exprjit.StrView16Cmp(colSlot, exprjit.StrOpEq, int(tgtSlot)))
			if !ok4 || !ok5 {
				return rollback()
			}
			cond, ok = b.push(exprjit.Binary(exprjit.OpAnd, tEq, sEq))
		case jsonb.Number:
			f, _, _, _ := jsonbNumberExactFloat64(v)
			// Compare via float64 so {"k": 1.0} @> '{"k": 1}' and {"k": 1} @> '{"k": 1.0}' both match PG!
			fNode, ok1 := b.jsonbNode(phys, jsonbModeF64, key)
			cTag, ok2 := b.push(exprjit.ConstI64(exprjit.JSONBTypeNumber))
			cWant, ok3 := b.push(exprjit.F64Const(f))
			if !ok1 || !ok2 || !ok3 {
				return rollback()
			}
			tEq, ok4 := b.push(exprjit.Binary(exprjit.OpEq, tagNode, cTag))
			vEq, ok5 := b.push(exprjit.Binary(exprjit.OpF64Eq, fNode, cWant))
			if !ok4 || !ok5 {
				return rollback()
			}
			cond, ok = b.push(exprjit.Binary(exprjit.OpAnd, tEq, vEq))
		}
		if !ok {
			return rollback()
		}
		if acc < 0 {
			acc = cond
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpAnd, acc, cond)); !ok {
			return rollback()
		}
	}
	return acc, true
}

func jsonbTypeCodeFromName(name string) (int64, bool) {
	switch name {
	case "null":
		return exprjit.JSONBTypeNull, true
	case "boolean":
		return exprjit.JSONBTypeBool, true
	case "number":
		return exprjit.JSONBTypeNumber, true
	case "string":
		return exprjit.JSONBTypeString, true
	case "array":
		return exprjit.JSONBTypeArray, true
	case "object":
		return exprjit.JSONBTypeObject, true
	default:
		return 0, false
	}
}

func (b *durableWhereBuilder) matchJSONBExtractFunc(se *sqlast.ScalarExpr, fnName string) (phys int, key string, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString ||
		!strings.EqualFold(se.Value.Text, fnName) || len(se.Whens) != 2 {
		return -1, "", false
	}
	colArg := se.Whens[0].Result
	keyArg := se.Whens[1].Result
	if colArg == nil || colArg.Kind != sqlast.ScalarPath ||
		keyArg == nil || keyArg.Kind != sqlast.ScalarLiteral || keyArg.Value.Kind != sqlast.OperandString {
		return -1, "", false
	}
	if isASCIIIntString(keyArg.Value.Text) {
		return -1, "", false
	}
	phys, ok = b.jsonbColPhys(colArg.Path)
	if !ok {
		return -1, "", false
	}
	return phys, keyArg.Value.Text, true
}

func (b *durableWhereBuilder) matchJSONBTypeOfCall(se *sqlast.ScalarExpr) (phys int, key string, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString {
		return -1, "", false
	}
	if !strings.EqualFold(se.Value.Text, "jsonb_typeof") || len(se.Whens) != 1 {
		return -1, "", false
	}
	arg := se.Whens[0].Result
	if arg == nil {
		return -1, "", false
	}
	if arg.Kind == sqlast.ScalarPath {
		return b.jsonbExtractKey(arg.Path, true)
	}
	return b.matchJSONBExtractFunc(arg, "jsonb_extract_path")
}

func (b *durableWhereBuilder) lowerJSONBTypeOfCompare(ex *sqlast.Expr) (int32, bool) {
	phys, key, ok := b.matchJSONBTypeOfCall(ex.ScalarLeft)
	if !ok || ex.ScalarRight == nil || ex.ScalarRight.Kind != sqlast.ScalarLiteral || ex.ScalarRight.Value.Kind != sqlast.OperandString {
		return -1, false
	}
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false
	}
	code, okC := jsonbTypeCodeFromName(ex.ScalarRight.Value.Text)
	if !okC {
		// Valid unknown string: SQL NULL for missing, false for present, true for != when present.
		tagNode, okT := b.jsonbNode(phys, jsonbModeTag, key)
		if !okT {
			return -1, false
		}
		zero, okZ := b.push(exprjit.ConstI64(0))
		if !okZ {
			return -1, false
		}
		nonMiss, okN := b.push(exprjit.Binary(exprjit.OpNullIf, tagNode, zero))
		if !okN {
			return -1, false
		}
		cBad, okB := b.push(exprjit.ConstI64(-1))
		if !okB {
			return -1, false
		}
		op := exprjit.OpEq
		if ex.Op == sqlast.OpNe {
			op = exprjit.OpNe
		}
		idx, okE := b.push(exprjit.Binary(op, nonMiss, cBad))
		return b.negateIf(idx, okE, ex.Negated)
	}
	tagNode, okT := b.jsonbNode(phys, jsonbModeTag, key)
	if !okT {
		return -1, false
	}
	zero, okZ := b.push(exprjit.ConstI64(0))
	if !okZ {
		return -1, false
	}
	nonMiss, okN := b.push(exprjit.Binary(exprjit.OpNullIf, tagNode, zero))
	if !okN {
		return -1, false
	}
	want, okW := b.push(exprjit.ConstI64(code))
	if !okW {
		return -1, false
	}
	op := exprjit.OpEq
	if ex.Op == sqlast.OpNe {
		op = exprjit.OpNe
	}
	idx, okE := b.push(exprjit.Binary(op, nonMiss, want))
	return b.negateIf(idx, okE, ex.Negated)
}

func isJSONBNumericCast(se *sqlast.ScalarExpr) bool {
	if se == nil || se.Kind != sqlast.ScalarCast || se.Cast != sqlast.ScalarCastNumeric {
		return false
	}
	switch se.CastHint {
	case sqlast.ScalarCastHintNone, sqlast.ScalarCastHintFloat8:
		return true
	default:
		return false
	}
}

func (b *durableWhereBuilder) matchJSONBTextExtractScalar(se *sqlast.ScalarExpr) (phys int, key string, ok bool) {
	if se == nil {
		return -1, "", false
	}
	if se.Kind == sqlast.ScalarCast && se.Cast == sqlast.ScalarCastText && se.CastHint == sqlast.ScalarCastHintNone {
		se = se.Left
	}
	if se == nil {
		return -1, "", false
	}
	if se.Kind == sqlast.ScalarPath {
		return b.jsonbExtractKey(se.Path, false)
	}
	return b.matchJSONBExtractFunc(se, "jsonb_extract_path_text")
}

func (b *durableWhereBuilder) matchJSONBCastExtract(se *sqlast.ScalarExpr) (phys int, key string, isBool bool, ok bool) {
	if se == nil || se.Kind != sqlast.ScalarCast {
		return -1, "", false, false
	}
	if se.Cast == sqlast.ScalarCastBoolean {
		phys, key, ok = b.matchJSONBTextExtractScalar(se.Left)
		return phys, key, true, ok
	}
	if isJSONBNumericCast(se) {
		phys, key, ok = b.matchJSONBTextExtractScalar(se.Left)
		return phys, key, false, ok
	}
	return -1, "", false, false
}

func (b *durableWhereBuilder) lowerJSONBIsNull(phys int, negated bool) (int32, bool) {
	tagNode, ok := b.jsonbNode(phys, jsonbModeTag, "")
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if negated {
		op = exprjit.OpIsNotNull
	}
	return b.push(exprjit.Unary(op, tagNode))
}

func (b *durableWhereBuilder) lowerWithJSONB(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil || ex.Agg != sqlast.AggNone {
		return -1, false
	}
	switch ex.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(ex.Kids) == 0 {
			return -1, false
		}
		comb := exprjit.OpAnd
		if ex.Kind == sqlast.ExprOr {
			comb = exprjit.OpOr
		}
		acc := int32(-1)
		for _, kid := range ex.Kids {
			sub, ok := b.lowerWithJSONB(kid)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = sub
			} else if acc, ok = b.push(exprjit.Binary(comb, acc, sub)); !ok {
				return -1, false
			}
		}
		return acc, true
	case sqlast.ExprNot:
		if len(ex.Kids) != 1 {
			return -1, false
		}
		sub, ok := b.lowerWithJSONB(ex.Kids[0])
		return b.negateIf(sub, ok, true)
	case sqlast.ExprScalarTruth:
		if b.ext != nil {
			if node, ok := lowerArrayOverlaps(b, b.ext, ex); ok {
				return node, true
			}
		}
	case sqlast.ExprContains:
		if b.ext != nil {
			if node, ok := lowerArrayContains(b, b.ext, ex); ok {
				return node, true
			}
			if _, _, isArr := b.arrayColPhys(ex.Path, b.ext); isArr {
				return -1, false
			}
		}
		return b.lowerJSONBContains(ex)
	case sqlast.ExprArrayQuant:
		if b.ext != nil {
			if node, ok := lowerArrayQuantAnyAll(b, b.ext, ex); ok {
				return node, true
			}
			if node, ok := lowerStrArrayQuantParam(b, b.ext, ex); ok {
				return node, true
			}
		}
	case sqlast.ExprIn:
		if b.ext != nil {
			if node, ok := lowerStrInHashProbe(b, b.ext, ex); ok {
				return node, true
			}
		}
	case sqlast.ExprJSONExists:
		return b.lowerJSONBExists(ex)
	case sqlast.ExprCompare:
		if ex.ScalarLeft == nil && ex.ScalarRight == nil {
			if phys, key, ok := b.jsonbExtractKey(ex.Path, false); ok {
				return b.lowerJSONBTextCompare(ex, phys, key)
			}
		}
	case sqlast.ExprIsNull:
		if ex.ScalarLeft == nil {
			if phys, key, ok := b.jsonbExtractKey(ex.Path, false); ok {
				return b.lowerJSONBTextIsNull(phys, key, ex.Negated)
			}
			if phys, ok := b.jsonbColPhys(ex.Path); ok {
				return b.lowerJSONBIsNull(phys, ex.Negated)
			}
		}
	}
	return b.lower(ex)
}

func jsonbScalarLiteralOperand(se *sqlast.ScalarExpr) (sqlast.Operand, bool) {
	if se == nil {
		return sqlast.Operand{}, false
	}
	switch se.Kind {
	case sqlast.ScalarLiteral:
		return se.Value, true
	case sqlast.ScalarCast:
		op, ok := jsonbScalarLiteralOperand(se.Left)
		if !ok {
			return sqlast.Operand{}, false
		}
		switch se.Cast {
		case sqlast.ScalarCastText:
			if se.CastHint == sqlast.ScalarCastHintNone && op.Kind == sqlast.OperandString {
				return op, true
			}
		case sqlast.ScalarCastNumeric:
			if (se.CastHint == sqlast.ScalarCastHintNone || se.CastHint == sqlast.ScalarCastHintFloat8) && op.Kind == sqlast.OperandNumber {
				return op, true
			}
		case sqlast.ScalarCastBoolean:
			if se.CastHint == sqlast.ScalarCastHintNone && op.Kind == sqlast.OperandBool {
				return op, true
			}
		}
		return sqlast.Operand{}, false
	case sqlast.ScalarUnary:
		if se.Op == sqlast.ScalarPositive {
			return jsonbScalarLiteralOperand(se.Left)
		}
		if se.Op == sqlast.ScalarNegative {
			op, ok := jsonbScalarLiteralOperand(se.Left)
			if !ok || op.Kind != sqlast.OperandNumber {
				return sqlast.Operand{}, false
			}
			if strings.HasPrefix(op.Text, "-") {
				op.Text = op.Text[1:]
			} else {
				op.Text = "-" + op.Text
			}
			return op, true
		}
	}
	return sqlast.Operand{}, false
}

func flipJSONBCmpOp(op sqlast.CmpOp) (sqlast.CmpOp, bool) {
	switch op {
	case sqlast.OpEq, sqlast.OpNe:
		return op, true
	case sqlast.OpLt:
		return sqlast.OpGt, true
	case sqlast.OpLe:
		return sqlast.OpGe, true
	case sqlast.OpGt:
		return sqlast.OpLt, true
	case sqlast.OpGe:
		return sqlast.OpLe, true
	default:
		return 0, false
	}
}

func (b *durableWhereBuilder) lowerJSONBCaseCompare(ex *sqlast.Expr) (int32, bool) {
	sc := ex.ScalarLeft
	rhsExpr := ex.ScalarRight
	rawOp := ex.Op
	if (sc == nil || sc.Kind != sqlast.ScalarCase) && rhsExpr != nil && rhsExpr.Kind == sqlast.ScalarCase {
		flipped, okF := flipJSONBCmpOp(ex.Op)
		if !okF {
			return -1, false
		}
		sc, rhsExpr, rawOp = rhsExpr, ex.ScalarLeft, flipped
	}
	if sc == nil || sc.Kind != sqlast.ScalarCase || sc.Left != nil || len(sc.Whens) != 1 {
		return -1, false
	}
	if sc.Else != nil && sc.Else.Kind != sqlast.ScalarNull {
		return -1, false
	}
	arm := &sc.Whens[0]
	pred := arm.Predicate
	if pred == nil || (pred.Kind != sqlast.ExprScalarCompare && pred.Kind != sqlast.ExprCompare) ||
		pred.Op != sqlast.OpEq || pred.Negated {
		return -1, false
	}
	pPhys, pKey, okP := b.matchJSONBTypeOfCall(pred.ScalarLeft)
	if !okP || pred.ScalarRight == nil || pred.ScalarRight.Kind != sqlast.ScalarLiteral ||
		pred.ScalarRight.Value.Kind != sqlast.OperandString {
		return -1, false
	}
	typeName := pred.ScalarRight.Value.Text
	rPhys, rKey, rIsBool, okR := b.matchJSONBCastExtract(arm.Result)
	if !okR || pPhys != rPhys || pKey != rKey {
		return -1, false
	}
	op, okOp := exprCompareOp(rawOp)
	if !okOp {
		return -1, false
	}
	rhsOp, okLit := jsonbScalarLiteralOperand(rhsExpr)
	if !okLit {
		return -1, false
	}
	switch {
	case typeName == "number" && !rIsBool:
		isExactParam := false
		if arm.Result.CastHint == sqlast.ScalarCastHintNone {
			switch rhsOp.Kind {
			case sqlast.OperandNumber, sqlast.OperandString:
				if _, _, _, exact := parsePGExactFloat64(strings.TrimSpace(rhsOp.Text)); !exact {
					return -1, false
				}
			case sqlast.OperandParam:
				isExactParam = true
			default:
				return -1, false
			}
		}
		fNode, ok1 := b.jsonbNode(pPhys, jsonbModeF64, pKey)
		if !ok1 {
			return -1, false
		}
		rhs, ok2 := b.operandNode(&rhsOp, true)
		if !ok2 {
			return -1, false
		}
		if isExactParam {
			if argIdx, okP := resolveDirectParamIdx(b.s, rhsOp.Ordinal); okP {
				for pi := range b.params {
					if b.params[pi].argIdx == argIdx {
						b.params[pi].exactNumeric = true
					}
				}
			}
		}
		fOp := exprjit.OpF64Eq + (op - exprjit.OpEq)
		idx, okE := b.push(exprjit.Binary(fOp, fNode, rhs))
		return b.negateIf(idx, okE, ex.Negated)
	case typeName == "boolean" && rIsBool:
		if rawOp != sqlast.OpEq && rawOp != sqlast.OpNe {
			return -1, false
		}
		bNode, ok1 := b.jsonbNode(pPhys, jsonbModeBool, pKey)
		if !ok1 {
			return -1, false
		}
		var want int64
		switch rhsOp.Kind {
		case sqlast.OperandBool:
			if rhsOp.Bool {
				want = 1
			}
		case sqlast.OperandString:
			switch strings.ToLower(strings.TrimSpace(rhsOp.Text)) {
			case "true", "t", "1", "yes", "on":
				want = 1
			case "false", "f", "0", "no", "off":
			default:
				return -1, false
			}
		default:
			return -1, false
		}
		rhs, ok2 := b.push(exprjit.ConstI64(want))
		if !ok2 {
			return -1, false
		}
		idx, okE := b.push(exprjit.Binary(op, bNode, rhs))
		return b.negateIf(idx, okE, ex.Negated)
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) lowerJSONBTextScalarCompare(ex *sqlast.Expr) (int32, bool) {
	phys, key, ok := b.matchJSONBTextExtractScalar(ex.ScalarLeft)
	rhsExpr := ex.ScalarRight
	rawOp := ex.Op
	if !ok {
		if phys, key, ok = b.matchJSONBTextExtractScalar(ex.ScalarRight); !ok {
			return -1, false
		}
		var okF bool
		if rawOp, okF = flipJSONBCmpOp(ex.Op); !okF {
			return -1, false
		}
		rhsExpr = ex.ScalarLeft
	}
	rhsOp, okLit := jsonbScalarLiteralOperand(rhsExpr)
	if !okLit || (rhsOp.Kind != sqlast.OperandString && rhsOp.Kind != sqlast.OperandParam) {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(rawOp)
	if !okOp {
		return -1, false
	}
	colSlot, okC := b.bindJSONBStrCol(phys, key, false)
	if !okC {
		return -1, false
	}
	tgtSlot, _, okT := b.bindStrOperand(&rhsOp, false, false, false)
	if !okT {
		return -1, false
	}
	idx, okE := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, okE, ex.Negated)
}

func (b *durableWhereBuilder) lowerJSONBScalarCompare(ex *sqlast.Expr) (int32, bool) {
	if idx, ok := b.lowerJSONBTypeOfCompare(ex); ok {
		return idx, true
	}
	if idx, ok := b.lowerJSONBCaseCompare(ex); ok {
		return idx, true
	}
	if idx, ok := b.lowerJSONBTextScalarCompare(ex); ok {
		return idx, true
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerJSONBScalarIsNull(ex *sqlast.Expr) (int32, bool) {
	if phys, key, ok := b.matchJSONBTypeOfCall(ex.ScalarLeft); ok {
		tagNode, okT := b.jsonbNode(phys, jsonbModeTag, key)
		if !okT {
			return -1, false
		}
		zero, okZ := b.push(exprjit.ConstI64(0))
		if !okZ {
			return -1, false
		}
		nonMiss, okN := b.push(exprjit.Binary(exprjit.OpNullIf, tagNode, zero))
		if !okN {
			return -1, false
		}
		op := exprjit.OpIsNull
		if ex.Negated {
			op = exprjit.OpIsNotNull
		}
		return b.push(exprjit.Unary(op, nonMiss))
	}
	if phys, key, ok := b.matchJSONBTextExtractScalar(ex.ScalarLeft); ok {
		return b.lowerJSONBTextIsNull(phys, key, ex.Negated)
	}
	return -1, false
}
