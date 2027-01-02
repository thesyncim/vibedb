package driver

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/jsonb"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (j *directJSONBCol) ensureTags(kd *jsonbKeyData) ([]int64, bool) {
	j.mu.RLock()
	if kd.tagsBuilt {
		out := kd.tags[:j.rows]
		j.mu.RUnlock()
		return out, true
	}
	j.mu.RUnlock()

	j.mu.Lock()
	defer j.mu.Unlock()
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
	j.mu.RLock()
	if kd.presentBuilt {
		out := kd.present[:j.rows]
		j.mu.RUnlock()
		return out, true
	}
	j.mu.RUnlock()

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
		present := kd.present[:rows]
		fbMask := kd.fbMask
		for w := range nw {
			word := fbMask[w]
			base := w << 6
			limit := min(64, rows-base)
			if word == 0 {
				clear(present[base : base+limit])
				continue
			}
			dst := present[base : base+limit]
			for b := range dst {
				dst[b] = int64((word >> uint(b)) & 1)
			}
		}
	} else {
		hasNulls := len(j.rowNulls) > 0
		present := kd.present[:rows]
		keyBytes := kd.keyBytes
		for r := range rows {
			if hasNulls && getBit(j.rowNulls, r) {
				present[r] = 0
				continue
			}
			doc, ok := jsonbDocValueAt(j.col, r)
			if ok && doc.Exists(keyBytes) {
				present[r] = 1
			} else {
				present[r] = 0
			}
		}
	}
	kd.presentBuilt = true
	return kd.present[:rows], true
}

func (j *directJSONBCol) ensureI64(kd *jsonbKeyData) ([]int64, []uint64, bool) {
	j.mu.RLock()
	if kd.i64Built {
		vals, nulls := kd.i64s[:j.rows], kd.i64Nulls
		j.mu.RUnlock()
		return vals, nulls, true
	}
	j.mu.RUnlock()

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
	kd.i64Built = true
	return kd.i64s[:rows], kd.i64Nulls, true
}

func (j *directJSONBCol) ensureF64(kd *jsonbKeyData) ([]float64, []uint64, bool) {
	j.mu.RLock()
	if kd.f64Built {
		vals, nulls, ok := kd.f64s[:j.rows], kd.f64Nulls, !kd.hasBigNum
		j.mu.RUnlock()
		return vals, nulls, ok
	}
	j.mu.RUnlock()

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
	f64s := kd.f64s[:rows]
	f64Nulls := kd.f64Nulls
	rowNulls := j.rowNulls
	keyBytes := kd.keyBytes
	col := j.col
	for w := range nw {
		skip := f64Nulls[w]
		if hasNulls && w < len(rowNulls) {
			skip |= rowNulls[w]
		}
		if skip == ^uint64(0) {
			continue
		}
		base := w << 6
		limit := min(64, rows-base)
		for b := range limit {
			if (skip & (uint64(1) << uint(b))) != 0 {
				continue
			}
			r := base + b
			f := f64s[r]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				kd.hasBigNum = true
				setBit(f64Nulls, r)
				continue
			}
			doc, ok := jsonbDocValueAt(col, r)
			if !ok || doc.Kind() != jsonb.Object {
				continue
			}
			sub, found := doc.Get(keyBytes)
			if found && sub.Kind() == jsonb.Number {
				if _, _, _, exact := jsonbNumberExactFloat64(sub); !exact {
					kd.hasBigNum = true
					goto done
				}
			}
		}
	}
done:
	kd.f64Built = true
	return kd.f64s[:rows], kd.f64Nulls, !kd.hasBigNum
}

func (j *directJSONBCol) ensureBool(kd *jsonbKeyData) ([]int64, []uint64, bool) {
	j.mu.RLock()
	if kd.boolBuilt {
		vals, nulls := kd.bools[:j.rows], kd.boolNulls
		j.mu.RUnlock()
		return vals, nulls, true
	}
	j.mu.RUnlock()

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
	j.mu.RLock()
	if rawOnly && kd.rawStrBuilt {
		v, a, n, asc := kd.rawStrViews[:j.rows], kd.rawStrArena.Bytes(), kd.rawStrNulls, kd.rawStrAllASCII
		j.mu.RUnlock()
		return v, a, n, asc, true
	}
	if !rawOnly && kd.strBuilt {
		v, a, n, asc := kd.strViews[:j.rows], kd.strArena.Bytes(), kd.strNulls, kd.allASCII
		j.mu.RUnlock()
		return v, a, n, asc, true
	}
	j.mu.RUnlock()

	j.mu.Lock()
	defer j.mu.Unlock()
	return j.ensureStrViewsLocked(kd, rawOnly)
}

func prepareStrViewTarget(kd *jsonbKeyData, rows, nw int, rawOnly bool) ([]exprjit.StringView16, *exprjit.StringArena, []uint64) {
	if rawOnly {
		if cap(kd.rawStrViews) < rows {
			kd.rawStrViews = make([]exprjit.StringView16, rows)
		} else {
			kd.rawStrViews = kd.rawStrViews[:rows]
		}
		kd.rawStrArena.Reset()
		kd.rawStrNulls = growU64Cleared(kd.rawStrNulls, nw)
		kd.rawStrAllASCII = true
		return kd.rawStrViews, &kd.rawStrArena, kd.rawStrNulls
	}
	if cap(kd.strViews) < rows {
		kd.strViews = make([]exprjit.StringView16, rows)
	} else {
		kd.strViews = kd.strViews[:rows]
	}
	kd.strArena.Reset()
	kd.strNulls = growU64Cleared(kd.strNulls, nw)
	kd.allASCII = true
	return kd.strViews, &kd.strArena, kd.strNulls
}

func (j *directJSONBCol) extractStrViewRow(keyBytes []byte, r int, hasNulls, rawOnly bool) (raw []byte, isNull, ok bool) {
	if hasNulls && getBit(j.rowNulls, r) {
		return nil, true, true
	}
	doc, okDoc := jsonbDocValueAt(j.col, r)
	if !okDoc || doc.Kind() != jsonb.Object {
		return nil, true, true
	}
	sub, found := doc.Get(keyBytes)
	if !found {
		return nil, true, true
	}
	kind := sub.Kind()
	if kind == jsonb.Null {
		return nil, true, true
	}
	if rawOnly {
		if kind != jsonb.String {
			return nil, true, true
		}
		s, _ := sub.Str()
		return s, false, true
	}
	if kind == jsonb.String {
		s, _ := sub.Str()
		return s, false, true
	}
	if kind == jsonb.Object || kind == jsonb.Array {
		// Bail so ->> formatting matches func_json.go's compact JSON output.
		return nil, false, false
	}
	j.tmpBuf = sub.AppendUnquoted(j.tmpBuf[:0])
	return j.tmpBuf, false, true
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
	views, arena, nulls := prepareStrViewTarget(kd, rows, nw, rawOnly)
	allASCII := true
	for r := range rows {
		raw, isNull, ok := j.extractStrViewRow(kd.keyBytes, r, hasNulls, rawOnly)
		if !ok {
			return nil, nil, nil, false, false
		}
		if isNull {
			views[r] = exprjit.StringView16{}
			setBit(nulls, r)
			continue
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
	mask := make([]uint64, nw)
	nulls := make([]uint64, nw)
	var err error
	if prefix {
		_, err = exprjit.EvalJSONBStrPrefixBatch(j.col, kd.keyBytes, target, j.rowNulls, mask, nulls)
	} else {
		_, err = exprjit.EvalJSONBStrEqBatch(j.col, kd.keyBytes, target, j.rowNulls, mask, nulls)
	}
	if err != nil {
		return nil, nil, false
	}
	kd.fbStrEqMask = mask
	kd.fbStrEqNulls = nulls
	kd.fbStrEqTarget = append(kd.fbStrEqTarget[:0], target...)
	kd.fbStrEqPrefix = prefix
	kd.fbStrEqGen = j.gen
	return kd.fbStrEqMask[:nw], kd.fbStrEqNulls[:nw], true
}

func encodeStrPrefixBEBiased(raw []byte) int64 {
	if len(raw) >= 8 {
		return int64(binary.BigEndian.Uint64(raw) ^ (uint64(1) << 63))
	}
	var buf [8]byte
	copy(buf[:], raw)
	return int64(binary.BigEndian.Uint64(buf[:]) ^ (uint64(1) << 63))
}

func (j *directJSONBCol) ensureStrPrefixBE(kd *jsonbKeyData) ([]int64, []exprjit.StringView16, []byte, []uint64, bool) {
	j.mu.RLock()
	if kd.prefixBuilt && kd.strBuilt {
		p, v, a, n := kd.strPrefixBE[:j.rows], kd.strViews[:j.rows], kd.strArena.Bytes(), kd.strNulls
		j.mu.RUnlock()
		return p, v, a, n, true
	}
	j.mu.RUnlock()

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
	j.mu.RLock()
	if kd.numParseBuilt {
		i64s, f64s, nulls, allInt, ok := kd.numParseI64, kd.numParseF64, kd.numParseNulls, kd.numParseAllInt, kd.numParseOK
		j.mu.RUnlock()
		return i64s, f64s, nulls, allInt, ok
	}
	j.mu.RUnlock()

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
		f, iv, isInt, okN := parseJSONBNumericCastValue(sub)
		if !okN {
			return nil, nil, nil, false, false
		}
		kd.numParseF64[r] = f
		if isInt {
			kd.numParseI64[r] = iv
		} else {
			allInt = false
		}
	}
	kd.numParseAllInt = allInt
	kd.numParseOK = true
	return kd.numParseI64[:rows], kd.numParseF64[:rows], kd.numParseNulls, allInt, true
}

func parseJSONBNumericCastValue(sub jsonb.Value) (f float64, iv int64, isInt, ok bool) {
	switch sub.Kind() {
	case jsonb.Number:
		return jsonbNumberExactFloat64(sub)
	case jsonb.String:
		s, _ := sub.Str()
		return parsePGExactFloat64(strings.TrimSpace(byteview.String(s)))
	default:
		return 0, 0, false, false
	}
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
	j.mu.RLock()
	for i := range j.contains {
		if bytes.Equal(j.contains[i].needle, needleRaw) {
			bits := j.contains[i].bits
			j.mu.RUnlock()
			return bits
		}
	}
	j.mu.RUnlock()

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
