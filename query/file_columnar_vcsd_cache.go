package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

const (
	vcsdCacheSlots                  = 8
	vcsdCacheMaxRows                = 262144
	vcsdStrViewCacheMaxRows         = 2_097_152
	vcsdDenseGroupCap               = 1024
	vcsdMaxStrArenaSize             = 128 << 20
	vcsdMaxCacheBytes        uint64 = 384 << 20
	vcsdGroupDictMaxDistinct        = 65536
	vcsdMinDateUnixSec       int64  = -62135596800 // 0001-01-01T00:00:00Z
	vcsdMaxDateUnixSec       int64  = 253402300799 // 9999-12-31T23:59:59Z
	vcsdMaxTZOffsetSec              = 15*3600 + 59*60 + 59
	vcsdUUIDBias                    = uint64(1) << 63
)

type vcsdCachedCol struct {
	ref             atomic.Int64
	physCol         int
	colType         columnbatch.ColType
	scale           int8
	bytes           uint64
	valsOff         *exprjit.OffHeapInt64Slice
	f64Off          *exprjit.OffHeapFloat64Slice
	nullsOff        *exprjit.OffHeapUint64Slice
	vals            []int64
	f64             []float64
	strViews        []exprjit.StringView16
	strPrints       []uint32
	strArena        []byte
	nulls           []uint64
	hasNulls        bool
	hasInline       bool
	allASCII        bool
	safeSum         bool
	hasNaN          bool
	hasInf          bool
	dictOnce        sync.Once
	dictCodesOff    *exprjit.OffHeapInt64Slice
	dictCodes       []int64
	dictViews       []exprjit.StringView16
	dictOK          bool
	dictTooHigh     bool
	nullDictOnce    sync.Once
	nullDictCodes   []int32
	nullDictViews   []exprjit.StringView16
	nullDictOK      bool
	nullDictTooHigh bool
	tsOnce          sync.Once
	tsOK            bool
	tsIsDate        bool
	tsMicrosOff     *exprjit.OffHeapInt64Slice
	tsMicros        []int64
	uuidOnce        sync.Once
	uuidOK          bool
	uuidHiOff       *exprjit.OffHeapInt64Slice
	uuidLoOff       *exprjit.OffHeapInt64Slice
	uuidHi          []int64
	uuidLo          []int64
}

func (c *vcsdCachedCol) retain() {
	if c != nil {
		c.ref.Add(1)
	}
}

func (c *vcsdCachedCol) release() {
	if c != nil && c.ref.Add(-1) == 0 {
		if c.valsOff != nil {
			c.valsOff.Release()
			c.valsOff = nil
		}
		if c.f64Off != nil {
			c.f64Off.Release()
			c.f64Off = nil
		}
		if c.nullsOff != nil {
			c.nullsOff.Release()
			c.nullsOff = nil
		}
		if c.dictCodesOff != nil {
			c.dictCodesOff.Release()
			c.dictCodesOff = nil
		}
		if c.tsMicrosOff != nil {
			c.tsMicrosOff.Release()
			c.tsMicrosOff = nil
		}
		if c.uuidHiOff != nil {
			c.uuidHiOff.Release()
			c.uuidHiOff = nil
		}
		if c.uuidLoOff != nil {
			c.uuidLoOff.Release()
			c.uuidLoOff = nil
		}
		c.strPrints = nil
		c.dictCodes = nil
		c.dictViews = nil
		c.dictOK = false
		c.nullDictCodes = nil
		c.nullDictViews = nil
		c.nullDictOK = false
		c.tsMicros = nil
		c.tsOK = false
		c.tsIsDate = false
		c.uuidHi = nil
		c.uuidLo = nil
		c.uuidOK = false
	}
}

func vcsdStrViewBytes(sv exprjit.StringView16, arena []byte, buf *[exprjit.StringView16MaxInline]byte) []byte {
	n := int(sv.Len)
	if n > exprjit.StringView16MaxInline {
		off := int(sv.Tail)
		return arena[off : off+n]
	}
	if n > 0 {
		buf[0] = byte(sv.Prefix >> 24)
	}
	if n > 1 {
		buf[1] = byte(sv.Prefix >> 16)
	}
	if n > 2 {
		buf[2] = byte(sv.Prefix >> 8)
	}
	if n > 3 {
		buf[3] = byte(sv.Prefix)
	}
	for i := 4; i < n; i++ {
		buf[i] = byte(sv.Tail >> uint((11-i)*8))
	}
	return buf[:n]
}

func vcsdStrViewCompare(a, b exprjit.StringView16, arena []byte) int {
	if a.Prefix != b.Prefix {
		return cmp.Compare(a.Prefix, b.Prefix)
	}
	if a.Len <= exprjit.StringView16MaxInline && b.Len <= exprjit.StringView16MaxInline {
		if a.Tail != b.Tail {
			return cmp.Compare(a.Tail, b.Tail)
		}
		return cmp.Compare(a.Len, b.Len)
	}
	var bufA, bufB [exprjit.StringView16MaxInline]byte
	return bytes.Compare(vcsdStrViewBytes(a, arena, &bufA), vcsdStrViewBytes(b, arena, &bufB))
}

func (c *vcsdCachedCol) ensureGroupDict() (codes []int64, views []exprjit.StringView16, ok bool) {
	if c == nil || c.colType != columnbatch.TypeBytes || c.hasNulls || len(c.strViews) == 0 {
		return nil, nil, false
	}
	c.dictOnce.Do(func() {
		c.buildGroupDict()
	})
	if !c.dictOK || c.dictTooHigh {
		return nil, nil, false
	}
	return c.dictCodes, c.dictViews, true
}

func (c *vcsdCachedCol) buildGroupDict() {
	n := len(c.strViews)
	if n == 0 || c.hasNulls {
		return
	}
	var codesOff *exprjit.OffHeapInt64Slice
	var codes []int64
	if oh, err := exprjit.NewOffHeapInt64Slice(nil, n); err == nil {
		_ = oh.SetLen(n)
		codesOff, codes = oh, oh.Data()
	} else {
		codes = make([]int64, n)
	}
	var inlineMap map[exprjit.StringView16]int64
	var oolMap map[string]int64
	views := make([]exprjit.StringView16, 0, min(n, 64))
	arena := c.strArena
	for r, sv := range c.strViews {
		if sv.Len <= exprjit.StringView16MaxInline {
			if inlineMap == nil {
				inlineMap = make(map[exprjit.StringView16]int64, min(n, 64))
			}
			if code, exists := inlineMap[sv]; exists {
				codes[r] = code
				continue
			}
			if len(views) >= vcsdGroupDictMaxDistinct {
				if codesOff != nil {
					codesOff.Release()
				}
				c.dictTooHigh = true
				return
			}
			code := int64(len(views))
			inlineMap[sv] = code
			views = append(views, sv)
			codes[r] = code
			continue
		}
		if oolMap == nil {
			oolMap = make(map[string]int64, min(n, 64))
		}
		off := uint64(sv.Tail)
		end := off + uint64(sv.Len)
		if end > uint64(len(arena)) {
			if codesOff != nil {
				codesOff.Release()
			}
			return
		}
		raw := arena[off:end]
		if code, exists := oolMap[string(raw)]; exists {
			codes[r] = code
			continue
		}
		if len(views) >= vcsdGroupDictMaxDistinct {
			if codesOff != nil {
				codesOff.Release()
			}
			c.dictTooHigh = true
			return
		}
		code := int64(len(views))
		oolMap[string(raw)] = code
		views = append(views, sv)
		codes[r] = code
	}
	c.dictCodesOff = codesOff
	c.dictCodes = codes
	c.dictViews = views
	c.dictOK = true
}

func vcsdStrViewEqualViews(a, b exprjit.StringView16, arena []byte) bool {
	if a.Len != b.Len || a.Prefix != b.Prefix {
		return false
	}
	n := int(a.Len)
	if n <= exprjit.StringView16MaxInline {
		return a.Tail == b.Tail
	}
	if a.Tail == b.Tail {
		return true
	}
	oa, ob := int(a.Tail), int(b.Tail)
	return bytes.Equal(arena[oa:oa+n], arena[ob:ob+n])
}

type vcsdDictSlot struct {
	print     uint32
	codePlus1 int32
}

// ensureNullableGroupDict returns a cached int32 dictionary code per row
// (-1 for NULL, 0..len(views)-1 for distinct non-null values) capped at
// vcsdGroupDictMaxDistinct. Built via an open-addressed table keyed by
// strPrints with zero string-header allocations.
func (c *vcsdCachedCol) ensureNullableGroupDict() (codes []int32, views []exprjit.StringView16, hasNulls bool, ok bool) {
	if c == nil || c.colType != columnbatch.TypeBytes || len(c.strViews) == 0 || len(c.strPrints) != len(c.strViews) {
		return nil, nil, false, false
	}
	c.nullDictOnce.Do(func() {
		c.buildNullableGroupDict()
	})
	if !c.nullDictOK || c.nullDictTooHigh {
		return nil, nil, false, false
	}
	return c.nullDictCodes, c.nullDictViews, c.hasNulls, true
}

func (c *vcsdCachedCol) buildNullableGroupDict() {
	n := len(c.strViews)
	if n == 0 || len(c.strPrints) != n {
		return
	}
	codes := make([]int32, n)
	capSlots := 256
	slots := make([]vcsdDictSlot, capSlots)
	mask := capSlots - 1
	views := make([]exprjit.StringView16, 0, 64)
	arena := c.strArena
	prints := c.strPrints
	strViews := c.strViews
	hasNulls := c.hasNulls
	nulls := c.nulls
	for r := range n {
		if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
			codes[r] = -1
			continue
		}
		h := prints[r]
		sv := strViews[r]
		if sv.Len > exprjit.StringView16MaxInline && uint64(sv.Tail)+uint64(sv.Len) > uint64(len(arena)) {
			return
		}
		idx := int(h) & mask
		for {
			sl := slots[idx]
			if sl.codePlus1 == 0 {
				if len(views) >= vcsdGroupDictMaxDistinct {
					c.nullDictTooHigh = true
					return
				}
				code := int32(len(views))
				views = append(views, sv)
				slots[idx] = vcsdDictSlot{print: h, codePlus1: code + 1}
				codes[r] = code
				if (len(views)+1)*2 > len(slots) {
					newCap := len(slots) << 1
					newMask := newCap - 1
					newSlots := make([]vcsdDictSlot, newCap)
					for _, old := range slots {
						if old.codePlus1 == 0 {
							continue
						}
						ni := int(old.print) & newMask
						for newSlots[ni].codePlus1 != 0 {
							ni = (ni + 1) & newMask
						}
						newSlots[ni] = old
					}
					slots = newSlots
					mask = newMask
				}
				break
			}
			if sl.print == h {
				code := sl.codePlus1 - 1
				if vcsdStrViewEqualViews(sv, views[code], arena) {
					codes[r] = code
					break
				}
			}
			idx = (idx + 1) & mask
		}
	}
	c.nullDictCodes = codes
	c.nullDictViews = views
	c.nullDictOK = true
}

func vcsdPeekCachedColType(snap *durable.Snapshot, physCol int, maxRows uint64) (typ columnbatch.ColType, known, bad bool) {
	router, gen, rows, eligible := vcsdSnapshotCacheKeyWithLimit(snap, maxRows)
	if !eligible {
		return 0, false, false
	}
	vcsdColCache.mu.RLock()
	if i := findVCSDCacheEntryLocked(router, gen, rows); i >= 0 {
		ent := vcsdColCache.entries[i]
		if c, hit, isBad := ent.findCol(physCol); isBad {
			vcsdColCache.mu.RUnlock()
			return 0, false, true
		} else if hit {
			typ = c.colType
			vcsdColCache.mu.RUnlock()
			return typ, true, false
		}
	}
	vcsdColCache.mu.RUnlock()
	return 0, false, false
}

func vcsdIsNullAt(c *vcsdCachedCol, r int) bool {
	return c.hasNulls && (c.nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
}

func parseVCSDDigits2(b []byte) (int, bool) {
	d0, d1 := b[0]-'0', b[1]-'0'
	if d0 > 9 || d1 > 9 {
		return 0, false
	}
	return int(d0)*10 + int(d1), true
}

func parseVCSDDigits4(b []byte) (int, bool) {
	d0, d1, d2, d3 := b[0]-'0', b[1]-'0', b[2]-'0', b[3]-'0'
	if d0 > 9 || d1 > 9 || d2 > 9 || d3 > 9 {
		return 0, false
	}
	return int(d0)*1000 + int(d1)*100 + int(d2)*10 + int(d3), true
}

func vcsdDaysInMonth(y, m int) int {
	switch m {
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (y%4 == 0 && y%100 != 0) || y%400 == 0 {
			return 29
		}
		return 28
	default:
		return 31
	}
}

// vcsdDaysFromCivil returns signed days since 1970-01-01 using Howard
// Hinnant's civil-from-days inverse algorithm (exact for years 0001..9999).
func vcsdDaysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := m
	if m > 2 {
		mp -= 3
	} else {
		mp += 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

func parseVCSDTZOffset(s []byte) (int, bool) {
	if len(s) == 0 {
		return 0, true
	}
	if len(s) == 1 && (s[0] == 'Z' || s[0] == 'z') {
		return 0, true
	}
	var neg bool
	switch s[0] {
	case '+':
	case '-':
		neg = true
	default:
		return 0, false
	}
	rest := s[1:]
	var hh, mm, ss int
	var ok bool
	switch len(rest) {
	case 2:
		hh, ok = parseVCSDDigits2(rest[0:2])
	case 4:
		hh, ok = parseVCSDDigits2(rest[0:2])
		if ok {
			mm, ok = parseVCSDDigits2(rest[2:4])
		}
	case 5:
		if rest[2] != ':' {
			return 0, false
		}
		hh, ok = parseVCSDDigits2(rest[0:2])
		if ok {
			mm, ok = parseVCSDDigits2(rest[3:5])
		}
	case 6:
		hh, ok = parseVCSDDigits2(rest[0:2])
		if ok {
			mm, ok = parseVCSDDigits2(rest[2:4])
		}
		if ok {
			ss, ok = parseVCSDDigits2(rest[4:6])
		}
	case 8:
		if rest[2] != ':' || rest[5] != ':' {
			return 0, false
		}
		hh, ok = parseVCSDDigits2(rest[0:2])
		if ok {
			mm, ok = parseVCSDDigits2(rest[3:5])
		}
		if ok {
			ss, ok = parseVCSDDigits2(rest[6:8])
		}
	default:
		return 0, false
	}
	if !ok || hh > 15 || mm > 59 || ss > 59 {
		return 0, false
	}
	off := hh*3600 + mm*60 + ss
	if off > vcsdMaxTZOffsetSec {
		return 0, false
	}
	if neg {
		return -off, true
	}
	return off, true
}

// parseVCSDTemporalBytes strictly parses canonical ISO/PG DATE (YYYY-MM-DD)
// into integer days since 1970-01-01 (isDate=true) or canonical ISO/PG
// TIMESTAMP[TZ] (YYYY-MM-DD[Tt ]HH:MM:SS(.f{1,6})?(Z|[+-]HH[:MM[:SS]])?) into
// UTC microseconds since epoch (isDate=false). Rejects infinity, relative
// keywords, whitespace padding, >6 fractional digits, and out-of-range values.
func parseVCSDTemporalBytes(raw []byte) (val int64, isDate bool, ok bool) {
	if len(raw) != 10 && len(raw) < 19 {
		return 0, false, false
	}
	if raw[4] != '-' || raw[7] != '-' {
		return 0, false, false
	}
	y, okY := parseVCSDDigits4(raw[0:4])
	m, okM := parseVCSDDigits2(raw[5:7])
	d, okD := parseVCSDDigits2(raw[8:10])
	if !okY || !okM || !okD || y < 1 || y > 9999 || m < 1 || m > 12 || d < 1 || d > vcsdDaysInMonth(y, m) {
		return 0, false, false
	}
	days := vcsdDaysFromCivil(y, m, d)
	if len(raw) == 10 {
		return days, true, true
	}
	sep := raw[10]
	if (sep != 'T' && sep != 't' && sep != ' ') || raw[13] != ':' || raw[16] != ':' {
		return 0, false, false
	}
	hh, okH := parseVCSDDigits2(raw[11:13])
	mm, okMin := parseVCSDDigits2(raw[14:16])
	ss, okS := parseVCSDDigits2(raw[17:19])
	if !okH || !okMin || !okS || hh > 23 || mm > 59 || ss > 59 {
		return 0, false, false
	}
	rest := raw[19:]
	var fracMicros int64
	if len(rest) > 0 && rest[0] == '.' {
		i := 1
		scale := int64(100_000)
		for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
			if i > 6 {
				return 0, false, false
			}
			fracMicros += int64(rest[i]-'0') * scale
			scale /= 10
			i++
		}
		if i == 1 {
			return 0, false, false
		}
		rest = rest[i:]
	}
	tzSec, okTZ := parseVCSDTZOffset(rest)
	if !okTZ {
		return 0, false, false
	}
	sec := days*86400 + int64(hh)*3600 + int64(mm)*60 + int64(ss) - int64(tzSec)
	if sec < vcsdMinDateUnixSec || sec > vcsdMaxDateUnixSec {
		return 0, false, false
	}
	return sec*1_000_000 + fracMicros, false, true
}

func vcsdHexNibble(b byte) byte {
	switch {
	case b >= '0' && b <= '9':
		return b - '0'
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10
	default:
		return 0xff
	}
}

func vcsdHexU64(raw []byte, pairs [8]int) (uint64, bool) {
	var out uint64
	for _, off := range pairs {
		hi := vcsdHexNibble(raw[off])
		lo := vcsdHexNibble(raw[off+1])
		if hi|lo > 15 {
			return 0, false
		}
		out = (out << 8) | uint64(hi<<4|lo)
	}
	return out, true
}

var (
	vcsdUUIDHiPairs = [8]int{0, 2, 4, 6, 9, 11, 14, 16}
	vcsdUUIDLoPairs = [8]int{19, 21, 24, 26, 28, 30, 32, 34}
)

// parseVCSDCanonicalUUID strictly parses a canonical 36-byte hyphenated UUID
// (8-4-4-4-12 hex, case-insensitive) into big-endian uint64 halves bias-XORed
// with 1<<63 so signed int64 order matches exact RFC 4122 unsigned order.
// Callers must gate UUID sidecar binding on ColumnarSidecarUUID so plain TEXT
// columns retain exact case-sensitive byte comparison semantics.
func parseVCSDCanonicalUUID(raw []byte) (hi, lo int64, ok bool) {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return 0, 0, false
	}
	uHi, okHi := vcsdHexU64(raw, vcsdUUIDHiPairs)
	uLo, okLo := vcsdHexU64(raw, vcsdUUIDLoPairs)
	if !okHi || !okLo {
		return 0, 0, false
	}
	return int64(uHi ^ vcsdUUIDBias), int64(uLo ^ vcsdUUIDBias), true
}

func formatVCSDUUID(dst *[36]byte, hi, lo int64) {
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[0:8], uint64(hi)^vcsdUUIDBias)
	binary.BigEndian.PutUint64(raw[8:16], uint64(lo)^vcsdUUIDBias)
	const hexDigits = "0123456789abcdef"
	di := 0
	for i, b := range raw {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			dst[di] = '-'
			di++
		}
		dst[di] = hexDigits[b>>4]
		dst[di+1] = hexDigits[b&0x0f]
		di += 2
	}
}

func (c *vcsdCachedCol) firstNonNullRow() (int, bool) {
	n := len(c.strViews)
	for r := range n {
		if !vcsdIsNullAt(c, r) {
			return r, true
		}
	}
	return -1, false
}

func (c *vcsdCachedCol) ensureTSMicros() (vals []int64, isDate bool, ok bool) {
	if c == nil || c.colType != columnbatch.TypeBytes || len(c.strViews) == 0 {
		return nil, false, false
	}
	c.tsOnce.Do(func() {
		c.buildTSMicros()
	})
	if !c.tsOK {
		return nil, false, false
	}
	return c.tsMicros, c.tsIsDate, true
}

func (c *vcsdCachedCol) buildTSMicros() {
	first, hasRow := c.firstNonNullRow()
	if !hasRow {
		return
	}
	var buf [exprjit.StringView16MaxInline]byte
	_, isDate, ok := parseVCSDTemporalBytes(vcsdStrViewBytes(c.strViews[first], c.strArena, &buf))
	if !ok {
		return
	}
	n := len(c.strViews)
	var off *exprjit.OffHeapInt64Slice
	var vals []int64
	if oh, err := exprjit.NewOffHeapInt64Slice(nil, n); err == nil {
		_ = oh.SetLen(n)
		off, vals = oh, oh.Data()
	} else {
		vals = make([]int64, n)
	}
	for r := first; r < n; r++ {
		if vcsdIsNullAt(c, r) {
			continue
		}
		v, rowIsDate, rowOK := parseVCSDTemporalBytes(vcsdStrViewBytes(c.strViews[r], c.strArena, &buf))
		if !rowOK || rowIsDate != isDate {
			if off != nil {
				off.Release()
			}
			return
		}
		vals[r] = v
	}
	c.tsMicrosOff = off
	c.tsMicros = vals
	c.tsIsDate = isDate
	c.tsOK = true
}

func (c *vcsdCachedCol) ensureUUID() (hi, lo []int64, ok bool) {
	if c == nil || c.colType != columnbatch.TypeBytes || len(c.strViews) == 0 {
		return nil, nil, false
	}
	c.uuidOnce.Do(func() {
		c.buildUUID()
	})
	if !c.uuidOK {
		return nil, nil, false
	}
	return c.uuidHi, c.uuidLo, true
}

func (c *vcsdCachedCol) buildUUID() {
	first, hasRow := c.firstNonNullRow()
	if !hasRow {
		return
	}
	var buf [exprjit.StringView16MaxInline]byte
	if _, _, ok := parseVCSDCanonicalUUID(vcsdStrViewBytes(c.strViews[first], c.strArena, &buf)); !ok {
		return
	}
	n := len(c.strViews)
	var hiOff, loOff *exprjit.OffHeapInt64Slice
	var hiVals, loVals []int64
	if oh, err := exprjit.NewOffHeapInt64Slice(nil, n); err == nil {
		_ = oh.SetLen(n)
		hiOff, hiVals = oh, oh.Data()
	} else {
		hiVals = make([]int64, n)
	}
	if oh, err := exprjit.NewOffHeapInt64Slice(nil, n); err == nil {
		_ = oh.SetLen(n)
		loOff, loVals = oh, oh.Data()
	} else {
		loVals = make([]int64, n)
	}
	for r := first; r < n; r++ {
		if vcsdIsNullAt(c, r) {
			continue
		}
		hi, lo, rowOK := parseVCSDCanonicalUUID(vcsdStrViewBytes(c.strViews[r], c.strArena, &buf))
		if !rowOK {
			if hiOff != nil {
				hiOff.Release()
			}
			if loOff != nil {
				loOff.Release()
			}
			return
		}
		hiVals[r] = hi
		loVals[r] = lo
	}
	c.uuidHiOff = hiOff
	c.uuidLoOff = loOff
	c.uuidHi = hiVals
	c.uuidLo = loVals
	c.uuidOK = true
}

func releaseVCSDCols(cols []*vcsdCachedCol) {
	for _, c := range cols {
		c.release()
	}
}

type vcsdSnapCacheEntry struct {
	router   *storeio.ResidentPrimaryRouter
	gen      uint64
	rows     uint64
	batches  uint64
	peakRows int
	bytes    uint64
	lastUse  atomic.Uint64
	cols     []*vcsdCachedCol
	badCols  uint64
}

var vcsdColCache struct {
	mu         sync.RWMutex
	clock      atomic.Uint64
	totalBytes uint64
	entries    [vcsdCacheSlots]*vcsdSnapCacheEntry
}

func (e *vcsdSnapCacheEntry) touch() {
	e.lastUse.Store(vcsdColCache.clock.Add(1))
}

func (e *vcsdSnapCacheEntry) findCol(physCol int) (*vcsdCachedCol, bool, bool) {
	for _, c := range e.cols {
		if c.physCol == physCol {
			return c, true, false
		}
	}
	if physCol >= 0 && physCol < 64 && e.badCols&(uint64(1)<<uint(physCol)) != 0 {
		return nil, false, true
	}
	return nil, false, false
}

func findVCSDCacheEntryLocked(router *storeio.ResidentPrimaryRouter, gen, rows uint64) int {
	for i, e := range vcsdColCache.entries {
		if e != nil && e.router == router && e.gen == gen && e.rows == rows {
			return i
		}
	}
	return -1
}

func findVCSDEvictSlotLocked(exclude int) int {
	best := -1
	var bestUse uint64
	for i, e := range vcsdColCache.entries {
		if i == exclude {
			continue
		}
		if e == nil {
			return i
		}
		u := e.lastUse.Load()
		if best < 0 || u < bestUse {
			best, bestUse = i, u
		}
	}
	return best
}

func findVCSDLRUOcupiedSlotLocked(exclude int) int {
	best := -1
	var bestUse uint64
	for i, e := range vcsdColCache.entries {
		if i == exclude || e == nil {
			continue
		}
		u := e.lastUse.Load()
		if best < 0 || u < bestUse {
			best, bestUse = i, u
		}
	}
	return best
}

func swapVCSDCacheEntryLocked(slot int, next *vcsdSnapCacheEntry) []*vcsdCachedCol {
	old := vcsdColCache.entries[slot]
	vcsdColCache.entries[slot] = next
	if old != nil {
		vcsdColCache.totalBytes -= old.bytes
	}
	if next != nil {
		vcsdColCache.totalBytes += next.bytes
	}
	if old == nil {
		return nil
	}
	return old.cols
}

func markVCSDBadCol(router *storeio.ResidentPrimaryRouter, gen, rows uint64, badCol int) {
	if badCol < 0 || badCol >= 64 {
		return
	}
	mask := uint64(1) << uint(badCol)
	var evicted []*vcsdCachedCol
	vcsdColCache.mu.Lock()
	if i := findVCSDCacheEntryLocked(router, gen, rows); i >= 0 {
		cur := vcsdColCache.entries[i]
		next := &vcsdSnapCacheEntry{
			router:   cur.router,
			gen:      cur.gen,
			rows:     cur.rows,
			batches:  cur.batches,
			peakRows: cur.peakRows,
			bytes:    cur.bytes,
			cols:     cur.cols,
			badCols:  cur.badCols | mask,
		}
		next.touch()
		vcsdColCache.entries[i] = next
		vcsdColCache.mu.Unlock()
		return
	}
	ent := &vcsdSnapCacheEntry{router: router, gen: gen, rows: rows, badCols: mask}
	ent.touch()
	slot := findVCSDEvictSlotLocked(-1)
	evicted = swapVCSDCacheEntryLocked(slot, ent)
	vcsdColCache.mu.Unlock()
	releaseVCSDCols(evicted)
}

func copyVCSDNulls(nulls *[]uint64, nullsOff **exprjit.OffHeapUint64Slice, hasNulls *bool, col *columnbatch.Column, off, totalRows int) {
	if !col.HasNulls() {
		return
	}
	*hasNulls = true
	if *nulls == nil {
		words := (totalRows + 63) >> 6
		if oh, err := exprjit.NewOffHeapUint64Slice(nil, words); err == nil {
			_ = oh.SetLen(words)
			*nullsOff, *nulls = oh, oh.Data()
		} else {
			*nulls = make([]uint64, words)
		}
	}
	nw := *nulls
	for r := 0; r < col.Rows; r++ {
		if col.IsNull(r) {
			pos := off + r
			nw[pos>>6] |= 1 << uint(pos&63)
		}
	}
}

func (c *vcsdCachedCol) appendChunk(col *columnbatch.Column, arena *exprjit.StringArena, off, totalRows int) bool {
	if c.colType == 0 {
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
			if oh, err := exprjit.NewOffHeapInt64Slice(nil, totalRows); err == nil {
				_ = oh.SetLen(totalRows)
				c.valsOff, c.vals = oh, oh.Data()
			} else {
				c.vals = make([]int64, totalRows)
			}
			if col.Type == columnbatch.TypeDecimal {
				c.scale = col.Scale
			}
		case columnbatch.TypeFloat64:
			if oh, err := exprjit.NewOffHeapFloat64Slice(nil, totalRows); err == nil {
				_ = oh.SetLen(totalRows)
				c.f64Off, c.f64 = oh, oh.Data()
			} else {
				c.f64 = make([]float64, totalRows)
			}
		case columnbatch.TypeBytes:
			c.strViews = make([]exprjit.StringView16, totalRows)
			c.strPrints = make([]uint32, totalRows)
			c.allASCII = true
		default:
			return false
		}
		c.colType = col.Type
	} else if col.Type != c.colType || (c.colType == columnbatch.TypeDecimal && col.Scale != c.scale) {
		return false
	}
	copyVCSDNulls(&c.nulls, &c.nullsOff, &c.hasNulls, col, off, totalRows)
	switch c.colType {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		copy(c.vals[off:off+col.Rows], col.I64[:col.Rows])
	case columnbatch.TypeBool:
		if len(col.Bools)*64 < col.Rows {
			return false
		}
		dst := c.vals[off : off+col.Rows]
		words := col.Rows >> 6
		for w := range words {
			bits := col.Bools[w]
			base := w << 6
			for b := range 64 {
				dst[base+b] = int64((bits >> uint(b)) & 1)
			}
		}
		if rem := col.Rows & 63; rem != 0 {
			bits := col.Bools[words]
			base := words << 6
			for b := range rem {
				dst[base+b] = int64((bits >> uint(b)) & 1)
			}
		}
	case columnbatch.TypeFloat64:
		src := col.F64[:col.Rows]
		copy(c.f64[off:off+col.Rows], src)
		for r, v := range src {
			if col.IsNull(r) {
				continue
			}
			if math.IsNaN(v) {
				c.hasNaN = true
			} else if math.IsInf(v, 0) {
				c.hasInf = true
			}
		}
	case columnbatch.TypeBytes:
		for r := range col.Rows {
			if col.IsNull(r) {
				continue
			}
			raw := col.Bytes(r)
			if len(raw) > exprjit.StringView16MaxInline && len(arena.Bytes())+len(raw) > vcsdMaxStrArenaSize {
				return false
			}
			if c.allASCII && !vcsdBytesAllASCII(raw) {
				c.allASCII = false
			}
			if len(raw) <= exprjit.StringView16MaxInline {
				c.hasInline = true
			}
			c.strViews[off+r] = arena.Append(raw)
			c.strPrints[off+r] = vcsdStrPrint(raw)
		}
	}
	return true
}

func vcsdBytesAllASCII(b []byte) bool {
	for len(b) >= 8 {
		if (uint64(b[0]) | uint64(b[1]) | uint64(b[2]) | uint64(b[3]) |
			uint64(b[4]) | uint64(b[5]) | uint64(b[6]) | uint64(b[7])) >= 0x80 {
			return false
		}
		b = b[8:]
	}
	for _, ch := range b {
		if ch >= 0x80 {
			return false
		}
	}
	return true
}

func (c *vcsdCachedCol) finalize(arena *exprjit.StringArena) *vcsdCachedCol {
	c.strArena = arena.Bytes()
	switch c.colType {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
		c.bytes = uint64(len(c.vals)) * 8
		if c.colType == columnbatch.TypeInt64 || c.colType == columnbatch.TypeDecimal {
			c.safeSum = vcsdInt64SliceSafeSum(c.vals)
		}
	case columnbatch.TypeFloat64:
		c.bytes = uint64(len(c.f64)) * 8
	case columnbatch.TypeBytes:
		c.bytes = uint64(len(c.strViews))*16 + uint64(len(c.strPrints))*4 + uint64(len(c.strArena))
	}
	c.bytes += uint64(len(c.nulls)) * 8
	c.ref.Store(1)
	return c
}

func vcsdInt64SliceSafeSum(vals []int64) bool {
	var posSat, negSat uint64
	for _, v := range vals {
		mask := uint64(v >> 63)
		uv := uint64(v)
		posSat += uv &^ mask
		negSat += (0 - uv) & mask
		if int64(posSat|negSat) < 0 {
			return false
		}
	}
	return true
}

func vcsdSnapshotCacheKeyWithLimit(snap *durable.Snapshot, maxRows uint64) (*storeio.ResidentPrimaryRouter, uint64, uint64, bool) {
	if snap == nil {
		return nil, 0, 0, false
	}
	rows := snap.Len()
	if rows == 0 || rows > maxRows {
		return nil, 0, 0, false
	}
	router := snap.PrimaryRouter()
	gen := snap.Generation()
	if router == nil || gen == 0 || router.Generation() != gen {
		return nil, 0, 0, false
	}
	return router, gen, rows, true
}

func lookupVCSDCachedCols(snap *durable.Snapshot, colA, colB int) (a, b *vcsdCachedCol, batches uint64, peakRows int, ok bool) {
	return lookupVCSDCachedColsWithLimit(snap, colA, colB, vcsdCacheMaxRows)
}

func lookupVCSDStrCols(snap *durable.Snapshot, colA, colB int) (a, b *vcsdCachedCol, batches uint64, peakRows int, ok bool) {
	return lookupVCSDCachedColsWithLimit(snap, colA, colB, vcsdStrViewCacheMaxRows)
}

func lookupVCSDCachedColsWithLimit(snap *durable.Snapshot, colA, colB int, maxRows uint64) (a, b *vcsdCachedCol, batches uint64, peakRows int, ok bool) {
	router, gen, rows, eligible := vcsdSnapshotCacheKeyWithLimit(snap, maxRows)
	if !eligible {
		return nil, nil, 0, 0, false
	}
	vcsdColCache.mu.RLock()
	var ent *vcsdSnapCacheEntry
	if i := findVCSDCacheEntryLocked(router, gen, rows); i >= 0 {
		ent = vcsdColCache.entries[i]
	}
	if ent != nil {
		var hitA, badA, hitB, badB bool
		a, hitA, badA = ent.findCol(colA)
		if colB >= 0 && colB != colA {
			b, hitB, badB = ent.findCol(colB)
		} else {
			b, hitB = a, hitA
		}
		batches, peakRows = ent.batches, ent.peakRows
		if !badA && !badB && hitA && hitB {
			a.retain()
			if b != a {
				b.retain()
			}
			ent.touch()
			vcsdColCache.mu.RUnlock()
			return a, b, batches, peakRows, true
		}
		vcsdColCache.mu.RUnlock()
		if badA || badB {
			return nil, nil, 0, 0, false
		}
	} else {
		vcsdColCache.mu.RUnlock()
	}

	// Build missing column(s) in a single VCSD scan.
	return buildVCSDCachedCols(snap, router, gen, rows, colA, colB)
}

func lookupVCSDCachedColsN(snap *durable.Snapshot, physCols []int, out []*vcsdCachedCol) (batches uint64, peakRows int, ok bool) {
	return lookupVCSDCachedColsNWithLimit(snap, physCols, out, vcsdCacheMaxRows)
}

func lookupVCSDStrColsN(snap *durable.Snapshot, physCols []int, out []*vcsdCachedCol) (batches uint64, peakRows int, ok bool) {
	return lookupVCSDCachedColsNWithLimit(snap, physCols, out, vcsdStrViewCacheMaxRows)
}

func lookupVCSDCachedColsNWithLimit(snap *durable.Snapshot, physCols []int, out []*vcsdCachedCol, maxRows uint64) (batches uint64, peakRows int, ok bool) {
	if len(physCols) == 0 || len(physCols) > len(out) {
		return 0, 0, false
	}
	for i := 0; i < len(physCols); i += 2 {
		colB := -1
		if i+1 < len(physCols) {
			colB = physCols[i+1]
		}
		a, b, bt, pr, hit := lookupVCSDCachedColsWithLimit(snap, physCols[i], colB, maxRows)
		if !hit {
			releaseVCSDCols(out[:i])
			clear(out[:i])
			return 0, 0, false
		}
		out[i], batches, peakRows = a, bt, pr
		if i+1 < len(physCols) {
			out[i+1] = b
		}
	}
	return batches, peakRows, true
}

func buildVCSDCachedCols(
	snap *durable.Snapshot,
	router *storeio.ResidentPrimaryRouter,
	gen, rows uint64,
	colA, colB int,
) (a, b *vcsdCachedCol, batches uint64, peakRows int, ok bool) {
	n := int(rows)
	needB := colB >= 0 && colB != colA
	projLen := 1
	var proj [2]int
	proj[0] = colA
	if needB {
		proj[1], projLen = colB, 2
	}
	a, b = &vcsdCachedCol{physCol: colA}, &vcsdCachedCol{physCol: colB}
	a.ref.Store(1)
	b.ref.Store(1)
	var arenaA, arenaB exprjit.StringArena
	off := 0
	var batch columnbatch.Batch
	bad, badCol := false, -1
	err := snap.ScanColumnarInto(proj[:projLen], &batch, func(bt *columnbatch.Batch) error {
		if bt.Rows == 0 {
			return nil
		}
		if off+bt.Rows > n || len(bt.Cols) < projLen {
			bad = true
			return errStopColumnarScan
		}
		batches++
		if bt.Rows > peakRows {
			peakRows = bt.Rows
		}
		if !a.appendChunk(&bt.Cols[0], &arenaA, off, n) {
			bad, badCol = true, colA
			return errStopColumnarScan
		}
		if needB && !b.appendChunk(&bt.Cols[1], &arenaB, off, n) {
			bad, badCol = true, colB
			return errStopColumnarScan
		}
		off += bt.Rows
		return nil
	})
	if err != nil || bad || off != n {
		a.release()
		b.release()
		if badCol >= 0 {
			markVCSDBadCol(router, gen, rows, badCol)
		}
		return nil, nil, 0, 0, false
	}
	a.finalize(&arenaA)
	if needB {
		b.finalize(&arenaB)
	} else {
		b = a
	}

	newPairBytes := a.bytes
	if needB {
		newPairBytes += b.bytes
	}
	if newPairBytes > vcsdMaxCacheBytes {
		return a, b, batches, peakRows, true
	}

	var evicted [vcsdCacheSlots + 1][]*vcsdCachedCol
	evictCount := 0
	vcsdColCache.mu.Lock()
	targetIdx := findVCSDCacheEntryLocked(router, gen, rows)
	nextCols := make([]*vcsdCachedCol, 0, 2)
	var nextBytes uint64
	var oldTargetBytes uint64
	var badCols uint64
	if targetIdx >= 0 {
		cur := vcsdColCache.entries[targetIdx]
		oldTargetBytes = cur.bytes
		badCols = cur.badCols
		nextCols = make([]*vcsdCachedCol, len(cur.cols), len(cur.cols)+2)
		for i, c := range cur.cols {
			c.retain()
			nextCols[i] = c
			nextBytes += c.bytes
		}
	}
	addCol := func(c *vcsdCachedCol) {
		for _, ec := range nextCols {
			if ec.physCol == c.physCol {
				return
			}
		}
		c.retain()
		nextCols = append(nextCols, c)
		nextBytes += c.bytes
	}
	addCol(a)
	if needB {
		addCol(b)
	}
	// If appending to an existing entry pushes it alone over the global byte
	// budget, keep only the newly built column(s) in this slot.
	if nextBytes > vcsdMaxCacheBytes && targetIdx >= 0 {
		releaseVCSDCols(nextCols)
		nextCols = make([]*vcsdCachedCol, 0, 2)
		nextBytes = 0
		addCol(a)
		if needB {
			addCol(b)
		}
	}
	// Evict least-recently-used other entries until the global byte budget holds.
	for vcsdColCache.totalBytes-oldTargetBytes+nextBytes > vcsdMaxCacheBytes {
		victim := findVCSDLRUOcupiedSlotLocked(targetIdx)
		if victim < 0 {
			break
		}
		evicted[evictCount] = swapVCSDCacheEntryLocked(victim, nil)
		evictCount++
	}
	next := &vcsdSnapCacheEntry{
		router: router, gen: gen, rows: rows, batches: batches, peakRows: peakRows,
		bytes: nextBytes, cols: nextCols, badCols: badCols,
	}
	next.touch()
	slot := targetIdx
	if slot < 0 {
		slot = findVCSDEvictSlotLocked(-1)
	}
	evicted[evictCount] = swapVCSDCacheEntryLocked(slot, next)
	evictCount++
	vcsdColCache.mu.Unlock()
	for i := range evictCount {
		releaseVCSDCols(evicted[i])
	}
	return a, b, batches, peakRows, true
}
