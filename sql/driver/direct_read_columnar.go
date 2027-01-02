package driver

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldatetime"
	"github.com/thesyncim/vibejson/x/byteview"
)

// directColumnarMaxCachedRows caps per-statement cached VCLF columns so huge
// analytical tables stay on the streaming executor.
const (
	directColumnarMaxCachedRows = 262144
	directColumnarPointMinReuse = 512
	directGroupDictMaxDistinct  = 65536
	pgDirectOIDDate             = int32(1082)
	pgDirectOIDTimestamp        = int32(1114)
	pgDirectOIDTimestamptz      = int32(1184)
	pgDirectOIDNumeric          = int32(1700)
)

type directColumnarCol struct {
	typ           columnbatch.ColType
	sqlKind       typedColumnKind
	scale         int8
	hasNulls      bool
	hasNaN        bool
	hasInf        bool
	hasMinMax     bool
	loI64         int64
	hiI64         int64
	loF64         float64
	hiF64         float64
	nulls         []uint64
	ints          []int64
	floats        []float64
	bools         []uint64
	boolIntsOnce  sync.Once
	boolIntsBuilt bool
	boolInts      []int64
	byteOff       []uint32
	byteLen       []uint32
	arena         []byte
	rows          int
	sortedAscPK   bool
	retainedBytes int64
	strViewsOnce  sync.Once
	strViewsOK    bool
	strViews      []exprjit.StringView16
	strArena      exprjit.StringArena
	dictOnce      sync.Once
	dictTooHigh   bool
	dictCodes     []int64
	dictViews     []exprjit.StringView16
	allASCII      bool
	tsOnce        sync.Once
	tsBuilt       atomic.Bool
	tsOK          bool
	tsKind        typedColumnKind
	hasMinMaxTS   bool
	loTS          int64
	hiTS          int64
	tsMicros      []int64
	uuidOnce      sync.Once
	uuidBuilt     bool
	uuidOK        bool
	uuidHi        []int64
	uuidLo        []int64
	jsonbOnce     sync.Once
	jsonb         *directJSONBCol
}

func isTemporalTypedKind(k typedColumnKind) bool {
	return k == typedTimestamp || k == typedTimestampTZ || k == typedDate
}

func timeToUnixMicroChecked(t time.Time) (int64, bool) {
	if t.Nanosecond()%1000 != 0 {
		return 0, false
	}
	sec := t.Unix()
	usec := int64(t.Nanosecond() / 1000)
	// math.MinInt64 = -9223372036855*1e6 + 224192
	// math.MaxInt64 =  9223372036854*1e6 + 775807
	const minSec = -9223372036855
	const maxSec = 9223372036854
	if sec < minSec || sec > maxSec {
		return 0, false
	}
	if sec == minSec {
		if usec < 224192 {
			return 0, false
		}
		return math.MinInt64 + (usec - 224192), true
	}
	if sec == maxSec && usec > 775807 {
		return 0, false
	}
	return sec*1_000_000 + usec, true
}

func parseTemporalValue(kind typedColumnKind, raw string) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if _, inf := sqldatetime.InfiniteTimestamp(raw); inf {
		return 0, false
	}
	switch kind {
	case typedDate:
		s := strings.TrimSpace(raw)
		if len(s) < 8 || s[0] < '0' || s[0] > '9' {
			return 0, false
		}
		d, err := pginput.ParseDate(s, time.Time{})
		if err != nil || d.Special != pginput.DateFinite || d.Year < 1 {
			return 0, false
		}
		return time.Date(d.Year, time.Month(d.Month), d.Day, 0, 0, 0, 0, time.UTC).Unix() / 86400, true
	case typedTimestamp:
		t, ok := sqldatetime.ParseTimestampNoTZ(raw)
		if !ok {
			return 0, false
		}
		return timeToUnixMicroChecked(t)
	case typedTimestampTZ:
		t, ok := sqldatetime.ParseTimestamp(raw)
		if !ok {
			return 0, false
		}
		return timeToUnixMicroChecked(t)
	default:
		return 0, false
	}
}

func hexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func uuidBytesToBiased(u *[16]byte) (hi, lo int64) {
	const bias = uint64(1) << 63
	uHi := binary.BigEndian.Uint64(u[0:8])
	uLo := binary.BigEndian.Uint64(u[8:16])
	return int64(uHi ^ bias), int64(uLo ^ bias)
}

func parseCanonicalUUIDBiased(raw []byte) (hi, lo int64, ok bool) {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return 0, 0, false
	}
	var u [16]byte
	j := 0
	for i := 0; i < 36; {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			i++
			continue
		}
		hiN, ok1 := hexNibble(raw[i])
		loN, ok2 := hexNibble(raw[i+1])
		if !ok1 || !ok2 {
			return 0, 0, false
		}
		u[j] = (hiN << 4) | loN
		j++
		i += 2
	}
	hi, lo = uuidBytesToBiased(&u)
	return hi, lo, true
}

func parseUUIDAnyBiased(raw string) (hi, lo int64, ok bool) {
	var u [16]byte
	if !pginput.UUID(raw, &u) {
		return 0, 0, false
	}
	hi, lo = uuidBytesToBiased(&u)
	return hi, lo, true
}

func (c *directColumnarCol) ensureTemporal(kind typedColumnKind, rows int) bool {
	if c.typ != columnbatch.TypeBytes || !isTemporalTypedKind(kind) {
		return false
	}
	c.tsOnce.Do(func() {
		c.tsKind = kind
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			c.tsBuilt.Store(true)
			return
		}
		buf := make([]int64, rows)
		arenaLen := uint64(len(c.arena))
		var lo, hi int64
		hasMM := false
		for i := range rows {
			if c.hasNulls && c.isNull(i) {
				continue
			}
			off := uint64(c.byteOff[i])
			ln := uint64(c.byteLen[i])
			if off > arenaLen || ln > arenaLen-off {
				c.tsBuilt.Store(true)
				return
			}
			v, ok := parseTemporalValue(kind, byteview.String(c.arena[off:off+ln]))
			if !ok {
				c.tsBuilt.Store(true)
				return
			}
			buf[i] = v
			if !hasMM {
				lo, hi, hasMM = v, v, true
			} else if v < lo {
				lo = v
			} else if v > hi {
				hi = v
			}
		}
		c.tsMicros = buf
		c.loTS, c.hiTS, c.hasMinMaxTS = lo, hi, hasMM
		c.tsOK = true
		c.tsBuilt.Store(true)
	})
	return c.tsOK && c.tsKind == kind && len(c.tsMicros) >= rows
}

func (c *directColumnarCol) ensureUUID(rows int) bool {
	if c.typ != columnbatch.TypeBytes {
		return false
	}
	c.uuidOnce.Do(func() {
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			c.uuidBuilt = true
			return
		}
		his := make([]int64, rows)
		los := make([]int64, rows)
		arenaLen := uint64(len(c.arena))
		for i := range rows {
			if c.hasNulls && c.isNull(i) {
				continue
			}
			off := uint64(c.byteOff[i])
			ln := uint64(c.byteLen[i])
			if off > arenaLen || ln > arenaLen-off {
				c.uuidBuilt = true
				return
			}
			hi, lo, ok := parseCanonicalUUIDBiased(c.arena[off : off+ln])
			if !ok {
				c.uuidBuilt = true
				return
			}
			his[i] = hi
			los[i] = lo
		}
		c.uuidHi = his
		c.uuidLo = los
		c.uuidOK = true
		c.uuidBuilt = true
	})
	return c.uuidOK && len(c.uuidHi) >= rows && len(c.uuidLo) >= rows
}

func isPlainBytewiseTextKind(k typedColumnKind) bool {
	return k == typedNone || k == typedText || k == typedVarchar || k == typedName
}

func columnarTypedKinds(meta *tableMeta, cSchema *query.ColumnarSchema) []typedColumnKind {
	if meta == nil || meta.Schema == nil || cSchema == nil || len(cSchema.Columns) == 0 {
		return nil
	}
	var kinds []typedColumnKind
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if len(f.Path) < 2 || f.Path[0] != '/' || f.SQLType == "" {
			continue
		}
		k, _ := classifyTypedSQLType(f.SQLType)
		if k == typedNone {
			continue
		}
		idx := cSchema.IndexOf(f.Path[1:])
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeBytes {
			continue
		}
		if kinds == nil {
			kinds = make([]typedColumnKind, len(cSchema.Columns))
		}
		kinds[idx] = k
	}
	return kinds
}

func (c *directColumnarCol) ensureBoolInts(rows int) bool {
	if c.typ != columnbatch.TypeBool {
		return false
	}
	c.boolIntsOnce.Do(func() {
		buf := make([]int64, rows)
		for r := range rows {
			w := r >> 6
			var b int64
			if w < len(c.bools) {
				b = int64((c.bools[w] >> uint(r&63)) & 1)
			}
			buf[r] = b
		}
		c.boolInts = buf
		c.boolIntsBuilt = true
	})
	return c.boolIntsBuilt && len(c.boolInts) >= rows
}

func strView16Bytes(sv exprjit.StringView16, arena []byte, buf *[exprjit.StringView16MaxInline]byte) []byte {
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

func compareStrView16(a, b exprjit.StringView16, arena []byte) int {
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
	return bytes.Compare(strView16Bytes(a, arena, &bufA), strView16Bytes(b, arena, &bufB))
}

func (c *directColumnarCol) ensureGroupDict(rows int) ([]int64, []exprjit.StringView16, bool) {
	if c.typ != columnbatch.TypeBytes || c.hasNulls || rows <= 0 {
		return nil, nil, false
	}
	c.dictOnce.Do(func() {
		if !c.ensureStrViews(rows) {
			c.dictTooHigh = true
			return
		}
		codes := make([]int64, rows)
		var views []exprjit.StringView16
		var inlineMap map[exprjit.StringView16]int64
		var oolMap map[string]int64
		viewArena := c.strArena.Bytes()
		arenaLen := uint64(len(viewArena))
		for r, sv := range c.strViews[:rows] {
			if sv.Len <= exprjit.StringView16MaxInline {
				if inlineMap == nil {
					inlineMap = make(map[exprjit.StringView16]int64, min(rows, 64))
				}
				if code, ok := inlineMap[sv]; ok {
					codes[r] = code
					continue
				}
				if len(views) >= directGroupDictMaxDistinct {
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
				oolMap = make(map[string]int64, min(rows, 64))
			}
			off := uint64(sv.Tail)
			end := off + uint64(sv.Len)
			if end > arenaLen {
				c.dictTooHigh = true
				return
			}
			raw := viewArena[off:end]
			if code, ok := oolMap[string(raw)]; ok {
				codes[r] = code
				continue
			}
			if len(views) >= directGroupDictMaxDistinct {
				c.dictTooHigh = true
				return
			}
			code := int64(len(views))
			oolMap[string(raw)] = code
			views = append(views, sv)
			codes[r] = code
		}
		c.dictCodes = codes
		c.dictViews = views
	})
	if c.dictTooHigh || len(c.dictCodes) < rows {
		return nil, nil, false
	}
	return c.dictCodes[:rows], c.dictViews, true
}

func (c *directColumnarCol) ensureStrViews(rows int) bool {
	if c.typ != columnbatch.TypeBytes {
		return false
	}
	c.strViewsOnce.Do(func() {
		if len(c.byteOff) < rows || len(c.byteLen) < rows {
			return
		}
		views := make([]exprjit.StringView16, rows)
		c.strArena.Reset()
		arenaLen := uint64(len(c.arena))
		for i := range rows {
			if c.hasNulls && c.isNull(i) {
				views[i] = exprjit.StringView16{}
				continue
			}
			off := uint64(c.byteOff[i])
			ln := uint64(c.byteLen[i])
			if off > arenaLen || ln > arenaLen-off {
				return
			}
			views[i] = c.strArena.Append(c.arena[off : off+ln])
		}
		c.strViews = views
		c.strViewsOK = true
	})
	return c.strViewsOK && len(c.strViews) >= rows
}

func (c *directColumnarCol) isNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	w := row >> 6
	return w < len(c.nulls) && (c.nulls[w]>>uint(row&63))&1 != 0
}

func (c *directColumnarCol) boolVal(row int) bool {
	return (c.bools[row>>6]>>uint(row&63))&1 != 0
}
