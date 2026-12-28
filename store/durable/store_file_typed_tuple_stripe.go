package durable

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// StripeSchema returns the compiled internal/storeio VRS1 schema backing s.
func (s *TypedTupleSchema) StripeSchema() *storeio.VRT1Schema {
	if s == nil {
		return nil
	}
	return s.stripe
}

// TypedTupleStripeScratch owns reusable column-transpose and codec buffers so
// bridging a batch of VRT1 tuples into a compressed VRS1 columnar stripe
// allocates zero bytes warm.
type TypedTupleStripeScratch struct {
	inputs     []storeio.VRT1ColumnInput
	nullArena  []byte
	nullStride int
	ints       [][]int64
	floats     [][]float64
	bools      [][]bool
	texts      [][][]byte
	uuids      [][][16]byte
	stripe     storeio.VRT1StripeScratch
}

func (sc *TypedTupleStripeScratch) ensure(schema *TypedTupleSchema, rows int) {
	ncols := len(schema.cols)
	if cap(sc.inputs) < ncols {
		sc.inputs = make([]storeio.VRT1ColumnInput, ncols)
		sc.ints = make([][]int64, ncols)
		sc.floats = make([][]float64, ncols)
		sc.bools = make([][]bool, ncols)
		sc.texts = make([][][]byte, ncols)
		sc.uuids = make([][][16]byte, ncols)
	} else {
		sc.inputs = sc.inputs[:ncols]
		sc.ints = sc.ints[:ncols]
		sc.floats = sc.floats[:ncols]
		sc.bools = sc.bools[:ncols]
		sc.texts = sc.texts[:ncols]
		sc.uuids = sc.uuids[:ncols]
	}
	nb := (rows + 7) / 8
	needNull := ncols * nb
	if cap(sc.nullArena) < needNull {
		sc.nullArena = make([]byte, needNull)
	} else {
		sc.nullArena = sc.nullArena[:needNull]
		clear(sc.nullArena)
	}
	sc.nullStride = nb
	for i, c := range schema.cols {
		nulls := sc.nullArena[i*nb : (i+1)*nb : (i+1)*nb]
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if cap(sc.ints[i]) < rows {
				sc.ints[i] = make([]int64, rows)
			} else {
				sc.ints[i] = sc.ints[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColumnKind(c.kind), Nulls: nulls, Ints: sc.ints[i]}
		case TypedColFloat64:
			if cap(sc.floats[i]) < rows {
				sc.floats[i] = make([]float64, rows)
			} else {
				sc.floats[i] = sc.floats[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColFloat64, Nulls: nulls, Floats: sc.floats[i]}
		case TypedColBool:
			if cap(sc.bools[i]) < rows {
				sc.bools[i] = make([]bool, rows)
			} else {
				sc.bools[i] = sc.bools[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColBool, Nulls: nulls, Bools: sc.bools[i]}
		case TypedColText:
			if cap(sc.texts[i]) < rows {
				sc.texts[i] = make([][]byte, rows)
			} else {
				sc.texts[i] = sc.texts[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColText, Nulls: nulls, Texts: sc.texts[i]}
		case TypedColUUID:
			if cap(sc.uuids[i]) < rows {
				sc.uuids[i] = make([][16]byte, rows)
			} else {
				sc.uuids[i] = sc.uuids[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColUUID, Nulls: nulls, UUIDs: sc.uuids[i]}
		}
	}
}

// EncodeTypedTuplesToStripeInto transposes a batch of canonical VRT1 tuples
// directly into a CRC32C-verified, columnar-compressed storeio VRS1 stripe with
// zero JSON formatting or parsing and zero warm allocations.
func EncodeTypedTuplesToStripeInto(
	dst []byte,
	schema *TypedTupleSchema,
	tuples [][]byte,
	scratch *TypedTupleStripeScratch,
) ([]byte, error) {
	if schema == nil || schema.stripe == nil {
		return nil, ErrTypedTupleSchema
	}
	if scratch == nil {
		scratch = &TypedTupleStripeScratch{}
	}
	rows := len(tuples)
	scratch.ensure(schema, rows)
	for r, src := range tuples {
		if err := schema.validateHeader(src); err != nil {
			return nil, err
		}
		bitmap := src[typedTupleHeaderBytes:schema.fixedStart]
		fixed := src[schema.fixedStart:schema.varOffStart]
		varOff := src[schema.varOffStart:schema.varDataOff]
		varData := src[schema.varDataOff:]
		varLen := uint32(len(varData))
		var prev uint32
		for i := range schema.cols {
			c := schema.cols[i]
			isNull := (bitmap[i>>3] & (1 << (uint(i) & 7))) != 0
			if isNull {
				scIdx := i*scratch.nullStride + (r >> 3)
				scratch.nullArena[scIdx] |= 1 << (uint(r) & 7)
			}
			if c.kind == TypedColText {
				end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
				if end < prev || end > varLen {
					return nil, fmt.Errorf("%w: invalid text offset at row %d col %d", ErrTypedTupleCorrupt, r, i)
				}
				if isNull {
					if end != prev {
						return nil, fmt.Errorf("%w: non-empty NULL text at row %d col %d", ErrTypedTupleCorrupt, r, i)
					}
					scratch.texts[i][r] = nil
				} else {
					scratch.texts[i][r] = varData[prev:end]
				}
				prev = end
				continue
			}
			slot := fixed[c.offset : c.offset+c.size]
			if isNull {
				for _, b := range slot {
					if b != 0 {
						return nil, fmt.Errorf("%w: non-zero NULL fixed slot at row %d col %d", ErrTypedTupleCorrupt, r, i)
					}
				}
				continue
			}
			switch c.kind {
			case TypedColInt64, TypedColTimestamp:
				scratch.ints[i][r] = int64(binary.LittleEndian.Uint64(slot))
			case TypedColFloat64:
				scratch.floats[i][r] = math.Float64frombits(binary.LittleEndian.Uint64(slot))
			case TypedColBool:
				if slot[0] > 1 {
					return nil, fmt.Errorf("%w: invalid bool byte %d at row %d col %d", ErrTypedTupleCorrupt, slot[0], r, i)
				}
				scratch.bools[i][r] = slot[0] == 1
			case TypedColUUID:
				copy(scratch.uuids[i][r][:], slot)
			}
		}
		if prev != varLen {
			return nil, fmt.Errorf("%w: trailing payload bytes at row %d", ErrTypedTupleCorrupt, r)
		}
	}
	return storeio.EncodeCompactVRT1StripeInto(dst, schema.stripe, rows, scratch.inputs, &scratch.stripe)
}

// OpenTypedTupleStripe validates and opens a VRS1 stripe against schema.
func OpenTypedTupleStripe(src []byte, schema *TypedTupleSchema) (storeio.CompactVRT1Stripe, error) {
	if schema == nil || schema.stripe == nil {
		return storeio.CompactVRT1Stripe{}, ErrTypedTupleSchema
	}
	return storeio.OpenCompactVRT1Stripe(src, schema.stripe)
}

// appendVRT1ExactTerm builds a canonical exact secondary index key directly
// from a VRT1 binary tuple without parsing or formatting a full JSON document.
var (
	vrtNullJSON  = []byte("null")
	vrtTrueJSON  = []byte("true")
	vrtFalseJSON = []byte("false")
)

func appendVRT1ExactTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	schema *TypedTupleSchema,
	vrt []byte,
) ([]byte, bool, error) {
	return appendVRT1ExactTermWithMode(dst, components, exact, schema, vrt, false)
}

// appendVRT1ExactTermWithMode extracts an exact-index term directly from a
// validated VRT1 binary tuple without JSON round-tripping. When fullArity is
// true (UNIQUE constraint enforcement), any missing or NULL component exempts
// the row and returns present=false.
func appendVRT1ExactTermWithMode(
	dst []byte,
	_ []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	schema *TypedTupleSchema,
	vrt []byte,
	fullArity bool,
) ([]byte, bool, error) {
	if err := schema.validateHeader(vrt); err != nil {
		return dst, false, err
	}
	// Keep components local so scratch does not escape through the caller's slice.
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var scratch [512]byte
	used := 0
	n := 0
	bitmap := vrt[typedTupleHeaderBytes:schema.fixedStart]
	fixed := vrt[schema.fixedStart:schema.varOffStart]
	varOff := vrt[schema.varOffStart:schema.varDataOff]
	varData := vrt[schema.varDataOff:]
	varLen := uint32(len(varData))

	for i := 0; i < int(exact.N); i++ {
		path := exact.Paths[i].String()
		if len(path) < 2 || path[0] != '/' {
			if fullArity {
				return dst, false, nil
			}
			break
		}
		colName := path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '~') >= 0 {
			if fullArity {
				return dst, false, nil
			}
			break
		}
		colIdx := schema.ColumnIndex(colName)
		if colIdx < 0 {
			if fullArity {
				return dst, false, nil
			}
			break
		}
		c := schema.cols[colIdx]
		if (bitmap[colIdx>>3] & (1 << (uint(colIdx) & 7))) != 0 {
			if fullArity {
				return dst, false, nil
			}
			components[i] = storeio.IndexTermComponent{
				Kind:      storeio.IndexTermNull,
				Direction: storeio.IndexTermAscending,
				JSON:      vrtNullJSON,
			}
			n = i + 1
			continue
		}
		start := used
		var kind storeio.IndexTermKind
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			val := int64(binary.LittleEndian.Uint64(fixed[c.offset:]))
			out := strconv.AppendInt(scratch[start:start], val, 10)
			if len(out) > len(scratch)-start {
				out = strconv.AppendInt(nil, val, 10)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: out}
			} else {
				used += len(out)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: scratch[start:used]}
			}
			n = i + 1
			continue
		case TypedColFloat64:
			f := math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:]))
			if math.IsNaN(f) || math.IsInf(f, 0) {
				break
			}
			out := strconv.AppendFloat(scratch[start:start], f, 'g', -1, 64)
			if len(out) > len(scratch)-start {
				out = strconv.AppendFloat(nil, f, 'g', -1, 64)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: out}
			} else {
				used += len(out)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: scratch[start:used]}
			}
			n = i + 1
			continue
		case TypedColBool:
			b := fixed[c.offset]
			if b > 1 {
				return dst, false, fmt.Errorf("%w: invalid bool byte %d at col %d", ErrTypedTupleCorrupt, b, colIdx)
			}
			if b == 1 {
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermBool, Direction: storeio.IndexTermAscending, JSON: vrtTrueJSON}
			} else {
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermBool, Direction: storeio.IndexTermAscending, JSON: vrtFalseJSON}
			}
			n = i + 1
			continue
		case TypedColUUID:
			var hexBuf [38]byte
			slot := fixed[c.offset : c.offset+16]
			hexBuf[0] = '"'
			hex.Encode(hexBuf[1:9], slot[0:4])
			hexBuf[9] = '-'
			hex.Encode(hexBuf[10:14], slot[4:6])
			hexBuf[14] = '-'
			hex.Encode(hexBuf[15:19], slot[6:8])
			hexBuf[19] = '-'
			hex.Encode(hexBuf[20:24], slot[8:10])
			hexBuf[24] = '-'
			hex.Encode(hexBuf[25:37], slot[10:16])
			hexBuf[37] = '"'
			var js []byte
			if len(scratch)-start >= len(hexBuf) {
				copy(scratch[start:], hexBuf[:])
				used += len(hexBuf)
				js = scratch[start:used]
			} else {
				js = append([]byte(nil), hexBuf[:]...)
			}
			components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermString, Direction: storeio.IndexTermAscending, JSON: js}
			n = i + 1
			continue
		case TypedColText:
			varIdx := int(c.offset)
			var prev uint32
			if varIdx > 0 {
				prev = binary.LittleEndian.Uint32(varOff[(varIdx-1)*4:])
			}
			end := binary.LittleEndian.Uint32(varOff[varIdx*4:])
			if end < prev || end > varLen {
				return dst, false, fmt.Errorf("%w: invalid text offset at col %d", ErrTypedTupleCorrupt, colIdx)
			}
			raw := varData[prev:end]
			kind = storeio.IndexTermString
			out := appendJSONQuotedBytes(scratch[start:start], raw)
			if len(out) <= len(scratch)-start {
				used += len(out)
				components[i] = storeio.IndexTermComponent{Kind: kind, Direction: storeio.IndexTermAscending, JSON: scratch[start:used]}
			} else {
				out = appendJSONQuotedBytes(nil, raw)
				components[i] = storeio.IndexTermComponent{Kind: kind, Direction: storeio.IndexTermAscending, JSON: out}
			}
			n = i + 1
			continue
		default:
			return dst, false, ErrTypedTupleType
		}
	}
	if n == 0 || (fullArity && n != int(exact.N)) {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:n])
	if !ok {
		return dst, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	return key, true, nil
}
