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
