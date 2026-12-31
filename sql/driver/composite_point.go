package driver

import (
	"encoding/binary"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

type pkColKind uint8

const (
	pkKindUnknown pkColKind = iota
	pkKindInt64
	pkKindInt4
	pkKindInt2
	pkKindText
	pkKindUUID
	pkKindBool
)

// hexLowerLUT marks lowercase ASCII hex digits [0-9a-f] for branchless fast validation.
var hexLowerLUT = [256]bool{
	'0': true, '1': true, '2': true, '3': true, '4': true,
	'5': true, '6': true, '7': true, '8': true, '9': true,
	'a': true, 'b': true, 'c': true, 'd': true, 'e': true, 'f': true,
}

const hexDigitsLower = "0123456789abcdef"

// isCanonicalLowerUUID reports whether raw is already a 36-byte canonical
// lowercase hyphenated UUID (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx).
func isCanonicalLowerUUID(raw []byte) bool {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return false
	}
	return hexLowerLUT[raw[0]] && hexLowerLUT[raw[1]] && hexLowerLUT[raw[2]] && hexLowerLUT[raw[3]] &&
		hexLowerLUT[raw[4]] && hexLowerLUT[raw[5]] && hexLowerLUT[raw[6]] && hexLowerLUT[raw[7]] &&
		hexLowerLUT[raw[9]] && hexLowerLUT[raw[10]] && hexLowerLUT[raw[11]] && hexLowerLUT[raw[12]] &&
		hexLowerLUT[raw[14]] && hexLowerLUT[raw[15]] && hexLowerLUT[raw[16]] && hexLowerLUT[raw[17]] &&
		hexLowerLUT[raw[19]] && hexLowerLUT[raw[20]] && hexLowerLUT[raw[21]] && hexLowerLUT[raw[22]] &&
		hexLowerLUT[raw[24]] && hexLowerLUT[raw[25]] && hexLowerLUT[raw[26]] && hexLowerLUT[raw[27]] &&
		hexLowerLUT[raw[28]] && hexLowerLUT[raw[29]] && hexLowerLUT[raw[30]] && hexLowerLUT[raw[31]] &&
		hexLowerLUT[raw[32]] && hexLowerLUT[raw[33]] && hexLowerLUT[raw[34]] && hexLowerLUT[raw[35]]
}

func formatUUIDLowerHyphenated(dst *[36]byte, raw []byte) {
	dst[0] = hexDigitsLower[raw[0]>>4]
	dst[1] = hexDigitsLower[raw[0]&0x0f]
	dst[2] = hexDigitsLower[raw[1]>>4]
	dst[3] = hexDigitsLower[raw[1]&0x0f]
	dst[4] = hexDigitsLower[raw[2]>>4]
	dst[5] = hexDigitsLower[raw[2]&0x0f]
	dst[6] = hexDigitsLower[raw[3]>>4]
	dst[7] = hexDigitsLower[raw[3]&0x0f]
	dst[8] = '-'
	dst[9] = hexDigitsLower[raw[4]>>4]
	dst[10] = hexDigitsLower[raw[4]&0x0f]
	dst[11] = hexDigitsLower[raw[5]>>4]
	dst[12] = hexDigitsLower[raw[5]&0x0f]
	dst[13] = '-'
	dst[14] = hexDigitsLower[raw[6]>>4]
	dst[15] = hexDigitsLower[raw[6]&0x0f]
	dst[16] = hexDigitsLower[raw[7]>>4]
	dst[17] = hexDigitsLower[raw[7]&0x0f]
	dst[18] = '-'
	dst[19] = hexDigitsLower[raw[8]>>4]
	dst[20] = hexDigitsLower[raw[8]&0x0f]
	dst[21] = hexDigitsLower[raw[9]>>4]
	dst[22] = hexDigitsLower[raw[9]&0x0f]
	dst[23] = '-'
	dst[24] = hexDigitsLower[raw[10]>>4]
	dst[25] = hexDigitsLower[raw[10]&0x0f]
	dst[26] = hexDigitsLower[raw[11]>>4]
	dst[27] = hexDigitsLower[raw[11]&0x0f]
	dst[28] = hexDigitsLower[raw[12]>>4]
	dst[29] = hexDigitsLower[raw[12]&0x0f]
	dst[30] = hexDigitsLower[raw[13]>>4]
	dst[31] = hexDigitsLower[raw[13]&0x0f]
	dst[32] = hexDigitsLower[raw[14]>>4]
	dst[33] = hexDigitsLower[raw[14]&0x0f]
	dst[34] = hexDigitsLower[raw[15]>>4]
	dst[35] = hexDigitsLower[raw[15]&0x0f]
}

// appendCanonicalUUIDTextOrderedKey validates/canonicalizes a text UUID and
// appends its orderedkey encoding with 0 heap allocations.
func appendCanonicalUUIDTextOrderedKey(dst, raw []byte, maxKeyBytes int) ([]byte, bool) {
	if maxKeyBytes < 38 {
		return dst, false
	}
	if isCanonicalLowerUUID(raw) {
		out, ok := orderedkey.AppendString(dst, raw, orderedkey.Ascending)
		return out, ok && len(out)-len(dst) <= maxKeyBytes
	}
	var u [16]byte
	if !pginput.UUID(byteview.String(raw), &u) {
		return dst, false
	}
	var canon [36]byte
	formatUUIDLowerHyphenated(&canon, u[:])
	out, ok := orderedkey.AppendString(dst, canon[:], orderedkey.Ascending)
	return out, ok && len(out)-len(dst) <= maxKeyBytes
}

// appendCanonicalUUIDBinOrderedKey encodes a 16-byte binary PGWire UUID into
// its canonical lowercase hyphenated orderedkey bytes with 0 heap allocations.
func appendCanonicalUUIDBinOrderedKey(dst, raw []byte, maxKeyBytes int) ([]byte, bool) {
	if len(raw) != 16 || maxKeyBytes < 38 {
		return dst, false
	}
	var canon [36]byte
	formatUUIDLowerHyphenated(&canon, raw)
	out, ok := orderedkey.AppendString(dst, canon[:], orderedkey.Ascending)
	return out, ok && len(out)-len(dst) <= maxKeyBytes
}

type compositePKColSpec struct {
	name       string
	kind       pkColKind
	paramIdx   int // positional ordinal (0..s.params-1), or -1 for literal
	inputIdx   int // $n input index (0..s.NumInput()-1), or -1 for literal
	literalKey []byte
}

type compositePKPlan struct {
	arity          int
	cols           [compositePKMaxCols]compositePKColSpec
	exactCanonical bool
	maxKeyBytes    int
}

func resolvePKColKind(t *table, ptr string, colName string) pkColKind {
	// Check declared typed columns first (distinguishes UUID, INT2, INT4, INT8, TEXT, BOOL).
	if t.meta != nil {
		for _, tc := range t.meta.typedColumns() {
			if tc.key == colName {
				switch tc.kind {
				case typedInt8:
					return pkKindInt64
				case typedInt4:
					return pkKindInt4
				case typedInt2:
					return pkKindInt2
				case typedUUID:
					return pkKindUUID
				case typedText, typedVarchar:
					return pkKindText
				case typedBPChar, typedName:
					return pkKindUnknown
				case typedBool:
					return pkKindBool
				default:
					return pkKindUnknown
				}
			}
		}
		if t.meta.Schema != nil {
			for i := range t.meta.Schema.Fields {
				f := &t.meta.Schema.Fields[i]
				if f.Path == ptr {
					switch store.SchemaType(f.Types) &^ store.SchemaNull {
					case store.SchemaInteger:
						return pkKindInt64
					case store.SchemaString:
						return pkKindText
					case store.SchemaBool:
						return pkKindBool
					default:
						return pkKindUnknown
					}
				}
			}
		}
	}
	if t.columnarSchema != nil {
		if idx := t.columnarSchema.IndexOf(colName); idx >= 0 && idx < len(t.columnarSchema.Types) {
			switch t.columnarSchema.Types[idx] {
			case columnbatch.TypeInt64:
				return pkKindInt64
			case columnbatch.TypeBytes:
				return pkKindText
			case columnbatch.TypeBool:
				return pkKindBool
			default:
				return pkKindUnknown
			}
		}
	}
	return pkKindUnknown
}

func bindCompositePKPlan(s *stmt, t *table, where *sqlast.Expr) (compositePKPlan, bool) {
	if s == nil || t == nil || t.meta == nil || where == nil || t.meta.Schema == nil {
		return compositePKPlan{}, false
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return compositePKPlan{}, false
	}
	var (
		pkPtrs []string
		ops    [compositePKMaxCols]sqlast.Operand
		arity  int
	)
	if len(t.meta.PrimaryKeys) > 1 {
		var ok bool
		ops, arity, ok = matchCompositePKPointPredicate(where, t.meta.PrimaryKeys)
		if !ok {
			return compositePKPlan{}, false
		}
		pkPtrs = t.meta.PrimaryKeys
	} else {
		pkPtr := t.rowKeyPath()
		if pkPtr == "" || where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq ||
			where.Negated || where.Subquery != nil || where.RightPath != nil ||
			where.Path == nil || where.Agg != sqlast.AggNone {
			return compositePKPlan{}, false
		}
		var pbuf [128]byte
		if byteview.String(where.Path.AppendPointer(pbuf[:0])) != pkPtr {
			return compositePKPlan{}, false
		}
		pkPtrs = []string{pkPtr}
		ops[0] = where.Value
		arity = 1
	}

	plan := compositePKPlan{
		arity:          arity,
		exactCanonical: true,
		maxKeyBytes:    limits.MaxKeyBytes,
	}
	for i := range arity {
		ptr := pkPtrs[i]
		if !strings.HasPrefix(ptr, "/") || strings.ContainsAny(ptr[1:], "/~") {
			return compositePKPlan{}, false
		}
		name := ptr[1:]
		kind := resolvePKColKind(t, ptr, name)
		if kind == pkKindUnknown {
			return compositePKPlan{}, false
		}
		spec := compositePKColSpec{
			name:     name,
			kind:     kind,
			paramIdx: -1,
			inputIdx: -1,
		}
		op := ops[i]
		switch op.Kind {
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= s.params {
				return compositePKPlan{}, false
			}
			inIdx, ok := resolveDirectParamIdx(s, op.Ordinal)
			if !ok {
				return compositePKPlan{}, false
			}
			spec.paramIdx = op.Ordinal
			spec.inputIdx = inIdx
		case sqlast.OperandNumber:
			if kind != pkKindInt64 && kind != pkKindInt4 && kind != pkKindInt2 {
				return compositePKPlan{}, false
			}
			v, perr := strconv.ParseInt(op.Text, 10, 64)
			if perr != nil || !pkIntBoundsOK(kind, v) {
				return compositePKPlan{}, false
			}
			var buf [16]byte
			out := orderedkey.AppendInt64Ascending(buf[:0], v)
			spec.literalKey = append([]byte(nil), out...)
		case sqlast.OperandString:
			var buf [256]byte
			var out []byte
			var ok bool
			switch kind {
			case pkKindUUID:
				out, ok = appendCanonicalUUIDTextOrderedKey(buf[:0], byteview.Bytes(op.Text), limits.MaxKeyBytes)
			case pkKindText:
				if len(op.Text)+2 <= limits.MaxKeyBytes {
					out, ok = orderedkey.AppendString(buf[:0], byteview.Bytes(op.Text), orderedkey.Ascending)
				}
			default:
				return compositePKPlan{}, false
			}
			if !ok {
				return compositePKPlan{}, false
			}
			spec.literalKey = append([]byte(nil), out...)
		case sqlast.OperandBool:
			if kind != pkKindBool {
				return compositePKPlan{}, false
			}
			var buf [4]byte
			out, ok := orderedkey.AppendBool(buf[:0], op.Bool, orderedkey.Ascending)
			if !ok {
				return compositePKPlan{}, false
			}
			spec.literalKey = append([]byte(nil), out...)
		default:
			return compositePKPlan{}, false
		}
		plan.cols[i] = spec
	}
	return plan, true
}

func pkIntBoundsOK(kind pkColKind, v int64) bool {
	switch kind {
	case pkKindInt64:
		return true
	case pkKindInt4:
		return v == int64(int32(v))
	case pkKindInt2:
		return v == int64(int16(v))
	default:
		return false
	}
}

func appendCompositePKGoArg(dst []byte, kind pkColKind, arg any, rem int) ([]byte, bool, bool) {
	if arg == nil {
		return dst, true, true
	}
	switch kind {
	case pkKindInt64, pkKindInt4, pkKindInt2:
		var v int64
		switch x := arg.(type) {
		case int64:
			v = x
		case *int64:
			if x == nil {
				return dst, true, true
			}
			v = *x
		default:
			return dst, false, false
		}
		if !pkIntBoundsOK(kind, v) {
			return dst, false, false
		}
		out := orderedkey.AppendInt64Ascending(dst, v)
		if len(out)-len(dst) > rem {
			return dst, false, false
		}
		return out, false, true
	case pkKindUUID:
		var raw []byte
		switch x := arg.(type) {
		case string:
			raw = byteview.Bytes(x)
		case *string:
			if x == nil {
				return dst, true, true
			}
			raw = byteview.Bytes(*x)
		case []byte:
			raw = x
		default:
			return dst, false, false
		}
		out, ok := appendCanonicalUUIDTextOrderedKey(dst, raw, rem)
		return out, false, ok
	case pkKindText:
		var raw []byte
		switch x := arg.(type) {
		case string:
			raw = byteview.Bytes(x)
		case *string:
			if x == nil {
				return dst, true, true
			}
			raw = byteview.Bytes(*x)
		case []byte:
			raw = x
		default:
			return dst, false, false
		}
		if len(raw)+2 > rem {
			return dst, false, false
		}
		out, ok := orderedkey.AppendString(dst, raw, orderedkey.Ascending)
		return out, false, ok && len(out)-len(dst) <= rem
	case pkKindBool:
		var b bool
		switch x := arg.(type) {
		case bool:
			b = x
		case *bool:
			if x == nil {
				return dst, true, true
			}
			b = *x
		default:
			return dst, false, false
		}
		if rem < 1 {
			return dst, false, false
		}
		out, ok := orderedkey.AppendBool(dst, b, orderedkey.Ascending)
		return out, false, ok
	default:
		return dst, false, false
	}
}

func appendCompositePKWireParam(dst []byte, kind pkColKind, p DirectWireParam, rem int) ([]byte, bool, bool) {
	if p.IsNull {
		return dst, true, true
	}
	raw := p.Raw
	switch kind {
	case pkKindInt64, pkKindInt4, pkKindInt2:
		var v int64
		if p.Format == 1 {
			switch p.OID {
			case pgDirectOIDInt8, 0:
				if len(raw) != 8 {
					return dst, false, false
				}
				v = int64(binary.BigEndian.Uint64(raw))
			case pgDirectOIDInt4:
				if len(raw) != 4 {
					return dst, false, false
				}
				v = int64(int32(binary.BigEndian.Uint32(raw)))
			case pgDirectOIDInt2:
				if len(raw) != 2 {
					return dst, false, false
				}
				v = int64(int16(binary.BigEndian.Uint16(raw)))
			default:
				return dst, false, false
			}
		} else {
			if p.OID != 0 && p.OID != pgDirectOIDInt8 && p.OID != pgDirectOIDInt4 && p.OID != pgDirectOIDInt2 &&
				p.OID != pgDirectOIDText && p.OID != pgDirectOIDVarchar {
				return dst, false, false
			}
			var err error
			v, err = strconv.ParseInt(byteview.String(raw), 10, 64)
			if err != nil {
				return dst, false, false
			}
			if (p.OID == pgDirectOIDInt2 && (v < math.MinInt16 || v > math.MaxInt16)) ||
				(p.OID == pgDirectOIDInt4 && (v < math.MinInt32 || v > math.MaxInt32)) {
				return dst, false, false
			}
		}
		if !pkIntBoundsOK(kind, v) {
			return dst, false, false
		}
		out := orderedkey.AppendInt64Ascending(dst, v)
		if len(out)-len(dst) > rem {
			return dst, false, false
		}
		return out, false, true
	case pkKindUUID:
		if p.Format == 1 {
			if p.OID != 0 && p.OID != pgDirectOIDUUID {
				return dst, false, false
			}
			out, ok := appendCanonicalUUIDBinOrderedKey(dst, raw, rem)
			return out, false, ok
		}
		if p.OID != 0 && p.OID != pgDirectOIDUUID && p.OID != pgDirectOIDText && p.OID != pgDirectOIDVarchar {
			return dst, false, false
		}
		out, ok := appendCanonicalUUIDTextOrderedKey(dst, raw, rem)
		return out, false, ok
	case pkKindText:
		if p.Format == 1 && p.OID != pgDirectOIDText && p.OID != pgDirectOIDVarchar &&
			p.OID != pgDirectOIDBPChar && p.OID != pgDirectOIDName && p.OID != 0 {
			return dst, false, false
		}
		if p.OID != 0 && p.OID != pgDirectOIDText && p.OID != pgDirectOIDVarchar &&
			p.OID != pgDirectOIDBPChar && p.OID != pgDirectOIDName {
			return dst, false, false
		}
		if len(raw)+2 > rem {
			return dst, false, false
		}
		out, ok := orderedkey.AppendString(dst, raw, orderedkey.Ascending)
		return out, false, ok && len(out)-len(dst) <= rem
	case pkKindBool:
		var b bool
		if p.Format == 1 {
			if len(raw) != 1 || (raw[0] != 0 && raw[0] != 1) {
				return dst, false, false
			}
			b = raw[0] == 1
		} else {
			if len(raw) == 1 {
				switch raw[0] {
				case 't', 'T', '1':
					b = true
				case 'f', 'F', '0':
					b = false
				default:
					return dst, false, false
				}
			} else if byteview.String(raw) == "true" {
				b = true
			} else if byteview.String(raw) == "false" {
				b = false
			} else {
				return dst, false, false
			}
		}
		if rem < 1 {
			return dst, false, false
		}
		out, ok := orderedkey.AppendBool(dst, b, orderedkey.Ascending)
		return out, false, ok
	default:
		return dst, false, false
	}
}

// encodeFromArgs validates ALL components first before short-circuiting NULL so
// an invalid component alongside NULL still triggers the exact SQL error.
func (p *compositePKPlan) encodeFromArgs(dst []byte, args []any, useInputIdx bool) (key []byte, isNull bool, ok bool) {
	out := dst[:0]
	for i := range p.arity {
		spec := &p.cols[i]
		rem := p.maxKeyBytes - len(out)
		if rem <= 0 {
			return dst[:0], false, false
		}
		if len(spec.literalKey) != 0 {
			if len(spec.literalKey) > rem {
				return dst[:0], false, false
			}
			out = append(out, spec.literalKey...)
			continue
		}
		idx := spec.paramIdx
		if useInputIdx {
			idx = spec.inputIdx
		}
		if idx < 0 || idx >= len(args) {
			return dst[:0], false, false
		}
		var colNull, colOK bool
		if isNull {
			var scratch [256]byte
			_, colNull, colOK = appendCompositePKGoArg(scratch[:0], spec.kind, args[idx], rem)
			if !colOK {
				return dst[:0], false, false
			}
			_ = colNull
			continue
		}
		out, colNull, colOK = appendCompositePKGoArg(out, spec.kind, args[idx], rem)
		if !colOK {
			return dst[:0], false, false
		}
		if colNull {
			isNull = true
		}
	}
	if isNull {
		return dst[:0], true, true
	}
	return out, false, true
}

// encodeFromWireParams validates ALL components first directly from zero-copy
// PGWire Bind spans with 0 heap allocations.
func (p *compositePKPlan) encodeFromWireParams(
	dst []byte,
	params *[DirectWireMaxParams]DirectWireParam,
	paramCount int,
) (key []byte, isNull bool, ok bool) {
	out := dst[:0]
	for i := range p.arity {
		spec := &p.cols[i]
		rem := p.maxKeyBytes - len(out)
		if rem <= 0 {
			return dst[:0], false, false
		}
		if len(spec.literalKey) != 0 {
			if len(spec.literalKey) > rem {
				return dst[:0], false, false
			}
			out = append(out, spec.literalKey...)
			continue
		}
		idx := spec.paramIdx
		if idx < 0 || idx >= paramCount {
			return dst[:0], false, false
		}
		var colNull, colOK bool
		if isNull {
			var scratch [256]byte
			_, colNull, colOK = appendCompositePKWireParam(scratch[:0], spec.kind, params[idx], rem)
			if !colOK {
				return dst[:0], false, false
			}
			_ = colNull
			continue
		}
		out, colNull, colOK = appendCompositePKWireParam(out, spec.kind, params[idx], rem)
		if !colOK {
			return dst[:0], false, false
		}
		if colNull {
			isNull = true
		}
	}
	if isNull {
		return dst[:0], true, true
	}
	return out, false, true
}
