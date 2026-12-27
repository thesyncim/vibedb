package pgdump

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/textscan"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type copyValKind uint8

const (
	copyValNull copyValKind = iota
	copyValInt
	copyValFloat
	copyValBool
	copyValBytes
	copyValRawJSON
)

type stagedCopyVal struct {
	kind  copyValKind
	b     bool
	i64   int64
	f64   float64
	start int
	end   int
}

func stageCopyRow(
	staged []stagedCopyVal,
	arena []byte,
	fields []CopyField,
	cols []string,
	colInfos []sqldriver.ColumnInfo,
	lineNum int64,
) ([]stagedCopyVal, []byte, error) {
	for i := range cols {
		f := fields[i]
		if f.IsNull {
			staged = append(staged, stagedCopyVal{kind: copyValNull})
			continue
		}
		var sv stagedCopyVal
		var err error
		arena, sv, err = stageCopyField(arena, f.Data, colInfos[i])
		if err != nil {
			return staged, arena, fmt.Errorf("line %d column %q: %w", lineNum, cols[i], err)
		}
		staged = append(staged, sv)
	}
	return staged, arena, nil
}

func stageCopyField(arena, raw []byte, col sqldriver.ColumnInfo) ([]byte, stagedCopyVal, error) {
	t := col.Types &^ sqlast.TypeNull
	switch t {
	case sqlast.TypeInteger:
		v, err := strconv.ParseInt(byteview.String(raw), 10, 64)
		if err != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid integer %q: %w", raw, err)
		}
		return arena, stagedCopyVal{kind: copyValInt, i64: v}, nil

	case sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber:
		s := byteview.String(raw)
		if isPlainIntBytes(raw) {
			if v, err := strconv.ParseInt(s, 10, 64); err == nil {
				return arena, stagedCopyVal{kind: copyValInt, i64: v}, nil
			}
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid numeric %q", raw)
		}
		return arena, stagedCopyVal{kind: copyValFloat, f64: v}, nil

	case sqlast.TypeBool:
		b, ok := parseCopyBool(raw)
		if !ok {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid boolean %q", raw)
		}
		return arena, stagedCopyVal{kind: copyValBool, b: b}, nil

	case sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		start := len(arena)
		if len(trimmed) >= 2 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
			var err error
			arena, err = AppendPGArrayToJSON(arena, trimmed)
			if err != nil {
				return arena[:start], stagedCopyVal{}, err
			}
			return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil
		}
		if len(trimmed) == 0 || trimmed[0] != '[' || vibejson.Validate(trimmed) != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid array value %q", truncateSnippet(string(raw), 64))
		}
		arena = append(arena, trimmed...)
		return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil

	case sqlast.TypeObject:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		if len(trimmed) == 0 || trimmed[0] != '{' || vibejson.Validate(trimmed) != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid json object")
		}
		start := len(arena)
		arena = append(arena, trimmed...)
		return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil

	case sqlast.TypeObject | sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') || vibejson.Validate(trimmed) != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid json value")
		}
		start := len(arena)
		arena = append(arena, trimmed...)
		return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil

	case sqlast.TypeAny &^ sqlast.TypeNull:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && vibejson.Valid(trimmed) {
			start := len(arena)
			arena = append(arena, trimmed...)
			return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil
		}
		start := len(arena)
		arena = append(arena, raw...)
		return arena, stagedCopyVal{kind: copyValBytes, start: start, end: len(arena)}, nil

	default:
		start := len(arena)
		arena = append(arena, raw...)
		return arena, stagedCopyVal{kind: copyValBytes, start: start, end: len(arena)}, nil
	}
}

func materializeStagedArgs(dst []any, staged []stagedCopyVal, arena []byte) []any {
	for i := range staged {
		sv := staged[i]
		switch sv.kind {
		case copyValNull:
			dst = append(dst, nil)
		case copyValInt:
			dst = append(dst, sv.i64)
		case copyValFloat:
			dst = append(dst, sv.f64)
		case copyValBool:
			dst = append(dst, sv.b)
		case copyValRawJSON:
			dst = append(dst, vibejson.RawValue{Src: arena[sv.start:sv.end]})
		case copyValBytes:
			dst = append(dst, arena[sv.start:sv.end])
		}
	}
	return dst
}

func isPlainIntBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '-' || b[0] == '+' {
		if len(b) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(b); i++ {
		if !textscan.IsDigit(b[i]) {
			return false
		}
	}
	return true
}

func parseCopyBool(b []byte) (bool, bool) {
	switch len(b) {
	case 1:
		switch b[0] | 0x20 {
		case 't', 'y':
			return true, true
		case 'f', 'n':
			return false, true
		}
		if b[0] == '1' {
			return true, true
		}
		if b[0] == '0' {
			return false, true
		}
	case 2:
		if strings.EqualFold(byteview.String(b), "on") {
			return true, true
		}
	case 3:
		if strings.EqualFold(byteview.String(b), "yes") {
			return true, true
		}
		if strings.EqualFold(byteview.String(b), "off") {
			return false, true
		}
	case 4:
		if strings.EqualFold(byteview.String(b), "true") {
			return true, true
		}
	case 5:
		if strings.EqualFold(byteview.String(b), "false") {
			return false, true
		}
	}
	return false, false
}
