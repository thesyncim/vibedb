package query

import (
	"errors"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/numspell"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// NullCell constructs a SQL NULL for materialized native results. Cell's zero
// value is invalid, not NULL; adapters must preserve this distinction.
func NullCell() Cell { return nullCell() }

// AppendInt64Cell writes the decimal representation once. The result cell
// borrows the appended span and keeps the original integer for typed reads.
func AppendInt64Cell(dst []byte, n int64) ([]byte, Cell) {
	start := len(dst)
	dst = strconv.AppendInt(dst, n, 10)
	return dst, Cell{kind: TypeNumber, flag: cellInteger, word: uint64(n), raw: dst[start:len(dst):len(dst)]}
}

// AppendTextCell appends the stored JSON representation of decoded UTF-8.
// The cell borrows both the input text and the appended bytes. Keep them
// immutable for the lifetime of the result, including cursor snapshots.
func AppendTextCell(dst []byte, text string) ([]byte, Cell, error) {
	if !utf8.ValidString(text) {
		return dst, Cell{}, errors.New("query: invalid UTF-8 text cell")
	}
	start := len(dst)
	dst = vibejson.AppendStringHTML(dst, text)
	return dst, Cell{kind: TypeString, text: text, raw: dst[start:len(dst):len(dst)]}, nil
}

// ParseJSONCell validates one native wire value and borrows its exact JSON.
// Escaped strings own their decoded spelling. The caller retains raw until
// every result/cursor referencing the cell has been released.
func ParseJSONCell(raw []byte) (Cell, error) {
	var decoded []byte
	return ParseJSONCellInto(raw, &decoded)
}

// ParseJSONCellInto appends decoded strings to scratch. Both raw and any
// appended bytes must remain immutable until the cell is released.
func ParseJSONCellInto(raw []byte, scratch *[]byte) (Cell, error) {
	if n := len(raw); n != 0 {
		switch b0 := raw[0]; {
		case b0 == '"':
			if n >= 2 && raw[n-1] == '"' {
				inner := raw[1 : n-1]
				simple := true
				for _, b := range inner {
					if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
						simple = false
						break
					}
				}
				if simple {
					return Cell{kind: TypeString, flag: cellCanonical, text: byteview.String(inner), raw: raw}, nil
				}
			}
		case b0 == '-' || (b0 >= '0' && b0 <= '9'):
			if v, ok := parseSimpleCanonicalJSONInt64(raw); ok {
				return Cell{kind: TypeNumber, flag: cellInteger | cellCanonical, word: uint64(v), raw: raw}, nil
			}
			// A float spelled exactly as strconv prints it: parsed without
			// ParseFloat and marked canonical. classifyRawInto builds the
			// same cell for it, minus the flag.
			f, st := numspell.ParseCanonical(raw)
			if st == numspell.Canonical {
				return Cell{kind: TypeNumber, flag: cellCanonical, word: math.Float64bits(f), raw: raw}, nil
			}
			if !vibejson.Valid(raw) {
				return Cell{}, errors.New("query: invalid JSON cell")
			}
			s := classifyRawInto(vibejson.RawValue{Src: raw}, scratch)
			if s.kind == kindNumber && !s.isInt {
				// st judged raw itself; reuse it only when the scalar kept
				// exactly those bytes.
				return floatScalarCell(s, st, len(s.num) == len(raw)), nil
			}
			return cellFromScalar(s), nil
		case b0 == 't' && n == 4 && string(raw) == "true":
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, nil
		case b0 == 'f' && n == 5 && string(raw) == "false":
			return Cell{kind: TypeBool, raw: falseBytes}, nil
		case b0 == 'n' && n == 4 && string(raw) == "null":
			return Cell{kind: TypeNull, raw: nullBytes}, nil
		}
	}
	if !vibejson.Valid(raw) {
		return Cell{}, errors.New("query: invalid JSON cell")
	}
	return cellFromScalar(classifyRawInto(vibejson.RawValue{Src: raw}, scratch)), nil
}

func parseSimpleCanonicalJSONInt64(src []byte) (int64, bool) {
	if len(src) == 0 || len(src) > 20 {
		return 0, false
	}
	at := 0
	negative := src[0] == '-'
	if negative {
		at++
	}
	if at == len(src) || src[at] < '0' || src[at] > '9' {
		return 0, false
	}
	if src[at] == '0' && (at+1 != len(src) || negative) {
		return 0, false
	}
	limit := uint64(1<<63 - 1)
	if negative {
		limit++
	}
	var value uint64
	for ; at < len(src); at++ {
		c := src[at]
		if c < '0' || c > '9' {
			return 0, false
		}
		digit := uint64(c - '0')
		if value > (limit-digit)/10 {
			return 0, false
		}
		value = value*10 + digit
	}
	if negative {
		if value == uint64(1)<<63 {
			return -1 << 63, true
		}
		return -int64(value), true
	}
	return int64(value), true
}

// NewResultCursor borrows a complete materialized result. No SQL clauses are
// reapplied: distributed merge has already evaluated order, offset and limit.
func NewResultCursor(result *Result) (Cursor, error) {
	if result == nil || result.RowCount < 0 {
		return Cursor{}, errors.New("query: invalid materialized result")
	}
	for _, column := range result.Columns {
		if len(column.Cells) != result.RowCount {
			return Cursor{}, errors.New("query: materialized row arity mismatch")
		}
	}
	// Distributed merge has already applied every relational clause. A nil
	// statement marks this simpler cursor shape and avoids allocating a
	// one-field Statement for every wire response.
	return Cursor{res: result, cur: -1, left: -1}, nil
}
