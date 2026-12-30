package pgwire

import (
	"errors"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibeexpr/pginput"
)

// parseFloatSendCancelable recognizes:
//
//	SELECT [pg_catalog.]float4send('<lit>'[::[pg_catalog.](float4|real)]) [AS alias]
//	SELECT [pg_catalog.]float8send('<lit>'[::[pg_catalog.](float8|float|double precision)]) [AS alias]
//
// returning PostgreSQL's IEEE-754 big-endian bytea hex representation.
func parseFloatSendCancelable(src string, check func() error) (fixedResult, bool, error) {
	s := newScanner(src, check)
	if !eqUpperASCII(s.word(), "SELECT") {
		return fixedResult{}, false, nil
	}
	fn := s.word()
	if eqUpperASCII(fn, "PG_CATALOG") && s.symbol('.') {
		fn = s.word()
	}
	var bits int
	var typName, colName string
	switch {
	case eqUpperASCII(fn, "FLOAT4SEND"):
		bits, typName, colName = 32, "real", "float4send"
	case eqUpperASCII(fn, "FLOAT8SEND"):
		bits, typName, colName = 64, "double precision", "float8send"
	default:
		return fixedResult{}, false, nil
	}
	if !s.symbol('(') {
		return fixedResult{}, false, nil
	}
	s.skip()
	litPos := s.pos
	lit, ok := s.quoted()
	if !ok {
		return fixedResult{}, false, nil
	}
	s.skip()
	if s.pos < len(s.src) && s.src[s.pos] == ':' {
		cast, ok := parseTypeCast(&s)
		if !ok || (bits == 32 && !eqUpperASCII(cast, "FLOAT4") && !eqUpperASCII(cast, "REAL")) ||
			(bits == 64 && !eqUpperASCII(cast, "FLOAT8") && !eqUpperASCII(cast, "FLOAT") && !eqUpperASCII(cast, "DOUBLE PRECISION")) {
			return fixedResult{}, false, nil
		}
	}
	if !s.symbol(')') {
		return fixedResult{}, false, nil
	}
	if !s.atEnd() {
		alias, hasAlias := s.parseAlias()
		if !hasAlias || !s.atEnd() {
			return fixedResult{}, false, nil
		}
		colName = alias
	}
	if s.cancelErr != nil {
		return fixedResult{}, false, s.cancelErr
	}
	pos := charPosition(src, litPos)
	if valid, err := pginput.Float(lit, bits, nil); err != nil || !valid {
		e := newError(sqlstateInvalidTextRepresentation, `invalid input syntax for type `+typName+`: "`+lit+`"`)
		if err == nil && query.FloatTextOutOfRange(lit, bits) {
			e = newError(sqlstateNumericValueOutOfRange, `"`+lit+`" is out of range for type `+typName)
		}
		e.position = pos
		return fixedResult{}, false, e
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(lit), bits)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		e := newError(sqlstateInvalidTextRepresentation, `invalid input syntax for type `+typName+`: "`+lit+`"`)
		e.position = pos
		return fixedResult{}, false, e
	}
	var buf [18]byte
	return fixedResult{
		cols: []column{{name: colName, typ: typeBytea}},
		rows: singleRowFixed([]string{string(query.AppendFloatSendHex(buf[:0], f, bits))}, []uint64{1}),
		tag:  "SELECT 1",
	}, true, nil
}
