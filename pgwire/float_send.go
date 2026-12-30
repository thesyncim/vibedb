package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"strconv"
	"strings"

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
		if !ok || !validFloatSendCast(bits, cast) {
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
	out, err := encodeFloatSend(lit, bits, typName, charPosition(src, litPos))
	if err != nil {
		return fixedResult{}, false, err
	}
	return fixedResult{
		cols: []column{{name: colName, typ: typeBytea}},
		rows: singleRowFixed([]string{out}, []uint64{1}),
		tag:  "SELECT 1",
	}, true, nil
}

func validFloatSendCast(bits int, cast string) bool {
	if bits == 32 {
		return eqUpperASCII(cast, "FLOAT4") || eqUpperASCII(cast, "REAL")
	}
	return eqUpperASCII(cast, "FLOAT8") || eqUpperASCII(cast, "FLOAT") || eqUpperASCII(cast, "DOUBLE PRECISION")
}

func encodeFloatSend(lit string, bits int, typName string, pos int) (string, error) {
	fail := func(code, msg string) (string, error) {
		e := newError(code, msg)
		e.position = pos
		return "", e
	}
	if valid, err := pginput.Float(lit, bits, nil); err != nil || !valid {
		if err == nil && floatTextOutOfRange(lit, bits) {
			return fail(sqlstateNumericValueOutOfRange, `"`+lit+`" is out of range for type `+typName)
		}
		return fail(sqlstateInvalidTextRepresentation, `invalid input syntax for type `+typName+`: "`+lit+`"`)
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(lit), bits)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return fail(sqlstateInvalidTextRepresentation, `invalid input syntax for type `+typName+`: "`+lit+`"`)
	}
	if bits == 32 {
		var buf [4]byte
		u := uint32(0x7fc00000)
		if !math.IsNaN(f) {
			u = math.Float32bits(float32(f))
		}
		binary.BigEndian.PutUint32(buf[:], u)
		return `\x` + hex.EncodeToString(buf[:]), nil
	}
	var buf [8]byte
	u := uint64(0x7ff8000000000000)
	if !math.IsNaN(f) {
		u = math.Float64bits(f)
	}
	binary.BigEndian.PutUint64(buf[:], u)
	return `\x` + hex.EncodeToString(buf[:]), nil
}

func floatTextOutOfRange(lit string, bits int) bool {
	s := strings.TrimSpace(lit)
	f, err := strconv.ParseFloat(s, bits)
	if errors.Is(err, strconv.ErrRange) {
		return true
	}
	if err != nil || f != 0 {
		return false
	}
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		s = s[1:]
	}
	isHex := len(s) > 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X')
	if isHex {
		s = s[2:]
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (isHex && (c == 'p' || c == 'P')) || (!isHex && (c == 'e' || c == 'E')) {
			break
		}
		if (c >= '1' && c <= '9') || (isHex && ((c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
			return true
		}
	}
	return false
}
