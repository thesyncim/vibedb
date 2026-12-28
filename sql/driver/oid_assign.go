package driver

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibejson"
)

// parsePGOID parses a PostgreSQL OID literal per oidin / uint32in: optional
// ASCII whitespace, optional sign, decimal digits, range [-2147483648, 4294967295]
// with negative int32 wrapping modulo 2^32.
// errKind is "" on success, "syntax" for 22P02, or "range" for 22003.
func parsePGOID(raw string) (uint32, string) {
	s := strings.Trim(raw, " \t\n\r\f\v")
	if s == "" {
		return 0, "syntax"
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return 0, "syntax"
	}
	var mag uint64
	overflow := false
	for i := 0; i < len(s); i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, "syntax"
		}
		if mag > (0xffffffff-uint64(d))/10 {
			overflow = true
		} else {
			mag = mag*10 + uint64(d)
		}
	}
	if overflow {
		return 0, "range"
	}
	if neg {
		if mag > 2147483648 {
			return 0, "range"
		}
		return uint32(-int64(mag)), ""
	}
	return uint32(mag), ""
}

// assignOID implements PostgreSQL's oidin semantics on OID columns.
func (col *typedColumn) assignOID(raw []byte, val *vibejson.RawValue, textBuf, dst []byte) ([]byte, bool, error) {
	if len(raw) == 0 {
		return nil, false, col.assignmentMismatch(raw)
	}
	if raw[0] == '"' {
		text, clean := val.StringBytes()
		if !clean {
			decoded, ok, err := val.AppendText(textBuf[:0])
			if err != nil || !ok {
				return nil, false, col.syntaxError()
			}
			text = decoded
		}
		str := string(text)
		v, errKind := parsePGOID(str)
		if errKind == "range" {
			return nil, false, &columnInputError{
				code: "22003",
				msg:  fmt.Sprintf("value %q is out of range for type oid", str),
			}
		}
		if errKind != "" {
			return nil, false, &columnInputError{
				code: "22P02",
				msg:  fmt.Sprintf("invalid input syntax for type oid: %q", str),
			}
		}
		return strconv.AppendUint(dst[:0], uint64(v), 10), true, nil
	}
	if raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		return nil, false, col.assignmentMismatch(raw)
	}
	str := strings.TrimSpace(string(raw))
	v, errKind := parsePGOID(str)
	if errKind == "range" {
		return nil, false, &columnInputError{
			code: "22003",
			msg:  fmt.Sprintf("value %q is out of range for type oid", str),
		}
	}
	if errKind != "" {
		return nil, false, &columnInputError{
			code: "22P02",
			msg:  fmt.Sprintf("invalid input syntax for type oid: %q", str),
		}
	}
	out := strconv.AppendUint(dst[:0], uint64(v), 10)
	if string(out) == string(raw) {
		return raw, false, nil
	}
	return out, true, nil
}
