package pgwire

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// PostgreSQL binary wire constants for numeric and temporal scalar parameters.
const (
	pgNumericPos       = pgv3enc.NumericPos
	pgNumericNeg       = pgv3enc.NumericNeg
	pgNumericNaN       = pgv3enc.NumericNaN
	pgNumericPInf      = pgv3enc.NumericPInf
	pgNumericNInf      = pgv3enc.NumericNInf
	pgNumericMaxDScale = pgv3enc.NumericMaxDScale

	minISODateDays = pgv3enc.MinISODateDays
	maxISODateDays = pgv3enc.MaxISODateDays

	maxPGTimeMicros = pgv3enc.MaxPGTimeMicros

	minISOTimestampMicros = pgv3enc.MinISOTimestampMicros
	maxISOTimestampMicros = pgv3enc.MaxISOTimestampMicros
)

// paramDecodeReserve computes an allocation-free upper bound on the bytes
// Bind may append into portal.decodeStore across every scalar parameter.
// Reserving the aggregate bound up front lets charge reject amplifying
// inputs before conversion allocates and prevents decodeStore growth from
// reallocating out from under earlier byteview.String views.
func paramDecodeNeed(raw []byte, format int16, oid int32, kind sqldriver.ParamKind) int {
	if raw == nil || kind == sqldriver.ParamDocument {
		return 0
	}
	switch oid {
	case oidJSON, oidJSONB:
		return len(raw)
	case oidNumeric:
		if format == formatBinary {
			return pgv3enc.BinaryNumericMaxLen(raw)
		}
		if bytes.IndexByte(raw, '.') >= 0 {
			if len(raw) >= maxPortalBytes {
				return maxPortalBytes + 1
			}
			// Normalizing ".01" or "-.01" inserts a leading '0' before '.'.
			return len(raw) + 1
		}
	case oidDate:
		return 10 // "YYYY-MM-DD"
	case oidTime:
		return 16 // "HH:MM:SS.ffffff"
	case oidTimestamp, oidTimestamptz:
		return 32 // "YYYY-MM-DDTHH:MM:SS.ffffffZ"
	case oidUUID:
		return 36 // "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
	case oidBytea:
		if format == formatText && len(raw) >= 2 && raw[0] == '\\' && (raw[1] == 'x' || raw[1] == 'X') {
			return len(raw)
		}
		if len(raw) > (maxPortalBytes-2)/2 {
			return maxPortalBytes + 1
		}
		return 2 + 2*len(raw)
	}
	return 0
}

func (m *frontendMessage) paramDecodeReserve(stmt *prepared) int {
	total := 0
	for i, raw := range m.params {
		need := paramDecodeNeed(raw, formatFor(m.paramFormats, i), stmt.parameterOID(i), stmt.paramKind(i))
		if need > maxPortalBytes-total {
			return maxPortalBytes + 1
		}
		total += need
	}
	return total
}

// bindBinaryNumeric decodes PostgreSQL's binary numeric format into an exact
// decimal query.Number stored in decodeStore.
func bindBinaryNumeric(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	start := len(*decodeStore)
	decoded, err := appendDecodedBinaryNumeric(*decodeStore, raw)
	if err != nil {
		return nil, err
	}
	*decodeStore = decoded
	slot.number = query.Number(byteview.String(decoded[start:len(decoded):len(decoded)]))
	return &slot.number, nil
}

// appendDecodedBinaryNumeric decodes PostgreSQL binary numeric bytes into a
// canonical RFC 8259 decimal spelling appended to dst.
func appendDecodedBinaryNumeric(dst, raw []byte) ([]byte, error) {
	if len(raw) < 8 {
		return dst, badBinary("numeric", len(raw), 8)
	}
	ndigits := int(int16(binary.BigEndian.Uint16(raw[0:2])))
	if ndigits < 0 {
		return dst, newError(sqlstateInvalidBinaryRepresentation,
			"a binary numeric parameter has a negative digit count")
	}
	if expected := 8 + 2*ndigits; len(raw) != expected {
		return dst, badBinary("numeric", len(raw), expected)
	}
	out, err := pgv3enc.AppendDecodedBinaryNumeric(dst, raw)
	if err == nil {
		return out, nil
	}
	switch {
	case errors.Is(err, pgv3enc.ErrNumericNaN):
		return dst, newError(sqlstateInvalidTextRepresentation,
			"a binary numeric parameter is NaN; JSON numbers must be finite")
	case errors.Is(err, pgv3enc.ErrNumericInfinity):
		return dst, newError(sqlstateNumericValueOutOfRange,
			"a binary numeric parameter is infinite; JSON numbers must be finite")
	case errors.Is(err, pgv3enc.ErrNumericScaleOutOfRange):
		return dst, newError(sqlstateNumericValueOutOfRange,
			"a binary numeric parameter exceeds maximum decimal scale")
	default:
		return dst, newError(sqlstateInvalidBinaryRepresentation,
			"a binary numeric parameter has an invalid representation")
	}
}

func storeDecodedText(slot *boundValueSlot, decodeStore *[]byte, decoded []byte, start int) *string {
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text
}

// appendNormalizedPGNumeric normalizes a validated PostgreSQL text decimal
// spelling (trimming ASCII whitespace, stripping '_' and leading '+', adding
// a leading '0' before '.', dropping trailing '.', and collapsing zero to "0")
// into a strictly valid RFC 8259 JSON number appended to dst. Output length is
// guaranteed to be at most len(raw)+1.
func appendNormalizedPGNumeric(dst, raw []byte) ([]byte, bool) {
	s := pgv3enc.TrimASCIIBytes(raw)
	if len(s) == 0 {
		return dst, false
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if len(s) == 0 || (s[0] != '.' && (s[0] < '0' || s[0] > '9')) {
		return dst, false
	}
	mantissa, exp := s, []byte(nil)
	if idx := bytes.IndexAny(s, "eE"); idx >= 0 {
		mantissa, exp = s[:idx], s[idx:]
	}
	whole, frac := mantissa, []byte(nil)
	if dot := bytes.IndexByte(mantissa, '.'); dot >= 0 {
		whole, frac = mantissa[:dot], mantissa[dot+1:]
	}
	start := len(dst)
	if neg {
		dst = append(dst, '-')
	}
	wroteWhole := false
	for _, c := range whole {
		if c == '_' {
			continue
		}
		if !wroteWhole && c == '0' {
			continue
		}
		dst = append(dst, c)
		wroteWhole = true
	}
	hasNonZero := wroteWhole
	if !wroteWhole {
		dst = append(dst, '0')
	}
	fracDot := -1
	for _, c := range frac {
		if c == '_' {
			continue
		}
		if fracDot < 0 {
			fracDot = len(dst)
			dst = append(dst, '.')
		}
		if c != '0' {
			hasNonZero = true
		}
		dst = append(dst, c)
	}
	if !hasNonZero {
		return append(dst[:start], '0'), true
	}
	for _, c := range exp {
		if c == '_' {
			continue
		}
		dst = append(dst, c)
	}
	if !vibejson.ValidNumber(dst[start:]) {
		return dst[:start], false
	}
	return dst, true
}

// bindBinaryDate decodes PostgreSQL's 4-byte big-endian int32 days since
// 2000-01-01 into canonical ISO "YYYY-MM-DD".
func bindBinaryDate(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) < 4 {
		return nil, newError(sqlstateProtocolViolation, "a binary date parameter is truncated")
	}
	if len(raw) > 4 {
		return nil, newError(sqlstateInvalidBinaryRepresentation, "a binary date parameter has invalid length")
	}
	start := len(*decodeStore)
	decoded, err := appendPGDateDaysDirect(*decodeStore, raw)
	if err != nil {
		return nil, err
	}
	return storeDecodedText(slot, decodeStore, decoded, start), nil
}

// bindTextDate validates a text-format PostgreSQL date parameter and
// canonicalizes it to ISO "YYYY-MM-DD".
func bindTextDate(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	trimmed := pgv3enc.TrimASCIIBytes(raw)
	if pgv3enc.IsPGInfinity(trimmed) {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a date parameter is infinite")
	}
	if y, _, _, ok := pgv3enc.ParseISODateStrict(trimmed); ok {
		if y < 1 || y > 9999 {
			return nil, newError(sqlstateNumericValueOutOfRange,
				"date parameter year is out of supported range")
		}
		slot.text = byteview.String(trimmed)
		return &slot.text, nil
	}
	if y, m, d, _, _, _, _, _, ok := pgv3enc.ParsePGTimestampText(trimmed); ok {
		if y < 1 || y > 9999 {
			return nil, newError(sqlstateNumericValueOutOfRange,
				"date parameter year is out of supported range")
		}
		start := len(*decodeStore)
		return storeDecodedText(slot, decodeStore, pgv3enc.AppendISODate(*decodeStore, y, m, d), start), nil
	}
	return nil, newError(sqlstateInvalidTextRepresentation,
		"invalid input syntax for type date")
}

// bindBinaryTime decodes PostgreSQL's 8-byte big-endian int64 microseconds
// since midnight (0..86400000000) into canonical "HH:MM:SS" or
// "HH:MM:SS.ffffff" (with trailing fractional zeros stripped).
func bindBinaryTime(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) != 8 {
		return nil, badBinary("time", len(raw), 8)
	}
	us := int64(binary.BigEndian.Uint64(raw))
	if us < 0 || us > maxPGTimeMicros {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a binary time parameter is out of range")
	}
	return storeCanonicalTime(us, slot, decodeStore), nil
}

// bindTextTime validates a text-format PostgreSQL time parameter and stores its
// canonical representation matching bindBinaryTime.
func bindTextTime(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	us, ok := pgv3enc.ParsePGTimeText(pgv3enc.TrimASCIIBytes(raw))
	if !ok {
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid input syntax for type time")
	}
	return storeCanonicalTime(us, slot, decodeStore), nil
}

func storeCanonicalTime(us int64, slot *boundValueSlot, decodeStore *[]byte) any {
	totalSec := us / 1_000_000
	frac := int(us % 1_000_000)
	hour := int(totalSec / 3600)
	minute := int((totalSec % 3600) / 60)
	second := int(totalSec % 60)
	start := len(*decodeStore)
	return storeDecodedText(slot, decodeStore, pgv3enc.AppendISOTime(*decodeStore, hour, minute, second, frac), start)
}

// bindBinaryTimestamp decodes PostgreSQL's 8-byte big-endian int64
// microseconds since 2000-01-01 00:00:00[Z] into canonical SQL TIMESTAMP
// ("YYYY-MM-DD HH:MM:SS[.ffffff]") or TIMESTAMPTZ
// ("YYYY-MM-DDTHH:MM:SS[.ffffff]Z").
func bindBinaryTimestamp(raw []byte, withTZ bool, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) < 8 {
		return nil, newError(sqlstateProtocolViolation, "a binary timestamp parameter is truncated")
	}
	if len(raw) > 8 {
		return nil, newError(sqlstateInvalidBinaryRepresentation, "a binary timestamp parameter has invalid length")
	}
	start := len(*decodeStore)
	decoded, err := appendPGTimestampMicrosDirect(*decodeStore, raw, withTZ)
	if err != nil {
		return nil, err
	}
	return storeDecodedText(slot, decodeStore, decoded, start), nil
}

// bindTextTimestamp validates a text-format PostgreSQL timestamp or
// timestamptz parameter and canonicalizes it to match bindBinaryTimestamp and
// pgwire/typed_results.go without heap allocations.
func bindTextTimestamp(raw []byte, withTZ bool, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	trimmed := pgv3enc.TrimASCIIBytes(raw)
	name := "timestamp"
	if withTZ {
		name = "timestamptz"
	}
	if pgv3enc.IsPGInfinity(trimmed) {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a "+name+" parameter is infinite")
	}
	y, m, d, h, mi, se, micros, offsetSec, ok := pgv3enc.ParsePGTimestampText(trimmed)
	if !ok {
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid input syntax for type "+name)
	}
	if y < 1 || y > 9999 {
		return nil, newError(sqlstateNumericValueOutOfRange,
			name+" parameter year is out of supported range")
	}
	if withTZ && offsetSec != 0 {
		u := time.Date(y, time.Month(m), d, h, mi, se, micros*1000, time.UTC).
			Add(-time.Duration(offsetSec) * time.Second)
		if u.Year() < 1 || u.Year() > 9999 {
			return nil, newError(sqlstateNumericValueOutOfRange,
				name+" parameter year is out of supported range")
		}
		var mo time.Month
		y, mo, d = u.Date()
		m = int(mo)
		h, mi, se = u.Clock()
	}
	return storeCanonicalTimestampParts(y, m, d, h, mi, se, micros, withTZ, slot, decodeStore), nil
}

func storeCanonicalTimestampParts(
	y, m, d, h, mi, se, micros int,
	withTZ bool,
	slot *boundValueSlot,
	decodeStore *[]byte,
) any {
	start := len(*decodeStore)
	decoded := pgv3enc.AppendISODate(*decodeStore, y, m, d)
	if withTZ {
		decoded = append(decoded, 'T')
	} else {
		decoded = append(decoded, ' ')
	}
	decoded = pgv3enc.AppendISOTime(decoded, h, mi, se, micros)
	if withTZ {
		decoded = append(decoded, 'Z')
	}
	return storeDecodedText(slot, decodeStore, decoded, start)
}

func formatUUIDIntoSlot(u [16]byte, slot *boundValueSlot, decodeStore *[]byte) any {
	start := len(*decodeStore)
	return storeDecodedText(slot, decodeStore, pgv3enc.AppendUUID(*decodeStore, &u), start)
}

// bindBinaryUUID decodes PostgreSQL's 16-byte binary UUID into canonical
// lowercase hyphenated "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx".
func bindBinaryUUID(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) != 16 {
		return nil, badBinary("uuid", len(raw), 16)
	}
	return formatUUIDIntoSlot([16]byte(raw), slot, decodeStore), nil
}

// bindTextUUID validates a PostgreSQL text UUID (hyphenated, compact 32-hex,
// or braced) and canonicalizes it to lowercase hyphenated form.
func bindTextUUID(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	var u [16]byte
	if !parsePGUUIDText(raw, &u) {
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid input syntax for type uuid")
	}
	if pgv3enc.IsCanonicalLowerUUID(raw) {
		slot.text = byteview.String(raw)
		return &slot.text, nil
	}
	return formatUUIDIntoSlot(u, slot, decodeStore), nil
}

// bindBinaryBytea encodes arbitrary raw bytes into PostgreSQL hex bytea string
// form (`\x...`) matching VibeDB's BYTEA JSON string storage and
// pgwire/typed_results.go's appendByteaCell decoder.
func bindBinaryBytea(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	start := len(*decodeStore)
	decoded := hex.AppendEncode(append(*decodeStore, '\\', 'x'), raw)
	return storeDecodedText(slot, decodeStore, decoded, start), nil
}

// bindTextBytea validates PostgreSQL text bytea input (either `\x` hex format
// or legacy escape format) and normalizes it to canonical lowercase `\x...`
// hex string form.
func bindTextBytea(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) >= 2 && raw[0] == '\\' && (raw[1] == 'x' || raw[1] == 'X') {
		return bindTextByteaHex(raw, slot, decodeStore)
	}
	return bindTextByteaEscape(raw, slot, decodeStore)
}

func bindTextByteaHex(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	start := len(*decodeStore)
	decoded, canonical, err := pgv3enc.NormalizeTextByteaHex(*decodeStore, raw)
	if err != nil {
		if errors.Is(err, pgv3enc.ErrOddByteaHexDigits) {
			return nil, newError(sqlstateInvalidTextRepresentation,
				"invalid hexadecimal data: odd number of digits in bytea parameter")
		}
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid hexadecimal digit in bytea parameter")
	}
	if canonical {
		slot.text = byteview.String(raw)
		return &slot.text, nil
	}
	return storeDecodedText(slot, decodeStore, decoded, start), nil
}

func bindTextByteaEscape(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	start := len(*decodeStore)
	decoded, err := pginput.AppendByteaHex(*decodeStore, byteview.String(raw))
	if err != nil {
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid input syntax for type bytea")
	}
	return storeDecodedText(slot, decodeStore, decoded, start), nil
}

func parsePGUUIDText(raw []byte, out *[16]byte) bool {
	return pginput.UUID(byteview.String(pgv3enc.TrimASCIIBytes(raw)), out)
}
