package pgwire

import (
	"encoding/binary"
	"math"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// PostgreSQL binary wire constants for numeric and temporal scalar parameters.
const (
	pgNumericPos        = 0x0000
	pgNumericNeg        = 0x4000
	pgNumericNaN        = 0xC000
	pgNumericPInf       = 0xD000
	pgNumericNInf       = 0xF000
	pgNumericDScaleMask = 0x3FFF
	pgNumericMaxDScale  = 16383

	// 0001-01-01 and 9999-12-31 relative to PostgreSQL's 2000-01-01 epoch.
	minISODateDays int32 = -730119
	maxISODateDays int32 = 2921939

	// 00:00:00 through 24:00:00 inclusive, in microseconds.
	maxPGTimeMicros int64 = 86_400_000_000

	// 0001-01-01 00:00:00.000000 through 9999-12-31 23:59:59.999999 relative to
	// PostgreSQL's 2000-01-01 00:00:00 UTC epoch, in microseconds.
	minISOTimestampMicros int64 = -63_082_281_600_000_000
	maxISOTimestampMicros int64 = 252_455_615_999_999_999

	hexLower = "0123456789abcdef"
)

// paramDecodeReserve computes an allocation-free upper bound on the bytes
// Bind may append into portal.decodeStore across every scalar parameter.
// Reserving the aggregate bound up front lets portalCharge reject amplifying
// inputs before conversion allocates and prevents decodeStore growth from
// reallocating out from under earlier byteview.String views.
func paramDecodeReserve(m *frontendMessage, stmt *prepared) int {
	total := 0
	for i, raw := range m.params {
		if raw == nil || stmt.paramKind(i) == sqldriver.ParamDocument {
			continue
		}
		format := formatFor(m.paramFormats, i)
		need := 0
		switch stmt.parameterOID(i) {
		case oidJSON, oidJSONB:
			need = len(raw)
		case oidNumeric:
			if format == formatBinary {
				need = binaryNumericMaxLen(raw)
			}
		case oidDate:
			need = 10 // "YYYY-MM-DD"
		case oidTime:
			need = 16 // "HH:MM:SS.ffffff"
		case oidTimestamp, oidTimestamptz:
			need = 32 // "YYYY-MM-DDTHH:MM:SS.ffffffZ"
		case oidUUID:
			need = 36 // "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
		case oidBytea:
			if format == formatText && len(raw) >= 2 && raw[0] == '\\' && (raw[1] == 'x' || raw[1] == 'X') {
				need = len(raw)
			} else if len(raw) > (maxPortalBytes-2)/2 {
				return maxPortalBytes + 1
			} else {
				need = 2 + 2*len(raw)
			}
		}
		if need > maxPortalBytes-total {
			return maxPortalBytes + 1
		}
		total += need
	}
	return total
}

// binaryNumericMaxLen returns an O(1) upper bound on the ASCII decimal length
// decoded from a PostgreSQL binary numeric header. Malformed headers return 0
// because decode rejects them before appending to decodeStore.
func binaryNumericMaxLen(raw []byte) int {
	if len(raw) < 8 {
		return 0
	}
	ndigits := int(int16(binary.BigEndian.Uint16(raw[0:2])))
	weight := int(int16(binary.BigEndian.Uint16(raw[2:4])))
	sign := binary.BigEndian.Uint16(raw[4:6])
	dscale := int(binary.BigEndian.Uint16(raw[6:8]))
	if ndigits < 0 || len(raw) != 8+2*ndigits {
		return 0
	}
	if sign != pgNumericPos && sign != pgNumericNeg {
		return 0
	}
	if dscale&^pgNumericDScaleMask != 0 {
		return 0
	}
	if ndigits == 0 {
		if dscale == 0 {
			return 1
		}
		return 2 + dscale
	}
	intChars := 1
	if weight >= 0 {
		intChars = (weight + 1) * 4
	}
	maxFrac := dscale
	if low := ndigits - 1 - weight; low > 0 {
		if low*4 > maxFrac {
			maxFrac = min(low*4, pgNumericMaxDScale)
		}
	}
	total := 1 + intChars // optional '-' + integer digits
	if maxFrac > 0 {
		total += 1 + maxFrac // '.' + fractional digits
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
	weight := int(int16(binary.BigEndian.Uint16(raw[2:4])))
	sign := binary.BigEndian.Uint16(raw[4:6])
	dscale := int(binary.BigEndian.Uint16(raw[6:8]))
	if ndigits < 0 {
		return dst, newError(sqlstateInvalidBinaryRepresentation,
			"a binary numeric parameter has a negative digit count")
	}
	expected := 8 + 2*ndigits
	if len(raw) != expected {
		return dst, badBinary("numeric", len(raw), expected)
	}
	switch sign {
	case pgNumericPos, pgNumericNeg:
	case pgNumericNaN:
		return dst, newError(sqlstateInvalidTextRepresentation,
			"a binary numeric parameter is NaN; JSON numbers must be finite")
	case pgNumericPInf, pgNumericNInf:
		return dst, newError(sqlstateNumericValueOutOfRange,
			"a binary numeric parameter is infinite; JSON numbers must be finite")
	default:
		return dst, newError(sqlstateInvalidBinaryRepresentation,
			"a binary numeric parameter has an invalid sign")
	}
	if dscale&^pgNumericDScaleMask != 0 {
		return dst, newError(sqlstateInvalidBinaryRepresentation,
			"a binary numeric parameter has an invalid display scale")
	}

	firstNZ := -1
	lastNZ := -1
	for i := range ndigits {
		d := binary.BigEndian.Uint16(raw[8+2*i : 10+2*i])
		if d >= 10000 {
			return dst, newError(sqlstateInvalidBinaryRepresentation,
				"a binary numeric parameter contains a base-10000 digit out of range")
		}
		if d != 0 {
			if firstNZ < 0 {
				firstNZ = i
			}
			lastNZ = i
		}
	}

	if firstNZ < 0 {
		dst = append(dst, '0')
		if dscale > 0 {
			dst = append(dst, '.')
			for range dscale {
				dst = append(dst, '0')
			}
		}
		return dst, nil
	}

	w := weight - firstNZ
	count := lastNZ - firstNZ + 1
	digitAt := func(k int) uint16 {
		off := 8 + 2*(firstNZ+k)
		return binary.BigEndian.Uint16(raw[off : off+2])
	}

	lastW := w - (count - 1)
	minFracDigits := 0
	if lastW < 0 {
		lastD := digitAt(count - 1)
		trailing := 0
		switch {
		case lastD%1000 == 0:
			trailing = 3
		case lastD%100 == 0:
			trailing = 2
		case lastD%10 == 0:
			trailing = 1
		}
		minFracDigits = (-lastW)*4 - trailing
	}
	if minFracDigits > pgNumericMaxDScale {
		return dst, newError(sqlstateNumericValueOutOfRange,
			"a binary numeric parameter exceeds maximum decimal scale")
	}
	fracDigits := max(dscale, minFracDigits)

	if sign == pgNumericNeg {
		dst = append(dst, '-')
	}
	if w < 0 {
		dst = append(dst, '0')
	} else {
		dst = appendBase10000Leading(dst, digitAt(0))
		for k := 1; k <= w; k++ {
			var d uint16
			if k < count {
				d = digitAt(k)
			}
			dst = appendBase10000Padded(dst, d)
		}
	}

	if fracDigits > 0 {
		dst = append(dst, '.')
		rem := fracDigits
		for f := 1; rem > 0; f++ {
			k := w + f
			var d uint16
			if k >= 0 && k < count {
				d = digitAt(k)
			}
			var group [4]byte
			group[0] = byte('0' + d/1000)
			group[1] = byte('0' + (d/100)%10)
			group[2] = byte('0' + (d/10)%10)
			group[3] = byte('0' + d%10)
			take := min(rem, 4)
			dst = append(dst, group[:take]...)
			rem -= take
		}
	}
	return dst, nil
}

func appendBase10000Leading(dst []byte, d uint16) []byte {
	switch {
	case d >= 1000:
		return append(dst,
			byte('0'+d/1000),
			byte('0'+(d/100)%10),
			byte('0'+(d/10)%10),
			byte('0'+d%10))
	case d >= 100:
		return append(dst,
			byte('0'+d/100),
			byte('0'+(d/10)%10),
			byte('0'+d%10))
	case d >= 10:
		return append(dst,
			byte('0'+d/10),
			byte('0'+d%10))
	default:
		return append(dst, byte('0'+d))
	}
}

func appendBase10000Padded(dst []byte, d uint16) []byte {
	return append(dst,
		byte('0'+d/1000),
		byte('0'+(d/100)%10),
		byte('0'+(d/10)%10),
		byte('0'+d%10))
}

// bindBinaryDate decodes PostgreSQL's 4-byte big-endian int32 days since
// 2000-01-01 into canonical ISO "YYYY-MM-DD".
func bindBinaryDate(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) != 4 {
		return nil, badBinary("date", len(raw), 4)
	}
	days := int32(binary.BigEndian.Uint32(raw))
	if days == math.MinInt32 || days == math.MaxInt32 {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a binary date parameter is infinite")
	}
	if days < minISODateDays || days > maxISODateDays {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a binary date parameter is out of supported range")
	}
	t := time.Unix(pgEpochUnix+int64(days)*86400, 0).UTC()
	y, m, d := t.Date()
	start := len(*decodeStore)
	decoded := appendISODate(*decodeStore, y, int(m), d)
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text, nil
}

// bindTextDate validates a text-format PostgreSQL date parameter and
// canonicalizes it to ISO "YYYY-MM-DD".
func bindTextDate(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	trimmed := trimASCIIBytes(raw)
	if isPGInfinity(trimmed) {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a date parameter is infinite")
	}
	if y, _, _, ok := parseISODateStrict(trimmed); ok {
		if y < 1 || y > 9999 {
			return nil, newError(sqlstateNumericValueOutOfRange,
				"date parameter year is out of supported range")
		}
		slot.text = byteview.String(trimmed)
		return &slot.text, nil
	}
	if y, m, d, _, _, _, _, _, ok := parsePGTimestampText(trimmed); ok {
		if y < 1 || y > 9999 {
			return nil, newError(sqlstateNumericValueOutOfRange,
				"date parameter year is out of supported range")
		}
		start := len(*decodeStore)
		decoded := appendISODate(*decodeStore, y, m, d)
		*decodeStore = decoded
		slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
		return &slot.text, nil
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
	us, ok := parsePGTimeText(trimASCIIBytes(raw))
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
	decoded := appendISOTime(*decodeStore, hour, minute, second, frac)
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text
}

// bindBinaryTimestamp decodes PostgreSQL's 8-byte big-endian int64
// microseconds since 2000-01-01 00:00:00[Z] into canonical SQL TIMESTAMP
// ("YYYY-MM-DD HH:MM:SS[.ffffff]") or TIMESTAMPTZ
// ("YYYY-MM-DDTHH:MM:SS[.ffffff]Z").
func bindBinaryTimestamp(raw []byte, withTZ bool, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	name := "timestamp"
	if withTZ {
		name = "timestamptz"
	}
	if len(raw) != 8 {
		return nil, badBinary(name, len(raw), 8)
	}
	us := int64(binary.BigEndian.Uint64(raw))
	if us == math.MinInt64 || us == math.MaxInt64 {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a binary "+name+" parameter is infinite")
	}
	if us < minISOTimestampMicros || us > maxISOTimestampMicros {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a binary "+name+" parameter is out of supported range")
	}
	sec := us / 1_000_000
	rem := us % 1_000_000
	if rem < 0 {
		rem += 1_000_000
		sec--
	}
	t := time.Unix(pgEpochUnix+sec, rem*1000).UTC()
	return storeCanonicalTimestamp(t, withTZ, slot, decodeStore), nil
}

// bindTextTimestamp validates a text-format PostgreSQL timestamp or
// timestamptz parameter and canonicalizes it to match bindBinaryTimestamp and
// pgwire/typed_results.go without heap allocations.
func bindTextTimestamp(raw []byte, withTZ bool, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	trimmed := trimASCIIBytes(raw)
	name := "timestamp"
	if withTZ {
		name = "timestamptz"
	}
	if isPGInfinity(trimmed) {
		return nil, newError(sqlstateNumericValueOutOfRange,
			"a "+name+" parameter is infinite")
	}
	y, m, d, h, mi, se, micros, offsetSec, ok := parsePGTimestampText(trimmed)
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

func storeCanonicalTimestamp(t time.Time, withTZ bool, slot *boundValueSlot, decodeStore *[]byte) any {
	y, mo, d := t.Date()
	h, mi, se := t.Clock()
	return storeCanonicalTimestampParts(y, int(mo), d, h, mi, se, t.Nanosecond()/1000, withTZ, slot, decodeStore)
}

func storeCanonicalTimestampParts(
	y, m, d, h, mi, se, micros int,
	withTZ bool,
	slot *boundValueSlot,
	decodeStore *[]byte,
) any {
	start := len(*decodeStore)
	decoded := appendISODate(*decodeStore, y, m, d)
	if withTZ {
		decoded = append(decoded, 'T')
	} else {
		decoded = append(decoded, ' ')
	}
	decoded = appendISOTime(decoded, h, mi, se, micros)
	if withTZ {
		decoded = append(decoded, 'Z')
	}
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text
}

func parsePGTimestampText(s []byte) (y, m, d, h, mi, se, micros, offsetSec int, ok bool) {
	if len(s) < 10 {
		return 0, 0, 0, 0, 0, 0, 0, 0, false
	}
	y, m, d, ok = parseISODateStrict(s[:10])
	if !ok {
		return 0, 0, 0, 0, 0, 0, 0, 0, false
	}
	if len(s) == 10 {
		return y, m, d, 0, 0, 0, 0, 0, true
	}
	if s[10] != ' ' && s[10] != 'T' && s[10] != 't' {
		return 0, 0, 0, 0, 0, 0, 0, 0, false
	}
	i := 11
	if i+8 > len(s) || s[i+2] != ':' || s[i+5] != ':' {
		return 0, 0, 0, 0, 0, 0, 0, 0, false
	}
	var okH, okM, okS bool
	h, okH = parse2Digits(s[i], s[i+1])
	mi, okM = parse2Digits(s[i+3], s[i+4])
	se, okS = parse2Digits(s[i+6], s[i+7])
	if !okH || !okM || !okS || h > 23 || mi > 59 || se > 59 {
		return 0, 0, 0, 0, 0, 0, 0, 0, false
	}
	i += 8
	if i < len(s) && s[i] == '.' {
		i++
		fracStart := i
		scale := 100_000
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			if scale > 0 {
				micros += int(s[i]-'0') * scale
				scale /= 10
			}
			i++
		}
		fracLen := i - fracStart
		if fracLen == 0 || fracLen > 9 {
			return 0, 0, 0, 0, 0, 0, 0, 0, false
		}
	}
	if i == len(s) {
		return y, m, d, h, mi, se, micros, 0, true
	}
	switch s[i] {
	case 'Z', 'z':
		if i+1 != len(s) {
			return 0, 0, 0, 0, 0, 0, 0, 0, false
		}
		return y, m, d, h, mi, se, micros, 0, true
	case '+', '-':
		tzSign := 1
		if s[i] == '-' {
			tzSign = -1
		}
		i++
		if i+2 > len(s) {
			return 0, 0, 0, 0, 0, 0, 0, 0, false
		}
		tzH, okTH := parse2Digits(s[i], s[i+1])
		if !okTH || tzH > 23 {
			return 0, 0, 0, 0, 0, 0, 0, 0, false
		}
		i += 2
		tzM, tzS := 0, 0
		rem := s[i:]
		switch len(rem) {
		case 0:
		case 2:
			var okTM bool
			tzM, okTM = parse2Digits(rem[0], rem[1])
			if !okTM || tzM > 59 {
				return 0, 0, 0, 0, 0, 0, 0, 0, false
			}
		case 3:
			if rem[0] != ':' {
				return 0, 0, 0, 0, 0, 0, 0, 0, false
			}
			var okTM bool
			tzM, okTM = parse2Digits(rem[1], rem[2])
			if !okTM || tzM > 59 {
				return 0, 0, 0, 0, 0, 0, 0, 0, false
			}
		case 6:
			if rem[0] != ':' || rem[3] != ':' {
				return 0, 0, 0, 0, 0, 0, 0, 0, false
			}
			var okTM, okTS bool
			tzM, okTM = parse2Digits(rem[1], rem[2])
			tzS, okTS = parse2Digits(rem[4], rem[5])
			if !okTM || !okTS || tzM > 59 || tzS > 59 {
				return 0, 0, 0, 0, 0, 0, 0, 0, false
			}
		default:
			return 0, 0, 0, 0, 0, 0, 0, 0, false
		}
		offsetSec = tzSign * (tzH*3600 + tzM*60 + tzS)
		return y, m, d, h, mi, se, micros, offsetSec, true
	default:
		return 0, 0, 0, 0, 0, 0, 0, 0, false
	}
}

func parse2Digits(a, b byte) (int, bool) {
	if a < '0' || a > '9' || b < '0' || b > '9' {
		return 0, false
	}
	return int(a-'0')*10 + int(b-'0'), true
}

// bindBinaryUUID decodes PostgreSQL's 16-byte binary UUID into canonical
// lowercase hyphenated "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx".
func bindBinaryUUID(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	if len(raw) != 16 {
		return nil, badBinary("uuid", len(raw), 16)
	}
	var u [16]byte
	copy(u[:], raw)
	start := len(*decodeStore)
	decoded := appendFormattedUUID(*decodeStore, u)
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text, nil
}

// bindTextUUID validates a PostgreSQL text UUID (hyphenated, compact 32-hex,
// or braced) and canonicalizes it to lowercase hyphenated form.
func bindTextUUID(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	var u [16]byte
	if !parsePGUUIDText(raw, &u) {
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid input syntax for type uuid")
	}
	if isCanonicalLowerUUID(raw) {
		slot.text = byteview.String(raw)
		return &slot.text, nil
	}
	start := len(*decodeStore)
	decoded := appendFormattedUUID(*decodeStore, u)
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text, nil
}

// bindBinaryBytea encodes arbitrary raw bytes into PostgreSQL hex bytea string
// form (`\x...`) matching VibeDB's BYTEA JSON string storage and
// pgwire/typed_results.go's appendByteaCell decoder.
func bindBinaryBytea(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	start := len(*decodeStore)
	decoded := append(*decodeStore, '\\', 'x')
	for _, b := range raw {
		decoded = append(decoded, hexLower[b>>4], hexLower[b&0x0f])
	}
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text, nil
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
	canonical := raw[1] == 'x'
	hexCount := 0
	for i := 2; i < len(raw); i++ {
		b := raw[i]
		switch {
		case b >= '0' && b <= '9', b >= 'a' && b <= 'f':
			hexCount++
		case b >= 'A' && b <= 'F':
			canonical = false
			hexCount++
		case isPGWhitespace(b):
			canonical = false
		default:
			return nil, newError(sqlstateInvalidTextRepresentation,
				"invalid hexadecimal digit in bytea parameter")
		}
	}
	if hexCount%2 != 0 {
		return nil, newError(sqlstateInvalidTextRepresentation,
			"invalid hexadecimal data: odd number of digits in bytea parameter")
	}
	if canonical {
		slot.text = byteview.String(raw)
		return &slot.text, nil
	}
	start := len(*decodeStore)
	decoded := append(*decodeStore, '\\', 'x')
	for i := 2; i < len(raw); i++ {
		b := raw[i]
		if isPGWhitespace(b) {
			continue
		}
		if b >= 'A' && b <= 'F' {
			b += 'a' - 'A'
		}
		decoded = append(decoded, b)
	}
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text, nil
}

func bindTextByteaEscape(raw []byte, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	start := len(*decodeStore)
	decoded := append(*decodeStore, '\\', 'x')
	for i := 0; i < len(raw); {
		b := raw[i]
		if b != '\\' {
			decoded = append(decoded, hexLower[b>>4], hexLower[b&0x0f])
			i++
			continue
		}
		if i+1 >= len(raw) {
			return nil, newError(sqlstateInvalidTextRepresentation,
				"invalid input syntax for type bytea")
		}
		if raw[i+1] == '\\' {
			decoded = append(decoded, hexLower['\\'>>4], hexLower['\\'&0x0f])
			i += 2
			continue
		}
		if i+3 >= len(raw) ||
			raw[i+1] < '0' || raw[i+1] > '3' ||
			raw[i+2] < '0' || raw[i+2] > '7' ||
			raw[i+3] < '0' || raw[i+3] > '7' {
			return nil, newError(sqlstateInvalidTextRepresentation,
				"invalid input syntax for type bytea")
		}
		val := (raw[i+1]-'0')<<6 | (raw[i+2]-'0')<<3 | (raw[i+3] - '0')
		decoded = append(decoded, hexLower[val>>4], hexLower[val&0x0f])
		i += 4
	}
	*decodeStore = decoded
	slot.text = byteview.String(decoded[start:len(decoded):len(decoded)])
	return &slot.text, nil
}

func append2Digits(dst []byte, v int) []byte {
	return append(dst, byte('0'+v/10), byte('0'+v%10))
}

func append4Digits(dst []byte, v int) []byte {
	return append(dst,
		byte('0'+(v/1000)%10),
		byte('0'+(v/100)%10),
		byte('0'+(v/10)%10),
		byte('0'+v%10))
}

func appendISODate(dst []byte, year, month, day int) []byte {
	dst = append4Digits(dst, year)
	dst = append(dst, '-')
	dst = append2Digits(dst, month)
	dst = append(dst, '-')
	dst = append2Digits(dst, day)
	return dst
}

func appendISOTime(dst []byte, hour, minute, second, micros int) []byte {
	dst = append2Digits(dst, hour)
	dst = append(dst, ':')
	dst = append2Digits(dst, minute)
	dst = append(dst, ':')
	dst = append2Digits(dst, second)
	if micros > 0 {
		dst = append(dst, '.')
		var frac [6]byte
		frac[0] = byte('0' + (micros/100000)%10)
		frac[1] = byte('0' + (micros/10000)%10)
		frac[2] = byte('0' + (micros/1000)%10)
		frac[3] = byte('0' + (micros/100)%10)
		frac[4] = byte('0' + (micros/10)%10)
		frac[5] = byte('0' + micros%10)
		end := 6
		for end > 0 && frac[end-1] == '0' {
			end--
		}
		dst = append(dst, frac[:end]...)
	}
	return dst
}

func appendFormattedUUID(dst []byte, u [16]byte) []byte {
	for i, b := range u {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			dst = append(dst, '-')
		}
		dst = append(dst, hexLower[b>>4], hexLower[b&0x0f])
	}
	return dst
}

func parseISODateStrict(s []byte) (year, month, day int, ok bool) {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return 0, 0, 0, false
	}
	for _, idx := range [...]int{0, 1, 2, 3, 5, 6, 8, 9} {
		if s[idx] < '0' || s[idx] > '9' {
			return 0, 0, 0, false
		}
	}
	year = int(s[0]-'0')*1000 + int(s[1]-'0')*100 + int(s[2]-'0')*10 + int(s[3]-'0')
	month = int(s[5]-'0')*10 + int(s[6]-'0')
	day = int(s[8]-'0')*10 + int(s[9]-'0')
	if month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month) {
		return 0, 0, 0, false
	}
	return year, month, day, true
}

func daysInMonth(year, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (year%4 == 0 && year%100 != 0) || year%400 == 0 {
			return 29
		}
		return 28
	default:
		return 0
	}
}

func parsePGTimeText(s []byte) (int64, bool) {
	if len(s) < 4 {
		return 0, false
	}
	i := 0
	if s[i] < '0' || s[i] > '9' {
		return 0, false
	}
	hour := int(s[i] - '0')
	i++
	if i < len(s) && s[i] >= '0' && s[i] <= '9' {
		hour = hour*10 + int(s[i]-'0')
		i++
	}
	if i >= len(s) || s[i] != ':' {
		return 0, false
	}
	i++
	if i+2 > len(s) || s[i] < '0' || s[i] > '9' || s[i+1] < '0' || s[i+1] > '9' {
		return 0, false
	}
	minute := int(s[i]-'0')*10 + int(s[i+1]-'0')
	i += 2

	second := 0
	micros := int64(0)
	nonZeroSubMicro := false
	if i < len(s) {
		if s[i] != ':' {
			return 0, false
		}
		i++
		if i+2 > len(s) || s[i] < '0' || s[i] > '9' || s[i+1] < '0' || s[i+1] > '9' {
			return 0, false
		}
		second = int(s[i]-'0')*10 + int(s[i+1]-'0')
		i += 2
		if i < len(s) {
			if s[i] != '.' {
				return 0, false
			}
			i++
			fracLen := len(s) - i
			if fracLen == 0 || fracLen > 9 {
				return 0, false
			}
			scale := int64(100_000)
			for j := 0; j < fracLen; j++ {
				ch := s[i+j]
				if ch < '0' || ch > '9' {
					return 0, false
				}
				d := int64(ch - '0')
				if scale > 0 {
					micros += d * scale
					scale /= 10
				} else if d != 0 {
					nonZeroSubMicro = true
				}
			}
		}
	}

	if hour == 24 {
		if minute != 0 || second != 0 || micros != 0 || nonZeroSubMicro {
			return 0, false
		}
		return maxPGTimeMicros, true
	}
	if hour > 23 || minute > 59 || second > 59 {
		return 0, false
	}
	return (int64(hour)*3600+int64(minute)*60+int64(second))*1_000_000 + micros, true
}

func parsePGUUIDText(raw []byte, out *[16]byte) bool {
	s := trimASCIIBytes(raw)
	if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
		s = s[1 : len(s)-1]
	}
	switch len(s) {
	case 32:
		for i := range 16 {
			hi, ok1 := hexNibble(s[2*i])
			lo, ok2 := hexNibble(s[2*i+1])
			if !ok1 || !ok2 {
				return false
			}
			out[i] = hi<<4 | lo
		}
		return true
	case 36:
		if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
			return false
		}
		srcIdx := 0
		for i := range 16 {
			if srcIdx == 8 || srcIdx == 13 || srcIdx == 18 || srcIdx == 23 {
				srcIdx++
			}
			hi, ok1 := hexNibble(s[srcIdx])
			lo, ok2 := hexNibble(s[srcIdx+1])
			if !ok1 || !ok2 {
				return false
			}
			out[i] = hi<<4 | lo
			srcIdx += 2
		}
		return true
	default:
		return false
	}
}

func isCanonicalLowerUUID(raw []byte) bool {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return false
	}
	for i, b := range raw {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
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

func isPGWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\v'
}

func trimASCIIBytes(raw []byte) []byte {
	start := 0
	for start < len(raw) && isPGWhitespace(raw[start]) {
		start++
	}
	end := len(raw)
	for end > start && isPGWhitespace(raw[end-1]) {
		end--
	}
	return raw[start:end:end]
}

func isPGInfinity(trimmed []byte) bool {
	s := byteview.String(trimmed)
	return strings.EqualFold(s, "infinity") ||
		strings.EqualFold(s, "-infinity") ||
		strings.EqualFold(s, "+infinity")
}
