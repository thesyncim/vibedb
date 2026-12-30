package pgwire

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/thesyncim/vibekit/pgv3enc"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// randomCell returns a cell a column of type oid may hold, or now and then one
// it may not.
func randomCell(rng *rand.Rand, oid int32) query.Cell {
	spelled := func(s string) query.Cell {
		cell, err := query.ParseJSONCell([]byte(s))
		if err != nil {
			panic(fmt.Sprintf("%s: %v", s, err))
		}
		return cell
	}
	text := func(s string) query.Cell {
		quoted, _ := json.Marshal(s)
		return spelled(string(quoted))
	}
	integer := func() int64 {
		v := int64(rng.Uint64() >> rng.IntN(64))
		if rng.IntN(2) == 0 {
			v = -v
		}
		return v
	}
	pick := func(s ...string) string { return s[rng.IntN(len(s))] }
	switch n := rng.IntN(24); {
	case n == 2:
		return query.Cell{}
	case n == 0:
		return spelled("null")
	case n == 1:
		oid = 0
	}
	when := time.Date(rng.IntN(9999)+1, time.Month(rng.IntN(12)+1), rng.IntN(31)+1, rng.IntN(24), rng.IntN(60), rng.IntN(60), rng.IntN(1e6)*1000, time.UTC)
	fraction := pick("", "", ".5", ".120", ".123456", ".1234567", ".000001", ".000000", ".")
	switch oid {
	case oidInt2, oidInt4, oidInt8:
		if oid != oidInt8 && rng.IntN(4) != 0 {
			return query.Int64Cell(int64(int16(integer())))
		}
		return query.Int64Cell(integer())
	case oidFloat8:
		switch rng.IntN(3) {
		case 0:
			return query.Int64Cell(integer())
		case 1:
			return query.FloatSpellingCell(math.Float64frombits(rng.Uint64()), []byte("1.5"))
		}
		return spelled(strconv.FormatFloat(rng.NormFloat64(), 'f', rng.IntN(9), 64))
	case oidBool:
		return query.BoolCell(rng.IntN(2) == 0)
	case oidText, oidVarchar, oidName, oidBPChar, oidJSON, oidJSONB:
		if n := rng.IntN(4); n == 0 && (oid == oidJSON || oid == oidJSONB) {
			return spelled(pick(`{"a":[1,2]}`, `[]`, `true`, `1e5`, `-1.25E-3`, `12`, `null`, `{"k":"\u00e9"}`))
		}
		return text(pick("", "plain", "caf\u00e9 \"hi\"\n", "a longer value that has no escapes", "\\x"))
	case oidDate:
		return text(when.Format("2006-01-02") + pick("", "", " ", "T10:11:12Z", "x"))
	case oidTime:
		return text(when.Format("15:04:05") + fraction)
	case oidTimetz:
		return text(when.Format("15:04:05") + fraction + pick("+00", "-07", "+05:30", "Z"))
	case oidTimestamp, oidTimestamptz:
		return text(pick("", "", "", " ") + when.Format(pick("2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02", "2006-02-31 15:04:05")) +
			fraction + pick("", "", "Z", "Z", "z", "+00", "-07", "+05:30", "+15:59:59", "x"))
	case oidInterval:
		return text(pick("1 day", "2 years 3 mons -4 days 05:06:07.89", "-00:00:01", "0", "soon"))
	case oidUUID:
		return text(pick("550e8400-e29b-41d4-a716-446655440000", "550E8400E29B41D4A716446655440000", "550e8400"))
	case oidBytea:
		return text(pick("\\x", "\\xdeadBEEF", "\\xabc", "raw bytes", "", "\\x0g"))
	case oidNumeric:
		number := strconv.FormatInt(integer(), 10) + pick("", "", ".5", ".000", ".00012300", "e5", "E-12", "e+300", ".25e40")
		switch rng.IntN(3) {
		case 0:
			return text(pick(number, number, "NaN", " 1.5 ", "1e99999"))
		case 1:
			return query.Int64Cell(integer())
		}
		return spelled(number)
	}
	return text("neither a number nor a date")
}

// Rows are encoded or refused; a refused row leaves nothing behind, one that
// admits let through is never refused, and an encoded one reads back as its
// cells.
func FuzzRowEncoder(f *testing.F) {
	for seed := range uint64(64) {
		f.Add(seed)
	}
	types := []columnType{
		typeJSON, typeJSONB, typeInt2, typeInt4, typeInt8, typeFloat8, typeBool, typeText, typeVarchar, typeName,
		typeBPChar, typeDate, typeTime, typeTimestamp, typeTimestamptz, typeInterval, typeTimetz, typeUUID, typeBytea, typeNumeric,
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 0))
		var e rowEncoder
		cols := make([]column, 1+rng.IntN(6))
		formats := make([]int16, len(cols))
		for i := range cols {
			cols[i].typ, formats[i] = types[rng.IntN(len(types))], int16(rng.IntN(2))
		}
		if len(formats) == 1 {
			formats = formats[:rng.IntN(2)]
		}
		e.reset(cols, formats)
		rows := 1 + rng.IntN(50)
		for i := range e.cols {
			e.cols[i].cells = make([]query.Cell, rows)
			for j := range rows {
				e.cols[i].cells[j] = randomCell(rng, cols[i].typ.oid)
			}
		}
		limit := 1 + rng.IntN(2000)
		var out []byte
		for at := 0; at < rows; {
			from, before := at, len(out)
			var chunk []byte
			var err error
			chunk, at, err = e.appendRows(nil, from, rows, limit)
			if err == nil && at == from {
				t.Fatal("no row encoded")
			}
			out = append(out, chunk...)
			if err != nil {
				if e.admits(at, at+1) {
					for i := range e.cols {
						t.Logf("operation %d on %v", e.cols[i].op, e.cols[i].cells[at])
					}
					t.Fatalf("row %d was admitted and refused: %v", at, err)
				}
				at++
			}
			for rest := out[before:]; len(rest) != 0; from++ {
				size := 1 + int(binary.BigEndian.Uint32(rest[1:]))
				fields := decodeSingleDataRowFrame(t, rest[:size])
				rest = rest[size:]
				for i := range cols {
					checkField(t, cols[i].typ.oid, formatFor(formats, i), &e.cols[i].cells[from], fields[i])
				}
			}
		}
	})
}

// checkField compares an encoded value with the cell by way of the standard
// library, for the types it can spell.
func checkField(t *testing.T, oid int32, format int16, cell *query.Cell, got []byte) {
	t.Helper()
	if cell.IsNull() != (got == nil) {
		t.Fatalf("%v is sent as %q", cell, got)
	}
	if got == nil {
		return
	}
	var want []byte
	switch oid {
	case oidInt2, oidInt4, oidInt8:
		v, _ := cell.Int64()
		switch {
		case format == formatText:
			want = strconv.AppendInt(nil, v, 10)
		case oid == oidInt2:
			want = binary.BigEndian.AppendUint16(nil, uint16(v))
		case oid == oidInt4:
			want = binary.BigEndian.AppendUint32(nil, uint32(v))
		default:
			want = binary.BigEndian.AppendUint64(nil, uint64(v))
		}
	case oidFloat8:
		v, _ := cell.Float64()
		if format == formatText {
			read, err := strconv.ParseFloat(string(got), 64)
			if err != nil || read != v && v == v {
				t.Fatalf("float8 %v is sent as %q", v, got)
			}
			return
		}
		want = binary.BigEndian.AppendUint64(nil, math.Float64bits(v))
	case oidText, oidVarchar, oidName, oidBPChar:
		text, _ := cell.Text()
		want = []byte(text)
	case oidTimestamp, oidTimestamptz:
		text, _ := cell.Text()
		at, err := time.Parse(time.RFC3339Nano, text)
		if oid == oidTimestamptz && (err != nil || len(text) > len("2006-01-02T15:04:05.123456Z")) {
			return
		}
		if at = at.UTC(); format == formatText {
			want = at.AppendFormat(nil, "2006-01-02 15:04:05.999999+00")
		} else {
			want = binary.BigEndian.AppendUint64(nil, uint64(at.UnixMicro()-pgEpochUnix*1e6))
		}
		if oid == oidTimestamp {
			// The general parser reads what the encoder's direct path does.
			us, ok := pgv3enc.ParsePGTimestampMicros([]byte(text), false)
			if !ok {
				return
			}
			want = binary.BigEndian.AppendUint64(nil, uint64(us))
			if format == formatText {
				want = time.UnixMicro(us+pgEpochUnix*1e6).UTC().AppendFormat(nil, "2006-01-02 15:04:05.999999")
			}
		}
	case oidDate:
		text, _ := cell.Text()
		days, ok := pgv3enc.ParsePGDateDays([]byte(text))
		if !ok || format == formatText {
			return
		}
		want = binary.BigEndian.AppendUint32(nil, uint32(days))
	case oidNumeric:
		if format == formatText {
			return
		}
		number, err := pgv3enc.AppendNumericBinary(nil, numericSpelling(cell, nil))
		if err != nil {
			t.Fatalf("numeric %v is sent as %x but does not parse: %v", cell, got, err)
		}
		want = number
	case oidBytea:
		text, _ := cell.Text()
		raw := []byte(text)
		if digits, ok := strings.CutPrefix(text, "\\x"); ok {
			if decoded, err := hex.DecodeString(digits); err == nil {
				raw = decoded
			}
		}
		if want = raw; format == formatText {
			want, got = fmt.Appendf(nil, "\\x%x", raw), bytes.ToLower(got)
		}
	case oidUUID:
		if format == formatText {
			return
		}
		text, _ := cell.Text()
		want, _ = hex.DecodeString(strings.ReplaceAll(text, "-", ""))
	default:
		return
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("type %d format %d: %v is sent as %q, want %q", oid, format, cell, got, want)
	}
}
