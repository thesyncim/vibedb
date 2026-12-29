package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibekit/fastconv"
)

func TestCopyStageSWARParityAndFuzz(t *testing.T) {
	t.Run("swarMatchByte_CarryFree", func(t *testing.T) {
		var buf [8]byte
		for b := range 256 {
			target := byte(b)
			// Fill all 8 lanes with target to trigger every possible borrow/carry.
			for i := range 8 {
				buf[i] = target
			}
			w := binary.LittleEndian.Uint64(buf[:])
			got := fastconv.SWARMatchByte(w, target)
			if got != 0x8080808080808080 {
				t.Fatalf("all-match target=%d got=0x%016x", target, got)
			}
			for lane := range 8 {
				for i := range 8 {
					buf[i] = target ^ 1
				}
				buf[lane] = target
				if lane+1 < 8 {
					buf[lane+1] = target ^ 1
				}
				w = binary.LittleEndian.Uint64(buf[:])
				want := uint64(0x80) << (lane * 8)
				if got = fastconv.SWARMatchByte(w, target); got != want {
					t.Fatalf("target=%d lane=%d got=0x%016x want=0x%016x", target, lane, got, want)
				}
			}
		}
	})

	t.Run("SWARScanners_10kFuzz", func(t *testing.T) {
		rng := rand.New(rand.NewSource(42))
		alphabet := []byte("abcd0123\t,\n\r\\\"'x")
		for iter := range 10000 {
			n := rng.Intn(80)
			buf := make([]byte, n)
			for i := range n {
				buf[i] = alphabet[rng.Intn(len(alphabet))]
			}
			delim := byte('\t')
			if iter&1 == 1 {
				delim = ','
			}
			// bytes.IndexByte newline reference check
			if got := bytes.IndexByte(buf, '\n'); got < -1 {
				t.Fatalf("iter=%d newline got=%d buf=%q", iter, got, buf)
			}
			// swarFindTextDelimOrEscape
			wantDE := -1
			for i, c := range buf {
				if c == delim || c == '\\' {
					wantDE = i
					break
				}
			}
			if got := swarFindAny2(buf, delim, '\\'); got != wantDE {
				t.Fatalf("iter=%d delimOrEsc got=%d want=%d", iter, got, wantDE)
			}
			// swarFindAny4 (text special)
			wantTS := -1
			for i, c := range buf {
				if c == delim || c == '\\' || c == '\n' || c == '\r' {
					wantTS = i
					break
				}
			}
			if got := swarFindAny4(buf, delim, '\\', '\n', '\r'); got != wantTS {
				t.Fatalf("iter=%d textSpecial got=%d want=%d", iter, got, wantTS)
			}
			// swarFindCSVSpecial
			quote, esc := byte('"'), byte('"')
			if iter%3 == 0 {
				esc = '\\'
			}
			wantCS := -1
			for i, c := range buf {
				if c == delim || c == quote || c == esc || c == '\n' || c == '\r' {
					wantCS = i
					break
				}
			}
			if got := swarFindCSVSpecial(buf, delim, quote, esc); got != wantCS {
				t.Fatalf("iter=%d csvSpecial got=%d want=%d", iter, got, wantCS)
			}
			// swarFindCSVRecord vs scalar reference
			wantCR := -1
			inQ, atStart := false, true
			for i := 0; i < len(buf); {
				c := buf[i]
				if inQ {
					if c == esc {
						if esc == quote {
							if i+1 < len(buf) {
								if buf[i+1] == quote {
									i += 2
									continue
								}
								inQ = false
								i++
								continue
							}
							break
						}
						if i+1 < len(buf) {
							i += 2
							continue
						}
						break
					}
					if c == quote {
						inQ = false
					}
					i++
					continue
				}
				if atStart && c == quote {
					inQ, atStart = true, false
					i++
					continue
				}
				if c == '\n' {
					wantCR = i
					break
				}
				atStart = c == ','
				i++
			}
			if got := swarFindCSVRecord(buf, ',', quote, esc); got != wantCR {
				t.Fatalf("iter=%d csvRecord got=%d want=%d esc=%q buf=%q", iter, got, wantCR, esc, buf)
			}
		}
	})

	t.Run("isEightDigits_isFourDigits_ExhaustiveLaneCheck", func(t *testing.T) {
		// Verify zero false positives and zero false negatives across all 256
		// byte values in every lane, including borrow/carry adjacent pairs.
		var buf8 [8]byte
		for lane := range 8 {
			for b := range 256 {
				for i := range 8 {
					buf8[i] = '5'
				}
				buf8[lane] = byte(b)
				w := binary.LittleEndian.Uint64(buf8[:])
				want := b >= '0' && b <= '9'
				if got := fastconv.SWARIs8Digits(w); got != want {
					t.Fatalf("isEightDigits lane=%d byte=0x%02x got=%v want=%v", lane, b, got, want)
				}
			}
		}
		var buf4 [4]byte
		for lane := range 4 {
			for b := range 256 {
				for i := range 4 {
					buf4[i] = '5'
				}
				buf4[lane] = byte(b)
				w := binary.LittleEndian.Uint32(buf4[:])
				want := b >= '0' && b <= '9'
				if got := fastconv.SWARIs4Digits(w); got != want {
					t.Fatalf("isFourDigits lane=%d byte=0x%02x got=%v want=%v", lane, b, got, want)
				}
			}
		}
		// Verify borrow interaction: '0'-1 in lane 0 followed by '0' in lane 1.
		bad := []byte("00000000")
		bad[0] = '/'
		if fastconv.SWARIs8Digits(binary.LittleEndian.Uint64(bad)) {
			t.Fatal("isEightDigits falsely accepted leading '/'")
		}
		if got, ok := fastconv.SWARParse8DigitsLE(binary.LittleEndian.Uint64([]byte("12345678"))); !ok || got != 12345678 {
			t.Fatalf("parseEightDigits got=%d ok=%v want=12345678", got, ok)
		}
		if got, ok := fastconv.SWARParse4DigitsLE(binary.LittleEndian.Uint32([]byte("9042"))); !ok || got != 9042 {
			t.Fatalf("parseFourDigits got=%d ok=%v want=9042", got, ok)
		}
	})

	t.Run("swarFindTextEscape_10kFuzz", func(t *testing.T) {
		rng := rand.New(rand.NewSource(777))
		alphabet := []byte("abcd0123\x00\x01\x07\b\t\n\v\f\r\x0e\x1f\\|")
		for iter := range 10000 {
			n := rng.Intn(80)
			buf := make([]byte, n)
			for i := range n {
				buf[i] = alphabet[rng.Intn(len(alphabet))]
			}
			delim := byte('\t')
			switch iter % 4 {
			case 1:
				delim = '|'
			case 2:
				delim = 0x01
			case 3:
				delim = 0x0e
			}
			wantTE := -1
			for i, c := range buf {
				if c == '\\' || c == delim || (c >= '\b' && c <= '\r') {
					wantTE = i
					break
				}
			}
			if got := swarFindTextEscape(buf, delim); got != wantTE {
				t.Fatalf("iter=%d delim=0x%02x got=%d want=%d buf=%q", iter, delim, got, wantTE, buf)
			}
		}
	})

	t.Run("appendInt64Fast_EdgeAnd10kFuzz", func(t *testing.T) {
		edges := []int64{
			0, 1, -1, 9, -9, 10, -10, 99, -99, 100, -100,
			999, -999, 1000, -1000, 9999, -9999, 10000, -10000,
			99999999, -99999999, 100000000, -100000000,
			math.MaxInt32, math.MinInt32, math.MaxInt64, math.MinInt64,
		}
		var got, want []byte
		for _, v := range edges {
			got = fastconv.AppendInt64(got[:0], v)
			want = strconv.AppendInt(want[:0], v, 10)
			if !bytes.Equal(got, want) {
				t.Fatalf("edge %d: got=%q want=%q", v, got, want)
			}
		}
		rng := rand.New(rand.NewSource(888))
		for range 10000 {
			v := int64(rng.Uint64())
			got = fastconv.AppendInt64(got[:0], v)
			want = strconv.AppendInt(want[:0], v, 10)
			if !bytes.Equal(got, want) {
				t.Fatalf("fuzz %d: got=%q want=%q", v, got, want)
			}
		}
	})

	t.Run("appendPGTimestampMicrosCached_Parity", func(t *testing.T) {
		var cache pgTimestampCache
		var raw8 [8]byte
		samples := []int64{
			821795696000000,
			821795696123456, // same second, fractional
			821795696999999, // same second, max frac
			821795697000000, // next second, same day
			821795700500000, // same day, diff second
			821882096000000, // next day
			-1,              // pre-2000 negative
			-86_400_000_000, // prev day
			-86_400_000_000 + 500000,
		}
		var got, want []byte
		for _, us := range samples {
			binary.BigEndian.PutUint64(raw8[:], uint64(us))
			for _, withTZ := range []bool{false, true} {
				var err1, err2 error
				got, err1 = appendPGTimestampMicrosCached(got[:0], raw8[:], withTZ, &cache)
				want, err2 = appendPGTimestampMicrosDirect(want[:0], raw8[:], withTZ)
				if (err1 != nil) != (err2 != nil) || !bytes.Equal(got, want) {
					t.Fatalf("us=%d withTZ=%v got=(%q,%v) want=(%q,%v)", us, withTZ, got, err1, want, err2)
				}
			}
		}
	})

	t.Run("parseInt64Fast_EdgeAnd10kFuzz", func(t *testing.T) {
		edges := []string{
			"", "+", "-", " ", " 1", "1 ", "1a", "0", "-0", "+0", "00000",
			"000000000000000000000001", "-000000000000000000000001",
			"999999999999999999", "-999999999999999999",
			"9223372036854775807", "+9223372036854775807", "-9223372036854775808",
			"9223372036854775808", "-9223372036854775809",
			"10000000000000000000", "-10000000000000000000",
			"99999999999999999999999", "1_000",
		}
		for _, s := range edges {
			want, wantErr := strconv.ParseInt(s, 10, 64)
			got, gotOK := parseInt64SWAR([]byte(s))
			if gotOK != (wantErr == nil) || (gotOK && got != want) {
				t.Fatalf("edge %q: got=(%d,%v) want=(%d,%v)", s, got, gotOK, want, wantErr == nil)
			}
		}
		rng := rand.New(rand.NewSource(101))
		for range 10000 {
			var v int64
			switch rng.Intn(4) {
			case 0:
				v = rng.Int63()
			case 1:
				v = -rng.Int63()
			case 2:
				v = int64(rng.Int31())
			default:
				v = int64(rng.Uint64())
			}
			s := strconv.FormatInt(v, 10)
			if rng.Intn(10) == 0 && v >= 0 {
				s = "+" + s
			}
			got, ok := parseInt64SWAR([]byte(s))
			if !ok || got != v {
				t.Fatalf("fuzz %q: got=(%d,%v) want=%d", s, got, ok, v)
			}
		}
	})

	t.Run("parseFloat64Fast_BitExactEdgeAnd10kFuzz", func(t *testing.T) {
		edges := []string{
			"", "+", "-", ".", "+.", "-.", "e1", "1e", "1e+", "1e-", "1.2.3",
			"0", "-0", "+0", "0.0", "-0.0", "0.000000", "-0.0e10",
			"00000000000000000000000000000000000000000000000001.5",
			"1", "-1", "3.141592653589793", "123456789012345", "123456789012345e22",
			"123456789012345e-22", "1234567890123456", "123456789012345.0",
			"1e22", "1e23", "1e-22", "1e-23", "1e308", "1e-308", "5e-324",
			"1.7976931348623157e+308", "2.2250738585072014e-308",
			"0x1.8p3", "NaN", "Inf", "+Inf", "-Inf", "inf", "nan",
			"1e99999999999", "0.00000000000000000000000001", " 1.5", "1.5 ",
		}
		for _, s := range edges {
			want, wantErr := strconv.ParseFloat(s, 64)
			got, gotOK := parseFloat64Fast([]byte(s))
			if gotOK != (wantErr == nil) {
				t.Fatalf("edge %q: ok=%v wantOK=%v", s, gotOK, wantErr == nil)
			}
			if gotOK && !(math.IsNaN(got) && math.IsNaN(want)) && math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("edge %q: got=%x (%v) want=%x (%v)", s, math.Float64bits(got), got, math.Float64bits(want), want)
			}
		}
		rng := rand.New(rand.NewSource(202))
		for range 10000 {
			mant := rng.Int63n(999_999_999_999_999)
			exp := rng.Intn(61) - 30
			neg := rng.Intn(2) == 1
			var buf bytes.Buffer
			if neg {
				buf.WriteByte('-')
			}
			ms := strconv.FormatInt(mant, 10)
			if len(ms) > 1 && rng.Intn(2) == 0 {
				dot := 1 + rng.Intn(len(ms)-1)
				buf.WriteString(ms[:dot])
				buf.WriteByte('.')
				buf.WriteString(ms[dot:])
			} else {
				buf.WriteString(ms)
			}
			if rng.Intn(2) == 0 {
				buf.WriteByte('e')
				buf.WriteString(strconv.Itoa(exp))
			}
			b := buf.Bytes()
			want, wantErr := strconv.ParseFloat(string(b), 64)
			got, gotOK := parseFloat64Fast(b)
			if gotOK != (wantErr == nil) || (gotOK && math.Float64bits(got) != math.Float64bits(want)) {
				t.Fatalf("fuzz %q: got=(%x,%v) want=(%x,%v)", b, math.Float64bits(got), gotOK, math.Float64bits(want), wantErr == nil)
			}
		}
	})

	t.Run("DirectTimestampAndDate_ParityAnd10kFuzz", func(t *testing.T) {
		var raw8 [8]byte
		var raw4 [4]byte
		tsEdges := []int64{
			minISOTimestampMicros,
			minISOTimestampMicros + 1,
			minISOTimestampMicros - 1, // BC year rejected
			maxISOTimestampMicros,
			maxISOTimestampMicros - 1,
			maxISOTimestampMicros + 1, // year 10000 rejected
			math.MinInt64,
			math.MaxInt64,
			0,  // 2000-01-01 00:00:00
			-1, // 1999-12-31 23:59:59.999999
			-86_400_000_000,
			-pgEpochUnix * 1_000_000,   // 1970-01-01 00:00:00
			-pgEpochUnix*1_000_000 - 1, // 1969-12-31 23:59:59.999999
			(time.Date(1900, 2, 28, 23, 59, 59, 500000000, time.UTC).Unix() - pgEpochUnix) * 1_000_000,
			(time.Date(2000, 2, 29, 12, 34, 56, 123456000, time.UTC).Unix() - pgEpochUnix) * 1_000_000,
			(time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC).Unix() - pgEpochUnix) * 1_000_000,
			100000, 120000, 123000, 123400, 123450, 123456, 1,
		}
		for _, us := range tsEdges {
			binary.BigEndian.PutUint64(raw8[:], uint64(us))
			for _, withTZ := range []bool{false, true} {
				var bs boundValueSlot
				var refBuf, gotBuf []byte
				_, refErr := bindBinaryTimestamp(raw8[:], withTZ, &bs, &refBuf)
				var gotErr error
				gotBuf, gotErr = appendPGTimestampMicrosDirect(gotBuf, raw8[:], withTZ)
				if (gotErr != nil) != (refErr != nil) {
					t.Fatalf("us=%d withTZ=%v err mismatch: got=%v want=%v", us, withTZ, gotErr, refErr)
				}
				if gotErr != nil && gotErr.Error() != refErr.Error() {
					t.Fatalf("us=%d withTZ=%v err text mismatch: got=%q want=%q", us, withTZ, gotErr.Error(), refErr.Error())
				}
				if gotErr == nil && !bytes.Equal(gotBuf, refBuf) {
					t.Fatalf("us=%d withTZ=%v got=%q want=%q", us, withTZ, gotBuf, refBuf)
				}
			}
		}
		// Bad length check.
		if _, err := appendPGTimestampMicrosDirect(nil, raw8[:7], false); err == nil {
			t.Fatal("expected bad length error for timestamp")
		}
		if _, err := appendPGDateDaysDirect(nil, raw4[:3]); err == nil {
			t.Fatal("expected bad length error for date")
		}
		// Date edges.
		dateEdges := []int32{minISODateDays, minISODateDays - 1, maxISODateDays, maxISODateDays + 1, math.MinInt32, math.MaxInt32, 0, -1, -10957, -10958, 59, 8825}
		for _, d := range dateEdges {
			binary.BigEndian.PutUint32(raw4[:], uint32(d))
			var bs boundValueSlot
			var refBuf, gotBuf []byte
			_, refErr := bindBinaryDate(raw4[:], &bs, &refBuf)
			var gotErr error
			gotBuf, gotErr = appendPGDateDaysDirect(gotBuf, raw4[:])
			if (gotErr != nil) != (refErr != nil) {
				t.Fatalf("day=%d err mismatch: got=%v want=%v", d, gotErr, refErr)
			}
			if gotErr == nil && !bytes.Equal(gotBuf, refBuf) {
				t.Fatalf("day=%d got=%q want=%q", d, gotBuf, refBuf)
			}
		}
		// 10,000 random valid timestamps & dates.
		rng := rand.New(rand.NewSource(303))
		span := maxISOTimestampMicros - minISOTimestampMicros + 1
		dateSpan := int64(maxISODateDays - minISODateDays + 1)
		for range 10000 {
			us := minISOTimestampMicros + rng.Int63n(span/4)*4 + rng.Int63n(4)
			binary.BigEndian.PutUint64(raw8[:], uint64(us))
			withTZ := rng.Intn(2) == 1
			var bs boundValueSlot
			var refBuf, gotBuf []byte
			if _, err := bindBinaryTimestamp(raw8[:], withTZ, &bs, &refBuf); err != nil {
				t.Fatalf("ref err for %d: %v", us, err)
			}
			gotBuf, err := appendPGTimestampMicrosDirect(gotBuf, raw8[:], withTZ)
			if err != nil || !bytes.Equal(gotBuf, refBuf) {
				t.Fatalf("fuzz us=%d withTZ=%v got=%q err=%v want=%q", us, withTZ, gotBuf, err, refBuf)
			}
			d := minISODateDays + int32(rng.Int63n(dateSpan))
			binary.BigEndian.PutUint32(raw4[:], uint32(d))
			refBuf, gotBuf = refBuf[:0], gotBuf[:0]
			if _, err := bindBinaryDate(raw4[:], &bs, &refBuf); err != nil {
				t.Fatalf("ref date err for %d: %v", d, err)
			}
			gotBuf, err = appendPGDateDaysDirect(gotBuf, raw4[:])
			if err != nil || !bytes.Equal(gotBuf, refBuf) {
				t.Fatalf("fuzz day=%d got=%q err=%v want=%q", d, gotBuf, err, refBuf)
			}
		}
	})

	t.Run("ChunkBoundarySplits_1to64", func(t *testing.T) {
		specs := []CopyStageColumnSpec{
			CopyStageColInt64(64),
			CopyStageColFloat64(),
			CopyStageColBool(),
			CopyStageColText(),
			CopyStageColTimestamptz(),
		}
		textBuf := []byte(
			"id\tval\tflag\tlabel\tts\r\n" +
				"9223372036854775807\t3.141592653589793\tt\talpha\\tbeta\\n\\x41\t2026-01-15T12:34:56Z\r\n" +
				"-9223372036854775808\t-0.0\tf\t\\N\t1969-12-31T23:59:59.123456Z\n" +
				"1\t\\N\t\\N\t\t2000-02-29T00:00:00Z\n" +
				"\\.\n",
		)
		csvBuf := []byte(
			"id,val,flag,label,ts\r\n" +
				"9223372036854775807,3.141592653589793,true,\"line1\n\"\"quoted\"\",ok\",2026-01-15T12:34:56Z\r\n" +
				"-9223372036854775808,-0.0,false,,1969-12-31T23:59:59.123456Z\n" +
				"1,,,\"\",2000-02-29T00:00:00Z\n",
		)
		_, _, binBuf := buildCopyStageBenchPayloads(17)

		runSplit := func(name string, format CopyStageFormat, header bool, payload []byte, wantRows int64) {
			var wantHash []byte
			for step := 1; step <= 64; step++ {
				stage, err := NewCopyColumnarStage(specs, CopyStageOptions{
					Format:    format,
					Header:    header,
					BatchRows: 5,
				})
				if err != nil {
					t.Fatal(err)
				}
				var got bytes.Buffer
				onBatch := func(cols []CopyColumnSlab, rows int) error {
					for r := range rows {
						for c := range cols {
							if cols[c].IsNull(r) {
								got.WriteString("<N>|")
								continue
							}
							switch cols[c].Kind {
							case CopyStageInt64:
								fmt.Fprintf(&got, "%d|", cols[c].Ints[r])
							case CopyStageFloat64:
								fmt.Fprintf(&got, "%x|", math.Float64bits(cols[c].Floats[r]))
							case CopyStageBool:
								fmt.Fprintf(&got, "%v|", cols[c].Bools[r])
							case CopyStageBytes:
								fmt.Fprintf(&got, "%q|", cols[c].BytesAt(r))
							}
						}
						got.WriteByte('\n')
					}
					return nil
				}
				for off := 0; off < len(payload); off += step {
					end := min(off+step, len(payload))
					if err := stage.Feed(payload[off:end], onBatch); err != nil {
						t.Fatalf("%s step=%d Feed: %v", name, step, err)
					}
				}
				if err := stage.Finish(onBatch); err != nil {
					t.Fatalf("%s step=%d Finish: %v", name, step, err)
				}
				if stage.RowsDecoded() != wantRows {
					t.Fatalf("%s step=%d rows=%d want=%d", name, step, stage.RowsDecoded(), wantRows)
				}
				if step == 1 {
					wantHash = append([]byte(nil), got.Bytes()...)
				} else if !bytes.Equal(got.Bytes(), wantHash) {
					t.Fatalf("%s step=%d output mismatch:\ngot:\n%s\nwant:\n%s", name, step, got.Bytes(), wantHash)
				}
			}
		}
		runSplit("TEXT", CopyStageText, true, textBuf, 3)
		runSplit("CSV", CopyStageCSV, true, csvBuf, 3)
		runSplit("BINARY", CopyStageBinary, false, binBuf, 17)
	})
}

func TestCopyStageSWARZeroAllocsWarm(t *testing.T) {
	intRaw := []byte("-987654321012345")
	fltRaw := []byte("12345.678901")
	textLine := []byte("12345\t99.25\ttrue\titem_alpha_012345\t2026-01-15T12:34:56Z\n")
	csvLine := []byte("12345,99.25,true,item_alpha_012345,2026-01-15T12:34:56Z\n")
	var raw8 [8]byte
	var raw4 [4]byte
	binary.BigEndian.PutUint64(raw8[:], uint64(821795696123456))
	binary.BigEndian.PutUint32(raw4[:], uint32(9511))
	tsBuf := make([]byte, 0, 32)
	dtBuf := make([]byte, 0, 16)

	checkZero := func(name string, fn func()) {
		if allocs := testing.AllocsPerRun(200, fn); allocs != 0 {
			t.Fatalf("%s warm allocs=%v, want 0", name, allocs)
		}
	}
	intBuf := make([]byte, 0, 32)
	var tsCache pgTimestampCache
	checkZero("appendInt64Fast", func() {
		intBuf = fastconv.AppendInt64(intBuf[:0], -987654321012345)
	})
	checkZero("swarFindTextEscape", func() {
		if idx := swarFindTextEscape(textLine, '\t'); idx != 5 {
			t.Fatalf("idx=%d", idx)
		}
	})
	checkZero("appendPGTimestampMicrosCached", func() {
		var err error
		tsBuf, err = appendPGTimestampMicrosCached(tsBuf[:0], raw8[:], true, &tsCache)
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("parseInt64Fast", func() {
		if v, ok := parseInt64SWAR(intRaw); !ok || v != -987654321012345 {
			t.Fatal("bad int")
		}
	})
	checkZero("parseFloat64Fast", func() {
		if v, ok := parseFloat64Fast(fltRaw); !ok || v != 12345.678901 {
			t.Fatal("bad float")
		}
	})
	checkZero("appendPGTimestampMicrosDirect", func() {
		var err error
		tsBuf, err = appendPGTimestampMicrosDirect(tsBuf[:0], raw8[:], true)
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("appendPGDateDaysDirect", func() {
		var err error
		dtBuf, err = appendPGDateDaysDirect(dtBuf[:0], raw4[:])
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("swarFindTextSpecial", func() {
		if idx := swarFindAny4(textLine, '\t', '\\', '\n', '\r'); idx != 5 {
			t.Fatalf("idx=%d", idx)
		}
	})
	checkZero("swarFindCSVSpecial", func() {
		if idx := swarFindCSVSpecial(csvLine, ',', '"', '"'); idx != 5 {
			t.Fatalf("idx=%d", idx)
		}
	})
	checkZero("swarFindCSVRecord", func() {
		if idx := swarFindCSVRecord(csvLine, ',', '"', '"'); idx != len(csvLine)-1 {
			t.Fatalf("idx=%d", idx)
		}
	})

	// Full batch warm zero-alloc check across TEXT, CSV, and BINARY.
	specs := []CopyStageColumnSpec{
		CopyStageColInt64(64),
		CopyStageColFloat64(),
		CopyStageColBool(),
		CopyStageColText(),
		CopyStageColTimestamptz(),
	}
	textBuf, csvBuf, binBuf := buildCopyStageBenchPayloads(CopyStageBatchRows)
	for _, tc := range []struct {
		name string
		fmt  CopyStageFormat
		data []byte
	}{
		{"StageTEXT", CopyStageText, textBuf},
		{"StageCSV", CopyStageCSV, csvBuf},
		{"StageBINARY", CopyStageBinary, binBuf},
	} {
		stage, err := NewCopyColumnarStage(specs, CopyStageOptions{Format: tc.fmt, BatchRows: CopyStageBatchRows})
		if err != nil {
			t.Fatal(err)
		}
		onBatch := func(_ []CopyColumnSlab, _ int) error { return nil }
		checkZero(tc.name, func() {
			stage.Reset()
			if err := stage.Feed(tc.data, onBatch); err != nil {
				t.Fatal(err)
			}
			if err := stage.Finish(onBatch); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func BenchmarkCopyStageCodecs(b *testing.B) {
	var raw8 [8]byte
	binary.BigEndian.PutUint64(raw8[:], uint64(821795696123456))
	b.Run("Timestamp/Legacy_bindBinaryTimestamp", func(b *testing.B) {
		var bs boundValueSlot
		dst := make([]byte, 0, 32)
		for b.Loop() {
			if _, err := bindBinaryTimestamp(raw8[:], true, &bs, &dst); err != nil {
				b.Fatal(err)
			}
			dst = dst[:0]
		}
	})
	b.Run("Timestamp/Direct_appendPGTimestampMicrosDirect", func(b *testing.B) {
		dst := make([]byte, 0, 32)
		var err error
		for b.Loop() {
			dst, err = appendPGTimestampMicrosDirect(dst[:0], raw8[:], true)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Timestamp/Cached_appendPGTimestampMicrosCached", func(b *testing.B) {
		var cache pgTimestampCache
		dst := make([]byte, 0, 32)
		var err error
		for b.Loop() {
			dst, err = appendPGTimestampMicrosCached(dst[:0], raw8[:], true, &cache)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	appendSamples := []int64{42, 123456789, -987654321012, 1767225600000}
	b.Run("AppendInt64/Legacy_strconvAppendInt", func(b *testing.B) {
		dst := make([]byte, 0, 32)
		for b.Loop() {
			for _, v := range appendSamples {
				dst = strconv.AppendInt(dst[:0], v, 10)
			}
		}
	})
	b.Run("AppendInt64/Fast_appendInt64Fast", func(b *testing.B) {
		dst := make([]byte, 0, 32)
		for b.Loop() {
			for _, v := range appendSamples {
				dst = fastconv.AppendInt64(dst[:0], v)
			}
		}
	})

	intSamples := [][]byte{[]byte("42"), []byte("123456789"), []byte("-987654321012"), []byte("922337203685477580")}
	b.Run("ParseInt64/Legacy_strconvParseInt", func(b *testing.B) {
		var sink int64
		for b.Loop() {
			for _, s := range intSamples {
				v, err := strconv.ParseInt(string(s), 10, 64)
				if err != nil {
					b.Fatal(err)
				}
				sink += v
			}
		}
		_ = sink
	})
	b.Run("ParseInt64/Fast_parseInt64Fast", func(b *testing.B) {
		var sink int64
		for b.Loop() {
			for _, s := range intSamples {
				v, ok := parseInt64SWAR(s)
				if !ok {
					b.Fatal("bad")
				}
				sink += v
			}
		}
		_ = sink
	})

	fltSamples := [][]byte{[]byte("0.25"), []byte("123.75"), []byte("-42.125"), []byte("3.14159265358979")}
	b.Run("ParseFloat64/Legacy_strconvParseFloat", func(b *testing.B) {
		var sink float64
		for b.Loop() {
			for _, s := range fltSamples {
				v, err := strconv.ParseFloat(string(s), 64)
				if err != nil {
					b.Fatal(err)
				}
				sink += v
			}
		}
		_ = sink
	})
	b.Run("ParseFloat64/Fast_parseFloat64Fast", func(b *testing.B) {
		var sink float64
		for b.Loop() {
			for _, s := range fltSamples {
				v, ok := parseFloat64Fast(s)
				if !ok {
					b.Fatal("bad")
				}
				sink += v
			}
		}
		_ = sink
	})

	line := []byte("item_alpha_012345_long_payload_without_special_chars_until_here\trest\n")
	b.Run("ScanTextSpecial/ScalarByteLoop", func(b *testing.B) {
		var sink int
		for b.Loop() {
			for i, c := range line {
				if c == '\t' || c == '\\' || c == '\n' || c == '\r' {
					sink += i
					break
				}
			}
		}
		_ = sink
	})
	b.Run("ScanTextSpecial/SWAR", func(b *testing.B) {
		var sink int
		for b.Loop() {
			sink += swarFindAny4(line, '\t', '\\', '\n', '\r')
		}
		_ = sink
	})
}
