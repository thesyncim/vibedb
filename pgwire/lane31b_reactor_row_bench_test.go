package pgwire

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestLane31BReactorRingPeekPair(t *testing.T) {
	var r reactorRing
	if a, b := r.PeekPair(); a != nil || b != nil {
		t.Fatalf("empty ring PeekPair = (%q, %q)", a, b)
	}
	r.Write(bytes.Repeat([]byte{'a'}, defaultReactorRingCap-10))
	r.Discard(defaultReactorRingCap - 20)
	r.Write([]byte("WRAP-PAYLOAD-1234567890"))
	a, b := r.PeekPair()
	if len(a) != 20 || len(b) != 13 {
		t.Fatalf("PeekPair lens = (%d, %d), want (20, 13)", len(a), len(b))
	}
	if got := append(append([]byte(nil), a...), b...); !bytes.HasSuffix(got, []byte("WRAP-PAYLOAD-1234567890")) {
		t.Fatalf("PeekPair concat = %q", got)
	}
}

func TestLane31BColwireJSONBBinInt(t *testing.T) {
	cases := []int64{0, 1, 9, 10, 99, 100, -1, -42, -9223372036854775808, 9223372036854775807}
	for _, v := range cases {
		got, err := appendDirectInt(make([]byte, 0, 32), v, opJSONBBinary)
		if err != nil {
			t.Fatalf("v=%d err=%v", v, err)
		}
		// Compare against reference: appendIntField + shift for version byte 0x01.
		ref := appendIntField(make([]byte, 0, 32), v)
		ref = append(ref, 0)
		copy(ref[5:], ref[4:len(ref)-1])
		ref[4] = 1
		ref[3]++
		if !bytes.Equal(got, ref) {
			t.Fatalf("v=%d got=%x want=%x", v, got, ref)
		}
	}
}

func TestLane31BRowEncoderFixedBinParity(t *testing.T) {
	const rows = 64
	cols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidInt4}},
		{typ: columnType{oid: oidInt2}},
		{typ: columnType{oid: oidFloat8}},
		{typ: columnType{oid: oidBool}},
	}
	fmts := []int16{formatBinary}
	var enc rowEncoder
	enc.reset(cols, fmts)
	for c := range cols {
		enc.cols[c].cells = make([]query.Cell, rows)
	}
	for r := range rows {
		enc.cols[0].cells[r] = query.Int64Cell(int64(r * -1000))
		enc.cols[1].cells[r] = query.Int64Cell(int64(r))
		enc.cols[2].cells[r] = query.Int64Cell(int64(r % 120))
		enc.cols[3].cells[r] = query.FloatSpellingCell(float64(r)*1.25, nil)
		enc.cols[4].cells[r] = query.BoolCell(r&1 == 0)
	}
	// Inject a NULL mid-batch to exercise clean fallback boundary.
	enc.cols[1].cells[17] = query.NullCell()

	fast := make([]byte, 0, 8192)
	from := 0
	for from < rows {
		var next int
		var err error
		fast, next, err = enc.appendRows(fast, from, rows, 8192)
		if err != nil {
			t.Fatalf("fast from=%d err: %v", from, err)
		}
		if next == from {
			t.Fatalf("fast made no progress at row %d", from)
		}
		from = next
	}
	var err error
	ref := make([]byte, 0, 8192)
	for r := range rows {
		ref, err = enc.appendRow(ref, r)
		if err != nil {
			t.Fatalf("ref row %d err: %v", r, err)
		}
	}
	if !bytes.Equal(fast, ref) {
		t.Fatalf("fixed binary mismatch: len fast=%d ref=%d", len(fast), len(ref))
	}
}

func BenchmarkLane31BArrayWireUUIDAndNull(b *testing.B) {
	cellUUID := query.JSONValueCell([]byte(`["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11","b1ffbc99-9c0b-4ef8-bb6d-6bb9bd380a22","c2eebc99-9c0b-4ef8-bb6d-6bb9bd380a33",null]`))
	encBin := newArrayEncoder(2951, formatBinary)
	encTxt := newArrayEncoder(2951, formatText)
	dst := make([]byte, 0, 512)

	b.Run("UUID/Binary", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = encBin.appendArray(dst[:0], &cellUUID, maxDataRowBytes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("UUID/Text", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = encTxt.appendArray(dst[:0], &cellUUID, maxDataRowBytes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLane31BColwireDirectIntJSONBBin(b *testing.B) {
	dst := make([]byte, 0, 64*1024)
	b.ReportAllocs()
	for b.Loop() {
		dst = dst[:0]
		for i := range int64(256) {
			var err error
			dst, err = appendDirectInt(dst, i*1234567-987654, opJSONBBinary)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkLane31BRowEncoderFixedBin(b *testing.B) {
	const rows = 256
	cols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidInt4}},
		{typ: columnType{oid: oidFloat8}},
		{typ: columnType{oid: oidBool}},
	}
	fmts := []int16{formatBinary}
	var enc rowEncoder
	enc.reset(cols, fmts)
	for c := range cols {
		enc.cols[c].cells = make([]query.Cell, rows)
	}
	for r := range rows {
		enc.cols[0].cells[r] = query.Int64Cell(int64(r * 1000))
		enc.cols[1].cells[r] = query.Int64Cell(int64(r))
		enc.cols[2].cells[r] = query.FloatSpellingCell(float64(r)*1.25, nil)
		enc.cols[3].cells[r] = query.BoolCell(r&1 == 0)
	}
	dst := make([]byte, 0, 64*1024)
	b.ReportAllocs()
	for b.Loop() {
		enc.largest = 0
		var err error
		dst, _, err = enc.appendRows(dst[:0], 0, rows, 64*1024)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane31BReactorRingWrappedDrain(b *testing.B) {
	var r reactorRing
	payload := make([]byte, 3000)
	for i := range payload {
		payload[i] = byte(i)
	}
	dst := make([]byte, 0, 4096)
	b.ReportAllocs()
	for b.Loop() {
		r.Reset()
		r.Write(payload[:2500])
		r.Discard(2000)
		r.Write(payload) // wraps across end of 4096 buffer
		dst = r.DrainInto(dst[:0])
	}
	_ = dst
}

func TestPGv3StartupModeZeroAlloc(t *testing.T) {
	for _, mode := range []string{"", "pgv3", "unknown"} {
		want := mode != "unknown"
		body := []byte("user\x00tester\x00_vibedb_wire\x00" + mode + "\x00\x00")
		if n := testing.AllocsPerRun(100, func() {
			ok, err := parseSOTAStartupBody(body)
			if err != nil || ok != want {
				t.Fatalf("mode %q without callback got (%t, %v), want (%t, nil)", mode, ok, err, want)
			}
		}); n != 0 {
			t.Fatalf("mode %q allocated %v times", mode, n)
		}
		params := make(map[string]string)
		ok, err := parseSOTAStartupBodyMap(body, params)
		if err != nil || ok != want || params["user"] != "tester" || params[SOTAWireParam] != mode {
			t.Fatalf("mode %q with callback got (%t, %v, %v)", mode, ok, params, err)
		}
		var s session
		err = s.startupParameter(SOTAWireParam, mode)
		if want && err != nil {
			t.Fatalf("mode %q refused: %v", mode, err)
		}
		if !want {
			var pg *pgError
			if !errors.As(err, &pg) || pg.severity != "FATAL" || pg.code != sqlstateFeatureNotSupported {
				t.Fatalf("mode %q got %v, want FATAL 0A000", mode, err)
			}
		}
	}
}

func TestWireMemBudgetExhaustion(t *testing.T) {
	budget := NewWireMemBudget(128<<10, 64<<10)
	c1 := budget.AcquireConnBudget(64 << 10)
	c2 := budget.AcquireConnBudget(64 << 10)
	defer c1.Close()
	defer c2.Close()

	if err := c1.Reserve(48 << 10); err != nil {
		t.Fatalf("c1 reserve 48 KiB failed: %v", err)
	}
	if err := c1.Reserve(32 << 10); !errors.Is(err, ErrWireBudgetExceeded) {
		t.Fatalf("c1 exceeding 64 KiB cap got %v, want ErrWireBudgetExceeded", err)
	}
	// Reserving 64 KiB leaves only 16 KiB for the third connection.
	if err := c2.Reserve(64 << 10); err != nil {
		t.Fatalf("c2 reserve 64 KiB failed: %v", err)
	}
	c3 := budget.AcquireConnBudget(64 << 10)
	if err := c3.Reserve(32 << 10); !errors.Is(err, ErrWireBudgetExceeded) {
		t.Fatalf("c3 exceeding global 128 KiB cap got %v, want ErrWireBudgetExceeded", err)
	}
	c3.Close()
	c2.Close()
	c1.Close()
	if budget.Used() != 0 {
		t.Fatalf("expected global Used=0 after close, got %d", budget.Used())
	}
	if budget.Rejected() < 2 {
		t.Fatalf("expected >=2 rejections, got %d", budget.Rejected())
	}
}
