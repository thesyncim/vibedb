package jsonb

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math"
	"testing"
)

func TestRoundTripIsCanonical(t *testing.T) {
	for _, g := range goldenInputs() {
		v, err := Encode(nil, []byte(g))
		if err != nil {
			continue
		}
		text := Value(v).AppendText(nil)
		again, err := Encode(nil, text)
		if err != nil {
			t.Fatalf("%q: output %q does not parse: %v", g, text, err)
		}
		if !bytes.Equal(v, again) {
			t.Fatalf("%q: encoding of its output differs", g)
		}
		if n := Value(v).TextLen(); n != len(text) {
			t.Fatalf("%q: TextLen %d, text %d bytes", g, n, len(text))
		}
	}
}

func TestHashConsistentWithEqual(t *testing.T) {
	seed := maphash.MakeSeed()
	hash := func(v Value) uint64 {
		var h maphash.Hash
		h.SetSeed(seed)
		v.Hash(&h)
		return h.Sum64()
	}
	pairs := [][2]string{{`1`, `1.0`}, {`100`, `1e2`}, {`[1.50]`, `[1.5]`}, {`{"a":0}`, `{"a":0.000}`},
		{`-12345678901234567890`, `-12345678901234567890.0`}}
	for _, p := range pairs {
		a, b := mustEncode(t, p[0]), mustEncode(t, p[1])
		if !Equal(a, b) {
			t.Fatalf("%s != %s", p[0], p[1])
		}
		if hash(a) != hash(b) {
			t.Fatalf("hash(%s) != hash(%s)", p[0], p[1])
		}
	}
}

func TestInvalidUTF8Rejected(t *testing.T) {
	for _, s := range []string{"\"\xff\"", "{\"\xc3\":1}", "\"\xed\xa0\x80\""} {
		if _, err := Encode(nil, []byte(s)); err == nil {
			t.Fatalf("%q accepted", s)
		}
	}
}

func TestValidateRejectsNonCanonical(t *testing.T) {
	bad := [][]byte{
		{},
		{0x03},
		{0x21, 0x05},                   // 5 fits the small form
		{0x22, 0x7f, 0x00},             // 127 fits one byte
		{0x30, 0x00, 0x02, 0x01, 0x10}, // decimal 1 must be an integer
		{0x43, 'a', 'b'},               // short string length
		{0x41, 0x00},                   // NUL
		{0x60, 0x01, 0x02, 0x10, 0x11}, // offset past data
		{0x70, 0x02, 0x01, 0x02, 0x01, 0x02, 'b', 'a', 0x10, 0x11}, // keys out of order
		{0x50, 0x01, 'a'},              // long form for a short string
		{0x61, 0x01, 0x01, 0x00, 0x10}, // wider offsets than needed
	}
	for _, b := range bad {
		if Validate(b) == nil {
			t.Fatalf("% x validated", b)
		}
	}
	// tagDecimal with point = math.MinInt64 or < -maxDisplayScale must be rejected
	// without signed int64 overflow in int64(nd) - point.
	for _, pt := range []int64{math.MinInt64, -(maxDisplayScale + 1)} {
		var buf []byte
		buf = append(buf, tagDecimal)
		buf = binary.AppendUvarint(buf, 0)
		buf = binary.AppendUvarint(buf, zigzag(pt))
		buf = binary.AppendUvarint(buf, 1)
		buf = append(buf, 0x10)
		if Validate(buf) == nil {
			t.Fatalf("decimal with point=%d unexpectedly validated", pt)
		}
	}
}

// TestZeroAllocAccess gates the read path: extraction, text output into a
// reused buffer, comparison and containment allocate nothing.
func TestZeroAllocAccess(t *testing.T) {
	v := mustEncode(t, `{"id":42,"user":{"name":"ana","tags":["a","b"],"score":1.50},"ok":true}`)
	sub := mustEncode(t, `{"user":{"tags":["b"]}}`)
	path := [][]byte{[]byte("user"), []byte("tags"), []byte("-1")}
	buf := make([]byte, 0, 256)
	var enc Encoder
	src := []byte(`{"b":[1,2.5,"x"],"a":{"c":null,"a":-7}}`)
	encBuf := make([]byte, 0, 256)
	encBuf, _ = enc.Encode(encBuf[:0], src)
	allocs := testing.AllocsPerRun(200, func() {
		u, _ := v.GetString("user")
		n, _ := u.GetString("name")
		buf = n.AppendUnquoted(buf[:0])
		e, _ := v.Path(path)
		buf = e.AppendText(buf[:0])
		buf = v.AppendText(buf[:0])
		_ = Compare(v, sub)
		_ = Contains(v, sub)
		_ = v.Exists([]byte("ok"))
		_ = Validate(v)
		encBuf, _ = enc.Encode(encBuf[:0], src)
	})
	if allocs != 0 {
		t.Fatalf("%v allocations per run", allocs)
	}
}

func FuzzEncode(f *testing.F) {
	for _, s := range goldenInputs() {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		v, err := Encode(nil, src)
		if err != nil {
			return
		}
		if err := Validate(v); err != nil {
			t.Fatalf("%q encoded to invalid bytes % x", src, v)
		}
		text := Value(v).AppendText(nil)
		again, err := Encode(nil, text)
		if err != nil || !bytes.Equal(v, again) {
			t.Fatalf("%q: output %q does not round-trip (%v)", src, text, err)
		}
		if Compare(v, again) != 0 || !Contains(v, again) {
			t.Fatalf("%q: not equal to itself", src)
		}
	})
}

// FuzzDecode feeds arbitrary bytes to Validate. Anything it accepts must be
// safe for every accessor and be the unique encoding of its own text.
func FuzzDecode(f *testing.F) {
	for _, s := range goldenInputs() {
		if v, err := Encode(nil, []byte(s)); err == nil {
			f.Add(v)
		}
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if Validate(b) != nil {
			return
		}
		v := Value(b)
		text := v.AppendText(nil)
		if v.TextLen() != len(text) {
			t.Fatalf("% x: TextLen mismatch", b)
		}
		again, err := Encode(nil, text)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("% x: text %q re-encodes differently (%v)", b, text, err)
		}
		_ = v.Len()
		_, _ = v.Index(-1)
		_, _ = v.GetString("a")
		_ = v.Exists([]byte("a"))
		_ = Compare(v, v)
		_ = Contains(v, v)
		_, _ = v.Float64()
	})
}

// TestDepthBound checks that hostile nesting fails with 54001's error
// instead of exhausting the stack, on encode and on validation.
func TestDepthBound(t *testing.T) {
	deep := append(bytes.Repeat([]byte("["), 16<<20), bytes.Repeat([]byte("]"), 16<<20)...)
	if _, err := Encode(nil, deep); err != ErrDepth {
		t.Fatalf("16 Mi levels: %v", err)
	}
	ok := append(bytes.Repeat([]byte(`{"a":`), DefaultMaxDepth), '1')
	ok = append(ok, bytes.Repeat([]byte("}"), DefaultMaxDepth)...)
	v, err := Encode(nil, ok)
	if err != nil {
		t.Fatalf("%d levels: %v", DefaultMaxDepth, err)
	}
	if Validate(v) != nil || len(Value(v).AppendText(nil)) == 0 {
		t.Fatal("maximal depth does not validate")
	}
	e := Encoder{MaxDepth: 3}
	if _, err := e.Encode(nil, []byte("[[[[1]]]]")); err != ErrDepth {
		t.Fatalf("MaxDepth 3: %v", err)
	}
	// One more level than the bound, built by hand, fails validation.
	b := []byte{0x10}
	for i := 0; i <= DefaultMaxDepth; i++ {
		inner := b
		b = append([]byte{tagArray | widthCode(len(inner)), 1}, make([]byte, widthOf(widthCode(len(inner))))...)
		putOffset(b[2:], widthOf(widthCode(len(inner))), len(inner))
		b = append(b, inner...)
	}
	if Validate(b) == nil {
		t.Fatal("over-deep value validated")
	}
}
