package jsonb

import (
	"bytes"
	"testing"
)

func TestJSONBZeroAllocs(t *testing.T) {
	src := []byte(`{"active":true,"amount":19.99,"id":42,"meta":{"env":"prod","region":"us-east-1"},"name":"alice smith","tags":["go","db","simd"]}`)
	var e Encoder
	dst := make([]byte, 0, 1024)
	txt := make([]byte, 0, 1024)
	path := [][]byte{[]byte("meta"), []byte("region")}

	// Warm Encoder + pool + lookup + compare + validate + text.
	var err error
	dst, err = e.Encode(dst[:0], src)
	if err != nil {
		t.Fatal(err)
	}
	v := Value(bytes.Clone(dst))
	v2 := Value(bytes.Clone(dst))
	needle, err := Encode(nil, []byte(`{"meta":{"region":"us-east-1"}}`))
	if err != nil {
		t.Fatal(err)
	}

	gates := []struct {
		name string
		fn   func()
	}{
		{"Encoder.Encode", func() {
			var err error
			if dst, err = e.Encode(dst[:0], src); err != nil {
				t.Fatal(err)
			}
		}},
		{"Encode(pooled)", func() {
			var err error
			if dst, err = Encode(dst[:0], src); err != nil {
				t.Fatal(err)
			}
		}},
		{"Validate", func() {
			if err := Validate(v); err != nil {
				t.Fatal(err)
			}
		}},
		{"AppendText", func() {
			txt = v.AppendText(txt[:0])
		}},
		{"Get", func() {
			if _, ok := v.Get([]byte("name")); !ok {
				t.Fatal("missing")
			}
		}},
		{"Path", func() {
			if _, ok := v.Path(path); !ok {
				t.Fatal("missing")
			}
		}},
		{"Compare", func() {
			if Compare(v, v2) != 0 {
				t.Fatal("not equal")
			}
		}},
		{"Contains", func() {
			if !Contains(v, needle) {
				t.Fatal("not contained")
			}
		}},
	}
	for _, g := range gates {
		if g.name == "Encode(pooled)" && raceDetectorEnabled {
			continue
		}
		for range 4 {
			g.fn()
		}
		if allocs := testing.AllocsPerRun(50, g.fn); allocs != 0 {
			t.Fatalf("%s: %.1f allocs/run, want 0", g.name, allocs)
		}
	}
}

func FuzzJSONBSIMD(f *testing.F) {
	seeds := [][]byte{
		[]byte(`{"a":1,"b":"hello world with long plain ascii string!!","c":[true,false,null]}`),
		[]byte("   \t\r\n   " + `{"k":"line1\nline2\t\"quoted\"\\café"}`),
		[]byte("plain ascii without escapes longer than 32 bytes for avx2 and neon!"),
		[]byte("short\x00nul"),
		[]byte("utf8 ✓ longer than thirty two bytes for vector boundary test ✓"),
		[]byte(`{"escaped":"\\u0041\b\f\n\r\t"}`),
	}
	for _, s := range seeds {
		f.Add(s)
	}
	var e Encoder
	var bin, out []byte
	f.Fuzz(func(t *testing.T, data []byte) {
		// Differential parity: SIMD implementations must equal scalar exactly.
		if got, want := scanStringPlainLong(data, 0), scanStringPlainScalar(data, 0); got != want {
			t.Fatalf("scanStringPlain mismatch: got %d want %d", got, want)
		}
		if got, want := scanEscapeLong(data, 0), scanEscapeScalar(data, 0); got != want {
			t.Fatalf("scanEscape mismatch: got %d want %d", got, want)
		}
		if got, want := validStringLong(data), validStringScalar(data); got != want {
			t.Fatalf("validString mismatch: got %v want %v", got, want)
		}
		if got, want := skipSpaceLong(data, 0), skipSpaceScalar(data, 0); got != want {
			t.Fatalf("skipSpace mismatch: got %d want %d", got, want)
		}
		// Full Encode -> Validate -> AppendText round-trip sanity.
		var err error
		bin, err = e.Encode(bin[:0], data)
		if err != nil {
			return
		}
		if err := Validate(bin); err != nil {
			t.Fatalf("Validate failed on Encode output: %v", err)
		}
		out = Value(bin).AppendText(out[:0])
		if _, err := e.Encode(bin[:0], out); err != nil {
			t.Fatalf("re-Encode of AppendText failed: %v", err)
		}
	})
}
