package jsonb

import (
	"bytes"
	"testing"
)

func keyedOf(t testing.TB, v Value) Keyed {
	d := NewDict(CollectKeys(nil, v))
	b, err := AppendKeyed(nil, v, d)
	if err != nil {
		t.Fatal(err)
	}
	ser := d.AppendBinary(nil)
	parsed, rest, err := ParseDict(ser)
	if err != nil || len(rest) != 0 {
		t.Fatalf("dictionary round trip: %v", err)
	}
	if err := ValidateKeyed(b, parsed); err != nil {
		t.Fatalf("% x: keyed form invalid", b)
	}
	return Keyed{B: b, D: parsed}
}

func TestKeyedMatchesPlain(t *testing.T) {
	for _, in := range goldenInputs() {
		raw, err := Encode(nil, []byte(in))
		if err != nil {
			continue
		}
		v := Value(raw)
		k := keyedOf(t, v)
		if plain := k.AppendPlain(nil); !bytes.Equal(plain, v) {
			t.Fatalf("%q: plain form differs", in)
		}
		if got, want := k.AppendText(nil), v.AppendText(nil); !bytes.Equal(got, want) {
			t.Fatalf("%q: text %q, want %q", in, got, want)
		}
		for _, key := range goldenKeys() {
			a, aok := v.GetString(key)
			b, bok := k.GetString(key)
			if aok != bok || (aok && !bytes.Equal(b.AppendPlain(nil), a)) {
				t.Fatalf("%q: get %q differs", in, key)
			}
			if v.Exists([]byte(key)) != k.Exists([]byte(key)) {
				t.Fatalf("%q: exists %q differs", in, key)
			}
		}
		for _, p := range goldenPaths() {
			path := make([][]byte, len(p))
			for i := range p {
				path[i] = []byte(p[i])
			}
			a, aok := v.Path(path)
			b, bok := k.Path(path)
			if aok != bok || (aok && !bytes.Equal(b.AppendPlain(nil), a)) {
				t.Fatalf("%q: path %q differs", in, p)
			}
		}
	}
}

func TestKeyedZeroAllocLookup(t *testing.T) {
	k := keyedOf(t, mustEncode(t, `{"id":42,"user":{"name":"ana","tags":["a","b"]},"ok":true}`))
	id, _ := k.D.IDString("user")
	buf := make([]byte, 0, 64)
	if n := testing.AllocsPerRun(100, func() {
		u, _ := k.GetID(id)
		n, _ := u.GetString("name")
		buf = n.AppendUnquoted(buf[:0])
		buf = k.AppendText(buf[:0])
	}); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}

func FuzzDecodeKeyed(f *testing.F) {
	for _, s := range goldenInputs() {
		if v, err := Encode(nil, []byte(s)); err == nil {
			k := keyedOf(f, v)
			f.Add(k.D.AppendBinary(nil), k.B)
		}
	}
	f.Fuzz(func(t *testing.T, dict, b []byte) {
		d, _, err := ParseDict(dict)
		if err != nil || ValidateKeyed(b, d) != nil {
			return
		}
		k := Keyed{B: b, D: d}
		plain := k.AppendPlain(nil)
		if err := Validate(plain); err != nil {
			t.Fatalf("% x: plain form invalid", b)
		}
		again, err := AppendKeyed(nil, Value(plain), d)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("% x: keyed form not unique (%v)", b, err)
		}
		if !bytes.Equal(k.AppendText(nil), Value(plain).AppendText(nil)) {
			t.Fatalf("% x: text differs", b)
		}
	})
}
