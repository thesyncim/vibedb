package rowkey

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/store"
)

func TestEncoderTuple(t *testing.T) {
	e, err := New([]string{"/t", "/id", "/on"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := e.Append(nil, []byte(`{"id":5.0,"t":"caf\u00e9","on":true}`), 1<<10)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := orderedkey.AppendStringString(nil, "café", orderedkey.Ascending)
	want, _ = orderedkey.AppendNumberString(want, "5", orderedkey.Ascending)
	want, _ = orderedkey.AppendBool(want, true, orderedkey.Ascending)
	if !bytes.Equal(got, want) {
		t.Fatalf("key %x, want %x", got, want)
	}
}

func TestEncoderBindAllocs(t *testing.T) {
	var e Encoder
	paths := []string{"/a", "/b"}
	if err := e.Bind(paths); err != nil {
		t.Fatal(err)
	}
	doc := []byte(`{"a":"x","b":7,"c":[1,2]}`)
	var buf []byte
	allocs := testing.AllocsPerRun(100, func() {
		if err := e.Bind(paths); err != nil {
			t.Fatal(err)
		}
		var err error
		if buf, err = e.Append(buf[:0], doc, 64); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("%.1f allocs", allocs)
	}
	if err := e.Bind([]string{"/c"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Append(nil, doc, 64); err == nil {
		t.Fatal("array key accepted after rebind")
	}
}

func TestEncoderRefusesBadPointer(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("empty key accepted")
	}
	var e Encoder
	if err := e.Bind([]string{"no-slash"}); err == nil {
		t.Fatal("invalid pointer accepted")
	}
	if e.Arity() != 0 {
		t.Fatal("failed bind left columns bound")
	}
}

// A NULL or missing key column is a NOT NULL violation, as in PostgreSQL.
func TestNullKeyIsNotNullViolation(t *testing.T) {
	e, err := New([]string{"/a", "/b"})
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range []string{`{"a":1,"b":null}`, `{"a":1}`, `{"b":1}`} {
		if key, err := e.Append(nil, []byte(doc), 1<<10); !store.IsNotNullViolation(err) || len(key) != 0 {
			t.Errorf("%s: key %x, %v", doc, key, err)
		}
	}
	if _, err := e.Append(nil, []byte(`{"a":1,"b":[]}`), 1<<10); err == nil || store.IsNotNullViolation(err) {
		t.Errorf("an array as a key: %v", err)
	}
}

// FuzzEncoderMatchesColumn feeds arbitrary bytes to both ways a key is
// derived, the statement encoder's one-pass index and the per-column lookup
// the replica checks a proposed key with. They must agree on every document,
// malformed and duplicate-member ones included, and neither may panic.
func FuzzEncoderMatchesColumn(f *testing.F) {
	for _, doc := range []string{
		`{"a":1,"b":"x"}`, `{"a":1,"a":2,"b":null,"b":true}`, `{"a":"\ud800","b":1}`,
		`{"a":1.50,"b":-0}`, `{"a":{"b":1}}`, `[1]`, `{`, ``, `{"a":1,"b":2}x`, "{\"a\":\"\xff\",\"b\":1}",
	} {
		f.Add([]byte(doc))
	}
	e, err := New([]string{"/a", "/b"})
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, doc []byte) {
		got, err := e.Append(nil, doc, 1<<20)
		var want []byte
		var wantErr error
		for i, p := range e.pointers {
			if want, wantErr = AppendColumn(want, doc, e.paths[i], p, 1<<20); wantErr != nil {
				break
			}
		}
		if (err == nil) != (wantErr == nil) {
			t.Fatalf("%q: encoder %v, column %v", doc, err, wantErr)
		}
		if err == nil && !bytes.Equal(got, want) {
			t.Fatalf("%q: encoder %x, column %x", doc, got, want)
		}
	})
}
