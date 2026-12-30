package pgwire

import (
	"bytes"
	"encoding/hex"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestBindArgsGeometricGrowthAndSlack(t *testing.T) {
	stmt := &prepared{wireParams: 1}
	var (
		args        []any
		wireArgs    []any
		slots       []boundValueSlot
		store       []byte
		decodeStore []byte
	)
	sizes := []int{4, 8, 16, 32, 64, 96, 128}
	allocs := 0
	prevCap := 0
	for _, n := range sizes {
		raw := bytes.Repeat([]byte{'a'}, n)
		m := &frontendMessage{params: [][]byte{raw}}
		var err error
		args, wireArgs, slots, store, decodeStore, err = bindArgs(
			args, wireArgs, slots, store, decodeStore, m, stmt, nil,
		)
		if err != nil {
			t.Fatalf("size=%d bindArgs: %v", n, err)
		}
		if cap(store) != prevCap {
			allocs++
			prevCap = cap(store)
		}
		if got := *args[0].(*string); len(got) != n {
			t.Fatalf("size=%d len=%d", n, len(got))
		}
	}
	if allocs > 1 {
		t.Fatalf("growing from 4..128 bytes reallocated %d times, want <= 1", allocs)
	}

	// Strict zero-slack budget must not overshoot either store or decodeStore.
	rawText := []byte("hello-world")
	rawJSON := []byte(`"a\nb"`)
	m := &frontendMessage{params: [][]byte{rawText, rawJSON}}
	stmt2 := &prepared{wireParams: 2, paramOIDs: []int32{oidText, oidJSON}}
	_, _, _, s0, d0, err := bindArgsWithSlack(nil, nil, nil, nil, nil, m, stmt2, 0, nil)
	if err != nil {
		t.Fatalf("zero-slack bindArgsWithSlack: %v", err)
	}
	if cap(s0) != len(rawText)+len(rawJSON) {
		t.Fatalf("zero-slack store cap=%d, want %d", cap(s0), len(rawText)+len(rawJSON))
	}
	if cap(d0) != len(rawJSON) {
		t.Fatalf("zero-slack decodeStore cap=%d, want %d", cap(d0), len(rawJSON))
	}

	// Shared slack must never let cap(store)+cap(decodeStore) exceed total+decoded+slack.
	const slack = 40
	_, _, _, s1, d1, err := bindArgsWithSlack(nil, nil, nil, nil, nil, m, stmt2, slack, nil)
	if err != nil {
		t.Fatalf("bounded-slack bindArgsWithSlack: %v", err)
	}
	wantMax := len(rawText) + len(rawJSON) + len(rawJSON) + slack
	if cap(s1)+cap(d1) > wantMax {
		t.Fatalf("bounded-slack caps=%d+%d=%d exceed %d", cap(s1), cap(d1), cap(s1)+cap(d1), wantMax)
	}
}

func TestRecyclePortalDropsOnlyOversizedStores(t *testing.T) {
	s := &session{}
	p := &portal{
		args:           make([]any, 2, 8),
		wireArgs:       make([]any, 2, 8),
		valueSlots:     make([]boundValueSlot, 2, 8),
		formats:        make([]int16, 1, 4),
		literalCharges: make([]int, 2, 8),
		argStore:       make([]byte, 0, maxRecycledBindStore+1024),
		decodeStore:    make([]byte, 0, 128),
	}
	s.recyclePortal(p)
	if s.sparePortal != p {
		t.Fatal("recyclePortal dropped portal struct when only argStore was oversized")
	}
	if p.argStore != nil {
		t.Fatalf("oversized argStore retained cap=%d", cap(p.argStore))
	}
	if cap(p.decodeStore) != 128 || cap(p.args) != 8 || cap(p.valueSlots) != 8 {
		t.Fatalf("small reusable buffers were not retained: decode=%d args=%d slots=%d",
			cap(p.decodeStore), cap(p.args), cap(p.valueSlots))
	}
}

func TestAppendUUIDBinaryFieldAndCSVForceQuoteSWAR(t *testing.T) {
	const uuidStr = "550e8400-e29b-41d4-a716-446655440000"
	wantRaw, _ := hex.DecodeString("550e8400e29b41d4a716446655440000")

	prefix := []byte("HDR")
	got, err := appendUUIDBinaryField(prefix, []byte(uuidStr))
	if err != nil {
		t.Fatalf("appendUUIDBinaryField valid: %v", err)
	}
	if len(got) != len(prefix)+20 || !bytes.Equal(got[len(prefix):len(prefix)+4], []byte{0, 0, 0, 16}) || !bytes.Equal(got[len(prefix)+4:], wantRaw) {
		t.Fatalf("appendUUIDBinaryField bytes = %x", got)
	}
	gotBad, err := appendUUIDBinaryField(prefix, []byte("not-a-uuid"))
	if err == nil {
		t.Fatal("appendUUIDBinaryField accepted invalid UUID")
	}
	if !bytes.Equal(gotBad, prefix) {
		t.Fatalf("appendUUIDBinaryField corrupted dst on error: %q", gotBad)
	}

	// Verify SWAR CSV quoting for both escape==quote and escape!=quote.
	if q := appendCopyCSVQuotedSWAR(nil, []byte(`a"b,c`+"0123456789\"end"), '"', '"', 0); string(q) != `"a""b,c0123456789""end"` {
		t.Fatalf("same-escape CSV quote = %q", q)
	}
	if q := appendCopyCSVQuotedSWAR(nil, []byte(`a\b"c`+"0123456789\\end"), '"', '\\', 0); string(q) != `"a\\b\"c0123456789\\end"` {
		t.Fatalf("diff-escape CSV quote = %q", q)
	}
}

func BenchmarkExtendedBindVariableStrings(b *testing.B) {
	stmt := &prepared{wireParams: 1, paramTypes: []sqldriver.ParamType{sqldriver.ParamTypeText}}
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte{'a' + byte(i)}, 4+i*6)
	}
	m := &frontendMessage{params: make([][]byte, 1)}
	var (
		args        []any
		wireArgs    []any
		slots       []boundValueSlot
		store       []byte
		decodeStore []byte
	)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.params[0] = samples[i&15]
		var err error
		args, wireArgs, slots, store, decodeStore, err = bindArgs(
			args, wireArgs, slots, store, decodeStore, m, stmt, nil,
		)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExtendedBindMultiParam(b *testing.B) {
	const n = 8
	stmt := &prepared{
		wireParams: n,
		paramTypes: []sqldriver.ParamType{
			sqldriver.ParamTypeInt8, sqldriver.ParamTypeText,
			sqldriver.ParamTypeInt4, sqldriver.ParamTypeText,
			sqldriver.ParamTypeBool, sqldriver.ParamTypeText,
			sqldriver.ParamTypeInt8, sqldriver.ParamTypeText,
		},
	}
	m := &frontendMessage{
		params: [][]byte{
			[]byte("123456"), []byte("alpha"),
			[]byte("42"), []byte("beta-value"),
			[]byte("true"), []byte("gamma"),
			[]byte("999999"), []byte("delta-payload"),
		},
	}
	var charges []int
	b.Run("fresh_portal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			args, wireArgs, slots, store, decodeStore, err := bindArgs(
				nil, nil, nil, nil, nil, m, stmt, nil,
			)
			if err != nil {
				b.Fatal(err)
			}
			charges = fillStatementLiteralCharges(nil, wireArgs, stmt)
			if len(args) != n || len(slots) != n || len(store) == 0 || len(charges) != n || len(decodeStore) != 0 {
				b.Fatal("unexpected bind result")
			}
		}
	})
	b.Run("recycled_portal", func(b *testing.B) {
		var (
			args        []any
			wireArgs    []any
			slots       []boundValueSlot
			store       []byte
			decodeStore []byte
		)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var err error
			args, wireArgs, slots, store, decodeStore, err = bindArgs(
				args, wireArgs, slots, store, decodeStore, m, stmt, nil,
			)
			if err != nil {
				b.Fatal(err)
			}
			charges = fillStatementLiteralCharges(charges, wireArgs, stmt)
		}
	})
}
