package storeio

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func checkFastCanonicalMatchesSlow(t testing.TB, src []byte) {
	t.Helper()
	var indexBuf [512]vibejson.IndexEntry
	var spanSlow [512]UnifiedTokenSpan
	var spanFast [512]UnifiedTokenSpan
	var dstSlow [4096]byte
	var dstFast [4096]byte
	ws := NewCanonicalWorkspace(512, 4096)

	fastOut, fastIdx, fastOK := AppendFastCanonicalASCIISpans(dstFast[:0], src, spanFast[:0], 0)
	if !fastOK {
		return
	}
	index, err := vibejson.BuildIndexOptions(src, indexBuf[:], document.IndexOptions{})
	if err != nil {
		t.Fatalf("fast path accepted invalid JSON %q, slow error: %v", src, err)
	}
	var slowOut []byte
	var slowIdx CanonicalSpanIndex
	if idx, ok := CanonicalSpanIndexOf(index, &ws, spanSlow[:0]); ok {
		slowOut = src
		slowIdx = idx
	} else {
		slowOut, slowIdx, err = AppendCanonicalIndexedSpans(dstSlow[:0], index, &ws, spanSlow[:0])
		if err != nil {
			t.Fatalf("slow AppendCanonicalIndexedSpans failed on %q: %v", src, err)
		}
	}
	if !bytes.Equal(fastOut, slowOut) {
		t.Fatalf("canonical mismatch for %q:\n  fast=%q\n  slow=%q", src, fastOut, slowOut)
	}
	if !bytes.Equal(fastIdx.Bytes(), slowIdx.Bytes()) {
		t.Fatalf("span index bytes mismatch for %q", src)
	}
	if len(fastIdx.Spans()) != len(slowIdx.Spans()) {
		t.Fatalf("spans len mismatch for %q: fast=%d slow=%d\n  fast=%v\n  slow=%v",
			src, len(fastIdx.Spans()), len(slowIdx.Spans()), fastIdx.Spans(), slowIdx.Spans())
	}
	for i := range fastIdx.Spans() {
		if fastIdx.Spans()[i] != slowIdx.Spans()[i] {
			t.Fatalf("span[%d] mismatch for %q: fast=%+v slow=%+v",
				i, src, fastIdx.Spans()[i], slowIdx.Spans()[i])
		}
	}
}

func TestFastCanonicalASCIISpansParityAndFailClosed(t *testing.T) {
	accepted := []string{
		`{}`,
		`{"a":1}`,
		`{"z":1,"a":2}`,
		`{"id":42,"name":"user-42","country":"PT","score":99,"active":true,"profile":{"tier":"pro","region":"eu","joined":"2024-01-02"},"tags":["a","b"],"note":"hello world"}`,
		`{"e":[],"o":{},"b":false,"n":null,"f":-0.25e+3,"i":0,"big":999999999999999999}`,
		`{"a":[1,[2,{"y":true,"x":null}],{}]}`,
		`{"k":"printable !#$%&'()*+,-./:;<=>?@[]^_{|}~"}`,
		"{\"a\":\"\x7f\"}",
	}
	for _, s := range accepted {
		var dst [2048]byte
		var spans [128]UnifiedTokenSpan
		if _, _, ok := AppendFastCanonicalASCIISpans(dst[:0], []byte(s), spans[:0], 0); !ok {
			t.Fatalf("expected fast path to accept %q", s)
		}
		checkFastCanonicalMatchesSlow(t, []byte(s))
	}

	declined := []string{
		``,
		`[]`,
		`"str"`,
		`{"a": 1}`,
		` {"a":1}`,
		`{"a":1,"a":2}`,
		`{"b":1,"a":2,"b":3}`,
		`{"a":"esc\n"}`,
		`{"a":"\/"}`,
		`{"a":"\u0041"}`,
		"{\"a\":\"caf\u00e9\"}",
		"{\"a\":\"line\u2028sep\"}",
		`{"a":01}`,
		`{"a":1.}`,
		`{"a":1e}`,
		`{"a":+1}`,
		`{"a":tru}`,
		`{"a":falsee}`,
		`{"a":null,}`,
		`{"a":1}x`,
		"{\"a\":\"\x01\"}",
	}
	for _, s := range declined {
		var dst [2048]byte
		var spans [128]UnifiedTokenSpan
		out, _, ok := AppendFastCanonicalASCIISpans(dst[:0], []byte(s), spans[:0], 0)
		if ok {
			t.Fatalf("expected fast path to decline %q", s)
		}
		if len(out) != 0 {
			t.Fatalf("declined input %q mutated dst len=%d", s, len(out))
		}
	}

	// Strict zero-alloc warm gate.
	sample := []byte(`{"id":42,"name":"user-42","country":"PT","score":99,"active":true,"profile":{"tier":"pro","region":"eu","joined":"2024-01-02"},"tags":["a","b"],"note":"hello world"}`)
	var dst [2048]byte
	var spans [128]UnifiedTokenSpan
	allocs := testing.AllocsPerRun(1000, func() {
		_, _, ok := AppendFastCanonicalASCIISpans(dst[:0], sample, spans[:0], 0)
		if !ok {
			t.Fatal("fast path rejected sample")
		}
	})
	if allocs != 0 {
		t.Fatalf("AppendFastCanonicalASCIISpans allocs = %.2f, want 0", allocs)
	}

	// Already-canonical single-copy fast path and SWAR terminator boundaries.
	sortedSamples := []string{
		`{"a":"1","b":"12","c":"123","d":"1234","e":"12345","f":"123456","g":"1234567","h":"12345678","i":"123456789"}`,
		`{"a":true,"b":false,"c":null,"d":{"aa":1,"bb":[true,false,null,42]}}`,
		"{\"a\":\"\x20\x7e\x7f\",\"b\":\"abcdefg\",\"c\":\"abcdefgh\"}",
	}
	for _, s := range sortedSamples {
		out, _, ok := AppendFastCanonicalASCIISpans(dst[:0], []byte(s), spans[:0], 0)
		if !ok || string(out) != s {
			t.Fatalf("already-canonical mismatch for %q: ok=%v out=%q", s, ok, out)
		}
		checkFastCanonicalMatchesSlow(t, []byte(s))
	}
	// Control/escape/non-ASCII bytes after plain ASCII within an 8-byte SWAR lane.
	for _, bad := range []string{
		"{\"a\":\"\x00\"\"}",
		"{\"a\":\"abc\x00def\"}",
		"{\"a\":\"abc\x1fdef\"}",
		"{\"a\":\"abc\x80def\"}",
		"{\"a\":\"abc\\def\"}",
		"{\"a\":\"abcdefg\x01\"}",
		"{\"a\":\"abcdefg\x80\"}",
	} {
		out, _, ok := AppendFastCanonicalASCIISpans(dst[:0], []byte(bad), spans[:0], 0)
		if ok || len(out) != 0 {
			t.Fatalf("expected SWAR reject for %q, got ok=%v out=%q", bad, ok, out)
		}
	}
}

func TestFastCanonicalASCIISpansMaxDepth(t *testing.T) {
	deep := []byte(`{"a":{"b":{"c":1}}}`)
	var dst [256]byte
	var spans [64]UnifiedTokenSpan
	if _, _, ok := AppendFastCanonicalASCIISpans(dst[:0], deep, spans[:0], 2); ok {
		t.Fatal("expected MaxDepth=2 to decline depth-3 object")
	}
	if _, _, ok := AppendFastCanonicalASCIISpans(dst[:0], deep, spans[:0], 0); !ok {
		t.Fatal("expected MaxDepth=0 to accept depth-3 object")
	}
	checkFastCanonicalMatchesSlow(t, deep)
}

func FuzzFastCanonicalASCIISpans(f *testing.F) {
	seeds := []string{
		`{}`,
		`{"id":42,"name":"user-42","country":"PT","score":99,"active":true,"profile":{"tier":"pro","region":"eu","joined":"2024-01-02"},"tags":["a","b"],"note":"hello world"}`,
		`{"z":1,"a":[true,false,null,-0,1.25e-2,{}]}`,
		`{"a":"\\","b":"\/","c":"\u0001"}`,
		"{\"a\":\"\u2028\"}",
		`{"a":01}`,
		`{"a":1,"a":2}`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1024 {
			return
		}
		checkFastCanonicalMatchesSlow(t, data)
	})
}

func BenchmarkCanonicalizeFastVsSlow(b *testing.B) {
	sample := []byte(`{"id":42,"name":"user-42","country":"PT","score":99,"active":true,"profile":{"tier":"pro","region":"eu","joined":"2024-01-02"},"tags":["a","b"],"note":"hello world"}`)
	var indexBuf [512]vibejson.IndexEntry
	var spans [512]UnifiedTokenSpan
	var dst [2048]byte
	ws := NewCanonicalWorkspace(512, 2048)

	b.Run("slow_vibejson", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			index, err := vibejson.BuildIndexOptions(sample, indexBuf[:], document.IndexOptions{})
			if err != nil {
				b.Fatal(err)
			}
			if _, ok := CanonicalSpanIndexOf(index, &ws, spans[:0]); !ok {
				if _, _, err := AppendCanonicalIndexedSpans(dst[:0], index, &ws, spans[:0]); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("fast_ascii", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, ok := AppendFastCanonicalASCIISpans(dst[:0], sample, spans[:0], 0); !ok {
				b.Fatal("rejected")
			}
		}
	})
}
