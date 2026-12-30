package driver

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibeexpr/jsonb"
	"github.com/thesyncim/vibejson"
)

func refNormalizeJSONB(src []byte) ([]byte, error) {
	var enc jsonb.Encoder
	val, err := enc.Encode(nil, src)
	if err != nil {
		return nil, err
	}
	text := jsonb.Value(val).AppendText(nil)
	return vibejson.AppendCanonicalize(nil, text)
}

func TestIsCanonicalJSONBDifferential(t *testing.T) {
	cases := []string{
		`{}`,
		`[]`,
		`{"a":1,"b":true,"c":false,"d":null,"e":"hello"}`,
		`{"a":{"nested":[1,2,3,-4,0]},"z":"ok"}`,
		`{"a":1,"b":2,"a":3}`,          // duplicate key
		`{"b":1,"a":2}`,                // unsorted keys
		`{"a": 1}`,                     // whitespace
		`{"a":-0}`,                     // negative zero
		`{"a":1.0}`,                    // float
		`{"a":1e2}`,                    // exponent
		`{"a":12345678901234567890}`,   // >18 digits
		`{"a":123456789012345678}`,     // 18 digits (canonical)
		`{"a":-999999999999999999}`,    // -18 digits (canonical)
		`{"a":"café"}`,                 // non-ASCII UTF-8
		`{"a":"<script>&</script>"}`,   // HTML specials
		`{"a":"a<b>c&d"}`,              // HTML specials
		`{"a":"line1\nline2"}`,         // escape
		`{"a":"\u0000"}`,               // NUL escape
		`{"a":"\u0041"}`,               // unicode escape
		`{"a":01}`,                     // leading zero (invalid)
		`{"a":}`,                       // invalid JSON
		`[1,2,3]`,                      // canonical array
		`[1, 2, 3]`,                    // array whitespace
		`{"a":"x","b":"y"} trailing`,   // trailing bytes
		`{"a":{"b":{"c":{"d":{}}}}}`,   // nested
	}
	col := jsonColumnKey{key: "j", binary: true}
	for _, tc := range cases {
		src := []byte(tc)
		fast := isCanonicalJSONB(src, 64)
		ref, refErr := refNormalizeJSONB(src)
		got, gotErr := col.normalizeJSONB(src)
		if fast {
			if refErr != nil {
				t.Fatalf("isCanonicalJSONB(%q)=true but ref error=%v", tc, refErr)
			}
			if !bytes.Equal(ref, src) {
				t.Fatalf("isCanonicalJSONB(%q)=true but ref=%q != src", tc, ref)
			}
		}
		if (gotErr == nil) != (refErr == nil) {
			t.Fatalf("normalizeJSONB(%q) err=%v, ref err=%v", tc, gotErr, refErr)
		}
		if refErr == nil && !bytes.Equal(got, ref) {
			t.Fatalf("normalizeJSONB(%q) = %q, want %q", tc, got, ref)
		}
	}

	// Nesting depth > 64 must return false for fast path and still match ref.
	var deep bytes.Buffer
	for range 70 {
		deep.WriteString(`{"a":`)
	}
	deep.WriteByte('1')
	for range 70 {
		deep.WriteByte('}')
	}
	if isCanonicalJSONB(deep.Bytes(), 64) {
		t.Fatal("expected deep nesting (>64) to decline fast path")
	}
}
