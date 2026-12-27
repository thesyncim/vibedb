package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rowkey"
)

// rowKeyCorpus holds key column values as JSON text: escapes, surrogate
// pairs, NUL, and number spellings that must canonicalize alike.
var rowKeyCorpus = []string{
	`"plain"`, `""`, `"caf\u00e9"`, `"café"`, `"q\"uote"`, `"back\\slash"`,
	`"nul\u0000mid"`, `"\ud83d\ude00"`, `"😀"`, `"tab\tx"`, `"slash\/x"`,
	`"\u00ff\u0100"`, `"line\nbreak"`, `"\u0001"`,
	`0`, `-0`, `5`, `5.0`, `5e0`, `50e-1`, `0.5`, `-12.25`, `1e300`, `-1e-300`,
	`123456789012345678901234567890`, `9007199254740993`, `1E2`, `1.000`,
}

// TestRowKeyMatchesPredicateKey checks that the key a document derives is
// byte-identical to the key a WHERE pk = value predicate builds from the
// same value, and that both route to the same placement point. A mismatch
// would point-read or route a row away from where its insert stored it.
func TestRowKeyMatchesPredicateKey(t *testing.T) {
	for _, arity := range []int{1, 2, 3} {
		paths := []string{"/a", "/b", "/c"}[:arity]
		enc, err := rowkey.New(paths)
		if err != nil {
			t.Fatal(err)
		}
		mapper := distribution.NewNativeMapperWithBucketBits(arity, 12)
		for i := range rowKeyCorpus {
			values := make([]string, arity)
			for c := range values {
				values[c] = rowKeyCorpus[(i+c*7)%len(rowKeyCorpus)]
			}
			var doc bytes.Buffer
			doc.WriteString(`{"x":1`)
			for c, v := range values {
				fmt.Fprintf(&doc, `,%q:%s`, paths[c][1:], v)
			}
			doc.WriteString(`}`)
			key, err := enc.Append(nil, doc.Bytes(), 1<<16)
			if err != nil {
				t.Fatalf("%s: %v", doc.Bytes(), err)
			}
			scalars := make([]distribution.Scalar, arity)
			for c, v := range values {
				var ok bool
				if scalars[c], ok = predicateScalar(v); !ok {
					t.Fatalf("%s is not a predicate value", v)
				}
			}
			want, ok := appendReplicatedSQLTupleKey(nil, scalars)
			if !ok || !bytes.Equal(key, want) {
				t.Fatalf("%s: document key %x, predicate key %x", doc.Bytes(), key, want)
			}
			wantPoint, err := mapper.PointFor(scalars)
			if err != nil {
				t.Fatal(err)
			}
			point, err := pointForOrderedCompositeKey(key, arity, 12)
			if err != nil || point != wantPoint {
				t.Fatalf("%s: routes to %v (%v), predicate to %v", doc.Bytes(), point, err, wantPoint)
			}
		}
	}
}

// predicateScalar is the scalar a WHERE pk = value predicate holds for a
// JSON string or number.
func predicateScalar(text string) (distribution.Scalar, bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil || dec.More() {
		return distribution.Scalar{}, false
	}
	switch v := v.(type) {
	case string:
		// encoding/json replaces lone surrogates; skip inputs it rewrites.
		return distribution.NewString(v), !strings.ContainsRune(v, '\uFFFD')
	case json.Number:
		s, err := distribution.NewNumber(string(v))
		return s, err == nil
	}
	return distribution.Scalar{}, false
}

// TestBoolRowKeyRefused pins that a boolean key never reaches a shard:
// placement has no boolean scalar, so autocommit hands the statement on and
// routing refuses the row.
func TestBoolRowKeyRefused(t *testing.T) {
	doc := []byte(`{"id":true}`)
	paths := []string{"/id"}
	if _, err := replicatedSQLDocumentPrimaryTuple(doc, paths); err != ErrReplicatedSQLTransactionUnsupported {
		t.Fatalf("autocommit: %v", err)
	}
	key, err := appendDistributedPrimaryKey(nil, doc, paths)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pointForOrderedCompositeKey(key, 1, 12); err != ErrReplicatedTransaction {
		t.Fatalf("routing: %v", err)
	}
	if _, err := appendPrimaryKeyScalars(nil, key); err != ErrReplicatedTransaction {
		t.Fatalf("SQL parameters: %v", err)
	}
}

// TestRowKeyRefusals pins the refusals every engine shares.
func TestRowKeyRefusals(t *testing.T) {
	enc, err := rowkey.New([]string{"/id"})
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range []string{`{}`, `{"id":null}`, `{"id":[1]}`, `{"id":{"a":1}}`} {
		if _, err := enc.Append(nil, []byte(doc), 1<<10); err == nil {
			t.Fatalf("%s: accepted", doc)
		}
	}
	if _, err := enc.Append(nil, []byte(`{"id":"0123456789"}`), 8); err != rowkey.ErrKeyTooLarge {
		t.Fatalf("oversized key: %v", err)
	}
	out, err := enc.Append([]byte("keep"), []byte(`{"id":"0123456789"}`), 8)
	if err == nil || string(out) != "keep" {
		t.Fatalf("refusal changed dst: %q", out)
	}
}
