package gateway

import (
	"bytes"
	"encoding/json"
	"math/big"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rowkey"
)

// FuzzRowKeyMatchesPredicateKey checks the two live ways to a key on
// arbitrary scalars: a document's own key and the key a predicate on the
// same value builds. It also checks that decoding a key into the scalars the
// SQL-parameter paths ship and encoding those again returns the same bytes.
func FuzzRowKeyMatchesPredicateKey(f *testing.F) {
	for i, v := range rowKeyCorpus {
		f.Add(v, rowKeyCorpus[(i+7)%len(rowKeyCorpus)])
	}
	enc, err := rowkey.New([]string{"/a", "/b"})
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		scalarA, okA := predicateScalar(a)
		scalarB, okB := predicateScalar(b)
		if !okA || !okB {
			return
		}
		key, err := enc.Append(nil, []byte(`{"a":`+a+`,"b":`+b+`}`), 1<<20)
		if err != nil {
			return
		}
		want, ok := appendReplicatedSQLTupleKey(nil, []distribution.Scalar{scalarA, scalarB})
		if !ok || !bytes.Equal(key, want) {
			t.Fatalf("(%s, %s): document key %x, predicate key %x (%v)", a, b, key, want, ok)
		}
		scalars, err := appendPrimaryKeyScalars(nil, key)
		if err != nil {
			t.Fatalf("(%s, %s): decode %x: %v", a, b, key, err)
		}
		again, ok := appendReplicatedSQLTupleKey(nil, scalars)
		if !ok || !bytes.Equal(key, again) {
			t.Fatalf("(%s, %s): key %x, re-encoded %x (%v)", a, b, key, again, ok)
		}
	})
}

// FuzzRowKeyOrder checks that key order is value order: bools before
// numbers before strings, numbers by exact value, strings by UTF-8 bytes.
func FuzzRowKeyOrder(f *testing.F) {
	f.Add("1", "2")
	f.Add("-0.5", "1e-9")
	f.Add(`"a"`, `"a\u0000"`)
	f.Add("7", `"7"`)
	f.Add("true", "false")
	enc, _ := rowkey.New([]string{"/k"})
	f.Fuzz(func(t *testing.T, a, b string) {
		ka, errA := enc.Append(nil, []byte(`{"k":`+a+`}`), 1<<20)
		kb, errB := enc.Append(nil, []byte(`{"k":`+b+`}`), 1<<20)
		if errA != nil || errB != nil {
			return
		}
		va, okA := orderValue(a)
		vb, okB := orderValue(b)
		if !okA || !okB {
			return
		}
		if got, want := bytes.Compare(ka, kb), compareOrderValues(va, vb); got != want {
			t.Fatalf("%s vs %s: key order %d, value order %d", a, b, got, want)
		}
	})
}

type orderVal struct {
	rank int // 0 bool, 1 number, 2 string
	b    bool
	n    *big.Rat
	s    string
}

func orderValue(text string) (orderVal, bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil || dec.More() {
		return orderVal{}, false
	}
	switch v := v.(type) {
	case bool:
		return orderVal{rank: 0, b: v}, true
	case json.Number:
		r, ok := new(big.Rat).SetString(string(v))
		return orderVal{rank: 1, n: r}, ok
	case string:
		// encoding/json replaces lone surrogates; skip inputs it rewrites.
		if strings.ContainsRune(v, '\uFFFD') {
			return orderVal{}, false
		}
		return orderVal{rank: 2, s: v}, true
	}
	return orderVal{}, false
}

func compareOrderValues(a, b orderVal) int {
	if a.rank != b.rank {
		if a.rank < b.rank {
			return -1
		}
		return 1
	}
	switch a.rank {
	case 0:
		switch {
		case a.b == b.b:
			return 0
		case !a.b:
			return -1
		}
		return 1
	case 1:
		return a.n.Cmp(b.n)
	}
	return strings.Compare(a.s, b.s)
}
