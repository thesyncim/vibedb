package replication

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestMutationStatementTimesRoundTrip(t *testing.T) {
	times := hlc.NewStatementTimes(1, 2, 3)
	plain := []Mutation{
		{Kind: MutationPut, Key: []byte("a"), Value: []byte(`{"a":1}`)},
		{Kind: MutationPutDigestEqual, Key: []byte("b"), Value: []byte(`{"b":2}`), ExpectedValueLength: 4, ExpectedValueDigest: Digest{1}},
		{Kind: MutationDelete, Key: []byte("c")},
	}
	timed := append([]Mutation(nil), plain...)
	timed[0].Times, timed[1].Times = &times, &times
	encode := func(m []Mutation) []byte {
		raw, _, err := AppendTransactionMutationBytes(nil, []RelationMutationBatch{{Relation: 1, Mutations: m}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	before, after := encode(plain), encode(timed)
	if len(after)-len(before) != 2*hlc.StatementTimesBytes {
		t.Fatalf("two timed rows cost %d bytes", len(after)-len(before))
	}
	if err := validateMutationBytes(after, 3); err != nil {
		t.Fatal(err)
	}
	it := MutationIterator{remaining: 3, b: after}
	for i := 0; it.Next(); i++ {
		got := it.Mutation()
		if !bytes.Equal(got.Value, timed[i].Value) || !hlc.EqualStatementTimes(got.Times, timed[i].Times) ||
			got.ExpectedValueDigest != timed[i].ExpectedValueDigest {
			t.Fatalf("mutation %d = %+v", i, got)
		}
	}
	// The times are under the digest.
	a, err := TransactionMutationDigest([]RelationMutationBatch{{Relation: 1, Mutations: timed}})
	if err != nil {
		t.Fatal(err)
	}
	other := hlc.NewStatementTimes(1, 2, 4)
	timed[1].Times = &other
	b, err := TransactionMutationDigest([]RelationMutationBatch{{Relation: 1, Mutations: timed}})
	if err != nil || a == b {
		t.Fatalf("digest ignores the times: %v", err)
	}
	unset := hlc.NewStatementTimes(1, 2, 0)
	for name, bad := range map[string]Mutation{
		"unset":  {Kind: MutationPut, Key: []byte("a"), Value: []byte("1"), Times: &unset},
		"delete": {Kind: MutationDelete, Key: []byte("a"), Times: &times},
	} {
		if validateMutation(bad) == nil {
			t.Errorf("%s times accepted", name)
		}
	}
}
