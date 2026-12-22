package replication

import (
	"bytes"
	"testing"
)

func TestMutationReturnDocFlagRoundTripAndBounds(t *testing.T) {
	base := testCommand()
	base.Batches = []RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []Mutation{
				{Kind: MutationPutAbsent, Key: []byte("a"), Value: []byte(`{"id":"a"}`), ReturnDoc: true},
				{Kind: MutationDelete, Key: []byte("b"), ReturnDoc: true},
				{Kind: MutationPut, Key: []byte("c"), Value: []byte(`{"id":"c"}`), ReturnDoc: false},
			},
		},
	}
	encoded, err := AppendCommand(nil, base)
	if err != nil {
		t.Fatal(err)
	}
	plain := base
	plain.Batches = []RelationMutationBatch{
		{
			Relation: 1,
			Mutations: []Mutation{
				{Kind: MutationPutAbsent, Key: []byte("a"), Value: []byte(`{"id":"a"}`)},
				{Kind: MutationDelete, Key: []byte("b")},
				{Kind: MutationPut, Key: []byte("c"), Value: []byte(`{"id":"c"}`)},
			},
		},
	}
	plainEncoded, err := AppendCommand(nil, plain)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) != len(plainEncoded) {
		t.Fatalf("ReturnDoc changed wire size: got %d want %d", len(encoded), len(plainEncoded))
	}
	if bytes.Equal(encoded, plainEncoded) {
		t.Fatal("ReturnDoc command bytes should differ from plain command bytes")
	}

	view, err := OpenCommand(encoded)
	if err != nil {
		t.Fatal(err)
	}
	batches := view.RelationBatches()
	if !batches.Next() {
		t.Fatal("missing batch")
	}
	it := batches.Batch().Mutations()
	want := []bool{true, true, false}
	for i, w := range want {
		if !it.Next() {
			t.Fatalf("missing mutation %d", i)
		}
		if got := it.Mutation().ReturnDoc; got != w {
			t.Fatalf("mutation %d ReturnDoc = %v, want %v", i, got, w)
		}
	}
	if it.Next() {
		t.Fatal("unexpected extra mutation")
	}

	bad := base
	bad.Batches = []RelationMutationBatch{
		{Relation: 1, Mutations: []Mutation{{Kind: MutationCheckAbsent, Key: []byte("x"), ReturnDoc: true}}},
	}
	if _, err := AppendCommand(nil, bad); err == nil {
		t.Fatal("expected error for ReturnDoc on MutationCheckAbsent")
	}
}
