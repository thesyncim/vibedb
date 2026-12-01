package replication

import (
	"crypto/sha256"
	"testing"
)

func TestCheckMutationKindsRejectMalformedPayloads(t *testing.T) {
	digest := Digest(sha256.Sum256([]byte("value")))
	for name, mutation := range map[string]Mutation{
		"absence check with value": {Kind: MutationCheckAbsent, Key: []byte("k"), Value: []byte("v")},
		"absence check with compare": {Kind: MutationCheckAbsent, Key: []byte("k"),
			ExpectedValueLength: 5, ExpectedValueDigest: digest},
		"digest check with value": {Kind: MutationCheckDigestEqual, Key: []byte("k"), Value: []byte("v"),
			ExpectedValueLength: 5, ExpectedValueDigest: digest},
		"digest check zero length": {Kind: MutationCheckDigestEqual, Key: []byte("k"), ExpectedValueDigest: digest},
		"digest check zero digest": {Kind: MutationCheckDigestEqual, Key: []byte("k"), ExpectedValueLength: 5},
		"digest check oversized length": {Kind: MutationCheckDigestEqual, Key: []byte("k"),
			ExpectedValueLength: MaxMutationValueBytes + 1, ExpectedValueDigest: digest},
	} {
		t.Run(name, func(t *testing.T) {
			command := testCommand()
			command.Batches[0].Mutations = []Mutation{mutation}
			if _, err := AppendCommand(nil, command); err == nil {
				t.Fatal("malformed check mutation encoded")
			}
		})
	}
}

func TestCheckMutationKindsHaveDistinctTransactionDigests(t *testing.T) {
	digest := Digest(sha256.Sum256([]byte("value")))
	batches := func(mutation Mutation) []RelationMutationBatch {
		return []RelationMutationBatch{{Relation: 1, Mutations: []Mutation{mutation}}}
	}
	seen := map[[32]byte]string{}
	for name, mutation := range map[string]Mutation{
		"absence":        {Kind: MutationCheckAbsent, Key: []byte("k")},
		"delete":         {Kind: MutationDelete, Key: []byte("k")},
		"digest check":   {Kind: MutationCheckDigestEqual, Key: []byte("k"), ExpectedValueLength: 5, ExpectedValueDigest: digest},
		"digest delete":  {Kind: MutationDeleteDigestEqual, Key: []byte("k"), ExpectedValueLength: 5, ExpectedValueDigest: digest},
		"other expected": {Kind: MutationCheckDigestEqual, Key: []byte("k"), ExpectedValueLength: 6, ExpectedValueDigest: digest},
	} {
		got, err := TransactionMutationDigest(batches(mutation))
		if err != nil {
			t.Fatalf("%s digest: %v", name, err)
		}
		if prior, ok := seen[got]; ok {
			t.Fatalf("%s and %s share a transaction mutation digest", name, prior)
		}
		seen[got] = name
		raw, _, err := AppendTransactionMutationBytes(nil, batches(mutation))
		if err != nil {
			t.Fatalf("%s bytes: %v", name, err)
		}
		command := testCommand()
		command.Batches = batches(mutation)
		encoded, err := AppendCommand(nil, command)
		if err != nil {
			t.Fatalf("%s command: %v", name, err)
		}
		view, err := OpenCommand(encoded)
		if err != nil {
			t.Fatalf("%s open: %v", name, err)
		}
		relations := view.RelationBatches()
		if !relations.Next() || string(relations.Batch().MutationBytes()) != string(raw) {
			t.Fatalf("%s canonical bytes differ from the command frame", name)
		}
	}
}
