package replicatedstate

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

type limitPointReadAdmission struct {
	limit   int
	offered []int
}

func (admission *limitPointReadAdmission) AdmitRead(valueBytes int) bool {
	admission.offered = append(admission.offered, valueBytes)
	return valueBytes <= admission.limit
}

// TestPointReadAdmittedRefusalDoesNotPoisonTheMachine checks that a refused
// admission is a caller resource refusal: nothing is copied, the machine
// stays usable, and the same read succeeds once admitted.
func TestPointReadAdmittedRefusalDoesNotPoisonTheMachine(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte("doc")
	value := []byte(`{"email":"a","n":1}`)
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: key, Value: value,
		}}},
	))
	if err != nil {
		t.Fatal(err)
	}
	maximum := fixture.base.Limits.MaxDocumentBytes
	refuse := &limitPointReadAdmission{limit: len(value) - 1}
	result, err := fixture.machine.PointReadAdmittedInto(1, key, publication.Applied, maximum, nil, refuse)
	if !errors.Is(err, ErrPointReadNotAdmitted) || result.Found || result.Value != nil {
		t.Fatalf("refused read result=%+v err=%v", result, err)
	}
	if len(refuse.offered) != 1 || refuse.offered[0] != len(value) {
		t.Fatalf("offered=%v want exactly [%d]", refuse.offered, len(value))
	}
	if poison := fixture.machine.poisonError(); poison != nil {
		t.Fatalf("admission refusal poisoned the machine: %v", poison)
	}
	admit := &limitPointReadAdmission{limit: len(value)}
	result, err = fixture.machine.PointReadAdmittedInto(1, key, publication.Applied, maximum, nil, admit)
	if err != nil || !result.Found || !bytes.Equal(result.Value, value) {
		t.Fatalf("admitted read result=%+v err=%v", result, err)
	}
	missing := &limitPointReadAdmission{}
	result, err = fixture.machine.PointReadAdmittedInto(1, []byte("missing"), publication.Applied, maximum, nil, missing)
	if err != nil || result.Found || len(missing.offered) != 0 {
		t.Fatalf("missing read result=%+v offered=%v err=%v", result, missing.offered, err)
	}
}
