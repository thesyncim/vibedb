package replicatedstate

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

// recordingBatchAdmission admits values up to a byte limit and records what
// the machine announced and the store offered.
type recordingBatchAdmission struct {
	limit    int
	admitted int
	buffers  [][2]int
	offered  []int
}

func (admission *recordingBatchAdmission) BatchBuffer(length, capacity int) {
	admission.buffers = append(admission.buffers, [2]int{length, capacity})
}

func (admission *recordingBatchAdmission) AdmitRead(valueBytes int) bool {
	admission.offered = append(admission.offered, valueBytes)
	if admission.admitted+valueBytes > admission.limit {
		return false
	}
	admission.admitted += valueBytes
	return true
}

func TestPointReadBatchAdmittedChargesExactValuesWithoutTheRequestCeiling(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	values := [][]byte{[]byte(`{"email":"a","n":1}`), []byte(`{"email":"b","n":22}`)}
	keys := [][]byte{[]byte("a"), []byte("b")}
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: []replication.Mutation{
			{Kind: replication.MutationPut, Key: keys[0], Value: values[0]},
			{Kind: replication.MutationPut, Key: keys[1], Value: values[1]},
		}},
	))
	if err != nil {
		t.Fatal(err)
	}
	packed, err := AppendPointReadBatch(nil, []PointRead{
		{Relation: 1, Key: keys[0]}, {Relation: 1, Key: []byte("missing")}, {Relation: 1, Key: keys[1]},
	})
	if err != nil {
		t.Fatal(err)
	}
	unadmitted, err := fixture.machine.PointReadBatchInto(packed, publication.Applied, MaxPointReadBatchBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	admit := &recordingBatchAdmission{limit: len(values[0]) + len(values[1])}
	admitted, err := fixture.machine.PointReadBatchAdmittedInto(
		packed, publication.Applied, MaxPointReadBatchBytes, nil, admit,
	)
	if err != nil || !bytes.Equal(admitted.Data, unadmitted.Data) || admitted.Fence != unadmitted.Fence {
		t.Fatalf("admitted=%x unadmitted=%x err=%v", admitted.Data, unadmitted.Data, err)
	}
	// The unadmitted form reserves the request ceiling; the admitted one
	// holds the exact header and values.
	if cap(unadmitted.Data) < MaxPointReadBatchBytes || cap(admitted.Data) >= 4<<10 {
		t.Fatalf("capacity unadmitted=%d admitted=%d", cap(unadmitted.Data), cap(admitted.Data))
	}
	if len(admit.offered) != 2 || admit.offered[0] != len(values[0]) || admit.offered[1] != len(values[1]) {
		t.Fatalf("offered=%v", admit.offered)
	}
	if len(admit.buffers) != 3 {
		t.Fatalf("announced buffers=%v, want one per point", admit.buffers)
	}
	for index, buffer := range admit.buffers {
		if buffer[0] > buffer[1] {
			t.Fatalf("buffer %d length %d above capacity %d", index, buffer[0], buffer[1])
		}
	}

	refuse := &recordingBatchAdmission{limit: len(values[0])}
	refused, err := fixture.machine.PointReadBatchAdmittedInto(
		packed, publication.Applied, MaxPointReadBatchBytes, nil, refuse,
	)
	if !errors.Is(err, ErrPointReadNotAdmitted) || refused.Data != nil {
		t.Fatalf("refused batch=%x err=%v", refused.Data, err)
	}
	if poison := fixture.machine.poisonError(); poison != nil {
		t.Fatalf("batch admission refusal poisoned the machine: %v", poison)
	}
	if again, err := fixture.machine.PointReadBatchAdmittedInto(
		packed, publication.Applied, MaxPointReadBatchBytes, nil,
		&recordingBatchAdmission{limit: 1 << 20},
	); err != nil || !bytes.Equal(again.Data, unadmitted.Data) {
		t.Fatalf("read after refusal=%x err=%v", again.Data, err)
	}
}

type acceptBatchAdmission struct{}

func (acceptBatchAdmission) BatchBuffer(int, int) {}
func (acceptBatchAdmission) AdmitRead(int) bool   { return true }

// BenchmarkPointReadBatchFourHits measures the owner's batch read shape: a
// fresh result for four small rows. "ceiling" is the request-ceiling form the
// owner used before admission (the buffer is sized to maxResultBytes);
// "admitted" grows only by the admitted values.
func BenchmarkPointReadBatchFourHits(b *testing.B) {
	fixture := newRelationBundleFixture(b, true)
	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}
	mutations := make([]replication.Mutation, len(keys))
	for index, key := range keys {
		mutations[index] = replication.Mutation{Kind: replication.MutationPut, Key: key,
			Value: []byte(`{"email":"user@example.com","n":12345}`)}
	}
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), fixture.command(b, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: mutations}))
	if err != nil {
		b.Fatal(err)
	}
	reads := make([]PointRead, len(keys))
	for index, key := range keys {
		reads[index] = PointRead{Relation: 1, Key: key}
	}
	packed, err := AppendPointReadBatch(nil, reads)
	if err != nil {
		b.Fatal(err)
	}
	const maximum = 1 << 20
	b.Run("ceiling", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := fixture.machine.PointReadBatchInto(packed, publication.Applied, maximum, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("admitted", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := fixture.machine.PointReadBatchAdmittedInto(
				packed, publication.Applied, maximum, nil, acceptBatchAdmission{},
			); err != nil {
				b.Fatal(err)
			}
		}
	})
}
