package driver

import (
	"errors"
	"math"
	"testing"
)

func TestGraphWalkSparseBudget(t *testing.T) {
	var w graphWalk
	// Exercise collisions, rehashing, zero and MaxUint32.
	for i := range uint32(maxGraphVertices) {
		if err := w.enqueue(i * 65537); err != nil {
			t.Fatal(i, err)
		}
	}
	for i := range uint32(maxGraphVertices) {
		id := i * 65537
		if err := w.enqueue(id); err != nil || w.queue[w.seen[w.bucket(id)]-1] != id {
			t.Fatal(i, err)
		}
	}
	if err := w.enqueue(math.MaxUint32 - 1); !errors.Is(err, ErrGraphLimit) {
		t.Fatal(err)
	}
	w.probes = maxGraphProbes
	if err := w.step(); !errors.Is(err, ErrGraphLimit) {
		t.Fatal(err)
	}
}
