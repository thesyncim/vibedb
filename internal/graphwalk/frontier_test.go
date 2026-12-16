package graphwalk

import (
	"errors"
	"math"
	"testing"
)

func TestGraphWalkSparseBudget(t *testing.T) {
	var w Frontier
	// Exercise collisions, rehashing, zero and MaxUint32.
	for i := range uint32(MaxVertices) {
		if err := w.Enqueue(i * 65537); err != nil {
			t.Fatal(i, err)
		}
	}
	for i := range uint32(MaxVertices) {
		id := i * 65537
		if err := w.Enqueue(id); err != nil || w.Queue[w.seen[w.bucket(id)]-1] != id {
			t.Fatal(i, err)
		}
	}
	if err := w.Enqueue(math.MaxUint32 - 1); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
}
