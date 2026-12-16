package graphwalk

import (
	"errors"
	"math"
	"testing"
)

func TestGraphWalkSparseBudget(t *testing.T) {
	const boundary = 1 << 16
	w := Frontier{Limit: 12*boundary + 6*boundary}
	// Exercise collisions, rehashing, zero and MaxUint32.
	for i := range uint32(boundary) {
		if err := w.Enqueue(i * 65537); err != nil {
			t.Fatal(i, err)
		}
	}
	for i := range uint32(boundary) {
		id := i * 65537
		if err := w.Enqueue(id); err != nil || w.Queue[w.seen[w.bucket(id)]-1] != id {
			t.Fatal(i, err)
		}
	}
	if err := w.Enqueue(math.MaxUint32 - 1); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
}

func TestFrontierBeyondLegacyLimit(t *testing.T) {
	w := Frontier{Limit: 5 << 20}
	for i := range uint32(200000) {
		if err := w.Enqueue(i * 2654435761); err != nil {
			t.Fatal(i, err)
		}
	}
	if len(w.Queue) != 200000 || w.Bytes() > w.Limit {
		t.Fatal(len(w.Queue), w.Bytes())
	}
	w.Limit = 96
	w.Reset()
	for i := range uint32(8) {
		if err := w.Enqueue(i); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Enqueue(8); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
	if err := w.Enqueue(7); err != nil {
		t.Fatal(err)
	}
}
