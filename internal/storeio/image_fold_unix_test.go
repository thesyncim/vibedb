//go:build unix && !race

package storeio

import "testing"

func TestImageOpeningScanReuse(t *testing.T) {
	r, _, _ := imageBatchFixture(t, 256)
	want := r.Position()
	if n := testing.AllocsPerRun(30, func() {
		if err := r.scanTail(); err != nil {
			t.Fatal(err)
		}
		if r.Position() != want || r.openedEnd != want.Offset {
			t.Fatal("opening scan lost the validated journal position")
		}
	}); n != 0 {
		t.Fatalf("opening scan allocated %v times", n)
	}
}
