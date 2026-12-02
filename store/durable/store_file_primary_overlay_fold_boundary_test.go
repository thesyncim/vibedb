package durable

import (
	"fmt"
	"strings"
	"testing"
)

// TestPrimaryOverlayFoldHidesRecordsAnEarlierFoldConsumed pins the lower
// fold boundary. With a snapshot held open the overlay arena cannot be
// recycled, so records an earlier fold consumed stay in it. A later fold that
// keeps the visible generation must not make them readable again: here the
// row was rewritten and then deleted after its record was consumed, and a
// snapshot opened and closed afterwards must leave the live read finding no
// row.
func TestPrimaryOverlayFoldHidesRecordsAnEarlierFoldConsumed(t *testing.T) {
	for _, sizes := range [][2]int{{40, 220}, {40, 40}, {220, 40}, {220, 220}} {
		t.Run(fmt.Sprintf("first-%d-second-%d", sizes[0], sizes[1]), func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 1024)
			member := members[1:]
			collection := member[0].Collection
			document := func(n, padding int) string {
				return fmt.Sprintf(`{"n":%d,"p":"%s"}`, n, strings.Repeat("x", padding))
			}
			overlayAbsorbTestUpdate(t, group, 1, member, []string{"k"}, []string{document(1, sizes[0])})
			held, err := SnapshotCollections(member)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			overlayAbsorbTestUpdate(t, group, 2, member, []string{"k"}, []string{document(2, sizes[1])})
			overlayAbsorbTestUpdate(t, group, 3, member, []string{"k"}, []string{""})
			if got, found := collectionDoc(t, collection, "k"); found {
				t.Fatalf("after the delete: k = %.24q", got)
			}
			var transient DatabaseSnapshot
			if err := SnapshotCollectionsInto(&transient, member); err != nil {
				t.Fatal(err)
			}
			if err := transient.Close(); err != nil {
				t.Fatal(err)
			}
			if got, found := collectionDoc(t, collection, "k"); found {
				t.Fatalf("after a snapshot opened and closed: deleted k = %.24q", got)
			}
			if contains, err := collection.ContainsKey([]byte("k")); err != nil || contains {
				t.Fatalf("after a snapshot opened and closed: ContainsKey(k) = %t, %v", contains, err)
			}
			// The writer resolves the current row through the same lookup: a
			// reinsert must see the row absent and the new value must win.
			overlayAbsorbTestUpdate(t, group, 4, member, []string{"k"}, []string{document(4, sizes[0])})
			if got, found := collectionDoc(t, collection, "k"); !found || got != document(4, sizes[0]) {
				t.Fatalf("after reinsert: k = %.24q, %t", got, found)
			}
		})
	}
}
