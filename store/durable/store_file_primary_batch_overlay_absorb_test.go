package durable

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestPrimaryBatchOverlayAbsorbKeepsOverlayRows fills one exact-indexed leaf's
// row overlay until the overlay's byte reservation is spent, then replaces one
// more, untouched row. The overlay declines that batch, so it takes the
// copy-on-write path and absorbs the pending overlay into the rewritten leaf
// in the same generation. Every row keeps its posting slot, so the leaf is
// eligible for the column patcher — which rewrites the published base stripe
// and knows only the batch's own replacement. The absorbed rows must survive
// the fold that follows.
//
// The overlay is filled once with replacements of existing rows and once with
// inserted rows, whose overlay-chosen slots the rewritten leaf has to keep.
func TestPrimaryBatchOverlayAbsorbKeepsOverlayRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		inserts bool
	}{
		{name: "absorbed replacements"},
		{name: "absorbed inserts", inserts: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kind := indexedSplitKinds[0]
			options := indexedSplitOptions(kind)
			options.InlineValueBytes = 6 << 10
			options.MaxDocumentBytes = 8 << 10
			collection, file := createIndexedSplitCollection(t, options)
			closed := false
			defer func() {
				if !closed {
					_ = collection.Close()
				}
			}()

			const (
				rows = 96
				// extra bounds the rows the insert variant may add.
				extra = 32
			)
			rng := rand.New(rand.NewSource(7))
			payloads := make([]string, rows+extra)
			for id := range payloads {
				raw := make([]byte, 150)
				rng.Read(raw)
				payloads[id] = fmt.Sprintf("%x", raw)
			}
			doc := func(id int, n int64, grow int) []byte {
				return fmt.Appendf(nil, `{"n":%d,"payload":"%s%s","tag":"%s"}`,
					n, payloads[id], strings.Repeat("a", grow), indexedSplitTag(id))
			}
			ref := make(map[string]string, rows+extra)
			put := func(ids []int, value func(id int) []byte) {
				t.Helper()
				if err := collection.Update(func(batch *WriteBatch) error {
					for _, id := range ids {
						if err := batch.Put(indexedSplitKey(id), value(id)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for _, id := range ids {
					ref[string(indexedSplitKey(id))] = string(value(id))
				}
			}
			// Two batches above the insert-overlay bound publish the seed through
			// the copy-on-write path, and the physical flush leaves it as one
			// sealed leaf with an empty overlay.
			seed := make([]int, rows)
			for id := range seed {
				seed[id] = id
			}
			put(seed[:rows/2], func(id int) []byte { return doc(id, 5, 0) })
			put(seed[rows/2:], func(id int) []byte { return doc(id, 5, 0) })
			if err := flushPhysicalForTest(collection); err != nil {
				t.Fatal(err)
			}
			router := collection.primaryRouter.Load()
			route, ok := router.Route(indexedSplitKey(0))
			if !ok {
				t.Fatal("seed row has no route")
			}
			if router.Len() != 1 {
				t.Fatalf("seed spans %d leaves, want one", router.Len())
			}

			// room is the overlay's own admission arithmetic: the leaf's encoded
			// payload plus the pending raw growth must stay within one maximum
			// extent.
			maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes -
				storeio.PageHeaderSize - storeio.PageTrailerSize
			room := func() int {
				t.Helper()
				lease, err := collection.primaryRouter.Load().AcquireLeaf(
					collection.cache, route,
				)
				if err != nil {
					t.Fatal(err)
				}
				defer lease.Release()
				stripe, ok := storeio.AdmittedCompactPrimaryStripe(
					lease.Page(), collection.storeID, route.Bucket,
				)
				if !ok {
					t.Fatal("seed leaf is not an admitted compact stripe")
				}
				pendingRaw, _ := collection.primaryUnifiedOverlay.pendingBucketDeltas(
					route.Bucket,
				)
				return maxPayload - stripe.EncodedPayloadBytes() - pendingRaw
			}
			assertOverlaid := func(what string, id int) {
				t.Helper()
				if !collection.primaryUnifiedOverlay.pendingBucket(route.Bucket) {
					t.Fatalf("%s %d left the row overlay (room %d)", what, id, room())
				}
			}
			inserted := 0
			if tc.inserts {
				// Whole rows first; the replacements below spend what is left.
				for id := rows; id < rows+extra && room() > 12<<10; id++ {
					put([]int{id}, func(id int) []byte { return doc(id, 5, 4000) })
					assertOverlaid("insert", id)
					inserted++
				}
				if inserted < 2 {
					t.Fatalf("only %d rows were inserted through the overlay", inserted)
				}
			}
			replaced := 0
			for id := 0; id < rows-1; id++ {
				free := room()
				if free <= 24 {
					break
				}
				grow := min(5000, free-12)
				put([]int{id}, func(id int) []byte { return doc(id, 5, grow) })
				assertOverlaid("replacement", id)
				replaced++
			}
			if inserted+replaced < 2 || room() > 24 {
				t.Fatalf("overlay reservation not spent: %d inserts, %d replacements, room %d",
					inserted, replaced, room())
			}

			// One scalar grows by more than the remaining reservation.
			commits := collection.Stats().DeviceCommits
			put([]int{rows - 1}, func(id int) []byte {
				return doc(id, 555555555555555555, 0)
			})
			if collection.primaryUnifiedOverlay.pendingBucket(route.Bucket) {
				t.Fatal("declined replacement did not absorb the pending overlay")
			}
			if got := collection.Stats().DeviceCommits; got != commits {
				t.Fatalf("declined replacement checkpointed (%d device commits) instead of absorbing",
					got-commits)
			}

			closed = true
			assertIndexedSplitDurable(t, collection, file, options, kind, ref)
		})
	}
}
