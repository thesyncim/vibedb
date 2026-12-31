package durable

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/cores"
)

// Use real admitted compact pages, with the table writer held for exactly
// the same lifetime as in foldPendingLeaves.
func checkpointImageFixture(t testing.TB) (*Table, []filePrimaryPendingParent) {
	t.Helper()
	isolatePrimaryFoldCrews(t)
	file, err := os.Create(filepath.Join(t.TempDir(), "checkpoint.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	opts := Options{Backend: BackendPortable, ResidentBytes: 32 << 20, Durability: DurabilitySync}
	rows := lane30EMakeBulkByteRecords(2048, 256)
	if _, err := CreateFromByteRecords(rows, file, opts); err != nil {
		t.Fatal(err)
	}
	tbl, err := Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	tbl.writer.Lock()
	t.Cleanup(func() {
		tbl.writer.Unlock()
		if err := tbl.Close(); err != nil {
			t.Error(err)
		}
	})
	var pending []filePrimaryPendingParent
	for i := 0; i < len(rows); i += 32 {
		route, err := tbl.currentPrimaryResidentRoute(tbl.state.Load(), rows[i].Key)
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) > 0 && pending[len(pending)-1].leafRoute.Bucket == route.Bucket {
			continue
		}
		pending = append(pending, filePrimaryPendingParent{
			resident: route, volatileRef: route.Ref,
			leafRoute: storeio.SegmentedTabletRouterRoute{Bucket: route.Bucket},
		})
		if len(pending) == 4 {
			return tbl, pending
		}
	}
	t.Fatalf("found only %d compact leaves", len(pending))
	return nil, nil
}

func startImageCrew(t testing.TB, tbl *Table) *primaryFoldCrew {
	t.Helper()
	crew, err := tbl.startPrimaryCrew(2)
	if err != nil {
		t.Fatal(err)
	}
	state := tbl.state.Load()
	crew.table, crew.base, crew.visible, crew.generation = tbl, state, state, state.root.Generation+1
	return crew
}

func TestFoldCrewWriterPages(t *testing.T) {
	tbl, pending := checkpointImageFixture(t)
	crew := startImageCrew(t, tbl)
	defer crew.finish()
	layout, err := storeio.MutableStoreLayout(uint32(tbl.options.PageSize))
	if err != nil {
		t.Fatal(err)
	}
	cut := primaryCheckpointCut{
		table: tbl, base: crew.base, visible: crew.visible,
		generation: crew.generation, root: crew.base.root.PrimaryRoot,
	}
	if err := cut.begin(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cut.tx.Abort(); err != nil {
			t.Error(err)
		}
	}()
	out := crew.encode(pending)
	var want [4][]byte
	for i, slot := range out {
		if !slot.ok {
			t.Fatalf("slot %d declined", i)
		}
		want[i] = bytes.Clone(slot.image)
	}
	if &out[0].image[0] != &tbl.primaryLeafScratch[0] ||
		&out[1].image[0] != &tbl.primaryLeafMutationScratch.PageScratch()[0] {
		t.Fatal("first pair did not borrow the two writer pages")
	}
	if crew.pending != nil {
		t.Fatal("crew kept pending parents after wave joined")
	}

	// Simulate failed parallel admissions at slot zero and mid-wave. Retry
	// with the correct identities on the serial path used by foldPendingLeaves.
	bad := slices.Clone(pending)
	bad[0].leafRoute.Bucket = pending[1].leafRoute.Bucket
	bad[2].leafRoute.Bucket = pending[3].leafRoute.Bucket
	out = crew.encode(bad)
	lane := primaryFoldLane{
		page: tbl.primaryLeafScratch, rows: tbl.primaryLeafMutationScratch, builder: tbl.primaryUnifiedBuilder,
	}
	for i := range out {
		if out[i].ok != (i%2 == 1) {
			t.Fatalf("unexpected admission for slot %d", i)
		}
		if out[i].ok {
			if err := tbl.stageFoldedPrimaryLeaf(
				cut.tx, cut.base, &pending[i], layout.DataStart, &out[i].primaryFoldedLeaf,
			); err != nil {
				t.Fatal(err)
			}
		} else {
			stripe, ok := storeio.AdmittedCompactPrimaryStripe(want[i], tbl.storeID, pending[i].leafRoute.Bucket)
			if !ok {
				t.Fatalf("invalid reference page %d", i)
			}
			// Force overflow staging while the next slot is still borrowed.
			// Discard the result and retry from the original page.
			records, err := stripe.RenderRecordsWithScratch(lane.rows)
			if err != nil {
				t.Fatal(err)
			}
			_, err = tbl.encodeFullLeafWithOverflow(&lane, cut.tx, stripe.Header(), records, cut.generation)
			lane.builder.ClearBorrowed()
			if err != nil {
				t.Fatal(err)
			}
			clear(lane.page)
			if err := cut.foldSerial(&lane, &pending[i], layout.DataStart); err != nil {
				t.Fatal(err)
			}
		}
		for j := i + 1; j < len(out); j++ {
			if out[j].ok && !bytes.Equal(out[j].image, want[j]) {
				t.Fatalf("placing slot %d corrupted slot %d", i, j)
			}
		}
	}
	if next := crew.encode(pending[:1]); !next[0].ok || crew.leaves[1].image != nil {
		t.Fatal("short wave kept slot one's page")
	}
}

func TestFoldCrewWriterPagesAbort(t *testing.T) {
	if cores.Count() < 2 {
		t.Skip("single-core checkpoint uses serial path")
	}
	tbl, pending := checkpointImageFixture(t)
	defer func() { tbl.primaryPendingParents = tbl.primaryPendingParents[:0] }()
	tbl.primaryPendingParents = append(tbl.primaryPendingParents, pending...)
	state := tbl.state.Load()
	cut := primaryCheckpointCut{
		table: tbl, base: state, visible: state, part: true,
		generation: state.root.Generation + 1, root: state.root.PrimaryRoot,
	}
	// A closed transaction rejects the first placement. The second page
	// must be returned even though the writer never visited that result.
	if err := cut.begin(); err != nil {
		t.Fatal(err)
	}
	if err := cut.tx.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := cut.foldPendingLeaves(0); !errors.Is(err, storeio.ErrTooManyPages) {
		t.Fatalf("placement error = %v", err)
	}
	crew := primaryFoldCrews.get(2)
	if crew == nil || len(crew.leaves) < 2 {
		t.Fatal("aborted before parallel image staging")
	}
	if crew.table != nil || crew.pending != nil || crew.leaves[0].image != nil || crew.leaves[1].image != nil {
		t.Fatal("failed placement retained writer memory")
	}
	for i := range crew.lanes {
		if crew.lanes[i].page != nil {
			t.Fatal("lane retained a borrowed page")
		}
	}
}

func TestFoldCrewImagesZeroAlloc(t *testing.T) {
	tbl, pending := checkpointImageFixture(t)
	crew := startImageCrew(t, tbl)
	defer crew.finish()
	if allocs := alloctest.PerRun(8, func() {
		out := crew.encode(pending[:2])
		if !out[0].ok || !out[1].ok {
			t.Fatal("fold declined")
		}
	}); allocs != 0 {
		t.Fatalf("warm checkpoint images allocated %g objects", allocs)
	}
}

// Count real worker startup, two checkpoint images and join. The table and
// source pages are resident. Cold evicts each crew, warm checks it back out.
func BenchmarkFoldCrewImages(b *testing.B) {
	for _, name := range []string{"Cold", "Warm"} {
		b.Run(name, func(b *testing.B) {
			tbl, pending := checkpointImageFixture(b)
			for i := range pending[:2] {
				pin, err := tbl.cache.Acquire(pending[i].volatileRef)
				if err != nil {
					b.Fatal(err)
				}
				pin.Release()
			}
			if name == "Warm" {
				crew := startImageCrew(b, tbl)
				crew.encode(pending[:2])
				crew.finish()
			}
			b.ReportAllocs()
			for b.Loop() {
				crew := startImageCrew(b, tbl)
				out := crew.encode(pending[:2])
				ok := len(out) == 2 && out[0].ok && out[1].ok
				crew.finish()
				if !ok {
					b.Fatal("fold declined")
				}
				if name == "Cold" && primaryFoldCrews.get(2) != crew {
					b.Fatal("crew eviction")
				}
			}
		})
	}
}
