package durable

import (
	"bytes"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCheckpointReuseWaitsForPinnedIndex(t *testing.T) {
	values := [2][]byte{[]byte(`{"group":0}`), []byte(`{"group":1}`)}
	c := buildIndexedPrimaryFile(t, t.TempDir(), "checkpoint-*",
		map[string][]byte{"k": values[0]}, primaryExactOverlayTestOptions("/group"))
	flush := func(group int) []byte {
		t.Helper()
		if _, err := c.Put([]byte("k"), values[group]); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		assertFoldMatchesRebuild(t, c, "checkpoint")
		return c.primaryEpoch.exact[0].leaves[0].encoded
	}
	original := flush(1)
	saved := bytes.Clone(original)
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if snap != nil {
			snap.Close()
		}
	}()
	needle := primaryExactTestNeedle(t, "1")
	for i := range 6 {
		flush(i % 2)
		masks, err := snap.AppendIndexMasks(nil, "group", needle)
		if err != nil || primaryExactMaskRows(masks) != 1 || !bytes.Equal(original, saved) {
			t.Fatalf("pinned index changed at flush %d, masks %v, error %v", i, masks, err)
		}
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	snap = nil

	// Keep references so a different allocation cannot reuse an address.
	seen := make(map[*byte]bool)
	for i := range 16 {
		b := flush(i % 2)
		if seen[&b[0]] {
			return
		}
		seen[&b[0]] = true
	}
	t.Fatal("no displaced leaf was reused after readers drained")
}

func TestCheckpointReuseNeverOverwritesPublishedRoots(t *testing.T) {
	var c Table
	var published [65]*fileStoreState
	for i := range published {
		gen := uint64(i + 1)
		published[i] = c.nextFileState(newFileStateRoot(storeio.StateRoot{Generation: gen}), gen*4096, storeio.PageRef{})
	}
	for i, state := range published {
		if gen := uint64(i + 1); state.root.Generation != gen || state.fileEnd != gen*4096 {
			t.Fatalf("publication %d overwritten", i)
		}
	}
}

func TestCheckpointReuseFreeEditBoundary(t *testing.T) {
	c := Table{freeSetLimit: 65536, reusable: make([]storeio.FreeExtent, 64)}
	check := func(last uint32) {
		t.Helper()
		edits := []storeio.ReuseEdit{
			{Index: 0, Before: storeio.FreeExtent{Offset: 4096}},
			{Index: last, Before: storeio.FreeExtent{Offset: 8192}},
			{Index: 0, Before: storeio.FreeExtent{Offset: 12288}},
			{Index: last, Before: storeio.FreeExtent{Offset: 16384}},
		}
		got, err := c.appendFreeAllocationDeltas(nil, edits, 0)
		if err != nil || len(got) != 2 || got[0].Extent.Offset != 4096 || got[1].Extent.Offset != 8192 {
			t.Fatalf("rank %d produced %v, error %v", last, got, err)
		}
	}
	check(63)
	if c.freeAllocMark != nil {
		t.Fatal("small set allocated the stamp table")
	}
	c.reusable = append(c.reusable, storeio.FreeExtent{})
	check(64)
	if len(c.freeAllocMark) != 65 {
		t.Fatalf("stamp count %d", len(c.freeAllocMark))
	}
	c.freeAllocStamp = ^uint32(0)
	check(64)
	c.reusable = c.reusable[:64]
	check(63)
}

func TestPublicationMetadataIsolated(t *testing.T) {
	var zero fileStateRoot
	if zero.full() != (storeio.StateRoot{}) {
		t.Fatal("zero root did not round-trip")
	}
	base := storeio.StateRoot{Generation: 1, PageSize: 4096, DocumentCount: 1, NextLogicalID: 2, IndexCount: 3}
	r := newFileStateRoot(base)
	s := r
	s.Generation++
	s.NextLogicalID++
	s.DocumentCount++
	s.PrimaryRoot.Offset = 4096
	s.ExactIndexRoot.Offset = 8192
	if r.full() != base || s.StateRoot != r.StateRoot {
		t.Fatal("ordinary publication changed catalog")
	}
	expected := base
	expected.Generation++
	expected.NextLogicalID++
	expected.DocumentCount++
	expected.PrimaryRoot.Offset = 4096
	expected.ExactIndexRoot.Offset = 8192
	if s.full() != expected {
		t.Fatal("hot fields lost")
	}
	s.detachMetadata()
	s.IndexCount++
	if r.full() != base || s.full().IndexCount != 4 {
		t.Fatal("catalog update modified pinned state")
	}
}

func BenchmarkFilePublication(b *testing.B) {
	var c Table
	r := newFileStateRoot(storeio.StateRoot{})
	b.ReportAllocs()
	for b.Loop() {
		r.Generation++
		c.state.Store(c.nextFileState(r, 4096, storeio.PageRef{}))
	}
}

func BenchmarkFilePublicationFullRoot(b *testing.B) {
	type oldState struct {
		root     storeio.StateRoot
		fileEnd  uint64
		freeHead storeio.PageRef
	}
	var pending []oldState
	var state atomic.Pointer[oldState]
	var r storeio.StateRoot
	b.ReportAllocs()
	for b.Loop() {
		r.Generation++
		if len(pending) == 0 {
			pending = make([]oldState, 16)
		}
		next := &pending[0]
		pending = pending[1:]
		*next = oldState{root: r, fileEnd: 4096}
		state.Store(next)
	}
}
