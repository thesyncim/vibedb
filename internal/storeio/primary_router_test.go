package storeio

import (
	"bytes"
	"testing"
)

func refPackLexicalWindow(b []byte) uint64 {
	var window uint64
	limit := min(len(b), 8)
	for at := 0; at < limit; at++ {
		window |= uint64(b[at]) << (56 - 8*at)
	}
	return window
}

func TestPackLexicalWindowMatchesReference(t *testing.T) {
	src := []byte{0x00, 0x7f, 0x80, 0xff, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc}
	for n := 0; n <= len(src); n++ {
		sub := src[:n]
		if got, want := packLexicalWindow(sub), refPackLexicalWindow(sub); got != want {
			t.Fatalf("len=%d got=%#x want=%#x", n, got, want)
		}
	}
}

func TestSeenPageRefSetResizeAndDedup(t *testing.T) {
	var set seenPageRefSet
	for i := uint64(1); i <= 100; i++ {
		ref := PageRef{Offset: i * 4096, LogicalID: i + 10, Generation: i%7 + 1, Length: 4096, Kind: PagePrimaryExactPack}
		if !set.add(ref) {
			t.Fatalf("expected first add of %d to return true", i)
		}
		if set.add(ref) {
			t.Fatalf("expected duplicate add of %d to return false", i)
		}
	}
	if set.used != 100 {
		t.Fatalf("used=%d want=100", set.used)
	}
	for i := uint64(1); i <= 100; i++ {
		ref := PageRef{Offset: i * 4096, LogicalID: i + 10, Generation: i%7 + 1, Length: 4096, Kind: PagePrimaryExactPack}
		if set.add(ref) {
			t.Fatalf("expected re-add of %d after resize to return false", i)
		}
	}
}

func TestSegmentedTabletRouterCopyToAndCompareSuffix(t *testing.T) {
	f := segmentedTabletRouterFence{a: []byte("abc"), b: []byte("defg"), c: []byte("hi")}
	full := []byte("abcdefghi")
	for from := 0; from <= len(full); from++ {
		dst := make([]byte, len(full)-from)
		n := f.copyTo(dst, from)
		if n != len(full)-from || !bytes.Equal(dst, full[from:]) {
			t.Fatalf("from=%d n=%d got=%q want=%q", from, n, dst, full[from:])
		}
	}
	var buf [6]byte
	for _, v := range []uint64{0, 1, 0xffffffff, 0x010203040506, (1 << 48) - 1} {
		segmentedTabletRouterPutUint48(buf[:], v)
		if got := segmentedTabletRouterGetUint48(buf[:]); got != v {
			t.Fatalf("uint48 round-trip got=%#x want=%#x", got, v)
		}
	}
	// Compare suffix parity against two-step reference.
	for _, r := range [][]byte{nil, []byte("de")} {
		for _, s := range [][]byte{nil, []byte("f"), []byte("fg")} {
			for _, k := range [][]byte{nil, []byte("d"), []byte("de"), []byte("def"), []byte("defg"), []byte("defgh"), []byte("df")} {
				var combined []byte
				combined = append(combined, r...)
				combined = append(combined, s...)
				want := bytes.Compare(combined, k)
				got := segmentedTabletRouterCompareFenceSuffixKey(r, s, k)
				if got != want {
					t.Fatalf("r=%q s=%q k=%q got=%d want=%d", r, s, k, got, want)
				}
			}
		}
	}
}

func TestPrimaryRouterHotPathsZeroAllocs(t *testing.T) {
	router := residentPrimaryRouterScalingFixture(t, 1<<14)
	route := mustResidentRoute(t, router, 1<<13)
	key := []byte("f008192")
	if allocs := testing.AllocsPerRun(100, func() {
		_, ok := router.Route(key)
		if !ok {
			t.Fatal("Route miss")
		}
	}); allocs != 0 {
		t.Fatalf("ResidentPrimaryRouter.Route allocs=%v want=0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_, ok := router.ResolveBucketID(route.Bucket)
		if !ok {
			t.Fatal("ResolveBucketID miss")
		}
	}); allocs != 0 {
		t.Fatalf("ResidentPrimaryRouter.ResolveBucketID allocs=%v want=0", allocs)
	}

	view, leaves, _ := segmentedTabletRouterTestView(t, 3072)
	sKey := leaves[1536].Fence
	hash := KeyHashBytes(segmentedTabletRouterTestSeed, sKey)
	bucket := segmentedTabletRouterTestBucket(leaves[1536].Ref)
	if allocs := testing.AllocsPerRun(100, func() {
		r := view.RouteHashed(hash, sKey)
		if r.Bucket != bucket {
			t.Fatalf("RouteHashed bucket=%d want=%d", r.Bucket, bucket)
		}
	}); allocs != 0 {
		t.Fatalf("SegmentedTabletRouterView.RouteHashed allocs=%v want=0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_, _, ok := view.ResolveBucketID(bucket)
		if !ok {
			t.Fatal("ResolveBucketID miss")
		}
	}); allocs != 0 {
		t.Fatalf("SegmentedTabletRouterView.ResolveBucketID allocs=%v want=0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		c := view.LowerBound(sKey)
		if !c.valid {
			t.Fatal("LowerBound invalid")
		}
	}); allocs != 0 {
		t.Fatalf("SegmentedTabletRouterView.LowerBound allocs=%v want=0", allocs)
	}
}
