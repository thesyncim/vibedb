package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func lciDoc(i int) []byte {
	// High-entropy payload prevents leaf dictionary collapse so 64 KiB leaves
	// fill realistically and split into >= 100 ordered leaves quickly.
	var payload [1024]byte
	x := uint64(i)*0x9e3779b97f4a7c15 + 1
	for j := 0; j < len(payload); j += 16 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		const hexDigits = "0123456789abcdef"
		for k := range 16 {
			payload[j+k] = hexDigits[(x>>(k*4))&0xf]
		}
	}
	return fmt.Appendf(nil, `{"id":%d,"p":"%s"}`, i, payload[:])
}

func openManyLeafTable(tb testing.TB, count int) (*Table, func()) {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "lci.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	opts := Options{
		ResidentBytes: 64 << 20,
		Backend:       BackendPortable,
	}
	builder, err := store.NewBuilder(opts.Table)
	if err != nil {
		tb.Fatal(err)
	}
	for i := range count {
		if err := builder.Append(benchReadKey(i), lciDoc(i)); err != nil {
			tb.Fatal(err)
		}
	}
	built, err := builder.Build()
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := CreateFromPrimary(built, file, opts); err != nil {
		tb.Fatal(err)
	}
	table, err := Open(file, opts)
	if err != nil {
		tb.Fatal(err)
	}
	return table, func() {
		if closeErr := table.Close(); closeErr != nil {
			tb.Fatal(closeErr)
		}
		_ = file.Close()
	}
}

func TestLeafDirectoryLCIPointAndRangeParity(t *testing.T) {
	// 12,000 fixed-width shared-prefix keys with ~530 B high-entropy docs -> > 100 64 KiB leaves.
	const count = 12_000
	table, done := openManyLeafTable(t, count)
	defer done()

	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	router := table.primaryRouter.Load()
	if router == nil {
		t.Fatal("expected non-nil primaryRouter")
	}
	gen := snap.state.root.Generation
	t.Logf("router leaves=%d gen=%d", router.Len(), gen)
	if router.Len() < lciMinLeaves {
		t.Fatalf("expected >= %d leaves to activate LCI1, got %d", lciMinLeaves, router.Len())
	}

	dir := table.leafDirLCIFor(router, gen)
	if dir == nil || !dir.eligible {
		t.Fatalf("expected LCI1 eligible on %d leaves: dir=%+v", router.Len(), dir)
	}
	t.Logf("LCI1 active: fences=%d uniform=%v prefix=%q segs=%d dirBytes=%d",
		len(dir.fences), dir.uniformLen, dir.prefix, dir.model.SegmentCount(), dir.model.IndexBytes())

	// 1. Exact route parity against ResidentPrimaryRouter.Route for EVERY leaf fence.
	for rank := 0; rank < router.Len(); rank++ {
		r, ok := router.RouteAtRank(rank)
		if !ok {
			t.Fatalf("RouteAtRank(%d) failed", rank)
		}
		if f, ok := router.UpperFence(r); ok {
			got, gok := table.routePrimaryWithLCI(snap.state.root.StoreID, router, gen, f)
			want, wok := router.Route(f)
			if gok != wok || got.Rank() != want.Rank() || got.Bucket != want.Bucket || got.Hash != want.Hash {
				t.Fatalf("fence rank=%d key=%q mismatch: got=%+v want=%+v", rank, f, got, want)
			}
		}
	}

	// 2. Exact point reads and ContainsKey across hits & boundaries.
	var buf []byte
	for i := 0; i < count; i += 13 {
		k := []byte(benchReadKey(i))
		got, gok := table.routePrimaryWithLCI(snap.state.root.StoreID, router, gen, k)
		want, wok := router.Route(k)
		if gok != wok || got.Rank() != want.Rank() || got.Bucket != want.Bucket || got.Hash != want.Hash {
			t.Fatalf("key %q route mismatch: got=(rank=%d b=%d) want=(rank=%d b=%d)",
				k, got.Rank(), got.Bucket, want.Rank(), want.Bucket)
		}
		var ok bool
		buf, ok, err = snap.AppendRaw(buf[:0], k)
		if err != nil || !ok {
			t.Fatalf("AppendRaw(%q): ok=%v err=%v", k, ok, err)
		}
		if !bytes.Equal(buf, lciDoc(i)) {
			t.Fatalf("AppendRaw(%q) payload mismatch", k)
		}
		exists, cerr := snap.ContainsKey(k)
		if cerr != nil || !exists {
			t.Fatalf("ContainsKey(%q): exists=%v err=%v", k, exists, cerr)
		}
	}

	// 3. Misses, below-min, above-max, and non-matching prefix/length fallback.
	for _, miss := range [][]byte{
		[]byte("user-000000000-extra"), // different length -> fallback
		[]byte("aaaa-000000001"),       // below min prefix -> fallback
		[]byte("zzzz-999999999"),       // above max prefix -> fallback
		[]byte(fmt.Sprintf("user-%09d", count+500)),
	} {
		got, gok := table.routePrimaryWithLCI(snap.state.root.StoreID, router, gen, miss)
		want, wok := router.Route(miss)
		if gok != wok || got.Rank() != want.Rank() || got.Bucket != want.Bucket {
			t.Fatalf("miss %q route mismatch: got=%+v want=%+v", miss, got, want)
		}
		exists, cerr := snap.ContainsKey(miss)
		if cerr != nil || exists {
			t.Fatalf("ContainsKey(%q) = (%v,%v), want (false,nil)", miss, exists, cerr)
		}
	}
}

func TestLeafDirectoryLCIZeroAllocWarm(t *testing.T) {
	table, done := openManyLeafTable(t, 12_000)
	defer done()
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	key := []byte(benchReadKey(6_000))
	buf := make([]byte, 0, 512)
	buf, _, err = snap.AppendRaw(buf[:0], key)
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(500, func() {
		var ok bool
		var rerr error
		buf, ok, rerr = snap.AppendRaw(buf[:0], key)
		if rerr != nil || !ok {
			t.Fatalf("AppendRaw: ok=%v err=%v", ok, rerr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm Snapshot.AppendRaw allocs/run = %.2f, want 0", allocs)
	}

	router := table.primaryRouter.Load()
	gen := snap.state.root.Generation
	var sink storeio.ResidentPrimaryRoute
	routeAllocs := testing.AllocsPerRun(500, func() {
		sink, _ = table.routePrimaryWithLCI(snap.state.root.StoreID, router, gen, key)
	})
	_ = sink
	if routeAllocs != 0 {
		t.Fatalf("routePrimaryWithLCI allocs/run = %.2f, want 0", routeAllocs)
	}
}

func TestLeafDirectoryLCISmallTableSkipped(t *testing.T) {
	table, done := openBenchReadTable(t, 100)
	defer done()
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	router := table.primaryRouter.Load()
	if router != nil && router.Len() < lciMinLeaves {
		if dir := table.leafDirLCIFor(router, snap.state.root.Generation); dir != nil {
			t.Fatalf("expected nil LCI1 directory for small table with %d leaves", router.Len())
		}
	}
}

func BenchmarkLeafDirectoryLCIRoute(b *testing.B) {
	const count = 12_000
	table, done := openManyLeafTable(b, count)
	defer done()
	snap, err := table.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	router := table.primaryRouter.Load()
	gen := snap.state.root.Generation
	storeID := snap.state.root.StoreID
	dir := table.leafDirLCIFor(router, gen)
	if dir == nil || !dir.eligible {
		b.Fatalf("expected eligible LCI1 directory (leaves=%d)", router.Len())
	}

	const qCount = 4096
	keys := make([][]byte, qCount)
	for i := range qCount {
		keys[i] = []byte(benchReadKey((i * 7919) % count))
	}
	mask := qCount - 1

	b.Run("LCI1", func(b *testing.B) {
		b.ReportMetric(float64(dir.model.IndexBytes()), "idxB")
		b.ReportAllocs()
		var sink storeio.ResidentPrimaryRoute
		for i := range b.N {
			sink, _ = table.routePrimaryWithLCI(storeID, router, gen, keys[i&mask])
		}
		_ = sink
	})
	b.Run("RouterRoute", func(b *testing.B) {
		b.ReportAllocs()
		var sink storeio.ResidentPrimaryRoute
		for i := range b.N {
			sink, _ = router.Route(keys[i&mask])
		}
		_ = sink
	})
}
