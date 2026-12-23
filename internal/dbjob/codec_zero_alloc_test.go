package dbjob

import (
	"context"
	"testing"
)

func TestCodecAndFileStorePrepareZeroAllocs(t *testing.T) {
	d := codecBenchDirectory()
	raw, err := encode(&d)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(raw))
	if allocs := testing.AllocsPerRun(500, func() {
		out, err := encodeInto(buf, &d)
		if err != nil || len(out) != len(raw) {
			panic("encodeInto failed")
		}
	}); allocs != 0 {
		t.Fatalf("encodeInto allocs=%v, want 0", allocs)
	}
	rows := make([]Record, len(d.Active)+len(d.History)+2)
	var got directory
	if allocs := testing.AllocsPerRun(500, func() {
		if err := decodeInto(raw, &got, rows); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("decodeInto allocs=%v, want 0", allocs)
	}
	f := &FileStore{current: raw}
	if _, err := f.prepare(func(dir *directory) (bool, error) {
		dir.Active[0].Progress++
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		out, err := f.prepare(func(dir *directory) (bool, error) {
			dir.Active[0].Progress++
			return true, nil
		})
		if err != nil || len(out) == 0 {
			panic("prepare failed")
		}
	}); allocs != 0 {
		t.Fatalf("FileStore.prepare allocs=%v, want 0", allocs)
	}

	// Verify SwapJobs reuses scratch/image buffers without allocating warm.
	swapStore := &FileStore{Path: t.TempDir() + "/jobs"}
	defer swapStore.Close()
	d2 := codecBenchDirectory()
	d2.Revision++
	raw2, err := encode(&d2)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// Warm both alternating image and scratch buffers.
	for range 2 {
		cur, err := swapStore.LoadJobs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := swapStore.SwapJobs(ctx, cur, raw); !ok || err != nil {
			t.Fatalf("warmup swap 1: ok=%v err=%v", ok, err)
		}
		if ok, err := swapStore.SwapJobs(ctx, raw, raw2); !ok || err != nil {
			t.Fatalf("warmup swap 2: ok=%v err=%v", ok, err)
		}
		raw, raw2 = raw2, raw
	}
	if allocs := testing.AllocsPerRun(20, func() {
		if ok, err := swapStore.SwapJobs(ctx, swapStore.current, raw2); !ok || err != nil {
			panic("swap failed")
		}
		raw, raw2 = raw2, raw
	}); allocs != 0 {
		t.Fatalf("FileStore.SwapJobs allocs=%v, want 0", allocs)
	}
}
