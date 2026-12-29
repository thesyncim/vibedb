package storeio

import (
	"go/parser"
	"go/token"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/alp"
)

const alpSpanPoolMaxCap = 4096

func isRaceBuild() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestMemlifePoolsReuseAndCapGuard(t *testing.T) {
	race := isRaceBuild()
	t.Run("integerGroupKeyScratchPool_reuse", func(t *testing.T) {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()

		buf := integerGroupKeyScratchPool.Get()
		buf[0] = 0x5a
		integerGroupKeyScratchPool.Put(buf)

		reused := integerGroupKeyScratchPool.Get()
		if !race && reused != buf {
			t.Fatalf("expected pooled *[1024]byte reuse, got different pointer")
		}
		if reused == nil {
			t.Fatal("expected non-nil *[1024]byte")
		}
		integerGroupKeyScratchPool.Put(reused)
	})

	t.Run("alpSpanPool_reset_and_cap_guard", func(t *testing.T) {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()

		// Within cap limit: reset to len 0 while preserving capacity.
		okSlice := make([]alp.ColumnSpan, 128, 512)
		okPtr := &okSlice
		alpSpanPool.Put(okPtr)

		got := alpSpanPool.Get()
		if len(*got) != 0 {
			t.Fatalf("expected reset len 0, got %d", len(*got))
		}
		if !race {
			if cap(*got) != 512 {
				t.Fatalf("expected preserved cap 512, got %d", cap(*got))
			}
			if got != okPtr {
				t.Fatalf("expected pooled *[]alp.ColumnSpan reuse within cap")
			}
		}

		// Exactly at cap limit: retained and reset.
		limitSlice := make([]alp.ColumnSpan, 10, alpSpanPoolMaxCap)
		limitPtr := &limitSlice
		alpSpanPool.Put(limitPtr)

		gotLimit := alpSpanPool.Get()
		if len(*gotLimit) != 0 {
			t.Fatalf("expected reset len 0 at cap limit, got %d", len(*gotLimit))
		}
		if !race && (gotLimit != limitPtr || cap(*gotLimit) != alpSpanPoolMaxCap) {
			t.Fatalf("expected slice at cap %d to be retained and reset, got len=%d cap=%d same=%v",
				alpSpanPoolMaxCap, len(*gotLimit), cap(*gotLimit), gotLimit == limitPtr)
		}

		// Over cap limit: dropped instead of returned to pool.
		bigSlice := make([]alp.ColumnSpan, 16, alpSpanPoolMaxCap+1)
		bigPtr := &bigSlice
		alpSpanPool.Put(bigPtr)

		gotAfterBig := alpSpanPool.Get()
		if gotAfterBig == bigPtr {
			t.Fatalf("expected oversized slice (cap=%d) to be dropped", alpSpanPoolMaxCap+1)
		}
		if cap(*gotAfterBig) > alpSpanPoolMaxCap {
			t.Fatalf("expected fresh/bounded slice cap <= %d, got %d", alpSpanPoolMaxCap, cap(*gotAfterBig))
		}
		alpSpanPool.Put(gotAfterBig)
	})
}

func TestMemlifePoolsZeroAllocsWarm(t *testing.T) {
	if isRaceBuild() {
		t.Skip("sync.Pool randomly drops entries under -race")
	}

	// Warm both pools.
	keyBuf := integerGroupKeyScratchPool.Get()
	integerGroupKeyScratchPool.Put(keyBuf)

	spanBuf := alpSpanPool.Get()
	alpSpanPool.Put(spanBuf)

	keyAllocs := testing.AllocsPerRun(100, func() {
		b := integerGroupKeyScratchPool.Get()
		b[0] = 1
		integerGroupKeyScratchPool.Put(b)
	})
	if keyAllocs != 0 {
		t.Fatalf("integerGroupKeyScratchPool warm allocs/run = %.2f, want 0", keyAllocs)
	}

	spanAllocs := testing.AllocsPerRun(100, func() {
		sp := alpSpanPool.Get()
		*sp = append(*sp, alp.ColumnSpan{Start: 0, End: 1})
		alpSpanPool.Put(sp)
	})
	if spanAllocs != 0 {
		t.Fatalf("alpSpanPool warm allocs/run = %.2f, want 0", spanAllocs)
	}
}

func TestMemlifePoolsConcurrentSafety(t *testing.T) {
	const workers = 8
	const iters = 200
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				kb := integerGroupKeyScratchPool.Get()
				kb[i%len(kb)] = byte(id ^ i)
				integerGroupKeyScratchPool.Put(kb)

				sp := alpSpanPool.Get()
				if len(*sp) != 0 {
					t.Errorf("worker %d iter %d: expected empty span slice, got len %d", id, i, len(*sp))
				}
				if i%50 == 0 {
					big := make([]alp.ColumnSpan, 4, alpSpanPoolMaxCap+16)
					alpSpanPool.Put(&big)
					alpSpanPool.Put(sp)
				} else {
					*sp = append(*sp, alp.ColumnSpan{Start: uint32(id), End: uint32(i)})
					alpSpanPool.Put(sp)
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestMemlifeMigratedFilesZeroRawSyncPool(t *testing.T) {
	cases := []struct {
		path          string
		forbidSyncImp bool
	}{
		{path: "compact_primary_integer_groups.go", forbidSyncImp: true},
		{path: "alp_alias.go", forbidSyncImp: true},
		{path: "../../query/file_columnar_group_result.go", forbidSyncImp: true},
	}
	fset := token.NewFileSet()
	for _, tc := range cases {
		data, err := os.ReadFile(tc.path)
		if err != nil {
			t.Fatalf("read %s: %v", tc.path, err)
		}
		src := string(data)
		if strings.Contains(src, "sync.Pool") {
			t.Fatalf("%s still contains raw sync.Pool", tc.path)
		}
		if !strings.Contains(src, "memlife.NewPool") {
			t.Fatalf("%s does not use memlife.NewPool", tc.path)
		}
		if tc.forbidSyncImp {
			file, err := parser.ParseFile(fset, tc.path, data, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse imports %s: %v", tc.path, err)
			}
			for _, imp := range file.Imports {
				if imp.Path.Value == `"sync"` {
					t.Fatalf("%s still imports unused \"sync\"", tc.path)
				}
			}
		}
	}
}
