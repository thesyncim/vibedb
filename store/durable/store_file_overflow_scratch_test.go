package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPrimaryOverflowScratchGrowsWithObservedValue(t *testing.T) {
	for _, mode := range []DurabilityMode{DurabilitySync, DurabilityBufferedVisible} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			options := primaryBatchOverflowOptions(mode)
			options.MaxDocumentBytes = 1 << 20
			options.ResidentBytes = 32 << 20
			file, err := os.OpenFile(filepath.Join(t.TempDir(), "scratch.vibe"), os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			collection, err := Create(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = collection.Close() }()
			checkCold := func() {
				t.Helper()
				if capacity := cap(collection.overflowValueScratch); capacity > storeio.CommonPrimaryLeafMaxExtentBytes {
					t.Fatalf("cold overflow scratch=%d, reserved unused document ceiling=%d", capacity, options.MaxDocumentBytes)
				}
			}
			checkCold()
			if err := collection.Close(); err != nil {
				t.Fatal(err)
			}
			collection, err = Open(file, options)
			if err != nil {
				t.Fatal(err)
			}
			checkCold()
			first := primaryBatchOverflowDocument("first", 'a', 128<<10)
			second := primaryBatchOverflowDocument("other", 'b', 128<<10)
			for _, document := range [][]byte{first, second, first} {
				if _, err := collection.Put([]byte("key"), document); err != nil {
					t.Fatal(err)
				}
				if err := collection.Flush(); err != nil {
					t.Fatal(err)
				}
				requirePrimaryBatchRaw(t, collection, "key", document)
			}
			if cap(collection.overflowValueScratch) < len(first) || cap(collection.overflowValueScratch) > options.MaxDocumentBytes {
				t.Fatalf("observed overflow scratch=%d for value=%d limit=%d", cap(collection.overflowValueScratch), len(first), options.MaxDocumentBytes)
			}
			storage := &collection.overflowValueScratch[:cap(collection.overflowValueScratch)][0]
			if _, err := collection.Put([]byte("key"), second); err != nil {
				t.Fatal(err)
			}
			if err := collection.Flush(); err != nil {
				t.Fatal(err)
			}
			if storage != &collection.overflowValueScratch[:cap(collection.overflowValueScratch)][0] {
				t.Fatal("same-size steady-state overflow replaced reusable scratch")
			}
			requirePrimaryBatchRaw(t, collection, "key", second)
		})
	}
}

func TestPrimaryOverflowLZ4CompactDiskAndZeroAllocRead(t *testing.T) {
	options := testFileStoreOptions()
	options.Durability = DurabilitySync
	path := filepath.Join(t.TempDir(), "overflow-lz4.vjc")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	col, err := Create(file, options)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if col.overflowCompressScratch != nil || col.overflowPreparedScratch != nil {
		t.Fatal("idle table eagerly allocated overflow compression scratch")
	}

	const count = 32
	docs := make([][]byte, count)
	clause := strings.Repeat(`{"article":"410","court":"STJ","summary":"resolucao do contrato-promessa por incumprimento definitivo"},`, 180)
	for i := range count {
		docs[i] = []byte(fmt.Sprintf(`{"clauses":[%s{"end":true}],"id":%d}`, clause, i))
		if _, err := col.Put([]byte(fmt.Sprintf("doc:%04d", i)), docs[i]); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	var logical int64
	for _, d := range docs {
		logical += int64(len(d))
	}
	// 32 x ~20 KiB = ~640 KiB logical; with LZ4 compact overflow extents each
	// document occupies 1 x 4 KiB page (~128 KiB total + small leaf/metadata).
	if info.Size() >= logical/2 {
		t.Fatalf("LZ4 overflow .vjc size = %d B for %d B logical (expected < %d B)",
			info.Size(), logical, logical/2)
	}
	if err := col.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reopened.Close()
	snap, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	key := []byte("doc:0015")
	dst := make([]byte, 0, len(docs[15]))
	out, found, err := snap.AppendRaw(dst[:0], key)
	if err != nil || !found || !bytes.Equal(out, docs[15]) {
		t.Fatalf("warm AppendRaw mismatch: found=%t err=%v len=%d/%d", found, err, len(out), len(docs[15]))
	}
	dst = out[:0]
	if allocs := alloctest.PerRun(200, func() {
		var runErr error
		var ok bool
		dst, ok, runErr = snap.AppendRaw(dst[:0], key)
		if runErr != nil || !ok {
			panic("AppendRaw overflow failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm LZ4 overflow AppendRaw allocations = %g, want 0", allocs)
	}
}
