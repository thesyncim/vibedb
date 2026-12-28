//go:build darwin || linux

package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"unsafe"
)

// TestOverlayFootprint reports the heap cost of one large transaction's
// overlay, split into documents, keys, map entries, and mutation structs.
// It runs only when VIBEDB_OVERLAY_FOOTPRINT_ROWS is set.
func TestOverlayFootprint(t *testing.T) {
	rows, _ := strconv.Atoi(os.Getenv("VIBEDB_OVERLAY_FOOTPRINT_ROWS"))
	if rows <= 0 {
		t.Skip("set VIBEDB_OVERLAY_FOOTPRINT_ROWS")
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	width, _ := strconv.Atoi(os.Getenv("VIBEDB_OVERLAY_FOOTPRINT_WIDTH"))
	if width <= 0 {
		stagedInsertRows(t, tx, "t", 0, rows)
	} else {
		stmt, err := tx.Prepare("INSERT INTO t VALUES (?, ?)")
		if err != nil {
			t.Fatal(err)
		}
		pad := strings.Repeat("x", width)
		for i := 0; i < rows; i++ {
			if _, err := stmt.Exec(int64(i), pad); err != nil {
				t.Fatal(err)
			}
		}
		stmt.Close()
	}
	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	var docLen, docCap, keyLen, keyChunk, pendingLen, orderCap int
	if err := c.Raw(func(dc any) error {
		state := dc.(*conn).tx.tables.get("t")
		pendingLen, orderCap = len(state.writes.entries), cap(state.writes.keySpans)
		for i := range state.writes.entries {
			entry := &state.writes.entries[i]
			docLen += len(entry.document())
			docCap += cap(entry.document())
			keyLen += int(state.writes.keySpans[i].len)
		}
		keyChunk = cap(state.writes.keyArena)
		if state.writes.index != nil {
			keyChunk += state.writes.index.ArenaBytes()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	heap := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	per := func(n int) string { return fmt.Sprintf("%.1f B/row", float64(n)/float64(rows)) }
	t.Logf("rows=%d heap=%d (%s) sys=%d", rows, heap, per(int(heap)), after.Sys)
	t.Logf("documents len=%s cap=%s (allocations rounded to size classes)", per(docLen), per(docCap))
	t.Logf("keys len=%s key chunks=%s", per(keyLen), per(keyChunk))
	t.Logf("mutation structs=%s (size %d)", per(pendingLen*int(roundSizeClass(unsafe.Sizeof(txMutation{})))), unsafe.Sizeof(txMutation{}))
	t.Logf("order slice=%s", per(orderCap*int(unsafe.Sizeof(""))))
	rest := int(heap) - docCap - keyChunk - pendingLen*int(roundSizeClass(unsafe.Sizeof(txMutation{}))) - orderCap*int(unsafe.Sizeof(""))
	t.Logf("remainder (pending map buckets and other)=%s", per(rest))
	t.Logf("peak rss before commit=%s", per(int(peakRSS())))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	t.Logf("peak rss after commit=%s", per(int(peakRSS())))
}

func peakRSS() int64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return int64(usage.Maxrss)
	}
	return int64(usage.Maxrss) * 1024
}

func roundSizeClass(n uintptr) uintptr {
	for _, class := range []uintptr{8, 16, 24, 32, 48, 64, 80, 96, 112, 128} {
		if n <= class {
			return class
		}
	}
	return n
}
