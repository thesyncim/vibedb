//go:build unix

package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// VIBEDB_TX_SPILL_THRESHOLD lowers the spill threshold for the whole test
// binary, so any transaction suite can run against disk write sets.
func init() {
	if v, err := strconv.Atoi(os.Getenv("VIBEDB_TX_SPILL_THRESHOLD")); err == nil && v >= 0 {
		txSpillThreshold = v
	}
}

func lowerTxSpillThreshold(t *testing.T, threshold int) {
	t.Helper()
	previous := txSpillThreshold
	txSpillThreshold = threshold
	t.Cleanup(func() { txSpillThreshold = previous })
}

type spillModelEntry struct {
	doc     string
	remove  bool
	existed bool
	rev     uint64
}

// TestTxSpillSetMatchesModel drives the disk write set through random puts,
// rewrites that grow and shrink, deletes, restores, and truncations across
// several hash-table doublings, and compares every observable with a map.
func TestTxSpillSetMatchesModel(t *testing.T) {
	requireTxSpill(t)
	sp, err := openTxSpill(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	set, err := newTxSpillSet(sp)
	if err != nil {
		t.Fatal(err)
	}
	model := map[string]spillModelEntry{}
	var order []string
	rng := rand.New(rand.NewPCG(1, 2))
	check := func() {
		t.Helper()
		if int(set.count) != len(order) {
			t.Fatalf("count = %d, want %d", set.count, len(order))
		}
		for i, key := range order {
			gotKey, m := set.at(i)
			want := model[key]
			if gotKey != key || m.remove != want.remove || m.existed != want.existed ||
				m.conflictRevision != want.rev || (!want.remove && string(m.bytes) != want.doc) {
				t.Fatalf("at(%d) = %q %+v (%q), want %q %+v", i, gotKey, m, m.bytes, key, want)
			}
			got, ok := set.get(key)
			if !ok || string(got.bytes) != string(m.bytes) {
				t.Fatalf("get(%q) = %q %v", key, got.bytes, ok)
			}
		}
	}
	const keys = 200_000
	for step := 0; step < 400_000; step++ {
		key := "k" + strconv.Itoa(rng.IntN(keys))
		switch op := rng.IntN(100); {
		case op < 85:
			doc := strings.Repeat(string(rune('a'+rng.IntN(26))), rng.IntN(80))
			remove := rng.IntN(10) == 0
			existed := rng.IntN(2) == 0
			rev := uint64(step)
			_, present, err := set.put(key, []byte(doc), remove, existed, rev)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := model[key]; ok != present {
				t.Fatalf("put(%q) present = %v, model %v", key, present, ok)
			}
			entry, ok := model[key]
			if !ok {
				order = append(order, key)
				entry = spillModelEntry{existed: existed, rev: rev}
			}
			entry.doc, entry.remove = doc, remove
			model[key] = entry
		case op < 90:
			if _, ok := model[key]; !ok {
				continue
			}
			m := txMutation{bytes: []byte("restored-" + key), existed: rng.IntN(2) == 0, conflictRevision: 7}
			if err := set.restore(key, m); err != nil {
				t.Fatal(err)
			}
			model[key] = spillModelEntry{doc: string(m.bytes), existed: m.existed, rev: 7}
		case op < 91 && len(order) > 0:
			n := rng.IntN(len(order) + 1)
			if err := set.truncate(uint64(n)); err != nil {
				t.Fatal(err)
			}
			for _, dropped := range order[n:] {
				delete(model, dropped)
			}
			order = order[:n]
		}
		if step%50_000 == 0 {
			check()
		}
	}
	check()
	if _, ok := set.get("absent"); ok {
		t.Fatal("absent key found")
	}
}

// currentRSS reads this process's resident set size from ps, which reports
// KiB on both Linux and Darwin.
func currentRSS(t *testing.T) int64 {
	t.Helper()
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		t.Skipf("ps: %v", err)
	}
	kib, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return kib << 10
}

func spillFiles(t *testing.T, path string) []string {
	t.Helper()
	matches, err := filepath.Glob(path + txSpillSuffix + "*")
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

// TestTxSpillTransactionSemantics runs a transaction whose write set moves to
// disk early and checks read-your-writes, repeated rewrites of one key,
// deletes, savepoint rollback, rollback, and commit, and that no spill file
// outlives its transaction.
func TestTxSpillTransactionSemantics(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (-1, 'base')"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	session, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	spilled := func() bool {
		var ok bool
		if err := session.Raw(func(dc any) error {
			if tx := dc.(*conn).tx; tx != nil {
				if state := tx.tables.get("t"); state != nil {
					ok = state.writes.spill != nil
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	value := func(tx *stdsql.Tx, id int) (string, bool) {
		var v string
		err := tx.QueryRow("SELECT v FROM t WHERE id = ?", id).Scan(&v)
		if errors.Is(err, stdsql.ErrNoRows) {
			return "", false
		}
		if err != nil {
			t.Fatal(err)
		}
		return v, true
	}
	count := func(q interface {
		QueryRow(string, ...any) *stdsql.Row
	}) int {
		var n int
		if err := q.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Rollback leaves nothing behind.
	tx, err := session.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "t", 0, 5000)
	if !spilled() {
		t.Fatal("write set did not spill")
	}
	if len(spillFiles(t, path)) != 1 {
		t.Fatalf("spill files = %v", spillFiles(t, path))
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if files := spillFiles(t, path); len(files) != 0 {
		t.Fatalf("spill file survived rollback: %v", files)
	}
	if got := count(db); got != 1 {
		t.Fatalf("rows after rollback = %d", got)
	}

	tx, err = session.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "t", 0, 5000)
	if got := count(tx); got != 5001 {
		t.Fatalf("count in tx = %d", got)
	}
	if v, ok := value(tx, 4321); !ok || v != "value-4321" {
		t.Fatalf("read-your-writes = %q %v", v, ok)
	}
	// Rewrite one key repeatedly, growing and shrinking.
	for i := 0; i < 200; i++ {
		v := strings.Repeat("x", (i*37)%300)
		if _, err := tx.Exec("UPDATE t SET v = ? WHERE id = 7", v); err != nil {
			t.Fatal(err)
		}
		if got, _ := value(tx, 7); got != v {
			t.Fatalf("rewrite %d: got %d bytes, want %d", i, len(got), len(v))
		}
	}
	if _, err := tx.Exec("DELETE FROM t WHERE id >= 4000"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("DELETE FROM t WHERE id = -1"); err != nil {
		t.Fatal(err)
	}
	if got := count(tx); got != 4000 {
		t.Fatalf("count after deletes = %d", got)
	}
	if _, err := tx.Exec("SAVEPOINT s1"); err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "t", 10000, 12000)
	if _, err := tx.Exec("UPDATE t SET v = 'changed' WHERE id < 100"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("DELETE FROM t WHERE id BETWEEN 100 AND 199"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("ROLLBACK TO SAVEPOINT s1"); err != nil {
		t.Fatal(err)
	}
	if got := count(tx); got != 4000 {
		t.Fatalf("count after ROLLBACK TO = %d", got)
	}
	if v, _ := value(tx, 50); v != "value-50" {
		t.Fatalf("row 50 after ROLLBACK TO = %q", v)
	}
	if v, ok := value(tx, 150); !ok || v != "value-150" {
		t.Fatalf("row 150 after ROLLBACK TO = %q %v", v, ok)
	}
	if _, ok := value(tx, 11000); ok {
		t.Fatal("row inserted after savepoint survived ROLLBACK TO")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if files := spillFiles(t, path); len(files) != 0 {
		t.Fatalf("spill file survived commit: %v", files)
	}
	if got := count(db); got != 4000 {
		t.Fatalf("committed rows = %d", got)
	}
	var v string
	if err := db.QueryRow("SELECT v FROM t WHERE id = 7").Scan(&v); err != nil || v != strings.Repeat("x", (199*37)%300) {
		t.Fatalf("row 7 = %d bytes, %v", len(v), err)
	}
}

// TestTxSpillDiskFullRollsBack makes every spill write fail with ENOSPC after
// the write set spills: the failing statement and every later one report it,
// COMMIT rolls back, and no spill file remains.
func TestTxSpillDiskFullRollsBack(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	// Appends are written in large batches, so the third write already
	// lands well inside the transaction.
	writes := 0
	txSpillWriteHook = func(file *os.File, b []byte, off int64) (int, error) {
		writes++
		if writes > 2 {
			return 0, syscall.ENOSPC
		}
		return file.WriteAt(b, off)
	}
	defer func() { txSpillWriteHook = nil }()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare("INSERT INTO t VALUES (?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	var failed error
	for i := 0; i < 20000 && failed == nil; i++ {
		_, failed = stmt.Exec(i, fmt.Sprintf("value-%d", i))
	}
	stmt.Close()
	if !errors.Is(failed, syscall.ENOSPC) {
		t.Fatalf("insert error = %v, want ENOSPC", failed)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (-5, 'later')"); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("statement after failure = %v, want ENOSPC", err)
	}
	if err := tx.QueryRow("SELECT count(*) FROM t").Scan(new(int)); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("read after failure = %v, want ENOSPC", err)
	}
	if err := tx.Commit(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("commit = %v, want ENOSPC", err)
	}
	txSpillWriteHook = nil
	if files := spillFiles(t, path); len(files) != 0 {
		t.Fatalf("spill file survived failure: %v", files)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("rows after failed commit = %d, %v", n, err)
	}
}

// TestTxSpillStaleFilesRemovedOnOpen simulates a crash that left spill files
// behind and checks that opening the database removes them and only them.
func TestTxSpillStaleFilesRemovedOnOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "catalog.vdb")
	db := openStagedTestDB(t, path)
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	stale := []string{path + txSpillSuffix + "123-4", path + txSpillSuffix + "9-1"}
	for _, name := range stale {
		if err := os.WriteFile(name, []byte("stale"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	keep := path + txSpillSuffix + "notours"
	if err := os.WriteFile(keep, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	db = openStagedTestDB(t, path)
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	for _, name := range stale {
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			t.Fatalf("stale spill file %s survived open: %v", name, err)
		}
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("unrelated file removed: %v", err)
	}
}

// TestTxSpillBoundedMemory runs a multi-statement transaction far larger than
// the spill threshold and checks that the Go heap stays flat while the spill
// file grows. VIBEDB_TX_SPILL_ROWS sets the row count (default 300k).
func TestTxSpillBoundedMemory(t *testing.T) {
	requireTxSpill(t)
	rows := 300_000
	if env, _ := strconv.Atoi(os.Getenv("VIBEDB_TX_SPILL_ROWS")); env > 0 {
		rows = env
	} else if testing.Short() {
		t.Skip("short")
	}
	lowerTxSpillThreshold(t, 8<<20)
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare("INSERT INTO t VALUES (?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("p", 200)
	var peakHeap uint64
	var ms runtime.MemStats
	var baseRSS, maxRSS int64
	// The heap the database holds before the transaction (page caches sized
	// by the platform) is not the write set's; only growth past it counts.
	runtime.GC()
	runtime.ReadMemStats(&ms)
	baseHeap := ms.HeapAlloc
	for i := 0; i < rows; i++ {
		if _, err := stmt.Exec(i, pad); err != nil {
			t.Fatal(err)
		}
		if i%(rows/20) == 0 {
			runtime.GC()
			runtime.ReadMemStats(&ms)
			peakHeap = max(peakHeap, ms.HeapAlloc)
			rss := currentRSS(t)
			if i == rows/5 {
				baseRSS = rss
			}
			if i > rows/5 {
				maxRSS = max(maxRSS, rss)
			}
			t.Logf("row %d: rss %d MiB heap %d KiB", i, rss>>20, ms.HeapAlloc>>10)
		}
	}
	stmt.Close()
	runtime.GC()
	runtime.ReadMemStats(&ms)
	peakHeap = max(peakHeap, ms.HeapAlloc)
	var spillBytes, spillDisk int64
	files := spillFiles(t, path)
	if len(files) != 1 {
		t.Fatalf("spill files = %v, want one", files)
	}
	for _, name := range files {
		if info, err := os.Stat(name); err == nil {
			spillBytes += info.Size()
			if st, ok := info.Sys().(*syscall.Stat_t); ok {
				spillDisk += int64(st.Blocks) * 512
			}
		}
	}
	rssBeforeCommit := peakRSS()
	t.Logf("rows=%d spill file=%d MiB (on disk %d MiB) peak heap=%d KiB peak rss before commit=%d MiB",
		rows, spillBytes>>20, spillDisk>>20, peakHeap>>10, rssBeforeCommit>>20)
	// The heap set alone would need ~350 B/row here; the bound is the
	// spill threshold plus the database's own fixed working set.
	if limit := uint64(96 << 20); peakHeap > baseHeap+limit {
		t.Fatalf("peak heap %d MiB exceeds the %d MiB before the transaction by more than %d MiB",
			peakHeap>>20, baseHeap>>20, limit>>20)
	}
	// Flat: from a fifth of the way in to the end, resident memory may not
	// grow by more than one trim window plus slack, however many rows follow.
	if maxRSS > baseRSS+(int64(txSpillTrimBytes)+32<<20) {
		t.Fatalf("rss grew from %d MiB to %d MiB", baseRSS>>20, maxRSS>>20)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	t.Logf("peak rss after commit=%d MiB", peakRSS()>>20)
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != rows {
		t.Fatalf("committed rows = %d, %v", n, err)
	}
}

// A growing spill set returns its old hash slots to the shared transaction
// file. No ordinal from that table belongs to a later table in the same file.
func TestTxSpillRecycledHash(t *testing.T) {
	requireTxSpill(t)
	sp, err := openTxSpill(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	first, err := newTxSpillSet(sp)
	if err != nil {
		t.Fatal(err)
	}
	// A key below the last one makes the set build its hash table.
	for _, k := range []string{"old", "a"} {
		if _, _, err := first.put(k, []byte("original"), false, false, 0); err != nil {
			t.Fatal(err)
		}
	}
	off, size := first.table.off, uint64(len(first.table.mem))
	if err := first.rehash(first.slots * 2); err != nil {
		t.Fatal(err)
	}
	reused, mem, err := sp.tableRegion(size)
	if err != nil {
		t.Fatal(err)
	}
	if reused != off {
		t.Fatal("expected to reuse the freed hash region")
	}
	for i, b := range mem {
		if b != 0 {
			t.Fatalf("recycled hash region byte %d = %d, want zero", i, b)
		}
	}
	if m, ok := first.get("old"); !ok || string(m.bytes) != "original" {
		t.Fatal("original entry lost after growth")
	}
}

func TestTxSpillPooledBufferGrowthAndRelease(t *testing.T) {
	requireTxSpill(t)
	sp, err := openTxSpill(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	set, err := newTxSpillSet(sp)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 512)
	for i := range payload {
		payload[i] = byte(i)
	}
	// Exceed txSpillDataInit (64 KiB) and txSpillEntryInit (512 entries) to verify doubling.
	const count = 600
	for i := range count {
		k := fmt.Sprintf("k-%04d", i)
		if _, _, err := set.put(k, payload, false, false, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := set.flush(); err != nil {
		t.Fatal(err)
	}
	if set.dbuf != nil || set.dbufHolder != nil || set.ebuf != nil || set.ebufHolder != nil {
		t.Fatalf("expected buffers released after flush")
	}
	for i := range count {
		k := fmt.Sprintf("k-%04d", i)
		m, ok := set.get(k)
		if !ok || len(m.bytes) != len(payload) || m.bytes[7] != payload[7] {
			t.Fatalf("entry %s mismatch: ok=%v len=%d", k, ok, len(m.bytes))
		}
	}
	// Append after flush should re-acquire from pool cleanly.
	if _, _, err := set.put("k-extra", payload[:16], false, false, 999); err != nil {
		t.Fatal(err)
	}
	if set.dbufHolder == nil || set.ebufHolder == nil {
		t.Fatalf("expected buffers re-acquired on post-flush append")
	}
	if err := sp.close(); err != nil {
		t.Fatal(err)
	}
	if set.dbuf != nil || set.dbufHolder != nil || set.ebuf != nil || set.ebufHolder != nil {
		t.Fatalf("expected buffers released on spill close")
	}
}

func BenchmarkTxSpillInsertUndo(b *testing.B) {
	sp, err := openTxSpill(filepath.Join(b.TempDir(), "catalog.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer sp.close()
	set, err := newTxSpillSet(sp)
	if err != nil {
		b.Fatal(err)
	}
	doc := []byte("test")
	run := func() {
		if _, _, err := set.put("key", doc, false, false, 0); err != nil {
			b.Fatal(err)
		}
		if err := set.truncate(0); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestTxSpillAddressPoolMemLifecycleAndDrain(t *testing.T) {
	requireTxSpill(t)
	if err := DrainSpillAddressPool(); err != nil {
		t.Fatalf("initial DrainSpillAddressPool: %v", err)
	}
	before := memlife.Snapshot()

	f, err := os.CreateTemp(t.TempDir(), "spill-pool-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const sz = 64 << 10
	if err := f.Truncate(sz); err != nil {
		t.Fatal(err)
	}
	reg1, err := mapSpillRegion(f, 0, sz, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagSpill); got != before.Tags[memlife.TagSpill].LiveBytes+sz {
		retireSpillRegion(reg1)
		_ = DrainSpillAddressPool()
		t.Fatalf("TagSpill after map = %d, want +%d", got, sz)
	}
	retireSpillRegion(reg1)

	// Reusing the pooled VA range must not double-charge TagSpill.
	reg2, err := mapSpillRegion(f, 0, sz, true)
	if err != nil {
		_ = DrainSpillAddressPool()
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagSpill); got != before.Tags[memlife.TagSpill].LiveBytes+sz {
		retireSpillRegion(reg2)
		_ = DrainSpillAddressPool()
		t.Fatalf("TagSpill after pool reuse = %d, want +%d", got, sz)
	}
	retireSpillRegion(reg2)

	if err := DrainSpillAddressPool(); err != nil {
		t.Fatalf("DrainSpillAddressPool: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagSpill)
}
