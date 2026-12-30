//go:build unix

package driver

import (
	"bufio"
	stdsql "database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

// stageWorkload seeds a and u (u has a unique index), then runs one spilled
// transaction that inserts, rewrites, deletes and permutes unique values,
// and returns the expected final contents of both tables.
func stageWorkload(t *testing.T, path string, commit func(*testing.T, func() error)) map[string]string {
	t.Helper()
	db := openStagedTestDB(t, path)
	for _, stmt := range []string{
		"CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)",
		"CREATE TABLE u (id INTEGER PRIMARY KEY, code INTEGER NOT NULL, v TEXT)",
		"CREATE UNIQUE INDEX u_code ON u (code)",
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	const seed, rows = 600, 3000
	seedTx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < seed; i++ {
		if _, err := seedTx.Exec("INSERT INTO a VALUES (?, ?)", i, fmt.Sprintf("seed-%d", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := seedTx.Exec("INSERT INTO u VALUES (?, ?, ?)", i, i, "seed"); err != nil {
			t.Fatal(err)
		}
	}
	if err := seedTx.Commit(); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("x", 300)
	for i := seed; i < rows; i++ {
		if _, err := tx.Exec("INSERT INTO a VALUES (?, ?)", i, fmt.Sprintf("new-%d-%s", i, pad)); err != nil {
			t.Fatal(err)
		}
	}
	steps := []string{
		"UPDATE a SET v = 'rewritten-' || CAST(id AS TEXT) WHERE id < 1500",
		"DELETE FROM a WHERE id BETWEEN 100 AND 400",
		"DELETE FROM a WHERE id >= 2990",
		// Unique values are checked row by row, as in PostgreSQL, so they are
		// swapped through free ones. COMMIT still applies the net permutation.
		"UPDATE u SET code = -1 - code",
		fmt.Sprintf("UPDATE u SET code = %d + code, v = 'swapped'", seed),
		"DELETE FROM u WHERE id BETWEEN 50 AND 150",
	}
	for _, stmt := range steps {
		if _, err := tx.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for i := seed; i < seed+200; i++ {
		if _, err := tx.Exec("INSERT INTO u VALUES (?, ?, ?)", i, i, pad); err != nil {
			t.Fatal(err)
		}
	}
	want := stageSnapshot(t, tx.Query)
	commit(t, tx.Commit)
	_ = db.Close()
	return want
}

func stageSnapshot(t *testing.T, query func(string, ...any) (*stdsql.Rows, error)) map[string]string {
	t.Helper()
	q := func(stmt string) (keys []string, vals []string) {
		rows, err := query(stmt)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var k, v string
			if err := rows.Scan(&k, &v); err != nil {
				t.Fatal(err)
			}
			keys, vals = append(keys, k), append(vals, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return keys, vals
	}
	out := make(map[string]string)
	for _, stmt := range []string{
		"SELECT 'a/' || CAST(id AS TEXT), v FROM a",
		"SELECT 'u/' || CAST(id AS TEXT), CAST(code AS TEXT) || '/' || v FROM u",
	} {
		keys, vals := q(stmt)
		for i := range keys {
			out[keys[i]] = vals[i]
		}
	}
	return out
}

func requireStageState(t *testing.T, path string, want map[string]string) {
	t.Helper()
	db := openStagedTestDB(t, path)
	defer db.Close()
	got := stageSnapshot(t, db.Query)
	if len(got) != len(want) {
		t.Fatalf("rows = %d, want %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("row %s = %q, want %q", k, got[k], v)
		}
	}
	// The unique index still holds after the permutation.
	if _, err := db.Exec("INSERT INTO u VALUES (100000, 0, 'dup')"); err == nil {
		if n := stagedCount(t, db, "SELECT count(*) FROM u WHERE code = 0"); n > 1 {
			t.Fatal("duplicate unique value accepted")
		}
	}
	for _, suffix := range []string{stagedCommitSuffix} {
		if _, err := os.Stat(path + suffix); !os.IsNotExist(err) {
			t.Fatalf("%s remains: %v", suffix, err)
		}
	}
	if files := spillFiles(t, path); len(files) != 0 {
		t.Fatalf("spill files remain: %v", files)
	}
}

// TestTxStageCommitsFromSpillFile commits a spilled transaction and checks
// that apply reads the spill file itself, renamed, as a format-1 stage.
func TestTxStageCommitsFromSpillFile(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	sawFormat := uint32(math.MaxUint32)
	want := stageWorkload(t, path, func(t *testing.T, commit func() error) {
		stagedChunkAppliedHook = func() error {
			if sawFormat != math.MaxUint32 {
				return nil
			}
			file, err := os.Open(path + stagedCommitSuffix)
			if err != nil {
				return err
			}
			defer file.Close()
			sawFormat, _ = stagedFileFormat(file)
			return nil
		}
		defer func() { stagedChunkAppliedHook = nil }()
		if err := commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
	})
	if sawFormat != stagedCommitFormatSpill {
		t.Fatalf("stage format during apply = %d, want %d", sawFormat, stagedCommitFormatSpill)
	}
	requireStageState(t, path, want)
}

// TestTxStageResumesFromFence kills apply at many points, as a crash would,
// and checks that every reopen finishes the transaction with exactly the
// committed contents, resuming from the newest fence and releasing applied
// regions along the way.
func TestTxStageResumesFromFence(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	oldFence := txStageFenceBytes
	txStageFenceBytes = 4 << 10
	t.Cleanup(func() { txStageFenceBytes = oldFence })
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := 0; trial < 14; trial++ {
		kill := 1 + rng.IntN(48)
		t.Run(fmt.Sprintf("kill-after-%d", kill), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.vdb")
			interrupt := errors.New("injected crash")
			want := stageWorkload(t, path, func(t *testing.T, commit func() error) {
				chunks := 0
				stagedChunkAppliedHook = func() error {
					if chunks++; chunks == kill {
						return interrupt
					}
					return nil
				}
				defer func() { stagedChunkAppliedHook = nil }()
				err := commit()
				if err == nil {
					return // apply finished in fewer chunks
				}
				if !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, interrupt) {
					t.Fatalf("commit error = %v, want unknown outcome", err)
				}
				file, err := os.Open(path + stagedCommitSuffix)
				if err != nil {
					t.Fatalf("stage must survive an interrupted apply: %v", err)
				}
				mark, seq := readTxStageFence(file)
				_ = file.Close()
				t.Logf("interrupted at chunk %d, fence %d at %+v", kill, seq, mark)
			})
			requireStageState(t, path, want)
		})
	}
}

// TestTxStageReleasesAppliedRegions checks that a fenced apply gives back the
// stage's space as it goes.
func TestTxStageReleasesAppliedRegions(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	oldFence := txStageFenceBytes
	txStageFenceBytes = 64 << 10
	t.Cleanup(func() { txStageFenceBytes = oldFence })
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
	pad := strings.Repeat("p", 500)
	rows := 20000
	if n, err := strconv.Atoi(os.Getenv("VIBEDB_STAGE_ROWS")); err == nil && n > 0 {
		rows = n
	}
	for i := 0; i < rows; i++ {
		if _, err := tx.Exec("INSERT INTO t VALUES (?, ?)", i, pad); err != nil {
			t.Fatal(err)
		}
	}
	before := stageDirBytes(t, path+".tables")
	var first, least int64 = -1, -1
	stagedChunkAppliedHook = func() error {
		info, err := os.Stat(path + stagedCommitSuffix)
		if err != nil {
			return err
		}
		blocks := info.Sys().(*syscall.Stat_t).Blocks * 512
		if first < 0 {
			first = blocks
		}
		if least < 0 || blocks < least {
			least = blocks
		}
		return nil
	}
	err = tx.Commit()
	stagedChunkAppliedHook = nil
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("stage allocation: %d bytes at first chunk, %d at least; table files grew %d bytes for %d payload bytes",
		first, least, stageDirBytes(t, path+".tables")-before, rows*(len(pad)+8))
	// Regions are released whole once apply passes every image in them,
	// so the newest (largest) region stays until the table's last fence.
	if least*4 > first*3 {
		t.Fatalf("stage did not shrink during apply: %d -> %d bytes", first, least)
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM t"); got != rows {
		t.Fatalf("rows = %d", got)
	}
}

// TestTxStageDiskFullPredicted refuses, before the decision, a commit the
// disk cannot hold, and leaves the database usable.
func TestTxStageDiskFullPredicted(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	old := txStageDiskAvailable
	txStageDiskAvailable = func(string) (uint64, error) { return 1 << 20, nil }
	t.Cleanup(func() { txStageDiskAvailable = old })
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
	stagedInsertRows(t, tx, "t", 0, 5000)
	if err := tx.Commit(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("commit = %v, want ENOSPC", err)
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM t"); got != 0 {
		t.Fatalf("rows after refused commit = %d", got)
	}
	if _, err := os.Stat(path + stagedCommitSuffix); !os.IsNotExist(err) {
		t.Fatalf("stage remains: %v", err)
	}
	if files := spillFiles(t, path); len(files) != 0 {
		t.Fatalf("spill files remain: %v", files)
	}
	txStageDiskAvailable = old
	if _, err := db.Exec("INSERT INTO t VALUES (1, 'after')"); err != nil {
		t.Fatalf("database unusable after refused commit: %v", err)
	}
}

// TestTxStageCorruptEntryRefused damages one committed record and checks that
// recovery refuses the stage rather than applying it.
func TestTxStageCorruptEntryRefused(t *testing.T) {
	requireTxSpill(t)
	lowerTxSpillThreshold(t, 64<<10)
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	interrupt := errors.New("injected crash")
	stageWorkload(t, path, func(t *testing.T, commit func() error) {
		stagedChunkAppliedHook = func() error { return interrupt }
		defer func() { stagedChunkAppliedHook = nil }()
		if err := commit(); !errors.Is(err, interrupt) {
			t.Fatalf("commit = %v", err)
		}
	})
	file, err := os.OpenFile(path+stagedCommitSuffix, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	footerOff, footerLen, _, ok, err := readTxStageRecord(file)
	if err != nil || !ok {
		t.Fatalf("commit record: %v %v", ok, err)
	}
	footer := make([]byte, footerLen)
	if _, err := file.ReadAt(footer, int64(footerOff)); err != nil {
		t.Fatal(err)
	}
	tables, err := decodeTxStageFooter(footer, footerOff)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte of the live image of the last table's first entry, which
	// apply has not reached.
	last := tables[len(tables)-1]
	var entry [txSpillEntryBytes]byte
	if _, err := file.ReadAt(entry[:], int64(last.entries[0])); err != nil {
		t.Fatal(err)
	}
	region := binary.LittleEndian.Uint64(entry[8:])
	at := int64(last.data[region].off + binary.LittleEndian.Uint64(entry[16:]))
	var b [1]byte
	if _, err := file.ReadAt(b[:], at); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := file.WriteAt(b[:], at); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	database, err := openDatabase(path)
	if err == nil {
		_ = database.close()
	}
	if !errors.Is(err, errStagedCommitCorrupt) {
		t.Fatalf("open over a damaged stage = %v, want corruption (tables %+v)", err, tables)
	}
}

func TestTxStageFooterRoundTripAndBounds(t *testing.T) {
	const size = 1 << 40
	b := binary.AppendUvarint(nil, 1)
	b = binary.AppendUvarint(b, 1)
	b = append(b, 't')
	b = binary.AppendUvarint(b, 2)
	b = append(b, "s1"...)
	b = binary.AppendUvarint(b, txStageFlagUnique)
	b = binary.AppendUvarint(b, txSpillEntryBase+1) // needs two entry regions
	b = binary.AppendUvarint(b, 1)
	b = binary.AppendUvarint(b, txSpillAlign)
	b = binary.AppendUvarint(b, 1<<30)
	b = binary.AppendUvarint(b, 7)
	b = binary.AppendUvarint(b, 2)
	b = binary.AppendUvarint(b, 2<<30)
	b = binary.AppendUvarint(b, 4<<30)
	tables, err := decodeTxStageFooter(b, size)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || tables[0].name != "t" || tables[0].storage != "s1" ||
		tables[0].count != txSpillEntryBase+1 || tables[0].data[0].last != 7 ||
		tables[0].entries[1] != 4<<30 {
		t.Fatalf("decoded %+v", tables)
	}
	// Every truncation and every single-byte change either decodes to
	// something in bounds or is refused; none panics.
	for n := range b {
		if _, err := decodeTxStageFooter(b[:n], size); err == nil {
			t.Fatalf("truncated footer of %d bytes accepted", n)
		}
	}
	for i := range b {
		for _, v := range []byte{0, 0x7f, 0x80, 0xff} {
			mutated := append([]byte(nil), b...)
			mutated[i] = v
			_, _ = decodeTxStageFooter(mutated, size)
		}
	}
	huge := binary.AppendUvarint(nil, math.MaxUint64)
	for _, tc := range []struct {
		name   string
		footer []byte
	}{
		{"table count", huge},
		{"region past end", footerWith(t, 1<<41, 1<<20, 0)},
		{"region overflow", footerWith(t, math.MaxUint64-txSpillAlign+1, txSpillAlign, 0)},
		{"region in header page", footerWith(t, 0, txSpillAlign, 0)},
		{"unaligned region", footerWith(t, txSpillAlign+1, txSpillAlign, 0)},
		{"count beyond capacity", footerWith(t, txSpillAlign, txSpillAlign, txSpillEntryBase+1)},
	} {
		if _, err := decodeTxStageFooter(tc.footer, size); !errors.Is(err, errStagedCommitCorrupt) {
			t.Fatalf("%s: err = %v, want corruption", tc.name, err)
		}
	}
}

// footerWith builds a one-table footer with one data region and one entry
// region at 2 GiB.
func footerWith(t *testing.T, off, length, count uint64) []byte {
	t.Helper()
	b := binary.AppendUvarint(nil, 1)
	b = binary.AppendUvarint(b, 1)
	b = append(b, 't')
	b = binary.AppendUvarint(b, 0)
	b = binary.AppendUvarint(b, 0)
	b = binary.AppendUvarint(b, count)
	b = binary.AppendUvarint(b, 1)
	b = binary.AppendUvarint(b, off)
	b = binary.AppendUvarint(b, length)
	b = binary.AppendUvarint(b, 0)
	b = binary.AppendUvarint(b, 1)
	b = binary.AppendUvarint(b, 2<<30)
	return b
}

func TestTxStageRowGrowth(t *testing.T) {
	const inline, page, maxPage = 512, 4096, 64 << 10
	if got := txStageRowGrowth(8, 200, inline, page, maxPage); got != 2*208+64 {
		t.Fatalf("inline row growth = %d", got)
	}
	// Just over the inline limit: one whole page plus the leaf slot.
	if got := txStageRowGrowth(8, 600, inline, page, maxPage); got != 4096+16+128 {
		t.Fatalf("overflow row growth = %d", got)
	}
	if got := txStageRowGrowth(math.MaxUint64, 1, inline, page, maxPage); got != math.MaxUint64 {
		t.Fatalf("saturating key = %d", got)
	}
	if got := txStageRowGrowth(1, math.MaxUint64, inline, page, maxPage); got != math.MaxUint64 {
		t.Fatalf("saturating document = %d", got)
	}
}

// TestStagedWriterRefusesOverflowingFields checks that format-0 fields
// narrower than u64 refuse values they cannot hold instead of truncating them.
func TestStagedWriterRefusesOverflowingFields(t *testing.T) {
	var sink strings.Builder
	w := stagedWriter{buffer: bufio.NewWriter(&sink)}
	w.table(strings.Repeat("n", math.MaxUint16+1), "s")
	if w.err == nil {
		t.Fatal("table name longer than its u16 field accepted")
	}
	w = stagedWriter{buffer: bufio.NewWriter(&sink)}
	w.record(stagedKindPut, nil, make([]byte, stagedMaxRecordBytes), nil)
	if !errors.Is(w.err, ErrTransactionTooLarge) {
		t.Fatalf("record over the frame bound: %v", w.err)
	}
}

// stageDirBytes sums the allocated bytes of the files under dir.
func stageDirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Sys().(*syscall.Stat_t).Blocks * 512
			if os.Getenv("VIBEDB_STAGE_DIR_DEBUG") != "" {
				t.Logf("%s size %d allocated %d", info.Name(), info.Size(), info.Sys().(*syscall.Stat_t).Blocks*512)
			}
		}
		return nil
	})
	return total
}

// BenchmarkTxStageApply measures commit of one spilled transaction: sealing
// the stage plus applying it, per byte of row payload. VIBEDB_STAGE_BENCH_ROWS
// and VIBEDB_STAGE_BENCH_WIDTH size it (default 20000 rows of 200 bytes).
func BenchmarkTxStageApply(b *testing.B) {
	if !txSpillSupported {
		b.Skip("no spill on this platform")
	}
	rows, width := 20000, 200
	if n, err := strconv.Atoi(os.Getenv("VIBEDB_STAGE_BENCH_ROWS")); err == nil && n > 0 {
		rows = n
	}
	if n, err := strconv.Atoi(os.Getenv("VIBEDB_STAGE_BENCH_WIDTH")); err == nil && n > 0 {
		width = n
	}
	old, oldIngest := txspill.Threshold, txspill.StageSortedIngest
	txspill.Threshold = 0
	txspill.StageSortedIngest = os.Getenv("VIBEDB_STAGE_BENCH_CHUNKS") == ""
	defer func() { txspill.Threshold, txspill.StageSortedIngest = old, oldIngest }()
	// VIBEDB_STAGE_BENCH_ORDER=random inserts the keys in a random order,
	// which makes COMMIT sort them.
	order := make([]int, rows)
	for r := range order {
		order[r] = r
	}
	if os.Getenv("VIBEDB_STAGE_BENCH_ORDER") == "random" {
		rand.New(rand.NewPCG(1, 1)).Shuffle(rows, func(i, j int) { order[i], order[j] = order[j], order[i] })
	}
	pad := strings.Repeat("p", width)
	b.SetBytes(int64(rows * (width + 8)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		path := filepath.Join(b.TempDir(), "catalog.vdb")
		db, err := stdsql.Open("vibedb", path)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
			b.Fatal(err)
		}
		// The table exists before the transaction, as in an append.
		if _, err := db.Exec("INSERT INTO t VALUES (-1, 'seed')"); err != nil {
			b.Fatal(err)
		}
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		stmt, err := tx.Prepare("INSERT INTO t VALUES (?, ?)")
		if err != nil {
			b.Fatal(err)
		}
		for _, r := range order {
			if _, err := stmt.Exec(r, pad); err != nil {
				b.Fatal(err)
			}
		}
		_ = stmt.Close()
		b.StartTimer()
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		_ = db.Close()
	}
}
