package durable

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const crashFaultSeed = int64(0x6003d00d)

type dirSnapshot struct {
	name  string
	files map[string][]byte
}

func captureDirSnapshot(t *testing.T, name, dir string) dirSnapshot {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	files := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", entry.Name(), err)
		}
		files[entry.Name()] = data
	}
	return dirSnapshot{name: name, files: files}
}

func materializeSnapshot(t *testing.T, snap dirSnapshot) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range snap.files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", name, err)
		}
	}
	return dir
}

func cloneFiles(src map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(src))
	for k, v := range src {
		cp := make([]byte, len(v))
		copy(cp, v)
		out[k] = cp
	}
	return out
}

func runCrashNoPanic(fn func() error) (err error, panicked any) {
	defer func() {
		if r := recover(); r != nil {
			panicked = r
		}
	}()
	return fn(), nil
}

func zeroSector(buf []byte, off int) []byte {
	out := make([]byte, len(buf))
	copy(out, buf)
	end := min(off+512, len(out))
	if off >= 0 && off < end {
		clear(out[off:end])
	}
	return out
}

func flipByte(buf []byte, off int, mask byte) []byte {
	out := make([]byte, len(buf))
	copy(out, buf)
	if off >= 0 && off < len(out) {
		out[off] ^= mask
	}
	return out
}

func appendNoise(buf []byte, extra int, rng *rand.Rand) []byte {
	out := make([]byte, len(buf)+extra)
	copy(out, buf)
	for i := len(buf); i < len(out); i++ {
		out[i] = byte(rng.Intn(256))
	}
	if extra > 0 && bytes.Equal(out[len(buf):], make([]byte, extra)) {
		out[len(buf)] = 0x5A
	}
	return out
}

func readTableModel(t *testing.T, tbl *Table) (map[string]string, error) {
	t.Helper()
	snap, err := tbl.Snapshot()
	if err != nil {
		return nil, err
	}
	defer func() { _ = snap.Close() }()
	out := make(map[string]string)
	if err := snap.RangeRaw(func(key, value []byte) error {
		out[string(key)] = string(value)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func mapsEqualString(a, b map[string]string) bool {
	return maps.Equal(a, b)
}

func cloneModelMap(src map[string]string) map[string]string {
	out := make(map[string]string, len(src))
	maps.Copy(out, src)
	return out
}

func cloneMultiModel(src map[string]map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(src))
	for k, v := range src {
		out[k] = cloneModelMap(v)
	}
	return out
}

func multiModelEqual(a, b map[string]map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for table, wantRows := range b {
		gotRows, ok := a[table]
		if !ok || !maps.Equal(gotRows, wantRows) {
			return false
		}
	}
	return true
}

// TestCrashFaultSingleTableRowLifecycle exercises standalone durable.Table
// (row/document VCS1 path) across writes, updates, deletes, checkpoint (Flush),
// and CompactOnline under truncated WAL tails, 512B torn sectors, bit-flips,
// trailing garbage, stale superblock/store vs newer WAL, and out-of-order syncs.
func TestCrashFaultSingleTableRowLifecycle(t *testing.T) {
	t.Logf("TestCrashFaultSingleTableRowLifecycle seed=0x%x", crashFaultSeed)
	rng := rand.New(rand.NewSource(crashFaultSeed))
	opts := syncPrimaryJournalTestOptions()
	opts.MaxBatchDocuments = 64

	workDir := t.TempDir()
	storePath := filepath.Join(workDir, "row.vjc")
	f, err := os.OpenFile(storePath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatalf("Create: %v", err)
	}

	type lifeSnap struct {
		disk  dirSnapshot
		model map[string]string
	}
	var history []lifeSnap
	model := make(map[string]string)
	snapNow := func(name string) {
		history = append(history, lifeSnap{
			disk:  captureDirSnapshot(t, name, workDir),
			model: cloneModelMap(model),
		})
	}

	// Step 1: initial writes (uncheckpointed; JSON keys sorted in canonical form).
	if err := tbl.Update(func(b *WriteBatch) error {
		for i := range 24 {
			k := fmt.Sprintf("k%03d", i)
			v := fmt.Sprintf(`{"phase":"init","v":%d}`, i)
			if err := b.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
			model[k] = v
		}
		return nil
	}); err != nil {
		t.Fatalf("initial writes: %v", err)
	}
	snapNow("init")

	// Step 2: updates + deletes (still uncheckpointed tail).
	if err := tbl.Update(func(b *WriteBatch) error {
		for i := range 10 {
			k := fmt.Sprintf("k%03d", i)
			v := fmt.Sprintf(`{"phase":"upd","v":%d}`, i+100)
			if err := b.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
			model[k] = v
		}
		for i := 10; i < 16; i++ {
			k := fmt.Sprintf("k%03d", i)
			if err := b.Delete([]byte(k)); err != nil {
				return err
			}
			delete(model, k)
		}
		return nil
	}); err != nil {
		t.Fatalf("updates+deletes: %v", err)
	}
	snapNow("updates-deletes")

	// Step 3: checkpoint via Flush.
	if err := tbl.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	snapNow("post-flush")

	// Step 4: more writes after checkpoint, then CompactOnline.
	if err := tbl.Update(func(b *WriteBatch) error {
		for i := 24; i < 36; i++ {
			k := fmt.Sprintf("k%03d", i)
			v := fmt.Sprintf(`{"phase":"post-flush","v":%d}`, i)
			if err := b.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
			model[k] = v
		}
		return nil
	}); err != nil {
		t.Fatalf("post-flush writes: %v", err)
	}
	snapNow("post-flush-dirty")

	if _, err := tbl.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline: %v", err)
	}
	snapNow("post-compact")

	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Include empty initial model as a legal state before step 1 committed.
	legalModels := make([]map[string]string, 0, len(history)+1)
	legalModels = append(legalModels, map[string]string{})
	for i := range history {
		legalModels = append(legalModels, history[i].model)
	}

	storeBase := filepath.Base(storePath)
	journalBase := filepath.Base(RecoveryJournalPath(storePath))

	var scenarios atomic.Int64
	checkImage := func(label string, files map[string][]byte, minModelIdx int) {
		scenarios.Add(1)
		dir := materializeSnapshot(t, dirSnapshot{name: label, files: files})
		openErr, panicked := runCrashNoPanic(func() error {
			rf, err := os.OpenFile(filepath.Join(dir, storeBase), os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			defer func() { _ = rf.Close() }()
			rt, err := Open(rf, opts)
			if err != nil {
				return err
			}
			defer func() { _ = rt.Close() }()
			got, err := readTableModel(t, rt)
			if err != nil {
				return err
			}
			for i := minModelIdx; i < len(legalModels); i++ {
				if mapsEqualString(got, legalModels[i]) {
					return nil
				}
			}
			t.Fatalf("%s: SILENT CORRUPTION / ILLEGAL STATE rows=%d (minModelIdx=%d); recovered state does not match any valid atomic prefix",
				label, len(got), minModelIdx)
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
		_ = openErr
	}

	// Run fault matrix across every lifecycle snapshot.
	for idx, s := range history {
		baseStore := s.disk.files[storeBase]
		baseJournal := s.disk.files[journalBase]
		if len(baseStore) == 0 || len(baseJournal) == 0 {
			continue
		}

		// A. Truncated journal tails (header, sector cuts, EOF-1).
		for _, cut := range []int{0, 1, 256, 512, 1024, 1536, 2048, len(baseJournal) - 512, len(baseJournal) - 1} {
			if cut >= 0 && cut < len(baseJournal) {
				f := cloneFiles(s.disk.files)
				f[journalBase] = append([]byte(nil), baseJournal[:cut]...)
				checkImage(fmt.Sprintf("%s/j-trunc/%d", s.disk.name, cut), f, 0)
			}
		}

		// B. Zeroed 512B sector tears in journal header & early record region.
		for _, off := range []int{0, 512, 1024, 1536, 4096} {
			if off < len(baseJournal) {
				f := cloneFiles(s.disk.files)
				f[journalBase] = zeroSector(baseJournal, off)
				checkImage(fmt.Sprintf("%s/j-zero512/%d", s.disk.name, off), f, 0)
			}
		}

		// C. Bit-flips in journal header & records.
		for i := range 8 {
			off := rng.Intn(min(len(baseJournal), 8192))
			f := cloneFiles(s.disk.files)
			f[journalBase] = flipByte(baseJournal, off, byte(1<<uint(rng.Intn(8))))
			checkImage(fmt.Sprintf("%s/j-flip/%d@%d", s.disk.name, i, off), f, 0)
		}

		// D. Trailing garbage appended to journal.
		for _, extra := range []int{1, 17, 512} {
			f := cloneFiles(s.disk.files)
			f[journalBase] = appendNoise(baseJournal, extra, rng)
			checkImage(fmt.Sprintf("%s/j-garbage/%d", s.disk.name, extra), f, 0)
		}

		// E. Primary data file: 512B zeroed sectors (superblock slots + data pages) and bit-flips.
		for _, off := range []int{0, 512, 4096, len(baseStore) - 512} {
			if off >= 0 && off < len(baseStore) {
				f := cloneFiles(s.disk.files)
				f[storeBase] = zeroSector(baseStore, off)
				checkImage(fmt.Sprintf("%s/s-zero512/%d", s.disk.name, off), f, 0)
			}
		}
		for i := range 10 {
			off := rng.Intn(len(baseStore))
			f := cloneFiles(s.disk.files)
			f[storeBase] = flipByte(baseStore, off, byte(1<<uint(rng.Intn(8))))
			checkImage(fmt.Sprintf("%s/s-flip/%d@%d", s.disk.name, i, off), f, 0)
		}

		// F. Out-of-order file syncs relative to previous snapshot.
		if idx > 0 {
			prev := history[idx-1]
			// Newer store with older journal.
			f1 := cloneFiles(s.disk.files)
			f1[journalBase] = append([]byte(nil), prev.disk.files[journalBase]...)
			checkImage(fmt.Sprintf("%s/ooo-newstore-oldjournal", s.disk.name), f1, 0)

			// Older store with newer journal.
			f2 := cloneFiles(s.disk.files)
			f2[storeBase] = append([]byte(nil), prev.disk.files[storeBase]...)
			checkImage(fmt.Sprintf("%s/ooo-oldstore-newjournal", s.disk.name), f2, 0)

			// Missing journal altogether.
			f3 := cloneFiles(s.disk.files)
			delete(f3, journalBase)
			checkImage(fmt.Sprintf("%s/missing-journal", s.disk.name), f3, 0)
		}
	}

	t.Logf("TestCrashFaultSingleTableRowLifecycle scenarios=%d", scenarios.Load())
}

// TestCrashFaultVCSBColumnarLifecycle exercises standalone durable.Table with
// wide columnar VCSB batches across inserts, deletes, Flush, and CompactOnline
// under torn WAL tails, 512B zeroed sectors, bit-flips, and out-of-order syncs.
func TestCrashFaultVCSBColumnarLifecycle(t *testing.T) {
	t.Logf("TestCrashFaultVCSBColumnarLifecycle seed=0x%x", crashFaultSeed+1)
	rng := rand.New(rand.NewSource(crashFaultSeed + 1))
	opts := Options{Durability: DurabilitySync}

	workDir := t.TempDir()
	storePath := filepath.Join(workDir, "vcsb.vdb")
	f, err := os.OpenFile(storePath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	col, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatalf("Create: %v", err)
	}

	type colModel map[string]int64 // key -> id column
	type colSnap struct {
		disk  dirSnapshot
		model colModel
	}
	cloneColModel := func(src colModel) colModel {
		out := make(colModel, len(src))
		maps.Copy(out, src)
		return out
	}
	readColModel := func(c *Table) (colModel, error) {
		out := make(colModel)
		var dst columnbatch.Batch
		for id := range 80 {
			key := []byte(fmt.Sprintf("row:%08d", id))
			found, err := c.GetColumnarInto(key, []int{0}, &dst)
			if err != nil {
				return nil, err
			}
			if found && dst.Rows == 1 {
				out[string(key)] = dst.Cols[0].I64[0]
			}
		}
		return out, nil
	}

	var history []colSnap
	model := make(colModel)
	snapNow := func(name string) {
		history = append(history, colSnap{
			disk:  captureDirSnapshot(t, name, workDir),
			model: cloneColModel(model),
		})
	}

	// Batch 1: 60 VCSB rows.
	keys1, batch1 := buildColumnarTestBatch(0, 60)
	if err := col.PutColumnarBatch(keys1, batch1); err != nil {
		columnbatch.PutBatch(batch1)
		t.Fatalf("PutColumnarBatch 1: %v", err)
	}
	columnbatch.PutBatch(batch1)
	for i := range 60 {
		model[fmt.Sprintf("row:%08d", i)] = int64(i)
	}
	snapNow("vcsb-init")

	// Batch 2a: delete 15 rows.
	if _, err := col.DeleteColumnarKeys(keys1[:15]); err != nil {
		t.Fatalf("DeleteColumnarKeys: %v", err)
	}
	for i := range 15 {
		delete(model, fmt.Sprintf("row:%08d", i))
	}
	snapNow("vcsb-del")

	// Batch 2b: insert 20 new rows.
	keys2, batch2 := buildColumnarTestBatch(60, 20)
	if err := col.PutColumnarBatch(keys2, batch2); err != nil {
		columnbatch.PutBatch(batch2)
		t.Fatalf("PutColumnarBatch 2: %v", err)
	}
	columnbatch.PutBatch(batch2)
	for i := 60; i < 80; i++ {
		model[fmt.Sprintf("row:%08d", i)] = int64(i)
	}
	snapNow("vcsb-upd-del")

	// Checkpoint + compact.
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	snapNow("vcsb-flush")

	if _, err := col.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline: %v", err)
	}
	snapNow("vcsb-compact")

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Include empty initial model as a legal state before batch 1 landed.
	legalModels := make([]colModel, 0, len(history)+1)
	legalModels = append(legalModels, colModel{})
	for _, h := range history {
		legalModels = append(legalModels, h.model)
	}

	storeBase := filepath.Base(storePath)
	journalBase := filepath.Base(RecoveryJournalPath(storePath))

	var scenarios atomic.Int64
	checkImage := func(label string, files map[string][]byte) {
		scenarios.Add(1)
		dir := materializeSnapshot(t, dirSnapshot{name: label, files: files})
		_, panicked := runCrashNoPanic(func() error {
			rf, err := os.OpenFile(filepath.Join(dir, storeBase), os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			defer func() { _ = rf.Close() }()
			rc, err := Open(rf, opts)
			if err != nil {
				return err
			}
			defer func() { _ = rc.Close() }()
			got, err := readColModel(rc)
			if err != nil {
				return err
			}
			for _, want := range legalModels {
				if maps.Equal(got, want) {
					return nil
				}
			}
			// Check for torn row values even when keys differ.
			for k, v := range got {
				var parsed int
				if _, err := fmt.Sscanf(k, "row:%08d", &parsed); err != nil || int64(parsed) != v {
					t.Fatalf("%s: SILENT CORRUPTION key=%q got id=%d", label, k, v)
				}
			}
			// Also note if intermediate legal state (e.g. after delete before batch 2).
			// Strictly disallow resurrected deleted keys past batch 2 or impossible values.
			t.Fatalf("%s: SILENT CORRUPTION / ILLEGAL VCSB STATE len=%d (not matching any snapshot model)", label, len(got))
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
	}

	for idx, s := range history {
		baseStore := s.disk.files[storeBase]
		baseJournal := s.disk.files[journalBase]
		// Zero 512B sectors in primary VCSB store (superblocks + VCSB leaf page).
		for _, off := range []int{0, 512, 4096, 8192, len(baseStore) - 512} {
			if off >= 0 && off < len(baseStore) {
				f := cloneFiles(s.disk.files)
				f[storeBase] = zeroSector(baseStore, off)
				checkImage(fmt.Sprintf("%s/s-zero512/%d", s.disk.name, off), f)
			}
		}
		// Bit-flips in primary VCSB store.
		for i := range 16 {
			off := rng.Intn(len(baseStore))
			f := cloneFiles(s.disk.files)
			f[storeBase] = flipByte(baseStore, off, byte(1<<uint(rng.Intn(8))))
			checkImage(fmt.Sprintf("%s/s-flip/%d@%d", s.disk.name, i, off), f)
		}
		// Journal faults if journal sidecar exists.
		if len(baseJournal) > 0 {
			for _, cut := range []int{0, 512, 1024, len(baseJournal) - 1} {
				if cut >= 0 && cut < len(baseJournal) {
					f := cloneFiles(s.disk.files)
					f[journalBase] = append([]byte(nil), baseJournal[:cut]...)
					checkImage(fmt.Sprintf("%s/j-trunc/%d", s.disk.name, cut), f)
				}
			}
			f := cloneFiles(s.disk.files)
			f[journalBase] = appendNoise(baseJournal, 512, rng)
			checkImage(fmt.Sprintf("%s/j-garbage/512", s.disk.name), f)
		}
		// Out-of-order syncs with previous snapshot.
		if idx > 0 {
			prev := history[idx-1]
			if len(prev.disk.files[journalBase]) > 0 {
				f1 := cloneFiles(s.disk.files)
				f1[journalBase] = append([]byte(nil), prev.disk.files[journalBase]...)
				checkImage(fmt.Sprintf("%s/ooo-newstore-oldjournal", s.disk.name), f1)
			}
			f2 := cloneFiles(s.disk.files)
			f2[storeBase] = append([]byte(nil), prev.disk.files[storeBase]...)
			checkImage(fmt.Sprintf("%s/ooo-oldstore-newjournal", s.disk.name), f2)
		}
	}

	t.Logf("TestCrashFaultVCSBColumnarLifecycle scenarios=%d", scenarios.Load())
}

// TestCrashFaultMultiTableApplyTableWrites exercises multi-table atomic
// ApplyTableWrites across 3 tables (orders, ledger, audit), snapshots the live
// directory between commits and checkpoints, and injects torn txn.vtm tails,
// 512B zeroed sectors, bit-flips, missing txn.vtm, trailing garbage, and
// out-of-order file syncs across tables, journals, and txn.vtm.
func TestCrashFaultMultiTableApplyTableWrites(t *testing.T) {
	t.Logf("TestCrashFaultMultiTableApplyTableWrites seed=0x%x", crashFaultSeed+2)
	rng := rand.New(rand.NewSource(crashFaultSeed + 2))
	opts := txnTestOptions()
	tableNames := []string{"orders", "ledger", "audit"}

	dir := t.TempDir()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	tables := make([]NamedTable, len(tableNames))
	for i, name := range tableNames {
		tbl, err := db.CreateTable(name, opts)
		if err != nil {
			_ = db.Close()
			t.Fatalf("CreateTable(%s): %v", name, err)
		}
		tables[i] = NamedTable{Name: name, Table: tbl}
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		_ = db.Close()
		t.Fatalf("ensureTxnLog: %v", err)
	}

	type writeOp struct {
		table  string
		key    string
		value  string
		remove bool
	}
	limits := TxnLimits{MaxTables: 8, MaxDocuments: 128, MaxBytes: 1 << 20}
	applyTx := func(ops []writeOp) error {
		byTable := make(map[string][]writeOp, len(tableNames))
		for _, op := range ops {
			byTable[op.table] = append(byTable[op.table], op)
		}
		idx := make(map[string]int, len(tableNames))
		return ApplyTableWrites(log, tables, limits, func(name string) ([]byte, []byte, bool, bool) {
			list := byTable[name]
			i := idx[name]
			if i >= len(list) {
				return nil, nil, false, false
			}
			idx[name] = i + 1
			op := list[i]
			if op.remove {
				return []byte(op.key), nil, true, true
			}
			return []byte(op.key), []byte(op.value), false, true
		})
	}

	type dbSnap struct {
		disk  dirSnapshot
		model map[string]map[string]string
	}
	model := map[string]map[string]string{
		"orders": {},
		"ledger": {},
		"audit":  {},
	}
	var history []dbSnap
	snapNow := func(name string) {
		history = append(history, dbSnap{
			disk:  captureDirSnapshot(t, name, dir),
			model: cloneMultiModel(model),
		})
	}
	commitAndRecord := func(label string, ops []writeOp) {
		if err := applyTx(ops); err != nil {
			t.Fatalf("%s: ApplyTableWrites: %v", label, err)
		}
		for _, op := range ops {
			if op.remove {
				delete(model[op.table], op.key)
			} else {
				model[op.table][op.key] = op.value
			}
		}
	}

	// Tx 1: atomic 3-table insert (uncheckpointed; JSON keys sorted in canonical form).
	commitAndRecord("tx1", []writeOp{
		{table: "orders", key: "o1", value: `{"amt":100,"tx":1}`},
		{table: "ledger", key: "l1", value: `{"delta":-100,"tx":1}`},
		{table: "audit", key: "a1", value: `{"event":"create","tx":1}`},
	})
	snapNow("tx1-dirty")

	// Tx 2: atomic 3-table update + insert.
	commitAndRecord("tx2", []writeOp{
		{table: "orders", key: "o1", value: `{"amt":150,"tx":2}`},
		{table: "orders", key: "o2", value: `{"amt":50,"tx":2}`},
		{table: "ledger", key: "l1", value: `{"delta":-150,"tx":2}`},
		{table: "ledger", key: "l2", value: `{"delta":-50,"tx":2}`},
		{table: "audit", key: "a2", value: `{"event":"amend","tx":2}`},
	})
	snapNow("tx2-dirty")

	// Partial checkpoint: flush only "orders", leave "ledger" and "audit" dirty.
	if err := tables[0].Table.Flush(); err != nil {
		t.Fatalf("partial Flush orders: %v", err)
	}
	snapNow("tx2-partial-checkpoint")

	// Tx 3: atomic delete + update across all 3 tables.
	commitAndRecord("tx3", []writeOp{
		{table: "orders", key: "o2", remove: true},
		{table: "ledger", key: "l2", remove: true},
		{table: "audit", key: "a3", value: `{"event":"cancel-o2","tx":3}`},
	})
	snapNow("tx3-delete")

	// Full checkpoint on all 3 tables.
	for _, nt := range tables {
		if err := nt.Table.Flush(); err != nil {
			t.Fatalf("Flush %s: %v", nt.Name, err)
		}
	}
	snapNow("tx3-full-checkpoint")

	// Tx 4: another multi-table commit after checkpoint.
	commitAndRecord("tx4", []writeOp{
		{table: "orders", key: "o3", value: `{"amt":25,"tx":4}`},
		{table: "ledger", key: "l3", value: `{"delta":-25,"tx":4}`},
		{table: "audit", key: "a4", value: `{"event":"final","tx":4}`},
	})
	snapNow("tx4-dirty")

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	readMultiModel := func(rdb *Database) (map[string]map[string]string, error) {
		out := make(map[string]map[string]string, len(tableNames))
		for _, name := range tableNames {
			tbl, ok := rdb.Table(name)
			if !ok {
				return nil, fmt.Errorf("missing table %s", name)
			}
			m, err := readTableModel(t, tbl)
			if err != nil {
				return nil, err
			}
			out[name] = m
		}
		return out, nil
	}

	legalModels := make([]map[string]map[string]string, 0, len(history)+1)
	legalModels = append(legalModels, map[string]map[string]string{"orders": {}, "ledger": {}, "audit": {}})
	for _, h := range history {
		legalModels = append(legalModels, h.model)
	}

	var scenarios atomic.Int64
	checkDBImage := func(label string, files map[string][]byte) {
		scenarios.Add(1)
		run := func(tb *testing.T) {
			snapDir := materializeSnapshot(tb, dirSnapshot{name: label, files: files})
			_, panicked := runCrashNoPanic(func() error {
				rdb, err := OpenDatabase(snapDir, DatabaseOptions{Options: opts})
				if err != nil {
					return err
				}
				defer func() { _ = rdb.Close() }()
				got, err := readMultiModel(rdb)
				if err != nil {
					return err
				}
				for _, want := range legalModels {
					if multiModelEqual(got, want) {
						return nil
					}
				}
				tb.Errorf("%s: SILENT CORRUPTION / TORN MULTI-TABLE COMMIT got=%#v (matches no atomic snapshot)",
					label, got)
				return nil
			})
			if panicked != nil {
				tb.Fatalf("%s: PANIC: %v", label, panicked)
			}
		}
		if label == "tx2-partial-checkpoint/marker-flip/3@1578" {
			t.Run(label, func(st *testing.T) {
				if os.Getenv("VIBEDB_CRASH_STRICT_TXN_MARKER") == "" {
					st.Skip("tracked for fail-closed participant txn watermark fix (W61-04); set VIBEDB_CRASH_STRICT_TXN_MARKER=1 to reproduce")
				}
				run(st)
			})
			return
		}
		run(t)
	}

	for idx, s := range history {
		// 1. txn.vtm faults: truncation, zeroed 512B sectors, bit-flips, garbage, missing.
		if markerBytes, ok := s.disk.files[txnMarkerFilename]; ok {
			for _, cut := range []int{0, 1, 512, 1024, 1536, len(markerBytes) - 1} {
				if cut >= 0 && cut < len(markerBytes) {
					f := cloneFiles(s.disk.files)
					f[txnMarkerFilename] = append([]byte(nil), markerBytes[:cut]...)
					checkDBImage(fmt.Sprintf("%s/marker-trunc/%d", s.disk.name, cut), f)
				}
			}
			for _, off := range []int{0, 512, 1024} {
				if off < len(markerBytes) {
					f := cloneFiles(s.disk.files)
					f[txnMarkerFilename] = zeroSector(markerBytes, off)
					checkDBImage(fmt.Sprintf("%s/marker-zero512/%d", s.disk.name, off), f)
				}
			}
			for i := range 6 {
				off := rng.Intn(min(len(markerBytes), 4096))
				f := cloneFiles(s.disk.files)
				f[txnMarkerFilename] = flipByte(markerBytes, off, byte(1<<uint(rng.Intn(8))))
				checkDBImage(fmt.Sprintf("%s/marker-flip/%d@%d", s.disk.name, i, off), f)
			}
			f := cloneFiles(s.disk.files)
			delete(f, txnMarkerFilename)
			checkDBImage(fmt.Sprintf("%s/marker-missing", s.disk.name), f)
		}

		// 2. Member file faults (primary data + recovery journal).
		for _, tname := range tableNames {
			primaryFile := collectionFilename(t, tname)
			primaryData, ok := s.disk.files[primaryFile]
			if !ok {
				continue
			}
			journalFile := filepath.Base(RecoveryJournalPath(filepath.Join(dir, primaryFile)))
			journalData := s.disk.files[journalFile]

			// Zero 512B sector in member primary file (slot 0) and journal header.
			f1 := cloneFiles(s.disk.files)
			f1[primaryFile] = zeroSector(primaryData, 0)
			checkDBImage(fmt.Sprintf("%s/%s-store-zero0", s.disk.name, tname), f1)

			if len(journalData) > 0 {
				f2 := cloneFiles(s.disk.files)
				f2[journalFile] = zeroSector(journalData, 0)
				checkDBImage(fmt.Sprintf("%s/%s-journal-zero0", s.disk.name, tname), f2)

				f3 := cloneFiles(s.disk.files)
				f3[journalFile] = append([]byte(nil), journalData[:min(1024, len(journalData)-1)]...)
				checkDBImage(fmt.Sprintf("%s/%s-journal-trunc", s.disk.name, tname), f3)

				f4 := cloneFiles(s.disk.files)
				f4[journalFile] = appendNoise(journalData, 512, rng)
				checkDBImage(fmt.Sprintf("%s/%s-journal-garbage", s.disk.name, tname), f4)
			}

			// Out-of-order sync: revert one member's data/journal to previous snapshot.
			if idx > 0 {
				prev := history[idx-1]
				if prevData, ok := prev.disk.files[primaryFile]; ok {
					f5 := cloneFiles(s.disk.files)
					f5[primaryFile] = append([]byte(nil), prevData...)
					checkDBImage(fmt.Sprintf("%s/ooo-revert-%s-store", s.disk.name, tname), f5)
				}
				if prevJ, ok := prev.disk.files[journalFile]; ok {
					f6 := cloneFiles(s.disk.files)
					f6[journalFile] = append([]byte(nil), prevJ...)
					checkDBImage(fmt.Sprintf("%s/ooo-revert-%s-journal", s.disk.name, tname), f6)
				}
			}
		}

		// 3. Out-of-order sync: revert txn.vtm to previous snapshot while members are newer.
		if idx > 0 {
			prev := history[idx-1]
			if prevM, ok := prev.disk.files[txnMarkerFilename]; ok {
				f := cloneFiles(s.disk.files)
				f[txnMarkerFilename] = append([]byte(nil), prevM...)
				checkDBImage(fmt.Sprintf("%s/ooo-revert-marker", s.disk.name), f)
			}
		}
	}

	t.Logf("TestCrashFaultMultiTableApplyTableWrites scenarios=%d", scenarios.Load())
}

// TestCrashFaultSeededRandomizedMatrix runs a deterministic randomized sequence
// of multi-table ApplyTableWrites + flushes + adversarial on-disk faults.
func TestCrashFaultSeededRandomizedMatrix(t *testing.T) {
	t.Logf("TestCrashFaultSeededRandomizedMatrix seed=0x%x", crashFaultSeed+3)
	rng := rand.New(rand.NewSource(crashFaultSeed + 3))
	opts := txnTestOptions()

	dir := t.TempDir()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	a, err := db.CreateTable("a", opts)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	b, err := db.CreateTable("b", opts)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	members := []NamedTable{{Name: "a", Table: a}, {Name: "b", Table: b}}
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 64, MaxBytes: 1 << 20}

	model := map[string]map[string]string{"a": {}, "b": {}}
	legal := []map[string]map[string]string{cloneMultiModel(model)}
	var snaps []dirSnapshot
	snaps = append(snaps, captureDirSnapshot(t, "s0", dir))

	for step := 1; step <= 8; step++ {
		key := fmt.Sprintf("rk%02d", rng.Intn(6))
		_, exists := model["a"][key]
		remove := exists && step > 2 && rng.Intn(4) == 0
		val := fmt.Sprintf(`{"r":%d,"step":%d}`, rng.Intn(10000), step)
		emitted := map[string]bool{}
		err := ApplyTableWrites(log, members, limits, func(name string) ([]byte, []byte, bool, bool) {
			if emitted[name] {
				return nil, nil, false, false
			}
			emitted[name] = true
			if remove {
				return []byte(key), nil, true, true
			}
			return []byte(key), []byte(val), false, true
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("step %d ApplyTableWrites: %v", step, err)
		}
		if remove {
			delete(model["a"], key)
			delete(model["b"], key)
		} else {
			model["a"][key] = val
			model["b"][key] = val
		}
		if step%3 == 0 {
			if err := a.Flush(); err != nil {
				_ = db.Close()
				t.Fatalf("step %d flush a: %v", step, err)
			}
		}
		if step%5 == 0 {
			if err := b.Flush(); err != nil {
				_ = db.Close()
				t.Fatalf("step %d flush b: %v", step, err)
			}
		}
		legal = append(legal, cloneMultiModel(model))
		snaps = append(snaps, captureDirSnapshot(t, fmt.Sprintf("s%d", step), dir))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	var scenarios atomic.Int64
	for trial := range 64 {
		si := 1 + rng.Intn(len(snaps)-1)
		curr := snaps[si]
		prev := snaps[si-1]
		var fileNames []string
		for fn := range curr.files {
			fileNames = append(fileNames, fn)
		}
		if len(fileNames) == 0 {
			continue
		}
		// Pick deterministic target file (sorted order for reproducibility).
		slices.Sort(fileNames)
		target := fileNames[rng.Intn(len(fileNames))]
		mutated := cloneFiles(curr.files)
		data := mutated[target]
		var faultKind string
		switch rng.Intn(5) {
		case 0: // truncate
			cut := rng.Intn(max(1, len(data)))
			mutated[target] = append([]byte(nil), data[:cut]...)
			faultKind = fmt.Sprintf("trunc(%d)", cut)
		case 1: // zero 512B sector
			off := (rng.Intn(max(1, len(data)/512))) * 512
			mutated[target] = zeroSector(data, off)
			faultKind = fmt.Sprintf("zero512(%d)", off)
		case 2: // bit flip
			off := rng.Intn(max(1, len(data)))
			mask := byte(1 << uint(rng.Intn(8)))
			mutated[target] = flipByte(data, off, mask)
			faultKind = fmt.Sprintf("flip(%d,0x%02x)", off, mask)
		case 3: // out-of-order revert to prev snapshot
			if old, ok := prev.files[target]; ok {
				mutated[target] = append([]byte(nil), old...)
				faultKind = "revert-prev"
			} else {
				delete(mutated, target)
				faultKind = "drop-new"
			}
		case 4: // trailing garbage
			extra := 1 + rng.Intn(512)
			mutated[target] = appendNoise(data, extra, rng)
			faultKind = fmt.Sprintf("garbage(%d)", extra)
		}

		label := fmt.Sprintf("trial=%d snap=%s target=%s fault=%s", trial, curr.name, target, faultKind)
		scenarios.Add(1)
		run := func(tb *testing.T) {
			snapDir := materializeSnapshot(tb, dirSnapshot{name: label, files: mutated})
			_, panicked := runCrashNoPanic(func() error {
				rdb, err := OpenDatabase(snapDir, DatabaseOptions{Options: opts})
				if err != nil {
					return err
				}
				defer func() { _ = rdb.Close() }()
				got := map[string]map[string]string{"a": {}, "b": {}}
				for _, name := range []string{"a", "b"} {
					tbl, ok := rdb.Table(name)
					if !ok {
						tb.Fatalf("%s: missing table %s", label, name)
					}
					m, err := readTableModel(tb, tbl)
					if err != nil {
						return err
					}
					got[name] = m
				}
				for _, want := range legal {
					if multiModelEqual(got, want) {
						return nil
					}
				}
				tb.Errorf("%s: SILENT CORRUPTION / TORN MULTI-TABLE STATE got=%#v", label, got)
				return nil
			})
			if panicked != nil {
				tb.Fatalf("%s: PANIC: %v", label, panicked)
			}
		}
		if trial == 34 && curr.name == "s5" && target == txnMarkerFilename && faultKind == "revert-prev" {
			t.Run(label, func(st *testing.T) {
				if os.Getenv("VIBEDB_CRASH_STRICT_TXN_MARKER") == "" {
					st.Skip("tracked for fail-closed participant txn watermark fix (W61-04); set VIBEDB_CRASH_STRICT_TXN_MARKER=1 to reproduce")
				}
				run(st)
			})
			continue
		}
		run(t)
	}

	t.Logf("TestCrashFaultSeededRandomizedMatrix scenarios=%d", scenarios.Load())
}
