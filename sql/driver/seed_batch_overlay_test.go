package driver

import (
	"context"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func buildMembershipBatchInsert(start, count int, keyFn func(i int) (int64, string, string)) string {
	var b strings.Builder
	b.WriteString("INSERT INTO members (tenant_id, entity_id, account_id, deleted_at) VALUES ")
	for i := range count {
		if i > 0 {
			b.WriteByte(',')
		}
		tenant, ent, acct := keyFn(start + i)
		fmt.Fprintf(&b, "(%d,'%s','%s',NULL)", tenant, ent, acct)
	}
	return b.String()
}

// TestSeedBatchOverlayMultiBatchAndPureVRT1 verifies that both small (100-row,
// chunked overlay path) and large (300-row, sorted-ingest path) staged
// multi-row INSERT statements store pure native VRT1 binary tuples and survive
// close/reopen with exact parity.
func TestSeedBatchOverlayMultiBatchAndPureVRT1(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seed_batch_vrt1.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE members (
		tenant_id BIGINT NOT NULL,
		entity_id TEXT NOT NULL,
		account_id TEXT NOT NULL,
		deleted_at BIGINT,
		PRIMARY KEY (tenant_id, entity_id, account_id)
	)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE vrt_items (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		name TEXT NOT NULL,
		note TEXT
	)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}

	// Deterministic pseudo-random permutation across 12 x 100-row commits
	// exercises non-ascending multi-batch absorption (<= txStageSortedIngestMinRows).
	keyAt := func(i int) (int64, string, string) {
		p := (i*733 + 17) % 1500
		return 1, fmt.Sprintf("ent-%06d", p/3), fmt.Sprintf("acct-%05d", p)
	}
	buildVRTBatch := func(start, count int) string {
		var b strings.Builder
		b.WriteString("INSERT INTO vrt_items (id, grp, name, note) VALUES ")
		for i := range count {
			if i > 0 {
				b.WriteByte(',')
			}
			id := (start+i)*733%1500 + (start+i)/1500
			if start >= 1200 {
				id = 2000 + start + i
			}
			fmt.Fprintf(&b, "(%d,%d,'item-%05d',NULL)", id, id%7, id)
		}
		return b.String()
	}
	const smallBatches = 12
	const smallBatch = 100
	for b := range smallBatches {
		if _, err := sess.Exec(ctx, buildMembershipBatchInsert(b*smallBatch, smallBatch, keyAt)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			t.Fatalf("small members batch %d: %v", b, err)
		}
		if _, err := sess.Exec(ctx, buildVRTBatch(b*smallBatch, smallBatch)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			t.Fatalf("small vrt_items batch %d: %v", b, err)
		}
	}

	// A scan moves the rows of the small batches (100 rows) into leaves and
	// reads each back as the document of its typed tuple.
	smallTotal := smallBatches * smallBatch
	rawDB := db.connector.db
	rawDB.mu.RLock()
	vrtCol := rawDB.tables.get("vrt_items").collection
	rawDB.mu.RUnlock()
	if vrtCol.TypedTupleSchema() == nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal("expected TypedTupleSchema attached to vrt_items")
	}
	seen := 0
	if err := vrtCol.RangeRawCurrent(func(_, raw []byte) error {
		seen++
		got, err := storedDocument(vrtCol, raw)
		if err != nil {
			return err
		}
		var grp, id int
		_, err = fmt.Sscanf(got, `{"grp":%d,"id":%d,`, &grp, &id)
		want := fmt.Sprintf(`{"grp":%d,"id":%d,"name":"item-%05d","note":null}`, id%7, id, id)
		if err != nil || got != want {
			return fmt.Errorf("row %d = %s, %v, want %s", seen, got, err, want)
		}
		return nil
	}); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if seen != smallTotal {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("scanned %d small-batch vrt_items rows, want %d", seen, smallTotal)
	}

	// Also exercise a >256-row batch through txStageSource (sorted ingest).
	const largeStart = smallBatches * smallBatch
	const largeCount = 300
	if _, err := sess.Exec(ctx, buildMembershipBatchInsert(largeStart, largeCount, keyAt)); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("large members batch: %v", err)
	}
	if _, err := sess.Exec(ctx, buildVRTBatch(largeStart, largeCount)); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("large vrt_items batch: %v", err)
	}

	totalWant := smallTotal + largeCount

	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify exact row count across both tables.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	for _, tbl := range []string{"members", "vrt_items"} {
		cur, err := sess2.Query(ctx, "SELECT COUNT(*) FROM "+tbl)
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			_ = cur.Close()
			t.Fatalf("%s: expected count row", tbl)
		}
		got, ok := cur.Cell(0).Int64()
		_ = cur.Close()
		if !ok || got != int64(totalWant) {
			t.Fatalf("%s COUNT(*) after reopen = (%d, %v), want %d", tbl, got, ok, totalWant)
		}
	}
}

// TestSeedBatchOverlayCrashReopenParity injects a failure after the first
// 64-row chunk of a 100-row autocommit INSERT and verifies the sealed stage
// rolls forward idempotently on reopen with all rows intact.
func TestSeedBatchOverlayCrashReopenParity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seed_batch_crash.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE members (
		tenant_id BIGINT NOT NULL,
		entity_id TEXT NOT NULL,
		account_id TEXT NOT NULL,
		deleted_at BIGINT,
		PRIMARY KEY (tenant_id, entity_id, account_id)
	)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		code BIGINT NOT NULL,
		val TEXT NOT NULL
	)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE UNIQUE INDEX items_code_idx ON items (code)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}

	keyAt := func(i int) (int64, string, string) {
		return 1, fmt.Sprintf("ent-%06d", i/2), fmt.Sprintf("acct-%05d", i)
	}
	// Seed 200 rows first.
	for b := range 2 {
		if _, err := sess.Exec(ctx, buildMembershipBatchInsert(b*100, 100, keyAt)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			t.Fatalf("seed batch %d: %v", b, err)
		}
	}

	// Verify a 100-row batch into a UNIQUE-indexed table still works cleanly
	// (unique tables stay on the redo-owned 2-pass path).
	var ib strings.Builder
	ib.WriteString("INSERT INTO items (id, code, val) VALUES ")
	for i := range 100 {
		if i > 0 {
			ib.WriteByte(',')
		}
		fmt.Fprintf(&ib, "(%d,%d,'v-%d')", i, 1000+i, i)
	}
	if _, err := sess.Exec(ctx, ib.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("unique 100-row insert: %v", err)
	}

	// Fail immediately after chunk 1 (256 rows) of a 300-row staged batch.
	// Disable sorted ingest so applyStageLocked uses the bounded chunk path.
	prevIngest := txspill.StageSortedIngest
	txspill.StageSortedIngest = false
	injected := errors.New("injected mid-batch failure")
	prevHook := stagedChunkAppliedHook
	fired := false
	stagedChunkAppliedHook = func() error {
		if !fired {
			fired = true
			return injected
		}
		return nil
	}
	_, execErr := sess.Exec(ctx, buildMembershipBatchInsert(200, 300, keyAt))
	stagedChunkAppliedHook = prevHook
	txspill.StageSortedIngest = prevIngest
	if !fired {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal("expected stagedChunkAppliedHook to fire on 300-row batch")
	}
	if !errors.Is(execErr, durable.ErrCommitOutcomeUnknown) {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("interrupted staged insert err = %v, want ErrCommitOutcomeUnknown", execErr)
	}
	_ = sess.Close()
	_ = db.Close()

	// Reopen: recovery must roll forward the remaining 44 rows idempotently.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen after mid-batch failure: %v", err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	checkCount := func(tbl string, want int64) {
		t.Helper()
		cur, qerr := sess2.Query(ctx, "SELECT COUNT(*) FROM "+tbl)
		if qerr != nil {
			t.Fatalf("%s count: %v", tbl, qerr)
		}
		defer cur.Close()
		if !cur.Next() {
			t.Fatalf("%s: missing count row", tbl)
		}
		got, ok := cur.Cell(0).Int64()
		if !ok || got != want {
			t.Fatalf("%s count = (%d, %v), want %d", tbl, got, ok, want)
		}
	}
	checkCount("members", 500)
	checkCount("items", 100)
}

// TestSeedBatchOverlayAtomicityOnConstraintFailure ensures a 100-row
// autocommit INSERT whose 95th row violates the primary key leaves zero rows
// from that statement committed.
func TestSeedBatchOverlayAtomicityOnConstraintFailure(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seed_batch_atomic.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE members (
		tenant_id BIGINT NOT NULL,
		entity_id TEXT NOT NULL,
		account_id TEXT NOT NULL,
		deleted_at BIGINT,
		PRIMARY KEY (tenant_id, entity_id, account_id)
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO members VALUES (1,'ent-000001','acct-00001',NULL)`); err != nil {
		t.Fatal(err)
	}
	sql := buildMembershipBatchInsert(0, 100, func(i int) (int64, string, string) {
		if i == 94 {
			return 1, "ent-000001", "acct-00001"
		}
		return 1, fmt.Sprintf("ent-%06d", i+10), fmt.Sprintf("acct-%05d", i+10)
	})
	if _, err := sess.Exec(ctx, sql); err == nil {
		t.Fatal("expected duplicate primary key error")
	}
	cur, err := sess.Query(ctx, `SELECT COUNT(*) FROM members`)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected count row")
	}
	got, ok := cur.Cell(0).Int64()
	if !ok || got != 1 {
		t.Fatalf("COUNT(*) after failed 100-row insert = (%d, %v), want 1", got, ok)
	}
}

// TestSeedZeroSpill256BatchAndDocArena verifies that default non-replicated
// SQL tables admit 256-row batches without spilling to .txstage, route 257-row
// batches through staging cleanly, and reuse txTable's docChunk arena with
// zero per-row allocations on warm repeated batches.
func TestSeedZeroSpill256BatchAndDocArena(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "zero_spill_256.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE members (
		tenant_id BIGINT NOT NULL,
		entity_id TEXT NOT NULL,
		account_id TEXT NOT NULL,
		deleted_at BIGINT,
		PRIMARY KEY (tenant_id, entity_id, account_id)
	)`); err != nil {
		t.Fatal(err)
	}

	keyAt := func(i int) (int64, string, string) {
		return 1, fmt.Sprintf("ent-%06d", i/4), fmt.Sprintf("acct-%05d", i)
	}
	prevHook := stagedChunkAppliedHook
	stagedCalled := false
	stagedChunkAppliedHook = func() error {
		stagedCalled = true
		return nil
	}
	if _, err := sess.Exec(ctx, buildMembershipBatchInsert(0, 256, keyAt)); err != nil {
		stagedChunkAppliedHook = prevHook
		t.Fatalf("256-row direct batch failed: %v", err)
	}
	stagedChunkAppliedHook = prevHook
	if stagedCalled {
		t.Fatal("256-row batch unexpectedly invoked staged commit apply")
	}

	rawDB := db.connector.db
	rawDB.mu.RLock()
	col := rawDB.tables.get("members").collection
	rawDB.mu.RUnlock()
	if got := col.MaxBatchDocuments(); got != 256 {
		t.Fatalf("default MaxBatchDocuments = %d, want 256", got)
	}

	if _, err := sess.Exec(ctx, buildMembershipBatchInsert(256, 257, keyAt)); err != nil {
		t.Fatalf("257-row staged batch failed: %v", err)
	}
	cur, err := sess.Query(ctx, `SELECT COUNT(*) FROM members`)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected count row")
	}
	if got, ok := cur.Cell(0).Int64(); !ok || got != 513 {
		t.Fatalf("COUNT(*) = (%d, %v), want 513", got, ok)
	}

	// Verify warm docChunk reuse allocates zero times across repeated 256-row batches.
	var state txTable
	doc := []byte(`{"tenant_id":1,"entity_id":"ent-000001","account_id":"acct-00001","deleted_at":null}`)
	var keys [256]string
	for i := range keys {
		keys[i] = fmt.Sprintf("k-%03d", i)
	}
	layout := transactionTableLayout{limits: durable.Options{MaxBatchBytes: 1 << 20}}
	// Warm once to grow docChunk and the write-set value slab.
	runOnce := func() {
		state.reset("members", layout, true)
		for i := range keys {
			idx := state.writes.insertValue(keys[i], txMutation{})
			state.setMutationDocument(&state.writes.Entries()[idx], doc, false)
			state.stagedBytes += len(keys[i]) + len(doc)
		}
	}
	runOnce()
	if allocs := testing.AllocsPerRun(20, runOnce); allocs != 0 {
		t.Fatalf("warm 256-row docChunk staging allocated %.2f times/run, want 0", allocs)
	}
}
