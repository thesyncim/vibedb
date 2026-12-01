package distributedtxn

import (
	"context"
	"errors"
	"testing"
)

type mapReader struct {
	rows  map[string]string
	reads int
}

func (r *mapReader) ReadKey(_ context.Context, key []byte) ([]byte, bool, error) {
	r.reads++
	value, ok := r.rows[string(key)]
	if !ok {
		return nil, false, nil
	}
	return []byte(value), true, nil
}

func newTestTxn(t *testing.T, isolation IsolationLevel, rows map[string]string) (*InteractiveTxn, *mapReader) {
	t.Helper()
	reader := &mapReader{rows: rows}
	txn, err := NewInteractiveTxn(InteractiveConfig{Reader: reader, Isolation: isolation})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(txn.Close)
	return txn, reader
}

func entryFor(t *testing.T, txn *InteractiveTxn, key string) (CommitEntry, bool) {
	t.Helper()
	entries, err := txn.Entries()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if string(entry.Key) == key {
			return entry, true
		}
	}
	return CommitEntry{}, false
}

func TestInteractiveTxnRejectsMissingConfig(t *testing.T) {
	if _, err := NewInteractiveTxn(InteractiveConfig{Isolation: IsolationReadCommitted}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing reader error=%v", err)
	}
	if _, err := NewInteractiveTxn(InteractiveConfig{Reader: &mapReader{}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing isolation error=%v", err)
	}
}

func TestInteractiveTxnReadCommittedRecordsOnlyWrites(t *testing.T) {
	ctx := context.Background()
	txn, reader := newTestTxn(t, IsolationReadCommitted, map[string]string{"a": "1", "b": "2"})
	if value, found, err := txn.Read(ctx, []byte("a")); err != nil || !found || string(value) != "1" {
		t.Fatalf("read a=%q found=%v err=%v", value, found, err)
	}
	if !txn.IsClean() {
		t.Fatal("a READ COMMITTED read was recorded")
	}
	// A later statement re-reads the latest committed value.
	reader.rows["a"] = "1b"
	if value, _, _ := txn.Read(ctx, []byte("a")); string(value) != "1b" {
		t.Fatalf("READ COMMITTED re-read=%q, want the latest committed value", value)
	}
	if err := txn.Put(ctx, []byte("a"), []byte("3"), Preimage{Found: true, Value: []byte("1b")}); err != nil {
		t.Fatal(err)
	}
	// Read-your-writes, without touching storage.
	before := reader.reads
	if value, found, err := txn.Read(ctx, []byte("a")); err != nil || !found || string(value) != "3" || reader.reads != before {
		t.Fatalf("own write read=%q found=%v err=%v storage reads=%d->%d", value, found, err, before, reader.reads)
	}
	// A second write keeps the first preimage.
	if err := txn.Put(ctx, []byte("a"), []byte("4"), Preimage{Found: true, Value: []byte("3")}); err != nil {
		t.Fatal(err)
	}
	entry, ok := entryFor(t, txn, "a")
	if !ok || entry.Op != WriteOpPut || string(entry.Value) != "4" ||
		!entry.Preimage.Found || string(entry.Preimage.Value) != "1b" || entry.Validated {
		t.Fatalf("entry=%+v ok=%v", entry, ok)
	}
	if err := txn.Delete(ctx, []byte("b"), Preimage{Found: true, Value: []byte("2")}); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := txn.Read(ctx, []byte("b")); found {
		t.Fatal("deleted key is visible to its own transaction")
	}
	entries, _ := txn.Entries()
	if len(entries) != 2 || string(entries[0].Key) != "a" || string(entries[1].Key) != "b" ||
		entries[1].Op != WriteOpDelete {
		t.Fatalf("entries=%+v", entries)
	}
}

func TestInteractiveTxnSerializableValidatesFirstObservation(t *testing.T) {
	ctx := context.Background()
	txn, reader := newTestTxn(t, IsolationSerializable, map[string]string{"a": "1"})
	if _, _, err := txn.Read(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, found, err := txn.Read(ctx, []byte("missing")); err != nil || found {
		t.Fatalf("absent read found=%v err=%v", found, err)
	}
	entry, ok := entryFor(t, txn, "a")
	if !ok || !entry.Validated || entry.Token != Observe([]byte("1"), true) {
		t.Fatalf("validated read entry=%+v ok=%v", entry, ok)
	}
	absent, ok := entryFor(t, txn, "missing")
	if !ok || !absent.Validated || absent.Token.Found {
		t.Fatalf("validated absent entry=%+v ok=%v", absent, ok)
	}
	// Re-reading the same value is fine; a changed value can never validate.
	if _, _, err := txn.Read(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	reader.rows["a"] = "2"
	if _, _, err := txn.Read(ctx, []byte("a")); !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("changed re-read error=%v", err)
	}
	// A write whose preimage disagrees with the validated token fails too.
	if err := txn.Put(ctx, []byte("a"), []byte("3"), Preimage{Found: true, Value: []byte("2")}); !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("write over a changed read error=%v", err)
	}
	if err := txn.Put(ctx, []byte("a"), []byte("3"), Preimage{Found: true, Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	entry, _ = entryFor(t, txn, "a")
	if entry.Op != WriteOpPut || entry.Validated || string(entry.Preimage.Value) != "1" {
		t.Fatalf("written key keeps its read token as the write guard: %+v", entry)
	}
}

func TestInteractiveTxnSavepointRestoresWritesAndKeepsReads(t *testing.T) {
	ctx := context.Background()
	txn, reader := newTestTxn(t, IsolationSerializable, map[string]string{"a": "1", "b": "2", "c": "3"})
	if _, _, err := txn.Read(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put(ctx, []byte("b"), []byte("20"), Preimage{Found: true, Value: []byte("2")}); err != nil {
		t.Fatal(err)
	}
	if err := txn.Savepoint("s1"); err != nil {
		t.Fatal(err)
	}
	// After the savepoint: overwrite b, write a, read c.
	if err := txn.Put(ctx, []byte("b"), []byte("21"), Preimage{Found: true, Value: []byte("20")}); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put(ctx, []byte("a"), []byte("10"), Preimage{Found: true, Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := txn.Read(ctx, []byte("c")); err != nil {
		t.Fatal(err)
	}
	if err := txn.Savepoint("s2"); err != nil {
		t.Fatal(err)
	}
	if err := txn.Delete(ctx, []byte("c"), Preimage{Found: true, Value: []byte("3")}); err != nil {
		t.Fatal(err)
	}
	if err := txn.RollbackTo("s2"); err != nil {
		t.Fatal(err)
	}
	c, ok := entryFor(t, txn, "c")
	if !ok || c.Op != WriteOpNone || !c.Validated {
		t.Fatalf("rollback to s2 left c=%+v ok=%v", c, ok)
	}
	if err := txn.RollbackTo("s1"); err != nil {
		t.Fatal(err)
	}
	entries, _ := txn.Entries()
	if len(entries) != 3 {
		t.Fatalf("entries after rollback=%+v", entries)
	}
	a, _ := entryFor(t, txn, "a")
	if a.Op != WriteOpNone || !a.Validated || a.Token != Observe([]byte("1"), true) {
		t.Fatalf("a after rollback=%+v", a)
	}
	b, _ := entryFor(t, txn, "b")
	if b.Op != WriteOpPut || string(b.Value) != "20" || string(b.Preimage.Value) != "2" {
		t.Fatalf("b after rollback=%+v", b)
	}
	// c was read after s1: the client saw it, so the rollback keeps its token.
	c, ok = entryFor(t, txn, "c")
	if !ok || c.Op != WriteOpNone || !c.Validated || c.Token != Observe([]byte("3"), true) {
		t.Fatalf("c after rollback to s1=%+v ok=%v", c, ok)
	}
	// A second rollback to the same savepoint keeps it again.
	if err := txn.RollbackTo("s1"); err != nil {
		t.Fatal(err)
	}
	if c, ok = entryFor(t, txn, "c"); !ok || !c.Validated || c.Token != Observe([]byte("3"), true) {
		t.Fatalf("c after a second rollback to s1=%+v ok=%v", c, ok)
	}
	// The kept token is still checked: a changed re-read fails.
	reader.rows["c"] = "30"
	if _, _, err := txn.Read(ctx, []byte("c")); !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("re-read of a kept read after the row changed=%v", err)
	}
	if err := txn.RollbackTo("s2"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("nested savepoint survived its parent's rollback: %v", err)
	}
	if err := txn.ReleaseSavepoint("s1"); err != nil {
		t.Fatal(err)
	}
	if err := txn.RollbackTo("s1"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("released savepoint error=%v", err)
	}
}

// A failed statement's reads were never returned to the client, so its
// rollback discards their tokens.
func TestInteractiveTxnFailedStatementRollbackDiscardsReads(t *testing.T) {
	ctx := context.Background()
	txn, _ := newTestTxn(t, IsolationSerializable, map[string]string{"a": "1", "b": "2"})
	if _, _, err := txn.Read(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := txn.Savepoint("stmt"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := txn.Read(ctx, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := txn.RollbackFailedStatement("stmt"); err != nil {
		t.Fatal(err)
	}
	if _, ok := entryFor(t, txn, "b"); ok {
		t.Fatal("a failed statement's read survived its rollback")
	}
	if a, ok := entryFor(t, txn, "a"); !ok || !a.Validated {
		t.Fatalf("a read before the statement was lost: %+v", a)
	}
}

func TestInteractiveTxnReadCommittedRollbackRestoresPreimage(t *testing.T) {
	ctx := context.Background()
	txn, _ := newTestTxn(t, IsolationReadCommitted, map[string]string{"a": "1"})
	if err := txn.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put(ctx, []byte("a"), []byte("2"), Preimage{Found: true, Value: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if err := txn.RollbackTo("s"); err != nil {
		t.Fatal(err)
	}
	if !txn.IsClean() {
		t.Fatal("rollback left the write")
	}
	// The next write of a observes a newer row; its preimage is the new one.
	if err := txn.Put(ctx, []byte("a"), []byte("3"), Preimage{Found: true, Value: []byte("1x")}); err != nil {
		t.Fatal(err)
	}
	a, _ := entryFor(t, txn, "a")
	if string(a.Preimage.Value) != "1x" || string(a.Value) != "3" {
		t.Fatalf("a=%+v", a)
	}
}

func TestInteractiveTxnByteBound(t *testing.T) {
	ctx := context.Background()
	// One write costs its bytes plus one entry and one undo record.
	perWrite := 11 + txnEntryBytes + undoEntryBytes
	txn, err := NewInteractiveTxn(InteractiveConfig{
		Reader: &mapReader{}, Isolation: IsolationReadCommitted, MaxBytes: int64(perWrite + 16),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Close()
	if err := txn.Put(ctx, []byte("k"), []byte("0123456789"), Preimage{}); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put(ctx, []byte("j"), []byte("0123456789"), Preimage{}); !errors.Is(err, ErrTxnLimitExceeded) {
		t.Fatalf("over-bound write error=%v", err)
	}

	// The undo log counts too: rewriting one key under a savepoint grows only
	// the undo log, and that growth reaches the bound.
	undo, err := NewInteractiveTxn(InteractiveConfig{
		Reader: &mapReader{}, Isolation: IsolationReadCommitted,
		MaxBytes: int64(2 + 2*txnEntryBytes + 8*undoEntryBytes),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer undo.Close()
	if err := undo.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	var rewrites int
	for ; rewrites < 64; rewrites++ {
		if err := undo.Put(ctx, []byte("k"), []byte("v"), Preimage{}); err != nil {
			if !errors.Is(err, ErrTxnLimitExceeded) {
				t.Fatal(err)
			}
			break
		}
	}
	if rewrites == 0 || rewrites == 64 {
		t.Fatalf("rewrites of one key before the bound = %d, want the undo log to reach it", rewrites)
	}
}

func TestInteractiveTxnClosed(t *testing.T) {
	ctx := context.Background()
	txn, _ := newTestTxn(t, IsolationReadCommitted, nil)
	txn.Close()
	if _, _, err := txn.Read(ctx, []byte("a")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("read after close=%v", err)
	}
	if err := txn.Put(ctx, []byte("a"), nil, Preimage{}); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("put after close=%v", err)
	}
	if _, err := txn.Entries(); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("entries after close=%v", err)
	}
	txn.Close()
}
