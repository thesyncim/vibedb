package vibedb_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestRemoteBytesArgAndManyRefcursors(t *testing.T) {
	server := vibedb.OpenMemory()
	db := nativeTCP(t, server)
	ctx := t.Context()

	if _, err := db.Exec(ctx, "CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload TEXT)"); err != nil {
		t.Fatal(err)
	}
	want := []byte("hello-bytes")
	if _, err := db.Exec(ctx, "INSERT INTO blobs (id, payload) VALUES ($1, $2)", 1, want); err != nil {
		t.Fatal(err)
	}
	cur, err := db.Query(ctx, "SELECT payload FROM blobs WHERE payload = $1", want)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		t.Fatal("expected matching row for []byte arg")
	}
	if got, ok := cur.Cell(0).Text(); !ok || got != string(want) {
		t.Fatalf("payload = %q (%v), want %q", got, ok, string(want))
	}
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}

	const numCursors = 16
	var params, nulls, opens strings.Builder
	for i := range numCursors {
		if i > 0 {
			params.WriteString(", ")
			nulls.WriteString(", ")
		}
		fmt.Fprintf(&params, "OUT c%d REFCURSOR", i)
		nulls.WriteString("NULL")
		fmt.Fprintf(&opens, "OPEN c%d FOR SELECT %d AS v;\n", i, i)
	}
	ddl := fmt.Sprintf("CREATE PROCEDURE many_cursors(%s) LANGUAGE plpgsql AS $$ BEGIN %s END; $$",
		params.String(), opens.String())
	if _, err := db.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	defer db.Rollback(ctx)

	cur, err = db.Query(ctx, fmt.Sprintf("CALL many_cursors(%s)", nulls.String()))
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected CALL row")
	}
	for i := range numCursors {
		ok, err := cur.NextResultSet()
		if !ok || err != nil {
			t.Fatalf("result set %d: ok=%v err=%v", i, ok, err)
		}
		if !cur.Next() {
			t.Fatalf("result set %d empty", i)
		}
		if v, ok := cur.Cell(0).Int64(); !ok || v != int64(i) {
			t.Fatalf("result set %d value = %d (%v), want %d", i, v, ok, i)
		}
	}
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
	// Verify protocol framing remains healthy after consuming 14 previews + 2 FETCHes.
	checkCur, err := db.Query(ctx, "SELECT 42")
	if err != nil {
		t.Fatal(err)
	}
	defer checkCur.Close()
	if !checkCur.Next() {
		t.Fatal("expected follow-up row")
	}
	if v, ok := checkCur.Cell(0).Int64(); !ok || v != 42 {
		t.Fatalf("follow-up value = %d (%v), want 42", v, ok)
	}
}

func TestRemoteNilGuardsAndTypedNilWithTx(t *testing.T) {
	var r *vibedb.Remote
	ctx := t.Context()
	checks := []error{
		r.Begin(ctx, vibedb.TxOptions{}),
		r.Commit(ctx),
		r.Rollback(ctx),
		r.Savepoint(ctx, "sp"),
		r.RollbackTo(ctx, "sp"),
		r.ReleaseSavepoint(ctx, "sp"),
	}
	for i, err := range checks {
		if !errors.Is(err, driver.ErrSessionClosed) {
			t.Fatalf("check %d err = %v, want ErrSessionClosed", i, err)
		}
	}
	if _, err := r.Tables(ctx); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatalf("Tables err = %v, want ErrSessionClosed", err)
	}
	if _, err := r.Prepare(ctx, "SELECT 1"); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatalf("Prepare err = %v, want ErrSessionClosed", err)
	}
	if _, err := r.PrepareInsert(ctx, "t", "a"); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatalf("PrepareInsert err = %v, want ErrSessionClosed", err)
	}
	if _, err := r.Exec(ctx, "SELECT 1"); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatalf("Exec err = %v, want ErrSessionClosed", err)
	}
	if _, err := r.Jobs(ctx); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatalf("Jobs err = %v, want ErrSessionClosed", err)
	}
	if _, err := r.CancelJob(ctx, 1); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatalf("CancelJob err = %v, want ErrSessionClosed", err)
	}
	if err := vibedb.WithTx(ctx, r, vibedb.TxOptions{}, func(*vibedb.Remote) error { return nil }); err == nil {
		t.Fatal("WithTx accepted typed-nil *Remote")
	}
}
