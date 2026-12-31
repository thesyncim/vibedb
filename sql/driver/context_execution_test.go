package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/conformance"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func TestExecutionContextInterfacesExposeCooperativeCancellation(t *testing.T) {
	connection := directTestConn(t)
	directExec(t, connection,
		`CREATE TABLE docs (id STRING PRIMARY KEY)`, nil)
	prepared, err := connection.Prepare(`SELECT id FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()

	if _, ok := connection.(sqldriver.QueryerContext); ok {
		t.Fatal("connection QueryerContext would need transient-statement row ownership")
	}
	if _, ok := prepared.(sqldriver.StmtQueryContext); !ok {
		t.Fatal("statement does not advertise cancellable QueryContext")
	}
	if _, ok := prepared.(sqldriver.StmtExecContext); !ok {
		t.Fatal("statement does not advertise cancellable ExecContext")
	}
	if _, ok := connection.(sqldriver.ExecerContext); !ok {
		t.Fatal("connection lost cancellable ExecContext")
	}
}

func TestContextCancellationScopeCancelsAndDoesNotPoisonConnection(t *testing.T) {
	connection := directTestConn(t)
	c := connection.(*conn)
	previous := new(query.CancelFlag)
	c.exec.Options.Cancel = previous

	ctx, cancel := context.WithCancel(context.Background())
	scope, err := c.beginContextCancellation(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if scope == nil || c.exec.Options.Cancel != previous {
		t.Fatal("cancellable context did not reuse the installed cancellation flag")
	}
	cancel()
	deadline := time.Now().Add(time.Second)
	for !scope.flag.Canceled() {
		if time.Now().After(deadline) {
			t.Fatal("context watcher did not cancel the executor flag")
		}
		time.Sleep(time.Microsecond)
	}
	if err := scope.finish(query.ErrCanceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("mapped cancellation = %v, want context.Canceled", err)
	}
	if c.exec.Options.Cancel != previous || previous.Canceled() {
		t.Fatal("finished context operation did not restore the prior clean flag")
	}
	deadlineCtx := &deadlineSignalContext{
		Context: context.Background(), done: make(chan struct{}),
	}
	deadlineScope, err := c.beginContextCancellation(deadlineCtx)
	if err != nil {
		t.Fatal(err)
	}
	close(deadlineCtx.done)
	if err := deadlineScope.finish(query.ErrCanceled); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("mapped deadline cancellation = %v, want DeadlineExceeded", err)
	}
	if c.exec.Options.Cancel != previous || previous.Canceled() {
		t.Fatal("finished deadline operation did not restore the prior clean flag")
	}
	if scope, err := c.beginContextCancellation(context.Background()); err != nil || scope != nil {
		t.Fatalf("background context scope = (%v, %v), want nil, nil", scope, err)
	}
	if c.exec.Options.Cancel != previous {
		t.Fatal("background context changed the executor flag")
	}
	allocations := testing.AllocsPerRun(1_000, func() {
		scope, err := c.beginContextCancellation(context.Background())
		if err != nil || scope != nil {
			panic("background cancellation scope changed during allocation gate")
		}
	})
	if allocations != 0 {
		t.Fatalf("background cancellation scope allocated %.2f times, want zero",
			allocations)
	}
}

func TestAutocommitCancellationReleasesStatement(t *testing.T) {
	c := directTestConn(t).(*conn)
	directExec(t, c, "CREATE TABLE docs (id STRING PRIMARY KEY)", nil)
	directExec(t, c, "INSERT INTO docs (id) VALUES ('k')", nil)
	stmt := prepareZeroAllocStmt(t, c, "INSERT INTO docs (id) VALUES (?) ON CONFLICT (id) DO NOTHING")
	args := []sqldriver.Value{"k"}
	var flag query.CancelFlag
	c.exec.Options.Cancel = &flag
	exec := func() {
		if _, err := stmt.Exec(args); err != nil {
			t.Fatal(err)
		}
		if c.mutationCtx.Context != nil || c.mutationCtx.flag != nil || c.turn.ctx != nil {
			t.Fatal("completed mutation retained the request")
		}
	}
	exec()
	flag.Cancel()
	if _, err := stmt.Exec(args); !errors.Is(err, query.ErrCanceled) {
		t.Fatalf("cancelled insert returned %v", err)
	}
	if c.mutationCtx.Context != nil || c.mutationCtx.flag != nil || c.turn.ctx != nil {
		t.Fatal("cancelled mutation retained the request")
	}
	flag.Reset()
	assertZeroAllocs(t, "autocommit with CancelFlag", 100, exec)
}

func TestCooperativeCancelFlagInterruptsContendedCatalogLock(t *testing.T) {
	var mu databaseLock
	mu.Lock()

	var flag query.CancelFlag
	ctx := withCooperativeCancellation(context.Background(), &flag)
	done := make(chan error, 1)
	go func() {
		done <- lockContext(ctx, &mu)
	}()

	// Let lockContext enter its bounded polling path before cancellation. This
	// models pgwire, whose protocol CancelRequest arms the shared atomic flag
	// while Prepared.Exec is running with context.Background.
	time.Sleep(5 * contextLockPoll)
	flag.Cancel()
	select {
	case err := <-done:
		if !errors.Is(err, query.ErrCanceled) {
			t.Fatalf("lockContext = %v, want %v", err, query.ErrCanceled)
		}
	case <-time.After(time.Second):
		mu.Unlock()
		t.Fatal("cooperative cancellation did not interrupt lock acquisition")
	}
	mu.Unlock()
}

func TestRuntimeCancelFlagInterruptsPreparedDDLWaitingForCatalogLock(t *testing.T) {
	database, session := openRuntimeSession(t)
	prepared, err := session.Prepare(context.Background(),
		`CREATE TABLE canceled (id STRING PRIMARY KEY)`)
	if err != nil {
		_ = session.Close()
		_ = database.Close()
		t.Fatal(err)
	}
	safeToClose := true
	defer func() {
		if safeToClose {
			_ = prepared.Close()
			_ = session.Close()
			_ = database.Close()
		}
	}()
	var flag query.CancelFlag
	if err := session.SetCancelFlag(&flag); err != nil {
		t.Fatal(err)
	}

	session.conn.db.mu.Lock()
	locked := true
	defer func() {
		if locked {
			session.conn.db.mu.Unlock()
		}
	}()
	done := make(chan error, 1)
	go func() {
		_, err := prepared.Exec(context.Background(), nil)
		done <- err
	}()
	time.Sleep(5 * contextLockPoll)
	flag.Cancel()
	select {
	case err := <-done:
		if !errors.Is(err, query.ErrCanceled) {
			t.Fatalf("Prepared.Exec = %v, want %v", err, query.ErrCanceled)
		}
	case <-time.After(time.Second):
		// Release the artificial blocker and join Exec before deferred session
		// cleanup. A failing test must not race Session.Close against the same
		// single-consumer runtime object and obscure the cancellation failure.
		session.conn.db.mu.Unlock()
		locked = false
		select {
		case err := <-done:
			t.Fatalf(
				"runtime cancellation waited for catalog unlock, then returned %v", err,
			)
		case <-time.After(time.Second):
			safeToClose = false
			t.Fatal("runtime cancellation remained stuck after catalog unlock")
		}
	}
	session.conn.db.mu.Unlock()
	locked = false
	flag.Reset()

	session.conn.db.mu.RLock()
	_, exists := session.conn.db.tables.find("canceled")
	session.conn.db.mu.RUnlock()
	if exists {
		t.Fatal("canceled runtime DDL was published")
	}
}

func TestPrepareObservesInstalledCancellationFlagAndConnectionIsReusable(t *testing.T) {
	connection := directTestConn(t)
	c := connection.(*conn)
	directExec(t, connection, `CREATE TABLE docs (id STRING PRIMARY KEY)`, nil)
	var cancel query.CancelFlag
	c.exec.Options.Cancel = &cancel
	cancel.Cancel()
	large := "SELECT * FROM docs /*" + strings.Repeat("x", 1<<20) + "*/"
	prepared, err := c.PrepareContext(context.Background(), large)
	if prepared != nil {
		_ = prepared.Close()
	}
	if !errors.Is(err, query.ErrCanceled) {
		t.Fatalf("PrepareContext with installed cancellation = %v, want %v",
			err, query.ErrCanceled)
	}

	cancel.Reset()
	prepared, err = c.PrepareContext(context.Background(), "SELECT * FROM docs")
	if err != nil {
		t.Fatalf("connection after canceled parse: %v", err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDatabaseSQLCancellationContractIsAtomicAndReusable(t *testing.T) {
	contract, ok := conformance.CancellationFor(conformance.DatabaseSQL)
	if !ok || !contract.NoPartialWrite || !contract.Reusable {
		t.Fatalf("database/sql cancellation contract = %+v, %v", contract, ok)
	}
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"kept"}`); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if rows, err := db.QueryContext(ctx, `SELECT id FROM docs`); !errors.Is(err, context.Canceled) {
		if rows != nil {
			_ = rows.Close()
		}
		t.Fatalf("canceled QueryContext = %v, want context.Canceled", err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM docs WHERE id = ?`, "kept"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ExecContext = %v, want context.Canceled", err)
	}

	deadlineCtx, deadlineCancel := context.WithDeadline(
		context.Background(), time.Now().Add(-time.Second),
	)
	defer deadlineCancel()
	if _, err := db.QueryContext(deadlineCtx, `SELECT id FROM docs`); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired QueryContext = %v, want DeadlineExceeded", err)
	}

	var id string
	if err := db.QueryRow(`SELECT id FROM docs WHERE id = ?`, "kept").Scan(&id); err != nil {
		t.Fatalf("connection after cancellation: %v", err)
	}
	if id != "kept" {
		t.Fatalf("canceled delete changed row to %q", id)
	}
}

func TestDatabaseSQLCancelsActiveScanAndMutationBeforePublication(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(1)
	for _, table := range []string{"left_docs", "right_docs"} {
		if _, err := db.Exec(`CREATE TABLE ` + table +
			` (id STRING PRIMARY KEY, grp STRING NOT NULL)`); err != nil {
			t.Fatal(err)
		}
		const batch = 64
		insertSQL := `INSERT INTO ` + table + ` VALUES ` +
			strings.TrimSuffix(strings.Repeat("(?),", batch), ",")
		insert, err := db.Prepare(insertSQL)
		if err != nil {
			t.Fatal(err)
		}
		rows := 1024
		if table == "left_docs" {
			rows = 8192
		}
		for first := 0; first < rows; first += batch {
			args := make([]any, batch)
			for index := range batch {
				group := "all"
				if table == "left_docs" && first+index < 32 {
					group = "victim"
				}
				args[index] = fmt.Sprintf(
					`{"id":"%s-%04d","grp":"%s"}`,
					table, first+index, group,
				)
			}
			if _, err := insert.Exec(args...); err != nil {
				_ = insert.Close()
				t.Fatal(err)
			}
		}
		if err := insert.Close(); err != nil {
			t.Fatal(err)
		}
	}

	sqlConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sqlConn.Close()
	// BatchRows is an existing execution control, not a test hook. Setting it
	// to one makes the scan cross many real durable batch/cancellation
	// checkpoints, giving the test a deterministic active-command window.
	if err := sqlConn.Raw(func(raw any) error {
		raw.(*conn).exec.Options.BatchRows = 1
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		rows, err := sqlConn.QueryContext(ctx, `
			SELECT COUNT(*)
			FROM left_docs AS l
			JOIN right_docs AS r ON l.grp = r.grp`)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		cancel()
		t.Fatalf("join completed before its cancellation window: %v", err)
	case <-time.After(2 * time.Millisecond):
		cancel()
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("active QueryContext = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active QueryContext did not stop at a bounded checkpoint")
	}

	deleteStmt, err := sqlConn.PrepareContext(context.Background(),
		`DELETE FROM left_docs WHERE grp = 'victim'`)
	if err != nil {
		t.Fatal(err)
	}
	defer deleteStmt.Close()
	cancelMutationBeforePublication(t, deleteStmt, "autocommit DELETE")

	// Repeat the mutation-side cancellation inside an explicit transaction. A
	// canceled statement must leave no partial overlay behind, while the
	// transaction itself remains usable for a later statement and commit.
	transaction, err := sqlConn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer transaction.Rollback()
	txDelete, err := transaction.PrepareContext(context.Background(),
		`DELETE FROM left_docs WHERE grp = 'victim'`)
	if err != nil {
		t.Fatal(err)
	}
	defer txDelete.Close()
	cancelMutationBeforePublication(t, txDelete, "transaction DELETE")
	if err := txDelete.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := transaction.ExecContext(context.Background(),
		`INSERT INTO left_docs VALUES (?)`,
		`{"id":"after-cancel","grp":"committed"}`,
	); err != nil {
		t.Fatalf("transaction after canceled statement: %v", err)
	}
	if err := transaction.Commit(); err != nil {
		t.Fatalf("commit after canceled statement: %v", err)
	}

	var total, victims int
	if err := sqlConn.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM left_docs`).Scan(&total); err != nil {
		t.Fatalf("query after active cancellation: %v", err)
	}
	if err := sqlConn.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM left_docs WHERE grp = 'victim'`).Scan(&victims); err != nil {
		t.Fatalf("victim query after active cancellation: %v", err)
	}
	if total != 8193 || victims != 32 {
		t.Fatalf("rows after canceled deletes = total %d victims %d, want 8193/32",
			total, victims)
	}
}

func TestNamedValueRejectsParametersLargerThanAnySQLDocument(t *testing.T) {
	c := &conn{}
	tooLarge := strings.Repeat("1", maxSQLParameterBytes+1)
	tests := []struct {
		name  string
		value any
	}{
		{name: "string", value: tooLarge},
		{name: "bytes", value: []byte(tooLarge)},
		{name: "query number", value: query.Number(tooLarge)},
		{name: "raw number", value: vibejson.RawValue{Src: []byte(tooLarge)}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			value := sqldriver.NamedValue{Ordinal: 1, Value: test.value}
			err := c.CheckNamedValue(&value)
			if !errors.Is(err, durable.ErrDocumentTooLarge) {
				t.Fatalf("CheckNamedValue(%T) = %v, want ErrDocumentTooLarge",
					test.value, err)
			}
		})
	}

	atLimit := sqldriver.NamedValue{
		Ordinal: 1,
		Value:   strings.Repeat("x", maxSQLParameterBytes),
	}
	if err := c.CheckNamedValue(&atLimit); err != nil {
		t.Fatalf("maximum-size parameter: %v", err)
	}
}

func TestNamedValueAcceptsRawNumberWithoutAllocation(t *testing.T) {
	c := &conn{}
	raw := vibejson.RawValue{Src: []byte("9007199254740993")}
	value := sqldriver.NamedValue{Ordinal: 1, Value: raw}
	if err := c.CheckNamedValue(&value); err != nil {
		t.Fatal(err)
	}
	if got, ok := value.Value.(vibejson.RawValue); !ok || string(got.Bytes()) != "9007199254740993" {
		t.Fatalf("checked value = %#v (%T), want borrowed RawValue", value.Value, value.Value)
	}

	allocs := testing.AllocsPerRun(1_000, func() {
		if err := c.CheckNamedValue(&value); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("raw-number normalization allocated %.2f times, want zero", allocs)
	}

	value.Value = vibejson.RawValue{Src: []byte("01")}
	if err := c.CheckNamedValue(&value); err == nil {
		t.Fatal("invalid raw JSON number was accepted")
	}
}

func TestExecutionCancellationReusesOnlyMatchingChannel(t *testing.T) {
	connection := directTestConn(t)
	c := connection.(*conn)
	var flag query.CancelFlag
	c.exec.Options.Cancel = &flag
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	flag.BindDone(ctx.Done())
	linked := ctx
	if linked.Done() != ctx.Done() {
		t.Fatal("shared cancellation lost the context signal")
	}
	scope, err := c.beginContextCancellation(linked)
	if err != nil || scope != nil {
		t.Fatalf("already bridged execution started another scope: %v, %v", scope, err)
	}
	otherCtx, cancelOther := context.WithCancel(context.Background())
	defer cancelOther()
	other, err := c.beginContextCancellation(otherCtx)
	if err != nil || other == nil {
		t.Fatalf("unrelated flag disabled cancellation: %v, %v", other, err)
	}
	if err := other.finish(nil); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := c.beginContextCancellation(linked); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled shared context was admitted: %v", err)
	}
}

func TestExecutionCancellationStillInterruptsCatalogWait(t *testing.T) {
	var mu databaseLock
	mu.Lock()
	defer mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	var flag query.CancelFlag
	flag.BindDone(ctx.Done())
	if err := rlockContext(ctx, &mu); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shared cancellation lost deadline during catalog wait: %v", err)
	}
}

func TestExecutionCancellationInterruptsQueryAndAllowsReuse(t *testing.T) {
	database, session := openRuntimeSession(t)
	defer database.Close()
	defer session.Close()
	create := runtimePrepare(t, session, `CREATE TABLE docs (id STRING PRIMARY KEY)`)
	if _, err := create.Exec(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	defer create.Close()
	prepared := runtimePrepare(t, session, `SELECT id FROM docs`)
	defer prepared.Close()
	var flag query.CancelFlag
	if err := session.SetCancelFlag(&flag); err != nil {
		t.Fatal(err)
	}
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	flag.BindDone(base.Done())
	// Deliver the external signal after admission, before query execution.
	ctx := &cancelOnNthErrContext{Context: base, cancel: flag.Cancel, at: 4}
	var cursor Cursor
	if err := prepared.QueryInto(ctx, nil, &cursor); !errors.Is(err, query.ErrCanceled) {
		t.Fatalf("shared signal did not cancel the executor: %v", err)
	}
	if session.current != nil || session.conn.open {
		t.Fatal("canceled query published a cursor")
	}
	flag.Reset()
	if err := prepared.QueryInto(base, nil, &cursor); err != nil {
		t.Fatalf("shared cancellation poisoned reuse: %v", err)
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRequestCancellationBorrowsDone(t *testing.T) {
	c := new(conn)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := func() {
		scope, err := c.beginContextCancellation(ctx)
		if err != nil || scope == nil || !c.exec.Options.Cancel.ObservesDone(ctx.Done()) {
			t.Fatal(err)
		}
		if err = scope.finish(nil); err != nil || c.exec.Options.Cancel != nil || scope.ctx != nil {
			t.Fatal(err)
		}
	}
	if n := testing.AllocsPerRun(1000, run); n != 0 {
		t.Fatalf("request scope allocated %g objects", n)
	}
	scope, err := c.beginContextCancellation(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if !c.exec.Options.Cancel.Canceled() {
		t.Fatal("request cancellation was lost")
	}
	if err = scope.finish(query.ErrCanceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	scope, err = c.beginContextCancellation(ctx2)
	if err != nil || c.exec.Options.Cancel.Canceled() {
		t.Fatal("next operation inherited cancellation", err)
	}
	if err = scope.finish(nil); err != nil {
		t.Fatal(err)
	}
}

func TestContextCancellationModes(t *testing.T) {
	var flag query.CancelFlag
	wrapped := cooperativeContext{context.Background(), &flag}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want bool
	}{
		{"background", context.Background(), false},
		{"todo", context.TODO(), false},
		{"without cancellation", context.WithoutCancel(ctx), false},
		{"done", ctx, true},
		{"cooperative value", wrapped, true},
		{"cooperative pointer", &wrapped, true},
	} {
		if got := contextCanCancel(tc.ctx); got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
	flag.Cancel()
	for _, c := range []context.Context{wrapped, &wrapped} {
		var mu databaseLock
		if err := rlockContext(c, &mu); !errors.Is(err, query.ErrCanceled) {
			t.Fatalf("canceled %T: %v", c, err)
		}
		if !mu.TryLock() {
			t.Fatal("canceled read left lock held")
		}
		mu.Unlock()
	}
}
