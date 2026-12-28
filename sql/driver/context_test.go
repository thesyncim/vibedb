package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

type observedDoneContext struct {
	context.Context
	once     sync.Once
	observed chan struct{}
}

func (c *observedDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

type observedErrContext struct {
	context.Context
	once     sync.Once
	observed chan struct{}
}

type cancelOnNthErrContext struct {
	context.Context
	cancel context.CancelFunc
	at     int32
	calls  atomic.Int32
}

type deadlineSignalContext struct {
	context.Context
	done chan struct{}
}

func (c *deadlineSignalContext) Done() <-chan struct{} { return c.done }

func (c *deadlineSignalContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *cancelOnNthErrContext) Err() error {
	if c.calls.Add(1) == c.at {
		c.cancel()
	}
	return c.Context.Err()
}

func cancelMutationBeforePublication(t *testing.T, statement *stdsql.Stmt, name string) {
	t.Helper()
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &cancelOnNthErrContext{
		Context: base,
		cancel:  cancel,
		// Cancellation-scope setup and connection admission consume the first
		// observations. The fourth is inside mutation execution, before its
		// publication boundary, and is architecture/scheduler independent.
		at: 4,
	}
	_, err := statement.ExecContext(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("active %s = %v, want context.Canceled", name, err)
	}
	if got := ctx.calls.Load(); got < ctx.at {
		t.Fatalf("active %s used only %d checkpoints, cancellation target was %d",
			name, got, ctx.at)
	}
}

func (c *observedErrContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.observed) })
	return err
}

type cancelOnDoneContext struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

func (c *cancelOnDoneContext) Done() <-chan struct{} {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Done()
}

func TestContextLockBackgroundPathDoesNotAllocate(t *testing.T) {
	var mu databaseLock
	var connectorMu sync.Mutex
	allocs := testing.AllocsPerRun(1_000, func() {
		if err := mutexLockContext(context.Background(), &connectorMu); err != nil {
			panic(err)
		}
		connectorMu.Unlock()
		if err := lockContext(context.Background(), &mu); err != nil {
			panic(err)
		}
		mu.Unlock()
		if err := rlockContext(context.Background(), &mu); err != nil {
			panic(err)
		}
		mu.RUnlock()
	})
	if allocs != 0 {
		t.Fatalf("background catalog lock path allocated %.2f times, want zero", allocs)
	}
}

func TestContendedContextLockReturnsOnCancellation(t *testing.T) {
	var mu databaseLock
	mu.Lock()
	defer mu.Unlock()

	base, cancel := context.WithCancel(context.Background())
	ctx := &observedDoneContext{
		Context: base, observed: make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() {
		done <- lockContext(ctx, &mu)
	}()
	<-ctx.observed
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lockContext = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("contended lock did not return after context cancellation")
	}
}

func TestConnectorConnectReturnsOnCancellationWhileOwnershipLockIsHeld(t *testing.T) {
	raw, err := (Driver{}).OpenConnector(t.TempDir() + "/catalog.vdb")
	if err != nil {
		t.Fatal(err)
	}
	connector := raw.(*dbConnector)
	t.Cleanup(func() {
		if err := connector.Close(); err != nil {
			t.Error(err)
		}
	})

	connector.mu.Lock()
	locked := true
	defer func() {
		if locked {
			connector.mu.Unlock()
		}
	}()

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &observedErrContext{
		Context: base, observed: make(chan struct{}),
	}
	type connectResult struct {
		conn sqldriver.Conn
		err  error
	}
	done := make(chan connectResult, 1)
	go func() {
		connection, connectErr := connector.Connect(ctx)
		done <- connectResult{conn: connection, err: connectErr}
	}()
	// The initial Err check has completed with a live context. Cancellation
	// therefore happens after Connect entered, while the ownership mutex is
	// still unavailable.
	<-ctx.observed
	cancel()

	select {
	case result := <-done:
		if result.conn != nil {
			_ = result.conn.Close()
			t.Fatal("canceled Connect returned a connection")
		}
		if !errors.Is(result.err, context.Canceled) {
			t.Fatalf("Connect = %v, want context.Canceled", result.err)
		}
	case <-time.After(time.Second):
		// Release the lock before failing so a broken implementation cannot
		// strand its goroutine or the connector's writer lease in the test
		// process.
		connector.mu.Unlock()
		locked = false
		result := <-done
		if result.conn != nil {
			_ = result.conn.Close()
		}
		t.Fatal("contended Connect did not return after context cancellation")
	}

	connector.mu.Unlock()
	locked = false
}

func TestExecContextCancellationWhileCatalogLockedPublishesNothing(t *testing.T) {
	connection := directTestConn(t)
	c := connection.(*conn)

	c.db.mu.Lock()
	locked := true
	defer func() {
		if locked {
			c.db.mu.Unlock()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := connection.(sqldriver.ExecerContext).ExecContext(
			ctx,
			`CREATE TABLE canceled (id STRING PRIMARY KEY)`,
			nil,
		)
		done <- err
	}()

	// A result before cancellation means the supposedly blocked acquisition
	// escaped the exclusive catalog lock.
	select {
	case err := <-done:
		t.Fatalf("ExecContext returned before cancellation: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked ExecContext = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked ExecContext did not return promptly after cancellation")
	}

	c.db.mu.Unlock()
	locked = false
	c.db.mu.RLock()
	_, exists := c.db.tables.find("canceled")
	c.db.mu.RUnlock()
	if exists {
		t.Fatal("canceled CREATE TABLE was published after prepublication cancellation")
	}
}

func TestBeginTxCancellationReleasesPartiallyCapturedSnapshots(t *testing.T) {
	connection := directTestConn(t)
	for _, table := range []string{"left_docs", "right_docs"} {
		directExec(t, connection,
			`CREATE TABLE `+table+` (id STRING PRIMARY KEY)`, nil)
		directExec(t, connection,
			`INSERT INTO `+table+` VALUES (?)`,
			[]sqldriver.NamedValue{{
				Ordinal: 1, Value: `{"id":"kept"}`,
			}})
	}

	base, cancel := context.WithCancel(context.Background())
	ctx := &cancelOnDoneContext{
		Context: base,
		cancel:  cancel,
		// lockContext observes Done once. The first table checkpoint is the
		// second observation; cancel at the second table checkpoint, after one
		// durable snapshot lease has been captured.
		remaining: 3,
	}
	transaction, err := connection.(sqldriver.ConnBeginTx).BeginTx(
		ctx, sqldriver.TxOptions{
			Isolation: sqldriver.IsolationLevel(stdsql.LevelRepeatableRead),
		})
	if transaction != nil {
		_ = transaction.Rollback()
		t.Fatal("canceled BeginTx returned a transaction")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("BeginTx = %v, want context.Canceled", err)
	}
	if connection.(*conn).tx != nil {
		t.Fatal("canceled BeginTx was installed on the connection")
	}

	// Table.Close reports outstanding snapshot leases. A clean connection
	// close therefore proves the partially built transaction released the
	// snapshot it captured before observing cancellation.
	if err := connection.Close(); err != nil {
		t.Fatalf("close after canceled BeginTx: %v", err)
	}
}

func TestReadCommittedCanceledRefreshKeepsPriorCutAndClosesStaging(t *testing.T) {
	connection := directTestConn(t)
	for _, table := range []string{"left_docs", "right_docs"} {
		directExec(t, connection,
			`CREATE TABLE `+table+` (id STRING PRIMARY KEY, value STRING)`, nil)
		directExec(t, connection,
			`INSERT INTO `+table+` VALUES (?)`,
			[]sqldriver.NamedValue{{
				Ordinal: 1,
				Value:   `{"id":"kept","value":"old-` + table + `"}`,
			}})
	}

	raw, err := connection.(sqldriver.ConnBeginTx).BeginTx(
		context.Background(), sqldriver.TxOptions{Isolation: 2},
	)
	if err != nil {
		t.Fatal(err)
	}
	transaction := raw.(*tx)
	dependencies := []physicalDependency{
		{name: "left_docs"},
		{name: "right_docs"},
	}
	if err := transaction.refreshStatementCut(
		context.Background(), "left_docs", dependencies, nil,
	); err != nil {
		t.Fatal(err)
	}
	outside := &conn{
		db: transaction.conn.db,
		exec: query.Exec{Options: query.ExecOptions{
			Workers: driverQueryWorkers,
		}},
	}
	defer outside.Close()
	for _, table := range []string{"left_docs", "right_docs"} {
		directExec(t, outside,
			`UPDATE `+table+` SET "$doc" = ? WHERE id = ?`,
			[]sqldriver.NamedValue{
				{Ordinal: 1, Value: `{"id":"kept","value":"new-` + table + `"}`},
				{Ordinal: 2, Value: "kept"},
			})
	}

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &cancelOnNthErrContext{
		Context: base,
		cancel:  cancel,
		// lockContext consumes two Err calls, the first table checkpoint the
		// third, and the second table checkpoint cancels after one staged lease.
		at: 4,
	}
	if err := transaction.refreshStatementCut(
		ctx, "left_docs", dependencies, nil,
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("refresh = %v, want context.Canceled", err)
	}
	if got := ctx.calls.Load(); got != ctx.at {
		t.Fatalf("refresh used %d Err checks, want deterministic cancellation at %d",
			got, ctx.at)
	}
	for name, state := range transaction.tables.all {
		var document []byte
		if err := state.snapshot.RangeRaw(func(_, raw []byte) error {
			var err error
			document, err = durable.AppendRowDocument(
				document[:0], state.snapshot.TypedTupleSchema(), raw,
			)
			return err
		}); err != nil {
			t.Fatalf("active %s snapshot: %v", name, err)
		}
		if !strings.Contains(string(document), `"value":"old-`+name+`"`) {
			t.Fatalf("active %s cut changed after canceled refresh: %s", name, document)
		}
		if state.refreshCaptured {
			t.Fatalf("%s retained a staged-capture marker", name)
		}
		if state.refreshSnapshot != nil {
			_, _, err := state.refreshSnapshot.AppendRaw(nil, []byte(`"kept"`))
			if !errors.Is(err, durable.ErrClosed) {
				t.Fatalf("%s staging snapshot remained leased: %v", name, err)
			}
		}
	}
	// A database/sql caller may choose to ignore a statement error. A clean
	// no-write COMMIT must release both the preserved active cut and staging.
	if err := transaction.Commit(); err != nil {
		t.Fatalf("commit after ignored refresh error: %v", err)
	}
}

func TestReadCommittedCanceledFirstCaptureInstallsNoLazyState(t *testing.T) {
	_, transaction := readCommittedDependencyFixture(t, 2)
	dependencies := []physicalDependency{
		{name: "docs_000"},
		{name: "docs_001"},
	}
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &cancelOnNthErrContext{
		Context: base,
		cancel:  cancel,
		// lockContext consumes two Err calls, the first table checkpoint the
		// third, and the second dependency cancels before its snapshot.
		at: 4,
	}
	if err := transaction.refreshStatementCut(
		ctx, "docs_000", dependencies, nil,
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("refresh = %v, want context.Canceled", err)
	}
	if transaction.tables.len() != 0 {
		t.Fatalf("canceled first capture installed %d table states, want zero",
			transaction.tables.len())
	}
	if len(transaction.refreshStates) != 0 || transaction.refreshStaged.len() != 0 {
		t.Fatalf("canceled first capture retained staging: states=%d staged=%d",
			len(transaction.refreshStates), transaction.refreshStaged.len())
	}
	transaction.conn.db.mu.RLock()
	defer transaction.conn.db.mu.RUnlock()
	for name, table := range transaction.conn.db.tables.all {
		if table.conflicts.activeCount != 0 {
			t.Fatalf("canceled first capture registered conflict clock for %s", name)
		}
	}
}
