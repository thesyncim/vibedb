package driver

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

func TestRunInsertSelectReturningSharesAndTranslatesExactBudget(t *testing.T) {
	_, session := openInsertSelectPublicationSession(t)
	prepared := runtimePrepare(t, session, `
		INSERT INTO publication_probe_target
		SELECT * FROM publication_source ORDER BY id
		RETURNING id, payload, id AS id_copy, payload AS payload_copy`)
	defer prepared.Close()

	segment := appendPublicationDocuments(t, nil,
		`{"id":"alpha","payload":"0123456789abcdef"}`,
		`{"id":"beta","payload":"fedcba9876543210"}`,
	)
	defer segment.Reset()

	const (
		base       = int64(113)
		sourceRoot = int64(47)
	)
	probe := insertSelectIntermediateBudget{limit: -1, used: base + sourceRoot}
	original := query.ExecOptions{IntermediateBytes: 701}
	exec := query.Exec{Options: original}
	cursor, err := runInsertSelectReturning(
		prepared.statement.query, &exec, query.FromSegment(segment),
		&probe, sourceRoot,
	)
	if err != nil {
		t.Fatal(err)
	}
	if rows := queryCursorRows(cursor); rows != 2 {
		t.Fatalf("RETURNING rows = %d, want 2", rows)
	}
	if exec.Options != original {
		t.Fatalf("executor options were not restored: got %+v want %+v", exec.Options, original)
	}
	required := probe.used
	if required <= base {
		t.Fatalf("RETURNING retained charge = %d, want positive", required-base)
	}
	// The exact final account is base plus RETURNING, not base plus the now
	// invalid source root plus RETURNING.
	if required == base+sourceRoot {
		t.Fatalf("RETURNING did not replace source root charge: account=%d", required)
	}
	exec.Release()

	for _, tc := range []struct {
		name  string
		limit int64
		ok    bool
	}{
		{name: "one byte below", limit: required - 1},
		{name: "exact boundary", limit: required, ok: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := insertSelectIntermediateBudget{
				limit: tc.limit, used: base + sourceRoot,
			}
			exec := query.Exec{Options: original}
			got, err := runInsertSelectReturning(
				prepared.statement.query, &exec, query.FromSegment(segment),
				&budget, sourceRoot,
			)
			defer exec.Release()
			if tc.ok {
				rows := queryCursorRows(got)
				if err != nil || rows != 2 || budget.used != required {
					t.Fatalf("exact boundary = rows %d, budget %d, error %v; want 2/%d/nil",
						rows, budget.used, err, required)
				}
			} else {
				var intermediate *query.IntermediateBudgetError
				if !errors.Is(err, query.ErrIntermediateBudget) ||
					!errors.As(err, &intermediate) {
					t.Fatalf("below boundary = %T %v, want IntermediateBudgetError", err, err)
				}
				if intermediate.Resource != insertSelectIntermediateResource ||
					intermediate.Bytes != required || intermediate.Limit != tc.limit {
					t.Fatalf("translated budget = %+v, want resource %q bytes %d limit %d",
						intermediate, insertSelectIntermediateResource, required, tc.limit)
				}
			}
			if exec.Options != original {
				t.Fatalf("executor options after %s = %+v, want %+v", tc.name, exec.Options, original)
			}
		})
	}

	returningBytes := required - base
	if returningBytes <= 1 {
		t.Fatalf("RETURNING retained bytes = %d, want > 1", returningBytes)
	}
	t.Run("result bytes win equal boundary", func(t *testing.T) {
		limit := returningBytes - 1
		budget := insertSelectIntermediateBudget{
			limit: base + limit, used: base + sourceRoot,
		}
		options := query.ExecOptions{
			IntermediateBytes: 701,
			ResultBytes:       limit,
		}
		exec := query.Exec{Options: options}
		_, err := runInsertSelectReturning(
			prepared.statement.query, &exec, query.FromSegment(segment),
			&budget, sourceRoot,
		)
		defer exec.Release()
		var resultBudget *query.ResultBudgetError
		if !errors.Is(err, query.ErrResultBudget) ||
			!errors.As(err, &resultBudget) ||
			resultBudget.Bytes != returningBytes ||
			resultBudget.ByteLimit != limit {
			t.Fatalf("equal byte boundary = %T %+v, want ResultBudgetError %d/%d",
				err, resultBudget, returningBytes, limit)
		}
		if exec.Options != options {
			t.Fatalf("options after equal boundary = %+v, want %+v", exec.Options, options)
		}
	})

	t.Run("result rows remain caller visible", func(t *testing.T) {
		budget := insertSelectIntermediateBudget{
			limit: required, used: base + sourceRoot,
		}
		options := query.ExecOptions{
			IntermediateBytes: 701,
			ResultRows:        1,
		}
		exec := query.Exec{Options: options}
		_, err := runInsertSelectReturning(
			prepared.statement.query, &exec, query.FromSegment(segment),
			&budget, sourceRoot,
		)
		defer exec.Release()
		var resultBudget *query.ResultBudgetError
		if !errors.Is(err, query.ErrResultBudget) ||
			!errors.As(err, &resultBudget) ||
			resultBudget.Rows != 2 || resultBudget.RowLimit != 1 {
			t.Fatalf("row boundary = %T %+v, want ResultBudgetError 2/1",
				err, resultBudget)
		}
		if exec.Options != options {
			t.Fatalf("options after row boundary = %+v, want %+v", exec.Options, options)
		}
	})

	t.Run("zero remainder invalidates source result", func(t *testing.T) {
		budget := insertSelectIntermediateBudget{
			limit: base, used: base + sourceRoot,
		}
		exec := query.Exec{Options: original}
		_, err := runInsertSelectReturning(
			prepared.statement.query, &exec, query.FromSegment(segment),
			&budget, sourceRoot,
		)
		defer exec.Release()
		var intermediate *query.IntermediateBudgetError
		if !errors.As(err, &intermediate) ||
			intermediate.Resource != insertSelectIntermediateResource ||
			intermediate.Limit != base || intermediate.Bytes <= base {
			t.Fatalf("zero remainder = %T %+v, want translated refusal above %d",
				err, intermediate, base)
		}
		if exec.Result.RowCount != 0 || exec.Result.RetainedBytes() != 0 {
			t.Fatalf("zero-remainder failure exposed source/result = rows %d bytes %d",
				exec.Result.RowCount, exec.Result.RetainedBytes())
		}
		if exec.Options != original {
			t.Fatalf("options after zero remainder = %+v, want %+v", exec.Options, original)
		}
	})
}

func TestInsertSelectReturningPublicationBudgetIsAtomic(t *testing.T) {
	// A streamed RETURNING is projected in bounded chunks and has no
	// statement-wide budget; this pins the statement-local accounting.
	pinStatementLocalInsertSelect(t)
	for _, transaction := range []bool{false, true} {
		name := "autocommit"
		if transaction {
			name = "transaction"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			_, session := openInsertSelectPublicationSession(t)
			target := "publication_auto_target"
			if transaction {
				target = "publication_tx_target"
			}
			prepared := runtimePrepare(t, session, fmt.Sprintf(`
				INSERT INTO %s
				SELECT * FROM publication_source ORDER BY id
				RETURNING id, payload, id AS id_copy, payload AS payload_copy`, target))
			defer prepared.Close()

			required := probeInsertSelectReturningBudget(t, session, prepared, transaction)
			if required < 2 {
				t.Fatalf("required budget = %d, want >= 2", required)
			}
			if err := session.SetIntermediateLimit(required - 1); err != nil {
				t.Fatal(err)
			}
			if transaction {
				if err := session.Begin(ctx, TxOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			var returned Cursor
			err := prepared.QueryInto(ctx, nil, &returned)
			var intermediate *query.IntermediateBudgetError
			if !errors.Is(err, query.ErrIntermediateBudget) ||
				!errors.As(err, &intermediate) {
				t.Fatalf("one-byte-below execution = %T %v, want IntermediateBudgetError", err, err)
			}
			if intermediate.Resource != insertSelectIntermediateResource ||
				intermediate.Bytes != required || intermediate.Limit != required-1 {
				t.Fatalf("publication budget = %+v, want resource %q bytes %d limit %d",
					intermediate, insertSelectIntermediateResource, required, required-1)
			}
			if transaction {
				state := session.conn.tx.tables.get(target)
				if state == nil || state.writes.count() != 0 ||
					state.stagedBytes != 0 {
					t.Fatalf("failed RETURNING changed transaction overlay: %+v", state)
				}
				if err := session.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
			}
			assertPublicationTargetCount(t, session, target, 0)
		})
	}
}

func TestTransactionInsertSelectStagesExactNativeRecordSize(t *testing.T) {
	document := []byte(`{"id":"native","payload":"record"}`)
	key := "\x01native"
	tape := make([]vibejson.IndexEntry, 7)
	txRecord := int64(unsafe.Sizeof(stagedTxMutation{}))
	seedRecord := int64(unsafe.Sizeof(seedDocument{}))
	want := int64(len(document)+len(key)) +
		int64(len(tape))*int64(unsafe.Sizeof(vibejson.IndexEntry{})) +
		txRecord + int64(unsafe.Sizeof(vibejson.Index{}))
	got := insertSelectStagedRowBytesFor(document, key, tape, txRecord)
	if got != want {
		t.Fatalf("native transaction staging charge = %d, want %d", got, want)
	}
	seed := insertSelectStagedRowBytesFor(document, key, tape, seedRecord)
	if got-seed != txRecord-seedRecord {
		t.Fatalf("transaction/seed charge delta = %d, want native record delta %d (tx=%d seed=%d)",
			got-seed, txRecord-seedRecord, txRecord, seedRecord)
	}

	ctx := context.Background()
	_, session := openInsertSelectPublicationSession(t)
	prepared := runtimePrepare(t, session, `
		INSERT INTO publication_tx_target
		SELECT * FROM publication_source ORDER BY id`)
	defer prepared.Close()
	if err := session.SetIntermediateLimit(-1); err != nil {
		t.Fatal(err)
	}
	if err := session.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	tx := session.conn.tx
	if err := tx.beginMutationStatement(
		ctx, prepared.statement.mutation, prepared.statement,
	); err != nil {
		t.Fatal(err)
	}
	state := tx.tables.get("publication_tx_target")
	var account insertSelectStageAccount
	staged, err := tx.stageInsertSelect(
		ctx, prepared.statement.mutation, nil, state,
		prepared.statement.insertSource, nil, &account, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(staged) != 2 || !account.active {
		t.Fatalf("probe staged/account = %d/%+v, want 2/active", len(staged), account)
	}
	exact := account.budget.used
	if err := session.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := session.SetIntermediateLimit(exact - 1); err != nil {
		t.Fatal(err)
	}
	if err := session.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := session.conn.tx.beginMutationStatement(
		ctx, prepared.statement.mutation, prepared.statement,
	); err != nil {
		t.Fatal(err)
	}
	var below insertSelectStageAccount
	_, err = session.conn.tx.stageInsertSelect(
		ctx, prepared.statement.mutation, nil,
		session.conn.tx.tables.get("publication_tx_target"),
		prepared.statement.insertSource, nil, &below, nil,
	)
	var intermediate *query.IntermediateBudgetError
	if !errors.As(err, &intermediate) || intermediate.Bytes != exact ||
		intermediate.Limit != exact-1 {
		t.Fatalf("native record boundary = %T %+v, want bytes %d limit %d",
			err, intermediate, exact, exact-1)
	}
	if state := session.conn.tx.tables.get("publication_tx_target"); state.writes.count() != 0 || state.stagedBytes != 0 {
		t.Fatalf("failed native staging changed overlay: %+v", state)
	}
	if err := session.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func openInsertSelectPublicationSession(tb *testing.T) (*Database, *Session) {
	tb.Helper()
	database, session := openRuntimeSession(tb)
	for _, statement := range []string{
		`CREATE TABLE publication_source (id STRING PRIMARY KEY, payload STRING)`,
		`CREATE TABLE publication_probe_target (id STRING PRIMARY KEY, payload STRING)`,
		`CREATE TABLE publication_auto_target (id STRING PRIMARY KEY, payload STRING)`,
		`CREATE TABLE publication_tx_target (id STRING PRIMARY KEY, payload STRING)`,
		`INSERT INTO publication_source VALUES
			('{"id":"alpha","payload":"0123456789abcdef"}'),
			('{"id":"beta","payload":"fedcba9876543210"}')`,
	} {
		prepared := runtimePrepare(tb, session, statement)
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			prepared.Close()
			tb.Fatalf("setup %q: %v", statement, err)
		}
		if err := prepared.Close(); err != nil {
			tb.Fatal(err)
		}
	}
	return database, session
}

func probeInsertSelectReturningBudget(
	tb *testing.T,
	session *Session,
	prepared *Prepared,
	transaction bool,
) int64 {
	tb.Helper()
	ctx := context.Background()
	if err := session.SetIntermediateLimit(-1); err != nil {
		tb.Fatal(err)
	}
	if transaction {
		if err := session.Begin(ctx, TxOptions{}); err != nil {
			tb.Fatal(err)
		}
		tx := session.conn.tx
		if err := tx.beginMutationStatement(
			ctx, prepared.statement.mutation, prepared.statement,
		); err != nil {
			tb.Fatal(err)
		}
		state := tx.tables.get(prepared.statement.mutation.Table())
		var account insertSelectStageAccount
		staged, err := tx.stageInsertSelect(
			ctx, prepared.statement.mutation, nil, state,
			prepared.statement.insertSource, nil, &account, nil,
		)
		if err != nil {
			tb.Fatal(err)
		}
		if len(staged) == 0 || !account.active {
			tb.Fatalf("transaction probe staged/account = %d/%+v", len(staged), account)
		}
		if _, err := runInsertSelectReturning(
			prepared.statement.query, &session.conn.exec,
			query.FromSegment(&session.conn.pointDocs),
			&account.budget, account.sourceRootBytes,
		); err != nil {
			tb.Fatal(err)
		}
		required := account.budget.used
		if err := session.Rollback(ctx); err != nil {
			tb.Fatal(err)
		}
		return required
	}

	c := session.conn
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	cursor, sourceRetained, err := c.runInsertSourceLocked(
		ctx, prepared.statement.insertSource, nil,
	)
	if err != nil {
		tb.Fatal(err)
	}
	budget, err := newInsertSelectIntermediateBudget(c.exec.Options, sourceRetained)
	if err != nil {
		tb.Fatal(err)
	}
	sourceRoot := c.exec.Result.RetainedBytes()
	c.pointDocs.Reset()
	c.insertKeyRaw = c.insertKeyRaw[:0]
	target := c.db.tables.get(prepared.statement.mutation.Table())
	limits, err := target.mutationLimits()
	if err != nil {
		tb.Fatal(err)
	}
	rows := 0
	for cursor.Next() {
		document := cursor.Cell(0).Payload()
		if err := validateDocumentWithIntermediateBudget(
			target.schema, document, limits.MaxDocumentBytes,
			&c.insertTape, &budget,
		); err != nil {
			tb.Fatal(err)
		}
		var key string
		var keyCharge int64
		c.insertKeyRaw, key, keyCharge, err = appendDocumentKeyBudgeted(
			c.insertKeyRaw, document, target.meta.PrimaryKey,
			target.primary, limits.MaxKeyBytes, &budget,
		)
		if err != nil {
			tb.Fatal(err)
		}
		_ = keyCharge
		if err := budget.admit(insertSelectStagedRowBytesFor(
			document, key, c.insertTape,
			int64(unsafe.Sizeof(seedDocument{})),
		)); err != nil {
			tb.Fatal(err)
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			tb.Fatal(err)
		}
		rows++
	}
	if rows != 2 {
		tb.Fatalf("autocommit probe rows = %d, want 2", rows)
	}
	if _, err := runInsertSelectReturning(
		prepared.statement.query, &c.exec, query.FromSegment(&c.pointDocs),
		&budget, sourceRoot,
	); err != nil {
		tb.Fatal(err)
	}
	return budget.used
}

func assertPublicationTargetCount(
	tb *testing.T,
	session *Session,
	target string,
	want int64,
) {
	tb.Helper()
	prepared := runtimePrepare(tb, session, `SELECT count(*) FROM `+target)
	defer prepared.Close()
	cursor, err := prepared.Query(context.Background(), nil)
	if err != nil {
		tb.Fatal(err)
	}
	if !cursor.Next() {
		tb.Fatal("missing target count")
	}
	got, ok := cursor.Cell(0).Int64()
	if !ok || got != want {
		tb.Fatalf("%s count = %d/%t, want %d", target, got, ok, want)
	}
	if err := cursor.Close(); err != nil {
		tb.Fatal(err)
	}
}

func queryCursorRows(cursor query.Cursor) int {
	rows := 0
	for cursor.Next() {
		rows++
	}
	return rows
}

func appendPublicationDocuments(
	tb testing.TB,
	dst *store.Segment,
	documents ...string,
) *store.Segment {
	tb.Helper()
	if dst == nil {
		dst = &store.Segment{}
	}
	for _, document := range documents {
		if _, err := dst.Append([]byte(document)); err != nil {
			tb.Fatal(err)
		}
	}
	return dst
}
