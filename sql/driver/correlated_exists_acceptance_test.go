package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

const correlatedExistsDriverSQL = `
	SELECT o.id
	FROM ce_outer AS o
	WHERE EXISTS (
		SELECT 1
		FROM ce_inner AS i
		WHERE i.match_key = o.match_key
		  AND i.active = ?
	)
	ORDER BY o.id`

func seedCorrelatedExistsDriver(t testing.TB, db *stdsql.DB) {
	t.Helper()
	for _, statement := range []string{
		`CREATE TABLE ce_outer (` +
			`id STRING PRIMARY KEY, match_key STRING, region STRING, enabled BOOL)`,
		`CREATE INDEX ce_outer_match_exact ON ce_outer (match_key)`,
		`CREATE TABLE ce_inner (` +
			`id STRING PRIMARY KEY, match_key STRING, active BOOL, region STRING, owner STRING)`,
		`CREATE TABLE ce_nested (id STRING PRIMARY KEY, owner STRING)`,
		`INSERT INTO ce_outer VALUES ` +
			`('{"id":"a_dup","match_key":"x","region":"north","enabled":true}'),` +
			`('{"id":"b_filtered","match_key":"y","region":"south","enabled":true}'),` +
			`('{"id":"c_local_reject","match_key":"z","region":"west","enabled":false}'),` +
			`('{"id":"d_null","match_key":null,"region":"north","enabled":true}'),` +
			`('{"id":"e_missing","region":"north","enabled":true}'),` +
			`('{"id":"f_empty","match_key":"none","region":"north","enabled":true}')`,
		`INSERT INTO ce_inner VALUES ` +
			`('{"id":"i1","match_key":"x","active":true,"region":"north","owner":"a_dup"}'),` +
			`('{"id":"i2","match_key":"x","active":true,"region":"north","owner":"a_dup"}'),` +
			`('{"id":"i3","match_key":"y","active":true,"region":"south","owner":"b_filtered"}'),` +
			`('{"id":"i4","match_key":"z","active":false,"region":"west","owner":"c_local_reject"}'),` +
			`('{"id":"i5","match_key":null,"active":true,"region":"north","owner":"d_null"}')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func correlatedExistsDriverIDs(
	t testing.TB,
	q interface {
		Query(query string, args ...any) (*stdsql.Rows, error)
	},
	statement string,
	args ...any,
) []string {
	t.Helper()
	rows, err := q.Query(statement, args...)
	if err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := rows.Close(); closeErr != nil {
				t.Errorf("close rows after test failure: %v", closeErr)
			}
		}
	}()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	return ids
}

func correlatedExistsPreparedIDs(
	t testing.TB,
	statement *stdsql.Stmt,
	args ...any,
) []string {
	t.Helper()
	rows, err := statement.Query(args...)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := rows.Close(); closeErr != nil {
				t.Errorf("close prepared rows after test failure: %v", closeErr)
			}
		}
	}()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	return ids
}

func TestCorrelatedExistsAutocommitPreparedAndThreeValuedSemantics(t *testing.T) {
	db := openTestDB(t)
	seedCorrelatedExistsDriver(t, db)

	tests := []struct {
		name      string
		statement string
		want      []string
	}{
		{
			name: "exists local filter and duplicate inner keys",
			statement: `SELECT o.id FROM ce_outer AS o WHERE EXISTS (` +
				`SELECT 1 FROM ce_inner AS i ` +
				`WHERE i.match_key = o.match_key AND i.active = TRUE) ORDER BY o.id`,
			want: []string{"a_dup", "b_filtered"},
		},
		{
			name: "not exists keeps null missing and unmatched keys",
			statement: `SELECT o.id FROM ce_outer AS o WHERE NOT EXISTS (` +
				`SELECT 1 FROM ce_inner AS i ` +
				`WHERE i.match_key = o.match_key AND i.active = TRUE) ORDER BY o.id`,
			want: []string{"c_local_reject", "d_null", "e_missing", "f_empty"},
		},
		{
			name: "empty filtered child",
			statement: `SELECT o.id FROM ce_outer AS o WHERE EXISTS (` +
				`SELECT 1 FROM ce_inner AS i ` +
				`WHERE i.match_key = o.match_key AND i.region = 'absent') ORDER BY o.id`,
		},
		{
			name: "anti join over empty filtered child",
			statement: `SELECT o.id FROM ce_outer AS o WHERE NOT EXISTS (` +
				`SELECT 1 FROM ce_inner AS i ` +
				`WHERE i.match_key = o.match_key AND i.region = 'absent') ORDER BY o.id`,
			want: []string{
				"a_dup", "b_filtered", "c_local_reject", "d_null", "e_missing", "f_empty",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := correlatedExistsDriverIDs(t, db, test.statement); !slices.Equal(got, test.want) {
				t.Fatalf("ids = %v, want %v", got, test.want)
			}
		})
	}

	prepared, err := db.Prepare(correlatedExistsDriverSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	for _, run := range []struct {
		active bool
		want   []string
	}{
		{true, []string{"a_dup", "b_filtered"}},
		{false, []string{"c_local_reject"}},
		{true, []string{"a_dup", "b_filtered"}},
	} {
		if got := correlatedExistsPreparedIDs(t, prepared, run.active); !slices.Equal(got, run.want) {
			t.Fatalf("prepared active=%t ids = %v, want %v", run.active, got, run.want)
		}
	}

	antiPrepared, err := db.Prepare(strings.Replace(
		correlatedExistsDriverSQL, "WHERE EXISTS (", "WHERE NOT EXISTS (", 1))
	if err != nil {
		t.Fatal(err)
	}
	defer antiPrepared.Close()
	for _, run := range []struct {
		active bool
		want   []string
	}{
		{true, []string{"c_local_reject", "d_null", "e_missing", "f_empty"}},
		{false, []string{"a_dup", "b_filtered", "d_null", "e_missing", "f_empty"}},
	} {
		if got := correlatedExistsPreparedIDs(t, antiPrepared, run.active); !slices.Equal(got, run.want) {
			t.Fatalf("prepared NOT EXISTS active=%t ids = %v, want %v", run.active, got, run.want)
		}
	}
}

func TestCorrelatedExistsTransactionUsesBeginSnapshotAndPendingInnerWrites(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	seedCorrelatedExistsDriver(t, db)
	prepared, err := db.Prepare(correlatedExistsDriverSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()

	tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
		Isolation: stdsql.LevelRepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := db.Exec(`INSERT INTO ce_outer VALUES (` +
		`'{"id":"outside_outer","match_key":"x","region":"north","enabled":true}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ce_inner VALUES (` +
		`'{"id":"outside_inner","match_key":"none","active":true,"region":"north"}')`); err != nil {
		t.Fatal(err)
	}

	txPrepared := tx.Stmt(prepared)
	defer txPrepared.Close()
	if got, want := correlatedExistsPreparedIDs(t, txPrepared, true),
		[]string{"a_dup", "b_filtered"}; !slices.Equal(got, want) {
		t.Fatalf("BEGIN snapshot ids = %v, want %v", got, want)
	}
	if _, err := tx.Exec(`INSERT INTO ce_inner VALUES (` +
		`'{"id":"pending_inner","match_key":"none","active":true,"region":"north"}')`); err != nil {
		t.Fatal(err)
	}
	if got, want := correlatedExistsPreparedIDs(t, txPrepared, true),
		[]string{"a_dup", "b_filtered", "f_empty"}; !slices.Equal(got, want) {
		t.Fatalf("read-your-writes ids = %v, want %v", got, want)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	if got, want := correlatedExistsPreparedIDs(t, prepared, true),
		[]string{"a_dup", "b_filtered", "f_empty", "outside_outer"}; !slices.Equal(got, want) {
		t.Fatalf("post-rollback autocommit ids = %v, want %v", got, want)
	}
}

func TestCorrelatedExistsPreparedDependencyDropFailsBeforeScanning(t *testing.T) {
	db := openTestDB(t)
	seedCorrelatedExistsDriver(t, db)
	const source = `SELECT o.id FROM ce_outer AS o WHERE EXISTS (` +
		`SELECT 1 FROM ce_inner AS i WHERE i.match_key = o.match_key)`
	prepared, err := db.Prepare(source)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if rows, err := prepared.Query(); err != nil {
		t.Fatal(err)
	} else if closeErr := rows.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if _, err := db.Exec(`DROP TABLE ce_inner`); err != nil {
		t.Fatal(err)
	}
	rows, err := prepared.Query()
	if rows != nil {
		_ = rows.Close()
		t.Fatal("dropped correlated dependency published a cursor")
	}
	if !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("dropped dependency = %T %v, want ErrTableNotFound", err, err)
	}
	var positioned interface{ Position() int }
	if !errors.As(err, &positioned) || positioned.Position() != strings.Index(source, "ce_inner") {
		t.Fatalf("dropped dependency position = %T %v, want byte %d",
			err, err, strings.Index(source, "ce_inner"))
	}
	if got := correlatedExistsDriverIDs(t, db,
		`SELECT id FROM ce_outer ORDER BY id`); len(got) != 6 {
		t.Fatalf("connection was not reusable after dropped dependency: %v", got)
	}
}

func TestCorrelatedExistsContainerKeysRejectUndefinedJSONEquality(t *testing.T) {
	db := openTestDB(t)
	for _, statement := range []string{
		`CREATE TABLE ce_value_outer (id STRING PRIMARY KEY, match_key ANY)`,
		`CREATE INDEX ce_value_outer_match ON ce_value_outer (match_key)`,
		`CREATE TABLE ce_value_inner (id STRING PRIMARY KEY, match_key ANY)`,
		`INSERT INTO ce_value_outer VALUES ('{"id":"outer","match_key":[1,2]}')`,
		`INSERT INTO ce_value_inner VALUES ('{"id":"inner","match_key":[1,2]}')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exists := `SELECT o.id FROM ce_value_outer AS o WHERE EXISTS (` +
		`SELECT 1 FROM ce_value_inner AS i WHERE i.match_key = o.match_key) ORDER BY o.id`
	anti := `SELECT o.id FROM ce_value_outer AS o WHERE NOT EXISTS (` +
		`SELECT 1 FROM ce_value_inner AS i WHERE i.match_key = o.match_key) ORDER BY o.id`
	for _, source := range []string{exists, anti} {
		rows, err := db.Query(source)
		if rows != nil {
			_ = rows.Close()
		}
		var undefined *sqlast.UndefinedOperatorError
		if !errors.As(err, &undefined) || undefined.Left != "json" ||
			undefined.Operator != "=" || undefined.Right != "json" ||
			undefined.Unpositioned || undefined.Pos != strings.Index(source, "=") {
			t.Fatalf("error = %T %+v", err, undefined)
		}
	}
	if got := correlatedExistsDriverIDs(t, db,
		`SELECT id FROM ce_value_outer WHERE id = 'outer'`); !slices.Equal(got, []string{"outer"}) {
		t.Fatalf("connection reuse rows = %v, want [outer]", got)
	}
}

func TestCorrelatedExistsPreCanceledExecutionPublishesNoCursorAndReuses(t *testing.T) {
	database, session := openRuntimeSession(t)
	defer database.Close()
	defer session.Close()
	for _, statement := range []string{
		`CREATE TABLE ce_cancel_outer (id STRING PRIMARY KEY, match_key STRING)`,
		`CREATE TABLE ce_cancel_inner (id STRING PRIMARY KEY, match_key STRING)`,
		`INSERT INTO ce_cancel_outer VALUES ` +
			`('{"id":"a","match_key":"x"}'),('{"id":"b","match_key":"none"}')`,
		`INSERT INTO ce_cancel_inner VALUES ('{"id":"i","match_key":"x"}')`,
	} {
		correlatedExistsRuntimeExec(t, session, statement, nil)
	}
	prepared := correlatedExistsRuntimePrepare(t, session, `
		SELECT o.id FROM ce_cancel_outer AS o WHERE EXISTS (
			SELECT 1 FROM ce_cancel_inner AS i
			WHERE i.match_key = o.match_key
		) ORDER BY o.id`)
	var cancel query.CancelFlag
	if err := session.SetCancelFlag(&cancel); err != nil {
		t.Fatal(err)
	}
	cancel.Cancel()
	cursor, err := prepared.Query(context.Background(), nil)
	if cursor != nil {
		_ = cursor.Close()
		t.Fatal("pre-canceled correlated EXISTS published a cursor")
	}
	if !errors.Is(err, query.ErrCanceled) {
		t.Fatalf("pre-canceled execution = %T %v, want ErrCanceled", err, err)
	}
	if session.State() != SessionIdle {
		t.Fatalf("pre-canceled autocommit state = %s, want idle", session.State())
	}

	cancel.Reset()
	cursor, err = prepared.Query(context.Background(), nil)
	if err != nil {
		t.Fatalf("execution after CancelFlag.Reset: %v", err)
	}
	rows := 0
	for cursor.Next() {
		rows++
	}
	if rows != 1 {
		_ = cursor.Close()
		t.Fatalf("execution after reset returned %d rows, want 1", rows)
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if err := session.SetCancelFlag(nil); err != nil {
		t.Fatal(err)
	}
}

func TestCorrelatedExistsOneByteShortWorkBudgetPublishesNoCursorAndReuses(t *testing.T) {
	database, session := openRuntimeSession(t)
	// This test is about the row executor and its indexes.
	session.conn.exec.Options.RowExecutor = true
	defer database.Close()
	defer session.Close()
	for _, statement := range []string{
		`CREATE TABLE ce_budget_outer (id STRING PRIMARY KEY, match_key STRING)`,
		`CREATE TABLE ce_budget_inner (id STRING PRIMARY KEY, match_key STRING)`,
	} {
		correlatedExistsRuntimeExec(t, session, statement, nil)
	}
	const padding = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" +
		"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
	insertRows := func(table, prefix string, rows, keys int) {
		t.Helper()
		for base := 0; base < rows; base += 64 {
			end := min(base+64, rows)
			var statement strings.Builder
			statement.Grow((end - base) * 160)
			statement.WriteString("INSERT INTO ")
			statement.WriteString(table)
			statement.WriteString(" VALUES ")
			for i := base; i < end; i++ {
				if i != base {
					statement.WriteByte(',')
				}
				statement.WriteString("('")
				_, _ = fmt.Fprintf(&statement,
					`{"id":"%s-%04d","match_key":"key-%04d-%s"}`,
					prefix, i, i%keys, padding,
				)
				statement.WriteString("')")
			}
			correlatedExistsRuntimeExec(t, session, statement.String(), nil)
		}
	}
	insertRows("ce_budget_outer", "outer", 512, 512)
	insertRows("ce_budget_inner", "inner", 1024, 512)

	prepared := correlatedExistsRuntimePrepare(t, session, `
		SELECT o.id FROM ce_budget_outer AS o WHERE EXISTS (
			SELECT 1 FROM ce_budget_inner AS i
			WHERE i.match_key = o.match_key
		)`)
	const minimum = int64(64 << 10)
	attempt := func(limit int64) (bool, *query.WorkBudgetError) {
		t.Helper()
		if err := session.SetMemoryLimit(limit); err != nil {
			t.Fatalf("set work-memory limit %d: %v", limit, err)
		}
		cursor, err := prepared.Query(context.Background(), nil)
		if err == nil {
			if cursor == nil {
				t.Fatal("successful budget calibration returned a nil cursor")
			}
			rows := 0
			for cursor.Next() {
				rows++
			}
			if closeErr := cursor.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if rows != 512 {
				t.Fatalf("budget calibration rows = %d, want 512", rows)
			}
			return true, nil
		}
		if cursor != nil {
			_ = cursor.Close()
			t.Fatal("work-budget calibration failure published a cursor")
		}
		var budgetErr *query.WorkBudgetError
		if !errors.Is(err, query.ErrWorkBudget) || !errors.As(err, &budgetErr) {
			t.Fatalf("budget calibration = %T %v, want WorkBudgetError", err, err)
		}
		// Nested durable operators report the exact admission's remaining
		// sub-budget, not necessarily the session-wide ceiling. The refusal must
		// still prove that its requested bytes exceed its own local limit.
		if budgetErr.Bytes <= budgetErr.Limit {
			t.Fatalf("budget calibration error = %+v, want bytes above local limit",
				budgetErr)
		}
		if session.State() != SessionIdle {
			t.Fatalf("budget calibration state = %s, want idle", session.State())
		}
		return false, budgetErr
	}
	if ok, _ := attempt(minimum); ok {
		t.Fatalf("correlated fixture fit in minimum work-memory limit %d", minimum)
	}
	low, high := minimum, int64(64<<20)
	if ok, budgetErr := attempt(high); !ok {
		t.Fatalf("correlated fixture exceeded bounded calibration ceiling %d: %+v",
			high, budgetErr)
	}
	for high-low > 1 {
		mid := low + (high-low)/2
		ok, budgetErr := attempt(mid)
		if ok {
			high = mid
			continue
		}
		low = mid
		// The typed refusal proves every smaller limit below Bytes fails at
		// this same admission, so skip that already-proved interval.
		if proved := budgetErr.Bytes - 1; proved > low && proved < high {
			low = proved
		}
	}
	exact := high

	if err := session.SetMemoryLimit(exact - 1); err != nil {
		t.Fatal(err)
	}
	cursor, err := prepared.Query(context.Background(), nil)
	if cursor != nil {
		_ = cursor.Close()
		t.Fatal("one-byte-short correlated execution published a cursor")
	}
	var budgetErr *query.WorkBudgetError
	if !errors.Is(err, query.ErrWorkBudget) || !errors.As(err, &budgetErr) ||
		budgetErr.Bytes <= budgetErr.Limit {
		t.Fatalf("one-byte-short execution = %T %+v, want a typed local refusal",
			err, budgetErr)
	}
	if session.State() != SessionIdle {
		t.Fatalf("one-byte-short state = %s, want idle", session.State())
	}

	if err := session.SetMemoryLimit(exact); err != nil {
		t.Fatal(err)
	}
	cursor, err = prepared.Query(context.Background(), nil)
	if err != nil || cursor == nil {
		t.Fatalf("raised-limit reuse cursor/error = (%v, %v)", cursor, err)
	}
	rows := 0
	for cursor.Next() {
		rows++
	}
	if closeErr := cursor.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if rows != 512 {
		t.Fatalf("raised-limit reuse rows = %d, want 512", rows)
	}
}

// Correlated EXISTS shapes that are not a provable equality semi-join run
// once per outer row with PostgreSQL results.
func TestCorrelatedExistsUnprovedShapesRunPerRow(t *testing.T) {
	db := openTestDB(t)
	seedCorrelatedExistsDriver(t, db)
	if _, err := db.Exec(`INSERT INTO ce_nested VALUES ('{"id":"n1","owner":"i3"}')`); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		source string
		want   []string
	}{
		{
			name: "correlation below OR",
			source: `SELECT o.id FROM ce_outer AS o WHERE o.enabled = FALSE OR EXISTS (` +
				`SELECT 1 FROM ce_inner AS i WHERE i.match_key = o.match_key AND i.active = TRUE) ORDER BY o.id`,
			want: []string{"a_dup", "b_filtered", "c_local_reject"},
		},
		{
			name: "nested predicate subquery",
			source: `SELECT o.id FROM ce_outer AS o WHERE EXISTS (` +
				`SELECT 1 FROM ce_inner AS i WHERE i.match_key = o.match_key AND EXISTS (` +
				`SELECT 1 FROM ce_nested AS n WHERE n.owner = i.id)) ORDER BY o.id`,
			want: []string{"b_filtered"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := correlatedExistsDriverIDs(t, db, test.source)
			if strings.Join(got, ",") != strings.Join(test.want, ",") {
				t.Fatalf("ids = %v, want %v", got, test.want)
			}
		})
	}
}

func TestCorrelatedExistsUnsupportedShapesAreTypedAndPositioned(t *testing.T) {
	db := openTestDB(t)
	seedCorrelatedExistsDriver(t, db)
	tests := []struct {
		name   string
		source string
		marker string
		last   bool
	}{
		{
			name: "correlated predicate in JOIN ON",
			source: `SELECT o.id FROM ce_outer AS o JOIN ce_inner AS i ON EXISTS (` +
				`SELECT 1 FROM ce_nested AS n WHERE n.owner = o.id)`,
			marker: "EXISTS",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := db.Prepare(test.source)
			if prepared != nil {
				_ = prepared.Close()
				t.Fatal("unsupported correlated shape prepared")
			}
			var unsupported *sqlast.FeatureNotSupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("error = %T %v, want FeatureNotSupportedError", err, err)
			}
			want := strings.Index(test.source, test.marker)
			if test.last {
				want = strings.LastIndex(test.source, test.marker)
			}
			if unsupported.Pos != want {
				t.Fatalf("position = %d, want %d at %q: %v",
					unsupported.Pos, want, test.marker, unsupported)
			}
		})
	}
}
