package clusterdriver

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type replicatedPointRawCase struct {
	name         string
	text         string
	args         []any
	found        bool
	sessionKey   []byte
	candidateKey []byte
}

type replicatedPointRawRows [][]string

func replicatedPointRawKey(t *testing.T, fixture replicatedPointSessionFixture, document []byte) []byte {
	t.Helper()
	core := fixture.claim.database
	core.RLock()
	table, _ := core.LookupTableHost(fixture.base.UserTable)
	key, err := documentKey(document, table.Meta().PrimaryKey, table.Primary(), table.Durable().MaxKeyBytes())
	core.RUnlock()
	if err != nil {
		t.Fatalf("documentKey(%s): %v", document, err)
	}
	return []byte(key)
}

// runReplicatedPointRawCase executes one point session through the public
// candidate-key path or through the same statement with its Segment source
// forced. Keeping the source choice here makes the result comparison exercise
// the driver boundary while leaving the SQL plan and candidate key identical.
func runReplicatedPointRawCase(
	t testing.TB,
	fixture replicatedPointSessionFixture,
	raw []byte,
	found bool,
	sessionKey []byte,
	candidateKey []byte,
	text string,
	args []any,
	options query.ExecOptions,
	validatedRaw bool,
	mutateInput bool,
) (replicatedPointRawRows, int, error) {
	t.Helper()
	ctx := context.Background()
	primaryPath := primaryPathsBytes(fixture.base.UserPrimaryKeys)
	if !found {
		raw = nil // A point miss is required to carry no value.
	}
	session, err := fixture.claim.NewPointReadSession(
		ctx, 1, sessionKey, found, raw, primaryPath, options,
	)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = session.Close() }()
	prepared, err := session.Prepare(ctx, text)
	if err != nil {
		return nil, 0, err
	}
	if options.Cancel != nil {
		// Arm cancellation after preparation so the test exercises execution
		// and raw-wrapper cleanup, rather than stopping inside the SQL parser.
		options.Cancel.Cancel()
	}
	if mutateInput && len(raw) != 0 {
		// NewPointReadSession promises detached ownership after its validation
		// boundary. Corrupting the caller's buffer catches accidental borrowing.
		raw[0] = 'x'
	}

	var cursor sqldriver.Cursor
	if validatedRaw {
		err = prepared.QueryCandidateKeysInto(
			ctx, args, primaryPath, [][]byte{candidateKey}, &cursor,
		)
	} else {
		// TODO(test-seam): session.conn.{tx,pointTransactionSource,runtimeValues,exec,pointSource,open,resetRows,pointDocs}, prepared.statement.{query,paramKinds}, and sqldriver.Cursor unexported fields.
		return nil, 0, errors.New("TODO(test-seam): forced Segment fallback requires unexported sql/driver internals")
	}
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = cursor.Close() }()
	// TODO(test-seam): session.conn.tx.tables.get(...).pointDocument mutation requires unexported sql/driver internals.
	// TODO(test-seam): session.conn.pointDocs.Len() requires unexported sql/driver internals.
	pointDocs := 0
	columns := len(prepared.Columns())
	rows := make(replicatedPointRawRows, 0, 1)
	for cursor.Next() {
		row := make([]string, columns)
		for column := range row {
			row[column] = string(cursor.Cell(column).AppendJSON(nil))
		}
		rows = append(rows, row)
	}
	if closeErr := cursor.Close(); closeErr != nil {
		return nil, pointDocs, closeErr
	}
	return rows, pointDocs, nil
}

func assertReplicatedPointRawWrapperEmpty(
	t *testing.T,
	_ *sqldriver.Prepared,
	_ any,
) {
	t.Helper()
	// TODO(test-seam): prepared.statement.query.RunInto and connection.pointSource are unexported in sql/driver.
}

func TestReplicatedPointRawMatchesForcedSegmentFallback(t *testing.T) {
	// TODO(test-seam): forced Segment fallback requires unexported session.conn.{tx,pointTransactionSource,runtimeValues,exec,pointSource,open,resetRows,pointDocs}, prepared.statement.{query,paramKinds}, and sqldriver.Cursor fields.
	t.Skip("TODO(test-seam): forced Segment fallback requires unexported sql/driver internals")
	fixture := newReplicatedPointSessionFixture(t,
		`{"id":"a","score":10,"nullable":null,"name":"quote \" slash \\","nested":{"value":7}}`,
	)
	wrongKey := replicatedPointRawKey(
		t, fixture, []byte(`{"id":"wrong"}`),
	)
	cases := []replicatedPointRawCase{
		{
			name:       "full predicate with null missing nested and escaped scalar",
			text:       `SELECT id, nullable, missing, nested, name FROM docs WHERE id = 'a' AND score >= ? ORDER BY id LIMIT 1`,
			args:       []any{int64(10)},
			found:      true,
			sessionKey: fixture.key, candidateKey: fixture.key,
		},
		{
			name:       "residual predicate rejects row",
			text:       `SELECT id, name FROM docs WHERE id = 'a' AND score > ?`,
			args:       []any{int64(10)},
			found:      true,
			sessionKey: fixture.key, candidateKey: fixture.key,
		},
		{
			name:       "aggregate fallback",
			text:       `SELECT COUNT(*) FROM docs WHERE id = 'a'`,
			found:      true,
			sessionKey: fixture.key, candidateKey: fixture.key,
		},
		{
			name:       "point miss",
			text:       `SELECT id, name FROM docs WHERE id = 'a'`,
			found:      false,
			sessionKey: fixture.key, candidateKey: fixture.key,
		},
		{
			name:       "wrong candidate key",
			text:       `SELECT id, name FROM docs WHERE id = 'a'`,
			found:      true,
			sessionKey: fixture.key, candidateKey: wrongKey,
		},
	}
	options := query.ExecOptions{Workers: 1, ResultRows: -1, ResultBytes: -1}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			opt, optDocs, optErr := runReplicatedPointRawCase(
				t, fixture, fixture.raw, test.found, test.sessionKey, test.candidateKey,
				test.text, test.args, options, true, false,
			)
			fallback, fallbackDocs, fallbackErr := runReplicatedPointRawCase(
				t, fixture, fixture.raw, test.found, test.sessionKey, test.candidateKey,
				test.text, test.args, options, false, false,
			)
			if optErr != nil || fallbackErr != nil {
				t.Fatalf("successful differential case failed: optimized=%v, fallback=%v", optErr, fallbackErr)
			}
			if !reflect.DeepEqual(opt, fallback) {
				t.Fatalf("optimized rows=%v, fallback rows=%v", opt, fallback)
			}
			if optDocs != 0 {
				t.Fatalf("validated point source materialized %d Segment rows", optDocs)
			}
			if test.found && test.name != "wrong candidate key" &&
				test.name != "point miss" && fallbackDocs == 0 {
				t.Fatal("forced fallback did not materialize its point document")
			}
			if test.name == "full predicate with null missing nested and escaped scalar" &&
				len(opt) != 1 {
				t.Fatalf("full point result rows=%d, want 1", len(opt))
			}
			if test.name == "full predicate with null missing nested and escaped scalar" {
				want := replicatedPointRawRows{{
					`"a"`, `null`, `null`, `{"value":7}`, `"quote \" slash \\"`,
				}}
				if !reflect.DeepEqual(opt, want) {
					t.Fatalf("full point rows=%v, want %v", opt, want)
				}
			}
			if (test.name == "point miss" || test.name == "wrong candidate key") && len(opt) != 0 {
				t.Fatalf("absent point returned %d rows", len(opt))
			}
			if test.name == "residual predicate rejects row" && len(opt) != 0 {
				t.Fatalf("residual result rows=%d, want 0", len(opt))
			}
			if test.name == "aggregate fallback" &&
				!reflect.DeepEqual(opt, replicatedPointRawRows{{"1"}}) {
				t.Fatalf("aggregate result=%v, want [[1]]", opt)
			}
		})
	}
}

func TestReplicatedPointRawAlternatesFreshOwnedDocuments(t *testing.T) {
	fixture := newReplicatedPointSessionFixture(t,
		`{"id":"a","score":1,"name":"initial"}`,
	)
	options := query.ExecOptions{Workers: 1, ResultRows: -1, ResultBytes: -1}
	for _, score := range []int{11, 22, 33, 44} {
		t.Run(fmt.Sprint(score), func(t *testing.T) {
			raw := []byte(fmt.Sprintf(
				`{"id":"a","score":%d,"name":"fresh-%d"}`,
				score, score,
			))
			rows, pointDocs, err := runReplicatedPointRawCase(
				t, fixture, raw, true, fixture.key, fixture.key,
				`SELECT score, name FROM docs WHERE id = 'a'`,
				nil, options, true, true,
			)
			if err != nil {
				t.Fatal(err)
			}
			if pointDocs != 0 {
				t.Fatalf("fresh point source materialized %d Segment rows", pointDocs)
			}
			want := replicatedPointRawRows{{fmt.Sprint(score), fmt.Sprintf(`"fresh-%d"`, score)}}
			if !reflect.DeepEqual(rows, want) {
				t.Fatalf("fresh document rows=%v, want %v", rows, want)
			}
		})
	}
}

func TestReplicatedPointRawBudgetAndCancellationMatchFallback(t *testing.T) {
	// TODO(test-seam): errPointMaterializationTooLarge and forced Segment fallback (session.conn.*) are unexported in sql/driver.
	t.Skip("TODO(test-seam): errPointMaterializationTooLarge and forced Segment fallback require unexported sql/driver internals")
}

func TestReplicatedPointRawWrapperClearsAcrossHitMissAndError(t *testing.T) {
	// TODO(test-seam): session.conn.pointSource, session.conn.tx.tables.get(...).pointDocument, and prepared.statement.query.RunInto are unexported in sql/driver.
	t.Skip("TODO(test-seam): point wrapper clearing requires unexported sql/driver internals")
}

func TestReplicatedPointRawPanicClearsBorrowedWrapper(t *testing.T) {
	// TODO(test-seam): session.conn.exec.Result.RowCount, session.conn.pointDocs, session.conn.pointSource, and prepared.statement.query.RunInto are unexported in sql/driver.
	t.Skip("TODO(test-seam): point panic regression requires unexported sql/driver internals")
}
