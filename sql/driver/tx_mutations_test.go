package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// A transaction larger than one durable batch commits whole.
func TestTransactionExceedsTheBatchBound(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"seed"}`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 0; i < 64; i++ {
		if _, err := tx.Exec(`INSERT INTO docs VALUES (?)`,
			fmt.Sprintf(`{"id":"tx-%02d"}`, i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if _, err := tx.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"overflow"}`); err != nil {
		t.Fatalf("insert beyond one batch: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit beyond one batch: %v", err)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM docs`).Scan(&n); err != nil || n != 66 {
		t.Fatalf("rows = %d, %v; want 66", n, err)
	}
}

// Prepared statements retain their lifecycle across transactions.
func TestPreparedStatementReuseAcrossTransactions(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"a","n":1}`); err != nil {
		t.Fatal(err)
	}
	prepared, err := db.Prepare(`SELECT n FROM docs WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	for i := 0; i < 2; i++ {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		if err := tx.Stmt(prepared).QueryRow("a").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("transaction %d read %d", i, n)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}

// A closed prepared statement is terminal.
func TestStatementAfterClose(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	statement, err := db.Prepare(`SELECT * FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	if err := statement.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := statement.Query(); err == nil {
		t.Fatal("Query after statement Close succeeded")
	}
}

// Driver values preserve exact large integers and every JSON value kind.
func TestDriverValueRoundTrips(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	raw := `{"id":"values","nil":null,"bool":true,"int":9007199254740993,"float":0.1,"string":"hi","array":[1,2]}`
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, raw); err != nil {
		t.Fatal(err)
	}
	var nilValue any
	var boolean bool
	var integer int64
	var decimal, text, array []byte
	if err := db.QueryRow(
		`SELECT nil, bool, int, float, string, array FROM docs WHERE id = ?`, "values",
	).Scan(&nilValue, &boolean, &integer, &decimal, &text, &array); err != nil {
		t.Fatal(err)
	}
	if nilValue != nil || !boolean || integer != 9007199254740993 ||
		string(decimal) != "0.1" || string(text) != "hi" || string(array) != "[1,2]" {
		t.Fatalf("round trip = %#v %v %d %q %q %q",
			nilValue, boolean, integer, decimal, text, array)
	}
}

func TestTransactionMaintainsIndexesAcrossAtomicBatch(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX ON docs(kind)`); err != nil {
		t.Fatal(err)
	}
	// The first write materializes the indexed table and publishes every seed in
	// the transaction's one batch. This used to be a lifecycle-dependent special
	// case, so keep it in the same conformance gate as steady-state commits.
	first, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exec(
		`INSERT INTO docs VALUES (?), (?)`,
		`{"id":"a","kind":"seed"}`,
		`{"id":"b","kind":"seed"}`,
	); err != nil {
		t.Fatalf("staging initial indexed batch: %v", err)
	}
	if err := first.Commit(); err != nil {
		t.Fatalf("committing initial indexed batch: %v", err)
	}

	transaction, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transaction.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"a","kind":"updated"}`, "a",
	); err != nil {
		t.Fatalf("staging indexed update: %v", err)
	}
	if _, err := transaction.Exec(`DELETE FROM docs WHERE id = ?`, "b"); err != nil {
		t.Fatalf("staging indexed delete: %v", err)
	}
	if _, err := transaction.Exec(
		`INSERT INTO docs VALUES (?), (?)`,
		`{"id":"c","kind":"inserted"}`,
		`{"id":"d","kind":"inserted"}`,
	); err != nil {
		t.Fatalf("staging indexed inserts: %v", err)
	}
	if err := transaction.Commit(); err != nil {
		t.Fatalf("committing indexed mixed batch: %v", err)
	}

	assertKindCount := func(kind string, want int64) {
		t.Helper()
		var got int64
		if err := db.QueryRow(
			`SELECT COUNT(*) FROM docs WHERE kind = ?`, kind,
		).Scan(&got); err != nil {
			t.Fatalf("count kind %q: %v", kind, err)
		}
		if got != want {
			t.Fatalf("count kind %q = %d, want %d", kind, got, want)
		}
	}
	assertKindCount("seed", 0)
	assertKindCount("updated", 1)
	assertKindCount("inserted", 2)

	rolledBack, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rolledBack.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"a","kind":"rolled-back"}`, "a",
	); err != nil {
		t.Fatalf("staging rollback update: %v", err)
	}
	if _, err := rolledBack.Exec(`DELETE FROM docs WHERE id = ?`, "c"); err != nil {
		t.Fatalf("staging rollback delete: %v", err)
	}
	if _, err := rolledBack.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"e","kind":"rolled-back"}`,
	); err != nil {
		t.Fatalf("staging rollback insert: %v", err)
	}
	if err := rolledBack.Rollback(); err != nil {
		t.Fatalf("rolling back indexed mixed batch: %v", err)
	}
	assertKindCount("updated", 1)
	assertKindCount("inserted", 2)
	assertKindCount("rolled-back", 0)
}

func TestTransactionValidatesSchemaAtExec(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`
		CREATE TABLE docs (
			id STRING PRIMARY KEY,
			name STRING NOT NULL
		)`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"bad","name":[7]}`,
	); !errors.Is(err, store.ErrSchemaViolation) {
		t.Fatalf("transactional schema error = %v, want ErrSchemaViolation", err)
	}
}

func TestTransactionInsertRejectsExistingPrimaryKeyAtExec(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"same","v":1}`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"same","v":2}`,
	); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("transactional duplicate INSERT = %v, want ErrDuplicatePrimaryKey", err)
	}
}

func TestTransactionDeleteRetainsOneBoundedExistenceScratch(t *testing.T) {
	// A transactional batch on the ordered primary stores each document inline
	// and does not overflow (overflow is the single-Put path), so a staged
	// document is bounded by the inline value size, not by MaxDocumentBytes.
	// Two documents that comfortably fit that bound still make the assertion
	// sharp: the DELETE existence scratch retains one document, never both.
	payload := strings.Repeat("x", 400)
	firstDocument := []byte(`{"id":"a","payload":"` + payload + `"}`)
	secondDocument := []byte(`{"id":"b","payload":"` + payload + `"}`)
	_, transaction, keys := beginRawDocsTransaction(
		t, firstDocument, secondDocument,
	)
	state := transaction.tables.get("docs")
	for _, key := range keys {
		if err := transaction.stage(state, key, nil, true); err != nil {
			t.Fatal(err)
		}
	}

	if got, want := state.stagedBytes, len(keys[0])+len(keys[1]); got != want {
		t.Fatalf("staged delete bytes = %d, want key-only %d", got, want)
	}
	retained := cap(state.existenceScratch)
	for i := range state.writes.count() {
		_, mutation := state.writes.at(i)
		retained += cap(mutation.Document())
		if mutation.Document() != nil {
			t.Fatal("DELETE retained a staged or BEGIN document")
		}
	}
	if retained > state.limits.MaxDocumentBytes {
		t.Fatalf(
			"DELETE existence workspace retained %d bytes, one-document limit %d",
			retained, state.limits.MaxDocumentBytes,
		)
	}
	if retained >= len(firstDocument)+len(secondDocument) {
		t.Fatalf(
			"DELETE retained %d bytes for %d bytes of BEGIN documents",
			retained, len(firstDocument)+len(secondDocument),
		)
	}
	if err := transaction.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestFinishedTransactionReleasesRetainedState(t *testing.T) {
	database := &database{}
	connection := &conn{db: database}
	var txWrites txWriteSet
	txWrites.insertValue("key", txMutation{Bytes: make([]byte, 1<<20)})
	transaction := &tx{
		conn: connection,
		tables: testNameTable(map[string]*txTable{
			"docs": {
				name:           "docs",
				writes:         txWrites,
				validationTape: make([]vibejson.IndexEntry, 1024),
			},
		}),
	}
	connection.tx = transaction

	if err := transaction.Rollback(); err != nil {
		t.Fatal(err)
	}
	if transaction.conn != nil || transaction.tables != nil {
		t.Fatal("finished transaction retained connection or staged table state")
	}
	if connection.tx != nil {
		t.Fatal("finished transaction remained installed on its connection")
	}
	if err := transaction.Rollback(); err != nil {
		t.Fatalf("second Rollback: %v", err)
	}
}

func TestValidationTapeReusesEntriesForLongerScalars(t *testing.T) {
	short := []byte("{\"field\":\"a\"}")
	long := []byte("{\"field\":\"" + strings.Repeat("x", 4096) + "\"}")
	var state txTable
	tape := &state.validationTape
	if err := validateDocument(nil, short, len(short), tape); err != nil {
		t.Fatal(err)
	}
	first := &(*tape)[0]
	assertZeroAllocs(t, "validation of a wider scalar", 100, func() {
		if err := validateDocument(nil, long, len(long), tape); err != nil {
			t.Fatal(err)
		}
	})
	if first != &(*tape)[0] {
		t.Fatal("scalar length alone caused index growth")
	}
}

func TestTransactionValidationTapeGrowsOnceAndReuses(t *testing.T) {
	var dense strings.Builder
	dense.WriteString(`{"id":"dense","values":[`)
	for i := 0; i < 4096; i++ {
		if i != 0 {
			dense.WriteByte(',')
		}
		dense.WriteByte('0')
	}
	dense.WriteString(`]}`)
	document := []byte(dense.String())
	state := &txTable{}
	if err := validateDocument(
		nil, document, len(document), &state.validationTape,
	); err != nil {
		t.Fatal(err)
	}
	seed := len(document)/8 + 8
	if cap(state.validationTape) <= seed {
		t.Fatalf(
			"dense document did not exercise tape growth: capacity %d seed %d",
			cap(state.validationTape), seed,
		)
	}
	if cap(state.validationTape) >= len(document)+2 {
		t.Fatalf(
			"dense document retained theoretical tape maximum %d for %d source bytes",
			cap(state.validationTape), len(document),
		)
	}
	first := &state.validationTape[0]
	allocations := testing.AllocsPerRun(100, func() {
		if err := validateDocument(
			nil, document, len(document), &state.validationTape,
		); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("warm transaction validation allocated %.2f times, want zero", allocations)
	}
	if first != &state.validationTape[0] {
		t.Fatal("warm transaction validation replaced its retained tape")
	}
}

func TestTransactionOversizedValuesNeverEnterPendingState(t *testing.T) {
	base := []byte(`{"id":"base","payload":"intact"}`)
	database, transaction, keys := beginRawDocsTransaction(t, base)
	state := transaction.tables.get("docs")
	tooLarge := `{"id":"base","payload":"` +
		strings.Repeat("x", state.limits.MaxDocumentBytes) + `"}`

	insert, err := query.PrepareDML(`INSERT INTO docs VALUES (?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Release()
	if _, err := transaction.execMutation(
		insert, []any{tooLarge},
	); !errors.Is(err, durable.ErrDocumentTooLarge) {
		t.Fatalf("oversized INSERT = %v, want ErrDocumentTooLarge", err)
	}
	assertEmptyTransactionPending(t, state)

	tooLongKey := strings.Repeat("k", state.limits.MaxKeyBytes+1)
	if _, err := transaction.execMutation(
		insert, []any{`{"id":"` + tooLongKey + `"}`},
	); !errors.Is(err, durable.ErrKeyTooLarge) {
		t.Fatalf("oversized INSERT key = %v, want ErrKeyTooLarge", err)
	}
	assertEmptyTransactionPending(t, state)

	update, err := query.PrepareDML(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer update.Release()
	if _, err := transaction.execMutation(
		update, []any{tooLarge, "base"},
	); !errors.Is(err, durable.ErrDocumentTooLarge) {
		t.Fatalf("oversized UPDATE = %v, want ErrDocumentTooLarge", err)
	}
	assertEmptyTransactionPending(t, state)

	if err := transaction.Commit(); err != nil {
		t.Fatal(err)
	}
	assertRawDocument(t, database, keys[0], base)

	connection := &conn{db: database}
	rolledBack, err := connection.beginTx(
		context.Background(), sqldriver.TxOptions{}, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	connection.tx = rolledBack
	if _, err := rolledBack.execMutation(
		insert, []any{tooLarge},
	); !errors.Is(err, durable.ErrDocumentTooLarge) {
		t.Fatalf("rollback oversized INSERT = %v, want ErrDocumentTooLarge", err)
	}
	rolledState := rolledBack.tables.get("docs")
	assertEmptyTransactionPending(t, rolledState)
	if err := rolledBack.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertRawDocument(t, database, keys[0], base)
}

func TestFailedStatementDoesNotPartiallyChangeTransactionOverlay(t *testing.T) {
	original := []byte(`{"id":"existing","value":"original"}`)
	var existingWrites txWriteSet
	existingWrites.insertValue("existing", txMutation{
		Bytes:   append([]byte(nil), original...),
		Existed: true,
	})
	state := &txTable{
		snapshot:    &durable.Snapshot{},
		writes:      existingWrites,
		stagedBytes: len("existing") + len(original),
	}
	transaction := &tx{}
	beforeBytes := state.stagedBytes
	err := transaction.applyStagedMutations(state, []stagedTxMutation{
		{
			key:      "existing",
			document: []byte(`{"id":"existing","value":"replacement"}`),
		},
		{
			key:      "unreadable",
			document: []byte(`{"id":"unreadable"}`),
		},
	})
	if !errors.Is(err, durable.ErrClosed) {
		t.Fatalf("staging with closed BEGIN snapshot = %v, want ErrClosed", err)
	}
	if got, ok := state.writes.get("existing"); !ok ||
		string(got.Document()) != string(original) ||
		got.Remove || !got.Existed {
		t.Fatalf("failed statement changed existing pending entry: %#v", got)
	}
	if state.writes.has("unreadable") {
		t.Fatal("failed statement installed its later pending entry")
	}
	if k, _ := state.writes.at(0); state.writes.count() != 1 || k != "existing" ||
		state.stagedBytes != beforeBytes {
		t.Fatalf(
			"failed statement changed overlay accounting: count=%d first=%q bytes=%d want %d",
			state.writes.count(), k, state.stagedBytes, beforeBytes,
		)
	}
	raw, found, readErr := state.appendRaw(nil, "existing")
	if readErr != nil || !found || string(raw) != string(original) {
		t.Fatalf(
			"read-your-writes after failed statement = (%s, %t, %v), want original",
			raw, found, readErr,
		)
	}
}

func TestTransactionInsertPreflightsRemainingBatchRows(t *testing.T) {
	_, transaction, _ := beginRawDocsTransaction(t)
	state := transaction.tables.get("docs")
	state.limits.MaxBatchDocuments = 64
	var sql strings.Builder
	sql.WriteString(`INSERT INTO docs VALUES `)
	for i := 0; i <= state.limits.MaxBatchDocuments; i++ {
		if i != 0 {
			sql.WriteString(", ")
		}
		sql.WriteString("(?)")
	}
	insert, err := query.PrepareDML(sql.String())
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Release()
	if _, err := transaction.execMutation(
		insert, nil,
	); !errors.Is(err, ErrTransactionTooLarge) ||
		!errors.Is(err, durable.ErrBatchTooLarge) {
		t.Fatalf(
			"oversized INSERT row count = %v, want ErrTransactionTooLarge and ErrBatchTooLarge",
			err,
		)
	}
	assertEmptyTransactionPending(t, state)
}

func TestTransactionInsertEnforcesCumulativeBytesBeforeStaging(t *testing.T) {
	_, transaction, _ := beginRawDocsTransaction(t)
	state := transaction.tables.get("docs")
	state.limits.MaxBatchBytes = 128
	insert, err := query.PrepareDML(`INSERT INTO docs VALUES (?), (?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Release()
	document := `{"id":"one","payload":"` + strings.Repeat("x", 80) + `"}`
	second := `{"id":"two","payload":"` + strings.Repeat("x", 80) + `"}`
	if _, err := transaction.execMutation(
		insert, []any{document, second},
	); !errors.Is(err, ErrTransactionTooLarge) ||
		!errors.Is(err, durable.ErrBatchTooLarge) {
		t.Fatalf(
			"oversized cumulative INSERT = %v, want ErrTransactionTooLarge and ErrBatchTooLarge",
			err,
		)
	}
	assertEmptyTransactionPending(t, state)
}

func TestTransactionInsertCanReplacePendingDeleteAtBatchLimit(t *testing.T) {
	base := []byte(`{"id":"base","payload":"before"}`)
	_, transaction, keys := beginRawDocsTransaction(t, base)
	state := transaction.tables.get("docs")
	state.limits.MaxBatchDocuments = 1
	if err := transaction.stage(state, keys[0], nil, true); err != nil {
		t.Fatal(err)
	}
	insert, err := query.PrepareDML(`INSERT INTO docs VALUES (?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Release()
	replacement := `{"id":"base","payload":"after"}`
	if _, err := transaction.execMutation(
		insert, []any{replacement},
	); err != nil {
		t.Fatalf("replacement INSERT at batch limit: %v", err)
	}
	if got, ok := state.writes.get(keys[0]); state.writes.count() != 1 || !ok || got.Remove {
		t.Fatalf(
			"replacement changed distinct pending keys: count %d ok %v remove %v",
			state.writes.count(), ok, got.Remove,
		)
	}
}

func beginRawDocsTransaction(
	t *testing.T,
	documents ...[]byte,
) (*database, *tx, []string) {
	t.Helper()
	database, err := openDatabase(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	create, err := query.PrepareDML(
		`CREATE TABLE docs (PRIMARY KEY (id))`,
	)
	if err != nil {
		_ = database.close()
		t.Fatal(err)
	}
	defer create.Release()

	var keys []string
	database.mu.Lock()
	_, setupErr := database.createTableLocked(create)
	if setupErr == nil && len(documents) != 0 {
		table := database.tables.get("docs")
		limits, limitsErr := table.mutationLimits()
		if limitsErr != nil {
			setupErr = limitsErr
		}
		seeds := make([]seedDocument, 0, len(documents))
		keys = make([]string, 0, len(documents))
		for _, document := range documents {
			if setupErr != nil {
				break
			}
			key, keyErr := documentKey(
				document, table.meta.PrimaryKey, table.primary,
				limits.MaxKeyBytes,
			)
			if keyErr != nil {
				setupErr = keyErr
				break
			}
			keys = append(keys, key)
			seeds = append(seeds, seedDocument{
				key: key, document: document,
			})
		}
		if setupErr == nil {
			_, setupErr = database.materializeLocked("docs", seeds)
		}
	}
	database.mu.Unlock()
	if setupErr != nil {
		_ = database.close()
		t.Fatal(setupErr)
	}

	connection := &conn{db: database}
	transaction, err := connection.beginTx(
		context.Background(), sqldriver.TxOptions{}, nil,
	)
	if err != nil {
		_ = database.close()
		t.Fatal(err)
	}
	connection.tx = transaction
	if err := transaction.refreshStatementCut(
		context.Background(), "docs",
		[]physicalDependency{{name: "docs"}}, nil,
	); err != nil {
		_ = transaction.Rollback()
		_ = database.close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !transaction.done {
			_ = transaction.Rollback()
		}
		if err := database.close(); err != nil {
			t.Error(err)
		}
	})
	return database, transaction, keys
}

func assertEmptyTransactionPending(t *testing.T, state *txTable) {
	t.Helper()
	if state.writes.count() != 0 ||
		state.stagedBytes != 0 || cap(state.existenceScratch) != 0 {
		t.Fatalf(
			"failed oversized statement retained pending state: count %d, bytes %d, scratch %d",
			state.writes.count(), state.stagedBytes,
			cap(state.existenceScratch),
		)
	}
}

func assertRawDocument(
	t *testing.T,
	database *database,
	key string,
	want []byte,
) {
	t.Helper()
	database.mu.RLock()
	collection := database.tables.get("docs").collection
	database.mu.RUnlock()
	got, found, err := collection.AppendRaw(nil, []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	if !found || string(got) != string(want) {
		t.Fatalf("raw document after failed oversized statement = (%s, %v)", got, found)
	}
}

// TestConnTableSpareBoundedAcrossTransactions proves the connection retains
// one table shell (with its snapshot objects) across sequential transactions
// instead of allocating per begin: repeated begins never grow the spare list,
// and a clean close reports no outstanding leases.
func TestConnTableSpareBoundedAcrossTransactions(t *testing.T) {
	connection := directTestConn(t)
	c := connection.(*conn)
	directExec(t, connection, `CREATE TABLE docs (id STRING PRIMARY KEY)`, nil)
	directExec(t, connection, `INSERT INTO docs VALUES (?)`,
		[]sqldriver.NamedValue{{Ordinal: 1, Value: `{"id":"a"}`}})
	for i := 0; i < 4; i++ {
		transaction, err := connection.(sqldriver.ConnBeginTx).BeginTx(
			context.Background(), sqldriver.TxOptions{
				Isolation: sqldriver.IsolationLevel(stdsql.LevelRepeatableRead),
			})
		if err != nil {
			t.Fatal(err)
		}
		if err := transaction.Rollback(); err != nil {
			t.Fatal(err)
		}
		if got := len(c.tableSpare); got != 1 {
			t.Fatalf("spares after %d begins = %d, want 1", i+1, got)
		}
	}
}

// TestReboundSnapshotSeesCommittedWrites proves a rebound spare pins the
// current generation instead of the stale one: a second transaction on the
// same pooled connection observes rows committed after the first began. A
// clean close reports no outstanding leases.
func TestReboundSnapshotSeesCommittedWrites(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"a"}`); err != nil {
		t.Fatal(err)
	}
	first, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
		Isolation: stdsql.LevelRepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := first.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("first count = %d, want 1", count)
	}
	if err := first.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"b"}`); err != nil {
		t.Fatal(err)
	}
	second, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
		Isolation: stdsql.LevelRepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Rollback()
	if err := second.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("second count = %d, want 2 (rebound lease pinned current generation)", count)
	}
}

// TestReusedTableShellShowsNoPriorTransactionResidue proves reused shells
// carry no state across transactions: a rolled-back write leaves no staged
// mutation, revision, or read-set residue visible to the next transaction on
// the same pooled connection.
func TestReusedTableShellShowsNoPriorTransactionResidue(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"a","n":1}`); err != nil {
		t.Fatal(err)
	}
	staged, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
		Isolation: stdsql.LevelRepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := staged.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"a","n":999}`, "a"); err != nil {
		t.Fatal(err)
	}
	if err := staged.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"b","n":2}`); err != nil {
		t.Fatal(err)
	}
	clean, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
		Isolation: stdsql.LevelRepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer clean.Rollback()
	var n int64
	if err := clean.QueryRow(`SELECT n FROM docs WHERE id = ?`, "a").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("reused shell served staged n = %d, want 1 (rolled back)", n)
	}
	var count int64
	if err := clean.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("reused shell count = %d, want 2", count)
	}
}
