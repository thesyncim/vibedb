package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

type transactionBinaryKeys [][]byte

func (keys transactionBinaryKeys) Len() int             { return len(keys) }
func (keys transactionBinaryKeys) Key(index int) []byte { return keys[index] }

// Transaction reads include their own staged inserts and replacements.
func TestTransactionSelectReadsStagedInsertAndUpdate(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"base","name":"before"}`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"new","name":"inserted"}`); err != nil {
		t.Fatal(err)
	}
	var name string
	if err := tx.QueryRow(`SELECT name FROM docs WHERE id = ?`, "new").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "inserted" {
		t.Fatalf("staged INSERT name = %q", name)
	}
	if _, err := tx.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","name":"updated"}`, "base"); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT name FROM docs WHERE id = ?`, "base").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "updated" {
		t.Fatalf("staged UPDATE name = %q", name)
	}
}

// This overlay-correctness case deliberately uses a scan predicate: it proves a
// WHERE-filtered read inside a transaction reflects pending updates, deletes,
// and inserts over the base rows without making index candidate pruning part of
// the fixture.
func TestTransactionOverlayCorrectsFilteredBaseCandidates(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`
		CREATE TABLE docs (
			id STRING PRIMARY KEY,
			active BOOL NOT NULL
		)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?), (?), (?)`,
		`{"id":"a","active":false}`,
		`{"id":"b","active":true}`,
		`{"id":"c","active":true}`,
	); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"a","active":true}`, "a",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DELETE FROM docs WHERE id = ?`, "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"c","active":false}`, "c",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"d","active":true}`,
	); err != nil {
		t.Fatal(err)
	}

	rows, err := tx.Query(
		`SELECT id FROM docs WHERE active = TRUE ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[a d]" {
		t.Fatalf("filtered overlay rows = %v, want [a d]", got)
	}
}

func TestTransactionUnmaterializedTableUsesPendingView(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`
		CREATE TABLE docs (
			id STRING PRIMARY KEY,
			state STRING NOT NULL
		)`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"new","state":"draft"}`,
	); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := tx.QueryRow(
		`SELECT state FROM docs WHERE state = 'draft'`,
	).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "draft" {
		t.Fatalf("pending state = %q, want draft", state)
	}
	updated, err := tx.Exec(
		`UPDATE docs SET "$doc" = ? WHERE state = 'draft'`,
		`{"id":"new","state":"ready"}`,
	)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := updated.RowsAffected(); n != 1 {
		t.Fatalf("updated %d rows, want 1", n)
	}
	deleted, err := tx.Exec(`DELETE FROM docs WHERE state = 'ready'`)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := deleted.RowsAffected(); n != 1 {
		t.Fatalf("deleted %d rows, want 1", n)
	}
	var count int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("pending row count = %d, want 0", count)
	}
}

func TestTransactionRefusesExecWhileRowsBorrowWorkspace(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?), (?)`,
		`{"id":"a"}`, `{"id":"b"}`,
	); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	rows, err := tx.Query(`SELECT id FROM docs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("query returned no first row")
	}
	var first string
	if err := rows.Scan(&first); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DELETE FROM docs WHERE id = ?`, "a"); err == nil ||
		!strings.Contains(err.Error(), "close the current rows") {
		t.Fatalf("Exec with rows open = %v, want lifecycle error", err)
	}
	if !rows.Next() {
		t.Fatal("rejected Exec invalidated the remaining query rows")
	}
	var second string
	if err := rows.Scan(&second); err != nil {
		t.Fatal(err)
	}
	if first != "a" || second != "b" {
		t.Fatalf("rows after rejected Exec = [%s %s], want [a b]", first, second)
	}
}

func TestFailedFirstTransactionCommitMayLeaveEmptyTableResidue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	database, err := openDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.close()

	create, err := query.PrepareDML(`CREATE TABLE docs (PRIMARY KEY (id))`)
	if err != nil {
		t.Fatal(err)
	}
	defer create.Release()
	database.mu.Lock()
	_, err = database.createTableLocked(create)
	database.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	connection := &conn{db: database}
	database.mu.Lock()
	conflicts := &database.tables.get("docs").conflicts
	conflictRevision := conflicts.begin()
	database.mu.Unlock()
	var writes txWriteSet
	writes.insertValue(`"broken"`, txMutation{Bytes: []byte(`{"id":"broken"`)})
	state := &txTable{
		writes:           writes,
		conflicts:        conflicts,
		conflictRevision: conflictRevision,
	}
	state.name = "docs"
	transaction := &tx{
		conn: connection, tables: testNameTable(map[string]*txTable{"docs": state}),
	}
	connection.tx = transaction
	if err := transaction.Commit(); err == nil {
		t.Fatal("invalid first transactional publication succeeded")
	}

	// COMMIT materializes absent tables empty before applying staged seeds. A
	// failed apply can leave that empty durable file as documented residue; it
	// must not retain the rejected document.
	database.mu.RLock()
	collection := database.tables.get("docs").collection
	database.mu.RUnlock()
	if collection != nil {
		snap, snapErr := collection.Snapshot()
		if snapErr != nil {
			t.Fatal(snapErr)
		}
		defer snap.Close()
		if _, found, lookErr := snap.AppendRaw(nil, []byte(`"broken"`)); lookErr != nil {
			t.Fatal(lookErr)
		} else if found {
			t.Fatal("failed first transaction retained the rejected document")
		}
	}

	index, err := query.PrepareDML(`CREATE INDEX ON docs (kind)`)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Release()
	database.mu.Lock()
	_, err = database.createIndexLocked(index)
	database.mu.Unlock()
	if err != nil {
		t.Fatalf("CREATE INDEX after failed first transaction: %v", err)
	}
}

// The BEGIN snapshot excludes later replacements and phantoms.
func TestTransactionRepeatableReadsExcludeConcurrentPhantoms(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"base","kind":"x","name":"before"}`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{
		Isolation: stdsql.LevelRepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := db.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","kind":"x","name":"outside"}`, "base"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"phantom","kind":"x"}`); err != nil {
		t.Fatal(err)
	}
	var name string
	if err := tx.QueryRow(`SELECT name FROM docs WHERE id = ?`, "base").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "before" {
		t.Fatalf("point read = %q, want begin snapshot", name)
	}
	var count int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("transaction count = %d, want 1", count)
	}
}

// A conflicting transaction publishes none of its otherwise-disjoint batch.
func TestTransactionConcurrentConflictPublishesNothing(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"base","writer":"initial"}`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","writer":"tx"}`, "base"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"atomic"}`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","writer":"winner"}`, "base"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("Commit = %v, want ErrTransactionConflict", err)
	}
	var count int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs WHERE id = ?`, "atomic").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("non-conflicting member of rejected batch was published")
	}
}

// A transaction is bound to the exact catalog incarnation captured at BEGIN,
// even when that table had not materialized a durable file yet. Without the
// identity check, DROP followed by same-name CREATE could redirect the staged
// batch into a logically unrelated table.
func TestTransactionCannotCommitIntoSameNameReplacement(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(2)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}

	transaction, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transaction.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"stale"}`,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DROP TABLE docs`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if err := transaction.Commit(); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("Commit into replacement = %v, want ErrTransactionConflict", err)
	}

	var count int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("replacement row count = %d, want 0", count)
	}
}

// Two transactions opened concurrently from one database/sql handle conflict
// when they replace the same key.
func TestConcurrentTransactionsOnOneHandle(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"base","writer":"initial"}`); err != nil {
		t.Fatal(err)
	}
	first, err := db.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","writer":"first"}`, "base"); err != nil {
		t.Fatal(err)
	}
	// Pin second's snapshot before first commits; second's UPDATE blocks on
	// first's row lock and aborts with ErrTransactionConflict once first commits.
	var before string
	if err := second.QueryRow(`SELECT writer FROM docs WHERE id = ?`, "base").Scan(&before); err != nil {
		t.Fatal(err)
	}
	secondErr := make(chan error, 1)
	go func() {
		_, err := second.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`,
			`{"id":"base","writer":"second"}`, "base")
		secondErr <- err
	}()
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-secondErr; !errors.Is(err, ErrTransactionConflict) {
		_ = second.Rollback()
		t.Fatalf("second UPDATE = %v, want ErrTransactionConflict", err)
	}
	_ = second.Rollback()
}

func TestTransactionRejectsABAWriteConflict(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?)`,
		`{"id":"base","writer":"initial"}`,
	); err != nil {
		t.Fatal(err)
	}

	transaction, err := db.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	var before string
	if err := transaction.QueryRow(
		`SELECT writer FROM docs WHERE id = ?`, "base",
	).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","writer":"away"}`, "base",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","writer":"initial"}`, "base",
	); err != nil {
		t.Fatal(err)
	}
	_, err = transaction.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"base","writer":"transaction"}`, "base",
	)
	if !errors.Is(err, ErrTransactionConflict) {
		if err == nil {
			err = transaction.Commit()
		}
		if !errors.Is(err, ErrTransactionConflict) {
			_ = transaction.Rollback()
			t.Fatalf("Update/Commit after X -> Y -> X = %v, want ErrTransactionConflict", err)
		}
	} else {
		_ = transaction.Rollback()
	}

	var writer string
	if err := db.QueryRow(
		`SELECT writer FROM docs WHERE id = ?`, "base",
	).Scan(&writer); err != nil {
		t.Fatal(err)
	}
	if writer != "initial" {
		t.Fatalf("writer after rejected ABA commit = %q, want initial", writer)
	}
}

func TestTransactionRejectsAbsentInsertDeleteABA(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"materialized"}`,
	); err != nil {
		t.Fatal(err)
	}

	transaction, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transaction.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"transient","writer":"transaction"}`,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?)`, `{"id":"transient","writer":"away"}`,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`DELETE FROM docs WHERE id = ?`, "transient",
	); err != nil {
		t.Fatal(err)
	}
	if err := transaction.Commit(); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf(
			"Commit after absent -> present -> absent = %v, want ErrTransactionConflict",
			err,
		)
	}

	var count int64
	if err := db.QueryRow(
		`SELECT COUNT(*) FROM docs WHERE id = ?`, "transient",
	).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("transient row count after rejected ABA commit = %d, want 0", count)
	}
}

func TestConcurrentTransactionsCommitDisjointKeys(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(4)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO docs VALUES (?), (?)`,
		`{"id":"a","writer":"initial"}`,
		`{"id":"b","writer":"initial"}`,
	); err != nil {
		t.Fatal(err)
	}

	first, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"a","writer":"first"}`, "a",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Exec(
		`UPDATE docs SET "$doc" = ? WHERE id = ?`,
		`{"id":"b","writer":"second"}`, "b",
	); err != nil {
		t.Fatal(err)
	}
	if err := first.Commit(); err != nil {
		t.Fatalf("first disjoint Commit: %v", err)
	}
	if err := second.Commit(); err != nil {
		t.Fatalf("second disjoint Commit: %v", err)
	}

	var firstWriter, secondWriter string
	if err := db.QueryRow(
		`SELECT writer FROM docs WHERE id = ?`, "a",
	).Scan(&firstWriter); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(
		`SELECT writer FROM docs WHERE id = ?`, "b",
	).Scan(&secondWriter); err != nil {
		t.Fatal(err)
	}
	if firstWriter != "first" || secondWriter != "second" {
		t.Fatalf(
			"disjoint writers = (%q, %q), want (first, second)",
			firstWriter, secondWriter,
		)
	}
}

func TestTransactionConflictClockIsHardBounded(t *testing.T) {
	var clock txConflictClock
	old := clock.begin()
	for i := 0; i <= txConflictHistoryKeys; i++ {
		clock.recordKeys([]string{fmt.Sprintf("key-%d", i)})
		if len(clock.clock.Writes) > txConflictHistoryKeys {
			t.Fatalf(
				"conflict history grew to %d keys, limit %d",
				len(clock.clock.Writes), txConflictHistoryKeys,
			)
		}
	}
	if _, overflow, conflict := clock.conflict(old, []string{"untouched"}); !conflict || !overflow {
		t.Fatalf(
			"pre-overflow transaction conflict = (overflow %v, conflict %v), want true, true",
			overflow, conflict,
		)
	}

	afterOverflow := clock.begin()
	clock.recordKeys([]string{"later"})
	key, overflow, conflict := clock.conflict(
		afterOverflow, []string{"later"},
	)
	if !conflict || overflow || key != "later" {
		t.Fatalf(
			"post-overflow exact conflict = (%q, overflow %v, conflict %v)",
			key, overflow, conflict,
		)
	}
	clock.finish(old)
	if len(clock.clock.Writes) != 1 {
		t.Fatalf("history after doomed transaction finished = %d, want 1", len(clock.clock.Writes))
	}
	clock.finish(afterOverflow)
	if clock.clock.Writes != nil || clock.clock.Active != nil {
		t.Fatalf(
			"last transaction retained history: writes %d active %d",
			len(clock.clock.Writes), len(clock.clock.Active),
		)
	}
}

func TestTransactionConflictClockInactiveWriteIsAllocationFree(t *testing.T) {
	var clock txConflictClock
	if !clock.recordWriteIfNoActive() {
		t.Fatal("inactive clock requested exact keys")
	}
	before := clock.observe()
	if allocations := testing.AllocsPerRun(1000, func() {
		if !clock.recordWriteIfNoActive() {
			panic("inactive clock requested exact keys")
		}
	}); allocations != 0 {
		t.Fatalf("inactive clock write allocations = %.2f", allocations)
	}
	if clock.observe() <= before || clock.clock.Writes != nil || clock.clock.Active != nil {
		t.Fatalf("inactive clock = revision %d writes %v active %v",
			clock.observe(), clock.clock.Writes, clock.clock.Active)
	}
	active := clock.begin()
	if clock.recordWriteIfNoActive() {
		t.Fatal("active clock omitted exact keys")
	}
	keys := transactionBinaryKeys{[]byte("binary-a"), []byte("binary-b")}
	clock.recordBinary(&keys)
	if allocations := testing.AllocsPerRun(1000, func() {
		clock.recordBinary(&keys)
	}); allocations != 0 {
		t.Fatalf("active binary clock allocations = %.2f", allocations)
	}
	if key, overflow, conflict := clock.conflict(
		active, []string{"binary-b"},
	); !conflict || overflow || key != "binary-b" {
		t.Fatalf("active binary conflict = %q, %v, %v", key, overflow, conflict)
	}
	clock.finish(active)
}

// Rollback discards rows that were visible through the transaction overlay.
func TestTransactionRollbackDiscardsSelectedOverlay(t *testing.T) {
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
	if _, err := tx.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"rolled","name":"inside"}`); err != nil {
		t.Fatal(err)
	}
	var name string
	if err := tx.QueryRow(`SELECT name FROM docs WHERE id = ?`, "rolled").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT name FROM docs WHERE id = ?`, "rolled").Scan(&name); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("read after rollback = %v, want sql.ErrNoRows", err)
	}
}

// Commit and rollback both release the transaction's leased snapshot.
func TestTransactionCommitAndRollbackReleaseSnapshot(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"seed"}`); err != nil {
		t.Fatal(err)
	}
	rolled, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := rolled.Rollback(); err != nil {
		t.Fatal(err)
	}
	committed, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := committed.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"committed"}`); err != nil {
		t.Fatal(err)
	}
	if err := committed.Commit(); err != nil {
		t.Fatal(err)
	}
	after, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := after.Rollback(); err != nil {
		t.Fatal(err)
	}
}

// Only the isolation levels whose semantics the driver implements are accepted.
func TestTransactionIsolationLevelContract(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE docs (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	serializable, err := db.BeginTx(context.Background(),
		&stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
	if err != nil {
		t.Fatal(err)
	}
	if err := serializable.Rollback(); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(),
		&stdsql.TxOptions{Isolation: stdsql.LevelSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}
