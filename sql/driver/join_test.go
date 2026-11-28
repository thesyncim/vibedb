package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func seedJoinTables(t *testing.T, db *stdsql.DB) {
	t.Helper()
	if _, err := db.Exec(`CREATE TABLE users (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE orders (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	for _, document := range []string{
		`{"id":"u1","$key":"u1","name":"Alice"}`,
		`{"id":"u2","$key":"u2","name":"Bob"}`,
		`{"id":"u3","$key":"u3","name":"Cara"}`,
	} {
		if _, err := db.Exec(`INSERT INTO users VALUES (?)`, document); err != nil {
			t.Fatal(err)
		}
	}
	for _, document := range []string{
		`{"id":"o1","user_id":"u1","total":10}`,
		`{"id":"o2","user_id":"u1","total":20}`,
		`{"id":"o3","user_id":"u2","total":30}`,
		`{"id":"orphan","user_id":"absent","total":40}`,
	} {
		if _, err := db.Exec(`INSERT INTO orders VALUES (?)`, document); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLeftJoinPreservesAndNullExtendsDrivingRows(t *testing.T) {
	db := openTestDB(t)
	seedJoinTables(t, db)

	rows, err := db.Query(`
		SELECT u.name, o.total
		FROM users AS u
		LEFT JOIN orders AS o ON u.id = o.user_id
		ORDER BY u.name, o.total`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	type pair struct {
		name  string
		total stdsql.NullInt64
	}
	var got []pair
	for rows.Next() {
		var row pair
		if err := rows.Scan(&row.name, &row.total); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []pair{
		{name: "Alice", total: stdsql.NullInt64{Int64: 10, Valid: true}},
		{name: "Alice", total: stdsql.NullInt64{Int64: 20, Valid: true}},
		{name: "Bob", total: stdsql.NullInt64{Int64: 30, Valid: true}},
		{name: "Cara"},
	}
	if len(got) != len(want) {
		t.Fatalf("left joined rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("left joined row %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	var all, matched int64
	if err := db.QueryRow(`
		SELECT COUNT(*), COUNT(o.total)
		FROM users AS u
		LEFT JOIN orders AS o ON u.id = o.user_id`).Scan(&all, &matched); err != nil {
		t.Fatal(err)
	}
	if all != 4 || matched != 3 {
		t.Fatalf("LEFT JOIN counts = (%d, %d), want (4, 3)", all, matched)
	}
}

func TestLeftJoinNullableSideWhereUsesPostJoinNullSemantics(t *testing.T) {
	db := openTestDB(t)
	seedJoinTables(t, db)
	if _, err := db.Exec(`INSERT INTO orders VALUES (?)`,
		`{"id":"o-null","user_id":"u2","total":null}`,
	); err != nil {
		t.Fatal(err)
	}

	rows, err := db.Query(`
		SELECT u.id, o.id, u.name, o.total
		FROM users AS u
		LEFT JOIN orders AS o ON u.id = o.user_id
		WHERE o.total IS NULL
		ORDER BY u.id, o.id`)
	if err != nil {
		t.Fatal(err)
	}
	columns, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		t.Fatal(err)
	}
	if len(columns) != 4 || columns[0] != "id" || columns[1] != "o.id" ||
		columns[2] != "name" || columns[3] != "o.total" {
		_ = rows.Close()
		t.Fatalf("nullable-side LEFT JOIN columns = %v, want [id o.id name o.total]", columns)
	}
	type result struct {
		userID  string
		orderID stdsql.NullString
		name    string
		total   stdsql.NullInt64
	}
	var got []result
	for rows.Next() {
		var row result
		if err := rows.Scan(&row.userID, &row.orderID, &row.name, &row.total); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	want := []result{
		{userID: "u2", orderID: stdsql.NullString{String: "o-null", Valid: true}, name: "Bob"},
		{userID: "u3", name: "Cara"},
	}
	if len(got) != len(want) {
		t.Fatalf("nullable-side LEFT JOIN rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("nullable-side LEFT JOIN row %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	var users int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM users`).Scan(&users); err != nil {
		t.Fatalf("query after nullable-side LEFT JOIN: %v", err)
	}
	if users != 3 {
		t.Fatalf("recovery user count = %d, want 3", users)
	}
}

func TestNaturalInnerJoinProjectsEveryMatchingPair(t *testing.T) {
	db := openTestDB(t)
	seedJoinTables(t, db)

	rows, err := db.Query(`
		SELECT u.name, o.total
		FROM users AS u
		JOIN orders AS o ON u.id = o.user_id
		ORDER BY o.total`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	type pair struct {
		name  string
		total int64
	}
	var got []pair
	for rows.Next() {
		var row pair
		if err := rows.Scan(&row.name, &row.total); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []pair{{"Alice", 10}, {"Alice", 20}, {"Bob", 30}}
	if len(got) != len(want) {
		t.Fatalf("joined rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("joined row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestRightJoinPreservesRightRelation(t *testing.T) {
	db := openTestDB(t)
	seedJoinTables(t, db)

	rows, err := db.Query(`
		SELECT o.id, u.name
		FROM orders AS o
		RIGHT JOIN users AS u ON o.user_id = u.id
		ORDER BY u.name, o.id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	type pair struct {
		orderID stdsql.NullString
		name    string
	}
	var got []pair
	for rows.Next() {
		var row pair
		if err := rows.Scan(&row.orderID, &row.name); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []pair{
		{orderID: stdsql.NullString{String: "o1", Valid: true}, name: "Alice"},
		{orderID: stdsql.NullString{String: "o2", Valid: true}, name: "Alice"},
		{orderID: stdsql.NullString{String: "o3", Valid: true}, name: "Bob"},
		{name: "Cara"},
	}
	if len(got) != len(want) {
		t.Fatalf("right joined rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("right joined row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestUsingJoinMatchesSameNamedField(t *testing.T) {
	db := openTestDB(t)
	for _, statement := range []string{
		`CREATE TABLE using_left (PRIMARY KEY (id))`,
		`CREATE TABLE using_right (PRIMARY KEY (id))`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	for _, document := range []string{
		`{"id":"same","name":"left"}`,
		`{"id":"left-only","name":"left"}`,
	} {
		if _, err := db.Exec(`INSERT INTO using_left VALUES (?)`, document); err != nil {
			t.Fatal(err)
		}
	}
	for _, document := range []string{
		`{"id":"same","name":"right"}`,
		`{"id":"right-only","name":"right"}`,
	} {
		if _, err := db.Exec(`INSERT INTO using_right VALUES (?)`, document); err != nil {
			t.Fatal(err)
		}
	}
	var got string
	if err := db.QueryRow(`
		SELECT l.name
		FROM using_left AS l
		JOIN using_right AS r USING (id)`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "left" {
		t.Fatalf("USING result = %q, want left", got)
	}
}

func TestNaturalJoinInsideTransactionReadsItsOverlay(t *testing.T) {
	db := openTestDB(t)
	seedJoinTables(t, db)

	transaction, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer transaction.Rollback()
	if _, err := transaction.Exec(
		`INSERT INTO orders VALUES (?)`,
		`{"id":"pending","user_id":"u2","total":99}`,
	); err != nil {
		t.Fatal(err)
	}

	var name string
	if err := transaction.QueryRow(`
		SELECT u.name
		FROM orders AS o
		JOIN users AS u ON o.user_id = u.id
		WHERE o.id = 'pending'`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "Bob" {
		t.Fatalf("joined pending row name = %q, want Bob", name)
	}
}

func TestNaturalJoinOverLazyEmptyTablePreservesAggregateShape(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE users (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE orders (PRIMARY KEY (id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO users VALUES (?)`, `{"id":"u1","name":"Only"}`,
	); err != nil {
		t.Fatal(err)
	}

	var count int64
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM orders AS o
		JOIN users AS u ON o.user_id = u.id`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("empty joined COUNT(*) = %d, want 0", count)
	}
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM users AS u
		LEFT JOIN orders AS o ON u.id = o.user_id`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("LEFT JOIN over lazy empty table COUNT(*) = %d, want 1", count)
	}
}

func TestJoinTreatsDollarKeyAsAnOrdinaryJSONField(t *testing.T) {
	db := openTestDB(t)
	seedJoinTables(t, db)

	var count int64
	err := db.QueryRow(`
		SELECT COUNT(*)
		FROM orders AS o
		JOIN users AS u ON o.user_id = u."$key"`).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf(`JOIN against JSON field "$key" count = %d, want 3`, count)
	}
}

func TestJoinMaterializationBudgetRejectsBeforeBuild(t *testing.T) {
	budget := joinMaterializationBudget{limit: driverMinimumQueryMemory}
	document := make([]byte, driverMinimumQueryMemory)
	err := budget.add("orders", []byte("o1"), document)
	if !errors.Is(err, ErrJoinMaterializationTooLarge) {
		t.Fatalf("budget error = %v, want ErrJoinMaterializationTooLarge", err)
	}
	if budget.used != 0 {
		t.Fatalf("rejected budget used = %d, want 0", budget.used)
	}
}

func TestMaterializeJoinRowsSinglePassAndBudgetAbort(t *testing.T) {
	deps := []physicalDependency{
		{name: "users", pos: 0},
		{name: "orders", pos: 1},
	}

	t.Run("single pass", func(t *testing.T) {
		c := &conn{}
		passes := 0
		rows := func(visit joinRowVisitor) error {
			passes++
			if err := visit("users", []byte("u1"), []byte(`{"id":"u1"}`)); err != nil {
				return err
			}
			return visit("orders", []byte("o1"), []byte(`{"id":"o1","user_id":"u1"}`))
		}
		if _, err := c.materializeJoinRows(deps, "users", rows); err != nil {
			t.Fatalf("materializeJoinRows: %v", err)
		}
		if passes != 1 {
			t.Fatalf("materializeJoinRows invoked row source %d times, want 1", passes)
		}
	})

	t.Run("immediate budget abort", func(t *testing.T) {
		c := &conn{}
		c.exec.Options.MemoryBytes = driverMinimumQueryMemory
		passes := 0
		visited := 0
		oversized := make([]byte, driverMinimumQueryMemory)
		rows := func(visit joinRowVisitor) error {
			passes++
			visited++
			if err := visit("users", []byte("u1"), []byte(`{"id":"u1"}`)); err != nil {
				return err
			}
			visited++
			if err := visit("orders", []byte("o1"), oversized); err != nil {
				return err
			}
			visited++
			return visit("orders", []byte("o2"), []byte(`{"id":"o2"}`))
		}
		_, err := c.materializeJoinRows(deps, "users", rows)
		if !errors.Is(err, ErrJoinMaterializationTooLarge) {
			t.Fatalf("error = %v, want ErrJoinMaterializationTooLarge", err)
		}
		if passes != 1 {
			t.Fatalf("passes = %d, want 1", passes)
		}
		if visited != 2 {
			t.Fatalf("visited = %d rows, want 2 (abort immediately on oversized row)", visited)
		}
	})
}

func BenchmarkDurableJoinMaterialize(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench-join.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE users (PRIMARY KEY (id))`); err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE orders (PRIMARY KEY (id))`); err != nil {
		b.Fatal(err)
	}
	insertBatch := func(table string, count int, makeDoc func(int) string) {
		for start := 0; start < count; start += 64 {
			end := min(start+64, count)
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			for i := start; i < end; i++ {
				if _, err := tx.Exec(`INSERT INTO `+table+` VALUES (?)`, makeDoc(i)); err != nil {
					_ = tx.Rollback()
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
	}
	insertBatch("users", 500, func(i int) string {
		return fmt.Sprintf(`{"id":"u%04d","name":"user-%04d","region":"r%d"}`, i, i, i%8)
	})
	insertBatch("orders", 2000, func(i int) string {
		return fmt.Sprintf(`{"id":"o%05d","user_id":"u%04d","total":%d}`, i, i%500, (i%100)*10)
	})
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}

	raw, err := (Driver{}).Open(path)
	if err != nil {
		b.Fatal(err)
	}
	connection := raw.(*conn)
	defer connection.Close()

	ctx := context.Background()
	connection.db.mu.RLock()
	named := []durable.NamedCollection{
		{Name: "users", Collection: connection.db.tables["users"].collection},
		{Name: "orders", Collection: connection.db.tables["orders"].collection},
	}
	var catalog durable.DatabaseSnapshot
	err = durable.SnapshotCollectionsIntoContext(ctx, &catalog, named)
	connection.db.mu.RUnlock()
	if err != nil {
		b.Fatal(err)
	}
	defer catalog.Close()

	deps := []physicalDependency{
		{name: "users", pos: 0},
		{name: "orders", pos: 1},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := connection.materializeDurableJoinSource(ctx, &catalog, "users", deps)
		if err != nil {
			b.Fatal(err)
		}
	}
}
