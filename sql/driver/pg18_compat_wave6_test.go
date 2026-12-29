package driver

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"
)

func TestPG18Wave6MultiLevelCorrelatedScalarWhere(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	for _, ddl := range []string{
		`CREATE TABLE ta (id integer PRIMARY KEY, val integer)`,
		`CREATE TABLE tb (id integer PRIMARY KEY, aval integer)`,
		`CREATE TABLE tc (aid integer PRIMARY KEY)`,
		`INSERT INTO ta VALUES (1, 10), (2, 20), (3, 30)`,
		`INSERT INTO tb VALUES (100, 10), (200, 20), (300, 99)`,
		`INSERT INTO tc VALUES (1), (2), (3), (4)`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	rows, err := db.QueryContext(ctx, `
		SELECT tc.aid, (
			SELECT tb.id
			FROM tb
			WHERE tb.aval = (SELECT ta.val FROM ta WHERE ta.id = tc.aid)
		) AS tb_id
		FROM tc
		ORDER BY tc.aid`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	defer rows.Close()

	type row struct {
		aid int64
		id  sql.NullInt64
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.aid, &r.id); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []row{
		{1, sql.NullInt64{Int64: 100, Valid: true}},
		{2, sql.NullInt64{Int64: 200, Valid: true}},
		{3, sql.NullInt64{Valid: false}},
		{4, sql.NullInt64{Valid: false}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestPG18Wave6DerivedDeclaredStarExpansion(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	for _, ddl := range []string{
		`CREATE TABLE yy (pkyy integer PRIMARY KEY, pkxx integer)`,
		`INSERT INTO yy VALUES (101, 1), (201, 2), (301, NULL)`,
		`CREATE TABLE int4_tbl (f1 integer)`,
		`INSERT INTO int4_tbl VALUES (1), (2), (3)`,
		`CREATE TABLE sj (a integer, b integer)`,
		`INSERT INTO sj VALUES (42, 1), (7, 1), (9, 2)`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	t.Run("left join derived select star", func(t *testing.T) {
		rows, err := db.QueryContext(ctx, `
			SELECT yy.pkyy, yya.pkyy
			FROM yy
			LEFT JOIN (SELECT * FROM yy WHERE pkyy = 101) AS yya ON yy.pkyy = yya.pkyy
			ORDER BY yy.pkyy`)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		defer rows.Close()
		var got [][2]sql.NullInt64
		for rows.Next() {
			var r [2]sql.NullInt64
			if err := rows.Scan(&r[0], &r[1]); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		want := [][2]sql.NullInt64{
			{{Int64: 101, Valid: true}, {Int64: 101, Valid: true}},
			{{Int64: 201, Valid: true}, {}},
			{{Int64: 301, Valid: true}, {}},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("derived select star plus scalar", func(t *testing.T) {
		rows, err := db.QueryContext(ctx, `
			SELECT f1, ss1 AS relabel
			FROM (
				SELECT *, (SELECT sum(f1) FROM int4_tbl b WHERE b.f1 >= a.f1) AS ss1
				FROM int4_tbl a
			) ss
			ORDER BY f1`)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		defer rows.Close()
		var got [][2]int64
		for rows.Next() {
			var r [2]int64
			if err := rows.Scan(&r[0], &r[1]); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		want := [][2]int64{{1, 6}, {2, 5}, {3, 3}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("left join derived select star plus literal", func(t *testing.T) {
		rows, err := db.QueryContext(ctx, `
			SELECT t1.pkyy, ss.phv
			FROM yy t1
			LEFT JOIN (SELECT *, 42 AS phv FROM yy t2) ss ON t1.pkyy = ss.pkyy
			ORDER BY t1.pkyy`)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		defer rows.Close()
		var got [][2]int64
		for rows.Next() {
			var r [2]int64
			if err := rows.Scan(&r[0], &r[1]); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		want := [][2]int64{{101, 42}, {201, 42}, {301, 42}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("derived multi-table qualified star in join", func(t *testing.T) {
		rows, err := db.QueryContext(ctx, `
			SELECT t4.a, t3.a1
			FROM (SELECT t1.*, t2.a AS a1 FROM sj t1, sj t2 WHERE t1.b = t2.b) AS t3
			JOIN sj t4 ON (t4.a = t3.a)
			WHERE t3.a1 = 42
			ORDER BY t4.a`)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		defer rows.Close()
		var got [][2]int64
		for rows.Next() {
			var r [2]int64
			if err := rows.Scan(&r[0], &r[1]); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		want := [][2]int64{{7, 42}, {42, 42}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("missing column in joined derived relation reports alias", func(t *testing.T) {
		rows, err := db.QueryContext(ctx, `
			SELECT yy.pkyy
			FROM yy
			LEFT JOIN (SELECT pkyy FROM yy) AS yya ON yy.pkyy = yya.missing_col`)
		if rows != nil {
			rows.Close()
		}
		if err == nil {
			t.Fatal("expected undefined column error, got nil")
		}
		if !strings.Contains(err.Error(), `relation "yya" has no column "missing_col"`) {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}
