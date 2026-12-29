package query

import (
	"errors"
	"reflect"
	"testing"
)

func TestRecursiveSQLEarlyStopForOuterLimit(t *testing.T) {
	t.Run("infinite union distinct with limit", func(t *testing.T) {
		const sqlText = `WITH RECURSIVE t(n) AS (
			SELECT 1
		UNION
			SELECT n+1 FROM t)
		SELECT * FROM t LIMIT 10`
		stmt, err := PrepareRecursiveSQLStatement(sqlText, RecursiveSQLStatementOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		var exec Exec
		cursor, err := stmt.RunInto(&exec, Source{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for cursor.Next() {
			v, ok := cursor.Cell(0).Int64()
			if !ok {
				t.Fatalf("cell 0 is not int64: %v", cursor.Cell(0))
			}
			got = append(got, v)
		}
		want := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("infinite union all with limit and offset", func(t *testing.T) {
		const sqlText = `WITH RECURSIVE t(n) AS (
			SELECT 1
		UNION ALL
			SELECT n+1 FROM t)
		SELECT n FROM t LIMIT 4 OFFSET 3`
		stmt, err := PrepareRecursiveSQLStatement(sqlText, RecursiveSQLStatementOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		var exec Exec
		cursor, err := stmt.RunInto(&exec, Source{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for cursor.Next() {
			v, ok := cursor.Cell(0).Int64()
			if !ok {
				t.Fatalf("cell 0 is not int64: %v", cursor.Cell(0))
			}
			got = append(got, v)
		}
		want := []int64{4, 5, 6, 7}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("limit 0 returns empty without iterating", func(t *testing.T) {
		const sqlText = `WITH RECURSIVE t(n) AS (
			SELECT 1
		UNION
			SELECT n+1 FROM t)
		SELECT * FROM t LIMIT 0`
		stmt, err := PrepareRecursiveSQLStatement(sqlText, RecursiveSQLStatementOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		var exec Exec
		cursor, err := stmt.RunInto(&exec, Source{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if cursor.Next() {
			t.Fatal("expected 0 rows for LIMIT 0")
		}
	})

	t.Run("explicit recursive row limit still applies below outer limit", func(t *testing.T) {
		const sqlText = `WITH RECURSIVE t(n) AS (
			SELECT 1
		UNION ALL
			SELECT n+1 FROM t)
		SELECT * FROM t LIMIT 10`
		stmt, err := PrepareRecursiveSQLStatement(
			sqlText,
			RecursiveSQLStatementOptions{Limits: RecursiveCTELimits{MaxRows: 3, MaxBytes: -1}},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		var exec Exec
		if _, err := stmt.RunInto(&exec, Source{}, nil); !errors.Is(err, ErrRecursiveRows) {
			t.Fatalf("err = %v, want ErrRecursiveRows", err)
		}
	})

	t.Run("outer where does not prematurely stop fixpoint", func(t *testing.T) {
		const sqlText = `WITH RECURSIVE t(n) AS (
			SELECT 1
		UNION ALL
			SELECT n+1 FROM t WHERE n < 10)
		SELECT n FROM t WHERE n > 5 LIMIT 3`
		stmt, err := PrepareRecursiveSQLStatement(sqlText, RecursiveSQLStatementOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		var exec Exec
		cursor, err := stmt.RunInto(&exec, Source{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for cursor.Next() {
			v, ok := cursor.Cell(0).Int64()
			if !ok {
				t.Fatalf("cell 0 is not int64: %v", cursor.Cell(0))
			}
			got = append(got, v)
		}
		want := []int64{6, 7, 8}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("outer order by does not prematurely stop fixpoint", func(t *testing.T) {
		const sqlText = `WITH RECURSIVE t(n) AS (
			SELECT 1
		UNION ALL
			SELECT n+1 FROM t WHERE n < 5)
		SELECT n FROM t ORDER BY n DESC LIMIT 2`
		stmt, err := PrepareRecursiveSQLStatement(sqlText, RecursiveSQLStatementOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		var exec Exec
		cursor, err := stmt.RunInto(&exec, Source{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for cursor.Next() {
			v, ok := cursor.Cell(0).Int64()
			if !ok {
				t.Fatalf("cell 0 is not int64: %v", cursor.Cell(0))
			}
			got = append(got, v)
		}
		want := []int64{5, 4}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}
