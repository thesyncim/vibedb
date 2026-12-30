package driver

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"testing"
)

func openFloat4TestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func openFloat4DurableTestDB(t *testing.T) *sql.DB {
	t.Helper()
	path := t.TempDir() + "/float4.db"
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func requireSQLState(t *testing.T, err error, wantState, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with SQLSTATE %s (%q), got nil", wantState, wantSubstr)
	}
	var st interface{ SQLState() string }
	if !errors.As(err, &st) {
		t.Fatalf("error %v does not expose SQLState(); want %s", err, wantState)
	}
	if got := st.SQLState(); got != wantState {
		t.Fatalf("SQLState = %q, want %q (err=%v)", got, wantState, err)
	}
	if wantSubstr != "" && !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(wantSubstr)) {
		t.Fatalf("error %q does not contain %q", err.Error(), wantSubstr)
	}
}

func TestFloat4PrecisionAndRange(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		open func(*testing.T) *sql.DB
	}{
		{"durable", openFloat4DurableTestDB},
		{"memory", openFloat4TestDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "memory" {
				t.Skip("typed column coercion is durable-table path; verify durable below")
			}
			db := tc.open(t)
			_, err := db.ExecContext(ctx, `CREATE TABLE f4t (
				id integer PRIMARY KEY,
				r real,
				f4 float4,
				f8 float8,
				d double precision,
				p24 float(24),
				p25 float(25)
			)`)
			if err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}

			// Rounding: float32 rounds 1.23456789 -> 1.2345679; float8 preserves 1.23456789.
			if _, err := db.ExecContext(ctx, `INSERT INTO f4t (id, r, f4, f8, d, p24, p25) VALUES (1, 1.23456789, '1.23456789', 1.23456789, 1.23456789, 1.23456789, 1.23456789)`); err != nil {
				t.Fatalf("INSERT rounding: %v", err)
			}
			var r, f4, f8, d, p24, p25 float64
			if err := db.QueryRowContext(ctx, `SELECT r, f4, f8, d, p24, p25 FROM f4t WHERE id = 1`).Scan(&r, &f4, &f8, &d, &p24, &p25); err != nil {
				t.Fatalf("SELECT rounding: %v", err)
			}
			wantF32 := 1.2345679
			if r != wantF32 || f4 != wantF32 || p24 != wantF32 {
				t.Fatalf("float4 cols = (%v, %v, %v), want float32-rounded %v", r, f4, p24, wantF32)
			}
			if f8 != 1.23456789 || d != 1.23456789 || p25 != 1.23456789 {
				t.Fatalf("float8 cols = (%v, %v, %v), want 1.23456789", f8, d, p25)
			}

			// Negative zero canonicalizes to +0.
			if _, err := db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (2, '-0.0')`); err != nil {
				t.Fatalf("INSERT -0.0: %v", err)
			}
			var negZero float64
			if err := db.QueryRowContext(ctx, `SELECT r FROM f4t WHERE id = 2`).Scan(&negZero); err != nil {
				t.Fatalf("SELECT -0.0: %v", err)
			}
			if negZero != 0 || math.Signbit(negZero) {
				t.Fatalf("expected canonical +0, got %v (signbit=%v)", negZero, math.Signbit(negZero))
			}

			// Overflow: 1e40 exceeds float32 max (~3.4e38). Text input uses
			// "real out of range"; numeric cast distinguishes overflow vs underflow.
			_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (3, '1e40')`)
			requireSQLState(t, err, "22003", "real out of range")
			_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (4, 1e40)`)
			requireSQLState(t, err, "22003", "value out of range: overflow")
			_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, f4) VALUES (5, '-1e40')`)
			requireSQLState(t, err, "22003", "real out of range")

			// Underflow: 1e-50 is below smallest float32 subnormal (~1.4e-45).
			_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (6, '1e-50')`)
			requireSQLState(t, err, "22003", "real out of range")
			_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (7, 1e-50)`)
			requireSQLState(t, err, "22003", "value out of range: underflow")

			// Explicit float8 -> float4 cast overflow/underflow parity (PG 18.6).
			for _, tc := range []struct {
				id   int
				expr string
				want string
			}{
				{13, `'10e70'::float8`, "value out of range: overflow"},
				{14, `'-10e70'::float8`, "value out of range: overflow"},
				{15, `'10e-70'::float8`, "value out of range: underflow"},
				{16, `'-10e-70'::float8`, "value out of range: underflow"},
			} {
				_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (?, `+tc.expr+`)`, tc.id)
				requireSQLState(t, err, "22003", tc.want)
			}

			// Invalid syntax -> 22P02.
			_, err = db.ExecContext(ctx, `INSERT INTO f4t (id, r) VALUES (8, 'not-a-float')`)
			requireSQLState(t, err, "22P02", "invalid input syntax for type real")

			// Valid double precision values outside float32 range still fit float8.
			if _, err := db.ExecContext(ctx, `INSERT INTO f4t (id, f8) VALUES (9, 1e40)`); err != nil {
				t.Fatalf("INSERT float8 1e40 failed: %v", err)
			}

			// Prepared statement inserts.
			ps, err := db.PrepareContext(ctx, `INSERT INTO f4t (id, r) VALUES ($1, $2)`)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			defer ps.Close()
			if _, err := ps.ExecContext(ctx, 10, 1.23456789); err != nil {
				t.Fatalf("prepared INSERT valid float: %v", err)
			}
			var got10 float64
			if err := db.QueryRowContext(ctx, `SELECT r FROM f4t WHERE id = 10`).Scan(&got10); err != nil {
				t.Fatalf("SELECT id=10: %v", err)
			}
			if got10 != wantF32 {
				t.Fatalf("prepared float4 = %v, want %v", got10, wantF32)
			}
			_, err = ps.ExecContext(ctx, 11, 1e40)
			requireSQLState(t, err, "22003", "value out of range: overflow")
			_, err = ps.ExecContext(ctx, 12, "bad-float")
			requireSQLState(t, err, "22P02", "invalid input syntax for type real")
		})
	}
}

func TestFloat4AlterColumnAndCopy(t *testing.T) {
	ctx := context.Background()
	db := openFloat4DurableTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE af (id integer PRIMARY KEY, x double precision)`); err != nil {
		t.Fatalf("CREATE TABLE af: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO af (id, x) VALUES (1, 1.23456789)`); err != nil {
		t.Fatalf("INSERT af: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE af ALTER COLUMN x TYPE real`); err != nil {
		t.Fatalf("ALTER COLUMN TYPE real: %v", err)
	}
	var got float64
	if err := db.QueryRowContext(ctx, `SELECT x FROM af WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("SELECT af: %v", err)
	}
	wantF32 := 1.2345679
	if got != wantF32 {
		t.Fatalf("after ALTER TYPE real, x = %v, want %v", got, wantF32)
	}

	// Overflow on ALTER COLUMN TYPE real must fail with 22003.
	if _, err := db.ExecContext(ctx, `CREATE TABLE af_big (id integer PRIMARY KEY, x double precision)`); err != nil {
		t.Fatalf("CREATE TABLE af_big: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO af_big (id, x) VALUES (1, 1e40)`); err != nil {
		t.Fatalf("INSERT af_big: %v", err)
	}
	_, err := db.ExecContext(ctx, `ALTER TABLE af_big ALTER COLUMN x TYPE real`)
	requireSQLState(t, err, "22003", "value out of range: overflow")

	// COPY path via direct Session.CopyIn / CopyBulkWriter.
	path := t.TempDir() + "/copy_f4.db"
	conn, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer conn.Close()
	sess, err := conn.NewSession(ctx)
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE cf (id integer PRIMARY KEY, r real)`); err != nil {
		t.Fatalf("CREATE TABLE cf: %v", err)
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	w, ok, err := sess.BeginCopyBulk(ctx, "cf", []string{"id", "r"})
	if err != nil {
		t.Fatalf("BeginCopyBulk: %v", err)
	}
	if !ok || w == nil {
		t.Fatalf("BeginCopyBulk returned (w=%v, ok=%v) for cf(id integer, r real)", w, ok)
	}
	idBatch := CopyColumnBatch{Kind: CopyColumnInt64, Ints: []int64{1}}
	rBatch := CopyColumnBatch{Kind: CopyColumnFloat64, Floats: []float64{1.23456789}}
	if err := w.WriteBatch([]CopyColumnBatch{idBatch, rBatch}, 1); err != nil {
		t.Fatalf("WriteBatch valid: %v", err)
	}
	// Overflow must fail with 22003.
	err = w.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{2}},
		{Kind: CopyColumnFloat64, Floats: []float64{1e40}},
	}, 1)
	requireSQLState(t, err, "22003", "real out of range")
	w.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	cur, err := sess.Query(ctx, `SELECT r FROM cf WHERE id = 1`)
	if err != nil {
		t.Fatalf("Query cf: %v", err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("expected 1 row from cf")
	}
	fv, ok := cur.Cell(0).Float64()
	if !ok || fv != wantF32 {
		t.Fatalf("COPY cf r = (%v, ok=%v), want %v", fv, ok, wantF32)
	}
}
