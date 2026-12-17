package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestWithPrepared(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			path := ":memory:"
			if mode == "file" {
				path = filepath.Join(t.TempDir(), "scoped.db")
			}
			db, err := OpenPool(path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err := c.ExecContext(ctx, "CREATE TABLE things(id INTEGER PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
			sentinel := errors.New("stop")
			var saved *Prepared
			err = WithPrepared(ctx, c, "INSERT INTO things(id) VALUES(?)", func(p *Prepared) error {
				saved = p
				args := []any{int64(10000)}
				for i := 0; i < 2; i++ {
					args[0] = int64(10000 + i)
					if _, err := p.Exec(ctx, args); err != nil {
						return err
					}
				}
				return sentinel
			})
			if err != sentinel {
				t.Fatal(err)
			}
			if _, err := saved.Exec(ctx, []any{int64(1)}); !errors.Is(err, ErrPreparedClosed) {
				t.Fatalf("escaped statement: %v", err)
			}
			var cur Cursor
			err = WithPrepared(ctx, c, "SELECT id FROM things", func(p *Prepared) error {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					return err
				}
				if !cur.Next() {
					return errors.New("missing first row")
				}
				return nil // leave the cursor open to exercise automatic cleanup
			})
			if err != nil {
				t.Fatal(err)
			}
			if cur.Next() {
				t.Fatal("escaped cursor")
			}
			var n int
			if err := c.QueryRowContext(ctx, "SELECT count(*) FROM things").Scan(&n); err != nil || n != 2 {
				t.Fatal(n, err)
			}
			tx, err := c.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			unexpected := func(*Prepared) error { t.Fatal("unexpected callback"); return nil }
			err = WithPrepared(ctx, c, "SELECT id FROM things", unexpected)
			if rollback := tx.Rollback(); rollback != nil {
				t.Fatal(rollback)
			}
			if !errors.Is(err, ErrTransactionActive) {
				t.Fatal(err)
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if err = WithPrepared(canceled, c, "SELECT id FROM things", unexpected); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if err = WithPrepared(ctx, c, "INVALID SQL", unexpected); err == nil {
				t.Fatal("invalid SQL accepted")
			}
			if err = c.PingContext(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWithPreparedPanic(t *testing.T) {
	ctx := t.Context()
	db := OpenMemory()
	defer db.Close()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err = c.ExecContext(ctx, "CREATE TABLE things(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	var saved *Prepared
	func() {
		defer func() {
			if recover() != "stop" {
				t.Fatal("expected panic")
			}
		}()
		_ = WithPrepared(ctx, c, "SELECT id FROM things", func(p *Prepared) error { saved = p; panic("stop") })
	}()
	if _, err := saved.Query(ctx, nil); !errors.Is(err, ErrPreparedClosed) {
		t.Fatal(err)
	}
}

func scopedProcedureConn(t testing.TB) *sql.Conn {
	t.Helper()
	ctx := t.Context()
	db := OpenMemory()
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	for _, q := range []string{"CREATE TABLE things(id INTEGER PRIMARY KEY)", "INSERT INTO things(id) VALUES(5)",
		"CREATE PROCEDURE purge(k INTEGER) LANGUAGE plpgsql AS $$ DECLARE q TEXT := 'DELETE FROM things WHERE id=$1'; BEGIN EXECUTE q USING k; END; $$"} {
		if _, err = c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

const scopedCall = "CALL purge(?)"

func TestWithPreparedWarm(t *testing.T) {
	c := scopedProcedureConn(t)
	ctx := t.Context()
	args := []any{int64(10000)}
	err := WithPrepared(ctx, c, scopedCall, func(p *Prepared) error {
		run := func() {
			if _, err := p.Exec(ctx, args); err != nil {
				t.Fatal(err)
			}
		}
		run()
		assertZeroAllocs(t, "WithPrepared", 1000, run)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func BenchmarkWithPrepared(b *testing.B) {
	c := scopedProcedureConn(b)
	ctx := b.Context()
	args := []any{int64(10000)}
	b.Run("sql", func(b *testing.B) {
		p, err := c.PrepareContext(ctx, scopedCall)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		if _, err = p.ExecContext(ctx, args...); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err = p.ExecContext(ctx, args...); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("native", func(b *testing.B) {
		err := WithPrepared(ctx, c, scopedCall, func(p *Prepared) error {
			if _, err := p.Exec(ctx, args); err != nil {
				return err
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := p.Exec(ctx, args); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	})
	for _, mode := range []string{"sql_batch_256", "native_batch_256"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if mode == "native_batch_256" {
					err := WithPrepared(ctx, c, scopedCall, func(p *Prepared) error {
						for range 256 {
							if _, err := p.Exec(ctx, args); err != nil {
								return err
							}
						}
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
				} else {
					p, err := c.PrepareContext(ctx, scopedCall)
					if err != nil {
						b.Fatal(err)
					}
					for range 256 {
						if _, err = p.ExecContext(ctx, args...); err != nil {
							b.Fatal(err)
						}
					}
					if err = p.Close(); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
