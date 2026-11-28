package driver

import (
	"context"
	"path/filepath"
	"testing"
)

func BenchmarkLayoutCurrentParallel(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "layout_bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	setupSess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	ddl, err := setupSess.Prepare(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY)`)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := ddl.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	_ = ddl.Close()
	_ = setupSess.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Error(err)
			return
		}
		defer sess.Close()
		stmt, err := sess.Prepare(ctx, `SELECT id FROM users WHERE id = ?`)
		if err != nil {
			b.Error(err)
			return
		}
		defer stmt.Close()
		for pb.Next() {
			if !stmt.ReusableForParse() {
				b.Error("expected statement to be reusable")
				return
			}
		}
	})
}

func BenchmarkBeginTxReadCommittedParallel(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "begintx_bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	setupSess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	ddl, err := setupSess.Prepare(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY)`)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := ddl.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	_ = ddl.Close()
	_ = setupSess.Close()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Error(err)
			return
		}
		defer sess.Close()
		for pb.Next() {
			if err := sess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted, ReadOnly: true}); err != nil {
				b.Error(err)
				return
			}
			if err := sess.Rollback(ctx); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func TestLockFreeLayoutEpochAndBeginTxRace(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "layout_race.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	setupSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ddl, err := setupSess.Prepare(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY)`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ddl.Exec(ctx, nil); err != nil {
		t.Fatal(err)
	}
	_ = ddl.Close()
	_ = setupSess.Close()

	// Verify LayoutCurrent / ReusableForParse flip false immediately after DDL.
	checkSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer checkSess.Close()
	prepared, err := checkSess.Prepare(ctx, `SELECT id FROM items WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if !prepared.LayoutCurrent() || !prepared.ReusableForParse() {
		t.Fatal("fresh prepared statement should be current before DDL")
	}

	const readers = 4
	done := make(chan struct{})
	errCh := make(chan error, readers+1)
	for range readers {
		go func() {
			s, err := db.NewSession(ctx)
			if err != nil {
				errCh <- err
				return
			}
			defer s.Close()
			st, err := s.Prepare(ctx, `SELECT id FROM items WHERE id = ?`)
			if err != nil {
				errCh <- err
				return
			}
			defer st.Close()
			for {
				select {
				case <-done:
					errCh <- nil
					return
				default:
				}
				_ = st.LayoutCurrent()
				_ = st.ReusableForParse()
				if err := s.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted, ReadOnly: true}); err != nil {
					errCh <- err
					return
				}
				if err := s.Rollback(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	ddlSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ddlSess.Close()
	for i := 0; i < 4; i++ {
		createIdx, err := ddlSess.Prepare(ctx, `CREATE INDEX idx_items_v ON items (v)`)
		if err != nil {
			close(done)
			t.Fatal(err)
		}
		if _, err := createIdx.Exec(ctx, nil); err != nil {
			_ = createIdx.Close()
			close(done)
			t.Fatal(err)
		}
		_ = createIdx.Close()

		dropIdx, err := ddlSess.Prepare(ctx, `DROP INDEX idx_items_v`)
		if err != nil {
			close(done)
			t.Fatal(err)
		}
		if _, err := dropIdx.Exec(ctx, nil); err != nil {
			_ = dropIdx.Close()
			close(done)
			t.Fatal(err)
		}
		_ = dropIdx.Close()
	}
	close(done)

	for range readers {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent reader failed: %v", err)
		}
	}
	if prepared.LayoutCurrent() || prepared.ReusableForParse() {
		t.Fatal("prepared statement remained current after DDL")
	}
}

func TestLockFreeBeginTxConcurrentCloseRace(t *testing.T) {
	ctx := context.Background()
	for iter := 0; iter < 10; iter++ {
		db, err := Open(filepath.Join(t.TempDir(), "close_race.db"))
		if err != nil {
			t.Fatal(err)
		}
		const workers = 4
		sessions := make([]*Session, workers)
		for i := range sessions {
			s, err := db.NewSession(ctx)
			if err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			sessions[i] = s
		}
		start := make(chan struct{})
		done := make(chan struct{}, workers)
		for _, s := range sessions {
			go func(s *Session) {
				defer func() { done <- struct{}{} }()
				<-start
				for j := 0; j < 200; j++ {
					if err := s.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted, ReadOnly: true}); err != nil {
						return
					}
					_ = s.Rollback(ctx)
				}
			}(s)
		}
		close(start)
		_ = db.Close()
		for range sessions {
			<-done
		}
		for _, s := range sessions {
			_ = s.Close()
		}
	}
}
