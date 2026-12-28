package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestConcurrentGroupCommitMixedAndDupPK(t *testing.T) {
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsyncWritethrough); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	for _, indexed := range []bool{false, true} {
		name := "unindexed"
		if indexed {
			name = "indexed"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.vdb")
			db, connector := openConnectorDB(t, path)
			db.SetMaxOpenConns(40)
			db.SetMaxIdleConns(40)

			if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, v INT, label TEXT)`); err != nil {
				t.Fatal(err)
			}
			if indexed {
				if _, err := db.Exec(`CREATE INDEX items_v_idx ON items (v)`); err != nil {
					t.Fatal(err)
				}
			}

			// Seed rows that concurrent UPDATE/DELETE transactions will target.
			const seedRows = 32
			for i := 1; i <= seedRows; i++ {
				if _, err := db.Exec(fmt.Sprintf(`INSERT INTO items (id, v, label) VALUES (%d, %d, 'seed')`, i, i)); err != nil {
					t.Fatal(err)
				}
			}

			const (
				insertWorkers = 16
				insertPerW    = 8
				dupRacers     = 8
				dupBaseID     = 10000
				dupKeys       = 6
				updateWorkers = 8
				deleteBaseID  = 20000
				deleteKeys    = 8
				selectWorkers = 4
				concurrentDDL = 4
			)

			// Seed rows specifically for DELETE workers.
			for i := range deleteKeys {
				if _, err := db.Exec(fmt.Sprintf(`INSERT INTO items (id, v, label) VALUES (%d, 0, 'del')`, deleteBaseID+i)); err != nil {
					t.Fatal(err)
				}
			}

			ctx := context.Background()
			var wg sync.WaitGroup
			errCh := make(chan error, 64)
			var dupWinners [dupKeys]atomic.Int32
			var dupErrors [dupKeys]atomic.Int32
			var stopReaders atomic.Bool

			// Disjoint simple literal INSERTs (RLock + group commit).
			for w := range insertWorkers {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for j := range insertPerW {
						id := 1000 + worker*100 + j
						stmt := fmt.Sprintf(`INSERT INTO items (id, v, label) VALUES (%d, %d, 'w%d')`, id, j, worker)
						if _, err := db.ExecContext(ctx, stmt); err != nil {
							errCh <- fmt.Errorf("disjoint insert %d: %w", id, err)
							return
						}
					}
				}(w)
			}

			// Intentional duplicate-PK collisions: exactly 1 winner per key.
			startDup := make(chan struct{})
			for r := range dupRacers {
				wg.Add(1)
				go func(racer int) {
					defer wg.Done()
					<-startDup
					for k := range dupKeys {
						id := dupBaseID + k
						stmt := fmt.Sprintf(`INSERT INTO items (id, v, label) VALUES (%d, %d, 'r%d')`, id, racer, racer)
						_, err := db.ExecContext(ctx, stmt)
						if err == nil {
							dupWinners[k].Add(1)
						} else if errors.Is(err, ErrDuplicatePrimaryKey) {
							dupErrors[k].Add(1)
						} else {
							errCh <- fmt.Errorf("dup insert id=%d racer=%d: %w", id, racer, err)
							return
						}
					}
				}(r)
			}
			close(startDup)

			// Concurrent READ COMMITTED single-key UPDATE transactions.
			for w := range updateWorkers {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					targetID := (worker % seedRows) + 1
					for iter := 1; iter <= 6; iter++ {
						tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
						if err != nil {
							errCh <- fmt.Errorf("begin update: %w", err)
							return
						}
						if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE items SET v = %d, label = 'u%d' WHERE id = %d`, iter*10+worker, iter, targetID)); err != nil {
							_ = tx.Rollback()
							errCh <- fmt.Errorf("exec update: %w", err)
							return
						}
						if err := tx.Commit(); err != nil {
							if !errors.Is(err, ErrTransactionConflict) {
								errCh <- fmt.Errorf("commit update: %w", err)
								return
							}
						}
					}
				}(w)
			}

			// Concurrent READ COMMITTED single-key DELETE transactions.
			for k := range deleteKeys {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- fmt.Errorf("begin delete: %w", err)
						return
					}
					if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM items WHERE id = %d`, deleteBaseID+idx)); err != nil {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("exec delete: %w", err)
						return
					}
					if err := tx.Commit(); err != nil {
						errCh <- fmt.Errorf("commit delete: %w", err)
						return
					}
				}(k)
			}

			// Concurrent SELECT readers.
			var readerWG sync.WaitGroup
			for range selectWorkers {
				readerWG.Add(1)
				go func() {
					defer readerWG.Done()
					for !stopReaders.Load() {
						var n int
						if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&n); err != nil {
							errCh <- fmt.Errorf("concurrent select: %w", err)
							return
						}
						if n < 0 {
							errCh <- fmt.Errorf("impossible count %d", n)
							return
						}
					}
				}()
			}

			// Concurrent sibling DDL taking db.mu.Lock().
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range concurrentDDL {
					if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE sib_%d (id INT PRIMARY KEY, x INT)`, i)); err != nil {
						errCh <- fmt.Errorf("ddl create sib_%d: %w", i, err)
						return
					}
				}
			}()

			wg.Wait()
			stopReaders.Store(true)
			readerWG.Wait()
			close(errCh)
			for err := range errCh {
				t.Error(err)
			}

			for k := range dupKeys {
				if got := dupWinners[k].Load(); got != 1 {
					t.Errorf("dup key %d: winners=%d, want 1", dupBaseID+k, got)
				}
				if got := dupErrors[k].Load(); got != dupRacers-1 {
					t.Errorf("dup key %d: dupErrors=%d, want %d", dupBaseID+k, got, dupRacers-1)
				}
			}

			// Verify exact surviving row count.
			wantCount := seedRows + insertWorkers*insertPerW + dupKeys
			var gotCount int
			if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&gotCount); err != nil {
				t.Fatal(err)
			}
			if gotCount != wantCount {
				t.Fatalf("final row count = %d, want %d", gotCount, wantCount)
			}
			for k := range deleteKeys {
				var n int
				if err := db.QueryRow(fmt.Sprintf(`SELECT COUNT(*) FROM items WHERE id = %d`, deleteBaseID+k)).Scan(&n); err != nil {
					t.Fatal(err)
				}
				if n != 0 {
					t.Errorf("deleted key %d still present (%d rows)", deleteBaseID+k, n)
				}
			}

			// Confirm unindexed inserts actually stayed alive and durable.
			if !indexed {
				connector.db.mu.RLock()
				stats := connector.db.tables.get("items").collection.Stats()
				connector.db.mu.RUnlock()
				if journalSyncs(stats) == 0 {
					t.Errorf("expected journal strict syncs > 0, got 0")
				}
			}
		})
	}
}

func TestConcurrentGroupCommitWithPGFTS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, _ := openConnectorDB(t, path)
	db.SetMaxOpenConns(24)
	db.SetMaxIdleConns(24)

	if _, err := db.Exec(`CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX docs_body_fts ON docs USING gin (to_tsvector('english', body))`); err != nil {
		t.Fatal(err)
	}

	const workers = 12
	const perWorker = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := range perWorker {
				id := worker*100 + j + 1
				tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				word := "alpha"
				if j%2 == 1 {
					word = "beta"
				}
				if _, err := tx.Exec(fmt.Sprintf(`INSERT INTO docs (id, body) VALUES (%d, '%s item %d')`, id, word, id)); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	var alphaCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'alpha')`).Scan(&alphaCount); err != nil {
		t.Fatal(err)
	}
	wantAlpha := workers * (perWorker / 2)
	if alphaCount != wantAlpha {
		t.Fatalf("pgfts alpha count = %d, want %d", alphaCount, wantAlpha)
	}
}

func TestConcurrentGroupCommitConflictDetection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, _ := openConnectorDB(t, path)
	db.SetMaxOpenConns(8)

	if _, err := db.Exec(`CREATE TABLE kv (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO kv (id, v) VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}

	// Start a SERIALIZABLE reader/writer transaction that observes id=1.
	txSer, err := db.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
	if err != nil {
		t.Fatal(err)
	}
	var initial int
	if err := txSer.QueryRow(`SELECT v FROM kv WHERE id = 1`).Scan(&initial); err != nil {
		_ = txSer.Rollback()
		t.Fatal(err)
	}

	// Commit a concurrent READ COMMITTED single-key UPDATE via RLock path.
	txRC, err := db.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = txSer.Rollback()
		t.Fatal(err)
	}
	if _, err := txRC.Exec(`UPDATE kv SET v = 20 WHERE id = 1`); err != nil {
		_ = txRC.Rollback()
		_ = txSer.Rollback()
		t.Fatal(err)
	}
	if err := txRC.Commit(); err != nil {
		_ = txSer.Rollback()
		t.Fatal(err)
	}

	// The SERIALIZABLE transaction updating id=1 must detect the conflict.
	if _, err := txSer.Exec(`UPDATE kv SET v = 30 WHERE id = 1`); err != nil {
		_ = txSer.Rollback()
		if !errors.Is(err, ErrTransactionConflict) {
			t.Fatalf("expected ErrTransactionConflict on exec, got %v", err)
		}
		return
	}
	err = txSer.Commit()
	if !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("expected ErrTransactionConflict on commit, got %v", err)
	}
}

func BenchmarkConcurrentSQLGroupCommit(b *testing.B) {
	prev := pageio.EffectiveWALSyncMethod()
	b.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	modes := []struct {
		name   string
		method pageio.WALSyncMethod
	}{
		{"fsync", pageio.WALSyncFsync},
		{"fsync_writethrough", pageio.WALSyncFsyncWritethrough},
	}
	conns := []int{1, 8, 16, 32}

	for _, mode := range modes {
		for _, c := range conns {
			b.Run(fmt.Sprintf("%s/insert/%dc", mode.name, c), func(b *testing.B) {
				if err := pageio.SetDefaultWALSyncMethod(mode.method); err != nil {
					b.Fatal(err)
				}
				path := filepath.Join(b.TempDir(), "catalog.vdb")
				raw, err := (Driver{}).OpenConnector(path)
				if err != nil {
					b.Fatal(err)
				}
				connector := raw.(*dbConnector)
				db := stdsql.OpenDB(connector)
				defer db.Close()
				db.SetMaxOpenConns(c)
				db.SetMaxIdleConns(c)
				if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, v INT, label TEXT)`); err != nil {
					b.Fatal(err)
				}
				if _, err := db.Exec(`INSERT INTO items (id, v, label) VALUES (0, 0, 'warm')`); err != nil {
					b.Fatal(err)
				}
				pool := make([]*stdsql.Conn, c)
				for i := range c {
					pool[i], err = db.Conn(context.Background())
					if err != nil {
						b.Fatal(err)
					}
					defer pool[i].Close()
				}
				var idSeq atomic.Int64
				connector.db.mu.RLock()
				before := connector.db.tables.get("items").collection.Stats()
				connector.db.mu.RUnlock()

				totalOps := max(b.N, c*8)
				perG := totalOps / c
				rem := totalOps % c
				b.ResetTimer()
				start := time.Now()
				var wg sync.WaitGroup
				for g := range c {
					n := perG
					if g < rem {
						n++
					}
					wg.Add(1)
					go func(cn *stdsql.Conn) {
						defer wg.Done()
						for range n {
							id := idSeq.Add(1)
							if _, err := cn.ExecContext(context.Background(), fmt.Sprintf(`INSERT INTO items (id, v, label) VALUES (%d, %d, 'bench')`, id, id)); err != nil {
								b.Error(err)
								return
							}
						}
					}(pool[g])
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()

				connector.db.mu.RLock()
				after := connector.db.tables.get("items").collection.Stats()
				connector.db.mu.RUnlock()
				syncs := journalSyncs(after) - journalSyncs(before)
				opsPerSync := float64(totalOps)
				if syncs > 0 {
					opsPerSync = float64(totalOps) / float64(syncs)
				}
				b.ReportMetric(float64(totalOps)/elapsed.Seconds(), "ops/s")
				b.ReportMetric(float64(elapsed.Microseconds())/1000.0/float64(totalOps), "ms/op")
				b.ReportMetric(opsPerSync, "ops/sync")
			})

			b.Run(fmt.Sprintf("%s/update/%dc", mode.name, c), func(b *testing.B) {
				if err := pageio.SetDefaultWALSyncMethod(mode.method); err != nil {
					b.Fatal(err)
				}
				path := filepath.Join(b.TempDir(), "catalog.vdb")
				raw, err := (Driver{}).OpenConnector(path)
				if err != nil {
					b.Fatal(err)
				}
				connector := raw.(*dbConnector)
				db := stdsql.OpenDB(connector)
				defer db.Close()
				db.SetMaxOpenConns(c)
				db.SetMaxIdleConns(c)
				if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, v INT, label TEXT)`); err != nil {
					b.Fatal(err)
				}
				for i := range c {
					if _, err := db.Exec(fmt.Sprintf(`INSERT INTO items (id, v, label) VALUES (%d, 0, 'seed')`, i+1)); err != nil {
						b.Fatal(err)
					}
				}
				pool := make([]*stdsql.Conn, c)
				for i := range c {
					pool[i], err = db.Conn(context.Background())
					if err != nil {
						b.Fatal(err)
					}
					defer pool[i].Close()
				}

				connector.db.mu.RLock()
				before := connector.db.tables.get("items").collection.Stats()
				connector.db.mu.RUnlock()

				totalOps := max(b.N, c*8)
				perG := totalOps / c
				rem := totalOps % c
				b.ResetTimer()
				start := time.Now()
				var wg sync.WaitGroup
				for g := range c {
					n := perG
					if g < rem {
						n++
					}
					wg.Add(1)
					go func(worker int, cn *stdsql.Conn) {
						defer wg.Done()
						id := worker + 1
						for iter := range n {
							tx, err := cn.BeginTx(context.Background(), &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
							if err != nil {
								b.Error(err)
								return
							}
							if _, err := tx.Exec(fmt.Sprintf(`UPDATE items SET v = %d WHERE id = %d`, iter+1, id)); err != nil {
								_ = tx.Rollback()
								b.Error(err)
								return
							}
							if err := tx.Commit(); err != nil {
								b.Error(err)
								return
							}
						}
					}(g, pool[g])
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()

				connector.db.mu.RLock()
				after := connector.db.tables.get("items").collection.Stats()
				connector.db.mu.RUnlock()
				syncs := journalSyncs(after) - journalSyncs(before)
				opsPerSync := float64(totalOps)
				if syncs > 0 {
					opsPerSync = float64(totalOps) / float64(syncs)
				}
				b.ReportMetric(float64(totalOps)/elapsed.Seconds(), "ops/s")
				b.ReportMetric(float64(elapsed.Microseconds())/1000.0/float64(totalOps), "ms/op")
				b.ReportMetric(opsPerSync, "ops/sync")
			})
		}
	}
}

func TestConcurrentFastInsertAndDirectUpdateGroupCommit(t *testing.T) {
	for _, method := range []pageio.WALSyncMethod{pageio.WALSyncFsync, pageio.WALSyncFsyncWritethrough} {
		t.Run(method.String(), func(t *testing.T) {
			prev := pageio.EffectiveWALSyncMethod()
			if err := pageio.SetDefaultWALSyncMethod(method); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

			ctx := context.Background()
			dbPath := filepath.Join(t.TempDir(), "fast_gc.db")
			db, err := Open(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			const sessions = 16
			sess := make([]*Session, sessions)
			for i := range sessions {
				sess[i], err = db.NewSession(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer sess[i].Close()
			}
			execOne := func(s *Session, q string) {
				t.Helper()
				p, err := s.Prepare(ctx, q)
				if err != nil {
					t.Fatalf("prepare %q: %v", q, err)
				}
				defer p.Close()
				if _, err := p.Exec(ctx, nil); err != nil {
					t.Fatalf("exec %q: %v", q, err)
				}
			}

			// Match pgcompare's indexed + PGFTS generated-column items schema.
			execOne(sess[0], `CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`)
			execOne(sess[0], `CREATE INDEX items_grp_idx ON items (grp)`)
			execOne(sess[0], `CREATE INDEX items_tsv_gin ON items USING gin (tsv)`)
			for i := 1; i <= sessions; i++ {
				execOne(sess[0], fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, 0, 'consensus raft item %d')`, i, i%4, i))
			}

			// 1. Concurrent 16c ExecDirectPGv3Int64 disjoint updates + hot-key contention.
			const hotID = int64(1)
			const hotIters = 10
			const disjointIters = 12
			preps := make([]*Prepared, sessions)
			for i := range sessions {
				preps[i], err = sess[i].Prepare(ctx, `UPDATE items SET val = val + 1 WHERE id = $1`)
				if err != nil {
					t.Fatal(err)
				}
				defer preps[i].Close()
			}

			var before uint64
			sess[0].conn.db.mu.RLock()
			before = journalSyncs(sess[0].conn.db.tables.get("items").collection.Stats())
			sess[0].conn.db.mu.RUnlock()

			var wg sync.WaitGroup
			errCh := make(chan error, sessions*4)
			start := make(chan struct{})
			for i := range sessions {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-start
					ownID := int64(idx + 1)
					for range disjointIters {
						aff, h, err := preps[idx].ExecDirectPGv3Int64(ctx, [2]int64{ownID, 0}, 1)
						if err != nil {
							errCh <- fmt.Errorf("disjoint update id=%d: %w", ownID, err)
							return
						}
						if !h {
							if _, err := preps[idx].Exec(ctx, []any{ownID}); err != nil {
								errCh <- fmt.Errorf("disjoint fallback id=%d: %w", ownID, err)
								return
							}
							continue
						}
						if aff != 1 {
							errCh <- fmt.Errorf("disjoint update id=%d: aff=%d", ownID, aff)
							return
						}
					}
					for range hotIters {
						aff, h, err := preps[idx].ExecDirectPGv3Int64(ctx, [2]int64{hotID, 0}, 1)
						if err != nil {
							errCh <- fmt.Errorf("hot update id=%d: %w", hotID, err)
							return
						}
						if !h {
							if _, err := preps[idx].Exec(ctx, []any{hotID}); err != nil {
								errCh <- fmt.Errorf("hot fallback id=%d: %w", hotID, err)
								return
							}
							continue
						}
						if aff != 1 {
							errCh <- fmt.Errorf("hot update id=%d: aff=%d", hotID, aff)
							return
						}
					}
				}(i)
			}
			close(start)
			wg.Wait()

			var after uint64
			sess[0].conn.db.mu.RLock()
			after = journalSyncs(sess[0].conn.db.tables.get("items").collection.Stats())
			sess[0].conn.db.mu.RUnlock()
			totalUpdates := uint64(sessions * (disjointIters + hotIters))
			syncs := after - before
			if syncs == 0 {
				t.Fatalf("expected syncs > 0")
			}
			t.Logf("%s 16c ExecDirectPGv3Int64: ops=%d syncs=%d ops/sync=%.2f", method, totalUpdates, syncs, float64(totalUpdates)/float64(syncs))

			// 2. Concurrent 16c fast literal INSERTs + dup-PK collisions + SELECT on a dedicated session.
			readSess, err := db.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer readSess.Close()
			var stopSelect atomic.Bool
			var readerWG sync.WaitGroup
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				for !stopSelect.Load() {
					p, err := readSess.Prepare(ctx, `SELECT COUNT(*) FROM items`)
					if err != nil {
						errCh <- err
						return
					}
					rows, err := p.Query(ctx, nil)
					if err != nil {
						_ = p.Close()
						errCh <- err
						return
					}
					_ = rows.Close()
					_ = p.Close()
				}
			}()

			const insPer = 6
			var dupWin, dupErr atomic.Int32
			startIns := make(chan struct{})
			for i := range sessions {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-startIns
					for j := range insPer {
						id := 1000 + idx*100 + j
						q := fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'fast insert %d')`, id, j%4, j, id)
						if _, err := sess[idx].conn.ExecContext(ctx, q, nil); err != nil {
							errCh <- fmt.Errorf("fast insert %d: %w", id, err)
							return
						}
					}
					_, derr := sess[idx].conn.ExecContext(ctx, `INSERT INTO items (id, grp, val, body) VALUES (5000, 0, 1, 'dup race')`, nil)
					if derr == nil {
						dupWin.Add(1)
					} else if errors.Is(derr, ErrDuplicatePrimaryKey) {
						dupErr.Add(1)
					} else {
						errCh <- fmt.Errorf("dup race: %w", derr)
					}
				}(i)
			}
			close(startIns)
			wg.Wait()
			stopSelect.Store(true)
			readerWG.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatal(err)
			}

			if dupWin.Load() != 1 || dupErr.Load() != sessions-1 {
				t.Fatalf("dup race: winners=%d dupErrs=%d, want 1/%d", dupWin.Load(), dupErr.Load(), sessions-1)
			}

			// Verify exact hot-key sum (zero lost updates!).
			p, err := sess[0].Prepare(ctx, `SELECT val FROM items WHERE id = 1`)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := p.Query(ctx, nil)
			if err != nil {
				_ = p.Close()
				t.Fatal(err)
			}
			if !rows.Next() {
				_ = rows.Close()
				_ = p.Close()
				t.Fatalf("missing row id=1")
			}
			gotHot, ok := rows.Cell(0).Int64()
			_ = rows.Close()
			_ = p.Close()
			wantHot := int64(disjointIters + sessions*hotIters)
			if !ok || gotHot != wantHot {
				t.Fatalf("hot row id=1 val = (%d, %v), want %d", gotHot, ok, wantHot)
			}
		})
	}
}

// journalSyncs counts every sync of a table's journal, by a writer on its own
// or for a group.
func journalSyncs(s durable.Stats) uint64 { return s.JournalStrictSyncs + s.JournalSyncs }
