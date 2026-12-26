package driver

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func TestDirectWriteCombinerConcurrentInsertUpdateAndReopen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method pageio.WALSyncMethod
	}{
		{"fsync", pageio.WALSyncFsync},
		{"fsync_writethrough", pageio.WALSyncFsyncWritethrough},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev := pageio.EffectiveWALSyncMethod()
			if err := pageio.SetDefaultWALSyncMethod(tc.method); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

			path := filepath.Join(t.TempDir(), "catalog.db")
			db, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			s0, err := db.NewSession(ctx)
			if err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			for _, q := range []string{
				`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
				`CREATE INDEX items_grp_idx ON items (grp)`,
				`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
			} {
				if _, err := s0.Exec(ctx, q); err != nil {
					_ = db.Close()
					t.Fatal(err)
				}
			}

			// Single-client uncontended path must keep leaderState idle (0).
			if rows, ok, err := s0.TryExecSimpleInsert(ctx, "INSERT INTO items (id, grp, val, body) VALUES (1, 1, 0, 'consensus raft leader')"); !ok || err != nil || rows != 1 {
				_ = db.Close()
				t.Fatalf("1c insert = (%d, %v, %v), want (1, true, nil)", rows, ok, err)
			}
			tbl := db.connector.db.tables["items"]
			if st := tbl.directCombiner.leaderState.Load(); st != 0 {
				_ = db.Close()
				t.Fatalf("1c insert left leaderState=%d, want 0", st)
			}

			const conns = 16
			per := 20
			if tc.method == pageio.WALSyncFsyncWritethrough {
				per = 5
			}
			sessions := make([]*Session, conns)
			preps := make([]*Prepared, conns)
			for i := range conns {
				if i == 0 {
					sessions[i] = s0
				} else {
					sessions[i], err = db.NewSession(ctx)
					if err != nil {
						_ = db.Close()
						t.Fatal(err)
					}
				}
				preps[i], err = sessions[i].Prepare(ctx, "UPDATE items SET val = val + 1 WHERE id = $1")
				if err != nil {
					_ = db.Close()
					t.Fatal(err)
				}
			}

			// 1. Concurrent disjoint INSERTs plus intentional duplicate PKs (id=1).
			var dupErrs atomic.Int64
			var wg sync.WaitGroup
			start := make(chan struct{})
			for w := range conns {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					<-start
					// Attempt duplicate insert of id=1; must return ErrDuplicatePrimaryKey
					// without aborting sibling inserts.
					if _, ok, derr := sessions[w].TryExecSimpleInsert(ctx, "INSERT INTO items (id, grp, val, body) VALUES (1, 1, 99, 'dup key row')"); !ok {
						t.Errorf("dup insert w=%d not handled", w)
					} else if errors.Is(derr, ErrDuplicatePrimaryKey) {
						dupErrs.Add(1)
					} else {
						t.Errorf("dup insert w=%d err=%v, want ErrDuplicatePrimaryKey", w, derr)
					}
					for i := range per {
						id := 100 + w*per + i
						q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'consensus raft distributed log')",
							id, (id%8)+1, id)
						if rows, ok, ierr := sessions[w].TryExecSimpleInsert(ctx, q); !ok || ierr != nil || rows != 1 {
							t.Errorf("insert w=%d i=%d id=%d: (%d, %v, %v)", w, i, id, rows, ok, ierr)
							return
						}
					}
				}(w)
			}
			close(start)
			wg.Wait()
			if got := dupErrs.Load(); got != conns {
				_ = db.Close()
				t.Fatalf("dupErrs = %d, want %d", got, conns)
			}

			// 2. Concurrent hot-key UPDATEs (all 16 goroutines incrementing id=1).
			start = make(chan struct{})
			for w := range conns {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					<-start
					for i := range per {
						if aff, ok, uerr := preps[w].ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1); !ok || uerr != nil || aff != 1 {
							t.Errorf("hot update w=%d i=%d: (%d, %v, %v)", w, i, aff, ok, uerr)
							return
						}
					}
				}(w)
			}
			close(start)
			wg.Wait()

			// 3. Mixed concurrent INSERT + UPDATE wave on the same table.
			start = make(chan struct{})
			for w := range conns {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					<-start
					if w%2 == 0 {
						for i := range per {
							id := 10000 + w*per + i
							q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'mixed wave consensus')",
								id, (id%8)+1, i)
							if rows, ok, ierr := sessions[w].TryExecSimpleInsert(ctx, q); !ok || ierr != nil || rows != 1 {
								t.Errorf("mixed insert w=%d i=%d: (%d, %v, %v)", w, i, rows, ok, ierr)
								return
							}
						}
					} else {
						for i := range per {
							if aff, ok, uerr := preps[w].ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1); !ok || uerr != nil || aff != 1 {
								t.Errorf("mixed update w=%d i=%d: (%d, %v, %v)", w, i, aff, ok, uerr)
								return
							}
						}
					}
				}(w)
			}
			close(start)
			wg.Wait()

			for i := range conns {
				_ = preps[i].Close()
				_ = sessions[i].Close()
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen and verify every single acknowledged write persisted accurately.
			db2, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer db2.Close()
			rs, err := db2.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer rs.Close()

			wantCount := int64(1 + conns*per + (conns/2)*per)
			rows, err := rs.Query(ctx, "SELECT COUNT(*) FROM items")
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				_ = rows.Close()
				t.Fatal("missing COUNT(*) row")
			}
			gotCount, ok := rows.Cell(0).Int64()
			_ = rows.Close()
			if !ok || gotCount != wantCount {
				t.Fatalf("reopened COUNT(*) = (%d, %v), want %d", gotCount, ok, wantCount)
			}

			wantHot := int64(conns*per + (conns/2)*per)
			rows, err = rs.Query(ctx, "SELECT val FROM items WHERE id = 1")
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				_ = rows.Close()
				t.Fatal("missing id=1 row")
			}
			gotHot, ok := rows.Cell(0).Int64()
			_ = rows.Close()
			if !ok || gotHot != wantHot {
				t.Fatalf("reopened id=1 val = (%d, %v), want %d", gotHot, ok, wantHot)
			}

			// Verify GIN FTS index matches every inserted row after reopen.
			rows, err = rs.Query(ctx, "SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus')")
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				_ = rows.Close()
				t.Fatal("missing FTS COUNT(*) row")
			}
			gotFTS, ok := rows.Cell(0).Int64()
			_ = rows.Close()
			if !ok || gotFTS != wantCount {
				t.Fatalf("reopened FTS COUNT(*) = (%d, %v), want %d", gotFTS, ok, wantCount)
			}
		})
	}
}
