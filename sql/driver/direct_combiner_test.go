package driver

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibekit/pageio"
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
			tbl := db.connector.db.tables.get("items")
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

func TestDirectWriteCombinerBatchStats(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping sync batch stats in short mode")
	}
	for _, tc := range []struct {
		name   string
		method pageio.WALSyncMethod
		per    int
		rtt    time.Duration
	}{
		{"fsync_rtt0", pageio.WALSyncFsync, 40, 0},
		{"fsync_rtt100us", pageio.WALSyncFsync, 40, 100 * time.Microsecond},
		{"full_rtt0", pageio.WALSyncFsyncWritethrough, 15, 0},
		{"full_rtt200us", pageio.WALSyncFsyncWritethrough, 15, 200 * time.Microsecond},
		{"full_rtt500us", pageio.WALSyncFsyncWritethrough, 15, 500 * time.Microsecond},
		{"full_rtt800us", pageio.WALSyncFsyncWritethrough, 15, 800 * time.Microsecond},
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
			defer db.Close()
			ctx := context.Background()
			const conns = 16
			sessions := make([]*Session, conns)
			preps := make([]*Prepared, conns)
			for i := range conns {
				sessions[i], err = db.NewSession(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer sessions[i].Close()
			}
			for _, q := range []string{
				`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
				`CREATE INDEX items_grp_idx ON items (grp)`,
				`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
			} {
				if _, err := sessions[0].Exec(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			for id := 1; id <= conns; id++ {
				q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, 0, 'consensus raft leader')", id, (id%8)+1)
				if _, ok, err := sessions[0].TryExecSimpleInsert(ctx, q); !ok || err != nil {
					t.Fatalf("seed id=%d: (%v, %v)", id, ok, err)
				}
			}
			for i := range conns {
				preps[i], err = sessions[i].Prepare(ctx, "UPDATE items SET val = val + 1 WHERE id = $1")
				if err != nil {
					t.Fatal(err)
				}
				defer preps[i].Close()
			}

			col := db.connector.db.tables.get("items").collection
			measure := func(label string, fn func(w, i int) (bool, error)) {
				before := col.Stats()
				var fallbacks atomic.Int64
				var wg sync.WaitGroup
				start := make(chan struct{})
				t0 := time.Now()
				for w := range conns {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						<-start
						for i := range tc.per {
							if tc.rtt > 0 {
								time.Sleep(tc.rtt + time.Duration(w%4)*50*time.Microsecond)
							}
							fb, err := fn(w, i)
							if err != nil {
								t.Errorf("%s w=%d i=%d: %v", label, w, i, err)
								return
							}
							if fb {
								fallbacks.Add(1)
							}
						}
					}(w)
				}
				close(start)
				wg.Wait()
				elapsed := time.Since(t0)
				after := col.Stats()
				ops := conns * tc.per
				syncs := (after.JournalSyncs + after.JournalStrictSyncs) - (before.JournalSyncs + before.JournalStrictSyncs)
				opsPerSync := float64(ops)
				if syncs > 0 {
					opsPerSync = float64(ops) / float64(syncs)
				}
				t.Logf("%s: ops=%d syncs=%d ops/sync=%.2f fallbacks=%d largest=%d rate=%.1f ops/s elapsed=%s",
					label, ops, syncs, opsPerSync, fallbacks.Load(), after.JournalLargestGroup, float64(ops)/elapsed.Seconds(), elapsed.Round(time.Millisecond))
			}

			measure("UPDATE", func(w, i int) (bool, error) {
				aff, ok, err := preps[w].ExecDirectPGv3Int64(ctx, [2]int64{int64(w + 1), 0}, 1)
				if err != nil {
					return false, err
				}
				if !ok {
					// Fast path declined (e.g. leaf/overlay maintenance); fall back as pgwire does.
					if _, eerr := preps[w].Exec(ctx, []any{int64(w + 1)}); eerr != nil {
						return true, eerr
					}
					return true, nil
				}
				if aff != 1 {
					return false, fmt.Errorf("aff=%d, want 1", aff)
				}
				return false, nil
			})
			measure("INSERT", func(w, i int) (bool, error) {
				id := 1000 + w*tc.per + i
				q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'consensus raft leader')", id, (id%8)+1, i)
				rows, ok, err := sessions[w].TryExecSimpleInsert(ctx, q)
				if err != nil {
					return false, err
				}
				if !ok {
					if _, eerr := sessions[w].Exec(ctx, q); eerr != nil {
						return true, eerr
					}
					return true, nil
				}
				if rows != 1 {
					return false, fmt.Errorf("rows=%d, want 1", rows)
				}
				return false, nil
			})
		})
	}
}

func TestDirectWriteCombinerSameKeyWaveAndCancellation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	s0, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s0.Close()
	for _, q := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`,
		`INSERT INTO items (id, grp, val, body) VALUES (1, 1, 0, 'seed')`,
	} {
		if _, err := s0.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// Ensure catalog metadata fence is settled before invoking runDirectWriteLeader directly.
	d := db.connector.db
	d.mu.Lock()
	_ = d.settleCatalogLocked()
	d.mu.Unlock()

	// Same-key INSERT + UPDATE wave submitted directly to the combiner queue in
	// strict FIFO order: INSERT(id=42, val=10) -> UPDATE(+5) -> UPDATE(+7) -> dup INSERT(id=42) -> UPDATE(+3).
	tbl := d.tables.get("items")
	epoch := d.layoutEpoch.Load()
	var keyBuf [16]byte
	key := orderedkey.AppendInt64Ascending(keyBuf[:0], 42)
	doc := []byte(`{"id":42,"grp":1,"val":10,"body":"ok"}`)
	typed := []durable.ExactTypedColumn{
		{Name: "id", Kind: durable.ExactTypedInt64, I64: 42},
		{Name: "grp", Kind: durable.ExactTypedInt64, I64: 1},
		{Name: "val", Kind: durable.ExactTypedInt64, I64: 10},
		{Name: "body", Kind: durable.ExactTypedText, Text: "ok"},
	}

	mkInsert := func(val int64) *directWriteReq {
		r := new(directWriteReq)
		r.kind = directWriteInsert
		r.tableName = "items"
		r.epoch = epoch
		r.key = key
		r.doc = doc
		r.typedCols = typed
		return r
	}
	mkUpdate := func(delta int64) *directWriteReq {
		r := new(directWriteReq)
		r.kind = directWriteUpdate
		r.tableName = "items"
		r.epoch = epoch
		r.key = key
		r.fieldKey = []byte(`"val":`)
		r.op = durable.FieldDeltaAddInt64
		r.operand = delta
		return r
	}

	dc := &tbl.directCombiner
	dc.mu.Lock()
	dc.running = true
	dc.leaderState.Store(-1)
	r0 := mkInsert(10)
	r1 := mkUpdate(5)
	r2 := mkUpdate(7)
	r3 := mkInsert(99) // duplicate PK mid-wave; must fail without aborting siblings
	r4 := mkUpdate(3)
	dc.enqueueLocked(r1)
	dc.enqueueLocked(r2)
	dc.enqueueLocked(r3)
	dc.enqueueLocked(r4)
	dc.mu.Unlock()

	d.mu.RLock()
	d.runDirectWriteLeader(tbl, dc, r0)

	for _, tc := range []struct {
		name    string
		r       *directWriteReq
		wantErr error
		wantUpd bool
	}{
		{"insert", r0, nil, false},
		{"upd5", r1, nil, true},
		{"upd7", r2, nil, true},
		{"dup_insert", r3, ErrDuplicatePrimaryKey, false},
		{"upd3", r4, nil, true},
	} {
		if tc.r != r0 {
			tc.r.pending.Wait()
		}
		if !tc.r.handled {
			t.Fatalf("%s: handled=false", tc.name)
		}
		if tc.wantErr != nil {
			if !errors.Is(tc.r.err, tc.wantErr) {
				t.Fatalf("%s: err=%v, want %v", tc.name, tc.r.err, tc.wantErr)
			}
		} else if tc.r.err != nil {
			t.Fatalf("%s: unexpected err=%v", tc.name, tc.r.err)
		}
		if tc.wantUpd && !tc.r.updated {
			t.Fatalf("%s: updated=false", tc.name)
		}
	}

	// Verify final row value is strictly 10 + 5 + 7 + 3 = 25.
	rows, err := s0.Query(ctx, "SELECT val FROM items WHERE id = 42")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		_ = rows.Close()
		t.Fatal("missing id=42")
	}
	gotVal, ok := rows.Cell(0).Int64()
	_ = rows.Close()
	if !ok || gotVal != 25 {
		t.Fatalf("id=42 val = (%d, %v), want 25", gotVal, ok)
	}

	// Verify concurrent writers with mixed context cancellations never deadlock
	// or corrupt state.
	const conns = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range conns {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			s, err := db.NewSession(ctx)
			if err != nil {
				t.Errorf("new session %d: %v", w, err)
				return
			}
			defer s.Close()
			prep, err := s.Prepare(ctx, "UPDATE items SET val = val + 1 WHERE id = $1")
			if err != nil {
				t.Errorf("prepare %d: %v", w, err)
				return
			}
			defer prep.Close()
			<-start
			for i := range 25 {
				cctx, cancel := context.WithCancel(ctx)
				if i%3 == 0 {
					cancel()
				}
				_, _, _ = prep.ExecDirectPGv3Int64(cctx, [2]int64{42, 0}, 1)
				cancel()
			}
		}(w)
	}
	close(start)
	wg.Wait()
	// Ensure table remains writable after cancellation storm.
	if rows, ok, err := s0.TryExecSimpleInsert(ctx, "INSERT INTO items (id, grp, val, body) VALUES (999, 1, 1, 'after')"); !ok || err != nil || rows != 1 {
		t.Fatalf("post-cancel insert = (%d, %v, %v)", rows, ok, err)
	}
}

func TestDirectCombinerAdaptiveEWMAAndInFlight(t *testing.T) {
	prev := pageio.EffectiveWALSyncMethod()
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	var e directSyncEWMA
	if got := e.load(); got != 0 {
		t.Fatalf("initial ewma = %d, want 0", got)
	}
	// Cold defaults align with store/durable fast-sync window (no 150us/35us overshoot).
	w, q := adaptiveDirectWriteWindow(0, false, false)
	if w != directWriteWaitFastSyncDefault || q != directWriteQuietGapFastSyncDefault {
		t.Fatalf("cold fast window = (%s, %s), want (%s, %s)", w, q, directWriteWaitFastSyncDefault, directWriteQuietGapFastSyncDefault)
	}
	if h := adaptiveDirectWriteHold(0, false); h != directWriteHoldFastSyncDefault {
		t.Fatalf("cold fast hold = %s, want %s", h, directWriteHoldFastSyncDefault)
	}

	// Record 40us fsync samples and confirm smooth convergence and bounds.
	e.record(40 * time.Microsecond)
	if got := e.load(); got != int64(40*time.Microsecond) {
		t.Fatalf("first ewma = %d, want %d", got, 40*time.Microsecond)
	}
	e.record(80 * time.Microsecond)
	want := int64(40*time.Microsecond) - int64(40*time.Microsecond)>>3 + int64(80*time.Microsecond)>>3
	if got := e.load(); got != want {
		t.Fatalf("second ewma = %d, want %d", got, want)
	}
	w, q = adaptiveDirectWriteWindow(int64(40*time.Microsecond), false, false)
	wo, qo := adaptiveDirectWriteWindow(int64(40*time.Microsecond), false, true)
	if w != 40*time.Microsecond || q != 12*time.Microsecond {
		t.Fatalf("fast 40us window = (%s, %s), want (40µs, 12µs)", w, q)
	}
	if wo >= w || qo >= q || qo < 5*time.Microsecond {
		t.Fatalf("overlapped window (%s, %s) must tighten safely below (%s, %s)", wo, qo, w, q)
	}
	// Clamping bounds hold at extremes.
	wLow, qLow := adaptiveDirectWriteWindow(int64(1*time.Microsecond), false, false)
	if wLow != 15*time.Microsecond || qLow != 6*time.Microsecond {
		t.Fatalf("fast low clamp = (%s, %s), want (15µs, 6µs)", wLow, qLow)
	}
	wHi, qHi := adaptiveDirectWriteWindow(int64(10*time.Millisecond), false, false)
	if wHi != 90*time.Microsecond || qHi != 20*time.Microsecond {
		t.Fatalf("fast high clamp = (%s, %s), want (90µs, 20µs)", wHi, qHi)
	}

	// Switching WAL sync mode resets EWMA cleanly so fast-sync samples never
	// govern F_FULLFSYNC (and vice versa).
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsyncWritethrough); err != nil {
		t.Fatal(err)
	}
	if got := e.load(); got != 0 {
		t.Fatalf("ewma after mode switch = %d, want 0", got)
	}
	e.record(3600 * time.Microsecond)
	fw, fq := adaptiveDirectWriteWindow(e.load(), true, false)
	if fw != 1200*time.Microsecond || fq != 360*time.Microsecond {
		t.Fatalf("full 3.6ms window = (%s, %s), want (1.2ms, 360µs)", fw, fq)
	}
	if fh := adaptiveDirectWriteHold(e.load(), true); fh != 1200*time.Microsecond {
		t.Fatalf("full 3.6ms hold = %s, want 1.2ms", fh)
	}

	// Small-streak decay drops peak hint after 2 consecutive smaller waves.
	var dc directWriteCombiner
	dc.updateBatchStats(16)
	dc.updateBatchStats(4)
	if got := dc.peakBatch.Load(); got != 16 {
		t.Fatalf("peak after 1 small wave = %d, want 16", got)
	}
	dc.updateBatchStats(4)
	if got := dc.peakBatch.Load(); got != 4 {
		t.Fatalf("peak after 2 small waves = %d, want 4", got)
	}
	// Early return when target peers are already queued.
	var ql atomic.Int32
	ql.Store(5)
	start := time.Now()
	awaitDirectWriteWave(&ql, 5, int64(50*time.Millisecond), true, false)
	if elapsed := time.Since(start); elapsed > 5*time.Millisecond {
		t.Fatalf("awaitDirectWriteWave did not return immediately when target met: %s", elapsed)
	}
}

// A promoted follower that observes close must return both its own
// request and the followers it inherited, even when the signal precedes
// the submitter's wait. Run the same connections through a second round.
func TestDirectWritePromotedCloseRetry(t *testing.T) {
	var clients [2]conn
	var db database
	var tbl table
	dc := &tbl.directCombiner
	db.closed = true
	done := make(chan bool, len(clients))
	for range 2 {
		dc.running = true
		for i := range clients {
			go func() {
				req := &clients[i].direct
				req.key, req.doc = []byte("key"), []byte("{}")
				req.kind, req.tableName = directWriteInsert, "items"
				db.mu.RLock()
				handled, updated, retry, err := db.submitDirectWrite(&tbl, req)
				done <- !handled && !updated && retry && err == nil
			}()
		}
		for deadline := time.Now().Add(5 * time.Second); dc.queueLen.Load() != int32(len(clients)); {
			if time.Now().After(deadline) {
				t.Fatal("followers did not enter the queue")
			}
			time.Sleep(time.Millisecond)
		}
		dc.mu.Lock()
		leader := dc.popLeaderLocked()
		dc.mu.Unlock()
		leader.pending.Done()
		timeout := time.After(5 * time.Second)
		for range clients {
			select {
			case retry := <-done:
				if !retry {
					t.Fatal("closed database did not request a retry")
				}
			case <-timeout:
				t.Fatal("promoted writer left a waiter blocked")
			}
		}
		for i := range clients {
			if !reflect.ValueOf(clients[i].direct.directWriteData).IsZero() {
				t.Fatalf("client %d retained a previous request", i)
			}
		}
		if dc.head != nil || dc.tail != nil || dc.queued != 0 || dc.running {
			t.Fatal("closed database retained a queued writer")
		}
	}
}

// Keep a whole burst outstanding before handing leadership back. One
// iteration includes all clients, without scheduler parking or storage I/O.
func directWriteHandoff(dc *directWriteCombiner, clients []conn) {
	for i := range clients {
		req := &clients[i].direct
		req.operand = int64(i)
		dc.enqueueLocked(req)
	}
	for i := range clients {
		req := dc.popLeaderLocked()
		req.pending.Done()
		req.pending.Wait()
		if req.operand != int64(i) || !req.promoted {
			panic("incorrect handoff")
		}
		req.reset()
	}
}

func TestDirectWriteHandoffReusesRequests(t *testing.T) {
	var dc directWriteCombiner
	clients := make([]conn, 128)
	assertZeroAllocs(t, "128 simultaneous requests", 100, func() {
		directWriteHandoff(&dc, clients)
	})
}

func BenchmarkDirectWriteHandoff(b *testing.B) {
	for _, n := range []int{4, 32, 128} {
		b.Run(fmt.Sprintf("Clients%d", n), func(b *testing.B) {
			var dc directWriteCombiner
			clients := make([]conn, n)
			b.ReportAllocs()
			for b.Loop() {
				directWriteHandoff(&dc, clients)
			}
			b.ReportMetric(float64(reflect.TypeFor[directWriteReq]().Size()), "request-B/client")
		})
	}
}

func BenchmarkDirectCombiner(b *testing.B) {
	modes := []struct {
		name   string
		method pageio.WALSyncMethod
	}{
		{"fsync", pageio.WALSyncFsync},
		{"fullfsync", pageio.WALSyncFsyncWritethrough},
	}
	prev := pageio.EffectiveWALSyncMethod()
	defer func() { _ = pageio.SetDefaultWALSyncMethod(prev) }()

	for _, mode := range modes {
		if err := pageio.SetDefaultWALSyncMethod(mode.method); err != nil {
			b.Fatalf("SetDefaultWALSyncMethod(%s): %v", mode.name, err)
		}
		for _, pipe := range []int{1, 16} {
			b.Run(mode.name+"/update/pipe="+strconv.Itoa(pipe), func(b *testing.B) {
				ctx := context.Background()
				path := filepath.Join(b.TempDir(), "dc.db")
				db, err := Open(path)
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				sessions := make([]*Session, pipe)
				preps := make([]*Prepared, pipe)
				for i := range pipe {
					sessions[i], err = db.NewSession(ctx)
					if err != nil {
						b.Fatal(err)
					}
					defer sessions[i].Close()
				}
				for _, q := range []string{
					`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`,
					`CREATE INDEX items_grp_idx ON items (grp)`,
				} {
					if _, err := sessions[0].Exec(ctx, q); err != nil {
						b.Fatal(err)
					}
				}
				for id := 1; id <= pipe; id++ {
					q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, 0, 'seed')", id, id&7)
					if _, ok, err := sessions[0].TryExecSimpleInsert(ctx, q); !ok || err != nil {
						b.Fatalf("seed %d: (%v, %v)", id, ok, err)
					}
				}
				for i := range pipe {
					preps[i], err = sessions[i].Prepare(ctx, "UPDATE items SET val = val + 1 WHERE id = $1")
					if err != nil {
						b.Fatal(err)
					}
					defer preps[i].Close()
				}
				col := db.connector.db.tables.get("items").collection
				before := col.Stats()
				b.ReportAllocs()
				b.ResetTimer()
				var totalOps atomic.Int64
				if pipe == 1 {
					for range b.N {
						aff, ok, uerr := preps[0].ExecDirectPGv3Int64(ctx, [2]int64{1, 0}, 1)
						if uerr != nil || !ok || aff != 1 {
							b.Fatalf("update: (%d, %v, %v)", aff, ok, uerr)
						}
					}
					totalOps.Store(int64(b.N))
				} else {
					per := max(b.N/pipe, 1)
					var wg sync.WaitGroup
					wg.Add(pipe)
					for w := range pipe {
						go func(w int) {
							defer wg.Done()
							id := int64(w + 1)
							for range per {
								aff, ok, uerr := preps[w].ExecDirectPGv3Int64(ctx, [2]int64{id, 0}, 1)
								if uerr != nil {
									b.Error(uerr)
									return
								}
								if !ok {
									if _, eerr := preps[w].Exec(ctx, []any{id}); eerr != nil {
										b.Error(eerr)
										return
									}
								} else if aff != 1 {
									b.Errorf("aff=%d, want 1", aff)
									return
								}
							}
						}(w)
					}
					wg.Wait()
					totalOps.Store(int64(pipe * per))
				}
				elapsed := b.Elapsed()
				after := col.Stats()
				ops := float64(totalOps.Load())
				syncs := (after.JournalSyncs + after.JournalStrictSyncs) - (before.JournalSyncs + before.JournalStrictSyncs)
				b.ReportMetric(ops/elapsed.Seconds(), "ops/s")
				if syncs > 0 {
					b.ReportMetric(ops/float64(syncs), "ops/sync")
				}
			})

			b.Run(mode.name+"/insert/pipe="+strconv.Itoa(pipe), func(b *testing.B) {
				ctx := context.Background()
				path := filepath.Join(b.TempDir(), "dc.db")
				db, err := Open(path)
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				sessions := make([]*Session, pipe)
				for i := range pipe {
					sessions[i], err = db.NewSession(ctx)
					if err != nil {
						b.Fatal(err)
					}
					defer sessions[i].Close()
				}
				for _, q := range []string{
					`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`,
					`CREATE INDEX items_grp_idx ON items (grp)`,
				} {
					if _, err := sessions[0].Exec(ctx, q); err != nil {
						b.Fatal(err)
					}
				}
				col := db.connector.db.tables.get("items").collection
				before := col.Stats()
				b.ReportAllocs()
				b.ResetTimer()
				var nextID atomic.Int64
				var totalOps atomic.Int64
				if pipe == 1 {
					for range b.N {
						id := nextID.Add(1)
						q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'bench')", id, id&7, id)
						rows, ok, ierr := sessions[0].TryExecSimpleInsert(ctx, q)
						if ierr != nil || !ok || rows != 1 {
							b.Fatalf("insert: (%d, %v, %v)", rows, ok, ierr)
						}
					}
					totalOps.Store(int64(b.N))
				} else {
					per := max(b.N/pipe, 1)
					var wg sync.WaitGroup
					wg.Add(pipe)
					for w := range pipe {
						go func(w int) {
							defer wg.Done()
							for range per {
								id := nextID.Add(1)
								q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'bench')", id, id&7, id)
								rows, ok, ierr := sessions[w].TryExecSimpleInsert(ctx, q)
								if ierr != nil {
									b.Error(ierr)
									return
								}
								if !ok {
									if _, eerr := sessions[w].Exec(ctx, q); eerr != nil {
										b.Error(eerr)
										return
									}
								} else if rows != 1 {
									b.Errorf("rows=%d, want 1", rows)
									return
								}
							}
						}(w)
					}
					wg.Wait()
					totalOps.Store(int64(pipe * per))
				}
				elapsed := b.Elapsed()
				after := col.Stats()
				ops := float64(totalOps.Load())
				syncs := (after.JournalSyncs + after.JournalStrictSyncs) - (before.JournalSyncs + before.JournalStrictSyncs)
				b.ReportMetric(ops/elapsed.Seconds(), "ops/s")
				if syncs > 0 {
					b.ReportMetric(ops/float64(syncs), "ops/sync")
				}
			})
		}
	}
}
