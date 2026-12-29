package clusterdriver

import (
	"context"
	stdsqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func openZeroAllocBenchConn(tb testing.TB, ddl ...string) stdsqldriver.Conn {
	tb.Helper()
	connection, err := (sqldriver.Driver{}).Open(filepath.Join(tb.TempDir(), "catalog.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := connection.Close(); err != nil {
			tb.Error(err)
		}
	})
	for _, s := range ddl {
		directExec(tb, connection, s, nil)
	}
	return connection
}

func prepareZeroAllocStmt(tb testing.TB, connection stdsqldriver.Conn, sqlText string) stdsqldriver.Stmt {
	tb.Helper()
	st, err := connection.Prepare(sqlText)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := st.Close(); err != nil {
			tb.Error(err)
		}
	})
	return st
}

func drainDirectQuery(st stdsqldriver.Stmt, args []stdsqldriver.Value, dest []stdsqldriver.Value) (int, error) {
	r, err := st.Query(args)
	if err != nil {
		return 0, err
	}
	count := 0
	for {
		if err := r.Next(dest); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			_ = r.Close()
			return count, err
		}
		count++
	}
	return count, r.Close()
}

// --- Zero-Alloc Regression Tests ---------------------------------------------

func TestZeroAllocReplicatedDataReadIntoAndTrustedPointLongKey(t *testing.T) {
	f := newReplicatedReadReuseFixture(t)
	params := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeText}
	options := replicatedReadReuseOptions()

	// Nil dst and already-active dst must be rejected.
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, nil,
	); !errors.Is(err, ErrReplicatedReadLeaseClosed) {
		t.Fatalf("nil dst err = %v, want ErrReplicatedReadLeaseClosed", err)
	}

	var lease ReplicatedReadLease
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
	); err != nil {
		t.Fatalf("cold AcquireReplicatedDataReadInto: %v", err)
	}
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
	); !errors.Is(err, ErrReplicatedReadLeaseClosed) {
		_ = lease.Abort(nil)
		t.Fatalf("active dst err = %v, want ErrReplicatedReadLeaseClosed", err)
	}
	firstSlot := lease.slot
	firstReader := lease.slot.reader
	firstPrepared := lease.slot.prepared
	var cursor Cursor
	if err := lease.QueryInto(context.Background(), []any{"a", "z"}, &cursor); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if err := cursor.Close(); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if err := lease.Finish(nil); err != nil {
		t.Fatal(err)
	}

	// Second AcquireReplicatedDataReadInto must hit the warm slot in place.
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
	); err != nil {
		t.Fatalf("warm AcquireReplicatedDataReadInto: %v", err)
	}
	if lease.slot != firstSlot || lease.slot.reader != firstReader || lease.slot.prepared != firstPrepared {
		_ = lease.Abort(nil)
		t.Fatal("warm AcquireReplicatedDataReadInto did not reuse cached slot/reader/prepared")
	}
	if err := lease.Finish(nil); err != nil {
		t.Fatal(err)
	}

	// Panic on warm AcquireReplicatedDataReadInto must retire the slot and clear dst.
	const panicCause = "injected warm data-read-into panic"
	panicCtx := &readReuseReviewContext{Context: context.Background(), once: func() { panic(panicCause) }}
	func() {
		defer func() {
			if got := recover(); got != panicCause {
				t.Fatalf("panic = %v, want %q", got, panicCause)
			}
		}()
		_ = f.claim.AcquireReplicatedDataReadInto(
			panicCtx, &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
		)
	}()
	if lease.slot != nil || lease.cache != nil {
		t.Fatalf("panicked AcquireReplicatedDataReadInto left dirty lease handle: %+v", lease)
	}

	// Trusted point read with >32-byte key must allocate 0 times once warm!
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	longID := "tenant-0123456789abcdef-region-us-east-key-0000000001"
	longDoc := []byte(fmt.Sprintf(`{"id":%q,"score":42}`, longID))
	f.claim.database.RLock()
	tbl, _ := f.claim.database.LookupTableHost("docs")
	longKeyStr, err := documentKey(longDoc, tbl.Meta().PrimaryKey, tbl.Primary(), tbl.Durable().MaxKeyBytes())
	f.claim.database.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	longKey := []byte(longKeyStr)
	point := replicatedstate.PointReadResult{
		Found: true,
		Value: longDoc,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	pointSQL := `SELECT id, score FROM docs WHERE id = ?`
	pointArgs := []any{longID}
	pointKeys := [][]byte{longKey}
	path := primaryPathsBytes(f.base.UserPrimaryKeys)

	runTrustedPoint := func() {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			context.Background(), 1, longKey, point, path,
			pointSQL, nil, false, options, &lease,
		); err != nil {
			panic(err)
		}
		if err := lease.QueryCandidateKeysInto(context.Background(), pointArgs, path, pointKeys, &cursor); err != nil {
			_ = lease.Abort(err)
			panic(err)
		}
		if !cursor.Next() {
			_ = cursor.Close()
			_ = lease.Abort(nil)
			panic("expected 1 row from trusted point read")
		}
		if err := cursor.Close(); err != nil {
			_ = lease.Abort(err)
			panic(err)
		}
		if err := lease.Finish(nil); err != nil {
			panic(err)
		}
	}
	// Warm twice (cold install + first warm hit to stabilize steady-state retainedBytes).
	runTrustedPoint()
	runTrustedPoint()
	assertZeroAllocs(t, "warm AcquireReplicatedTrustedPointReadInto (long key)", 100, runTrustedPoint)

	// Multi-candidate QueryCandidateKeysInto with >32-byte keys preserves multi-candidate segment semantics cleanly.
	otherLongKey := append(append([]byte(nil), longKey[:len(longKey)-2]...), '9', 0)
	multiKeys := [][]byte{longKey, otherLongKey}
	if err := f.claim.AcquireReplicatedTrustedPointReadInto(
		context.Background(), 1, longKey, point, path,
		pointSQL, nil, false, options, &lease,
	); err != nil {
		t.Fatal(err)
	}
	if err := lease.QueryCandidateKeysInto(context.Background(), pointArgs, path, multiKeys, &cursor); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if !cursor.Next() {
		_ = cursor.Close()
		_ = lease.Abort(nil)
		t.Fatal("expected 1 row from multi-candidate trusted point read")
	}
	if err := cursor.Close(); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if err := lease.Finish(nil); err != nil {
		t.Fatal(err)
	}
}

func TestZeroAllocConcurrentSelectAndReplicatedReadReuse(t *testing.T) {
	// Part 1: Concurrent non-columnar SELECTs across multiple connections sharing one catalog.
	dsn := filepath.Join(t.TempDir(), "concurrent.vdb")
	connector, err := (sqldriver.Driver{}).OpenConnector(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := connector.(*dbConnector).Close(); err != nil {
			t.Error(err)
		}
	})
	setupConn, err := connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	directExec(t, setupConn, `CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`, nil)
	ins := prepareZeroAllocStmt(t, setupConn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 32; i++ {
		if _, err := ins.Exec([]stdsqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := setupConn.Close(); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			c, err := connector.Connect(context.Background())
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = c.Close() }()
			rangeStmt, err := c.Prepare(`SELECT COUNT(*) FROM docs WHERE id >= ? AND id <= ?`)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = rangeStmt.Close() }()
			scanStmt, err := c.Prepare(`SELECT COUNT(*) FROM docs WHERE n >= ?`)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = scanStmt.Close() }()
			dest := make([]stdsqldriver.Value, 1)
			for iter := 0; iter < 30; iter++ {
				if _, err := drainDirectQuery(rangeStmt, []stdsqldriver.Value{"k-0005", "k-0015"}, dest); err != nil {
					errCh <- err
					return
				}
				if got, ok := dest[0].(int64); !ok || got != 11 {
					errCh <- fmt.Errorf("worker %d range count = %v, want 11", worker, dest[0])
					return
				}
				if _, err := drainDirectQuery(scanStmt, []stdsqldriver.Value{int64(20)}, dest); err != nil {
					errCh <- err
					return
				}
				if got, ok := dest[0].(int64); !ok || got != 12 {
					errCh <- fmt.Errorf("worker %d scan count = %v, want 12", worker, dest[0])
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Part 2: Concurrent RF3 AcquireReplicatedDataReadInto & AcquireReplicatedTrustedPointReadInto.
	f := newReplicatedReadReuseFixture(t)
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	longID := "tenant-0123456789abcdef-region-us-east-key-0000000001"
	longDoc := []byte(fmt.Sprintf(`{"id":%q,"score":42}`, longID))
	f.claim.database.RLock()
	tbl, _ := f.claim.database.LookupTableHost("docs")
	longKeyStr, err := documentKey(longDoc, tbl.Meta().PrimaryKey, tbl.Primary(), tbl.Durable().MaxKeyBytes())
	f.claim.database.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	longKey := []byte(longKeyStr)
	point := replicatedstate.PointReadResult{
		Found: true,
		Value: longDoc,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	params := []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeText}
	options := replicatedReadReuseOptions()
	path := primaryPathsBytes(f.base.UserPrimaryKeys)
	pointSQL := `SELECT id, score FROM docs WHERE id = ?`

	rf3ErrCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var lease ReplicatedReadLease
			var cursor Cursor
			argsData := []any{"a", "z"}
			argsPoint := []any{longID}
			keysPoint := [][]byte{longKey}
			for iter := 0; iter < 40; iter++ {
				if (worker+iter)%2 == 0 {
					err := f.claim.AcquireReplicatedDataReadInto(
						context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
					)
					if errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
						continue
					}
					if err != nil {
						rf3ErrCh <- err
						return
					}
					if err := lease.QueryInto(context.Background(), argsData, &cursor); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if err := cursor.Close(); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if err := lease.Finish(nil); err != nil {
						rf3ErrCh <- err
						return
					}
				} else {
					err := f.claim.AcquireReplicatedTrustedPointReadInto(
						context.Background(), 1, longKey, point, path, pointSQL, nil, false, options, &lease,
					)
					if errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
						continue
					}
					if err != nil {
						rf3ErrCh <- err
						return
					}
					if err := lease.QueryCandidateKeysInto(context.Background(), argsPoint, path, keysPoint, &cursor); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if !cursor.Next() {
						_ = cursor.Close()
						_ = lease.Abort(nil)
						rf3ErrCh <- fmt.Errorf("worker %d missing row from trusted point read", worker)
						return
					}
					if err := cursor.Close(); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if err := lease.Finish(nil); err != nil {
						rf3ErrCh <- err
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(rf3ErrCh)
	for err := range rf3ErrCh {
		t.Fatal(err)
	}
}
