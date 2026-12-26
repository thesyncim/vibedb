package driver

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestWideColumnarCopyRejectsDuplicateFloat64PKAcrossBlocks(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_dup_f64.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE f64_wide (id DOUBLE PRECISION PRIMARY KEY, v BIGINT) USING columnar`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	cw, ok, err := sess.BeginCopyBulk(ctx, "f64_wide", []string{"id", "v"})
	if err != nil || !ok || cw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}

	// Block 0: 65,536 strictly ascending float64 PKs (starts at 0.0).
	const blockRows = 65536
	ids := make([]float64, blockRows)
	vals := make([]int64, blockRows)
	for i := range blockRows {
		ids[i] = float64(i)
		vals[i] = int64(i)
	}
	noNulls := make([]uint64, (blockRows+63)/64)
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: vals, Nulls: noNulls},
	}, blockRows); err != nil {
		t.Fatalf("WriteBatch block 0: %v", err)
	}

	// Block 1: duplicate -0.0 (collides with +0.0) and duplicate 1.0 across blocks.
	dupIDs := []float64{math.Copysign(0, -1), 1.0}
	dupVals := []int64{99, 100}
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: dupIDs, Nulls: make([]uint64, 1)},
		{Kind: CopyColumnInt64, Ints: dupVals, Nulls: make([]uint64, 1)},
	}, 2); err != nil && !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("WriteBatch block 1 unexpected err: %v", err)
	}

	cw.Close()
	baseG := runtime.NumGoroutine()
	if err := sess.Commit(ctx); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey on duplicate float64 PK across wide blocks, got %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseG && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseG+1 {
		t.Fatalf("goroutine leak after failed wide COPY commit: before=%d after=%d", baseG, got)
	}
}

func TestWideColumnarCopyRejectsDuplicateInt64PKAcrossBlocksAndCleansUp(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_dup_i64.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE i64_wide (id BIGINT PRIMARY KEY, v BIGINT) USING columnar`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	cw, ok, err := sess.BeginCopyBulk(ctx, "i64_wide", []string{"id", "v"})
	if err != nil || !ok || cw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	const blockRows = 65536
	ids := make([]int64, blockRows)
	for i := range blockRows {
		ids[i] = int64(i + 1)
	}
	noNulls := make([]uint64, (blockRows+63)/64)
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
	}, blockRows); err != nil {
		t.Fatalf("WriteBatch block 0: %v", err)
	}
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{42}, Nulls: make([]uint64, 1)},
		{Kind: CopyColumnInt64, Ints: []int64{999}, Nulls: make([]uint64, 1)},
	}, 1); err != nil && !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("WriteBatch block 1 unexpected err: %v", err)
	}
	cw.Close()
	if err := sess.Commit(ctx); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey across wide int64 blocks, got %v", err)
	}
}

func TestWideColumnarCopyRollbackNoGoroutineLeak(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_rb.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE rb_wide (id BIGINT PRIMARY KEY, s TEXT) USING columnar`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()

	rollback := func() {
		t.Helper()
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		cw, ok, err := sess.BeginCopyBulk(ctx, "rb_wide", []string{"id", "s"})
		if err != nil || !ok || cw == nil {
			t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
		}
		const blockRows = 65536
		ids := make([]int64, blockRows)
		ss := make([]string, blockRows)
		for i := range blockRows {
			ids[i] = int64(i + 1)
			ss[i] = strings.Repeat("x", 8)
		}
		noNulls := make([]uint64, (blockRows+63)/64)
		if err := cw.WriteBatch([]CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
			copyTestBytesCol(ss, func(int) bool { return false }),
		}, blockRows); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if err := sess.Rollback(ctx); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
	}
	// The first bulk write starts the store's own goroutines, which stay.
	rollback()
	baseG := runtime.NumGoroutine()
	rollback()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseG && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseG+1 {
		t.Fatalf("goroutine leak after wide COPY rollback: before=%d after=%d", baseG, got)
	}
}
