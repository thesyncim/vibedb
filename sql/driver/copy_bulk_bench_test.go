package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func BenchmarkCopyBulkWrite100k(b *testing.B) {
	const rows = 100_000
	const batchRows = 4096
	ctx := context.Background()

	// Build reusable 4096-row batch matching copycompare schema.
	ids := make([]int64, batchRows)
	seqs := make([]int64, batchRows)
	ratios := make([]float64, batchRows)
	flags := make([]bool, batchRows)
	rNulls, rNC := copyTestNulls(batchRows, func(i int) bool { return i%10 == 0 })
	lNulls, lNC := copyTestNulls(batchRows, func(i int) bool { return i%13 == 0 })
	tNulls, tNC := copyTestNulls(batchRows, func(i int) bool { return i%11 == 0 })
	zNulls, zNC := copyTestNulls(batchRows, func(int) bool { return false })

	lData := make([]byte, 0, batchRows*20)
	lOffs := make([]uint32, 1, batchRows+1)
	tData := make([]byte, 0, batchRows*24)
	tOffs := make([]uint32, 1, batchRows+1)
	for i := range batchRows {
		seqs[i] = int64(i * 17)
		ratios[i] = float64(i) * 0.125
		flags[i] = i%2 == 0
		if i%13 != 0 {
			lData = append(lData, fmt.Sprintf("payload_row_%d", i%256)...)
		}
		lOffs = append(lOffs, uint32(len(lData)))
		if i%11 != 0 {
			tData = append(tData, "2026-01-15 00:00:01+00"...)
		}
		tOffs = append(tOffs, uint32(len(tData)))
	}
	cols := []string{"id", "seq", "ratio", "label", "active", "ts"}
	batch := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: zNulls, NullCount: zNC},
		{Kind: CopyColumnInt64, Ints: seqs, Nulls: zNulls, NullCount: zNC},
		{Kind: CopyColumnFloat64, Floats: ratios, Nulls: rNulls, NullCount: rNC},
		{Kind: CopyColumnBytes, Data: lData, Offsets: lOffs, Nulls: lNulls, NullCount: lNC},
		{Kind: CopyColumnBool, Bools: flags, Nulls: zNulls, NullCount: zNC},
		{Kind: CopyColumnBytes, Data: tData, Offsets: tOffs, Nulls: tNulls, NullCount: tNC},
	}

	b.ResetTimer()
	for iter := 0; b.Loop(); iter++ {
		b.StopTimer()
		db, err := Open(filepath.Join(b.TempDir(), fmt.Sprintf("cb-%d.db", iter)))
		if err != nil {
			b.Fatal(err)
		}
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Fatal(err)
		}
		st, _ := sess.Prepare(ctx, `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, label TEXT, active BOOLEAN, ts TIMESTAMPTZ)`)
		_, _ = st.Exec(ctx, nil)
		_ = st.Close()
		b.StartTimer()

		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
		if err != nil || !ok {
			b.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
		}
		id := int64(1)
		for rem := rows; rem > 0; {
			n := min(rem, batchRows)
			for i := range n {
				ids[i] = id
				id++
			}
			if err := bw.WriteBatch(batch, n); err != nil {
				b.Fatal(err)
			}
			rem -= n
		}
		bw.Close()
		if err := sess.Commit(ctx); err != nil {
			b.Fatal(err)
		}

		b.StopTimer()
		_ = sess.Close()
		_ = db.Close()
		b.StartTimer()
	}
}
