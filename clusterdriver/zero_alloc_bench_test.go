package clusterdriver

import (
	stdsqldriver "database/sql/driver"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// --- Hot-Path Benchmarks -----------------------------------------------------

func BenchmarkZeroAllocDriverInsertSingleRow(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	if _, err := ins.Exec([]stdsqldriver.Value{"warm-0", int64(1)}); err != nil {
		b.Fatal(err)
	}
	keys := make([]stdsqldriver.Value, b.N)
	for i := range keys {
		keys[i] = fmt.Sprintf("k-%09d", i)
	}
	args := []stdsqldriver.Value{nil, int64(42)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		args[0] = keys[i]
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverInsertMultiRow4(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	ins := prepareZeroAllocStmt(b, conn,
		`INSERT INTO docs (id, n) VALUES (?, ?), (?, ?), (?, ?), (?, ?)`,
	)
	if _, err := ins.Exec([]stdsqldriver.Value{
		"w0", int64(1), "w1", int64(2), "w2", int64(3), "w3", int64(4),
	}); err != nil {
		b.Fatal(err)
	}
	keys := make([]stdsqldriver.Value, b.N*4)
	for i := range keys {
		keys[i] = fmt.Sprintf("m-%09d", i)
	}
	args := []stdsqldriver.Value{nil, int64(1), nil, int64(2), nil, int64(3), nil, int64(4)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base := i * 4
		args[0] = keys[base]
		args[2] = keys[base+1]
		args[4] = keys[base+2]
		args[6] = keys[base+3]
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverInsertOnConflictDoNothing(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	directExec(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []stdsqldriver.NamedValue{
		{Ordinal: 1, Value: "existing-key"},
		{Ordinal: 2, Value: int64(10)},
	})
	ins := prepareZeroAllocStmt(b, conn,
		`INSERT INTO docs (id, n) VALUES (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	args := []stdsqldriver.Value{"existing-key", int64(10)}
	if _, err := ins.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverInsertOnConflictDoNothingMultiRow4(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	for _, k := range []string{"e0", "e1", "e2", "e3"} {
		directExec(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []stdsqldriver.NamedValue{
			{Ordinal: 1, Value: k},
			{Ordinal: 2, Value: int64(10)},
		})
	}
	ins := prepareZeroAllocStmt(b, conn,
		`INSERT INTO docs (id, n) VALUES (?, ?), (?, ?), (?, ?), (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	args := []stdsqldriver.Value{"e0", int64(10), "e1", int64(20), "e2", int64(30), "e3", int64(40)}
	if _, err := ins.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverUpdateWholeDoc(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	directExec(b, conn, `INSERT INTO docs VALUES (?)`, []stdsqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"a","n":1}`},
	})
	upd := prepareZeroAllocStmt(b, conn, `UPDATE docs SET "$doc" = ? WHERE id = ?`)
	args := []stdsqldriver.Value{`{"id":"a","n":2}`, "a"}
	if _, err := upd.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := upd.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverUpdateWholeDocColumnar(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE cdocs (id STRING PRIMARY KEY, n INTEGER NOT NULL) USING columnar`,
	)
	directExec(b, conn, `INSERT INTO cdocs VALUES (?)`, []stdsqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"a","n":1}`},
	})
	upd := prepareZeroAllocStmt(b, conn, `UPDATE cdocs SET "$doc" = ? WHERE id = ?`)
	args := []stdsqldriver.Value{`{"id":"a","n":2}`, "a"}
	if _, err := upd.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := upd.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverUpdateColumns(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	directExec(b, conn, `INSERT INTO docs VALUES (?)`, []stdsqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"a","n":1}`},
	})
	upd := prepareZeroAllocStmt(b, conn, `UPDATE docs SET n = ? WHERE id = ?`)
	args := []stdsqldriver.Value{int64(2), "a"}
	if _, err := upd.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := upd.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectPoint(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	directExec(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []stdsqldriver.NamedValue{
		{Ordinal: 1, Value: "a"},
		{Ordinal: 2, Value: int64(42)},
	})
	sel := prepareZeroAllocStmt(b, conn, `SELECT n FROM docs WHERE id = ?`)
	args := []stdsqldriver.Value{"a"}
	dest := make([]stdsqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 1 {
		b.Fatalf("warm point select = (%d, %v), want (1, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectRange(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 64; i++ {
		if _, err := ins.Exec([]stdsqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT id, n FROM docs WHERE id >= ? AND id <= ?`)
	args := []stdsqldriver.Value{"k-0010", "k-0020"}
	dest := make([]stdsqldriver.Value, 2)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 11 {
		b.Fatalf("warm range select = (%d, %v), want (11, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectRangeCount(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 64; i++ {
		if _, err := ins.Exec([]stdsqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT COUNT(*) FROM docs WHERE id >= ? AND id <= ?`)
	args := []stdsqldriver.Value{"k-0010", "k-0020"}
	dest := make([]stdsqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 1 {
		b.Fatalf("warm range count select = (%d, %v), want (1, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectFullScan(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 64; i++ {
		if _, err := ins.Exec([]stdsqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT COUNT(*) FROM docs WHERE n >= ?`)
	args := []stdsqldriver.Value{int64(32)}
	dest := make([]stdsqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 1 {
		b.Fatalf("warm scan select = (%d, %v), want (1, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectMultiPointLongKey(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	k1 := "tenant-0123456789abcdef-region-us-east-key-0001"
	k2 := "tenant-0123456789abcdef-region-us-east-key-0002"
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for _, kv := range [][2]any{{k1, int64(1)}, {k2, int64(2)}} {
		if _, err := ins.Exec([]stdsqldriver.Value{kv[0], kv[1]}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT n FROM docs WHERE id IN (?, ?)`)
	args := []stdsqldriver.Value{k1, k2}
	dest := make([]stdsqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 2 {
		b.Fatalf("warm multi-point select = (%d, %v), want (2, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedDataRead(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	sqlText := replicatedReadExecutorRangeSQL(32)
	params := []sqldriver.ParamType{sqldriver.ParamTypeText}
	args := []any{f.rangeIDs[0]}
	var cursor Cursor
	lease, err := f.claim.AcquireReplicatedDataRead(f.ctx, &f.cut, sqlText, params, false, f.options)
	if err != nil {
		b.Fatal(err)
	}
	if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
		b.Fatal(err)
	}
	if err := cursor.Close(); err != nil {
		b.Fatal(err)
	}
	if err := lease.Finish(nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lease, err := f.claim.AcquireReplicatedDataRead(f.ctx, &f.cut, sqlText, params, false, f.options)
		if err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedDataReadInto(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	sqlText := replicatedReadExecutorRangeSQL(32)
	params := []sqldriver.ParamType{sqldriver.ParamTypeText}
	args := []any{f.rangeIDs[0]}
	var lease ReplicatedReadLease
	var cursor Cursor
	for range 2 {
		if err := f.claim.AcquireReplicatedDataReadInto(f.ctx, &f.cut, sqlText, params, false, f.options, &lease); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.claim.AcquireReplicatedDataReadInto(f.ctx, &f.cut, sqlText, params, false, f.options, &lease); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedTrustedPointReadInto(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		b.Fatal(err)
	}
	id, key, raw, found, _ := f.pointAt(0, true)
	point := replicatedstate.PointReadResult{
		Found: found,
		Value: raw,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	args := []any{id}
	keys := [][]byte{key}
	var lease ReplicatedReadLease
	var cursor Cursor
	for range 2 {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, key, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, key, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedTrustedPointReadIntoLongKey(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		b.Fatal(err)
	}
	longID := "tenant-0123456789abcdef-region-us-east-key-0000000001"
	longDoc := []byte(fmt.Sprintf(`{"id":%q,"bucket":"b0","score":42,"payload":"hello"}`, longID))
	f.claim.database.RLock()
	tbl, _ := f.claim.database.LookupTableHost("docs")
	longKeyStr, err := documentKey(longDoc, tbl.Meta().PrimaryKey, tbl.Primary(), tbl.Durable().MaxKeyBytes())
	f.claim.database.RUnlock()
	if err != nil {
		b.Fatal(err)
	}
	longKey := []byte(longKeyStr)
	point := replicatedstate.PointReadResult{
		Found: true,
		Value: longDoc,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	args := []any{longID}
	keys := [][]byte{longKey}
	var lease ReplicatedReadLease
	var cursor Cursor
	for range 2 {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, longKey, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, longKey, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}
