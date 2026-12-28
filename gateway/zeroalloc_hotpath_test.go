package gateway

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestZeroAllocHotPathEdgeCases(t *testing.T) {
	// appendReturningDocID must match fmt.Sprintf("%08d", i) for all boundary values.
	var idBuf [32]byte
	for _, i := range []int{-1, 0, 1, 42, 99999999, 100000000, 1234567890} {
		if got, want := string(appendReturningDocID(idBuf[:0], i)), fmt.Sprintf("%08d", i); got != want {
			t.Fatalf("appendReturningDocID(%d) = %q, want %q", i, got, want)
		}
	}

	// declaredIntegerColumn matches integer-only columns and rejects number/missing/escaped columns.
	info := sqldriver.TableInfo{
		Columns: []sqldriver.ColumnInfo{
			{Path: "/count", Types: sqlast.TypeInteger},
			{Path: "/a~0b~1c", Types: sqlast.TypeInteger},
			{Path: "/amount", Types: sqlast.TypeInteger | sqlast.TypeNumber},
			{Path: "/name", Types: sqlast.TypeString},
		},
	}
	if !declaredIntegerColumn(info, "count") {
		t.Fatal("declaredIntegerColumn(count) = false, want true")
	}
	if !declaredIntegerColumn(info, "a~b/c") {
		t.Fatal("declaredIntegerColumn(a~b/c) = false, want true")
	}
	if declaredIntegerColumn(info, "amount") {
		t.Fatal("declaredIntegerColumn(amount) = true, want false")
	}
	if declaredIntegerColumn(info, "name") || declaredIntegerColumn(info, "missing") {
		t.Fatal("declaredIntegerColumn matched non-integer or missing column")
	}

	// appendDirectPatchValueJSON handles []byte and *[]byte (nil and non-nil) identically.
	raw := []byte("hello \"world\"\n")
	var nilRaw *[]byte
	got, ok := appendDirectPatchValueJSON(nil, raw)
	if !ok || string(got) != `"hello \"world\"\n"` {
		t.Fatalf("appendDirectPatchValueJSON([]byte) = (%q, %v)", got, ok)
	}
	got, ok = appendDirectPatchValueJSON(nil, &raw)
	if !ok || string(got) != `"hello \"world\"\n"` {
		t.Fatalf("appendDirectPatchValueJSON(*[]byte) = (%q, %v)", got, ok)
	}
	got, ok = appendDirectPatchValueJSON(nil, nilRaw)
	if !ok || string(got) != "null" {
		t.Fatalf("appendDirectPatchValueJSON(nil *[]byte) = (%q, %v)", got, ok)
	}

	// postgresWriteParamInto packs multiple int64/float64 params without aliasing.
	var textBuf []byte
	p1, err := postgresWriteParamInto(int64(123456), false, &textBuf)
	if err != nil {
		t.Fatalf("postgresWriteParamInto(int64): %v", err)
	}
	p2, err := postgresWriteParamInto(float64(3.5), false, &textBuf)
	if err != nil {
		t.Fatalf("postgresWriteParamInto(float64): %v", err)
	}
	if string(p1.Bytes) != "123456" || string(p2.Bytes) != "3.5" {
		t.Fatalf("params = (%q, %q), want (123456, 3.5)", p1.Bytes, p2.Bytes)
	}

	// Zero-alloc assertions for hot helpers.
	if allocs := testing.AllocsPerRun(200, func() {
		if !declaredIntegerColumn(info, "count") {
			panic("unexpected")
		}
	}); allocs != 0 {
		t.Fatalf("declaredIntegerColumn allocs = %v, want 0", allocs)
	}

	scratch := make([]byte, 0, 64)
	if allocs := testing.AllocsPerRun(200, func() {
		scratch, _ = appendDirectPatchValueJSON(scratch[:0], raw)
	}); allocs != 0 {
		t.Fatalf("appendDirectPatchValueJSON([]byte) allocs = %v, want 0", allocs)
	}

	textBuf = make([]byte, 0, 64)
	if allocs := testing.AllocsPerRun(200, func() {
		textBuf = textBuf[:0]
		if _, err := postgresWriteParamInto(int64(987654321), false, &textBuf); err != nil {
			panic(err)
		}
		if _, err := postgresWriteParamInto(float64(42.25), false, &textBuf); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("postgresWriteParamInto allocs = %v, want 0", allocs)
	}

	queries := []Query{{
		SQL:    "UPDATE docs SET n = n + ? WHERE id = ?",
		Params: []shardservice.Param{shardservice.NumberParam("1"), shardservice.StringParam("k1")},
		Class:  ClassBatch,
	}}
	if allocs := testing.AllocsPerRun(200, func() {
		_ = replicatedSQLTransactionRequestDigest(queries)
	}); allocs != 0 {
		t.Fatalf("replicatedSQLTransactionRequestDigest allocs = %v, want 0", allocs)
	}

	targetDigest := sha256.Sum256([]byte("manifest"))
	retainedRange := distribution.KeyRange{
		Start: distribution.KeyspacePoint{0x01},
		End:   distribution.KeyspaceEnd{Max: true},
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if d := RetainedRangeLineageDigest(targetDigest, retainedRange); d == ([sha256.Size]byte{}) {
			panic("unexpected empty digest")
		}
	}); allocs != 0 {
		t.Fatalf("RetainedRangeLineageDigest allocs = %v, want 0", allocs)
	}

	colocOn := &sqlast.JoinCond{
		Keys: []sqlast.JoinKeyCond{{
			Left:  &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "tenant_id"}}},
			Right: &sqlast.PathExpr{Source: 1, Segments: []sqlast.Segment{{Key: "tenant_id"}}},
		}},
	}
	colocPlacements := []distribution.TablePlacement{
		{Columns: []string{"/tenant_id"}},
		{Columns: []string{"/tenant_id"}},
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if !joinProvesColocation(colocOn, 1, colocPlacements) {
			panic("expected colocation")
		}
	}); allocs != 0 {
		t.Fatalf("joinProvesColocation allocs = %v, want 0", allocs)
	}
}

func BenchmarkDeclaredIntegerColumn(b *testing.B) {
	info := sqldriver.TableInfo{
		Columns: []sqldriver.ColumnInfo{
			{Path: "/id", Types: sqlast.TypeString},
			{Path: "/count", Types: sqlast.TypeInteger},
		},
	}
	b.ReportAllocs()
	for b.Loop() {
		if !declaredIntegerColumn(info, "count") {
			b.Fatal("expected match")
		}
	}
}

func BenchmarkPostgresWriteParamInto(b *testing.B) {
	buf := make([]byte, 0, 64)
	b.ReportAllocs()
	for b.Loop() {
		buf = buf[:0]
		if _, err := postgresWriteParamInto(int64(987654321), false, &buf); err != nil {
			b.Fatal(err)
		}
		if _, err := postgresWriteParamInto(float64(42.25), false, &buf); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplicatedSQLTransactionRequestDigest(b *testing.B) {
	queries := []Query{{
		SQL:    "UPDATE docs SET n = n + ? WHERE id = ?",
		Params: []shardservice.Param{shardservice.NumberParam("1"), shardservice.StringParam("k1")},
		Class:  ClassBatch,
	}}
	b.ReportAllocs()
	for b.Loop() {
		_ = replicatedSQLTransactionRequestDigest(queries)
	}
}

func BenchmarkDigestWriterString(b *testing.B) {
	w := digestWriter{h: sha256.New()}
	b.ReportAllocs()
	for b.Loop() {
		w.h.Reset()
		w.string("dist-primary")
		w.string("shard-0001")
		w.u64(42)
	}
}

func BenchmarkWriteSQLPathIndexed(b *testing.B) {
	p := &sqlast.PathExpr{
		Segments: []sqlast.Segment{
			{Key: "items"},
			{IsIndex: true, Index: 12345},
			{Key: "body"},
		},
	}
	var sb strings.Builder
	sb.Grow(64)
	b.ReportAllocs()
	for b.Loop() {
		sb.Reset()
		writeSQLPath(&sb, p)
	}
}

func BenchmarkRetainedRangeLineageDigest(b *testing.B) {
	targetDigest := sha256.Sum256([]byte("manifest"))
	retainedRange := distribution.KeyRange{
		Start: distribution.KeyspacePoint{0x01},
		End:   distribution.KeyspaceEnd{Max: true},
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = RetainedRangeLineageDigest(targetDigest, retainedRange)
	}
}

func BenchmarkJoinProvesColocation(b *testing.B) {
	on := &sqlast.JoinCond{
		Keys: []sqlast.JoinKeyCond{{
			Left:  &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "tenant_id"}}},
			Right: &sqlast.PathExpr{Source: 1, Segments: []sqlast.Segment{{Key: "tenant_id"}}},
		}},
	}
	placements := []distribution.TablePlacement{
		{Columns: []string{"/tenant_id"}},
		{Columns: []string{"/tenant_id"}},
	}
	b.ReportAllocs()
	for b.Loop() {
		if !joinProvesColocation(on, 1, placements) {
			b.Fatal("expected colocation")
		}
	}
}

func TestContainsFoldASCII(t *testing.T) {
	cases := []struct {
		s, upper string
		want     bool
	}{
		{"", "", true},
		{"", "SELECT", false},
		{"SEL", "SELECT", false},
		{"UPDATE rf3_sql_bench SET score=score+1 WHERE id=$1", "SELECT", false},
		{"INSERT INTO t SELECT * FROM u", "SELECT", true},
		{"insert into t select * from u", "SELECT", true},
		{"insert into t SeLeCt", "SELECT", true},
		{"\x7fSELECT", "_SELECT", false},
		{"_select", "_SELECT", true},
	}
	for _, tc := range cases {
		if got := containsFoldASCII(tc.s, tc.upper); got != tc.want {
			t.Fatalf("containsFoldASCII(%q, %q) = %t, want %t", tc.s, tc.upper, got, tc.want)
		}
	}
}

func TestPreparedPlanBindIntoWithScratchZeroAlloc(t *testing.T) {
	snapshot, _, _ := replicatedSQLSplitTransactionFixture(t)
	ctx := t.Context()

	pointSelect, err := snapshot.Prepare(ctx, `SELECT id, n FROM messages WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	rangeSelect, err := snapshot.Prepare(ctx, `SELECT id, n FROM messages WHERE id >= ? ORDER BY id LIMIT 64`)
	if err != nil {
		t.Fatal(err)
	}
	pointUpdate, err := snapshot.Prepare(ctx, `UPDATE messages SET n = n + 1 WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}

	args := []any{"message-42"}
	var scratch planBindScratch
	var boundPlan BoundPlan
	var boundWrite BoundWritePlan

	// Warm scratch buffers once.
	if err := pointSelect.bindIntoWithScratch(args, &boundPlan, &scratch); err != nil {
		t.Fatal(err)
	}
	if err := rangeSelect.bindIntoWithScratch(args, &boundPlan, &scratch); err != nil {
		t.Fatal(err)
	}
	if err := pointUpdate.bindWriteIntoWithScratch(args, &boundWrite, &scratch.constraints); err != nil {
		t.Fatal(err)
	}

	if allocs := testing.AllocsPerRun(500, func() {
		if err := pointSelect.bindIntoWithScratch(args, &boundPlan, &scratch); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("pointSelect bindIntoWithScratch allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if err := rangeSelect.bindIntoWithScratch(args, &boundPlan, &scratch); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("rangeSelect bindIntoWithScratch allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if err := pointUpdate.bindWriteIntoWithScratch(args, &boundWrite, &scratch.constraints); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("pointUpdate bindWriteIntoWithScratch allocs = %v, want 0", allocs)
	}
}

func BenchmarkGatewayBindIntoVsBind(b *testing.B) {
	snapshot, _, _ := replicatedSQLSplitTransactionFixture(b)
	ctx := b.Context()
	pointSelect, err := snapshot.Prepare(ctx, `SELECT id, n FROM messages WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	pointUpdate, err := snapshot.Prepare(ctx, `UPDATE messages SET n = n + 1 WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	args := []any{"message-42"}

	b.Run("SelectPoint/LegacyBind", func(b *testing.B) {
		var dst BoundPlan
		b.ReportAllocs()
		for b.Loop() {
			if err := pointSelect.BindInto(args, &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SelectPoint/BindIntoScratch_C1", func(b *testing.B) {
		var dst BoundPlan
		var scratch planBindScratch
		_ = pointSelect.bindIntoWithScratch(args, &dst, &scratch)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := pointSelect.bindIntoWithScratch(args, &dst, &scratch); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SelectPoint/BindIntoScratch_C8", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(8)
		b.RunParallel(func(pb *testing.PB) {
			var dst BoundPlan
			var scratch planBindScratch
			localArgs := []any{"message-42"}
			_ = pointSelect.bindIntoWithScratch(localArgs, &dst, &scratch)
			for pb.Next() {
				if err := pointSelect.bindIntoWithScratch(localArgs, &dst, &scratch); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
	b.Run("UpdatePoint/LegacyBindWrite", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := pointUpdate.BindWrite(args); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("UpdatePoint/BindWriteIntoScratch_C1", func(b *testing.B) {
		var dst BoundWritePlan
		var scratch planBindScratch
		_ = pointUpdate.bindWriteIntoWithScratch(args, &dst, &scratch.constraints)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := pointUpdate.bindWriteIntoWithScratch(args, &dst, &scratch.constraints); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("UpdatePoint/BindWriteIntoScratch_C8", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(8)
		b.RunParallel(func(pb *testing.PB) {
			var dst BoundWritePlan
			var scratch planBindScratch
			localArgs := []any{"message-42"}
			_ = pointUpdate.bindWriteIntoWithScratch(localArgs, &dst, &scratch.constraints)
			for pb.Next() {
				if err := pointUpdate.bindWriteIntoWithScratch(localArgs, &dst, &scratch.constraints); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
