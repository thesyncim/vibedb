package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibekit/pgv3enc"
)

func makeWideBytesBatch(vals []string, isNull []bool) CopyColumnBatch {
	data := make([]byte, 0, len(vals)*16)
	offs := make([]uint32, len(vals)+1)
	nulls := make([]uint64, (len(vals)+63)/64)
	nc := 0
	for i, s := range vals {
		if isNull != nil && isNull[i] {
			nulls[i>>6] |= 1 << (uint(i) & 63)
			nc++
		} else {
			data = append(data, s...)
		}
		offs[i+1] = uint32(len(data))
	}
	return CopyColumnBatch{
		Kind:      CopyColumnBytes,
		Data:      data,
		Offsets:   offs,
		Nulls:     nulls,
		NullCount: nc,
	}
}

func makeWideIntBatch(vals []int64, isNull []bool) CopyColumnBatch {
	nulls := make([]uint64, (len(vals)+63)/64)
	nc := 0
	for i := range vals {
		if isNull != nil && isNull[i] {
			nulls[i>>6] |= 1 << (uint(i) & 63)
			nc++
		}
	}
	return CopyColumnBatch{
		Kind:      CopyColumnInt64,
		Ints:      vals,
		Nulls:     nulls,
		NullCount: nc,
	}
}

func mustExecSQL(tb testing.TB, sess *Session, sql string) {
	tb.Helper()
	ctx := context.Background()
	st, err := sess.Prepare(ctx, sql)
	if err != nil {
		tb.Fatalf("prepare %q: %v", sql, err)
	}
	defer st.Close()
	if _, err := st.Exec(ctx, nil); err != nil {
		tb.Fatalf("exec %q: %v", sql, err)
	}
}

func mustQueryInt64(tb testing.TB, sess *Session, sql string) int64 {
	tb.Helper()
	ctx := context.Background()
	st, err := sess.Prepare(ctx, sql)
	if err != nil {
		tb.Fatalf("prepare %q: %v", sql, err)
	}
	defer st.Close()
	rows, err := st.Query(ctx, nil)
	if err != nil {
		tb.Fatalf("query %q: %v", sql, err)
	}
	defer rows.Close()
	if !rows.Next() {
		tb.Fatalf("query %q returned no rows (closeErr=%v)", sql, rows.Close())
	}
	if v, ok := rows.Cell(0).Int64(); ok {
		return v
	}
	if f, ok := rows.Cell(0).Float64(); ok {
		return int64(f)
	}
	tb.Fatalf("query %q got non-int64 cell %q", sql, rows.Cell(0).String())
	return 0
}

func mustQueryAllStrings(tb testing.TB, sess *Session, sql string, nCols int) [][]string {
	tb.Helper()
	ctx := context.Background()
	st, err := sess.Prepare(ctx, sql)
	if err != nil {
		tb.Fatalf("prepare %q: %v", sql, err)
	}
	defer st.Close()
	rows, err := st.Query(ctx, nil)
	if err != nil {
		tb.Fatalf("query %q: %v", sql, err)
	}
	defer rows.Close()
	var out [][]string
	for rows.Next() {
		row := make([]string, nCols)
		for i := range nCols {
			c := rows.Cell(i)
			if c.IsNull() {
				row[i] = "<NULL>"
			} else if p := c.Payload(); len(p) > 0 {
				row[i] = string(p)
			} else {
				row[i] = c.String()
			}
		}
		out = append(out, row)
	}
	return out
}

func TestWideCopyDynamicJSONBAndArrays(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_dyn.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	mustExecSQL(t, sess, `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		tenant_id INT NOT NULL,
		entity_id UUID NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		attrs JSONB,
		tags TEXT[],
		nums INT[],
		refs UUID[]
	) USING columnar`)

	const totalRows = 12_000
	const batchRows = 4096
	cols := []string{"id", "tenant_id", "entity_id", "created_at", "attrs", "tags", "nums", "refs"}

	tagPatterns := []string{`{core,beta}`, `{}`, `{"a,b","c\"d"}`, `{NULL,x}`, `["json","arr"]`}
	numPatterns := []string{`{1,2,3}`, `{}`, `{NULL,-5}`, `[10,20]`, `{42}`}
	refPatterns := []string{`{550e8400-e29b-41d4-a716-446655440001,550e8400-e29b-41d4-a716-446655440002}`, `{}`, `{NULL,550e8400-e29b-41d4-a716-446655440003}`, `["550e8400-e29b-41d4-a716-446655440004"]`, `{550e8400-e29b-41d4-a716-446655440005}`}

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk: ok=%v wide=%v err=%v", ok, bw != nil && bw.wide != nil, err)
	}
	for start := 0; start < totalRows; start += batchRows {
		n := min(batchRows, totalRows-start)
		ids := make([]int64, n)
		tenants := make([]int64, n)
		entities := make([]string, n)
		ts := make([]string, n)
		attrs := make([]string, n)
		attrsNull := make([]bool, n)
		tags := make([]string, n)
		tagsNull := make([]bool, n)
		nums := make([]string, n)
		numsNull := make([]bool, n)
		refs := make([]string, n)
		refsNull := make([]bool, n)
		for i := range n {
			r := start + i + 1
			ids[i] = int64(r)
			tenants[i] = int64(r % 10)
			entities[i] = fmt.Sprintf("550e8400-e29b-41d4-a716-%012x", r)
			ts[i] = "2026-01-15 12:34:56+00"
			if r%6 == 0 {
				attrsNull[i] = true
			} else {
				attrs[i] = fmt.Sprintf(`{"kind":"click","n":%d,"flag":%t}`, r%5, r%2 == 0)
			}
			if r%6 == 1 {
				tagsNull[i] = true
			} else {
				tags[i] = tagPatterns[r%len(tagPatterns)]
			}
			if r%6 == 2 {
				numsNull[i] = true
			} else {
				nums[i] = numPatterns[r%len(numPatterns)]
			}
			if r%6 == 3 {
				refsNull[i] = true
			} else {
				refs[i] = refPatterns[r%len(refPatterns)]
			}
		}
		batch := []CopyColumnBatch{
			makeWideIntBatch(ids, nil),
			makeWideIntBatch(tenants, nil),
			makeWideBytesBatch(entities, nil),
			makeWideBytesBatch(ts, nil),
			makeWideBytesBatch(attrs, attrsNull),
			makeWideBytesBatch(tags, tagsNull),
			makeWideBytesBatch(nums, numsNull),
			makeWideBytesBatch(refs, refsNull),
		}
		if err := bw.WriteBatch(batch, n); err != nil {
			t.Fatalf("WriteBatch start=%d: %v", start, err)
		}
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events`); got != totalRows {
		t.Fatalf("COUNT(*) = %d, want %d", got, totalRows)
	}
	// Verify JSONB sidecar/filter and array sidecar/overlap queries.
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events WHERE attrs @> '{"n":3}'::jsonb`); got != 2000 {
		t.Fatalf("JSONB @> count = %d, want 2000", got)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events WHERE attrs IS NULL`); got != 2000 {
		t.Fatalf("attrs IS NULL count = %d, want 2000", got)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events WHERE tags && ARRAY['core']`); got != 2000 {
		t.Fatalf("TEXT[] && core count = %d, want 2000", got)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events WHERE tags && ARRAY['c"d']`); got != 2000 {
		t.Fatalf("TEXT[] && c\"d count = %d, want 2000", got)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events WHERE nums && ARRAY[10]`); got != 2000 {
		t.Fatalf("INT[] && 10 count = %d, want 2000", got)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events WHERE refs && ARRAY['550e8400-e29b-41d4-a716-446655440002']`); got != 2000 {
		t.Fatalf("UUID[] && count = %d, want 2000", got)
	}

	// Verify appending into a non-empty dynamic wide table (exercises legacy fallback in flushPartitionLocked).
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw2, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw2.wide == nil {
		t.Fatalf("BeginCopyBulk 2: ok=%v err=%v", ok, err)
	}
	batch2 := []CopyColumnBatch{
		makeWideIntBatch([]int64{totalRows + 1, totalRows + 2}, nil),
		makeWideIntBatch([]int64{1, 2}, nil),
		makeWideBytesBatch([]string{"550e8400-e29b-41d4-a716-000000000001", "550e8400-e29b-41d4-a716-000000000002"}, nil),
		makeWideBytesBatch([]string{"2026-01-16 00:00:00+00", "2026-01-16 00:00:01+00"}, nil),
		makeWideBytesBatch([]string{`{"appended":true}`, ""}, []bool{false, true}),
		makeWideBytesBatch([]string{`{core,new}`, ""}, []bool{false, true}),
		makeWideBytesBatch([]string{`{7,8}`, ""}, []bool{false, true}),
		makeWideBytesBatch([]string{`{}`, ""}, []bool{false, true}),
	}
	if err := bw2.WriteBatch(batch2, 2); err != nil {
		t.Fatal(err)
	}
	bw2.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM events`); got != totalRows+2 {
		t.Fatalf("post-append COUNT(*) = %d, want %d", got, totalRows+2)
	}
	rows := mustQueryAllStrings(t, sess, `SELECT id, attrs, tags, nums FROM events WHERE id = 12001`, 4)
	if len(rows) != 1 || rows[0][1] != `{"appended":true}` {
		t.Fatalf("appended row mismatch: %+v", rows)
	}
}

func TestWideCopyCompositePK2And3Cols(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_comp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// 2-column composite PK: (INT, BIGINT)
	mustExecSQL(t, sess, `CREATE TABLE items (
		tenant_id INT NOT NULL,
		item_id BIGINT NOT NULL,
		label TEXT,
		attrs JSONB,
		PRIMARY KEY (tenant_id, item_id)
	) USING columnar`)

	const totalRows = 12_000
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "items", []string{"tenant_id", "item_id", "label", "attrs"})
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk(items): ok=%v wide=%v err=%v", ok, bw != nil && bw.wide != nil, err)
	}
	tids := make([]int64, totalRows)
	iids := make([]int64, totalRows)
	labels := make([]string, totalRows)
	attrs := make([]string, totalRows)
	for i := range totalRows {
		tids[i] = int64(i/1000 + 1)
		iids[i] = int64(i%1000 + 1)
		labels[i] = fmt.Sprintf("item-%d", i+1)
		attrs[i] = fmt.Sprintf(`{"idx":%d}`, i+1)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch(tids, nil),
		makeWideIntBatch(iids, nil),
		makeWideBytesBatch(labels, nil),
		makeWideBytesBatch(attrs, nil),
	}, totalRows); err != nil {
		t.Fatal(err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM items`); got != totalRows {
		t.Fatalf("items COUNT(*) = %d, want %d", got, totalRows)
	}
	// Exact point lookup via directPointPlan.
	stPt, err := sess.Prepare(ctx, `SELECT label FROM items WHERE tenant_id = $1 AND item_id = $2`)
	if err != nil {
		t.Fatal(err)
	}
	defer stPt.Close()
	ptRows, err := stPt.Query(ctx, []any{int64(7), int64(42)})
	if err != nil {
		t.Fatal(err)
	}
	if !ptRows.Next() {
		t.Fatalf("items point lookup miss (closeErr=%v)", ptRows.Close())
	}
	gotLabel := string(ptRows.Cell(0).Payload())
	if raw, ok := ptRows.Cell(0).TextBytes(); ok {
		gotLabel = string(raw)
	}
	_ = ptRows.Close()
	if gotLabel != "item-6042" {
		t.Fatalf("items point lookup = %q, want item-6042", gotLabel)
	}

	// 3-column composite PK: (INT, UUID, UUID)
	mustExecSQL(t, sess, `CREATE TABLE memberships (
		tenant_id INT NOT NULL,
		group_id UUID NOT NULL,
		entity_id UUID NOT NULL,
		role TEXT NOT NULL,
		PRIMARY KEY (tenant_id, group_id, entity_id)
	) USING columnar`)

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw3, ok, err := sess.BeginCopyBulk(ctx, "memberships", []string{"tenant_id", "group_id", "entity_id", "role"})
	if err != nil || !ok || bw3.wide == nil {
		t.Fatalf("BeginCopyBulk(memberships): ok=%v wide=%v err=%v", ok, bw3 != nil && bw3.wide != nil, err)
	}
	mtids := make([]int64, totalRows)
	gids := make([]string, totalRows)
	eids := make([]string, totalRows)
	roles := make([]string, totalRows)
	for i := range totalRows {
		mtids[i] = int64(i%5 + 1)
		gids[i] = fmt.Sprintf("11111111-1111-4111-8111-%012X", i/100)
		eids[i] = fmt.Sprintf("22222222-2222-4222-8222-%012x", i)
		roles[i] = fmt.Sprintf("r%d", i%3)
	}
	if err := bw3.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch(mtids, nil),
		makeWideBytesBatch(gids, nil),
		makeWideBytesBatch(eids, nil),
		makeWideBytesBatch(roles, nil),
	}, totalRows); err != nil {
		t.Fatal(err)
	}
	bw3.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM memberships`); got != totalRows {
		t.Fatalf("memberships COUNT(*) = %d, want %d", got, totalRows)
	}
	// Verify case-insensitive UUID lookup hits canonicalized composite key.
	stM, err := sess.Prepare(ctx, `SELECT role FROM memberships WHERE tenant_id = $1 AND group_id = $2 AND entity_id = $3`)
	if err != nil {
		t.Fatal(err)
	}
	defer stM.Close()
	target := 3456
	mRows, err := stM.Query(ctx, []any{
		int64(target%5 + 1),
		fmt.Sprintf("11111111-1111-4111-8111-%012x", target/100),
		fmt.Sprintf("22222222-2222-4222-8222-%012X", target),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !mRows.Next() {
		t.Fatalf("memberships point lookup miss (closeErr=%v)", mRows.Close())
	}
	gotRole := string(mRows.Cell(0).Payload())
	if raw, ok := mRows.Cell(0).TextBytes(); ok {
		gotRole = string(raw)
	}
	_ = mRows.Close()
	if want := fmt.Sprintf("r%d", target%3); gotRole != want {
		t.Fatalf("memberships role = %q, want %q", gotRole, want)
	}
}

func TestWideCopyCompositePKDuplicatesAndRollback(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_dup.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	mustExecSQL(t, sess, `CREATE TABLE items (
		tenant_id INT NOT NULL,
		item_id BIGINT NOT NULL,
		val TEXT,
		PRIMARY KEY (tenant_id, item_id)
	) USING columnar`)

	// 1. Within-batch duplicate composite PK rolls back cleanly.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "items", []string{"tenant_id", "item_id", "val"})
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	err = bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{1, 1, 1}, nil),
		makeWideIntBatch([]int64{10, 20, 10}, nil),
		makeWideBytesBatch([]string{"a", "b", "c"}, nil),
	}, 3)
	bw.Close()
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("within-batch dup err = %v, want ErrDuplicatePrimaryKey", err)
	}
	_ = sess.Rollback(ctx)
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM items`); got != 0 {
		t.Fatalf("post-rollback count = %d, want 0", got)
	}

	// 2. Cross-batch / cross-wide-block duplicate composite PK (first block 65,536 rows, second block overlaps).
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "items", []string{"tenant_id", "item_id", "val"})
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk cross-block: ok=%v err=%v", ok, err)
	}
	const blockRows = columnbatch.MaxWideStripeRows
	tids := make([]int64, blockRows)
	iids := make([]int64, blockRows)
	vals := make([]string, blockRows)
	for i := range blockRows {
		tids[i] = 1
		iids[i] = int64(i + 1)
		vals[i] = "ok"
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch(tids, nil),
		makeWideIntBatch(iids, nil),
		makeWideBytesBatch(vals, nil),
	}, blockRows); err != nil {
		t.Fatal(err)
	}
	// Duplicate row (1, 500) in the second block triggers wideNeedDupChk -> checkPendingCompositePKDup.
	_ = bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{1}, nil),
		makeWideIntBatch([]int64{500}, nil),
		makeWideBytesBatch([]string{"dup"}, nil),
	}, 1)
	bw.Close()
	err = sess.Commit(ctx)
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("cross-block dup commit err = %v, want ErrDuplicatePrimaryKey", err)
	}
	_ = sess.Rollback(ctx)
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM items`); got != 0 {
		t.Fatalf("post-cross-block-rollback count = %d, want 0", got)
	}

	// 3. Seed committed rows, then verify duplicate against existing disk rows is rejected.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "items", []string{"tenant_id", "item_id", "val"})
	if err != nil || !ok {
		t.Fatal(err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{1, 2}, nil),
		makeWideIntBatch([]int64{10, 20}, nil),
		makeWideBytesBatch([]string{"seed1", "seed2"}, nil),
	}, 2); err != nil {
		t.Fatal(err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "items", []string{"tenant_id", "item_id", "val"})
	if err != nil || !ok {
		t.Fatal(err)
	}
	_ = bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{2, 3}, nil),
		makeWideIntBatch([]int64{20, 30}, nil),
		makeWideBytesBatch([]string{"dup-existing", "new"}, nil),
	}, 2)
	bw.Close()
	err = sess.Commit(ctx)
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("existing-row dup commit err = %v, want ErrDuplicatePrimaryKey", err)
	}
	_ = sess.Rollback(ctx)
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM items`); got != 2 {
		t.Fatalf("post-existing-dup count = %d, want 2", got)
	}
}

func TestWideCopyDynamicValidationErrors(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_val.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	mustExecSQL(t, sess, `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		attrs JSONB,
		tags TEXT[],
		nums INT[]
	) USING columnar`)

	cases := []struct {
		name string
		attr string
		tag  string
		num  string
	}{
		{"bad_json", `{bad`, `{}`, `{}`},
		{"bad_pg_array_unclosed", `{}`, `{a,b`, `{}`},
		{"bad_pg_array_syntax", `{}`, `not_an_array`, `{}`},
		{"bad_json_array_syntax", `{}`, `[bad`, `{}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			bw, ok, err := sess.BeginCopyBulk(ctx, "events", []string{"id", "attrs", "tags", "nums"})
			if err != nil || !ok {
				t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
			}
			werr := bw.WriteBatch([]CopyColumnBatch{
				makeWideIntBatch([]int64{1}, nil),
				makeWideBytesBatch([]string{tc.attr}, nil),
				makeWideBytesBatch([]string{tc.tag}, nil),
				makeWideBytesBatch([]string{tc.num}, nil),
			}, 1)
			bw.Close()
			if werr == nil {
				_ = sess.Commit(ctx)
				t.Fatalf("expected error for %s", tc.name)
			}
			_ = sess.Rollback(ctx)
		})
	}
}

func BenchmarkWideCopyDynamic100k(b *testing.B) {
	const rows = 100_000
	const batchRows = 4096
	ctx := context.Background()

	ids := make([]int64, batchRows)
	tenants := make([]int64, batchRows)
	entities := make([]string, batchRows)
	ts := make([]string, batchRows)
	attrs := make([]string, batchRows)
	tags := make([]string, batchRows)
	for i := range batchRows {
		tenants[i] = int64(i % 64)
		entities[i] = fmt.Sprintf("550e8400-e29b-41d4-a716-%012x", i)
		ts[i] = "2026-01-15 12:34:56+00"
		attrs[i] = fmt.Sprintf(`{"kind":"ev","n":%d,"ok":true}`, i%16)
		tags[i] = `{core,beta}`
	}
	cols := []string{"id", "tenant_id", "entity_id", "created_at", "attrs", "tags"}
	batch := []CopyColumnBatch{
		makeWideIntBatch(ids, nil),
		makeWideIntBatch(tenants, nil),
		makeWideBytesBatch(entities, nil),
		makeWideBytesBatch(ts, nil),
		makeWideBytesBatch(attrs, nil),
		makeWideBytesBatch(tags, nil),
	}

	b.ResetTimer()
	for iter := 0; b.Loop(); iter++ {
		b.StopTimer()
		db, err := Open(filepath.Join(b.TempDir(), fmt.Sprintf("wd-%d.db", iter)))
		if err != nil {
			b.Fatal(err)
		}
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Fatal(err)
		}
		mustExecSQL(b, sess, `CREATE TABLE events (id BIGINT PRIMARY KEY, tenant_id INT NOT NULL, entity_id UUID NOT NULL, created_at TIMESTAMPTZ NOT NULL, attrs JSONB, tags TEXT[]) USING columnar`)
		b.StartTimer()

		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
		if err != nil || !ok || bw.wide == nil {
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

func BenchmarkWideCopyCompositePK50k(b *testing.B) {
	const rows = 50_000
	const batchRows = 4096
	ctx := context.Background()

	tenants := make([]int64, batchRows)
	gids := make([]string, batchRows)
	eids := make([]string, batchRows)
	roles := make([]string, batchRows)
	for i := range batchRows {
		tenants[i] = int64(i%8 + 1)
		gids[i] = fmt.Sprintf("11111111-1111-4111-8111-%012x", i/64)
		roles[i] = "member"
	}
	cols := []string{"tenant_id", "group_id", "entity_id", "role"}
	tb := makeWideIntBatch(tenants, nil)
	gb := makeWideBytesBatch(gids, nil)
	rb := makeWideBytesBatch(roles, nil)

	b.ResetTimer()
	for iter := 0; b.Loop(); iter++ {
		b.StopTimer()
		db, err := Open(filepath.Join(b.TempDir(), fmt.Sprintf("wc-%d.db", iter)))
		if err != nil {
			b.Fatal(err)
		}
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Fatal(err)
		}
		mustExecSQL(b, sess, `CREATE TABLE memberships (tenant_id INT NOT NULL, group_id UUID NOT NULL, entity_id UUID NOT NULL, role TEXT NOT NULL, PRIMARY KEY (tenant_id, group_id, entity_id)) USING columnar`)
		b.StartTimer()

		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, "memberships", cols)
		if err != nil || !ok || bw.wide == nil {
			b.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
		}
		seq := 0
		for rem := rows; rem > 0; {
			n := min(rem, batchRows)
			for i := range n {
				eids[i] = fmt.Sprintf("22222222-2222-4222-8222-%012x", seq)
				seq++
			}
			eb := makeWideBytesBatch(eids[:n], nil)
			if err := bw.WriteBatch([]CopyColumnBatch{tb, gb, eb, rb}, n); err != nil {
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

func mustQueryAllText(tb testing.TB, sess *Session, sql string, nCols int) [][]string {
	tb.Helper()
	ctx := context.Background()
	st, err := sess.Prepare(ctx, sql)
	if err != nil {
		tb.Fatalf("prepare %q: %v", sql, err)
	}
	defer st.Close()
	rows, err := st.Query(ctx, nil)
	if err != nil {
		tb.Fatalf("query %q: %v", sql, err)
	}
	defer rows.Close()
	var out [][]string
	for rows.Next() {
		row := make([]string, nCols)
		for i := range nCols {
			c := rows.Cell(i)
			if c.IsNull() {
				row[i] = "<NULL>"
			} else if s, ok := c.Text(); ok {
				row[i] = s
			} else if p := c.Payload(); len(p) > 0 {
				row[i] = string(p)
			} else {
				row[i] = c.String()
			}
		}
		out = append(out, row)
	}
	return out
}

func TestWideCopyCanonicalizesTypedBytes(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_canon.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	ddlFmt := `CREATE TABLE %s (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		score BIGINT NOT NULL,
		ext_id UUID NOT NULL,
		d_col DATE NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		local_ts TIMESTAMP NOT NULL,
		deleted_at TIMESTAMPTZ
	)%s`
	mustExecSQL(t, sess, fmt.Sprintf(ddlFmt, "ev_col", " USING columnar"))
	mustExecSQL(t, sess, fmt.Sprintf(ddlFmt, "ev_ref", ""))

	const totalDays = 12
	const perDay = 4
	const totalRows = totalDays * perDay
	base := time.Date(2025, 6, 5, 0, 0, 3, 0, time.UTC)
	plusTwo := time.FixedZone("UTC+2", 2*3600)

	ids := make([]int64, totalRows)
	grps := make([]int64, totalRows)
	scores := make([]int64, totalRows)
	extIDs := make([]string, totalRows)
	dates := make([]string, totalRows)
	created := make([]string, totalRows)
	locals := make([]string, totalRows)
	deleted := make([]string, totalRows)
	deletedNull := make([]bool, totalRows)

	for d := range totalDays {
		for j := range perDay {
			i := d*perDay + j
			tm := base.AddDate(0, 0, d).Add(time.Duration(j*3) * time.Hour)
			ids[i] = int64(i + 1)
			grps[i] = int64(i % 4)
			scores[i] = int64((i + 1) * 10)
			extIDs[i] = fmt.Sprintf("550E8400-E29B-41D4-A716-%012X", i+1)
			if j%2 == 0 {
				dates[i] = tm.Format("2006/01/02")
				created[i] = tm.Format("2006-01-02 15:04:05.000000+00")
				locals[i] = tm.Format("2006-01-02 15:04:05.000000")
			} else {
				dates[i] = tm.Format("2006-01-02")
				created[i] = tm.In(plusTwo).Format("2006-01-02 15:04:05.000000-07:00")
				locals[i] = tm.Format("2006-01-02 15:04:05.000000") + "+02:00"
			}
			if i%5 == 0 {
				deleted[i] = tm.Add(time.Hour).Format("2006-01-02 15:04:05.000000+00")
			} else {
				deletedNull[i] = true
			}
			delSQL := "NULL"
			if !deletedNull[i] {
				delSQL = fmt.Sprintf("'%s'", deleted[i])
			}
			mustExecSQL(t, sess, fmt.Sprintf(
				`INSERT INTO ev_ref (id, grp, score, ext_id, d_col, created_at, local_ts, deleted_at) VALUES (%d, %d, %d, '%s', '%s', '%s', '%s', %s)`,
				ids[i], grps[i], scores[i], extIDs[i], dates[i], created[i], locals[i], delSQL,
			))
		}
	}
	// Pre-1970 edge rows for DATE_TRUNC Euclidean floor parity.
	preRow := []string{
		"1969-12-28 23:59:59.500000+00",
		"1969-12-29 00:00:00.000001+00",
		"1969-12-31 23:59:59.999999+00",
	}
	preDDL := `CREATE TABLE %s (id BIGINT PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL, local_ts TIMESTAMP NOT NULL)%s`
	mustExecSQL(t, sess, fmt.Sprintf(preDDL, "pre_col", " USING columnar"))
	mustExecSQL(t, sess, fmt.Sprintf(preDDL, "pre_ref", ""))
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	pbw, ok, err := sess.BeginCopyBulk(ctx, "pre_col", []string{"id", "created_at", "local_ts"})
	if err != nil || !ok || pbw.wide == nil {
		t.Fatalf("BeginCopyBulk(pre_col): ok=%v err=%v", ok, err)
	}
	if err := pbw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{1, 2, 3}, nil),
		makeWideBytesBatch(preRow, nil),
		makeWideBytesBatch([]string{"1969-12-28 23:59:59.500000", "1969-12-29 00:00:00.000001", "1969-12-31 23:59:59.999999"}, nil),
	}, 3); err != nil {
		t.Fatal(err)
	}
	pbw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for i, ts := range preRow {
		mustExecSQL(t, sess, fmt.Sprintf(`INSERT INTO pre_ref (id, created_at, local_ts) VALUES (%d, '%s', '%s')`, i+1, ts, ts))
	}

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "ev_col", []string{"id", "grp", "score", "ext_id", "d_col", "created_at", "local_ts", "deleted_at"})
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk(ev_col): ok=%v wide=%v err=%v", ok, bw != nil && bw.wide != nil, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch(ids, nil),
		makeWideIntBatch(grps, nil),
		makeWideIntBatch(scores, nil),
		makeWideBytesBatch(extIDs, nil),
		makeWideBytesBatch(dates, nil),
		makeWideBytesBatch(created, nil),
		makeWideBytesBatch(locals, nil),
		makeWideBytesBatch(deleted, deletedNull),
	}, totalRows); err != nil {
		t.Fatal(err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify stored canonical bytes match RowStore INSERT row-for-row.
	colAll := mustQueryAllStrings(t, sess, `SELECT id, ext_id, d_col, created_at, local_ts, deleted_at FROM ev_col ORDER BY id`, 6)
	refAll := mustQueryAllStrings(t, sess, `SELECT id, ext_id, d_col, created_at, local_ts, deleted_at FROM ev_ref ORDER BY id`, 6)
	if len(colAll) != len(refAll) {
		t.Fatalf("row count mismatch: col=%d ref=%d", len(colAll), len(refAll))
	}
	for i := range colAll {
		for j := range colAll[i] {
			if colAll[i][j] != refAll[i][j] {
				t.Fatalf("row %d col %d mismatch: wide=%q ref=%q", i, j, colAll[i][j], refAll[i][j])
			}
		}
	}

	// Verify range filter >= '2025-06-05 00:00:00+00' does NOT drop day 1 (space vs 'T' bug).
	if got := mustQueryInt64(t, sess, `SELECT COUNT(*) FROM ev_col WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00'`); got != totalRows {
		t.Fatalf("range COUNT(*) = %d, want %d", got, totalRows)
	}

	// Verify direct wire OIDs 1700 (SUM(BIGINT)) and 25 (DATE_TRUNC TEXT) + 1184/1114 + parity + 0 allocs/op.
	txtFmt := []int16{0}
	binFmt := []int16{1}
	cases := []struct {
		name      string
		sql       string
		refSQL    string
		oids      []int32
		fmts      []int16
		wantRows  int64
		checkZero bool
	}{
		{
			name:      "Q2_sum_bigint_oid1700",
			sql:       `SELECT grp, COUNT(*), SUM(score) FROM ev_col WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`,
			refSQL:    `SELECT grp, COUNT(*), SUM(score) FROM ev_ref WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`,
			oids:      []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDNumeric},
			fmts:      txtFmt,
			wantRows:  4,
			checkZero: true,
		},
		{
			name:      "Q7_date_trunc_day_oid25",
			sql:       `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM ev_col WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			refSQL:    `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM ev_ref WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			oids:      []int32{pgDirectOIDText, pgDirectOIDInt8},
			fmts:      txtFmt,
			wantRows:  totalDays,
			checkZero: true,
		},
		{
			name:      "Q7_date_trunc_day_oid1184_text",
			sql:       `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM ev_col WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			refSQL:    `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM ev_ref WHERE created_at >= '2025-06-05 00:00:00+00' AND created_at < '2025-06-20 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			oids:      []int32{pgDirectOIDTimestamptz, pgDirectOIDInt8},
			fmts:      txtFmt,
			wantRows:  totalDays,
			checkZero: true,
		},
		{
			name:     "Q7_date_trunc_day_notz_oid25",
			sql:      `SELECT DATE_TRUNC('day', local_ts) AS d, COUNT(*) FROM ev_col WHERE local_ts >= '2025-06-05 00:00:00' AND local_ts < '2025-06-20 00:00:00' GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('day', local_ts) AS d, COUNT(*) FROM ev_ref WHERE local_ts >= '2025-06-05 00:00:00' AND local_ts < '2025-06-20 00:00:00' GROUP BY 1 ORDER BY 1`,
			oids:     []int32{pgDirectOIDText, pgDirectOIDInt8},
			fmts:     txtFmt,
			wantRows: totalDays,
		},
		{
			name:     "Q7_date_trunc_day_notz_oid1114_text",
			sql:      `SELECT DATE_TRUNC('day', local_ts) AS d, COUNT(*) FROM ev_col WHERE local_ts >= '2025-06-05 00:00:00' AND local_ts < '2025-06-20 00:00:00' GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('day', local_ts) AS d, COUNT(*) FROM ev_ref WHERE local_ts >= '2025-06-05 00:00:00' AND local_ts < '2025-06-20 00:00:00' GROUP BY 1 ORDER BY 1`,
			oids:     []int32{pgDirectOIDTimestamp, pgDirectOIDInt8},
			fmts:     txtFmt,
			wantRows: totalDays,
		},
		{
			name:     "date_trunc_hour_oid25",
			sql:      `SELECT DATE_TRUNC('hour', created_at) AS h, COUNT(*) FROM ev_col WHERE created_at < '2025-06-06 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('hour', created_at) AS h, COUNT(*) FROM ev_ref WHERE created_at < '2025-06-06 00:00:00+00' GROUP BY 1 ORDER BY 1`,
			oids:     []int32{pgDirectOIDText, pgDirectOIDInt8},
			fmts:     txtFmt,
			wantRows: perDay,
		},
		{
			name:     "date_trunc_minute_notz_oid25",
			sql:      `SELECT DATE_TRUNC('minute', local_ts) AS m, COUNT(*) FROM ev_col WHERE local_ts < '2025-06-06 00:00:00' GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('minute', local_ts) AS m, COUNT(*) FROM ev_ref WHERE local_ts < '2025-06-06 00:00:00' GROUP BY 1 ORDER BY 1`,
			oids:     []int32{pgDirectOIDText, pgDirectOIDInt8},
			fmts:     txtFmt,
			wantRows: perDay,
		},
		{
			name:     "date_trunc_second_oid25",
			sql:      `SELECT DATE_TRUNC('second', created_at) AS s, COUNT(*) FROM pre_col GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('second', created_at) AS s, COUNT(*) FROM pre_ref GROUP BY 1 ORDER BY 1`,
			oids:     []int32{pgDirectOIDText, pgDirectOIDInt8},
			fmts:     txtFmt,
			wantRows: 3,
		},
		{
			name:     "date_trunc_pre1970_day_oid25",
			sql:      `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM pre_col GROUP BY 1 ORDER BY 1`,
			refSQL:   `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM pre_ref GROUP BY 1 ORDER BY 1`,
			oids:     []int32{pgDirectOIDText, pgDirectOIDInt8},
			fmts:     txtFmt,
			wantRows: 3,
		},
	}

	buf := make([]byte, 0, 8192)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			defer p.Close()
			got, n, handled, err := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
			if err != nil || !handled {
				t.Fatalf("WriteDirectPGv3: handled=%v err=%v", handled, err)
			}
			if n != tc.wantRows {
				t.Fatalf("rows=%d, want %d", n, tc.wantRows)
			}
			// Compare exact DataRow bytes against RowStore oracle using unquoted text values.
			refRows := mustQueryAllText(t, sess, tc.refSQL, len(tc.oids))
			var want []byte
			for _, row := range refRows {
				var rs int
				want, rs = pgv3enc.BeginDataRow(want, uint16(len(tc.oids)))
				for j, s := range row {
					if s == "<NULL>" {
						want = pgv3enc.AppendNull(want)
					} else if pgDirectFormatFor(tc.fmts, j) == 0 && (tc.oids[j] == pgDirectOIDTimestamp || tc.oids[j] == pgDirectOIDTimestamptz) {
						want = appendPGDirectTimestampText(want, []byte(s), tc.oids[j] == pgDirectOIDTimestamptz)
					} else {
						want = pgv3enc.AppendBytes(want, []byte(s))
					}
				}
				want = pgv3enc.FinishDataRow(want, rs)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch:\ngot:  %q\nwant: %q", got, want)
			}
			if tc.checkZero && !wave18RaceBuild {
				allocs := testing.AllocsPerRun(25, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
					if werr != nil || !h {
						t.Fatalf("warm call failed: h=%v err=%v", h, werr)
					}
				})
				if allocs != 0 {
					t.Fatalf("warm allocs = %v, want 0", allocs)
				}
			}
		})
	}

	// Verify week unit on pre-1970 timestamps with oid=25 matches expected Monday UTC dates.
	t.Run("date_trunc_week_pre1970_oid25", func(t *testing.T) {
		p, err := sess.Prepare(ctx, `SELECT DATE_TRUNC('week', created_at) AS w, COUNT(*) FROM pre_col GROUP BY 1 ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		got, n, handled, err := p.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDText, pgDirectOIDInt8}, txtFmt, nil, nil)
		if err != nil || !handled || n != 2 {
			t.Fatalf("week oid25: handled=%v n=%d err=%v", handled, n, err)
		}
		rows := decodePGDirectRows(t, got, n, []int32{pgDirectOIDText, pgDirectOIDInt8}, txtFmt)
		if rows[0][0].(string) != "1969-12-22T00:00:00.000000Z" || rows[0][1].(string) != "1" ||
			rows[1][0].(string) != "1969-12-29T00:00:00.000000Z" || rows[1][1].(string) != "2" {
			t.Fatalf("unexpected week rows: %v", rows)
		}
	})

	// Binary format declines cleanly for OID 1700 and OID 25 in appendPGDirectTemporalMicros.
	t.Run("binary_oid_declines", func(t *testing.T) {
		p2, err := sess.Prepare(ctx, `SELECT grp, COUNT(*), SUM(score) FROM ev_col WHERE deleted_at IS NULL GROUP BY grp ORDER BY grp`)
		if err != nil {
			t.Fatal(err)
		}
		defer p2.Close()
		if _, _, h, err := p2.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDNumeric}, binFmt, nil, nil); err != nil || h {
			t.Fatalf("binary OID 1700: want handled=false err=nil, got h=%v err=%v", h, err)
		}
		p7, err := sess.Prepare(ctx, `SELECT DATE_TRUNC('day', created_at) AS d, COUNT(*) FROM ev_col GROUP BY 1 ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p7.Close()
		if _, _, h, err := p7.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDText, pgDirectOIDInt8}, binFmt, nil, nil); err != nil || h {
			t.Fatalf("binary OID 25 DATE_TRUNC: want handled=false err=nil, got h=%v err=%v", h, err)
		}
	})
}
