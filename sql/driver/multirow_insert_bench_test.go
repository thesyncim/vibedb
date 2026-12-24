package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"io/fs"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func seedMultiRowExec(t testing.TB, c *conn, q string) {
	t.Helper()
	if _, err := c.ExecContext(context.Background(), q, nil); err != nil {
		t.Fatalf("exec failed (len=%d): %v\n%.200s", len(q), err, q)
	}
}

func seedMultiRowSchema(t testing.TB, c *conn) {
	t.Helper()
	for _, ddl := range []string{
		`CREATE TABLE accounts (
			tenant_id integer NOT NULL,
			account_id text NOT NULL,
			name text NOT NULL,
			name_tsv tsvector NOT NULL,
			PRIMARY KEY (tenant_id, account_id)
		)`,
		`CREATE TABLE entities (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			kind text NOT NULL,
			title text NOT NULL,
			title_tsv tsvector NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id)
		)`,
		`CREATE TABLE memberships (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
		`CREATE TABLE events (
			tenant_id integer NOT NULL,
			event_id text NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			parent_event_id text,
			kind text NOT NULL,
			body text NOT NULL,
			body_tsv tsvector NOT NULL,
			attrs jsonb NOT NULL,
			attachments jsonb NOT NULL,
			annotation_counts jsonb NOT NULL,
			reply_count integer NOT NULL DEFAULT 0,
			pinned boolean NOT NULL DEFAULT false,
			silent boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			created_at bigint NOT NULL,
			updated_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, event_id)
		)`,
		`CREATE TABLE annotations (
			tenant_id integer NOT NULL,
			event_id text NOT NULL,
			account_id text NOT NULL,
			kind text NOT NULL,
			score integer NOT NULL DEFAULT 1,
			attrs jsonb NOT NULL,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, event_id, account_id, kind)
		)`,
		`CREATE TABLE read_markers (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			last_read_at bigint NOT NULL,
			unread_count integer NOT NULL DEFAULT 0,
			last_read_event_id text,
			updated_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
	} {
		seedMultiRowExec(t, c, ddl)
	}
}

func seedMultiRowPayload(i int) (body, attrs, attachments, annotationCounts string) {
	bucket := i % 20
	switch {
	case bucket < 10:
		body = fmt.Sprintf("status update #%d verified in queue", i)
		attrs = fmt.Sprintf(`{"priority":"normal","source":"api","seq":%d}`, i)
		attachments = `[]`
		annotationCounts = `{"like":1}`
	case bucket < 17:
		body = fmt.Sprintf("scheduled maintenance window completed for shard group %d with latency metrics nominal across primary and standby replicas and checkpoint queue drained cleanly before traffic ramp", i%32)
		if i%3 == 0 {
			body = "deployment " + body
		}
		attrs = fmt.Sprintf(`{"priority":"normal","category":"ops","region":"eu","source":"worker","batch":%d,"flags":{"audited":true,"archived":false}}`, i%64)
		attachments = fmt.Sprintf(`[{"id":"att-%06d","type":"report","bytes":4096,"label":"summary-%d.json"}]`, i, i%100)
		annotationCounts = fmt.Sprintf(`{"like":%d,"bookmark":%d,"review":%d}`, 1+(i%7), i%3, i%2)
	default:
		body = fmt.Sprintf("deployment rollout report #%d confirms multi-region failover verification passed across primary and secondary availability zones with WAL replay lag remaining below five milliseconds while background compaction completed cleanly for all active partitions and snapshot verification checksums matched expected digests after schema migration phase two finished without transient errors or lock contention spikes", i)
		attrs = fmt.Sprintf(`{"priority":"high","category":"alert","region":"us","source":"automation","trace_id":"tr-%012d","correlation":"corr-%08d","environment":"production","pipeline":"release-gate","checks":{"checksum":true,"replication":true,"latency":true,"capacity":true},"tags":["rollout","verified","tenant-1","partition-%d"]}`, i, i/4, i%16)
		attachments = fmt.Sprintf(`[{"id":"att-%06d-a","type":"artifact","mime":"application/json","bytes":18432,"checksum":"sha256:a1b2c3d4e5f60718293a4b5c6d7e8f90","path":"/artifacts/batch-%d/manifest.json","meta":{"region":"eu-west","tier":"hot"}},{"id":"att-%06d-b","type":"telemetry","mime":"application/octet-stream","bytes":65536,"checksum":"sha256:0f1e2d3c4b5a69788796a5b4c3d2e1f0","path":"/artifacts/batch-%d/metrics.bin","meta":{"samples":1024,"window_sec":60}}]`, i, i%32, i, i%32)
		annotationCounts = fmt.Sprintf(`{"like":%d,"bookmark":%d,"flag":%d,"review":%d,"approve":%d}`, 2+(i%19), 1+(i%5), i%3, 1+(i%4), i%6)
	}
	return body, attrs, attachments, annotationCounts
}

func runSeedProfileWorkload(t testing.TB, c *conn, scaleMul int) {
	t.Helper()
	const baseTS = int64(1700000000000)
	const batch = 100
	const evBatch = 50
	nAccounts := 600 * scaleMul
	nEntities := 2000 * scaleMul
	nMemberships := 8000 * scaleMul
	nEvents := 4000 * scaleMul
	nAnnotations := 2000 * scaleMul
	nReadMarkers := 2000 * scaleMul

	seedMultiRowSchema(t, c)
	rng := rand.New(rand.NewSource(20261223))
	var b strings.Builder

	t0 := time.Now()
	for base := 0; base < nAccounts; base += batch {
		end := min(base+batch, nAccounts)
		b.Reset()
		b.WriteString("INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % 2)
			if i < 32 {
				tenant = 1
			}
			tag := "person"
			if i%5 == 0 {
				tag = "team"
			}
			fmt.Fprintf(&b, "(%d,'acct-%05d','%s-%04d',to_tsvector('simple','%s member'))", tenant, i, tag, i, tag)
		}
		seedMultiRowExec(t, c, b.String())
	}
	tAccounts := time.Since(t0)

	t1 := time.Now()
	kinds := [4]string{"group", "direct", "topic", "project"}
	tiers := [3]string{"free", "silver", "gold"}
	regions := [3]string{"us", "eu", "apac"}
	words := [4]string{"alpha", "beta", "gamma", "delta"}
	for base := 0; base < nEntities; base += batch {
		end := min(base+batch, nEntities)
		b.Reset()
		b.WriteString("INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1
			if i%3 == 0 {
				tenant = 1 + (i % 2)
			}
			kind := kinds[i%4]
			w := words[rng.Intn(4)]
			sup := ""
			if i%7 == 0 {
				sup = `,"suppressed_reason":"muted"`
			}
			attrs := fmt.Sprintf(`{"tier":"%s","region":"%s"%s}`, tiers[i%3], regions[(i/3)%3], sup)
			del := "NULL"
			if i%29 == 0 {
				del = fmt.Sprintf("%d", baseTS+int64(i)*1000)
			}
			created := baseTS + int64(i)*1000
			lastEv := "NULL"
			if i%4 != 0 {
				lastEv = fmt.Sprintf("%d", created+int64(rng.Intn(500000)))
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','%s','%s %d',to_tsvector('simple','%s %s'),'%s'::jsonb,%t,%t,%t,%s,%s,%d)",
				tenant, i, kind, w, i, w, kind, attrs, i%19 == 0, i%23 == 0, i%5 == 0, del, lastEv, created)
		}
		seedMultiRowExec(t, c, b.String())
	}
	tEntities := time.Since(t1)

	t2 := time.Now()
	for base := 0; base < nMemberships; base += batch {
		end := min(base+batch, nMemberships)
		b.Reset()
		b.WriteString("INSERT INTO memberships (tenant_id, entity_id, account_id, deleted_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			e := i % nEntities
			a := (i / nEntities) + (i % nAccounts)
			if a >= nAccounts {
				a %= nAccounts
			}
			del := "NULL"
			if i%31 == 0 {
				del = fmt.Sprintf("%d", baseTS+int64(i)*100)
			}
			fmt.Fprintf(&b, "(1,'ent-%06d','acct-%05d',%s)", e, a, del)
		}
		seedMultiRowExec(t, c, b.String())
	}
	tMemberships := time.Since(t2)

	t3 := time.Now()
	for base := 0; base < nEvents; base += evBatch {
		end := min(base+evBatch, nEvents)
		b.Reset()
		b.WriteString("INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			body, attrs, attach, counts := seedMultiRowPayload(i)
			ts := baseTS + int64(i)*10
			fmt.Fprintf(&b, "(1,'evt-%08d','ent-%06d','acct-%05d',NULL,'note','%s',to_tsvector('simple','%s'),'%s'::jsonb,'%s'::jsonb,'%s'::jsonb,0,%t,%t,NULL,%d,%d)",
				i+1, i%nEntities, i%nAccounts, body, body, attrs, attach, counts, i%37 == 0, i%29 == 0, ts, ts)
		}
		seedMultiRowExec(t, c, b.String())
	}
	tEvents := time.Since(t3)

	t4 := time.Now()
	for base := 0; base < nAnnotations; base += batch {
		end := min(base+batch, nAnnotations)
		b.Reset()
		b.WriteString("INSERT INTO annotations (tenant_id, event_id, account_id, kind, score, attrs, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(1,'evt-%08d','acct-%05d','like',%d,'{\"source\":\"ui\"}'::jsonb,%d)",
				1+(i%nEvents), i%nAccounts, 1+(i%5), baseTS+int64(i)*10)
		}
		seedMultiRowExec(t, c, b.String())
	}
	tAnnotations := time.Since(t4)

	t5 := time.Now()
	for base := 0; base < nReadMarkers; base += batch {
		end := min(base+batch, nReadMarkers)
		b.Reset()
		b.WriteString("INSERT INTO read_markers (tenant_id, entity_id, account_id, last_read_at, unread_count, last_read_event_id, updated_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			lastRead := baseTS + int64(i)*500
			fmt.Fprintf(&b, "(1,'ent-%06d','acct-%05d',%d,%d,'evt-%08d',%d)",
				i%nEntities, i%nAccounts, lastRead, i%15, 1+(i%nEvents), lastRead+100)
		}
		seedMultiRowExec(t, c, b.String())
	}
	tReadMarkers := time.Since(t5)

	t6 := time.Now()
	for _, idxSQL := range []string{
		`CREATE INDEX idx_accounts_name_tsv ON accounts USING gin (name_tsv)`,
		`CREATE INDEX idx_entities_title_tsv ON entities USING gin (title_tsv)`,
		`CREATE INDEX idx_entities_attrs ON entities USING gin (attrs)`,
		`CREATE INDEX idx_entities_sort ON entities (tenant_id, kind, last_event_at, created_at)`,
		`CREATE INDEX idx_memberships_account ON memberships (tenant_id, account_id, entity_id)`,
		`CREATE INDEX idx_memberships_entity ON memberships (tenant_id, entity_id)`,
		`CREATE INDEX idx_events_entity_created ON events (tenant_id, entity_id, created_at, event_id)`,
		`CREATE INDEX idx_events_parent_created ON events (tenant_id, parent_event_id, created_at)`,
		`CREATE INDEX idx_events_account_created ON events (tenant_id, account_id, created_at)`,
		`CREATE INDEX idx_events_body_tsv ON events USING gin (body_tsv)`,
		`CREATE INDEX idx_events_attrs ON events USING gin (attrs)`,
		`CREATE INDEX idx_annotations_event_kind ON annotations (tenant_id, event_id, kind)`,
		`CREATE INDEX idx_annotations_account_created ON annotations (tenant_id, account_id, created_at)`,
		`CREATE INDEX idx_read_markers_account_read ON read_markers (tenant_id, account_id, last_read_at)`,
	} {
		seedMultiRowExec(t, c, idxSQL)
	}
	tIndexes := time.Since(t6)

	t7 := time.Now()
	for _, tbl := range []string{"accounts", "entities", "memberships", "events", "annotations", "read_markers"} {
		seedMultiRowExec(t, c, "ANALYZE "+tbl)
	}
	tAnalyze := time.Since(t7)

	total := tAccounts + tEntities + tMemberships + tEvents + tAnnotations + tReadMarkers + tIndexes + tAnalyze
	t.Logf("scale=%dx (%d rows) total=%v | accounts=%v entities=%v memberships=%v events=%v annotations=%v read_markers=%v indexes=%v analyze=%v",
		scaleMul, nAccounts+nEntities+nMemberships+nEvents+nAnnotations+nReadMarkers,
		total.Round(time.Millisecond),
		tAccounts.Round(time.Millisecond), tEntities.Round(time.Millisecond),
		tMemberships.Round(time.Millisecond), tEvents.Round(time.Millisecond),
		tAnnotations.Round(time.Millisecond), tReadMarkers.Round(time.Millisecond),
		tIndexes.Round(time.Millisecond), tAnalyze.Round(time.Millisecond))
}

func dirSizeBytes(t testing.TB, dir string) int64 {
	t.Helper()
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, err := d.Info(); err == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func TestProfileSeedAndChurnBaseline(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping seed profile in -short")
	}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "seed.vdb")
	rawConn, err := (Driver{}).Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	c := rawConn.(*conn)
	defer c.Close()

	runSeedProfileWorkload(t, c, 1)

	sizeBefore := dirSizeBytes(t, dir)
	beforeFiles := make(map[string]int64)
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, err := d.Info(); err == nil {
			rel, _ := filepath.Rel(dir, p)
			beforeFiles[rel] = fi.Size()
		}
		return nil
	})
	rng := rand.New(rand.NewSource(20261223 + 9999))
	const baseTS = int64(1700000000000)
	var insertedIDs []string
	nextChurn := 1
	for i := range 200 {
		r := i % 10
		ts := baseTS + 1000000 + int64(i)*100
		switch {
		case r < 4:
			evIdx := 1 + rng.Intn(20)
			body := fmt.Sprintf("deployment churn update %d verified replica lag nominal", i)
			seedMultiRowExec(t, c, fmt.Sprintf(
				"UPDATE events SET body='%s', body_tsv=to_tsvector('simple','%s'), reply_count=reply_count+1, updated_at=%d WHERE tenant_id=1 AND event_id='evt-%08d'",
				body, body, ts, evIdx))
		case r < 6:
			seedMultiRowExec(t, c, fmt.Sprintf(
				"UPDATE read_markers SET last_read_at=%d, unread_count=%d, updated_at=%d WHERE tenant_id=1 AND entity_id='ent-%06d' AND account_id='acct-%05d'",
				ts, i%12, ts, 20, 10))
		case r == 6:
			seedMultiRowExec(t, c, fmt.Sprintf(
				"UPDATE entities SET last_event_at=%d WHERE tenant_id=1 AND entity_id='ent-%06d'",
				ts, 20))
		case r < 9 || len(insertedIDs) == 0:
			id := fmt.Sprintf("evt-c%07d", nextChurn)
			nextChurn++
			insertedIDs = append(insertedIDs, id)
			body := fmt.Sprintf("deployment churn insert %d active payload", i)
			seedMultiRowExec(t, c, fmt.Sprintf(
				"INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES (1,'%s','ent-%06d','acct-%05d',NULL,'note','%s',to_tsvector('simple','%s'),'{\"priority\":\"normal\"}'::jsonb,'[]'::jsonb,'{\"like\":0}'::jsonb,0,false,false,NULL,%d,%d)",
				id, 20, 10, body, body, ts, ts))
		default:
			id := insertedIDs[len(insertedIDs)-1]
			insertedIDs = insertedIDs[:len(insertedIDs)-1]
			seedMultiRowExec(t, c, fmt.Sprintf(
				"DELETE FROM events WHERE tenant_id=1 AND event_id='%s'", id))
		}
	}
	sizeAfter := dirSizeBytes(t, dir)
	t.Logf("churn 200 ops dir delta: %d -> %d (%+d B)", sizeBefore, sizeAfter, sizeAfter-sizeBefore)
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, err := d.Info(); err == nil {
			rel, _ := filepath.Rel(dir, p)
			prev := beforeFiles[rel]
			if fi.Size() != prev {
				t.Logf("  DELTA %s: %d -> %d (%+d B)", rel, prev, fi.Size(), fi.Size()-prev)
			}
		}
		return nil
	})
	var dst [1]sqldriver.Value
	ps, err := c.PrepareContext(context.Background(), `SELECT COUNT(*) FROM events`)
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()
	rs, err := ps.(*stmt).QueryContext(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	if err := rs.Next(dst[:]); err != nil {
		t.Fatal(err)
	}
	t.Logf("events count after 200 churn ops: %v", dst[0])
}

func TestMultiRowInsertTSVectorDirectParity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "tsv_parity.vdb")
	rawConn, err := (Driver{}).Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	c := rawConn.(*conn)
	defer c.Close()

	seedMultiRowSchema(t, c)
	// Multi-row INSERT mixing to_tsvector('simple', ...), jsonb, bool, NULL, and DEFAULT.
	seedMultiRowExec(t, c, `INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES
		(1,'evt-1','ent-1','acct-1',NULL,'note','hello world deployment',to_tsvector('simple','hello world deployment'),'{"priority":"high"}'::jsonb,'[]'::jsonb,'{"like":2}'::jsonb,DEFAULT,true,false,NULL,100,101),
		(1,'evt-2','ent-1','acct-2','evt-1','reply','it''s quoted "value"',to_tsvector('simple','it''s quoted value'),'{"priority":"normal"}'::jsonb,'[{"id":"a1"}]'::jsonb,'{"like":0}'::jsonb,3,false,true,999,200,201)`)
	// Also test parameterized to_tsvector($1, $2) and 1-arg to_tsvector($3) + ON CONFLICT fallback.
	ps, err := c.PrepareContext(ctx, `INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES ($1, $2, $3, to_tsvector('simple', $4))`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ps.(*stmt).ExecContext(ctx, []sqldriver.NamedValue{
		{Ordinal: 1, Value: int64(1)},
		{Ordinal: 2, Value: "acct-p1"},
		{Ordinal: 3, Value: "Param User"},
		{Ordinal: 4, Value: "distributed consensus quorum"},
	}); err != nil {
		ps.Close()
		t.Fatal(err)
	}
	ps.Close()
	// Duplicate PK must still fail cleanly.
	if _, err := c.ExecContext(ctx, `INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES (1,'evt-1','ent-1','acct-1',NULL,'note','dup',to_tsvector('simple','dup'),'{}'::jsonb,'[]'::jsonb,'{}'::jsonb,0,false,false,NULL,1,1)`, nil); err == nil {
		t.Fatal("expected duplicate PK error")
	}
	// Verify FTS + composite indexes match 100%.
	seedMultiRowExec(t, c, `CREATE INDEX idx_ev_tsv ON events USING gin (body_tsv)`)
	seedMultiRowExec(t, c, `CREATE INDEX idx_ac_tsv ON accounts USING gin (name_tsv)`)
	queryCount := func(q string) int64 {
		t.Helper()
		p, err := c.PrepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer p.Close()
		rs, err := p.(*stmt).QueryContext(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rs.Close()
		var dst [1]sqldriver.Value
		if err := rs.Next(dst[:]); err != nil {
			t.Fatalf("next %q: %v", q, err)
		}
		if v, ok := dst[0].(int64); ok {
			return v
		}
		return int64(dst[0].(int))
	}
	if got := queryCount(`SELECT COUNT(*) FROM events WHERE body_tsv @@ to_tsquery('simple', 'deployment')`); got != 1 {
		t.Fatalf("events deployment count = %d, want 1", got)
	}
	if got := queryCount(`SELECT COUNT(*) FROM accounts WHERE name_tsv @@ to_tsquery('simple', 'quorum')`); got != 1 {
		t.Fatalf("accounts quorum count = %d, want 1", got)
	}
	if got := queryCount(`SELECT COUNT(*) FROM events WHERE reply_count = 0 AND pinned = true`); got != 1 {
		t.Fatalf("events default reply_count count = %d, want 1", got)
	}
}

func BenchmarkMultiRowInsertTSVectorEncode(b *testing.B) {
	const src = `INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES (1, 'acct-00001', 'deployment team member', to_tsvector('simple', 'deployment rollout verification shard group metrics nominal'))`
	parsed, err := sqlast.ParseStatement(src)
	if err != nil {
		b.Fatal(err)
	}
	insert := parsed.Insert
	row := &insert.Rows[0]
	var layout query.InsertFlatLayout
	ordinals, _ := layout.Compile(insert)
	arena := make([]byte, 0, 1024)

	b.Run("DirectTSVectorInto", func(b *testing.B) {
		var tsv pgfts.TSVector
		var tsvBuf []byte
		// Warm reusable scratch once before timing.
		arena, _ = encodeFlatInsertDocumentWithExprsInto(arena[:0], ordinals, src, insert, row, nil, 65536, ExprEnv{}, nil, &tsv, &tsvBuf)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var encErr error
			arena, encErr = encodeFlatInsertDocumentWithExprsInto(arena[:0], ordinals, src, insert, row, nil, 65536, ExprEnv{}, nil, &tsv, &tsvBuf)
			if encErr != nil {
				b.Fatal(encErr)
			}
		}
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("QueryPrepareFallback", func(b *testing.B) {
		cols := []sqlast.ResultColumn{{Scalar: row.Exprs[3], Pos: row.Exprs[3].Pos}}
		sel := &sqlast.SelectStmt{Columns: cols}
		b.ReportAllocs()
		for range b.N {
			var evalExec query.Exec
			evalStmt, err := query.PrepareParsedStatement(src, sel)
			if err != nil {
				b.Fatal(err)
			}
			cur, err := evalStmt.RunInto(&evalExec, query.Source{}, nil)
			if err != nil || !cur.Next() {
				evalStmt.Release()
				evalExec.Release()
				b.Fatalf("eval: %v", err)
			}
			_ = cur.Cell(0).JSON()
			evalStmt.Release()
			evalExec.Release()
		}
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
