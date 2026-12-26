package driver_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/pprof"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/sql/driver"
)

const testSeedBaseTS = int64(1700000000000)

type workloadScale struct {
	accounts    int
	entities    int
	memberships int
	events      int
	annotations int
	readMarkers int
	tenants     int
	seed        int64
}

func pickSkewedIdx(rng *rand.Rand, n int, power float64) int {
	if n <= 1 {
		return 0
	}
	u := rng.Float64()
	idx := int(float64(n) * math.Pow(u, power))
	if idx >= n {
		return n - 1
	}
	return idx
}

func tenantForEntity(e, tenants int) int {
	tenant := 1 + (e % tenants)
	if e%3 != 0 {
		tenant = 1
	}
	return tenant
}

func seedWorkloadDB(t testing.TB, s workloadScale, withIndexes bool) *sql.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "composite-prefix.db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ddls := []string{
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
	}
	for _, ddl := range ddls {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("ddl: %v", err)
		}
	}

	rng := rand.New(rand.NewSource(s.seed))
	var b strings.Builder
	const batch = 200

	for base := 0; base < s.accounts; base += batch {
		end := min(base+batch, s.accounts)
		b.Reset()
		b.WriteString("INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % s.tenants)
			if i%3 != 0 || i == 10 || i == 17 {
				tenant = 1
			}
			tag := "person"
			if i == 17 {
				tag = "rareacct01"
			}
			name := fmt.Sprintf("%s-%04d", tag, i)
			fmt.Fprintf(&b, "(%d,'acct-%05d','%s',to_tsvector('simple','%s'))",
				tenant, i, name, tag+" member")
		}
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatalf("seed accounts: %v", err)
		}
	}

	kinds := [4]string{"group", "direct", "topic", "project"}
	tiers := [3]string{"free", "silver", "gold"}
	regions := [3]string{"us", "eu", "apac"}
	words := [4]string{"alpha", "beta", "gamma", "delta"}
	for base := 0; base < s.entities; base += batch {
		end := min(base+batch, s.entities)
		b.Reset()
		b.WriteString("INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := tenantForEntity(i, s.tenants)
			kind := kinds[i%len(kinds)]
			w := words[rng.Intn(len(words))]
			tier := tiers[i%len(tiers)]
			region := regions[(i/3)%len(regions)]
			attrs := fmt.Sprintf(`{"tier":"%s","region":"%s"}`, tier, region)
			deletedSQL := "NULL"
			if i%29 == 0 {
				deletedSQL = fmt.Sprintf("%d", testSeedBaseTS+int64(i)*1000)
			}
			created := testSeedBaseTS + int64(i)*1000
			lastEventSQL := "NULL"
			if i%4 != 0 {
				lastEventSQL = fmt.Sprintf("%d", created+int64(rng.Intn(500000)))
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','%s','%s %d',to_tsvector('simple','%s %s'),'%s'::jsonb,%t,%t,%t,%s,%s,%d)",
				tenant, i, kind, w, i, w, kind, attrs, i%19 == 0, i%23 == 0, i%5 == 0, deletedSQL, lastEventSQL, created)
		}
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatalf("seed entities: %v", err)
		}
	}

	eventKinds := [4]string{"note", "comment", "system", "event"}
	hotEntity := min(20, s.entities-1)
	evRNG := rand.New(rand.NewSource(s.seed + 101))
	const evBatch = 100
	for base := 0; base < s.events; base += evBatch {
		end := min(base+evBatch, s.events)
		b.Reset()
		b.WriteString("INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			var tenant, entIdx, acctIdx int
			parentSQL := "NULL"
			body := fmt.Sprintf("status update #%d verified in queue", i)
			attrs := fmt.Sprintf(`{"priority":"normal","source":"api","seq":%d}`, i)
			pinned := i%37 == 0
			silent := i%29 == 0
			deletedSQL := "NULL"
			replyCount := 0
			switch {
			case i == 0:
				tenant = 1
				entIdx = hotEntity
				acctIdx = min(10, s.accounts-1)
				pinned = true
				body = "deployment root event"
				attrs = `{"priority":"high","category":"alert","source":"api"}`
				replyCount = min(60, s.events-1)
			case i <= 60:
				tenant = 1
				entIdx = hotEntity
				acctIdx = 1 + (i % min(31, max(1, s.accounts-1)))
				parentSQL = "'evt-00000001'"
				if i%7 == 0 {
					pinned = true
				}
				if i%6 == 0 {
					attrs = `{"priority":"high","category":"alert","source":"api"}`
				}
			case i < 260 && i%2 == 0:
				tenant = 1
				entIdx = hotEntity
				acctIdx = pickSkewedIdx(evRNG, min(32, s.accounts), 1.5)
				if i%9 == 0 {
					pinned = true
				}
				if i%10 == 0 {
					attrs = fmt.Sprintf(`{"priority":"high","category":"alert","seq":%d}`, i)
				}
			default:
				entIdx = pickSkewedIdx(evRNG, s.entities, 2.0)
				tenant = tenantForEntity(entIdx, s.tenants)
				acctIdx = pickSkewedIdx(evRNG, s.accounts, 2.2)
				if tenant == 1 && i >= 20 && i%43 == 0 {
					deletedSQL = fmt.Sprintf("%d", testSeedBaseTS+int64(i)*10+5)
				}
				if tenant == 1 && i > 60 && i%17 == 0 {
					parentIdx := 1 + pickSkewedIdx(evRNG, min(i, 500), 1.8)
					parentSQL = fmt.Sprintf("'evt-%08d'", parentIdx)
				}
				if i%13 == 0 {
					replyCount = 1 + (i % 12)
				}
			}
			if i < 20 {
				tenant = 1
				deletedSQL = "NULL"
			}
			created := testSeedBaseTS + int64(i)*10
			updated := created + int64(i%5)
			kind := eventKinds[i%len(eventKinds)]
			fmt.Fprintf(&b, "(%d,'evt-%08d','ent-%06d','acct-%05d',%s,'%s','%s',to_tsvector('simple','%s'),'%s'::jsonb,'[]'::jsonb,'{\"like\":1}'::jsonb,%d,%t,%t,%s,%d,%d)",
				tenant, i+1, entIdx, acctIdx, parentSQL, kind, body, body, attrs, replyCount, pinned, silent, deletedSQL, created, updated)
		}
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatalf("seed events: %v", err)
		}
	}

	type aKey struct{ tenant, evIdx, acct, kind int }
	annKinds := [5]string{"like", "bookmark", "flag", "review", "approve"}
	seenAnn := make(map[aKey]struct{}, s.annotations)
	annRows := make([]aKey, 0, s.annotations)
	addAnn := func(tenant, evIdx, acct, kind int) {
		if len(annRows) >= s.annotations {
			return
		}
		k := aKey{tenant, evIdx, acct, kind}
		if _, dup := seenAnn[k]; dup {
			return
		}
		seenAnn[k] = struct{}{}
		annRows = append(annRows, k)
	}
	for ev := 1; ev <= min(20, s.events) && len(annRows) < s.annotations; ev++ {
		for k := range len(annKinds) {
			addAnn(1, ev, (ev*3+k)%min(32, s.accounts), k)
		}
	}
	annRNG := rand.New(rand.NewSource(s.seed + 202))
	for len(annRows) < s.annotations {
		ev := 1 + pickSkewedIdx(annRNG, s.events, 2.0)
		acct := pickSkewedIdx(annRNG, s.accounts, 2.0)
		kind := annRNG.Intn(len(annKinds))
		tenant := 1
		if s.tenants > 1 && ev > 20 && ev%5 == 0 {
			tenant = 1 + (ev % s.tenants)
		}
		addAnn(tenant, ev, acct, kind)
	}
	for base := 0; base < len(annRows); base += batch {
		end := min(base+batch, len(annRows))
		b.Reset()
		b.WriteString("INSERT INTO annotations (tenant_id, event_id, account_id, kind, score, attrs, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			a := annRows[i]
			fmt.Fprintf(&b, "(%d,'evt-%08d','acct-%05d','%s',%d,'{\"source\":\"ui\"}'::jsonb,%d)",
				a.tenant, a.evIdx, a.acct, annKinds[a.kind], 1+(i%5), testSeedBaseTS+int64(i)*15)
		}
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatalf("seed annotations: %v", err)
		}
	}

	type rKey struct{ tenant, entIdx, acct int }
	seenRM := make(map[rKey]struct{}, s.readMarkers)
	rmRows := make([]rKey, 0, s.readMarkers)
	addRM := func(tenant, entIdx, acct int) {
		if len(rmRows) >= s.readMarkers {
			return
		}
		k := rKey{tenant, entIdx, acct}
		if _, dup := seenRM[k]; dup {
			return
		}
		seenRM[k] = struct{}{}
		rmRows = append(rmRows, k)
	}
	addRM(1, hotEntity, min(10, s.accounts-1))
	rmRNG := rand.New(rand.NewSource(s.seed + 303))
	for len(rmRows) < s.readMarkers {
		entIdx := pickSkewedIdx(rmRNG, s.entities, 1.8)
		acct := pickSkewedIdx(rmRNG, s.accounts, 1.8)
		addRM(tenantForEntity(entIdx, s.tenants), entIdx, acct)
	}
	for base := 0; base < len(rmRows); base += batch {
		end := min(base+batch, len(rmRows))
		b.Reset()
		b.WriteString("INSERT INTO read_markers (tenant_id, entity_id, account_id, last_read_at, unread_count, last_read_event_id, updated_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			r := rmRows[i]
			lastRead := testSeedBaseTS + int64(r.entIdx)*500
			unread := 1 + (i % 15)
			if i%4 == 0 {
				lastRead = testSeedBaseTS + int64(r.entIdx)*1000 + 600000
				unread = 0
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%d,%d,'evt-%08d',%d)",
				r.tenant, r.entIdx, r.acct, lastRead, unread, 1+(i%s.events), lastRead+100)
		}
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatalf("seed read_markers: %v", err)
		}
	}

	if withIndexes {
		indexes := []string{
			`CREATE INDEX idx_events_entity_created ON events (tenant_id, entity_id, created_at, event_id)`,
			`CREATE INDEX idx_events_parent_created ON events (tenant_id, parent_event_id, created_at)`,
			`CREATE INDEX idx_events_account_created ON events (tenant_id, account_id, created_at)`,
			`CREATE INDEX idx_events_attrs ON events USING gin (attrs)`,
			`CREATE INDEX idx_annotations_event_kind ON annotations (tenant_id, event_id, kind)`,
			`CREATE INDEX idx_annotations_account_created ON annotations (tenant_id, account_id, created_at)`,
			`CREATE INDEX idx_read_markers_account_read ON read_markers (tenant_id, account_id, last_read_at)`,
		}
		for _, idxSQL := range indexes {
			if _, err := db.Exec(idxSQL); err != nil {
				t.Fatalf("%s: %v", idxSQL, err)
			}
		}
		for _, tbl := range []string{"accounts", "entities", "events", "annotations", "read_markers"} {
			if _, err := db.Exec("ANALYZE " + tbl); err != nil {
				t.Logf("analyze warn %s: %v", tbl, err)
			}
		}
	}
	return db
}

type targetPattern struct {
	name string
	sql  string
}

var targetPatterns = []targetPattern{
	{
		name: "p6_event_timeline_keyset",
		sql: `SELECT ev.event_id, ev.account_id, ev.kind, ev.created_at
FROM events ev
WHERE ev.tenant_id = 1
  AND ev.entity_id = 'ent-000020'
  AND ev.deleted_at IS NULL
  AND (
    ev.created_at < 1700000450000
    OR (ev.created_at = 1700000450000 AND ev.event_id < 'evt-99999999')
  )
ORDER BY ev.created_at DESC, ev.event_id DESC
LIMIT 50`,
	},
	{
		name: "p8_thread_replies_with_author",
		sql: `SELECT ev.event_id, ev.account_id, a.name, ev.created_at
FROM events ev
JOIN accounts a
  ON a.tenant_id = ev.tenant_id AND a.account_id = ev.account_id
WHERE ev.tenant_id = 1
  AND ev.parent_event_id = 'evt-00000001'
  AND ev.deleted_at IS NULL
ORDER BY ev.created_at ASC, ev.event_id ASC
LIMIT 50`,
	},
	{
		name: "p10_annotation_rollup_top_events",
		sql: `SELECT an.event_id, an.kind, COUNT(*) AS cnt, SUM(an.score) AS total_score
FROM annotations an
WHERE an.tenant_id = 1
  AND an.event_id IN (
    'evt-00000001', 'evt-00000002', 'evt-00000003', 'evt-00000004', 'evt-00000005',
    'evt-00000006', 'evt-00000007', 'evt-00000008', 'evt-00000009', 'evt-00000010',
    'evt-00000011', 'evt-00000012', 'evt-00000013', 'evt-00000014', 'evt-00000015',
    'evt-00000016', 'evt-00000017', 'evt-00000018', 'evt-00000019', 'evt-00000020'
  )
GROUP BY an.event_id, an.kind
ORDER BY total_score DESC, an.event_id ASC, an.kind ASC`,
	},
	{
		name: "p11_pinned_and_jsonb_attrs_filter",
		sql: `SELECT ev.event_id, ev.pinned, ev.created_at
FROM events ev
WHERE ev.tenant_id = 1
  AND ev.entity_id = 'ent-000020'
  AND ev.deleted_at IS NULL
  AND (
    ev.pinned = true
    OR ev.attrs @> '{"priority":"high"}'::jsonb
  )
ORDER BY ev.created_at DESC, ev.event_id DESC
LIMIT 30`,
	},
	{
		name: "p13_account_unread_summary",
		sql: `SELECT COUNT(*) AS unread_entities, COALESCE(SUM(rm.unread_count), 0) AS total_unread
FROM read_markers rm
WHERE rm.tenant_id = 1
  AND rm.account_id = 'acct-00010'
  AND rm.unread_count > 0`,
	},
}

func collectAllRows(t *testing.T, db *sql.DB, q string) [][]string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query %s: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	var out [][]string
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		rec := make([]string, len(cols))
		for i, v := range raw {
			if v == nil {
				rec[i] = "<NULL>"
			} else {
				rec[i] = fmt.Sprintf("%v", v)
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	return out
}

func TestCompositePrefixSeekAndRawAggParity(t *testing.T) {
	s := workloadScale{
		accounts:    400,
		entities:    1000,
		events:      4000,
		annotations: 2500,
		readMarkers: 2500,
		tenants:     2,
		seed:        20261223,
	}
	indexedDB := seedWorkloadDB(t, s, true)
	plainDB := seedWorkloadDB(t, s, false)

	for _, pat := range targetPatterns {
		t.Run(pat.name, func(t *testing.T) {
			got := collectAllRows(t, indexedDB, pat.sql)
			want := collectAllRows(t, plainDB, pat.sql)
			if len(got) != len(want) {
				t.Fatalf("row count mismatch: got %d want %d", len(got), len(want))
			}
			for i := range got {
				if !slices.Equal(got[i], want[i]) {
					t.Fatalf("row %d mismatch:\n got: %v\nwant: %v", i, got[i], want[i])
				}
			}

			var planJSON string
			if err := indexedDB.QueryRow("EXPLAIN ANALYZE " + pat.sql).Scan(&planJSON); err != nil {
				t.Fatalf("explain analyze: %v", err)
			}
			if pat.name != "p8_thread_replies_with_author" {
				var plan struct {
					Analyze struct {
						IndexBounded bool `json:"index_bounded"`
						RowsTotal    int  `json:"rows_total"`
						RowsScanned  int  `json:"rows_scanned"`
					} `json:"analyze"`
				}
				if err := json.Unmarshal([]byte(planJSON), &plan); err != nil {
					t.Fatal(err)
				}
				if a := plan.Analyze; !a.IndexBounded && a.RowsScanned > a.RowsTotal/8 {
					t.Fatalf("read %d of %d rows without an index:\n%s", a.RowsScanned, a.RowsTotal, planJSON)
				}
			}
			t.Logf("%s: exact parity (%d rows), explain=%s", pat.name, len(got), planJSON)
		})
	}
}

func TestKeysetOrRangeBoundEdgeCases(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "keyset-edges.db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for _, ddl := range []string{
		`CREATE TABLE items (
			tenant_id integer NOT NULL,
			bucket_id text NOT NULL,
			ts bigint,
			item_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, item_id)
		)`,
		`CREATE INDEX idx_items_bucket_ts ON items (tenant_id, bucket_id, ts, item_id)`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}

	// Include ties on ts, NULL ts, soft-deleted rows, multiple buckets/tenants.
	inserts := []string{
		`(1, 'b1', 100, 'i-01', NULL)`,
		`(1, 'b1', 200, 'i-02', NULL)`,
		`(1, 'b1', 200, 'i-03', NULL)`,
		`(1, 'b1', 200, 'i-04', 999)`,
		`(1, 'b1', 200, 'i-05', NULL)`,
		`(1, 'b1', 300, 'i-06', NULL)`,
		`(1, 'b1', 300, 'i-07', NULL)`,
		`(1, 'b1', NULL, 'i-08', NULL)`,
		`(1, 'b2', 200, 'i-09', NULL)`,
		`(2, 'b1', 200, 'i-10', NULL)`,
	}
	if _, err := db.Exec(`INSERT INTO items (tenant_id, bucket_id, ts, item_id, deleted_at) VALUES ` + strings.Join(inserts, ",")); err != nil {
		t.Fatal(err)
	}

	plainPath := filepath.Join(t.TempDir(), "keyset-plain.db")
	plainDB, err := sql.Open("vibedb", plainPath)
	if err != nil {
		t.Fatal(err)
	}
	defer plainDB.Close()
	if _, err := plainDB.Exec(`CREATE TABLE items (
		tenant_id integer NOT NULL,
		bucket_id text NOT NULL,
		ts bigint,
		item_id text NOT NULL,
		deleted_at bigint,
		PRIMARY KEY (tenant_id, item_id)
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := plainDB.Exec(`INSERT INTO items (tenant_id, bucket_id, ts, item_id, deleted_at) VALUES ` + strings.Join(inserts, ",")); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "desc_tie_boundary",
			sql: `SELECT item_id, ts FROM items
				WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
				  AND (ts < 200 OR (ts = 200 AND item_id < 'i-05'))
				ORDER BY ts DESC, item_id DESC LIMIT 10`,
		},
		{
			name: "desc_limit_smaller_than_match",
			sql: `SELECT item_id, ts FROM items
				WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
				  AND (ts < 300 OR (ts = 300 AND item_id < 'i-07'))
				ORDER BY ts DESC, item_id DESC LIMIT 2`,
		},
		{
			name: "asc_tie_boundary",
			sql: `SELECT item_id, ts FROM items
				WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
				  AND (ts > 200 OR (ts = 200 AND item_id > 'i-02'))
				ORDER BY ts ASC, item_id ASC LIMIT 10`,
		},
		{
			name: "empty_after_cursor",
			sql: `SELECT item_id, ts FROM items
				WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
				  AND (ts < 100 OR (ts = 100 AND item_id < 'i-01'))
				ORDER BY ts DESC, item_id DESC LIMIT 10`,
		},
		{
			name: "or_with_null_branch_sound_fallback",
			sql: `SELECT item_id, ts FROM items
				WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
				  AND (ts < 200 OR ts IS NULL)
				ORDER BY item_id ASC`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := collectAllRows(t, db, tc.sql)
			want := collectAllRows(t, plainDB, tc.sql)
			if len(got) != len(want) {
				t.Fatalf("row count mismatch: got %v want %v", got, want)
			}
			for i := range got {
				if !slices.Equal(got[i], want[i]) {
					t.Fatalf("row %d mismatch: got %v want %v", i, got[i], want[i])
				}
			}
		})
	}

	db.SetMaxOpenConns(1)
	driver.UseRowExecutor(t, db)
	// Verify mid-table keyset OR range bound strictly prunes candidate rows
	// compared to scanning the entire (tenant_id, bucket_id) prefix.
	var tightPlan, widePlan string
	if err := db.QueryRow(`EXPLAIN ANALYZE SELECT item_id, ts FROM items
		WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
		  AND (ts < 100 OR (ts = 100 AND item_id < 'i-99'))
		ORDER BY ts DESC, item_id DESC LIMIT 10`).Scan(&tightPlan); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`EXPLAIN ANALYZE SELECT item_id, ts FROM items
		WHERE tenant_id = 1 AND bucket_id = 'b1' AND deleted_at IS NULL
		  AND (ts < 999 OR (ts = 999 AND item_id < 'i-99'))
		ORDER BY ts DESC, item_id DESC LIMIT 10`).Scan(&widePlan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(tightPlan, `"rows_scanned":1`) && !strings.Contains(tightPlan, `"rows_scanned":2`) {
		t.Fatalf("expected keyset OR range bound to prune bucket b1 rows, got:\n%s", tightPlan)
	}
	t.Logf("tight=%s", tightPlan)
	t.Logf("wide=%s", widePlan)
}

func BenchmarkTargetPatterns(b *testing.B) {
	s := workloadScale{
		accounts:    1200,
		entities:    4000,
		events:      20000,
		annotations: 10000,
		readMarkers: 10000,
		tenants:     2,
		seed:        20261223,
	}
	db := seedWorkloadDB(b, s, true)
	for _, pat := range targetPatterns {
		b.Run(pat.name+"/simple", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(pat.sql)
				if err != nil {
					b.Fatal(err)
				}
				for rows.Next() {
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(pat.name+"/prepared", func(b *testing.B) {
			stmt, err := db.Prepare(pat.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			b.ReportAllocs()
			b.ResetTimer()
			var prof *os.File
			if path := os.Getenv("RW1_CPUPROF_DIR"); path != "" {
				f, err := os.Create(filepath.Join(path, pat.name+".prof"))
				if err == nil {
					prof = f
					_ = pprof.StartCPUProfile(f)
				}
			}
			for i := 0; i < b.N; i++ {
				rows, err := stmt.Query()
				if err != nil {
					b.Fatal(err)
				}
				for rows.Next() {
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
			if prof != nil {
				pprof.StopCPUProfile()
				_ = prof.Close()
			}
		})
	}
}

func TestProfileTargetPatternLatencies(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping latency report in short mode")
	}
	s := workloadScale{
		accounts:    1200,
		entities:    4000,
		events:      20000,
		annotations: 10000,
		readMarkers: 10000,
		tenants:     2,
		seed:        20261223,
	}
	db := seedWorkloadDB(t, s, true)
	for _, pat := range targetPatterns {
		t.Run(pat.name, func(t *testing.T) {
			stmt, err := db.Prepare(pat.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			for range 3 {
				rows, err := stmt.Query()
				if err != nil {
					t.Fatal(err)
				}
				for rows.Next() {
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			const iters = 25
			durs := make([]time.Duration, iters)
			for i := range iters {
				t0 := time.Now()
				rows, err := stmt.Query()
				if err != nil {
					t.Fatal(err)
				}
				for rows.Next() {
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				durs[i] = time.Since(t0)
			}
			slices.Sort(durs)
			t.Logf("prepared p50=%v p95=%v min=%v", durs[iters/2], durs[iters*95/100], durs[0])
		})
	}
}

func TestFlatInsertWithExprsEdgeCases(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "flat-exprs-edges.db")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE docs (
		tenant_id integer NOT NULL,
		doc_id text NOT NULL,
		title text NOT NULL,
		title_tsv tsvector NOT NULL,
		attrs jsonb,
		note text,
		flag boolean NOT NULL DEFAULT false,
		score bigint,
		PRIMARY KEY (tenant_id, doc_id)
	)`); err != nil {
		t.Fatal(err)
	}

	// Reordered columns, literal + whitespace-padded JSONB casts, JSON 'null'
	// vs TEXT 'null', DEFAULT omission, booleans, negative/large ints, escapes.
	if _, err := db.Exec(`INSERT INTO docs (doc_id, tenant_id, title, title_tsv, attrs, note, flag, score) VALUES
		('d-1', 1, 'hello "world"', to_tsvector('simple', 'hello world'), '  {"a":1,"b":"x"}  '::jsonb, 'null', true, -42),
		('d-2', 1, 'café résumé', to_tsvector('simple', 'cafe resume'), 'null'::jsonb, 'plain', false, 0),
		('d-3', 2, 'zero', to_tsvector('simple', 'zero'), '{"k":true}'::jsonb, NULL, DEFAULT, 9007199254740993),
		('d-4', 1, 'tab\there', to_tsvector('english', 'running fast'), '[]'::jsonb, 'ok', true, NULL)`); err != nil {
		t.Fatalf("multi-row insert with exprs: %v", err)
	}

	// Parameterized INSERT with to_tsvector and jsonb cast.
	if _, err := db.Exec(
		`INSERT INTO docs (tenant_id, doc_id, title, title_tsv, attrs, note, flag, score) VALUES ($1, $2, $3, to_tsvector('simple', $4), $5::jsonb, $6, $7, $8)`,
		1, "d-5", "param title", "param body", `{"p":2}`, "n", true, int64(12345),
	); err != nil {
		t.Fatalf("param insert with exprs: %v", err)
	}

	rows, err := db.Query(`SELECT doc_id, tenant_id, title, note, flag, score FROM docs ORDER BY tenant_id ASC, doc_id ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got [][]string
	for rows.Next() {
		var docID, title string
		var tenantID int64
		var note sql.NullString
		var flag bool
		var score sql.NullInt64
		if err := rows.Scan(&docID, &tenantID, &title, &note, &flag, &score); err != nil {
			t.Fatal(err)
		}
		noteS := "<NULL>"
		if note.Valid {
			noteS = note.String
		}
		scoreS := "<NULL>"
		if score.Valid {
			scoreS = fmt.Sprintf("%d", score.Int64)
		}
		got = append(got, []string{docID, fmt.Sprintf("%d", tenantID), title, noteS, fmt.Sprintf("%t", flag), scoreS})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"d-1", "1", `hello "world"`, "null", "true", "-42"},
		{"d-2", "1", "café résumé", "plain", "false", "0"},
		{"d-4", "1", `tab\there`, "ok", "true", "<NULL>"},
		{"d-5", "1", "param title", "n", "true", "12345"},
		{"d-3", "2", "zero", "<NULL>", "false", "9007199254740993"},
	}
	if len(got) != len(want) {
		t.Fatalf("row count mismatch: got %v want %v", got, want)
	}
	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			t.Fatalf("row %d mismatch:\n got: %v\nwant: %v", i, got[i], want[i])
		}
	}

	// Verify UTF-8 / non-ASCII string keys in composite ordered index Top-K.
	if _, err := db.Exec(`CREATE TABLE utf8_items (
		tenant_id integer NOT NULL,
		bucket_id text NOT NULL,
		ts bigint NOT NULL,
		item_id text NOT NULL,
		PRIMARY KEY (tenant_id, item_id)
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_utf8_bucket_ts ON utf8_items (tenant_id, bucket_id, ts, item_id)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO utf8_items (tenant_id, bucket_id, ts, item_id) VALUES
		(1, 'café', 100, 'u-1'),
		(1, 'café', 200, 'u-2'),
		(1, 'café', 300, 'u-3'),
		(1, 'other', 400, 'u-4')`); err != nil {
		t.Fatal(err)
	}
	uRows, err := db.Query(`SELECT item_id, ts FROM utf8_items WHERE tenant_id = 1 AND bucket_id = 'café' ORDER BY ts DESC, item_id DESC LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	defer uRows.Close()
	var utf8Got [][]string
	for uRows.Next() {
		var itemID string
		var ts int64
		if err := uRows.Scan(&itemID, &ts); err != nil {
			t.Fatal(err)
		}
		utf8Got = append(utf8Got, []string{itemID, fmt.Sprintf("%d", ts)})
	}
	if err := uRows.Err(); err != nil {
		t.Fatal(err)
	}
	utf8Want := [][]string{{"u-3", "300"}, {"u-2", "200"}}
	if len(utf8Got) != len(utf8Want) {
		t.Fatalf("utf8 row count mismatch: got %v want %v", utf8Got, utf8Want)
	}
	for i := range utf8Want {
		if !slices.Equal(utf8Got[i], utf8Want[i]) {
			t.Fatalf("utf8 row %d mismatch: got %v want %v", i, utf8Got[i], utf8Want[i])
		}
	}
}

func TestFusedMaskSingleRowAggParity(t *testing.T) {
	s := workloadScale{
		accounts:    400,
		entities:    1000,
		events:      4000,
		annotations: 2500,
		readMarkers: 2500,
		tenants:     2,
		seed:        20261223,
	}
	indexedDB := seedWorkloadDB(t, s, true)
	plainDB := seedWorkloadDB(t, s, false)

	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "count_and_coalesce_sum_hit",
			sql: `SELECT COUNT(*), COALESCE(SUM(unread_count), 0)
				FROM read_markers
				WHERE tenant_id = 1 AND account_id = 'acct-00010' AND unread_count > 0`,
		},
		{
			name: "count_and_sum_empty",
			sql: `SELECT COUNT(*), COALESCE(SUM(unread_count), 0)
				FROM read_markers
				WHERE tenant_id = 1 AND account_id = 'acct-00010' AND unread_count > 999999`,
		},
		{
			name: "count_and_sum_raw_null_on_empty",
			sql: `SELECT COUNT(*), SUM(unread_count)
				FROM read_markers
				WHERE tenant_id = 1 AND account_id = 'acct-00010' AND unread_count > 999999`,
		},
		{
			name: "count_non_null_col_with_is_not_null",
			sql: `SELECT COUNT(last_read_event_id), SUM(unread_count)
				FROM read_markers
				WHERE tenant_id = 1 AND account_id = 'acct-00010' AND last_read_event_id IS NOT NULL AND unread_count >= 1`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := collectAllRows(t, indexedDB, tc.sql)
			want := collectAllRows(t, plainDB, tc.sql)
			if len(got) != len(want) {
				t.Fatalf("row count mismatch: got %v want %v", got, want)
			}
			for i := range want {
				if !slices.Equal(got[i], want[i]) {
					t.Fatalf("row %d mismatch: got %v want %v", i, got[i], want[i])
				}
			}
		})
	}
}
