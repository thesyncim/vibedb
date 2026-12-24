package complexpgcompare

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"time"
)

// Scale controls the deterministic multi-tenant dataset size.
type Scale struct {
	Accounts    int
	Entities    int
	Memberships int
	Events      int
	Annotations int
	ReadMarkers int
	Tenants     int
	Seed        int64
}

// DefaultScale provides a realistic multi-tenant graph that seeds quickly
// while exercising B-tree, GIN tsvector/jsonb, semi-join, CTE, LATERAL,
// timeline keyset, thread join, unread marker, and rollup aggregation plans.
func DefaultScale() Scale {
	return Scale{
		Accounts:    600,
		Entities:    2000,
		Memberships: 8000,
		Events:      4000,
		Annotations: 2000,
		ReadMarkers: 2000,
		Tenants:     2,
		Seed:        20261223,
	}
}

// QueryPattern describes one complex multi-tenant read pattern evaluated
// identically on PostgreSQL and VibeDB.
type QueryPattern struct {
	Name string
	SQL  string
}

// Patterns returns the 14 complex multi-tenant query patterns (the original 6
// cross-table shapes p1-p5 plus 8 real-world workload shapes p6-p13).
func Patterns() []QueryPattern {
	return []QueryPattern{
		{
			Name: "p1_cross_table_or_rare",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND (
    e.title_tsv @@ to_tsquery('simple', 'rareterm01')
    OR EXISTS (
      SELECT 1
      FROM memberships m
      JOIN accounts a
        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.deleted_at IS NULL
        AND a.name_tsv @@ to_tsquery('simple', 'rareacct01')
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p1_cross_table_or_common",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND (
    e.title_tsv @@ to_tsquery('simple', 'alpha')
    OR EXISTS (
      SELECT 1
      FROM memberships m
      JOIN accounts a
        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.deleted_at IS NULL
        AND a.name_tsv @@ to_tsquery('simple', 'person')
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p2_semi_join_attrs",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND e.disabled IS NOT true
  AND e.hidden IS NOT true
  AND e.attrs @> '{"tier":"gold"}'::jsonb
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00010'
      AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p3_materialized_cte_lateral",
			SQL: `WITH filtered AS MATERIALIZED (
  SELECT
    e.tenant_id,
    e.entity_id,
    e.kind,
    ROW_NUMBER() OVER (
      ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
    ) AS _row_order
  FROM entities e
  WHERE e.tenant_id = 1
    AND e.deleted_at IS NULL
    AND EXISTS (
      SELECT 1
      FROM memberships m
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.account_id = 'acct-00010'
        AND m.deleted_at IS NULL
    )
  ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
  LIMIT 30
)
SELECT f.entity_id, a.account_id
FROM filtered f
JOIN LATERAL (
  SELECT m.account_id
  FROM memberships m
  WHERE m.tenant_id = f.tenant_id
    AND m.entity_id = f.entity_id
    AND m.deleted_at IS NULL
  ORDER BY m.account_id ASC
  LIMIT 1
) a ON true
ORDER BY f._row_order`,
		},
		{
			Name: "p4_multi_member_intersection",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND NOT (e.attrs ? 'suppressed_reason')
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00001'
      AND m.deleted_at IS NULL
  )
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00002'
      AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p5_disjunctive_public_jsonb",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND e.attrs @> '{"region":"eu"}'::jsonb
  AND (
    e.is_public = true
    OR EXISTS (
      SELECT 1
      FROM memberships m
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.account_id = 'acct-00010'
        AND m.deleted_at IS NULL
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30 OFFSET 30`,
		},
		{
			Name: "p6_event_timeline_keyset",
			SQL: `SELECT ev.event_id, ev.account_id, ev.kind, ev.created_at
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
			Name: "p7_event_fts_in_member_entities",
			SQL: `SELECT ev.event_id, ev.entity_id, ev.created_at
FROM events ev
WHERE ev.tenant_id = 1
  AND ev.deleted_at IS NULL
  AND ev.body_tsv @@ to_tsquery('simple', 'deployment')
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = ev.tenant_id
      AND m.entity_id = ev.entity_id
      AND m.account_id = 'acct-00010'
      AND m.deleted_at IS NULL
  )
ORDER BY ev.created_at DESC, ev.event_id DESC
LIMIT 30`,
		},
		{
			Name: "p8_thread_replies_with_author",
			SQL: `SELECT ev.event_id, ev.account_id, a.name, ev.created_at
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
			Name: "p9_unread_entities_join",
			SQL: `SELECT e.entity_id, e.last_event_at, COALESCE(rm.last_read_at, 0) AS last_read_at
FROM entities e
JOIN memberships m
  ON m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = e.tenant_id AND rm.entity_id = e.entity_id AND rm.account_id = m.account_id
WHERE e.tenant_id = 1
  AND m.account_id = 'acct-00010'
  AND m.deleted_at IS NULL
  AND e.deleted_at IS NULL
  AND e.last_event_at > COALESCE(rm.last_read_at, 0)
ORDER BY e.last_event_at DESC, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p10_annotation_rollup_top_events",
			SQL: `SELECT an.event_id, an.kind, COUNT(*) AS cnt, SUM(an.score) AS total_score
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
			Name: "p11_pinned_and_jsonb_attrs_filter",
			SQL: `SELECT ev.event_id, ev.pinned, ev.created_at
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
			Name: "p12_entity_member_roster",
			SQL: `SELECT m.account_id, a.name, COALESCE(rm.last_read_at, 0) AS last_read_at
FROM memberships m
JOIN accounts a
  ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = m.tenant_id AND rm.entity_id = m.entity_id AND rm.account_id = m.account_id
WHERE m.tenant_id = 1
  AND m.entity_id = 'ent-000020'
  AND m.deleted_at IS NULL
ORDER BY COALESCE(rm.last_read_at, 0) DESC, m.account_id ASC
LIMIT 50`,
		},
		{
			Name: "p13_account_unread_summary",
			SQL: `SELECT COUNT(*) AS unread_entities, COALESCE(SUM(rm.unread_count), 0) AS total_unread
FROM read_markers rm
WHERE rm.tenant_id = 1
  AND rm.account_id = 'acct-00010'
  AND rm.unread_count > 0`,
		},
	}
}

// SchemaStatements returns the DDL for all six multi-tenant tables.
func SchemaStatements() []string {
	return []string{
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
	}
}

// IndexStatements returns production-grade overlapping B-tree and GIN indexes.
func IndexStatements() []string {
	return []string{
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
	}
}

const seedBaseTS = int64(1700000000000)

// pickSkewed returns a deterministic index in [0, n) concentrated toward low
// indices (Zipf-like skew for hot entities, accounts, and threads).
func pickSkewed(rng *rand.Rand, n int, power float64) int {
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

func entityTenant(e, tenants int) int {
	tenant := 1 + (e % tenants)
	if e%3 != 0 {
		tenant = 1
	}
	return tenant
}

func eventPayload(i int) (body, attrs, attachments, annotationCounts string) {
	bucket := i % 20
	switch {
	case bucket < 10:
		// Short (~40 B)
		body = fmt.Sprintf("status update #%d verified in queue", i)
		attrs = fmt.Sprintf(`{"priority":"normal","source":"api","seq":%d}`, i)
		attachments = `[]`
		annotationCounts = `{"like":1}`
	case bucket < 17:
		// Medium (~220 B)
		body = fmt.Sprintf("scheduled maintenance window completed for shard group %d with latency metrics nominal across primary and standby replicas and checkpoint queue drained cleanly before traffic ramp", i%32)
		if i%3 == 0 {
			body = "deployment " + body
		}
		attrs = fmt.Sprintf(`{"priority":"normal","category":"ops","region":"eu","source":"worker","batch":%d,"flags":{"audited":true,"archived":false}}`, i%64)
		attachments = fmt.Sprintf(`[{"id":"att-%06d","type":"report","bytes":4096,"label":"summary-%d.json"}]`, i, i%100)
		annotationCounts = fmt.Sprintf(`{"like":%d,"bookmark":%d,"review":%d}`, 1+(i%7), i%3, i%2)
	default:
		// Rich (~1.2-1.5 KiB combined)
		body = fmt.Sprintf("deployment rollout report #%d confirms multi-region failover verification passed across primary and secondary availability zones with WAL replay lag remaining below five milliseconds while background compaction completed cleanly for all active partitions and snapshot verification checksums matched expected digests after schema migration phase two finished without transient errors or lock contention spikes", i)
		attrs = fmt.Sprintf(`{"priority":"high","category":"alert","region":"us","source":"automation","trace_id":"tr-%012d","correlation":"corr-%08d","environment":"production","pipeline":"release-gate","checks":{"checksum":true,"replication":true,"latency":true,"capacity":true},"tags":["rollout","verified","tenant-1","partition-%d"]}`, i, i/4, i%16)
		attachments = fmt.Sprintf(`[{"id":"att-%06d-a","type":"artifact","mime":"application/json","bytes":18432,"checksum":"sha256:a1b2c3d4e5f60718293a4b5c6d7e8f90","path":"/artifacts/batch-%d/manifest.json","meta":{"region":"eu-west","tier":"hot"}},{"id":"att-%06d-b","type":"telemetry","mime":"application/octet-stream","bytes":65536,"checksum":"sha256:0f1e2d3c4b5a69788796a5b4c3d2e1f0","path":"/artifacts/batch-%d/metrics.bin","meta":{"samples":1024,"window_sec":60}}]`, i, i%32, i, i%32)
		annotationCounts = fmt.Sprintf(`{"like":%d,"bookmark":%d,"flag":%d,"review":%d,"approve":%d}`, 2+(i%19), 1+(i%5), i%3, 1+(i%4), i%6)
	}
	return body, attrs, attachments, annotationCounts
}

// VacuumFullAnalyzeStatements returns the PostgreSQL-only compaction and
// statistics maintenance sequence run after seed and after write churn.
// VibeDB never runs VACUUM.
func VacuumFullAnalyzeStatements() []string {
	return []string{
		"VACUUM (FULL, ANALYZE) accounts",
		"VACUUM (FULL, ANALYZE) entities",
		"VACUUM (FULL, ANALYZE) memberships",
		"VACUUM (FULL, ANALYZE) events",
		"VACUUM (FULL, ANALYZE) annotations",
		"VACUUM (FULL, ANALYZE) read_markers",
		"CHECKPOINT",
	}
}

// VacuumFullAnalyzePG executes VacuumFullAnalyzeStatements on PostgreSQL and
// returns the elapsed wall time.
func VacuumFullAnalyzePG(client *SimpleClient) (time.Duration, error) {
	t0 := time.Now()
	for _, stmt := range VacuumFullAnalyzeStatements() {
		if err := client.Exec(stmt); err != nil {
			return time.Since(t0), fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return time.Since(t0), nil
}

// Seed generates deterministic multi-row INSERT batches matching s and loads
// them via client, then creates indexes and runs ANALYZE.
func Seed(client *SimpleClient, s Scale) (indexWarnings []string, err error) {
	if s.Tenants <= 0 {
		s.Tenants = 1
	}
	for _, stmt := range SchemaStatements() {
		if err := client.Exec(stmt); err != nil {
			return nil, fmt.Errorf("schema: %w", err)
		}
	}

	rng := rand.New(rand.NewSource(s.Seed))
	const batch = 100
	var b strings.Builder

	// Accounts
	for base := 0; base < s.Accounts; base += batch {
		end := min(base+batch, s.Accounts)
		b.Reset()
		b.WriteString("INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % s.Tenants)
			if i < 32 {
				tenant = 1
			}
			tag := "person"
			if i%5 == 0 {
				tag = "team"
			}
			if i == 17 || i == 117 {
				tag = "rareacct01"
			}
			name := fmt.Sprintf("%s-%04d", tag, i)
			fmt.Fprintf(&b, "(%d,'acct-%05d','%s',to_tsvector('simple','%s'))",
				tenant, i, name, tag+" member")
		}
		if err := client.Exec(b.String()); err != nil {
			return nil, fmt.Errorf("seed accounts: %w", err)
		}
	}

	// Entities
	kinds := [4]string{"group", "direct", "topic", "project"}
	tiers := [3]string{"free", "silver", "gold"}
	regions := [3]string{"us", "eu", "apac"}
	words := [4]string{"alpha", "beta", "gamma", "delta"}

	for base := 0; base < s.Entities; base += batch {
		end := min(base+batch, s.Entities)
		b.Reset()
		b.WriteString("INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := entityTenant(i, s.Tenants)
			kind := kinds[i%len(kinds)]
			w := words[rng.Intn(len(words))]
			if i%400 == 1 {
				w = "rareterm01"
			}
			tier := tiers[i%len(tiers)]
			region := regions[(i/3)%len(regions)]
			suppressed := ""
			if i%7 == 0 {
				suppressed = `,"suppressed_reason":"muted"`
			}
			attrs := fmt.Sprintf(`{"tier":"%s","region":"%s"%s}`, tier, region, suppressed)
			disabled := i%19 == 0
			hidden := i%23 == 0
			isPublic := i%5 == 0
			deletedSQL := "NULL"
			if i%29 == 0 {
				deletedSQL = fmt.Sprintf("%d", seedBaseTS+int64(i)*1000)
			}
			created := seedBaseTS + int64(i)*1000
			lastEventSQL := "NULL"
			if i%4 != 0 {
				lastEventSQL = fmt.Sprintf("%d", created+int64(rng.Intn(500000)))
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','%s','%s %d',to_tsvector('simple','%s %s'),'%s'::jsonb,%t,%t,%t,%s,%s,%d)",
				tenant, i, kind, w, i, w, kind, attrs, disabled, hidden, isPublic, deletedSQL, lastEventSQL, created)
		}
		if err := client.Exec(b.String()); err != nil {
			return nil, fmt.Errorf("seed entities: %w", err)
		}
	}

	// Memberships (deduplicated per (tenant, entity, account))
	type mKey struct {
		tenant int
		entity int
		acct   int
	}
	seen := make(map[mKey]struct{}, s.Memberships)
	rows := make([]mKey, 0, s.Memberships)
	addMembership := func(tenant, entity, acct int) {
		if len(rows) >= s.Memberships {
			return
		}
		k := mKey{tenant: tenant, entity: entity, acct: acct}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		rows = append(rows, k)
	}

	// Guarantee rich tenant-1 overlap for acct-00001, acct-00002, acct-00010, and rareacct01 (17).
	for e := 0; e < s.Entities && len(rows) < s.Memberships; e++ {
		if entityTenant(e, s.Tenants) != 1 {
			continue
		}
		if e%4 == 0 {
			addMembership(1, e, 10)
		}
		if e%5 == 0 {
			addMembership(1, e, 1)
			addMembership(1, e, 2)
		}
		if e == 11 || e == 23 || e == 55 {
			addMembership(1, e, 17)
		}
	}
	for len(rows) < s.Memberships {
		e := rng.Intn(s.Entities)
		tenant := entityTenant(e, s.Tenants)
		a := rng.Intn(s.Accounts)
		addMembership(tenant, e, a)
	}

	for base := 0; base < len(rows); base += batch {
		end := min(base+batch, len(rows))
		b.Reset()
		b.WriteString("INSERT INTO memberships (tenant_id, entity_id, account_id, deleted_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			m := rows[i]
			del := "NULL"
			if i%31 == 0 {
				del = fmt.Sprintf("%d", seedBaseTS+int64(i)*100)
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%s)", m.tenant, m.entity, m.acct, del)
		}
		if err := client.Exec(b.String()); err != nil {
			return nil, fmt.Errorf("seed memberships: %w", err)
		}
	}

	// Events (zipfian skew across entities/accounts/threads + mixed payload sizes)
	if s.Events > 0 && s.Entities > 0 && s.Accounts > 0 {
		eventKinds := [4]string{"note", "comment", "system", "event"}
		hotEntity := min(20, s.Entities-1)
		const evBatch = 50
		evRNG := rand.New(rand.NewSource(s.Seed + 101))
		for base := 0; base < s.Events; base += evBatch {
			end := min(base+evBatch, s.Events)
			b.Reset()
			b.WriteString("INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES ")
			for i := base; i < end; i++ {
				if i > base {
					b.WriteByte(',')
				}
				var tenant, entIdx, acctIdx int
				parentSQL := "NULL"
				body, attrs, attachments, annCounts := eventPayload(i)
				pinned := i%37 == 0
				silent := i%29 == 0
				deletedSQL := "NULL"
				replyCount := 0

				switch {
				case i == 0:
					tenant = 1
					entIdx = hotEntity
					acctIdx = min(10, s.Accounts-1)
					pinned = true
					body = "deployment root event for primary thread discussion"
					attrs = `{"priority":"high","category":"alert","source":"api"}`
					replyCount = min(60, s.Events-1)
				case i <= 60:
					tenant = 1
					entIdx = hotEntity
					acctIdx = 1 + (i % min(31, max(1, s.Accounts-1)))
					parentSQL = "'evt-00000001'"
					if i%5 == 0 {
						body = "deployment reply " + body
					}
					if i%7 == 0 {
						pinned = true
					}
					if i%6 == 0 {
						attrs = `{"priority":"high","category":"alert","source":"api"}`
					}
				case i < 260 && i%2 == 0:
					// Rich timeline density on hotEntity (ent-000020) for p6 and p11.
					tenant = 1
					entIdx = hotEntity
					acctIdx = pickSkewed(evRNG, min(32, s.Accounts), 1.5)
					if i%9 == 0 {
						pinned = true
					}
					if i%8 == 0 {
						body = "deployment " + body
					}
					if i%10 == 0 {
						attrs = fmt.Sprintf(`{"priority":"high","category":"alert","seq":%d}`, i)
					}
				default:
					entIdx = pickSkewed(evRNG, s.Entities, 2.0)
					tenant = entityTenant(entIdx, s.Tenants)
					acctIdx = pickSkewed(evRNG, s.Accounts, 2.2)
					if tenant == 1 && i >= 20 && i%43 == 0 {
						deletedSQL = fmt.Sprintf("%d", seedBaseTS+int64(i)*10+5)
					}
					if tenant == 1 && i > 60 && i%17 == 0 {
						parentIdx := 1 + pickSkewed(evRNG, min(i, 500), 1.8)
						parentSQL = fmt.Sprintf("'evt-%08d'", parentIdx)
					}
					if i%11 == 0 {
						body = "deployment " + body
					}
					if i%13 == 0 {
						replyCount = 1 + (i % 12)
					}
				}
				if i < 20 {
					tenant = 1
					deletedSQL = "NULL"
				}

				created := seedBaseTS + int64(i)*10
				updated := created + int64(i%5)
				kind := eventKinds[i%len(eventKinds)]
				fmt.Fprintf(&b, "(%d,'evt-%08d','ent-%06d','acct-%05d',%s,'%s','%s',to_tsvector('simple','%s'),'%s'::jsonb,'%s'::jsonb,'%s'::jsonb,%d,%t,%t,%s,%d,%d)",
					tenant, i+1, entIdx, acctIdx, parentSQL, kind, body, body, attrs, attachments, annCounts, replyCount, pinned, silent, deletedSQL, created, updated)
			}
			if err := client.Exec(b.String()); err != nil {
				return nil, fmt.Errorf("seed events: %w", err)
			}
		}
	}

	// Annotations (deduplicated per (tenant, event, account, kind))
	if s.Annotations > 0 && s.Events > 0 && s.Accounts > 0 {
		type aKey struct {
			tenant int
			evIdx  int
			acct   int
			kind   int
		}
		annKinds := [5]string{"like", "bookmark", "flag", "review", "approve"}
		seenAnn := make(map[aKey]struct{}, s.Annotations)
		annRows := make([]aKey, 0, s.Annotations)
		addAnn := func(tenant, evIdx, acct, kind int) {
			if len(annRows) >= s.Annotations {
				return
			}
			k := aKey{tenant: tenant, evIdx: evIdx, acct: acct, kind: kind}
			if _, dup := seenAnn[k]; dup {
				return
			}
			seenAnn[k] = struct{}{}
			annRows = append(annRows, k)
		}
		// Guarantee annotations on evt-00000001..evt-00000020 for p10 rollup.
		topEvents := min(20, s.Events)
		for ev := 1; ev <= topEvents && len(annRows) < s.Annotations; ev++ {
			for k := range len(annKinds) {
				acct := (ev*3 + k) % min(32, s.Accounts)
				addAnn(1, ev, acct, k)
			}
		}
		annRNG := rand.New(rand.NewSource(s.Seed + 202))
		for len(annRows) < s.Annotations {
			ev := 1 + pickSkewed(annRNG, s.Events, 2.0)
			acct := pickSkewed(annRNG, s.Accounts, 2.0)
			kind := annRNG.Intn(len(annKinds))
			tenant := 1
			if s.Tenants > 1 && ev > 20 && ev%5 == 0 {
				tenant = 1 + (ev % s.Tenants)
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
				score := 1 + (i % 5)
				created := seedBaseTS + int64(i)*15
				fmt.Fprintf(&b, "(%d,'evt-%08d','acct-%05d','%s',%d,'{\"source\":\"ui\"}'::jsonb,%d)",
					a.tenant, a.evIdx, a.acct, annKinds[a.kind], score, created)
			}
			if err := client.Exec(b.String()); err != nil {
				return nil, fmt.Errorf("seed annotations: %w", err)
			}
		}
	}

	// ReadMarkers (deduplicated per (tenant, entity, account))
	if s.ReadMarkers > 0 && s.Entities > 0 && s.Accounts > 0 {
		type rKey struct {
			tenant int
			entIdx int
			acct   int
		}
		seenRM := make(map[rKey]struct{}, s.ReadMarkers)
		rmRows := make([]rKey, 0, s.ReadMarkers)
		addRM := func(tenant, entIdx, acct int) {
			if len(rmRows) >= s.ReadMarkers {
				return
			}
			k := rKey{tenant: tenant, entIdx: entIdx, acct: acct}
			if _, dup := seenRM[k]; dup {
				return
			}
			seenRM[k] = struct{}{}
			rmRows = append(rmRows, k)
		}
		hotEntity := min(20, s.Entities-1)
		acct10 := min(10, s.Accounts-1)
		addRM(1, hotEntity, acct10)
		// Seed read_markers from memberships so p9 and p12 see realistic overlap,
		// while skipping every 3rd acct-00010 membership so LEFT JOIN COALESCE runs.
		for i, m := range rows {
			if len(rmRows) >= s.ReadMarkers {
				break
			}
			if m.tenant == 1 && m.acct == 10 && i%3 == 0 {
				continue
			}
			addRM(m.tenant, m.entity, m.acct)
		}
		rmRNG := rand.New(rand.NewSource(s.Seed + 303))
		for len(rmRows) < s.ReadMarkers {
			entIdx := pickSkewed(rmRNG, s.Entities, 1.8)
			acct := pickSkewed(rmRNG, s.Accounts, 1.8)
			addRM(entityTenant(entIdx, s.Tenants), entIdx, acct)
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
				// Mix unread (low last_read_at / positive unread_count) and caught-up rows.
				lastRead := seedBaseTS + int64(r.entIdx)*500
				unread := 1 + (i % 15)
				if i%4 == 0 {
					lastRead = seedBaseTS + int64(r.entIdx)*1000 + 600000
					unread = 0
				}
				evID := "NULL"
				if s.Events > 0 {
					evID = fmt.Sprintf("'evt-%08d'", 1+(i%s.Events))
				}
				fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%d,%d,%s,%d)",
					r.tenant, r.entIdx, r.acct, lastRead, unread, evID, lastRead+100)
			}
			if err := client.Exec(b.String()); err != nil {
				return nil, fmt.Errorf("seed read_markers: %w", err)
			}
		}
	}

	for _, idxSQL := range IndexStatements() {
		if err := client.Exec(idxSQL); err != nil {
			indexWarnings = append(indexWarnings, fmt.Sprintf("%s -> %v", idxSQL, err))
		}
	}
	for _, tbl := range []string{"accounts", "entities", "memberships", "events", "annotations", "read_markers"} {
		if err := client.Exec("ANALYZE " + tbl); err != nil {
			indexWarnings = append(indexWarnings, fmt.Sprintf("ANALYZE %s -> %v", tbl, err))
		}
	}
	return indexWarnings, nil
}

// BuildChurnOps generates a deterministic mixed DML sequence (40% event updates,
// 20% read_marker updates, 10% entity updates, 20% event inserts, 10% event
// deletes) targeting the same logical rows on both engines.
func BuildChurnOps(s Scale, ops int) []string {
	if ops <= 0 || s.Entities <= 0 || s.Accounts <= 0 {
		return nil
	}
	rng := rand.New(rand.NewSource(s.Seed + 9999))
	hotEntity := min(20, s.Entities-1)
	acct10 := min(10, s.Accounts-1)
	maxEv := max(1, min(s.Events, 20))
	out := make([]string, 0, ops)
	insertedIDs := make([]string, 0, ops/4)
	nextChurn := 1

	for i := range ops {
		r := i % 10
		ts := seedBaseTS + 1000000 + int64(i)*100
		switch {
		case r < 4 && s.Events > 0:
			evIdx := 1 + rng.Intn(maxEv)
			body := fmt.Sprintf("deployment churn update %d verified replica lag nominal", i)
			out = append(out, fmt.Sprintf(
				"UPDATE events SET body='%s', body_tsv=to_tsvector('simple','%s'), reply_count=reply_count+1, updated_at=%d WHERE tenant_id=1 AND event_id='evt-%08d'",
				body, body, ts, evIdx))
		case r < 6 && s.ReadMarkers > 0:
			out = append(out, fmt.Sprintf(
				"UPDATE read_markers SET last_read_at=%d, unread_count=%d, updated_at=%d WHERE tenant_id=1 AND entity_id='ent-%06d' AND account_id='acct-%05d'",
				ts, i%12, ts, hotEntity, acct10))
		case r == 6:
			entIdx := rng.Intn(s.Entities)
			if entityTenant(entIdx, max(1, s.Tenants)) != 1 {
				entIdx = hotEntity
			}
			out = append(out, fmt.Sprintf(
				"UPDATE entities SET last_event_at=%d WHERE tenant_id=1 AND entity_id='ent-%06d'",
				ts, entIdx))
		case r < 9 || len(insertedIDs) == 0:
			id := fmt.Sprintf("evt-c%07d", nextChurn)
			nextChurn++
			insertedIDs = append(insertedIDs, id)
			body := fmt.Sprintf("deployment churn insert %d active payload", i)
			out = append(out, fmt.Sprintf(
				"INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, kind, body, body_tsv, attrs, attachments, annotation_counts, reply_count, pinned, silent, deleted_at, created_at, updated_at) VALUES (1,'%s','ent-%06d','acct-%05d',NULL,'note','%s',to_tsvector('simple','%s'),'{\"priority\":\"normal\"}'::jsonb,'[]'::jsonb,'{\"like\":0}'::jsonb,0,false,false,NULL,%d,%d)",
				id, hotEntity, acct10, body, body, ts, ts))
		default:
			id := insertedIDs[len(insertedIDs)-1]
			insertedIDs = insertedIDs[:len(insertedIDs)-1]
			out = append(out, fmt.Sprintf(
				"DELETE FROM events WHERE tenant_id=1 AND event_id='%s'", id))
		}
	}
	return out
}

// ParityError reports a row-count or row-content mismatch between servers.
type ParityError struct {
	Pattern string
	Reason  string
}

func (e *ParityError) Error() string {
	return fmt.Sprintf("parity mismatch on %s: %s", e.Pattern, e.Reason)
}

// CheckParity verifies exact ordered row equality between PostgreSQL and VibeDB.
func CheckParity(pattern string, want, got [][]string) error {
	if len(want) != len(got) {
		return &ParityError{
			Pattern: pattern,
			Reason:  fmt.Sprintf("row count postgres=%d vibedb=%d", len(want), len(got)),
		}
	}
	for i := range want {
		if !slices.Equal(want[i], got[i]) {
			return &ParityError{
				Pattern: pattern,
				Reason:  fmt.Sprintf("row %d postgres=%v vibedb=%v", i, want[i], got[i]),
			}
		}
	}
	return nil
}

// LatencySummary reports distribution percentiles in milliseconds.
type LatencySummary struct {
	MinMS  float64
	P50MS  float64
	P95MS  float64
	MeanMS float64
}

// SummarizeDurations computes min/p50/p95/mean in milliseconds.
func SummarizeDurations(durs []time.Duration) LatencySummary {
	if len(durs) == 0 {
		return LatencySummary{}
	}
	ms := make([]float64, len(durs))
	var sum float64
	for i, d := range durs {
		v := float64(d) / float64(time.Millisecond)
		ms[i] = v
		sum += v
	}
	slices.Sort(ms)
	p50 := ms[len(ms)/2]
	p95Idx := int(math.Ceil(float64(len(ms))*0.95)) - 1
	if p95Idx < 0 {
		p95Idx = 0
	}
	if p95Idx >= len(ms) {
		p95Idx = len(ms) - 1
	}
	return LatencySummary{
		MinMS:  ms[0],
		P50MS:  p50,
		P95MS:  ms[p95Idx],
		MeanMS: sum / float64(len(ms)),
	}
}

// HostLoadAvg returns the current host load average string for benchmark context.
func HostLoadAvg() string {
	if runtime.GOOS == "darwin" {
		out, err := exec.Command("sysctl", "-n", "vm.loadavg").Output()
		if err == nil {
			return strings.TrimSpace(string(out))
		}
	}
	out, err := exec.Command("uptime").Output()
	if err == nil {
		return strings.TrimSpace(string(out))
	}
	return "unavailable"
}

// SimpleClient is a minimal PGv3 simple-query TCP client returning decoded
// text row values so parity and timing run identically on PostgreSQL and VibeDB.
type SimpleClient struct {
	conn net.Conn
	br   *bufio.Reader
	buf  []byte
	hdr  [5]byte
	msg  []byte
}

// DialSimple connects to a PGv3 server over TCP using trust authentication.
func DialSimple(addr, user, database string, timeout time.Duration) (*SimpleClient, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &SimpleClient{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		buf:  make([]byte, 0, 4096),
		msg:  make([]byte, 0, 4096),
	}
	if err := c.startup(user, database); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// Close sends Terminate ('X') and closes the connection.
func (c *SimpleClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *SimpleClient) startup(user, database string) error {
	if user == "" {
		user = "postgres"
	}
	if database == "" {
		database = "postgres"
	}
	p := c.buf[:0]
	p = binary.BigEndian.AppendUint32(p, 0)
	p = binary.BigEndian.AppendUint32(p, 196608)
	p = append(p, "user\x00"...)
	p = append(p, user...)
	p = append(p, 0)
	p = append(p, "database\x00"...)
	p = append(p, database...)
	p = append(p, 0)
	p = append(p, "client_encoding\x00UTF8\x00\x00"...)
	binary.BigEndian.PutUint32(p[0:4], uint32(len(p)))
	c.buf = p
	if _, err := c.conn.Write(p); err != nil {
		return err
	}
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			return err
		}
		switch typ {
		case 'R':
			if len(body) < 4 || binary.BigEndian.Uint32(body[0:4]) != 0 {
				return errors.New("complexpgcompare: server requires non-trust auth")
			}
		case 'Z':
			return nil
		case 'E':
			return parseSimpleErr(body)
		}
	}
}

// Exec runs a simple query and discards result rows.
func (c *SimpleClient) Exec(sql string) error {
	_, err := c.QueryRows(sql)
	return err
}

// QueryRows executes sql using the PGv3 simple query protocol and returns all
// decoded text rows (NULL represented as "<NULL>").
func (c *SimpleClient) QueryRows(sql string) ([][]string, error) {
	p := c.buf[:0]
	p = append(p, 'Q')
	p = binary.BigEndian.AppendUint32(p, uint32(len(sql)+5))
	p = append(p, sql...)
	p = append(p, 0)
	c.buf = p
	if _, err := c.conn.Write(p); err != nil {
		return nil, err
	}
	var rows [][]string
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			return nil, err
		}
		switch typ {
		case 'D':
			if len(body) < 2 {
				return nil, errors.New("complexpgcompare: truncated DataRow")
			}
			cols := int(binary.BigEndian.Uint16(body[0:2]))
			pos := 2
			row := make([]string, cols)
			for i := range cols {
				if pos+4 > len(body) {
					return nil, errors.New("complexpgcompare: truncated DataRow column")
				}
				n := int32(binary.BigEndian.Uint32(body[pos : pos+4]))
				pos += 4
				if n < 0 {
					row[i] = "<NULL>"
					continue
				}
				if pos+int(n) > len(body) {
					return nil, errors.New("complexpgcompare: truncated DataRow value")
				}
				row[i] = string(body[pos : pos+int(n)])
				pos += int(n)
			}
			rows = append(rows, row)
		case 'E':
			if firstErr == nil {
				firstErr = parseSimpleErr(body)
			}
		case 'Z':
			if firstErr != nil {
				return nil, firstErr
			}
			return rows, nil
		}
	}
}

func (c *SimpleClient) readMsg() (byte, []byte, error) {
	if _, err := io.ReadFull(c.br, c.hdr[:]); err != nil {
		return 0, nil, err
	}
	typ := c.hdr[0]
	n := int(binary.BigEndian.Uint32(c.hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("complexpgcompare: invalid message length %d", n)
	}
	if cap(c.msg) < n {
		c.msg = make([]byte, n)
	} else {
		c.msg = c.msg[:n]
	}
	if n > 0 {
		if _, err := io.ReadFull(c.br, c.msg); err != nil {
			return 0, nil, err
		}
	}
	return typ, c.msg, nil
}

func parseSimpleErr(body []byte) error {
	var code, msg string
	for len(body) > 0 {
		kind := body[0]
		body = body[1:]
		if kind == 0 {
			break
		}
		end := 0
		for end < len(body) && body[end] != 0 {
			end++
		}
		val := string(body[:end])
		if end < len(body) {
			body = body[end+1:]
		} else {
			body = nil
		}
		switch kind {
		case 'C':
			code = val
		case 'M':
			msg = val
		}
	}
	if code != "" {
		return fmt.Errorf("postgres %s: %s", code, msg)
	}
	return fmt.Errorf("postgres error: %s", msg)
}
