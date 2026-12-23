package pgwire

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

type complexQueryCase struct {
	name string
	sql  string
}

func complexQueryCases() []complexQueryCase {
	return []complexQueryCase{
		{
			name: "p1_cross_table_or_rare",
			sql: `SELECT e.entity_id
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
			name: "p1_cross_table_or_common",
			sql: `SELECT e.entity_id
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
			name: "p2_semi_join_attrs",
			sql: `SELECT e.entity_id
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
			name: "p3_materialized_cte_lateral",
			sql: `WITH filtered AS MATERIALIZED (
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
			name: "p4_multi_member_intersection",
			sql: `SELECT e.entity_id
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
			name: "p5_disjunctive_public_jsonb",
			sql: `SELECT e.entity_id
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
	}
}

func seedComplexFixture(t *testing.T, c *testClient, accounts, entities, memberships int) {
	t.Helper()
	ddl := []string{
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
	}
	for _, s := range ddl {
		requireWireOK(t, c.query(s))
	}

	rng := rand.New(rand.NewSource(20261223))
	const batch = 100
	const tenants = 2
	var b strings.Builder

	requireWireOK(t, c.query("BEGIN"))
	for base := 0; base < accounts; base += batch {
		end := min(base+batch, accounts)
		b.Reset()
		b.WriteString("INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % tenants)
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
		requireWireOK(t, c.query(b.String()))
	}

	kinds := [4]string{"group", "direct", "topic", "project"}
	tiers := [3]string{"free", "silver", "gold"}
	regions := [3]string{"us", "eu", "apac"}
	words := [4]string{"alpha", "beta", "gamma", "delta"}
	baseTS := int64(1700000000000)

	for base := 0; base < entities; base += batch {
		end := min(base+batch, entities)
		b.Reset()
		b.WriteString("INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % tenants)
			if i%3 != 0 {
				tenant = 1
			}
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
				deletedSQL = fmt.Sprintf("%d", baseTS+int64(i)*1000)
			}
			created := baseTS + int64(i)*1000
			lastEventSQL := "NULL"
			if i%4 != 0 {
				lastEventSQL = fmt.Sprintf("%d", created+int64(rng.Intn(500000)))
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','%s','%s %d',to_tsvector('simple','%s %s'),'%s'::jsonb,%t,%t,%t,%s,%s,%d)",
				tenant, i, kind, w, i, w, kind, attrs, disabled, hidden, isPublic, deletedSQL, lastEventSQL, created)
		}
		requireWireOK(t, c.query(b.String()))
	}

	type mKey struct {
		tenant, entity, acct int
	}
	seen := make(map[mKey]struct{}, memberships)
	rows := make([]mKey, 0, memberships)
	addM := func(tenant, entity, acct int) {
		if len(rows) >= memberships {
			return
		}
		k := mKey{tenant, entity, acct}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		rows = append(rows, k)
	}
	for e := 0; e < entities && len(rows) < memberships; e++ {
		tenant := 1 + (e % tenants)
		if e%3 != 0 {
			tenant = 1
		}
		if tenant != 1 {
			continue
		}
		if e%4 == 0 {
			addM(1, e, 10)
		}
		if e%5 == 0 {
			addM(1, e, 1)
			addM(1, e, 2)
		}
		if e == 11 || e == 23 || e == 55 {
			addM(1, e, 17)
		}
	}
	for len(rows) < memberships {
		e := rng.Intn(entities)
		tenant := 1 + (e % tenants)
		if e%3 != 0 {
			tenant = 1
		}
		addM(tenant, e, rng.Intn(accounts))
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
				del = fmt.Sprintf("%d", baseTS+int64(i)*100)
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%s)", m.tenant, m.entity, m.acct, del)
		}
		requireWireOK(t, c.query(b.String()))
	}
	requireWireOK(t, c.query("COMMIT"))

	for _, idxSQL := range []string{
		`CREATE INDEX idx_accounts_name_tsv ON accounts USING gin (name_tsv)`,
		`CREATE INDEX idx_entities_title_tsv ON entities USING gin (title_tsv)`,
		`CREATE INDEX idx_entities_attrs ON entities USING gin (attrs)`,
		`CREATE INDEX idx_entities_sort ON entities (tenant_id, kind, last_event_at, created_at)`,
		`CREATE INDEX idx_memberships_account ON memberships (tenant_id, account_id, entity_id)`,
		`CREATE INDEX idx_memberships_entity ON memberships (tenant_id, entity_id)`,
	} {
		requireWireOK(t, c.query(idxSQL))
	}
	for _, tbl := range []string{"accounts", "entities", "memberships"} {
		requireWireOK(t, c.query("ANALYZE "+tbl))
	}
}

func TestExtendedComplexProtocolProbe(t *testing.T) {
	dir := t.TempDir()
	db, err := vibedriver.Open(filepath.Join(dir, "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Auth: Trust(), Database: "bench", DefaultTypedResults: true})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.readTimeout = 30 * time.Second
	c.startup(map[string]string{"user": "bench", "database": "bench"})
	seedComplexFixture(t, c, 200, 600, 2400)

	runSimple := func(sql string) ([]backendMessage, time.Duration) {
		t0 := time.Now()
		msgs := c.query(sql)
		dt := time.Since(t0)
		requireWireOK(t, msgs)
		return msgs, dt
	}
	runExt := func(sql string, limit int32) ([]backendMessage, time.Duration) {
		t0 := time.Now()
		c.send(msgParse, parseMsg("", sql))
		c.send(msgBind, bindMsg("", "", nil, nil, nil))
		c.send(msgDescribe, append([]byte{'P'}, 0))
		c.send(msgExecute, executeMsg("", limit))
		c.send(msgSync, nil)
		msgs := c.until(msgReadyForQuery)
		dt := time.Since(t0)
		requireWireOK(t, msgs)
		return msgs, dt
	}

	for _, q := range complexQueryCases() {
		sMsgs, dSimple := runSimple(q.sql)
		e0Msgs, dExt0 := runExt(q.sql, 0)
		e1Msgs, dExt1 := runExt(q.sql, 1)
		sRows := rowsOf(t, sMsgs)
		e0Rows := rowsOf(t, e0Msgs)
		e1Rows := rowsOf(t, e1Msgs)
		if len(sRows) != len(e0Rows) {
			t.Fatalf("%s: row count mismatch simple=%d ext0=%d", q.name, len(sRows), len(e0Rows))
		}
		for i := range sRows {
			if len(sRows[i]) != len(e0Rows[i]) {
				t.Fatalf("%s: row %d width mismatch simple=%d ext0=%d", q.name, i, len(sRows[i]), len(e0Rows[i]))
			}
			for j := range sRows[i] {
				if string(sRows[i][j]) != string(e0Rows[i][j]) {
					t.Fatalf("%s: row %d col %d mismatch simple=%q ext0=%q", q.name, i, j, sRows[i][j], e0Rows[i][j])
				}
			}
		}
		if len(sRows) > 0 && (len(e1Rows) != 1 || string(sRows[0][0]) != string(e1Rows[0][0])) {
			t.Fatalf("%s: ext1 mismatch simple[0]=%q ext1=%q", q.name, sRows[0], e1Rows)
		}
		t.Logf("%s: rows=%d simple=%v ext(0)=%v ext(1)=%v", q.name, len(sRows), dSimple, dExt0, dExt1)
	}

	// Also test reverse order on a brand-new connection (ext FIRST!).
	c2 := dial(t, srv)
	c2.readTimeout = 30 * time.Second
	c2.startup(map[string]string{"user": "bench", "database": "bench"})
	for _, q := range complexQueryCases()[:2] {
		t0 := time.Now()
		c2.send(msgParse, parseMsg("", q.sql))
		c2.send(msgBind, bindMsg("", "", nil, nil, nil))
		c2.send(msgDescribe, append([]byte{'P'}, 0))
		c2.send(msgExecute, executeMsg("", 0))
		c2.send(msgSync, nil)
		em := c2.until(msgReadyForQuery)
		dE := time.Since(t0)
		requireWireOK(t, em)

		t1 := time.Now()
		sm := c2.query(q.sql)
		dS := time.Since(t1)
		requireWireOK(t, sm)
		t.Logf("REVERSE %s: ext0=%v simple=%v", q.name, dE, dS)
	}
}
