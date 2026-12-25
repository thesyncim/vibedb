package driver

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testSeedBaseTS = int64(1700000000000)

	testQueryP8 = `SELECT ev.event_id, ev.account_id, a.name, ev.created_at
FROM events ev
JOIN accounts a
  ON a.tenant_id = ev.tenant_id AND a.account_id = ev.account_id
WHERE ev.tenant_id = 1
  AND ev.parent_event_id = 'evt-00000001'
  AND ev.deleted_at IS NULL
ORDER BY ev.created_at ASC, ev.event_id ASC
LIMIT 50`

	testQueryP9 = `SELECT e.entity_id, e.last_event_at, COALESCE(rm.last_read_at, 0) AS last_read_at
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
LIMIT 30`

	testQueryP12 = `SELECT m.account_id, a.name, COALESCE(rm.last_read_at, 0) AS last_read_at
FROM memberships m
JOIN accounts a
  ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = m.tenant_id AND rm.entity_id = m.entity_id AND rm.account_id = m.account_id
WHERE m.tenant_id = 1
  AND m.entity_id = 'ent-000020'
  AND m.deleted_at IS NULL
ORDER BY COALESCE(rm.last_read_at, 0) DESC, m.account_id ASC
LIMIT 50`
)

type testJoinScale struct {
	accounts    int
	entities    int
	memberships int
	events      int
	readMarkers int
	tenants     int
}

func testPickSkewed(rng *rand.Rand, n int, power float64) int {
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

func testEntityTenant(e, tenants int) int {
	tenant := 1 + (e % tenants)
	if e%3 != 0 {
		tenant = 1
	}
	return tenant
}

func seedJoinWorkload(t testing.TB, sess *Session, sc testJoinScale, createIndexes bool) {
	t.Helper()
	ddl := []string{
		`CREATE TABLE accounts (
			tenant_id integer NOT NULL,
			account_id text NOT NULL,
			name text NOT NULL,
			PRIMARY KEY (tenant_id, account_id)
		)`,
		`CREATE TABLE entities (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			kind text NOT NULL,
			title text NOT NULL,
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
			body text NOT NULL,
			deleted_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, event_id)
		)`,
		`CREATE TABLE read_markers (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			last_read_at bigint NOT NULL,
			unread_count integer NOT NULL DEFAULT 0,
			updated_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
	}
	for _, stmt := range ddl {
		execSessionSQL(t, sess, stmt)
	}

	rng := rand.New(rand.NewSource(20261223))
	const batch = 200
	var b strings.Builder

	for base := 0; base < sc.accounts; base += batch {
		end := min(base+batch, sc.accounts)
		b.Reset()
		b.WriteString("INSERT INTO accounts (tenant_id, account_id, name) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % sc.tenants)
			if i < 32 {
				tenant = 1
			}
			fmt.Fprintf(&b, "(%d,'acct-%05d','person-%04d')", tenant, i, i)
		}
		execSessionSQL(t, sess, b.String())
	}

	for base := 0; base < sc.entities; base += batch {
		end := min(base+batch, sc.entities)
		b.Reset()
		b.WriteString("INSERT INTO entities (tenant_id, entity_id, kind, title, deleted_at, last_event_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := testEntityTenant(i, sc.tenants)
			del := "NULL"
			if i%29 == 0 {
				del = fmt.Sprintf("%d", testSeedBaseTS+int64(i)*1000)
			}
			created := testSeedBaseTS + int64(i)*1000
			lastEvent := "NULL"
			if i%4 != 0 {
				lastEvent = fmt.Sprintf("%d", created+int64(rng.Intn(500000)))
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','group','title-%d',%s,%s,%d)",
				tenant, i, i, del, lastEvent, created)
		}
		execSessionSQL(t, sess, b.String())
	}

	type mKey struct{ tenant, entity, acct int }
	seen := make(map[mKey]struct{}, sc.memberships)
	rows := make([]mKey, 0, sc.memberships)
	addM := func(tenant, entity, acct int) {
		if len(rows) >= sc.memberships {
			return
		}
		k := mKey{tenant, entity, acct}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		rows = append(rows, k)
	}
	for e := 0; e < sc.entities && len(rows) < sc.memberships; e++ {
		if testEntityTenant(e, sc.tenants) != 1 {
			continue
		}
		if e%4 == 0 {
			addM(1, e, 10)
		}
		if e == 20 {
			for a := 0; a < min(40, sc.accounts); a++ {
				addM(1, e, a)
			}
		}
	}
	for len(rows) < sc.memberships {
		e := rng.Intn(sc.entities)
		addM(testEntityTenant(e, sc.tenants), e, rng.Intn(sc.accounts))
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
				del = fmt.Sprintf("%d", testSeedBaseTS+int64(i)*100)
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%s)", m.tenant, m.entity, m.acct, del)
		}
		execSessionSQL(t, sess, b.String())
	}

	for base := 0; base < sc.events; base += batch {
		end := min(base+batch, sc.events)
		b.Reset()
		b.WriteString("INSERT INTO events (tenant_id, event_id, entity_id, account_id, parent_event_id, body, deleted_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			e := testPickSkewed(rng, sc.entities, 2.5)
			tenant := testEntityTenant(e, sc.tenants)
			acct := testPickSkewed(rng, sc.accounts, 2.0)
			parent := "NULL"
			if i%5 == 0 {
				parent = "'evt-00000001'"
			} else if i > 20 && i%3 == 0 {
				parent = fmt.Sprintf("'evt-%08d'", 1+rng.Intn(min(i, 200)))
			}
			del := "NULL"
			if i%41 == 0 {
				del = fmt.Sprintf("%d", testSeedBaseTS+int64(i)*500)
			}
			created := testSeedBaseTS + int64(i)*500
			fmt.Fprintf(&b, "(%d,'evt-%08d','ent-%06d','acct-%05d',%s,'event body %d',%s,%d)",
				tenant, i, e, acct, parent, i, del, created)
		}
		execSessionSQL(t, sess, b.String())
	}

	rmSeen := make(map[mKey]struct{}, sc.readMarkers)
	rmRows := make([]mKey, 0, sc.readMarkers)
	for i := 0; i < len(rows) && len(rmRows) < sc.readMarkers; i++ {
		if i%2 == 0 {
			m := rows[i]
			if _, dup := rmSeen[m]; !dup {
				rmSeen[m] = struct{}{}
				rmRows = append(rmRows, m)
			}
		}
	}
	for base := 0; base < len(rmRows); base += batch {
		end := min(base+batch, len(rmRows))
		b.Reset()
		b.WriteString("INSERT INTO read_markers (tenant_id, entity_id, account_id, last_read_at, unread_count, updated_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			m := rmRows[i]
			lastRead := testSeedBaseTS + int64(m.entity)*1000 + int64(rng.Intn(400000))
			unread := i % 7
			fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%d,%d,%d)",
				m.tenant, m.entity, m.acct, lastRead, unread, lastRead)
		}
		execSessionSQL(t, sess, b.String())
	}

	if createIndexes {
		idxs := []string{
			`CREATE INDEX idx_memberships_account ON memberships (tenant_id, account_id, entity_id)`,
			`CREATE INDEX idx_memberships_entity ON memberships (tenant_id, entity_id)`,
			`CREATE INDEX idx_events_parent_created ON events (tenant_id, parent_event_id, created_at)`,
			`CREATE INDEX idx_read_markers_account_read ON read_markers (tenant_id, account_id, last_read_at)`,
		}
		for _, stmt := range idxs {
			execSessionSQL(t, sess, stmt)
		}
		for _, tbl := range []string{"accounts", "entities", "memberships", "events", "read_markers"} {
			execSessionSQL(t, sess, "ANALYZE "+tbl)
		}
	}
}

func TestIndexedLeftJoinParityAndPlans(t *testing.T) {
	ctx := context.Background()
	sc := testJoinScale{
		accounts:    600,
		entities:    2000,
		memberships: 8000,
		events:      4000,
		readMarkers: 4000,
		tenants:     2,
	}

	_, refSess := openBenchSession(t, "indexed_left_join_ref.vdb")
	seedJoinWorkload(t, refSess, sc, false)

	_, idxSess := openBenchSession(t, "indexed_left_join_idx.vdb")
	// This test is about the row executor and its indexes.
	idxSess.conn.exec.Options.RowExecutor = true
	seedJoinWorkload(t, idxSess, sc, true)

	cases := []struct {
		name     string
		sql      string
		args     []any
		wantPlan []string
	}{
		{
			name: "p8_thread_replies_with_author",
			sql:  testQueryP8,
		},
		{
			name: "p9_unread_entities_join",
			sql:  testQueryP9,
			wantPlan: []string{
				`"table":"entities","type":"inner","access_path":"index-nested-loop","algorithm":"index-nested-loop","actual_algorithm":"index-nested-loop"`,
				`"table":"read_markers","type":"left","access_path":"index-nested-loop","algorithm":"index-nested-loop","actual_algorithm":"index-nested-loop"`,
				`"join_builds":0`,
			},
		},
		{
			name: "p9_parameterized",
			sql: `SELECT e.entity_id, e.last_event_at, COALESCE(rm.last_read_at, 0) AS last_read_at
FROM entities e
JOIN memberships m
  ON m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = e.tenant_id AND rm.entity_id = e.entity_id AND rm.account_id = m.account_id
WHERE e.tenant_id = ?
  AND m.account_id = ?
  AND m.deleted_at IS NULL
  AND e.deleted_at IS NULL
  AND e.last_event_at > COALESCE(rm.last_read_at, 0)
ORDER BY e.last_event_at DESC, e.entity_id ASC
LIMIT 30`,
			args: []any{int64(1), "acct-00010"},
			wantPlan: []string{
				`"actual_algorithm":"index-nested-loop"`,
				`"join_builds":0`,
			},
		},
		{
			name: "p9_null_param_empty",
			sql: `SELECT e.entity_id
FROM entities e
JOIN memberships m
  ON m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = e.tenant_id AND rm.entity_id = e.entity_id AND rm.account_id = m.account_id
WHERE e.tenant_id = ?
  AND m.account_id = 'acct-00010'`,
			args: []any{nil},
		},
		{
			name: "p12_entity_member_roster",
			sql:  testQueryP12,
			wantPlan: []string{
				`"table":"accounts","type":"inner","access_path":"index-nested-loop","algorithm":"index-nested-loop","actual_algorithm":"index-nested-loop"`,
				`"table":"read_markers","type":"left","access_path":"index-nested-loop","algorithm":"index-nested-loop","actual_algorithm":"index-nested-loop"`,
				`"join_builds":0`,
			},
		},
		{
			name: "left_join_missing_right_coalesce_post_filter",
			sql: `SELECT e.entity_id, m.account_id, COALESCE(rm.last_read_at, -1) AS last_read
FROM entities e
JOIN memberships m
  ON m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = e.tenant_id AND rm.entity_id = e.entity_id AND rm.account_id = m.account_id
WHERE e.tenant_id = 1
  AND m.account_id = 'acct-00010'
  AND COALESCE(rm.last_read_at, -1) = -1
ORDER BY e.entity_id ASC
LIMIT 40`,
		},
		{
			name: "left_join_does_not_propagate_into_nullable_side",
			sql: `SELECT e.entity_id, rm.account_id
FROM entities e
LEFT JOIN read_markers rm
  ON rm.tenant_id = e.tenant_id AND rm.entity_id = e.entity_id AND rm.account_id = 'acct-00010'
WHERE e.tenant_id = 1
  AND e.entity_id IN ('ent-000000', 'ent-000001', 'ent-000004', 'ent-000008')
ORDER BY e.entity_id ASC`,
		},
		{
			name: "duplicate_left_rows_preserve_left_join_null_padding",
			sql: `SELECT m.entity_id, m.account_id, rm.last_read_at
FROM memberships m
JOIN accounts a
  ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
LEFT JOIN read_markers rm
  ON rm.tenant_id = m.tenant_id AND rm.entity_id = m.entity_id AND rm.account_id = m.account_id
WHERE m.tenant_id = 1
  AND m.account_id = 'acct-00010'
  AND m.deleted_at IS NULL
ORDER BY m.entity_id ASC
LIMIT 50`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			refP, err := refSess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("ref Prepare: %v", err)
			}
			defer refP.Close()
			refRows := queryAllSessionRows(t, ctx, refP, tc.args...)

			idxP, err := idxSess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("idx Prepare: %v", err)
			}
			defer idxP.Close()
			idxRows := queryAllSessionRows(t, ctx, idxP, tc.args...)

			if !slices.Equal(refRows, idxRows) {
				t.Fatalf("parity mismatch:\nref(%d)=%v\nidx(%d)=%v", len(refRows), refRows, len(idxRows), idxRows)
			}

			if len(tc.wantPlan) > 0 && len(tc.args) == 0 {
				exp := explainSessionSQL(t, ctx, idxSess, "EXPLAIN ANALYZE "+tc.sql)
				for _, want := range tc.wantPlan {
					if !strings.Contains(exp, want) {
						t.Fatalf("expected EXPLAIN to contain %s\ngot:\n%s", want, exp)
					}
				}
			}
		})
	}
}

// TestIndexedLeftJoinDuringWrites compares the join over indexes with the same
// join without them, while rows change under both.
func TestIndexedLeftJoinDuringWrites(t *testing.T) {
	ctx := context.Background()
	sc := testJoinScale{accounts: 40, entities: 1500, memberships: 9000, events: 10, readMarkers: 5000, tenants: 2}
	_, plain := openBenchSession(t, "left_join_writes_plain.vdb")
	seedJoinWorkload(t, plain, sc, false)
	_, indexed := openBenchSession(t, "left_join_writes_indexed.vdb")
	seedJoinWorkload(t, indexed, sc, true)

	random := rand.New(rand.NewSource(5))
	var rows int
	for round := range 40 {
		for range 1 + random.Intn(12) {
			entity, account := random.Intn(sc.entities), random.Intn(sc.accounts)
			// Few distinct times, so that rows tie.
			at := testSeedBaseTS + int64(random.Intn(60))*100_000
			change := []string{
				fmt.Sprintf(`UPDATE entities SET last_event_at = %d WHERE tenant_id = 1 AND entity_id = 'ent-%06d'`, at, entity),
				fmt.Sprintf(`UPDATE entities SET last_event_at = NULL WHERE tenant_id = 1 AND entity_id = 'ent-%06d'`, entity),
				fmt.Sprintf(`UPDATE memberships SET deleted_at = %d WHERE tenant_id = 1 AND entity_id = 'ent-%06d'`, at, entity),
				fmt.Sprintf(`DELETE FROM read_markers WHERE tenant_id = 1 AND entity_id = 'ent-%06d'`, entity),
				fmt.Sprintf(`UPDATE read_markers SET last_read_at = %d WHERE tenant_id = 1 AND entity_id = 'ent-%06d'`, at, entity),
				fmt.Sprintf(`DELETE FROM memberships WHERE tenant_id = 1 AND entity_id = 'ent-%06d' AND account_id = 'acct-%05d'`, entity, account),
			}[random.Intn(6)]
			execSessionSQL(t, plain, change)
			execSessionSQL(t, indexed, change)
		}
		direction := []string{"DESC", "ASC"}[random.Intn(2)]
		tie := []string{"DESC", "ASC"}[random.Intn(2)]
		query := testQueryP9
		query = strings.Replace(query, "'acct-00010'", fmt.Sprintf("'acct-%05d'", random.Intn(sc.accounts)), 1)
		query = strings.Replace(query, "e.last_event_at DESC, e.entity_id ASC", "e.last_event_at "+direction+", e.entity_id "+tie, 1)
		query = strings.Replace(query, "LIMIT 30", fmt.Sprintf("LIMIT %d", []int{1, 3, 30, 200, 5000}[random.Intn(5)]), 1)
		query = strings.Replace(query, "e.last_event_at >", "e.last_event_at "+[]string{">", "<=", "="}[random.Intn(3)], 1)
		var got [2][]string
		for i, session := range []*Session{plain, indexed} {
			prepared, err := session.Prepare(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			got[i] = queryAllSessionRows(t, ctx, prepared)
			if err := prepared.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(got[0], got[1]) {
			t.Fatalf("round %d: %s\nwithout indexes %d rows %v\nwith indexes %d rows %v",
				round, query, len(got[0]), got[0], len(got[1]), got[1])
		}
		rows += len(got[0])
	}
	if rows < 200 {
		t.Fatalf("only %d rows were compared", rows)
	}
}

func TestMultiShapePointProjectAndProjectedIndexParity(t *testing.T) {
	ctx := context.Background()
	_, refSess := openBenchSession(t, "multishape_ref.vdb")
	_, idxSess := openBenchSession(t, "multishape_idx.vdb")

	seed := func(sess *Session, createIdx bool) {
		execSessionSQL(t, sess, `CREATE TABLE items (tenant_id integer NOT NULL, item_id text NOT NULL, category text NOT NULL, score bigint, deleted_at bigint, label text, PRIMARY KEY (tenant_id, item_id))`)
		execSessionSQL(t, sess, `CREATE TABLE links (tenant_id integer NOT NULL, item_id text NOT NULL, owner_id text NOT NULL, deleted_at bigint, PRIMARY KEY (tenant_id, item_id, owner_id))`)
		execSessionSQL(t, sess, `CREATE TABLE marks (tenant_id integer NOT NULL, item_id text NOT NULL, owner_id text NOT NULL, last_seen bigint NOT NULL, PRIMARY KEY (tenant_id, item_id, owner_id))`)

		var ib, lb, mb strings.Builder
		ib.WriteString(`INSERT INTO items (tenant_id, item_id, category, score, deleted_at, label) VALUES `)
		lb.WriteString(`INSERT INTO links (tenant_id, item_id, owner_id, deleted_at) VALUES `)
		mb.WriteString(`INSERT INTO marks (tenant_id, item_id, owner_id, last_seen) VALUES `)
		firstM := true
		for i := 0; i < 300; i++ {
			if i > 0 {
				ib.WriteByte(',')
				lb.WriteByte(',')
			}
			// Mix NULL vs concrete values across multiple columns so leaves form multiple shapes.
			score := "NULL"
			if i%3 != 0 {
				score = fmt.Sprintf("%d", 100+i*5)
			}
			del := "NULL"
			if i%11 == 0 {
				del = fmt.Sprintf("%d", 1700000000+i)
			}
			label := "NULL"
			if i%2 == 0 {
				label = fmt.Sprintf("'lbl-%03d'", i)
			}
			fmt.Fprintf(&ib, "(1,'itm-%05d','cat-%d',%s,%s,%s)", i, i%4, score, del, label)
			ldel := "NULL"
			if i%13 == 0 {
				ldel = fmt.Sprintf("%d", 1700000000+i)
			}
			owner := "own-001"
			if i%5 != 0 {
				owner = fmt.Sprintf("own-%03d", 2+(i%20))
			}
			fmt.Fprintf(&lb, "(1,'itm-%05d','%s',%s)", i, owner, ldel)
			if i%2 == 0 {
				if !firstM {
					mb.WriteByte(',')
				}
				firstM = false
				fmt.Fprintf(&mb, "(1,'itm-%05d','%s',%d)", i, owner, 90+i*5)
			}
		}
		execSessionSQL(t, sess, ib.String())
		execSessionSQL(t, sess, lb.String())
		execSessionSQL(t, sess, mb.String())
		if createIdx {
			execSessionSQL(t, sess, `CREATE INDEX idx_links_owner ON links (tenant_id, owner_id, item_id)`)
			execSessionSQL(t, sess, `ANALYZE items`)
			execSessionSQL(t, sess, `ANALYZE links`)
			execSessionSQL(t, sess, `ANALYZE marks`)
		}
	}
	seed(refSess, false)
	seed(idxSess, true)

	q := `SELECT it.item_id, it.score, COALESCE(mk.last_seen, 0) AS seen, it.label
FROM items it
JOIN links lk
  ON lk.tenant_id = it.tenant_id AND lk.item_id = it.item_id
LEFT JOIN marks mk
  ON mk.tenant_id = it.tenant_id AND mk.item_id = it.item_id AND mk.owner_id = lk.owner_id
WHERE it.tenant_id = 1
  AND lk.owner_id = 'own-001'
  AND lk.deleted_at IS NULL
  AND it.deleted_at IS NULL
  AND it.score > COALESCE(mk.last_seen, 0)
ORDER BY it.score DESC, it.item_id ASC
LIMIT 25`

	refP, err := refSess.Prepare(ctx, q)
	if err != nil {
		t.Fatalf("ref Prepare: %v", err)
	}
	defer refP.Close()
	refRows := queryAllSessionRows(t, ctx, refP)

	idxP, err := idxSess.Prepare(ctx, q)
	if err != nil {
		t.Fatalf("idx Prepare: %v", err)
	}
	defer idxP.Close()
	idxRows := queryAllSessionRows(t, ctx, idxP)

	if !slices.Equal(refRows, idxRows) {
		t.Fatalf("multi-shape parity mismatch:\nref(%d)=%v\nidx(%d)=%v", len(refRows), refRows, len(idxRows), idxRows)
	}
	if len(idxRows) == 0 {
		t.Fatalf("expected non-empty result rows")
	}
}

func TestIndexedLeftJoinScale132k(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 132k scale join benchmark in -short mode")
	}
	ctx := context.Background()
	_, sess := openBenchSession(t, "indexed_left_join_132k.vdb")
	sc := testJoinScale{
		accounts:    4200,
		entities:    14000,
		memberships: 56000,
		events:      28000,
		readMarkers: 28000,
		tenants:     2,
	}
	seedJoinWorkload(t, sess, sc, true)

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"p8", testQueryP8},
		{"p9", testQueryP9},
		{"p12", testQueryP12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exp := explainSessionSQL(t, ctx, sess, "EXPLAIN ANALYZE "+tc.sql)
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			defer p.Close()
			var rows []string
			for i := 0; i < 3; i++ {
				rows = queryAllSessionRows(t, ctx, p)
			}
			t0 := time.Now()
			const iters = 20
			for i := 0; i < iters; i++ {
				_ = queryAllSessionRows(t, ctx, p)
			}
			dur := time.Since(t0) / iters
			t.Logf("rows=%d avg=%v\nEXPLAIN:\n%s", len(rows), dur, exp)
		})
	}
}
