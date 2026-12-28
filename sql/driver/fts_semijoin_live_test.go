package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func execSQLTest(t testing.TB, sess *Session, query string) {
	t.Helper()
	if _, err := sess.Exec(context.Background(), query); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func queryAllRows(t testing.TB, c *conn, query string, disableRouter bool) ([][]sqldriver.Value, bool) {
	t.Helper()
	rawStmt, err := c.Prepare(query)
	if err != nil {
		t.Fatalf("prepare %q: %v", query, err)
	}
	st := rawStmt.(*stmt)
	defer func() { _ = st.Close() }()
	if disableRouter {
		st.complexPlan = &complexRouterPlan{eligible: false}
	}
	rows, err := st.QueryContext(context.Background(), nil)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	_, routed := rows.(*complexRouterRows)
	cols := rows.Columns()
	dest := make([]sqldriver.Value, len(cols))
	var out [][]sqldriver.Value
	for {
		if err := rows.Next(dest); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("next %q: %v", query, err)
		}
		row := make([]sqldriver.Value, len(dest))
		for i, v := range dest {
			if b, ok := v.([]byte); ok {
				row[i] = string(b)
			} else {
				row[i] = v
			}
		}
		out = append(out, row)
	}
	return out, routed
}

func seedSemiJoinFTSFixture(t testing.TB, dir string, groups, links, items int, withIndexes, notNullCreated bool) *Database {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	defer func() { _ = sess.Close() }()
	execSQLTest(t, sess, `CREATE TABLE links (
		scope_id integer NOT NULL,
		group_id text NOT NULL,
		member_id text NOT NULL,
		deleted_at bigint,
		PRIMARY KEY (scope_id, group_id, member_id)
	)`)
	createdCol := "created_at bigint,"
	if notNullCreated {
		createdCol = "created_at bigint NOT NULL,"
	}
	execSQLTest(t, sess, fmt.Sprintf(`CREATE TABLE items (
		scope_id integer NOT NULL,
		item_id text NOT NULL,
		group_id text NOT NULL,
		body text NOT NULL,
		body_tsv tsvector NOT NULL,
		deleted_at bigint,
		%s
		PRIMARY KEY (scope_id, item_id)
	)`, createdCol))
	if withIndexes {
		execSQLTest(t, sess, `CREATE INDEX idx_links_member ON links (scope_id, member_id, group_id)`)
		execSQLTest(t, sess, `CREATE INDEX idx_items_group_created ON items (scope_id, group_id, created_at, item_id)`)
		execSQLTest(t, sess, `CREATE INDEX idx_items_body_tsv ON items USING gin (body_tsv)`)
	}

	rng := rand.New(rand.NewSource(42))
	type linkKey struct {
		scope, grp, mem int
	}
	seen := make(map[linkKey]struct{}, links)
	linkRows := make([]linkKey, 0, links)
	addLink := func(s, g, m int) {
		if len(linkRows) >= links {
			return
		}
		k := linkKey{scope: s, grp: g, mem: m}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		linkRows = append(linkRows, k)
	}
	for g := 0; g < groups && len(linkRows) < links; g++ {
		if g%2 == 1 {
			continue
		}
		if g%4 == 0 {
			addLink(1, g, 10)
		}
		if g%10 == 0 {
			addLink(1, g, 2)
		}
		if g == 12 || g == 24 {
			addLink(1, g, 17)
		}
	}
	for len(linkRows) < links {
		g := rng.Intn(groups)
		sc := 1
		if g%2 == 1 {
			sc = 2
		}
		addLink(sc, g, rng.Intn(600))
	}

	var b strings.Builder
	const batch = 100
	for base := 0; base < len(linkRows); base += batch {
		end := min(base+batch, len(linkRows))
		b.Reset()
		b.WriteString("INSERT INTO links (scope_id, group_id, member_id, deleted_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			lk := linkRows[i]
			del := "NULL"
			if i%31 == 0 {
				del = fmt.Sprintf("%d", int64(1700000000000)+int64(i)*100)
			}
			fmt.Fprintf(&b, "(%d,'grp-%06d','mem-%05d',%s)", lk.scope, lk.grp, lk.mem, del)
		}
		execSQLTest(t, sess, b.String())
	}

	pickSkew := func(n int, power float64) int {
		if n <= 1 {
			return 0
		}
		return int(math.Pow(rng.Float64(), power) * float64(n))
	}

	const baseTS = int64(1700000000000)
	for base := 0; base < items; base += batch {
		end := min(base+batch, items)
		b.Reset()
		b.WriteString("INSERT INTO items (scope_id, item_id, group_id, body, body_tsv, deleted_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			g := pickSkew(groups, 2.0)
			sc := 1
			if g%2 == 1 {
				sc = 2
			}
			if i < 20 {
				sc = 1
				g = 0
			}
			body := "ordinary record message status ok"
			if i%11 == 0 {
				body = "alpha rollout update status ok"
			}
			if i == 17 || i == items/2 || i == items-7 {
				sc = 1
				g = 0
				body = "raretkn unique needle payload"
			}
			if i == 25 || i == 26 {
				sc = 1
				g = 4
				body = "alpha nullts record"
			}
			del := "NULL"
			if i >= 20 && i%43 == 0 {
				del = fmt.Sprintf("%d", baseTS+int64(i)*10+5)
			}
			created := fmt.Sprintf("%d", baseTS+int64(i)*10)
			if !notNullCreated && (i == 25 || i == 26) {
				created = "NULL"
			}
			if i == 27 || i == 28 {
				sc = 1
				g = 4
				body = "alpha tiebreak payload"
				created = fmt.Sprintf("%d", baseTS+int64(items)*10+500)
			}
			fmt.Fprintf(&b, "(%d,'itm-%08d','grp-%06d','%s',to_tsvector('simple','%s'),%s,%s)",
				sc, i+1, g, body, body, del, created)
		}
		execSQLTest(t, sess, b.String())
	}
	return db
}

func TestFTSSemiJoinTopKParity(t *testing.T) {
	cases := []struct {
		name           string
		withIndexes    bool
		notNullCreated bool
	}{
		{name: "indexed", withIndexes: true, notNullCreated: false},
		{name: "indexed_notnull_range_prune", withIndexes: true, notNullCreated: true},
		{name: "unindexed_fallback", withIndexes: false, notNullCreated: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedSemiJoinFTSFixture(t, filepath.Join(t.TempDir(), "db"), 200, 800, 1200, tc.withIndexes, tc.notNullCreated)
			defer func() { _ = db.Close() }()
			sess, err := db.NewSession(context.Background())
			if err != nil {
				t.Fatalf("new session: %v", err)
			}
			defer func() { _ = sess.Close() }()
			c := sess.conn

			queries := []struct {
				name string
				sql  string
			}{
				{
					name: "common_desc_default_nulls_first",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'alpha')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 30`,
				},
				{
					name: "common_desc_nulls_last",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'alpha')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC NULLS LAST, it.item_id ASC
LIMIT 30`,
				},
				{
					name: "common_asc_offset",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'alpha')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at ASC, it.item_id ASC
LIMIT 15 OFFSET 5`,
				},
				{
					name: "rare_bp128_drive",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'raretkn')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 10`,
				},
				{
					name: "missing_term_empty",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'nosuchlexeme')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 10`,
				},
				{
					name: "missing_member_empty",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'alpha')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-99999'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 10`,
				},
				{
					name: "limit_zero",
					sql: `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'alpha')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 0`,
				},
			}

			for _, q := range queries {
				t.Run(q.name, func(t *testing.T) {
					want, _ := queryAllRows(t, c, q.sql, true)
					got, routed := queryAllRows(t, c, q.sql, false)
					if !routed {
						t.Fatalf("expected complexKindSemiJoinFTSTopK route for %s", q.name)
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("parity mismatch for %s:\ngot (%d):  %v\nwant (%d): %v", q.name, len(got), got, len(want), want)
					}
					// Second call must hit warm lock-free cache and match identically.
					gotWarm, routedWarm := queryAllRows(t, c, q.sql, false)
					if !routedWarm || !reflect.DeepEqual(gotWarm, want) {
						t.Fatalf("warm mismatch for %s", q.name)
					}
				})
			}

			// Verify post-mutation BP128DeltaOverlay correctness and zero tin.Index revival.
			if tc.withIndexes && !tc.notNullCreated {
				rareSQL := `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'raretkn')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 10`
				execSQLTest(t, sess, `INSERT INTO items VALUES (1,'itm-90000001','grp-000004','raretkn live insert',to_tsvector('simple','raretkn live insert'),NULL,1700999999000)`)
				execSQLTest(t, sess, `UPDATE items SET body = 'updated away', body_tsv = to_tsvector('simple','updated away') WHERE scope_id = 1 AND item_id = 'itm-00000018'`)
				execSQLTest(t, sess, `DELETE FROM items WHERE scope_id = 1 AND item_id = 'itm-00001194'`)
				execSQLTest(t, sess, `UPDATE items SET deleted_at = 1700999999999 WHERE scope_id = 1 AND item_id = 'itm-00000601'`)

				want, _ := queryAllRows(t, c, rareSQL, true)
				got, routed := queryAllRows(t, c, rareSQL, false)
				if !routed || !reflect.DeepEqual(got, want) {
					t.Fatalf("post-mutation mismatch:\ngot:  %v\nwant: %v", got, want)
				}
				entry := db.connector.db.pgftsIdx.lookup("items", "/body_tsv")
				if entry == nil {
					t.Fatalf("expected pgfts index entry")
				}
				entry.mu.RLock()
				hasTIN := entry.idx != nil
				stale := entry.bp128Stale
				entry.mu.RUnlock()
				if hasTIN {
					t.Fatalf("expected tin.Index to remain nil (no revival)")
				}
				if stale {
					t.Fatalf("expected bp128Stale to remain false")
				}

				// Soft-delete the membership for grp-000004 and confirm cache invalidation.
				execSQLTest(t, sess, `UPDATE links SET deleted_at = 1700999999999 WHERE scope_id = 1 AND group_id = 'grp-000004' AND member_id = 'mem-00010'`)
				want, _ = queryAllRows(t, c, rareSQL, true)
				got, routed = queryAllRows(t, c, rareSQL, false)
				if !routed || !reflect.DeepEqual(got, want) {
					t.Fatalf("post-member-soft-delete mismatch:\ngot:  %v\nwant: %v", got, want)
				}

				// Verify 0.00 allocs/run on warm routed execution (both common and rare queries).
				for _, qWarm := range []string{rareSQL, queries[0].sql} {
					rawSt, err := c.Prepare(qWarm)
					if err != nil {
						t.Fatalf("prepare warm: %v", err)
					}
					st := rawSt.(*stmt)
					r0, err := st.QueryContext(context.Background(), nil)
					if err != nil {
						_ = st.Close()
						t.Fatalf("prime warm: %v", err)
					}
					_ = r0.Close()
					var dest [3]sqldriver.Value
					ctx := context.Background()
					allocs := testing.AllocsPerRun(200, func() {
						r, qerr := st.QueryContext(ctx, nil)
						if qerr != nil {
							t.Fatalf("warm query: %v", qerr)
						}
						for {
							if nerr := r.Next(dest[:]); nerr == io.EOF {
								break
							} else if nerr != nil {
								t.Fatalf("warm next: %v", nerr)
							}
						}
						_ = r.Close()
					})
					_ = st.Close()
					if allocs != 0 {
						t.Fatalf("expected 0.00 allocs/run warm, got %.2f", allocs)
					}
				}
			}
		})
	}
}

func BenchmarkFTSSemiJoinTopK132k(b *testing.B) {
	const (
		groups = 2000
		links  = 8000
		items  = 132000
	)
	dir := filepath.Join(b.TempDir(), "bench132k")
	db := seedSemiJoinFTSFixture(b, dir, groups, links, items, true, true)
	defer func() { _ = db.Close() }()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	c := sess.conn
	cache := db.connector.db.complexCache()

	commonSQL := `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'alpha')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 30`

	rareSQL := `SELECT it.item_id, it.group_id, it.created_at
FROM items it
WHERE it.scope_id = 1
  AND it.deleted_at IS NULL
  AND it.body_tsv @@ to_tsquery('simple', 'raretkn')
  AND EXISTS (
    SELECT 1 FROM links l
    WHERE l.scope_id = it.scope_id
      AND l.group_id = it.group_id
      AND l.member_id = 'mem-00010'
      AND l.deleted_at IS NULL
  )
ORDER BY it.created_at DESC, it.item_id DESC
LIMIT 30`

	// Prime BP128 index once outside timing.
	entry := db.connector.db.pgftsIdx.lookup("items", "/body_tsv")
	db.connector.db.mu.RLock()
	pt := db.connector.db.tables.get("items")
	entry.ensureBP128(pt)
	db.connector.db.mu.RUnlock()

	runStmt := func(b *testing.B, st *stmt, clearCache bool) {
		var dest [3]sqldriver.Value
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if clearCache {
				cache.sjFTS.Store(nil)
			}
			r, err := st.QueryContext(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			for {
				if nerr := r.Next(dest[:]); nerr == io.EOF {
					break
				} else if nerr != nil {
					b.Fatal(nerr)
				}
			}
			_ = r.Close()
		}
	}

	prepare := func(q string) *stmt {
		raw, perr := c.Prepare(q)
		if perr != nil {
			b.Fatal(perr)
		}
		return raw.(*stmt)
	}

	b.Run("unrouted_common", func(b *testing.B) {
		st := prepare(commonSQL)
		defer func() { _ = st.Close() }()
		st.complexPlan = &complexRouterPlan{eligible: false}
		runStmt(b, st, false)
	})

	b.Run("routed_common_cold", func(b *testing.B) {
		st := prepare(commonSQL)
		defer func() { _ = st.Close() }()
		runStmt(b, st, true)
	})

	b.Run("routed_common_warm", func(b *testing.B) {
		st := prepare(commonSQL)
		defer func() { _ = st.Close() }()
		r, err := st.QueryContext(context.Background(), nil)
		if err != nil {
			b.Fatal(err)
		}
		_ = r.Close()
		runStmt(b, st, false)
	})

	b.Run("routed_rare_cold", func(b *testing.B) {
		st := prepare(rareSQL)
		defer func() { _ = st.Close() }()
		runStmt(b, st, true)
	})

	b.Run("routed_rare_warm", func(b *testing.B) {
		st := prepare(rareSQL)
		defer func() { _ = st.Close() }()
		r, err := st.QueryContext(context.Background(), nil)
		if err != nil {
			b.Fatal(err)
		}
		_ = r.Close()
		runStmt(b, st, false)
	})

	// Directly compare Path A (composite-index multi-probe) vs Path B (BP128 driving) cold on commonSQL.
	stCommon := prepare(commonSQL)
	defer func() { _ = stCommon.Close() }()
	if r, rerr := stCommon.QueryContext(context.Background(), nil); rerr != nil {
		b.Fatal(rerr)
	} else {
		_ = r.Close()
	}
	sj := stCommon.complexPlan.sj
	db.connector.db.mu.RLock()
	mt := db.connector.db.tables.get("links")
	pt = db.connector.db.tables.get("items")
	pSnap, _ := pt.collection.Snapshot()
	mSnap, _ := mt.collection.Snapshot()
	pMeta, mMeta := pt.meta, mt.meta
	keySet, strKeys, intKeys, _ := collectSemiJoinKeys(mSnap, mMeta, sj)
	_ = mSnap.Close()
	ftsKeys, _ := entry.collectBP128MatchKeys(pt, &sj.tsPlan.constQuery, nil)
	idxName, hasOrd0 := pMeta.findSemiJoinParentIndex(sj)
	ord0NotNull := pMeta.semiJoinColIsNotNull(sj.ord[0].col)
	db.connector.db.mu.RUnlock()
	defer func() { _ = pSnap.Close() }()

	b.Logf("commonSQL stats: joinKeys=%d ftsKeys=%d idx=%s hasOrd0=%v ord0NotNull=%v",
		keySet.len(), len(ftsKeys), idxName, hasOrd0, ord0NotNull)

	b.Run("pathA_index_multiprobe_norangprune_cold", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, ok := execSemiJoinFTSFromParentIndex(context.Background(), pSnap, sj, idxName, hasOrd0, false, strKeys, intKeys)
			if !ok || res == nil {
				b.Fatal("pathA failed")
			}
		}
	})

	b.Run("pathA_index_multiprobe_rangeprune_cold", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, ok := execSemiJoinFTSFromParentIndex(context.Background(), pSnap, sj, idxName, hasOrd0, ord0NotNull, strKeys, intKeys)
			if !ok || res == nil {
				b.Fatal("pathA rangeprune failed")
			}
		}
	})

	b.Run("pathB_bp128_drive_common_cold", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, ok := execSemiJoinFTSFromBP128Keys(context.Background(), pSnap, sj, &keySet, ftsKeys)
			if !ok || res == nil {
				b.Fatal("pathB failed")
			}
		}
	})

	// Also measure end-to-end Path A with range pruning (including member probe).
	b.Run("pathA_e2e_rangeprune_cold", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ms, _ := mt.collection.Snapshot()
			ks, sk, ik, ok := collectSemiJoinKeys(ms, mMeta, sj)
			_ = ms.Close()
			if !ok || ks.len() == 0 {
				b.Fatal("collect keys failed")
			}
			res, ok := execSemiJoinFTSFromParentIndex(context.Background(), pSnap, sj, idxName, hasOrd0, true, sk, ik)
			if !ok || res == nil {
				b.Fatal("pathA e2e failed")
			}
		}
	})
}
