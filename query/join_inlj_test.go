package query

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// testSnapBackedProber wraps snapshotJoinProber (for exact secondary indexes)
// plus an in-memory primary-key lookup map for zero-alloc PK testing.
type testSnapBackedProber struct {
	inner       snapshotJoinProber
	primaryCols [store.MaxIndexColumns]string
	primaryCnt  uint8
	pkByKey     map[string][]byte
	estBytes    int64
	pkProbes    int
	idxProbes   int
	keyBuf      []byte
}

func newTestHeapProber(
	t testing.TB,
	name string,
	snap store.Snapshot,
	pkCols []string,
	pkDocs map[string][]byte,
	estBytes int64,
) *testSnapBackedProber {
	t.Helper()
	p := &testSnapBackedProber{
		pkByKey:  pkDocs,
		estBytes: estBytes,
	}
	p.inner.visitDocFn = p.inner.visitDoc
	p.inner.bindHeap(name, snap)
	if len(pkCols) > 0 {
		p.primaryCnt = uint8(len(pkCols))
		for i, c := range pkCols {
			p.primaryCols[i] = c
		}
	}
	return p
}

func (p *testSnapBackedProber) TableName() string { return p.inner.TableName() }
func (p *testSnapBackedProber) RowCount() uint64  { return p.inner.RowCount() }
func (p *testSnapBackedProber) EstimatedBytes() int64 {
	if p.estBytes > 0 {
		return p.estBytes
	}
	return p.inner.EstimatedBytes()
}

func (p *testSnapBackedProber) AppendJoinIndexes(dst []JoinIndexInfo) []JoinIndexInfo {
	if p.primaryCnt > 0 {
		dst = append(dst, JoinIndexInfo{
			Primary:     true,
			Unique:      true,
			Columns:     p.primaryCols,
			ColumnCount: p.primaryCnt,
		})
	}
	return p.inner.AppendJoinIndexes(dst)
}

func (p *testSnapBackedProber) formatPK(keys []JoinKeyValue) string {
	p.keyBuf = p.keyBuf[:0]
	for i, k := range keys {
		if i > 0 {
			p.keyBuf = append(p.keyBuf, 0)
		}
		switch k.Kind {
		case TypeNumber:
			if k.IsInt {
				p.keyBuf = fmt.Appendf(p.keyBuf, "N:%d", k.Int64)
			} else {
				p.keyBuf = append(p.keyBuf, "N:"...)
				p.keyBuf = append(p.keyBuf, k.Number...)
			}
		case TypeString:
			p.keyBuf = append(p.keyBuf, "S:"...)
			p.keyBuf = append(p.keyBuf, k.String...)
		case TypeBool:
			if k.Bool {
				p.keyBuf = append(p.keyBuf, "B:1"...)
			} else {
				p.keyBuf = append(p.keyBuf, "B:0"...)
			}
		default:
			return ""
		}
	}
	return string(p.keyBuf)
}

func (p *testSnapBackedProber) ProbePrimaryInto(keys []JoinKeyValue, dst *JoinProbeResult) (bool, error) {
	p.pkProbes++
	if len(keys) != int(p.primaryCnt) {
		return false, nil
	}
	doc, ok := p.pkByKey[p.formatPK(keys)]
	if !ok {
		return false, nil
	}
	dst.AppendDocument(doc)
	return true, nil
}

func (p *testSnapBackedProber) ProbeIndexInto(indexName string, keys []JoinKeyValue, dst *JoinProbeResult) error {
	p.idxProbes++
	return p.inner.ProbeIndexInto(indexName, keys, dst)
}

type testBackedIndexSource struct {
	probers map[string]*testSnapBackedProber
}

func (s *testBackedIndexSource) JoinProber(tableName string) (JoinKeyProber, bool) {
	p, ok := s.probers[tableName]
	return p, ok
}

// buildINLJDifferentialFixture constructs a multi-table dataset with Primary
// Keys, single-column and composite exact indexes, NULL/missing keys, 1:N
// fanout duplicates, exact numeric edge values, and escaped strings.
func buildINLJDifferentialFixture(t testing.TB) (*store.Database, *testBackedIndexSource, func(string) (JoinTableIndexMeta, bool)) {
	t.Helper()
	db := &store.Database{}
	pkMaps := map[string]map[string][]byte{
		"outer_t":   {},
		"inner_pk":  {},
		"inner_idx": {},
		"third_t":   {},
		"comp_t":    {},
	}

	// outer_t: 40 rows including NULLs, unmatched keys, duplicates, and matching keys.
	outerColl, err := db.CreateCollection("outer_t", store.Options{ChunkDocuments: 8})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outerColl.CreateIndex(store.IndexDefinition{Name: "idx_outer_tag", Paths: []string{"/tag"}}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 40; i++ {
		var doc string
		switch {
		case i == 5:
			doc = fmt.Sprintf(`{"id":%d,"fk":null,"zone":"z1","tag":"hot","min_score":10}`, i)
		case i == 6:
			doc = fmt.Sprintf(`{"id":%d,"zone":"z1","tag":"hot","min_score":10}`, i) // missing fk
		case i == 7:
			doc = fmt.Sprintf(`{"id":%d,"fk":9999,"zone":"z1","tag":"hot","min_score":10}`, i) // unmatched fk
		case i%4 == 0:
			doc = fmt.Sprintf(`{"id":%d,"fk":%d,"zone":"z2","tag":"warm","min_score":50}`, i, (i%10)+1)
		default:
			doc = fmt.Sprintf(`{"id":%d,"fk":%d,"zone":"z1","tag":"hot","min_score":20}`, i, (i%10)+1)
		}
		raw := []byte(doc)
		if _, err := outerColl.Put(fmt.Sprintf("o-%03d", i), raw); err != nil {
			t.Fatal(err)
		}
		pkMaps["outer_t"][fmt.Sprintf("N:%d", i)] = raw
	}

	// inner_pk: 200 rows keyed by PK /id (much larger than outer_t to trigger INLJ).
	innerPKColl, err := db.CreateCollection("inner_pk", store.Options{ChunkDocuments: 16})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		doc := fmt.Sprintf(`{"id":%d,"fk":%d,"name":"pk_%03d","score":%d,"third_id":%d,"zone":"z%d"}`,
			i, i, i, (i*17)%100, (i%15)+1, (i%2)+1)
		raw := []byte(doc)
		if _, err := innerPKColl.Put(fmt.Sprintf("p-%03d", i), raw); err != nil {
			t.Fatal(err)
		}
		pkMaps["inner_pk"][fmt.Sprintf("N:%d", i)] = raw
	}

	// inner_idx: 240 rows with 1:N fanout on non-unique exact index /fk and
	// 2-column exact index (/fk, /zone).
	innerIdxColl, err := db.CreateCollection("inner_idx", store.Options{ChunkDocuments: 16})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := innerIdxColl.CreateIndex(store.IndexDefinition{Name: "idx_inner_fk", Paths: []string{"/fk"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := innerIdxColl.CreateIndex(store.IndexDefinition{Name: "idx_inner_fk_zone", Paths: []string{"/fk", "/zone"}}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 240; i++ {
		fk := (i % 60) + 1
		zone := "z1"
		if i%2 == 0 {
			zone = "z2"
		}
		status := "active"
		if i%3 == 0 {
			status = "archived"
		}
		doc := fmt.Sprintf(`{"id":%d,"fk":%d,"zone":%q,"status":%q,"score":%d,"third_id":%d}`,
			i, fk, zone, status, (i*13)%100, (i%15)+1)
		raw := []byte(doc)
		if _, err := innerIdxColl.Put(fmt.Sprintf("ix-%03d", i), raw); err != nil {
			t.Fatal(err)
		}
		pkMaps["inner_idx"][fmt.Sprintf("N:%d", i)] = raw
	}

	// third_t: 200 rows keyed by PK /id for 3-table join chains.
	thirdColl, err := db.CreateCollection("third_t", store.Options{ChunkDocuments: 16})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		doc := fmt.Sprintf(`{"id":%d,"label":"third_%03d","active":%t}`, i, i, i%2 == 1)
		raw := []byte(doc)
		if _, err := thirdColl.Put(fmt.Sprintf("t-%03d", i), raw); err != nil {
			t.Fatal(err)
		}
		pkMaps["third_t"][fmt.Sprintf("N:%d", i)] = raw
	}

	// comp_t: 200 rows with composite PK (/fk, /zone) for composite-key INLJ.
	compColl, err := db.CreateCollection("comp_t", store.Options{ChunkDocuments: 16})
	if err != nil {
		t.Fatal(err)
	}
	id := 1
	for fk := 1; fk <= 100; fk++ {
		for _, z := range []string{"z1", "z2"} {
			doc := fmt.Sprintf(`{"id":%d,"fk":%d,"zone":%q,"val":"c_%d_%s"}`, id, fk, z, fk, z)
			raw := []byte(doc)
			if _, err := compColl.Put(fmt.Sprintf("c-%03d", id), raw); err != nil {
				t.Fatal(err)
			}
			pkMaps["comp_t"][fmt.Sprintf("N:%d\x00S:%s", fk, z)] = raw
			id++
		}
	}

	snap := db.Snapshot()
	probers := map[string]*testSnapBackedProber{}
	addProber := func(name string, pkCols []string) {
		cs, ok := snap.Collection(name)
		if !ok {
			t.Fatalf("missing collection %q", name)
		}
		probers[name] = newTestHeapProber(t, name, cs, pkCols, pkMaps[name], int64(cs.Len())*256)
	}
	addProber("outer_t", []string{"/id"})
	addProber("inner_pk", []string{"/id"})
	addProber("inner_idx", []string{"/id"})
	addProber("third_t", []string{"/id"})
	addProber("comp_t", []string{"/fk", "/zone"})

	src := &testBackedIndexSource{probers: probers}
	resolveMeta := func(name string) (JoinTableIndexMeta, bool) {
		p, ok := probers[name]
		if !ok {
			return JoinTableIndexMeta{}, false
		}
		return JoinTableIndexMeta{
			Indexes:        p.AppendJoinIndexes(nil),
			RowCount:       p.RowCount(),
			EstimatedBytes: p.EstimatedBytes(),
		}, true
	}
	return db, src, resolveMeta
}

func testResolveProvenDomain(_, pointer string) SQLPathDomain {
	switch pointer {
	case "/id", "/fk", "/score", "/min_score", "/third_id":
		return SQLPathDomainNumeric
	case "/zone", "/tag", "/name", "/status", "/label", "/val":
		return SQLPathDomainText
	case "/active":
		return SQLPathDomainBoolean
	default:
		return SQLPathDomainUnknown
	}
}

func runQueryRows(
	t *testing.T,
	stmt *Statement,
	exec *Exec,
	src Source,
	args []any,
) []string {
	t.Helper()
	cursor, err := stmt.RunInto(exec, src, args)
	if err != nil {
		t.Fatalf("RunInto: %v", err)
	}
	rows := make([]string, 0, exec.Result.RowCount)
	cols := len(stmt.Columns())
	for cursor.Next() {
		parts := make([]string, cols)
		for i := 0; i < cols; i++ {
			parts[i] = string(cursor.Cell(i).JSON())
		}
		rows = append(rows, strings.Join(parts, "|"))
	}
	return rows
}

func TestINLJDifferentialAgainstHashJoin(t *testing.T) {
	db, idxSrc, resolveMeta := buildINLJDifferentialFixture(t)
	snap := db.Snapshot()

	cases := []struct {
		name           string
		sql            string
		args           []any
		expectINLJ     bool
		unordered      bool
		checkProbesMin uint64
	}{
		{
			name:           "2way_inner_pk",
			sql:            `SELECT o.id, p.name FROM outer_t o INNER JOIN inner_pk p ON p.id = o.fk WHERE o.tag = 'hot'`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_left_pk_with_nulls_and_unmatched",
			sql:            `SELECT o.id, p.name FROM outer_t o LEFT JOIN inner_pk p ON p.id = o.fk WHERE o.tag = 'hot'`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_inner_exact_index_1_to_N_fanout",
			sql:            `SELECT o.id, ix.id, ix.zone FROM outer_t o INNER JOIN inner_idx ix ON ix.fk = o.fk WHERE o.id = 1`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_inner_composite_exact_index_with_where_pushdown",
			sql:            `SELECT o.id, ix.id, ix.status FROM outer_t o INNER JOIN inner_idx ix ON ix.fk = o.fk WHERE o.id = 2 AND ix.zone = 'z1' AND ix.status = 'active'`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_inner_composite_pk",
			sql:            `SELECT o.id, c.val FROM outer_t o INNER JOIN comp_t c ON c.fk = o.fk AND c.zone = o.zone WHERE o.tag = 'hot'`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_left_residual_on_predicate",
			sql:            `SELECT o.id, p.name, p.score FROM outer_t o LEFT JOIN inner_pk p ON p.id = o.fk AND p.score > o.min_score WHERE o.tag = 'hot'`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_inner_residual_on_predicate",
			sql:            `SELECT o.id, ix.id, ix.score FROM outer_t o INNER JOIN inner_idx ix ON ix.fk = o.fk AND ix.score >= o.min_score WHERE o.id = 3`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_right_join_indexed_left",
			sql:            `SELECT p.name, o.id FROM inner_pk p RIGHT JOIN outer_t o ON p.id = o.fk`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "2way_left_using_join",
			sql:            `SELECT o.id, fk, p.name FROM outer_t o LEFT JOIN inner_pk p USING (fk) WHERE o.id <= 10`,
			expectINLJ:     false, // inner_pk has no index on /fk
			unordered:      true,
			checkProbesMin: 0,
		},
		{
			name:           "2way_left_composite_using_indexed",
			sql:            `SELECT o.id, fk, zone, ix.id FROM outer_t o LEFT JOIN inner_idx ix USING (fk, zone) WHERE o.id = 1`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 1,
		},
		{
			name:           "3way_left_using_indexed",
			sql:            `SELECT o.id, fk, ix.id, t.label FROM outer_t o LEFT JOIN inner_idx ix USING (fk) LEFT JOIN third_t t ON t.id = ix.third_id WHERE o.id = 1`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 2,
		},
		{
			name:           "3way_inner_chain_pk_and_index",
			sql:            `SELECT o.id, p.name, t.label FROM outer_t o JOIN inner_pk p ON p.id = o.fk JOIN third_t t ON t.id = p.third_id WHERE o.id = 1`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 2,
		},
		{
			name:           "3way_inner_then_left_chain",
			sql:            `SELECT o.id, ix.id, t.label FROM outer_t o JOIN inner_idx ix ON ix.fk = o.fk LEFT JOIN third_t t ON t.id = ix.third_id WHERE o.id = 1 AND ix.zone = 'z1'`,
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 2,
		},
		{
			name:           "3way_with_parameterized_where",
			sql:            `SELECT o.id, p.name, t.label FROM outer_t o JOIN inner_pk p ON p.id = o.fk JOIN third_t t ON t.id = p.third_id WHERE o.id = ? AND t.active = true`,
			args:           []any{int64(2)},
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 2,
		},
		{
			name:           "null_parameter_equality_produces_empty",
			sql:            `SELECT o.id, p.name FROM outer_t o INNER JOIN inner_pk p ON p.id = o.fk WHERE o.id = ?`,
			args:           []any{nil},
			expectINLJ:     true,
			unordered:      true,
			checkProbesMin: 0,
		},
		{
			name:           "2way_with_order_by_and_limit",
			sql:            `SELECT o.id, p.name FROM outer_t o LEFT JOIN inner_pk p ON p.id = o.fk WHERE o.tag = 'hot' ORDER BY o.id DESC LIMIT 5 OFFSET 2`,
			expectINLJ:     true,
			unordered:      false,
			checkProbesMin: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Baseline hash join (no JoinIndexSource, no ConfigureJoinIndexes).
			hashStmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement baseline: %v", err)
			}
			var hashExec Exec
			hashRows := runQueryRows(t, hashStmt, &hashExec, FromDatabase(snap, hashStmt.Collection()), tc.args)

			// 2. INLJ execution with proven domains + configured indexes + JoinIndexSource.
			inljStmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement INLJ: %v", err)
			}
			inljStmt.ProveSQLPathComparisonDomains(testResolveProvenDomain)
			if err := inljStmt.ConfigureJoinIndexes(resolveMeta); err != nil {
				t.Fatalf("ConfigureJoinIndexes: %v", err)
			}
			var inljExec Exec
			inljExec.Options.JoinIndexSource = idxSrc
			inljRows := runQueryRows(t, inljStmt, &inljExec, FromDatabase(snap, inljStmt.Collection()), tc.args)

			if tc.expectINLJ {
				if inljStmt.relationJoin() == nil {
					t.Fatalf("expected generalized relationJoin for INLJ query")
				}
				usedINLJ := false
				for _, algo := range inljStmt.relationJoin().lastAlgorithm {
					if algo == joinAlgoIndexNestedLoop {
						usedINLJ = true
						break
					}
				}
				if !usedINLJ {
					t.Fatalf("expected index-nested-loop execution, got algorithms=%v", inljStmt.relationJoin().lastAlgorithm)
				}
				if tc.checkProbesMin > 0 && inljExec.Stats.JoinProbes < tc.checkProbesMin {
					t.Fatalf("JoinProbes = %d, want >= %d", inljExec.Stats.JoinProbes, tc.checkProbesMin)
				}
				if inljExec.Stats.JoinLookups == 0 {
					t.Fatalf("expected JoinLookups > 0 for INLJ execution")
				}
			}

			if tc.unordered {
				slices.Sort(hashRows)
				slices.Sort(inljRows)
			}
			if !slices.Equal(hashRows, inljRows) {
				t.Fatalf("INLJ vs Hash mismatch:\nhash (%d rows): %v\ninlj (%d rows): %v",
					len(hashRows), hashRows, len(inljRows), inljRows)
			}
		})
	}
}

func TestINLJLimitOffsetEarlyStopBoundsProbes(t *testing.T) {
	db := &store.Database{}
	outerColl, err := db.CreateCollection("outer_big", store.Options{ChunkDocuments: 32})
	if err != nil {
		t.Fatal(err)
	}
	innerColl, err := db.CreateCollection("inner_big", store.Options{ChunkDocuments: 32})
	if err != nil {
		t.Fatal(err)
	}
	innerPK := make(map[string][]byte, 600)
	for i := 1; i <= 300; i++ {
		raw := fmt.Appendf(nil, `{"id":%d,"fk":%d}`, i, i)
		if _, err := outerColl.Put(fmt.Sprintf("o-%04d", i), raw); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 600; i++ {
		raw := fmt.Appendf(nil, `{"id":%d,"v":%d}`, i, i*10)
		if _, err := innerColl.Put(fmt.Sprintf("i-%04d", i), raw); err != nil {
			t.Fatal(err)
		}
		innerPK[fmt.Sprintf("N:%d", i)] = raw
	}
	snap := db.Snapshot()
	oSnap, _ := snap.Collection("outer_big")
	iSnap, _ := snap.Collection("inner_big")
	pOuter := newTestHeapProber(t, "outer_big", oSnap, []string{"/id"}, nil, int64(oSnap.Len())*256)
	pInner := newTestHeapProber(t, "inner_big", iSnap, []string{"/id"}, innerPK, int64(iSnap.Len())*256)
	idxSrc := &testBackedIndexSource{probers: map[string]*testSnapBackedProber{
		"outer_big": pOuter,
		"inner_big": pInner,
	}}
	resolveMeta := func(name string) (JoinTableIndexMeta, bool) {
		p, ok := idxSrc.probers[name]
		if !ok {
			return JoinTableIndexMeta{}, false
		}
		return JoinTableIndexMeta{
			Indexes:        p.AppendJoinIndexes(nil),
			RowCount:       p.RowCount(),
			EstimatedBytes: p.EstimatedBytes(),
		}, true
	}

	stmt, err := PrepareStatement(`SELECT o.id, i.v FROM outer_big o INNER JOIN inner_big i ON i.id = o.fk LIMIT 3 OFFSET 2`)
	if err != nil {
		t.Fatal(err)
	}
	stmt.ProveSQLPathComparisonDomains(func(_, p string) SQLPathDomain {
		return SQLPathDomainNumeric
	})
	if err := stmt.ConfigureJoinIndexes(resolveMeta); err != nil {
		t.Fatal(err)
	}

	var exec Exec
	exec.Options.JoinIndexSource = idxSrc
	rows := runQueryRows(t, stmt, &exec, FromDatabase(snap, stmt.Collection()), nil)
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(rows))
	}
	// Early stop MUST halt after LIMIT + OFFSET = 5 probes, NOT 300!
	if pInner.pkProbes != 5 {
		t.Fatalf("PK probes = %d, want 5 (LIMIT 3 + OFFSET 2 early stop)", pInner.pkProbes)
	}
	if exec.Stats.JoinProbes != 5 {
		t.Fatalf("Stats.JoinProbes = %d, want 5", exec.Stats.JoinProbes)
	}
}

func TestINLJExactNumericAndEscapedStringEquality(t *testing.T) {
	db := relationJoinDatabase(t)
	// Add exact secondary indexes on exact_right and escaped_right and backfill.
	exactRight, _ := db.Collection("exact_right")
	if _, err := exactRight.CreateIndex(store.IndexDefinition{Name: "idx_k", Paths: []string{"/k"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := exactRight.BackfillIndex("idx_k", 16); err != nil {
		t.Fatal(err)
	}
	escapedRight, _ := db.Collection("escaped_right")
	if _, err := escapedRight.CreateIndex(store.IndexDefinition{Name: "idx_k", Paths: []string{"/k"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := escapedRight.BackfillIndex("idx_k", 16); err != nil {
		t.Fatal(err)
	}
	snap := db.Snapshot()

	// Use built-in snapshotJoinIndexAdapter (via JoinIndexSource = nil + provenDomains)
	// AND verify exact equality for 1.0 == 10e-1, 9007199254740993 == 9007199254740993.0,
	// 9007199254740992 != 9007199254740993, and "\u0061" == "a".
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "exact_numeric_left_join",
			sql:  `SELECT l.tag, r.tag FROM exact_left l LEFT JOIN exact_right r ON l.k = r.k AND l.tag = r.tag`,
		},
		{
			name: "escaped_string_inner_join",
			sql:  `SELECT l.k, r.k FROM escaped_left l INNER JOIN escaped_right r ON l.k = r.k AND l.k = l.k`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hashStmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			var hashExec Exec
			hashRows := runQueryRows(t, hashStmt, &hashExec, FromDatabase(snap, hashStmt.Collection()), nil)

			inljStmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			inljStmt.ProveSQLPathComparisonDomains(func(_, ptr string) SQLPathDomain {
				if ptr == "/k" && strings.Contains(tc.name, "numeric") {
					return SQLPathDomainNumeric
				}
				return SQLPathDomainText
			})
			var inljExec Exec
			inljRows := runQueryRows(t, inljStmt, &inljExec, FromDatabase(snap, inljStmt.Collection()), nil)
			slices.Sort(hashRows)
			slices.Sort(inljRows)
			if !slices.Equal(hashRows, inljRows) {
				t.Fatalf("mismatch:\nhash: %v\ninlj: %v", hashRows, inljRows)
			}
		})
	}
}

func TestINLJFileDatabasePrefixIndexAndStreaming(t *testing.T) {
	dir := t.TempDir()
	db, err := durable.OpenDatabase(filepath.Join(dir, "inlj.db"), durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	outer, err := db.CreateCollection("orders", durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	items, err := db.CreateCollection("line_items", durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := items.CreateIndex(store.IndexDefinition{Name: "idx_order_sku", Paths: []string{"/order_id", "/sku"}}); err != nil {
		t.Fatal(err)
	}

	for i := 1; i <= 5; i++ {
		if _, err := outer.Put(fmt.Appendf(nil, "o-%03d", i), fmt.Appendf(nil, `{"id":%d,"cust":"c%d"}`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 400; i++ {
		oid := (i % 80) + 1
		sku := fmt.Sprintf("sku_%d", i%4)
		if _, err := items.Put(
			fmt.Appendf(nil, "li-%04d", i),
			fmt.Appendf(nil, `{"id":%d,"order_id":%d,"sku":%q,"qty":%d}`, i, oid, sku, i%7+1),
		); err != nil {
			t.Fatal(err)
		}
	}

	snap, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	sqlText := `SELECT o.id, li.id, li.sku FROM orders o INNER JOIN line_items li ON li.order_id = o.id AND li.qty > 0`
	hashStmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	var hashExec Exec
	hashRows := runQueryRows(t, hashStmt, &hashExec, FromFileDatabase(snap, hashStmt.Collection()), nil)

	inljStmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	inljStmt.ProveSQLPathComparisonDomains(func(_, ptr string) SQLPathDomain {
		if ptr == "/sku" || ptr == "/cust" {
			return SQLPathDomainText
		}
		return SQLPathDomainNumeric
	})
	var inljExec Exec
	inljRows := runQueryRows(t, inljStmt, &inljExec, FromFileDatabase(snap, inljStmt.Collection()), nil)

	slices.Sort(hashRows)
	slices.Sort(inljRows)
	if !slices.Equal(hashRows, inljRows) {
		t.Fatalf("durable prefix INLJ vs hash mismatch:\nhash: %v\ninlj: %v", hashRows, inljRows)
	}
	if inljStmt.relationJoin().lastAlgorithm[0] != joinAlgoIndexNestedLoop {
		t.Fatalf("expected index-nested-loop via prefix index on durable FileDatabase, got %q", inljStmt.relationJoin().lastAlgorithm[0])
	}
	if inljExec.Stats.JoinProbes != 5 {
		t.Fatalf("expected 5 prefix probes for 5 orders, got %d", inljExec.Stats.JoinProbes)
	}
}

func TestHashJoinFallbackAlwaysBuildsSmallerSide(t *testing.T) {
	db := &store.Database{}
	small, err := db.CreateCollection("small_left", store.Options{ChunkDocuments: 8})
	if err != nil {
		t.Fatal(err)
	}
	huge, err := db.CreateCollection("huge_right", store.Options{ChunkDocuments: 32})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if _, err := small.Put(fmt.Sprintf("s-%d", i), fmt.Appendf(nil, `{"k":%d,"tag":"s%d"}`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 300; i++ {
		if _, err := huge.Put(fmt.Sprintf("h-%03d", i), fmt.Appendf(nil, `{"k":%d,"v":%d}`, (i%25)+1, i)); err != nil {
			t.Fatal(err)
		}
	}
	snap := db.Snapshot()

	// Unindexed equijoin on generalized relationJoin (residual ON forces generalized join).
	stmt, err := PrepareStatement(`SELECT s.tag, h.v FROM small_left s INNER JOIN huge_right h ON s.k = h.k AND h.v > 0`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	rows := runQueryRows(t, stmt, &exec, FromDatabase(snap, stmt.Collection()), nil)
	if len(rows) == 0 {
		t.Fatal("expected matched rows")
	}
	rj := stmt.relationJoin()
	if rj == nil {
		t.Fatal("expected relationJoin")
	}
	if rj.lastBuildRight[0] {
		t.Fatalf("expected hash join to build on smaller LEFT side (5 rows), not huge RIGHT side (300 rows)")
	}
	if rj.lastBuildRows[0] != 5 {
		t.Fatalf("lastBuildRows = %d, want 5", rj.lastBuildRows[0])
	}
}

func TestINLJRespectsBudgetAndCancellation(t *testing.T) {
	db, idxSrc, resolveMeta := buildINLJDifferentialFixture(t)
	snap := db.Snapshot()

	// 1. Pre-cancelled execution fails immediately with ErrCanceled.
	stmt, err := PrepareStatement(`SELECT o.id, p.name FROM outer_t o INNER JOIN inner_pk p ON p.id = o.fk`)
	if err != nil {
		t.Fatal(err)
	}
	stmt.ProveSQLPathComparisonDomains(testResolveProvenDomain)
	if err := stmt.ConfigureJoinIndexes(resolveMeta); err != nil {
		t.Fatal(err)
	}

	var cancel CancelFlag
	cancel.Cancel()
	var exec Exec
	exec.Options.JoinIndexSource = idxSrc
	exec.Options.Cancel = &cancel
	if _, err := stmt.RunInto(&exec, FromDatabase(snap, stmt.Collection()), nil); err != ErrCanceled {
		t.Fatalf("cancelled INLJ error = %v, want ErrCanceled", err)
	}

	// 2. Tight intermediate budget rejects oversized INLJ output cleanly.
	var budgetExec Exec
	budgetExec.Options.JoinIndexSource = idxSrc
	budgetExec.Options.IntermediateBytes = 128
	if _, err := stmt.RunInto(&budgetExec, FromDatabase(snap, stmt.Collection()), nil); err == nil {
		t.Fatal("expected intermediate budget error under 128-byte limit")
	}
}

func TestINLJWarmExecutionZeroAllocs(t *testing.T) {
	db, idxSrc, resolveMeta := buildINLJDifferentialFixture(t)
	snap := db.Snapshot()

	// Use integer-keyed slice map with zero-alloc lookup so the test prober
	// itself does not allocate on warm probes.
	intPKProber := func(name string, maxID int) *zeroAllocIntPKProber {
		cs, ok := snap.Collection(name)
		if !ok {
			t.Fatalf("missing collection %q", name)
		}
		p := &zeroAllocIntPKProber{
			name: name,
			snap: cs,
			docs: make([][]byte, maxID+1),
		}
		for id := 1; id <= maxID; id++ {
			if raw, ok := idxSrc.probers[name].pkByKey[fmt.Sprintf("N:%d", id)]; ok {
				p.docs[id] = raw
			}
		}
		return p
	}

	zeroSrc := &zeroAllocIndexSource{
		outer: intPKProber("outer_t", 40),
		inner: intPKProber("inner_pk", 200),
		third: intPKProber("third_t", 200),
	}

	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "2way_left_pk_with_where_limit",
			sql:  `SELECT o.id, p.name FROM outer_t o LEFT JOIN inner_pk p ON p.id = o.fk WHERE o.id = ? LIMIT 1`,
			args: []any{int64(1)},
		},
		{
			name: "3way_inner_pk_chain_with_where_limit",
			sql:  `SELECT o.id, p.name, t.label FROM outer_t o JOIN inner_pk p ON p.id = o.fk JOIN third_t t ON t.id = p.third_id WHERE o.id = ? LIMIT 1`,
			args: []any{int64(1)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			stmt.ProveSQLPathComparisonDomains(testResolveProvenDomain)
			if err := stmt.ConfigureJoinIndexes(resolveMeta); err != nil {
				t.Fatal(err)
			}

			var exec Exec
			exec.Options.JoinIndexSource = zeroSrc
			src := FromDatabase(snap, stmt.Collection())

			// Warm buffers once.
			cur, err := stmt.RunInto(&exec, src, tc.args)
			if err != nil {
				t.Fatalf("warmup RunInto: %v", err)
			}
			if !cur.Next() {
				t.Fatal("expected 1 row on warmup")
			}

			allocs := testing.AllocsPerRun(50, func() {
				c, runErr := stmt.RunInto(&exec, src, tc.args)
				if runErr != nil {
					t.Fatalf("RunInto: %v", runErr)
				}
				if !c.Next() {
					t.Fatal("expected 1 row")
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm INLJ allocated %.2f times/op, want 0", tc.name, allocs)
			}
		})
	}
}

type zeroAllocIntPKProber struct {
	name string
	snap store.Snapshot
	docs [][]byte
}

func (p *zeroAllocIntPKProber) TableName() string     { return p.name }
func (p *zeroAllocIntPKProber) RowCount() uint64      { return uint64(p.snap.Len()) }
func (p *zeroAllocIntPKProber) EstimatedBytes() int64 { return int64(p.snap.Len()) * 256 }

func (p *zeroAllocIntPKProber) AppendJoinIndexes(dst []JoinIndexInfo) []JoinIndexInfo {
	var info JoinIndexInfo
	info.Primary = true
	info.Unique = true
	info.ColumnCount = 1
	info.Columns[0] = "/id"
	return append(dst, info)
}

func (p *zeroAllocIntPKProber) ProbePrimaryInto(keys []JoinKeyValue, dst *JoinProbeResult) (bool, error) {
	if len(keys) != 1 || keys[0].Kind != TypeNumber || !keys[0].IsInt {
		return false, nil
	}
	id := int(keys[0].Int64)
	if id < 0 || id >= len(p.docs) || len(p.docs[id]) == 0 {
		return false, nil
	}
	dst.AppendDocument(p.docs[id])
	return true, nil
}

func (p *zeroAllocIntPKProber) ProbeIndexInto(string, []JoinKeyValue, *JoinProbeResult) error {
	return nil
}

type zeroAllocIndexSource struct {
	outer *zeroAllocIntPKProber
	inner *zeroAllocIntPKProber
	third *zeroAllocIntPKProber
}

func (s *zeroAllocIndexSource) JoinProber(name string) (JoinKeyProber, bool) {
	switch name {
	case "outer_t":
		return s.outer, true
	case "inner_pk":
		return s.inner, true
	case "third_t":
		return s.third, true
	default:
		return nil, false
	}
}
