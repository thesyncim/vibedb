package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func TestFused3WayLeftPKHeapOrderingAndZeroAllocs(t *testing.T) {
	var fs inljFused3WayLeftPKState
	fs.plan = inljLeftPKPlan{
		bSortDesc: true,
		hasTie:    true,
		tieDesc:   false,
		limit:     3,
	}
	type cand struct {
		sortVal int64
		tie     string
	}
	cands := []cand{
		{sortVal: 100, tie: "ent-0005"},
		{sortVal: 300, tie: "ent-0009"},
		{sortVal: 300, tie: "ent-0002"},
		{sortVal: 200, tie: "ent-0001"},
		{sortVal: 300, tie: "ent-0001"},
		{sortVal: 50, tie: "ent-0000"},
	}
	pushAll := func() {
		fs.resetRun()
		for _, c := range cands {
			tb := []byte(c.tie)
			if fs.heapLen >= fs.plan.limit {
				root := &fs.heap[0]
				if !fs.better(c.sortVal, true, 0, tb, root.sortVal, root.tieStr, root.tieInt, root.tieBuf[:root.tieLen]) {
					continue
				}
			}
			var dst *inljLeftPKHeapEntry
			inserting := fs.heapLen < fs.plan.limit
			if inserting {
				if fs.heapLen >= len(fs.heap) {
					fs.heap = append(fs.heap, inljLeftPKHeapEntry{})
				}
				dst = &fs.heap[fs.heapLen]
			} else {
				dst = &fs.heap[0]
			}
			dst.sortVal = c.sortVal
			dst.tieStr = true
			dst.tieBuf = append(dst.tieBuf[:0], tb...)
			dst.tieLen = len(tb)
			if inserting {
				fs.heapLen++
				fs.siftUp(fs.heapLen - 1)
			} else {
				fs.siftDown(0)
			}
		}
	}
	pushAll()
	if fs.heapLen != 3 {
		t.Fatalf("heapLen = %d, want 3", fs.heapLen)
	}
	root := &fs.heap[0]
	if root.sortVal != 300 || string(root.tieBuf[:root.tieLen]) != "ent-0009" {
		t.Fatalf("heap root = (%d, %q), want (300, %q)", root.sortVal, string(root.tieBuf[:root.tieLen]), "ent-0009")
	}

	allocs := alloctest.PerRun(200, pushAll)
	if allocs != 0 {
		t.Fatalf("fused top-K heap warm allocs = %.2f, want 0.00", allocs)
	}
}

func TestFused3WayLeftPKCoalesceAndSlashHelpers(t *testing.T) {
	if got := trimSlash("/tenant_id"); got != "tenant_id" {
		t.Fatalf("trimSlash = %q, want tenant_id", got)
	}
	if got := trimSlash("tenant_id"); got != "tenant_id" {
		t.Fatalf("trimSlash = %q, want tenant_id", got)
	}
	for _, tc := range []struct {
		in   sqlast.CmpOp
		want sqlast.CmpOp
	}{
		{sqlast.OpGt, sqlast.OpLt},
		{sqlast.OpGe, sqlast.OpLe},
		{sqlast.OpLt, sqlast.OpGt},
		{sqlast.OpLe, sqlast.OpGe},
		{sqlast.OpEq, sqlast.OpEq},
	} {
		got, ok := reverseCmpOp(tc.in)
		if !ok || got != tc.want {
			t.Fatalf("reverseCmpOp(%v) = (%v, %v), want (%v, true)", tc.in, got, ok, tc.want)
		}
	}
	if _, ok := reverseCmpOp(sqlast.OpNe); ok {
		t.Fatal("reverseCmpOp(OpNe) unexpectedly accepted")
	}

	expr := &sqlast.ScalarExpr{
		Kind: sqlast.ScalarBinary,
		Op:   sqlast.ScalarCoalesce,
		Left: &sqlast.ScalarExpr{
			Kind: sqlast.ScalarPath,
			Path: &sqlast.PathExpr{
				Source:   2,
				Segments: []sqlast.Segment{{Key: "last_read_at"}},
			},
		},
		Right: &sqlast.ScalarExpr{
			Kind:  sqlast.ScalarLiteral,
			Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "999999999999999999999999999"},
		},
	}
	if _, _, _, ok := parseCoalesceInt64(expr); ok {
		t.Fatal("parseCoalesceInt64 accepted overflowing literal")
	}
	expr.Right.Value.Text = "0"
	src, key, def, ok := parseCoalesceInt64(expr)
	if !ok || src != 2 || key != "last_read_at" || def != 0 {
		t.Fatalf("parseCoalesceInt64 = (%d, %q, %d, %v), want (2, last_read_at, 0, true)", src, key, def, ok)
	}
}

func TestMaskGroupAggParityAndCoveredEqSkip(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_tenant_event", Paths: []string{"/tenant_id", "/event_id"}},
	})
	var keys, docs [][]byte
	for i := 0; i < 120; i++ {
		tenant := 1
		if i%5 == 0 {
			tenant = 2
		}
		ev := fmt.Sprintf("evt-%03d", i%12)
		kind := `"like"`
		if i%3 == 0 {
			kind = `"reply"`
		} else if i%7 == 0 {
			kind = `null`
		}
		score := i%10 + 1
		keys = append(keys, []byte(fmt.Sprintf("k-%04d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"tenant_id":%d,"event_id":%q,"kind":%s,"score":%d}`, tenant, ev, kind, score)))
	}
	putBatchBoth(t, indexed, plain, keys, docs)
	idxSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap.Close()
	plainSnap, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer plainSnap.Close()

	runSQLPairParity(t, idxSnap, plainSnap,
		`SELECT event_id, kind, COUNT(*) AS cnt, SUM(score) AS total_score
		 FROM annotations
		 WHERE tenant_id = 1 AND event_id IN ('evt-001','evt-002','evt-003','evt-004')
		 GROUP BY event_id, kind
		 ORDER BY total_score DESC, event_id ASC, kind ASC`)

	// Empty match set parity.
	runSQLPairParity(t, idxSnap, plainSnap,
		`SELECT event_id, kind, COUNT(*) AS cnt, SUM(score) AS total_score
		 FROM annotations
		 WHERE tenant_id = 9 AND event_id IN ('evt-001','evt-002')
		 GROUP BY event_id, kind
		 ORDER BY total_score DESC`)
}

func TestMaskSingleRowAggCoveredEqSkipParity(t *testing.T) {
	indexed, plain, _, _ := openDurablePairForCompoundTest(t, []store.IndexDefinition{
		{Name: "idx_tenant_account", Paths: []string{"/tenant_id", "/account_id", "/last_read_at"}},
	})
	var keys, docs [][]byte
	for i := 0; i < 200; i++ {
		tenant := 1
		if i%4 == 0 {
			tenant = 2
		}
		acct := fmt.Sprintf("acct-%02d", i%5)
		unread := i % 7
		keys = append(keys, []byte(fmt.Sprintf("r-%04d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"tenant_id":%d,"account_id":%q,"last_read_at":%d,"unread_count":%d}`, tenant, acct, 1000+i, unread)))
	}
	putBatchBoth(t, indexed, plain, keys, docs)
	idxSnap, err := indexed.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer idxSnap.Close()
	plainSnap, err := plain.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer plainSnap.Close()

	stmt, err := PrepareStatement(
		`SELECT COUNT(*) AS unread_entities, SUM(unread_count) AS total_unread
		 FROM read_markers
		 WHERE tenant_id = 1 AND account_id = 'acct-01' AND unread_count > 0`,
	)
	if err != nil {
		t.Fatal(err)
	}
	var eIdx, ePlain Exec
	if _, err := stmt.RunInto(&eIdx, FromFile(idxSnap), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := stmt.RunInto(&ePlain, FromFile(plainSnap), nil); err != nil {
		t.Fatal(err)
	}
	if resultKey(eIdx.Result) != resultKey(ePlain.Result) {
		t.Fatalf("single-row agg parity mismatch:\ngot:  %s\nwant: %s", resultKey(eIdx.Result), resultKey(ePlain.Result))
	}
	if len(eIdx.Workspace.storeCoveredEqCols) != 2 {
		t.Fatalf("storeCoveredEqCols = %q, want tenant_id and account_id", eIdx.Workspace.storeCoveredEqCols)
	}
	if len(eIdx.file.small.maskProjKeys) != 1 || eIdx.file.small.maskProjKeys[0] != "unread_count" {
		t.Fatalf("maskProjKeys = %v, want [unread_count]", eIdx.file.small.maskProjKeys)
	}

	// Verify 0.00 allocs/run warm on the direct query path.
	q := Select(Count(), Sum("unread_count")).
		Where(And(
			Cmp("tenant_id", Eq, 1),
			Cmp("account_id", Eq, "acct-01"),
			Cmp("unread_count", Gt, 0),
		))
	if err := q.RunInto(&eIdx, FromFile(idxSnap)); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(50, func() {
		if err := q.RunInto(&eIdx, FromFile(idxSnap)); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("single-row agg covered-eq warm allocs = %.2f, want 0.00", allocs)
	}
}
