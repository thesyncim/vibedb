package query

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
)

type explainEnvelopeForJoinTest struct {
	Plan struct {
		Table string `json:"table"`
		Joins []struct {
			Table     string  `json:"table"`
			Type      string  `json:"type"`
			Algorithm string  `json:"algorithm"`
			BuildSide string  `json:"build_side"`
			KeyCount  int     `json:"key_count"`
			Cross     bool    `json:"cross"`
			Pairs     *uint64 `json:"pairs"`
			Keys      []struct {
				Left  string `json:"left"`
				Right string `json:"right"`
			} `json:"keys"`
		} `json:"joins"`
	} `json:"plan"`
}

func decodeExplainForJoinTest(t testing.TB, planJSON string) explainEnvelopeForJoinTest {
	t.Helper()
	var env explainEnvelopeForJoinTest
	if err := json.Unmarshal([]byte(planJSON), &env); err != nil {
		t.Fatalf("unmarshal EXPLAIN json: %v\n%s", err, planJSON)
	}
	return env
}

func buildJoinOptimizeTestDB(t testing.TB, hugeRows, midRows, tinyRows int) (*store.Database, func(string) (planner.JoinTableStats, bool)) {
	t.Helper()
	db := &store.Database{}

	create := func(name string, docs []string) {
		t.Helper()
		col, err := db.CreateTable(name, store.Options{ChunkDocuments: 32})
		if err != nil {
			t.Fatalf("CreateTable(%q): %v", name, err)
		}
		for i, doc := range docs {
			if _, err := col.Put(fmt.Appendf(nil, "%s-%05d", name, i), []byte(doc)); err != nil {
				t.Fatalf("Put(%q, %d): %v", name, i, err)
			}
		}
	}

	tinyDocs := make([]string, 0, tinyRows)
	for i := 0; i < tinyRows; i++ {
		tinyDocs = append(tinyDocs, fmt.Sprintf(
			`{"id":%d,"a":%d,"b":"g%d","label":"t%02d"}`,
			i, i, i%3, i,
		))
	}
	create("tiny", tinyDocs)

	midDocs := make([]string, 0, midRows)
	for i := 0; i < midRows; i++ {
		midDocs = append(midDocs, fmt.Sprintf(
			`{"id":%d,"t_id":%d,"tag":"m%02d"}`,
			i, i%tinyRows, i,
		))
	}
	create("mid", midDocs)

	hugeDocs := make([]string, 0, hugeRows)
	for i := 0; i < hugeRows; i++ {
		switch {
		case i%97 == 0:
			// Include NULL join key to verify SQL NULL non-matching semantics.
			hugeDocs = append(hugeDocs, fmt.Sprintf(
				`{"id":%d,"t_id":null,"m_id":null,"a":null,"b":"g0","val":%d}`,
				i, i,
			))
		case i == 1:
			// Escaped string and float-formatted integer for exact equality parity.
			hugeDocs = append(hugeDocs, fmt.Sprintf(
				`{"id":%d,"t_id":1.0,"m_id":1,"a":1.0,"b":"\u00671","val":%d}`,
				i, i,
			))
		default:
			hugeDocs = append(hugeDocs, fmt.Sprintf(
				`{"id":%d,"t_id":%d,"m_id":%d,"a":%d,"b":"g%d","val":%d}`,
				i, i%tinyRows, i%midRows, i%(tinyRows*4), i%3, i,
			))
		}
	}
	create("huge", hugeDocs)

	extraDocs := []string{
		`{"id":1,"h_id":1,"t_id":1,"note":"hit1"}`,
		`{"id":2,"h_id":2,"t_id":2,"note":"hit2"}`,
	}
	create("extra", extraDocs)

	statsMap := map[string]planner.JoinTableStats{
		"tiny": {
			RowCount: uint64(tinyRows),
			Analyzed: true,
			Columns: []planner.JoinColumnStats{
				{Name: "a", NonNullCount: uint64(tinyRows), DistinctEstimate: uint64(tinyRows)},
				{Name: "b", NonNullCount: uint64(tinyRows), DistinctEstimate: 3},
				{Name: "id", NonNullCount: uint64(tinyRows), DistinctEstimate: uint64(tinyRows)},
			},
		},
		"mid": {
			RowCount: uint64(midRows),
			Analyzed: true,
			Columns: []planner.JoinColumnStats{
				{Name: "id", NonNullCount: uint64(midRows), DistinctEstimate: uint64(midRows)},
				{Name: "t_id", NonNullCount: uint64(midRows), DistinctEstimate: uint64(tinyRows)},
			},
		},
		"huge": {
			RowCount: uint64(hugeRows),
			Analyzed: true,
			Columns: []planner.JoinColumnStats{
				{Name: "a", NonNullCount: uint64(hugeRows), DistinctEstimate: uint64(tinyRows * 4)},
				{Name: "b", NonNullCount: uint64(hugeRows), DistinctEstimate: 3},
				{Name: "id", NonNullCount: uint64(hugeRows), DistinctEstimate: uint64(hugeRows)},
				{Name: "m_id", NonNullCount: uint64(hugeRows), DistinctEstimate: uint64(midRows)},
				{Name: "t_id", NonNullCount: uint64(hugeRows), DistinctEstimate: uint64(tinyRows)},
			},
		},
		"extra": {
			RowCount: uint64(len(extraDocs)),
			Analyzed: true,
			Columns: []planner.JoinColumnStats{
				{Name: "h_id", NonNullCount: 2, DistinctEstimate: 2},
				{Name: "id", NonNullCount: 2, DistinctEstimate: 2},
				{Name: "t_id", NonNullCount: 2, DistinctEstimate: 2},
			},
		},
	}
	resolve := func(name string) (planner.JoinTableStats, bool) {
		st, ok := statsMap[name]
		return st, ok
	}
	return db, resolve
}

func runSQLRows(t *testing.T, snap store.DatabaseSnapshot, stmt *Statement) ([]string, ExecStats) {
	t.Helper()
	var e Exec
	cur, err := stmt.RunInto(&e, FromDatabase(snap, stmt.Table()), nil)
	if err != nil {
		t.Fatalf("RunInto: %v", err)
	}
	rows := make([]string, 0, e.Result.RowCount)
	cols := len(stmt.Columns())
	for cur.Next() {
		cells := make([]string, cols)
		for c := 0; c < cols; c++ {
			cells[c] = string(cur.Cell(c).JSON())
		}
		rows = append(rows, strings.Join(cells, ","))
	}
	return rows, e.Stats
}

func TestJoinOptimizeCompositeTwoWayBuildSideAndExplain(t *testing.T) {
	const hugeRows, midRows, tinyRows = 400, 25, 10
	db, resolve := buildJoinOptimizeTestDB(t, hugeRows, midRows, tinyRows)
	snap := db.Snapshot()

	for _, tc := range []struct {
		name          string
		sql           string
		wantBuildSide string
		wantRightColl string
	}{
		{
			name:          "huge_JOIN_tiny_composite",
			sql:           `SELECT h.id, t.label FROM huge h JOIN tiny t ON h.a = t.a AND h.b = t.b ORDER BY h.id`,
			wantBuildSide: "right",
			wantRightColl: "tiny",
		},
		{
			name:          "tiny_JOIN_huge_composite",
			sql:           `SELECT h.id, t.label FROM tiny t JOIN huge h ON t.a = h.a AND t.b = h.b ORDER BY h.id`,
			wantBuildSide: "left",
			wantRightColl: "huge",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unopt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			wantRows, _ := runSQLRows(t, snap, unopt)
			if len(wantRows) == 0 {
				t.Fatal("expected non-empty join result")
			}

			opt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if err := opt.OptimizeJoins(resolve); err != nil {
				t.Fatal(err)
			}

			// EXPLAIN BEFORE execution must already report build_side accurately!
			planJSON, err := opt.Explain()
			if err != nil {
				t.Fatal(err)
			}
			env := decodeExplainForJoinTest(t, planJSON)
			if len(env.Plan.Joins) != 1 {
				t.Fatalf("EXPLAIN joins = %d, want 1\n%s", len(env.Plan.Joins), planJSON)
			}
			j0 := env.Plan.Joins[0]
			if j0.Algorithm != "composite-hash" || j0.KeyCount != 2 ||
				j0.Table != tc.wantRightColl || j0.BuildSide != tc.wantBuildSide {
				t.Fatalf("EXPLAIN join = %+v, want algo=composite-hash keys=2 coll=%q build_side=%q\n%s",
					j0, tc.wantRightColl, tc.wantBuildSide, planJSON)
			}

			gotRows, stats := runSQLRows(t, snap, opt)
			if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
				t.Fatalf("row mismatch:\n got (%d): %v\nwant (%d): %v", len(gotRows), gotRows[:min(5, len(gotRows))], len(wantRows), wantRows[:min(5, len(wantRows))])
			}
			if stats.JoinBuilds != 1 || stats.JoinBuildRows != tinyRows {
				t.Fatalf("runtime join stats = %+v, want JoinBuilds=1 JoinBuildRows=%d (built on tiny)", stats, tinyRows)
			}
		})
	}
}

func TestJoinOptimizeCommaStyleInnerJoins(t *testing.T) {
	const hugeRows, midRows, tinyRows = 400, 25, 10
	db, resolve := buildJoinOptimizeTestDB(t, hugeRows, midRows, tinyRows)
	snap := db.Snapshot()

	t.Run("two_way_huge_comma_tiny", func(t *testing.T) {
		sqlText := `SELECT h.id, t.label FROM huge h, tiny t WHERE h.t_id = t.id ORDER BY h.id`
		unopt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, unoptStats := runSQLRows(t, snap, unopt)
		if unoptStats.JoinBuilds != 0 || unoptStats.JoinPairs != hugeRows*tinyRows {
			t.Fatalf("expected unoptimized cross baseline, got %+v", unoptStats)
		}

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}

		planJSON, err := opt.Explain()
		if err != nil {
			t.Fatal(err)
		}
		env := decodeExplainForJoinTest(t, planJSON)
		if len(env.Plan.Joins) != 1 {
			t.Fatalf("EXPLAIN joins = %d, want 1\n%s", len(env.Plan.Joins), planJSON)
		}
		j0 := env.Plan.Joins[0]
		if j0.Algorithm != "composite-hash" || j0.Type != "inner" || j0.Cross ||
			j0.KeyCount != 1 || j0.BuildSide != "right" {
			t.Fatalf("EXPLAIN join = %+v, want composite-hash inner build_side=right\n%s", j0, planJSON)
		}

		gotRows, optStats := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("row mismatch: got %d rows, want %d rows", len(gotRows), len(wantRows))
		}
		if optStats.JoinBuilds != 1 || optStats.JoinBuildRows != tinyRows || optStats.JoinPairs >= unoptStats.JoinPairs/4 {
			t.Fatalf("optimized comma join stats = %+v, want JoinBuilds=1 JoinBuildRows=%d and far fewer pairs than %d",
				optStats, tinyRows, unoptStats.JoinPairs)
		}
	})

	t.Run("two_way_tiny_comma_huge_reversed_where", func(t *testing.T) {
		sqlText := `SELECT h.id, t.label FROM tiny t, huge h WHERE h.t_id = t.id ORDER BY h.id`
		unopt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, _ := runSQLRows(t, snap, unopt)

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}
		planJSON, err := opt.Explain()
		if err != nil {
			t.Fatal(err)
		}
		env := decodeExplainForJoinTest(t, planJSON)
		if len(env.Plan.Joins) != 1 || env.Plan.Joins[0].Algorithm != "composite-hash" ||
			env.Plan.Joins[0].BuildSide != "left" {
			t.Fatalf("EXPLAIN tiny,huge = %+v, want composite-hash build_side=left\n%s", env.Plan.Joins, planJSON)
		}
		gotRows, optStats := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("row mismatch")
		}
		if optStats.JoinBuilds != 1 || optStats.JoinBuildRows != tinyRows {
			t.Fatalf("stats = %+v, want JoinBuilds=1 JoinBuildRows=%d", optStats, tinyRows)
		}
	})

	t.Run("two_way_comma_composite_keys", func(t *testing.T) {
		sqlText := `SELECT h.id, t.label FROM huge h, tiny t WHERE h.a = t.a AND h.b = t.b ORDER BY h.id`
		unopt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, _ := runSQLRows(t, snap, unopt)

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}
		planJSON, err := opt.Explain()
		if err != nil {
			t.Fatal(err)
		}
		env := decodeExplainForJoinTest(t, planJSON)
		if len(env.Plan.Joins) != 1 || env.Plan.Joins[0].Algorithm != "composite-hash" ||
			env.Plan.Joins[0].KeyCount != 2 || env.Plan.Joins[0].BuildSide != "right" {
			t.Fatalf("EXPLAIN composite comma = %+v\n%s", env.Plan.Joins, planJSON)
		}
		gotRows, optStats := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("row mismatch")
		}
		if optStats.JoinBuilds != 1 || optStats.JoinBuildRows != tinyRows {
			t.Fatalf("stats = %+v, want JoinBuilds=1 JoinBuildRows=%d", optStats, tinyRows)
		}
	})

	t.Run("three_way_comma_reordered", func(t *testing.T) {
		sqlText := `SELECT h.id, m.tag, t.label FROM huge h, mid m, tiny t WHERE h.m_id = m.id AND m.t_id = t.id ORDER BY h.id`
		// Compare against explicit INNER JOIN ground truth (avoiding 400*25*10 = 100k unopt cross).
		truth, err := PrepareStatement(`SELECT h.id, m.tag, t.label FROM huge h JOIN mid m ON h.m_id = m.id JOIN tiny t ON m.t_id = t.id ORDER BY h.id`)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, _ := runSQLRows(t, snap, truth)

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}
		planJSON, err := opt.Explain()
		if err != nil {
			t.Fatal(err)
		}
		env := decodeExplainForJoinTest(t, planJSON)
		if len(env.Plan.Joins) != 2 ||
			env.Plan.Joins[0].Algorithm != "composite-hash" ||
			env.Plan.Joins[1].Algorithm != "composite-hash" ||
			env.Plan.Joins[1].Table != "huge" {
			t.Fatalf("EXPLAIN 3-way comma = %+v, want reordered hash joins with huge last\n%s", env.Plan.Joins, planJSON)
		}
		gotRows, optStats := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("3-way comma row mismatch: got %d rows, want %d rows", len(gotRows), len(wantRows))
		}
		if optStats.JoinBuilds != 2 {
			t.Fatalf("expected 2 hash builds, got %+v", optStats)
		}
	})

	t.Run("cross_before_left_join_barrier", func(t *testing.T) {
		sqlText := `SELECT h.id, t.label, e.note FROM huge h CROSS JOIN tiny t LEFT JOIN extra e ON h.id = e.h_id WHERE h.t_id = t.id ORDER BY h.id`
		unopt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, _ := runSQLRows(t, snap, unopt)

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}
		planJSON, err := opt.Explain()
		if err != nil {
			t.Fatal(err)
		}
		env := decodeExplainForJoinTest(t, planJSON)
		if len(env.Plan.Joins) != 2 ||
			env.Plan.Joins[0].Algorithm != "composite-hash" ||
			env.Plan.Joins[1].Type != "left" {
			t.Fatalf("EXPLAIN comma+LEFT = %+v\n%s", env.Plan.Joins, planJSON)
		}
		gotRows, _ := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("comma+LEFT row mismatch")
		}
	})

	t.Run("outer_join_before_comma_not_reordered", func(t *testing.T) {
		sqlText := `SELECT t.id, e.note, m.tag FROM tiny t LEFT JOIN extra e ON t.id = e.t_id, mid m WHERE m.t_id = t.id ORDER BY t.id, m.id`
		unopt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, _ := runSQLRows(t, snap, unopt)

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}
		if opt.relationJoin().execPlan != nil {
			t.Fatal("must not optimize prefix starting with LEFT JOIN barrier")
		}
		gotRows, _ := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("LEFT+comma row mismatch")
		}
	})

	t.Run("or_not_and_pure_cross_stay_cross", func(t *testing.T) {
		for _, sqlText := range []string{
			`SELECT t.id, m.id FROM tiny t, mid m WHERE t.id = m.t_id OR t.id = 0 ORDER BY t.id, m.id`,
			`SELECT t.id, m.id FROM tiny t, mid m WHERE NOT (t.id = m.t_id) ORDER BY t.id, m.id`,
			`SELECT t.id, m.id FROM tiny t, mid m ORDER BY t.id, m.id`,
		} {
			unopt, err := PrepareStatement(sqlText)
			if err != nil {
				t.Fatal(err)
			}
			wantRows, _ := runSQLRows(t, snap, unopt)

			opt, err := PrepareStatement(sqlText)
			if err != nil {
				t.Fatal(err)
			}
			if err := opt.OptimizeJoins(resolve); err != nil {
				t.Fatal(err)
			}
			if opt.relationJoin().execPlan != nil {
				t.Fatalf("%q: unexpected execPlan installed for non-conjunctive/pure cross join", sqlText)
			}
			gotRows, _ := runSQLRows(t, snap, opt)
			if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
				t.Fatalf("%q: row mismatch", sqlText)
			}
		}
	})

	t.Run("mixed_comma_and_trailing_true_cross", func(t *testing.T) {
		sqlText := `SELECT h.id, t.label, e.note FROM huge h, tiny t, extra e WHERE h.t_id = t.id ORDER BY h.id, e.id`
		truth, err := PrepareStatement(`SELECT h.id, t.label, e.note FROM huge h JOIN tiny t ON h.t_id = t.id CROSS JOIN extra e ORDER BY h.id, e.id`)
		if err != nil {
			t.Fatal(err)
		}
		wantRows, _ := runSQLRows(t, snap, truth)

		opt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		if err := opt.OptimizeJoins(resolve); err != nil {
			t.Fatal(err)
		}
		planJSON, err := opt.Explain()
		if err != nil {
			t.Fatal(err)
		}
		env := decodeExplainForJoinTest(t, planJSON)
		hashStages, crossStages := 0, 0
		for _, j := range env.Plan.Joins {
			switch j.Algorithm {
			case "composite-hash":
				hashStages++
			case "nested-loop-cross":
				if j.Cross {
					crossStages++
				}
			}
		}
		if len(env.Plan.Joins) != 2 || hashStages != 1 || crossStages != 1 {
			t.Fatalf("EXPLAIN mixed+cross = %+v, want 1 composite-hash + 1 nested-loop-cross\n%s", env.Plan.Joins, planJSON)
		}
		gotRows, optStats := runSQLRows(t, snap, opt)
		if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
			t.Fatalf("mixed+cross row mismatch")
		}
		if optStats.JoinBuilds != 1 || optStats.JoinPairs >= hugeRows*tinyRows {
			t.Fatalf("mixed+cross stats = %+v, want 1 hash build and far fewer pairs than %d", optStats, hugeRows*tinyRows)
		}
	})
}

func TestJoinOptimizeExplainBuildRightWhenNotReordered(t *testing.T) {
	const hugeRows, midRows, tinyRows = 400, 25, 5
	db, resolve := buildJoinOptimizeTestDB(t, hugeRows, midRows, tinyRows)
	snap := db.Snapshot()

	// Authored order [tiny(5), mid(25), huge(400)] is ALREADY optimal (!plan.Reordered),
	// yet stage 0 builds on left (tiny 5 < mid 25) and stage 1 builds on left
	// ((tiny x mid) ~25 < huge 400). EXPLAIN must report ["left", "left"]!
	sqlText := `
		SELECT t.label, m.tag, h.id
		FROM tiny t
		INNER JOIN mid m ON t.id = m.t_id
		INNER JOIN huge h ON m.id = h.m_id
		ORDER BY h.id`

	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	if err := stmt.OptimizeJoins(resolve); err != nil {
		t.Fatal(err)
	}
	j := stmt.relationJoin()
	if j == nil || j.execPlan == nil {
		t.Fatal("expected execPlan with buildRight populated even when !plan.Reordered")
	}
	if len(j.execPlan.stages) != 0 {
		t.Fatalf("expected nil/empty synthesized stages when authored order is unchanged, got %d", len(j.execPlan.stages))
	}

	planJSON, err := stmt.Explain()
	if err != nil {
		t.Fatal(err)
	}
	env := decodeExplainForJoinTest(t, planJSON)
	if len(env.Plan.Joins) != 2 {
		t.Fatalf("EXPLAIN joins = %d, want 2\n%s", len(env.Plan.Joins), planJSON)
	}
	if env.Plan.Joins[0].BuildSide != "left" || env.Plan.Joins[1].BuildSide != "left" {
		t.Fatalf("EXPLAIN non-reordered build_side = [%s, %s], want [left, left]\n%s",
			env.Plan.Joins[0].BuildSide, env.Plan.Joins[1].BuildSide, planJSON)
	}

	// Verify execution parity too.
	unopt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	wantRows, _ := runSQLRows(t, snap, unopt)
	gotRows, stats := runSQLRows(t, snap, stmt)
	if strings.Join(gotRows, "\n") != strings.Join(wantRows, "\n") {
		t.Fatal("row mismatch on non-reordered 3-way join")
	}
	if stats.JoinBuilds != 2 || stats.JoinBuildRows != uint64(tinyRows+midRows) {
		t.Fatalf("stats = %+v, want JoinBuilds=2 JoinBuildRows=%d", stats, tinyRows+midRows)
	}
}

func TestJoinOptimizeConcurrentRace(t *testing.T) {
	db, resolve := buildJoinOptimizeTestDB(t, 200, 20, 8)
	snap := db.Snapshot()

	queries := []string{
		`SELECT h.id, t.label FROM huge h, tiny t WHERE h.t_id = t.id ORDER BY h.id`,
		`SELECT h.id, t.label FROM huge h JOIN tiny t ON h.a = t.a AND h.b = t.b ORDER BY h.id`,
		`SELECT h.id, t.label FROM tiny t JOIN huge h ON t.a = h.a AND t.b = h.b ORDER BY h.id`,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(queries)*4)
	for _, q := range queries {
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(sqlText string) {
				defer wg.Done()
				stmt, err := PrepareStatement(sqlText)
				if err != nil {
					errCh <- err
					return
				}
				if err := stmt.OptimizeJoins(resolve); err != nil {
					errCh <- err
					return
				}
				var e Exec
				for iter := 0; iter < 10; iter++ {
					cur, err := stmt.RunInto(&e, FromDatabase(snap, stmt.Table()), nil)
					if err != nil {
						errCh <- err
						return
					}
					for cur.Next() {
					}
					if e.Stats.JoinBuilds != 1 || e.Stats.JoinBuildRows != 8 {
						errCh <- fmt.Errorf("%q: stats=%+v", sqlText, e.Stats)
						return
					}
				}
			}(q)
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkJoinOptimizeCommaStyle(b *testing.B) {
	const hugeRows, midRows, tinyRows = 1500, 50, 20
	db, resolve := buildJoinOptimizeTestDB(b, hugeRows, midRows, tinyRows)
	snap := db.Snapshot()
	sqlText := `SELECT h.id, t.label FROM huge h, tiny t WHERE h.t_id = t.id`

	b.Run("Unoptimized_NestedLoopCross", func(b *testing.B) {
		stmt, err := PrepareStatement(sqlText)
		if err != nil {
			b.Fatal(err)
		}
		e := Exec{Options: ExecOptions{MemoryBytes: 128 << 20}}
		src := FromDatabase(snap, stmt.Table())
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cur, err := stmt.RunInto(&e, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
		b.ReportMetric(float64(e.Stats.JoinPairs), "pairs/op")
		b.ReportMetric(float64(e.Stats.JoinBuildRows), "build_rows/op")
	})

	b.Run("Optimized_CompositeHashBuildTiny", func(b *testing.B) {
		stmt, err := PrepareStatement(sqlText)
		if err != nil {
			b.Fatal(err)
		}
		if err := stmt.OptimizeJoins(resolve); err != nil {
			b.Fatal(err)
		}
		e := Exec{Options: ExecOptions{MemoryBytes: 128 << 20}}
		src := FromDatabase(snap, stmt.Table())
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cur, err := stmt.RunInto(&e, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
		}
		b.ReportMetric(float64(e.Stats.JoinPairs), "pairs/op")
		b.ReportMetric(float64(e.Stats.JoinBuildRows), "build_rows/op")
	})
}

func BenchmarkJoinOptimizeCompositeTwoWay(b *testing.B) {
	const hugeRows, midRows, tinyRows = 4000, 50, 20
	db, resolve := buildJoinOptimizeTestDB(b, hugeRows, midRows, tinyRows)
	snap := db.Snapshot()

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"huge_JOIN_tiny_composite", `SELECT h.id, t.label FROM huge h JOIN tiny t ON h.a = t.a AND h.b = t.b`},
		{"tiny_JOIN_huge_composite", `SELECT h.id, t.label FROM tiny t JOIN huge h ON t.a = h.a AND t.b = h.b`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			if err := stmt.OptimizeJoins(resolve); err != nil {
				b.Fatal(err)
			}
			var e Exec
			src := FromDatabase(snap, stmt.Table())
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cur, err := stmt.RunInto(&e, src, nil)
				if err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
			}
			b.ReportMetric(float64(e.Stats.JoinBuildRows), "build_rows/op")
		})
	}
}

func TestOptimizeJoinsWithFilterStatusAndIdempotency(t *testing.T) {
	t.Run("two_way_preFiltered_avoids_double_discounting_and_is_idempotent", func(t *testing.T) {
		// skewed_big has 9000 post-filter rows (shard already applied status = 'open'),
		// while other_small has 2000 unfiltered rows. Without preFiltered=true,
		// applying status NDV=100 (sel=0.01) a second time would misestimate
		// skewed_big as 90 rows (< 2000) and wrongly swap skewed_big onto the
		// hash build side!
		sqlText := `SELECT a.id, b.name FROM skewed_big a INNER JOIN other_small b ON a.b_id = b.id WHERE a.status = 'open'`
		parsed, err := sqlast.Parse(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := PrepareParsedStatementWithParameterTypes(sqlText, parsed, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		resolve := func(preFiltered bool) func(string) (planner.JoinTableStats, bool, bool) {
			return func(table string) (planner.JoinTableStats, bool, bool) {
				switch table {
				case "skewed_big":
					return planner.JoinTableStats{
						RowCount: 9000,
						Analyzed: true,
						Columns: []planner.JoinColumnStats{
							{Name: "b_id", NonNullCount: 9000, DistinctEstimate: 2000},
							{Name: "status", NonNullCount: 9000, DistinctEstimate: 100},
						},
					}, preFiltered, true
				case "other_small":
					return planner.JoinTableStats{
						RowCount: 2000,
						Analyzed: true,
						Columns: []planner.JoinColumnStats{
							{Name: "id", NonNullCount: 2000, DistinctEstimate: 2000},
						},
					}, false, true
				default:
					return planner.JoinTableStats{}, false, false
				}
			}
		}

		build := func() string {
			t.Helper()
			planJSON, err := stmt.Explain()
			if err != nil {
				t.Fatal(err)
			}
			join := decodeExplainForJoinTest(t, planJSON).Plan.Joins[0]
			return join.Table + " " + join.BuildSide
		}
		for _, step := range []struct {
			preFiltered bool
			want        string
		}{
			{true, "other_small right"},
			{false, "other_small left"},
			{false, "other_small left"},
		} {
			if err := stmt.OptimizeJoinsWithFilterStatus(resolve(step.preFiltered)); err != nil {
				t.Fatal(err)
			}
			if got := build(); got != step.want {
				t.Fatalf("with preFiltered=%v: build = %q, want %q", step.preFiltered, got, step.want)
			}
		}
	})

	t.Run("three_way_reorders_and_resets_cleanly", func(t *testing.T) {
		sqlText := `SELECT f.id, d.label, g.name FROM fact f INNER JOIN dim d ON f.dim_id = d.id INNER JOIN grp g ON d.grp_id = g.id`
		parsed, err := sqlast.Parse(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := PrepareParsedStatementWithParameterTypes(sqlText, parsed, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()

		if err := stmt.OptimizeJoins(func(table string) (planner.JoinTableStats, bool) {
			switch table {
			case "fact":
				return planner.JoinTableStats{RowCount: 10000}, true
			case "dim":
				return planner.JoinTableStats{RowCount: 100}, true
			case "grp":
				return planner.JoinTableStats{RowCount: 5}, true
			default:
				return planner.JoinTableStats{}, false
			}
		}); err != nil {
			t.Fatal(err)
		}
		rj := stmt.relationJoin()
		if rj == nil || rj.execPlan == nil {
			t.Fatal("expected reordered relationJoin execPlan")
		}
		// Order should join dim (1) and grp (2) before fact (0).
		gotOrder := append([]int{rj.execPlan.firstOperand}, rj.execPlan.rightOperand...)
		if gotOrder[len(gotOrder)-1] != 0 {
			t.Fatalf("expected fact (0) joined last, got order %v", gotOrder)
		}
		firstPlan := rj.execPlan

		// Calling again with identical stats reuses the existing execPlan pointer.
		if err := stmt.OptimizeJoins(func(table string) (planner.JoinTableStats, bool) {
			switch table {
			case "fact":
				return planner.JoinTableStats{RowCount: 10000}, true
			case "dim":
				return planner.JoinTableStats{RowCount: 100}, true
			case "grp":
				return planner.JoinTableStats{RowCount: 5}, true
			default:
				return planner.JoinTableStats{}, false
			}
		}); err != nil {
			t.Fatal(err)
		}
		if rj.execPlan != firstPlan {
			t.Fatal("expected idempotent OptimizeJoins to reuse existing execPlan")
		}

		// Calling with stats that match authored order clears synthesized stages
		// while retaining buildRight EXPLAIN metadata.
		if err := stmt.OptimizeJoins(func(table string) (planner.JoinTableStats, bool) {
			switch table {
			case "fact":
				return planner.JoinTableStats{RowCount: 5}, true
			case "dim":
				return planner.JoinTableStats{RowCount: 100}, true
			case "grp":
				return planner.JoinTableStats{RowCount: 10000}, true
			default:
				return planner.JoinTableStats{}, false
			}
		}); err != nil {
			t.Fatal(err)
		}
		if rj.execPlan == nil || len(rj.execPlan.stages) != 0 || rj.execPlan.firstOperand != 0 {
			t.Fatalf("expected authored-order execPlan with empty stages, got %+v", rj.execPlan)
		}

		// Verify Explain works cleanly after reordering and resetting.
		exp, err := stmt.Explain()
		if err != nil || !strings.Contains(exp, "fact") {
			t.Fatalf("Explain failed: err=%v exp=%s", err, exp)
		}
		if !slices.Equal(stmt.Columns(), []string{"id", "d.label", "g.name"}) {
			t.Fatalf("Columns() = %v, want [id d.label g.name]", stmt.Columns())
		}
	})
}

func TestINLJEstimateUsesAnalyzedNDV(t *testing.T) {
	sqlText := `SELECT r.room_id, r.kind FROM rooms r JOIN room_members m ON r.tenant_id = m.tenant_id AND r.room_id = m.room_id WHERE r.tenant_id = 1 AND m.user_id = 1 AND r.deleted_at = 0`
	parsed, err := sqlast.Parse(sqlText)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := PrepareParsedStatementWithParameterTypes(sqlText, parsed, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	stmt.proveJoinDomains(func(_, _ string) SQLPathDomain { return SQLPathDomainNumeric })
	resolve := func(analyzed bool) func(string) (JoinTableIndexMeta, bool) {
		return func(table string) (JoinTableIndexMeta, bool) {
			switch table {
			case "rooms":
				return JoinTableIndexMeta{
					RowCount: 5000,
					Indexes: []JoinIndexInfo{
						{Primary: true, Unique: true, ColumnCount: 2, Columns: [8]string{"/tenant_id", "/room_id"}},
						{Name: "idx_rooms", Prefixable: true, ColumnCount: 3, Columns: [8]string{"/tenant_id", "/deleted_at", "/room_id"}},
					},
					Stats: planner.JoinTableStats{
						RowCount: 5000,
						Analyzed: analyzed,
						Columns: []planner.JoinColumnStats{
							{Name: "tenant_id", NonNullCount: 5000, DistinctEstimate: 2},
							{Name: "deleted_at", NonNullCount: 5000, DistinctEstimate: 1},
							{Name: "room_id", NonNullCount: 5000, DistinctEstimate: 5000},
						},
					},
				}, true
			case "room_members":
				return JoinTableIndexMeta{
					RowCount: 25000,
					Indexes: []JoinIndexInfo{
						{Primary: true, Unique: true, ColumnCount: 3, Columns: [8]string{"/tenant_id", "/room_id", "/user_id"}},
						{Name: "idx_rm", Prefixable: true, ColumnCount: 3, Columns: [8]string{"/tenant_id", "/user_id", "/room_id"}},
					},
					Stats: planner.JoinTableStats{
						RowCount: 25000,
						Analyzed: analyzed,
						Columns: []planner.JoinColumnStats{
							{Name: "tenant_id", NonNullCount: 25000, DistinctEstimate: 2},
							{Name: "user_id", NonNullCount: 25000, DistinctEstimate: 600},
							{Name: "room_id", NonNullCount: 25000, DistinctEstimate: 5000},
						},
					},
				}, true
			default:
				return JoinTableIndexMeta{}, false
			}
		}
	}

	// Without ANALYZE stats, fallback heuristic keeps rooms (100 < 500) as outer.
	if err := stmt.ConfigureJoinIndexes(resolve(false)); err != nil {
		t.Fatal(err)
	}
	if rj := stmt.relationJoin(); rj != nil && rj.execPlan != nil && rj.execPlan.firstOperand != 0 {
		t.Fatalf("without ANALYZE expected rooms (0) first, got operand %d", rj.execPlan.firstOperand)
	}

	// With ANALYZE NDV stats, room_members (~21 rows) beats rooms (~2500 rows) as outer.
	if err := stmt.ConfigureJoinIndexes(resolve(true)); err != nil {
		t.Fatal(err)
	}
	rj := stmt.relationJoin()
	if rj == nil || rj.execPlan == nil || rj.execPlan.firstOperand != 1 {
		t.Fatalf("with ANALYZE expected room_members (1) first, got execPlan=%+v", rj)
	}
}
