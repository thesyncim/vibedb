package pgdiff

import (
	"context"
	"fmt"
	"time"
)

// PlanKnob represents a planner toggle executed inside a read-only transaction
// to verify Differential Query Plans (DQP): different execution plans must
// return identical query results.
type PlanKnob struct {
	Name string
	SQL  string
}

// DefaultPlanKnobs returns standard PostgreSQL planner toggle configurations.
func DefaultPlanKnobs() []PlanKnob {
	return []PlanKnob{
		{Name: "no_hashjoin", SQL: "SET LOCAL enable_hashjoin = off"},
		{Name: "no_mergejoin", SQL: "SET LOCAL enable_mergejoin = off"},
		{Name: "no_nestloop", SQL: "SET LOCAL enable_nestloop = off"},
		{Name: "no_seqscan", SQL: "SET LOCAL enable_seqscan = off"},
		{Name: "no_sort", SQL: "SET LOCAL enable_sort = off"},
		{Name: "no_hashagg", SQL: "SET LOCAL enable_hashagg = off"},
	}
}

// GenerateDQPQueries builds deterministic queries over the extended schema
// (prefix_p, prefix_c, prefix_r) covering GROUPING SETS, ROLLUP, CUBE,
// LATERAL joins, chained and recursive CTEs, window frames (ROWS/RANGE/GROUPS),
// JSONB operators/functions, and array operators/functions.
func GenerateDQPQueries(prefix string) []Statement {
	pTable := prefix + "_p"
	cTable := prefix + "_c"
	rTable := prefix + "_r"
	return []Statement{
		{
			SQL: fmt.Sprintf(
				"SELECT grp, active, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sval, GROUPING(grp, active) AS gmask "+
					"FROM %s GROUP BY GROUPING SETS ((grp), (active), ()) "+
					"ORDER BY gmask ASC, grp ASC NULLS LAST, active ASC NULLS LAST",
				pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT grp, active, COUNT(*) AS cnt, GROUPING(grp, active) AS gmask "+
					"FROM %s GROUP BY ROLLUP (grp, active) "+
					"ORDER BY gmask ASC, grp ASC NULLS LAST, active ASC NULLS LAST",
				pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT grp, active, COUNT(*) AS cnt, GROUPING(grp, active) AS gmask "+
					"FROM %s GROUP BY CUBE (grp, active) "+
					"ORDER BY gmask ASC, grp ASC NULLS LAST, active ASC NULLS LAST",
				pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT p.id, lat.cid, lat.score FROM %s p "+
					"LEFT JOIN LATERAL (SELECT c.id AS cid, c.score FROM %s c WHERE c.pid = p.id ORDER BY c.id ASC LIMIT 2) AS lat ON TRUE "+
					"ORDER BY p.id ASC, COALESCE(lat.cid, -1) ASC",
				pTable, cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"WITH gs AS (SELECT grp, COUNT(*) AS cnt FROM %s GROUP BY grp), "+
					"joined AS (SELECT p.id, p.grp, gs.cnt FROM %s p JOIN gs ON p.grp = gs.grp) "+
					"SELECT id, grp, cnt FROM joined ORDER BY id ASC",
				pTable, pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"WITH RECURSIVE tree AS ("+
					"SELECT id, parent_id, 0 AS depth FROM %s WHERE parent_id IS NULL "+
					"UNION ALL "+
					"SELECT p.id, p.parent_id, t.depth + 1 FROM %s p JOIN tree t ON p.parent_id = t.id WHERE t.depth < 8"+
					") SELECT id, depth FROM tree ORDER BY depth ASC, id ASC",
				pTable, pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT id, grp, val, "+
					"SUM(val) OVER (PARTITION BY grp ORDER BY id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS w_rows, "+
					"SUM(val) OVER (ORDER BY grp ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS w_range, "+
					"COUNT(*) OVER (ORDER BY grp ASC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS w_groups "+
					"FROM %s ORDER BY id ASC",
				pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT id, payload->>'k' AS k_text, jsonb_typeof(payload->'k') AS k_type, "+
					"(payload ? 'k') AS has_k, (payload @> '{\"k\":\"shared\"}'::jsonb) AS is_shared "+
					"FROM %s ORDER BY id ASC",
				pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT id, array_length(tags, 1) AS len, cardinality(tags) AS card, tags[1] AS first_elem, "+
					"(1 = ANY(tags)) AS has_one, (tags @> ARRAY[1]) AS contains_one "+
					"FROM %s ORDER BY id ASC",
				pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
		{
			SQL: fmt.Sprintf(
				"SELECT p.id, r.id AS rid FROM %s p LEFT JOIN %s r ON p.grp = r.grp "+
					"WHERE (p.payload ? 'k') OR (1 = ANY(p.tags)) "+
					"ORDER BY p.id ASC, COALESCE(r.id, -1) ASC",
				pTable, rTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		},
	}
}

// DQPViolation records a discrepancy between two query plans on the same engine.
type DQPViolation struct {
	Engine      string        `json:"engine"`
	Knob        string        `json:"knob"`
	SQL         string        `json:"sql"`
	Reason      string        `json:"reason"`
	Baseline    ResultSummary `json:"baseline"`
	Alternative ResultSummary `json:"alternative"`
}

// DQPReport summarizes a Differential Query Plans run.
type DQPReport struct {
	ChecksRun      int            `json:"checks_run"`
	ChecksPassed   int            `json:"checks_passed"`
	KnobsSkipped   []string       `json:"knobs_skipped,omitempty"`
	ViolationCount int            `json:"violation_count"`
	Violations     []DQPViolation `json:"violations,omitempty"`
}

// RunDQP compares each query's baseline result against alternative planner
// configurations executed inside BEGIN ... SET LOCAL ... ROLLBACK blocks.
// Engines that reject a SET LOCAL planner GUC (e.g. SQLSTATE 42704) are
// cleanly recorded under KnobsSkipped rather than reported as false bugs.
func RunDQP(
	ctx context.Context,
	client *Client,
	engine string,
	queries []Statement,
	knobs []PlanKnob,
	timeout time.Duration,
) (*DQPReport, error) {
	if len(knobs) == 0 {
		knobs = DefaultPlanKnobs()
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	report := &DQPReport{}
	skipped := make(map[string]bool)

	for _, q := range queries {
		if q.Kind != StmtQuery {
			continue
		}
		baseRes, err := execWithTimeout(ctx, timeout, client, q.SQL)
		if err != nil {
			return report, fmt.Errorf("dqp baseline transport error: %w", err)
		}
		if baseRes.Err != nil {
			continue
		}

		for _, knob := range knobs {
			if skipped[knob.Name] {
				continue
			}
			if _, err := execWithTimeout(ctx, timeout, client, "BEGIN"); err != nil {
				return report, fmt.Errorf("dqp begin error: %w", err)
			}
			setRes, err := execWithTimeout(ctx, timeout, client, knob.SQL)
			if err != nil {
				_, _ = execWithTimeout(ctx, timeout, client, "ROLLBACK")
				return report, fmt.Errorf("dqp set local transport error: %w", err)
			}
			if setRes.Err != nil {
				_, _ = execWithTimeout(ctx, timeout, client, "ROLLBACK")
				skipped[knob.Name] = true
				report.KnobsSkipped = append(report.KnobsSkipped, knob.Name)
				continue
			}
			altRes, err := execWithTimeout(ctx, timeout, client, q.SQL)
			_, _ = execWithTimeout(ctx, timeout, client, "ROLLBACK")
			if err != nil {
				return report, fmt.Errorf("dqp alt query transport error: %w", err)
			}

			report.ChecksRun++
			// Baseline runs in autocommit ('I') while alternative runs inside
			// BEGIN ... SET LOCAL ... ROLLBACK ('T'); compare query outputs only.
			baseNorm := baseRes
			altNorm := altRes
			altNorm.TxStatus = baseNorm.TxStatus
			comp := CompareResults(baseNorm, altNorm, q.Ordered)
			if !comp.Match {
				report.Violations = append(report.Violations, DQPViolation{
					Engine:      engine,
					Knob:        knob.Name,
					SQL:         q.SQL,
					Reason:      comp.Reason,
					Baseline:    summarizeResult(baseRes, comp.PGRows),
					Alternative: summarizeResult(altRes, comp.VibeRows),
				})
				continue
			}
			report.ChecksPassed++
		}
	}
	report.ViolationCount = len(report.Violations)
	return report, nil
}
