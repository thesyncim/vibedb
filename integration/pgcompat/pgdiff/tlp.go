package pgdiff

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// TLPMode identifies which SQLancer Ternary Logic Partitioning variant ran.
type TLPMode string

const (
	TLPWhere        TLPMode = "WHERE"
	TLPDistinct     TLPMode = "DISTINCT"
	TLPAggregate    TLPMode = "AGGREGATE_COUNT"
	TLPGroupingSets TLPMode = "GROUPING_SETS"
	TLPLateral      TLPMode = "LATERAL"
	TLPCTE          TLPMode = "CTE"
	TLPWindow       TLPMode = "WINDOW"
	TLPJSONB        TLPMode = "JSONB"
	TLPArray        TLPMode = "ARRAY"
)

// TLPViolation captures a self-consistency bug discovered by Ternary Logic Partitioning:
// Q(all) != Q(WHERE P) UNION ALL Q(WHERE NOT P) UNION ALL Q(WHERE P IS NULL).
type TLPViolation struct {
	Seed         uint64        `json:"seed"`
	Engine       string        `json:"engine"`
	Mode         TLPMode       `json:"mode"`
	Predicate    string        `json:"predicate"`
	OriginalSQL  string        `json:"original_sql"`
	PartitionSQL string        `json:"partition_sql"`
	Reason       string        `json:"reason"`
	Original     ResultSummary `json:"original"`
	Partitioned  ResultSummary `json:"partitioned"`
}

// Format returns a human-readable TLP violation summary.
func (v TLPViolation) Format() string {
	var b strings.Builder
	fmt.Fprintf(&b, "=== TLP VIOLATION (%s / %s) ===\n", v.Engine, v.Mode)
	fmt.Fprintf(&b, "Seed:        0x%016x\n", v.Seed)
	fmt.Fprintf(&b, "Predicate:   %s\n", v.Predicate)
	fmt.Fprintf(&b, "Original:    %s\n", v.OriginalSQL)
	fmt.Fprintf(&b, "Partitioned: %s\n", v.PartitionSQL)
	fmt.Fprintf(&b, "Reason:      %s\n", v.Reason)
	fmt.Fprintf(&b, "Original result:\n")
	writeResultSummary(&b, v.Original)
	fmt.Fprintf(&b, "Partitioned result:\n")
	writeResultSummary(&b, v.Partitioned)
	b.WriteString("=================================\n")
	return b.String()
}

// TLPReport summarizes a SQLancer TLP run.
type TLPReport struct {
	ChecksRun      int            `json:"checks_run"`
	ChecksPassed   int            `json:"checks_passed"`
	ChecksErrored  int            `json:"checks_errored"`
	ViolationCount int            `json:"violation_count"`
	Violations     []TLPViolation `json:"violations,omitempty"`
}

// TLPPredicates returns deterministic 3VL-rich predicates over the extended table
// columns (id, grp, val, amt, active, label, payload, tags, ts).
func GenerateTLPPredicates(seed uint64, count int) []string {
	if count <= 0 {
		count = 10
	}
	rng := rand.New(rand.NewPCG(seed^0x243f6a8885a308d3, seed^0x13198a2e03707344))
	atoms := []string{
		"val > 0",
		"val <= 10",
		"val = 0",
		"val IS NULL",
		"val IS NOT NULL",
		"grp IN (1, 2)",
		"grp NOT IN (1, NULL)",
		"amt > 0.0",
		"amt < 100.0",
		"active = TRUE",
		"active IS FALSE",
		"label = 'alpha'",
		"label = 'NULL'",
		"label LIKE 'a%'",
		"label IS DISTINCT FROM 'beta'",
		"val BETWEEN -1 AND 42",
		"(payload->>'k') = 'shared'",
		"(payload ? 'k')",
		"(payload @> '{\"k\":\"shared\"}'::jsonb)",
		"jsonb_typeof(payload->'k') = 'string'",
		"(1 = ANY(tags))",
		"(tags @> ARRAY[1])",
		"(tags && ARRAY[2,3])",
		"cardinality(tags) > 0",
		"ts > '2025-01-01T00:00:00Z'::timestamptz",
	}
	out := make([]string, 0, count)
	for i := 0; i < count; i++ {
		if i < 6 {
			out = append(out, atoms[rng.IntN(len(atoms))])
			continue
		}
		a := atoms[rng.IntN(len(atoms))]
		b := atoms[rng.IntN(len(atoms))]
		switch rng.IntN(3) {
		case 0:
			out = append(out, fmt.Sprintf("(%s) AND (%s)", a, b))
		case 1:
			out = append(out, fmt.Sprintf("(%s) OR (%s)", a, b))
		default:
			out = append(out, fmt.Sprintf("NOT (%s)", a))
		}
	}
	return out
}

// RunTLP executes SQLancer Ternary Logic Partitioning (WHERE, DISTINCT, COUNT)
// on an already-created and populated table (matching the extended schema) via client.
func RunTLP(
	ctx context.Context,
	client *Client,
	engine string,
	seed uint64,
	table string,
	cols string,
	predicates []string,
	timeout time.Duration,
) (*TLPReport, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	report := &TLPReport{}

	for idx, pred := range predicates {
		var mode TLPMode
		var origSQL, partSQL string
		switch idx % 3 {
		case 0:
			mode = TLPWhere
			origSQL = fmt.Sprintf("SELECT %s FROM %s", cols, table)
			partSQL = fmt.Sprintf(
				"SELECT %s FROM %s WHERE (%s) UNION ALL SELECT %s FROM %s WHERE NOT (%s) UNION ALL SELECT %s FROM %s WHERE (%s) IS NULL",
				cols, table, pred, cols, table, pred, cols, table, pred,
			)
		case 1:
			mode = TLPDistinct
			origSQL = fmt.Sprintf("SELECT DISTINCT grp, active FROM %s", table)
			partSQL = fmt.Sprintf(
				"SELECT DISTINCT grp, active FROM %s WHERE (%s) UNION SELECT DISTINCT grp, active FROM %s WHERE NOT (%s) UNION SELECT DISTINCT grp, active FROM %s WHERE (%s) IS NULL",
				table, pred, table, pred, table, pred,
			)
		default:
			mode = TLPAggregate
			origSQL = fmt.Sprintf("SELECT COUNT(*) FROM %s", table)
			partSQL = fmt.Sprintf(
				"SELECT (SELECT COUNT(*) FROM %s WHERE (%s)) + (SELECT COUNT(*) FROM %s WHERE NOT (%s)) + (SELECT COUNT(*) FROM %s WHERE (%s) IS NULL)",
				table, pred, table, pred, table, pred,
			)
		}

		origRes, err := execWithTimeout(ctx, timeout, client, origSQL)
		if err != nil {
			return report, fmt.Errorf("tlp %s original transport error: %w", mode, err)
		}
		partRes, err := execWithTimeout(ctx, timeout, client, partSQL)
		if err != nil {
			return report, fmt.Errorf("tlp %s partition transport error: %w", mode, err)
		}
		report.ChecksRun++

		if origRes.Err != nil || partRes.Err != nil {
			if origRes.Err != nil && partRes.Err != nil && origRes.Err.Code == partRes.Err.Code {
				report.ChecksErrored++
				continue
			}
			report.Violations = append(report.Violations, TLPViolation{
				Seed:         seed,
				Engine:       engine,
				Mode:         mode,
				Predicate:    pred,
				OriginalSQL:  origSQL,
				PartitionSQL: partSQL,
				Reason:       "error mismatch between original and TLP-partitioned query",
				Original:     summarizeResult(origRes, nil),
				Partitioned:  summarizeResult(partRes, nil),
			})
			continue
		}

		// Compare rows as multisets (bags), normalizing column metadata/command tag.
		origNorm := origRes
		partNorm := partRes
		origNorm.CommandTag = "TLP"
		partNorm.CommandTag = "TLP"
		comp := CompareResults(origNorm, partNorm, false)
		if !comp.Match {
			report.Violations = append(report.Violations, TLPViolation{
				Seed:         seed,
				Engine:       engine,
				Mode:         mode,
				Predicate:    pred,
				OriginalSQL:  origSQL,
				PartitionSQL: partSQL,
				Reason:       comp.Reason,
				Original:     summarizeResult(origRes, comp.PGRows),
				Partitioned:  summarizeResult(partRes, comp.VibeRows),
			})
			continue
		}
		report.ChecksPassed++
	}

	report.ViolationCount = len(report.Violations)
	return report, nil
}

// CheckTLPResult exposes bag-equivalence comparison for unit tests of TLP logic.
func CheckTLPResult(orig, part QueryResult) Comparison {
	orig.CommandTag = "TLP"
	part.CommandTag = "TLP"
	if orig.Err == nil && part.Err == nil && len(orig.Rows) != len(part.Rows) {
		return Comparison{
			Kind:     MismatchRowCount,
			Reason:   fmt.Sprintf("TLP row count mismatch: original=%d vs partitioned=%d", len(orig.Rows), len(part.Rows)),
			PGRows:   CanonicalizeRows(orig),
			VibeRows: CanonicalizeRows(part),
		}
	}
	return CompareResults(orig, part, false)
}

// AllTLPModes returns the full ordered set of SQLancer TLP modes.
func AllTLPModes() []TLPMode {
	return []TLPMode{
		TLPWhere,
		TLPDistinct,
		TLPAggregate,
		TLPGroupingSets,
		TLPLateral,
		TLPCTE,
		TLPWindow,
		TLPJSONB,
		TLPArray,
	}
}

// BuildTLPQueries constructs a mathematically sound (original, partitioned)
// query pair for mode over the extended schema tables (pTable, cTable).
// When useCaseNull is true, the third branch uses a parser-compatible CASE
// expression equivalent to `(pred) IS NULL`.
func BuildTLPQueries(mode TLPMode, pTable, cTable, cols, pred string, useCaseNull bool) (origSQL, partSQL string) {
	isNullPred := fmt.Sprintf("(%s) IS NULL", pred)
	if useCaseNull {
		isNullPred = fmt.Sprintf("CASE WHEN (%s) THEN FALSE WHEN NOT (%s) THEN FALSE ELSE TRUE END", pred, pred)
	}
	switch mode {
	case TLPWhere:
		origSQL = fmt.Sprintf("SELECT %s FROM %s", cols, pTable)
		partSQL = fmt.Sprintf(
			"SELECT %s FROM %s WHERE (%s) UNION ALL SELECT %s FROM %s WHERE NOT (%s) UNION ALL SELECT %s FROM %s WHERE %s",
			cols, pTable, pred, cols, pTable, pred, cols, pTable, isNullPred,
		)
	case TLPDistinct:
		origSQL = fmt.Sprintf("SELECT DISTINCT grp, active FROM %s", pTable)
		partSQL = fmt.Sprintf(
			"SELECT DISTINCT grp, active FROM %s WHERE (%s) UNION SELECT DISTINCT grp, active FROM %s WHERE NOT (%s) UNION SELECT DISTINCT grp, active FROM %s WHERE %s",
			pTable, pred, pTable, pred, pTable, isNullPred,
		)
	case TLPAggregate:
		origSQL = fmt.Sprintf("SELECT COUNT(*) FROM %s", pTable)
		partSQL = fmt.Sprintf(
			"SELECT (SELECT COUNT(*) FROM %s WHERE (%s)) + (SELECT COUNT(*) FROM %s WHERE NOT (%s)) + (SELECT COUNT(*) FROM %s WHERE %s)",
			pTable, pred, pTable, pred, pTable, isNullPred,
		)
	case TLPGroupingSets:
		origSQL = fmt.Sprintf(
			"SELECT grp, active, GROUPING(grp, active) AS gmask, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sval "+
				"FROM %s GROUP BY GROUPING SETS ((grp), (active), ())",
			pTable,
		)
		partSQL = fmt.Sprintf(
			"WITH g1 AS (SELECT grp, active, GROUPING(grp, active) AS gmask, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sval FROM %s WHERE (%s) GROUP BY GROUPING SETS ((grp), (active), ())), "+
				"g2 AS (SELECT grp, active, GROUPING(grp, active) AS gmask, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sval FROM %s WHERE NOT (%s) GROUP BY GROUPING SETS ((grp), (active), ())), "+
				"g3 AS (SELECT grp, active, GROUPING(grp, active) AS gmask, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sval FROM %s WHERE %s GROUP BY GROUPING SETS ((grp), (active), ())) "+
				"SELECT grp, active, gmask, SUM(cnt) AS cnt, SUM(sval) AS sval FROM ("+
				"SELECT grp, active, gmask, cnt, sval FROM g1 UNION ALL SELECT grp, active, gmask, cnt, sval FROM g2 UNION ALL SELECT grp, active, gmask, cnt, sval FROM g3"+
				") AS u GROUP BY grp, active, gmask",
			pTable, pred, pTable, pred, pTable, isNullPred,
		)
	case TLPLateral:
		origSQL = fmt.Sprintf(
			"SELECT p.id, lat.cid, lat.score FROM %s p "+
				"LEFT JOIN LATERAL (SELECT c.id AS cid, c.score FROM %s c WHERE c.pid = p.id ORDER BY c.id ASC LIMIT 2) AS lat ON TRUE",
			pTable, cTable,
		)
		partSQL = fmt.Sprintf(
			"WITH p1 AS (SELECT id FROM %s WHERE (%s)), "+
				"p2 AS (SELECT id FROM %s WHERE NOT (%s)), "+
				"p3 AS (SELECT id FROM %s WHERE %s) "+
				"SELECT p.id, lat.cid, lat.score FROM p1 p LEFT JOIN LATERAL (SELECT c.id AS cid, c.score FROM %s c WHERE c.pid = p.id ORDER BY c.id ASC LIMIT 2) AS lat ON TRUE "+
				"UNION ALL SELECT p.id, lat.cid, lat.score FROM p2 p LEFT JOIN LATERAL (SELECT c.id AS cid, c.score FROM %s c WHERE c.pid = p.id ORDER BY c.id ASC LIMIT 2) AS lat ON TRUE "+
				"UNION ALL SELECT p.id, lat.cid, lat.score FROM p3 p LEFT JOIN LATERAL (SELECT c.id AS cid, c.score FROM %s c WHERE c.pid = p.id ORDER BY c.id ASC LIMIT 2) AS lat ON TRUE",
			pTable, pred, pTable, pred, pTable, isNullPred, cTable, cTable, cTable,
		)
	case TLPCTE:
		origSQL = fmt.Sprintf(
			"WITH base AS (SELECT %s FROM %s) SELECT %s FROM base",
			cols, pTable, cols,
		)
		partSQL = fmt.Sprintf(
			"WITH p1 AS (SELECT %s FROM %s WHERE (%s)), p2 AS (SELECT %s FROM %s WHERE NOT (%s)), p3 AS (SELECT %s FROM %s WHERE %s) "+
				"SELECT %s FROM p1 UNION ALL SELECT %s FROM p2 UNION ALL SELECT %s FROM p3",
			cols, pTable, pred, cols, pTable, pred, cols, pTable, isNullPred, cols, cols, cols,
		)
	case TLPWindow:
		winSel := "id, grp, val, amt, active, label, payload, tags, ts, " +
			"SUM(val) OVER (PARTITION BY grp ORDER BY id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS wsum, " +
			"COUNT(*) OVER (ORDER BY grp ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS wcnt"
		origSQL = fmt.Sprintf("WITH w AS (SELECT %s FROM %s) SELECT id, grp, val, wsum, wcnt FROM w", winSel, pTable)
		partSQL = fmt.Sprintf(
			"WITH w AS (SELECT %s FROM %s) "+
				"SELECT id, grp, val, wsum, wcnt FROM w WHERE (%s) "+
				"UNION ALL SELECT id, grp, val, wsum, wcnt FROM w WHERE NOT (%s) "+
				"UNION ALL SELECT id, grp, val, wsum, wcnt FROM w WHERE %s",
			winSel, pTable, pred, pred, isNullPred,
		)
	case TLPJSONB:
		proj := "id, payload->>'k' AS k_text, jsonb_typeof(payload->'k') AS k_type, (payload ? 'k') AS has_k"
		origSQL = fmt.Sprintf("SELECT %s FROM %s", proj, pTable)
		partSQL = fmt.Sprintf(
			"SELECT %s FROM %s WHERE (%s) UNION ALL SELECT %s FROM %s WHERE NOT (%s) UNION ALL SELECT %s FROM %s WHERE %s",
			proj, pTable, pred, proj, pTable, pred, proj, pTable, isNullPred,
		)
	case TLPArray:
		proj := "id, array_length(tags, 1) AS len, cardinality(tags) AS card, tags[1] AS first_elem, (1 = ANY(tags)) AS has_one"
		origSQL = fmt.Sprintf("SELECT %s FROM %s", proj, pTable)
		partSQL = fmt.Sprintf(
			"SELECT %s FROM %s WHERE (%s) UNION ALL SELECT %s FROM %s WHERE NOT (%s) UNION ALL SELECT %s FROM %s WHERE %s",
			proj, pTable, pred, proj, pTable, pred, proj, pTable, isNullPred,
		)
	}
	return origSQL, partSQL
}

// RunTLPExtended runs all 9 SQLancer TLP modes (including GROUPING SETS,
// LATERAL, CTE, window frames, JSONB, and arrays) over the extended schema.
func RunTLPExtended(
	ctx context.Context,
	client *Client,
	engine string,
	seed uint64,
	pTable string,
	cTable string,
	cols string,
	predicates []string,
	useCaseNull bool,
	timeout time.Duration,
) (*TLPReport, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	modes := AllTLPModes()
	report := &TLPReport{}
	for idx, pred := range predicates {
		mode := modes[idx%len(modes)]
		origSQL, partSQL := BuildTLPQueries(mode, pTable, cTable, cols, pred, useCaseNull)
		if err := execTLPPair(ctx, client, engine, seed, mode, pred, origSQL, partSQL, timeout, report); err != nil {
			return report, err
		}
	}
	report.ViolationCount = len(report.Violations)
	return report, nil
}

func execTLPPair(
	ctx context.Context,
	client *Client,
	engine string,
	seed uint64,
	mode TLPMode,
	pred, origSQL, partSQL string,
	timeout time.Duration,
	report *TLPReport,
) error {
	origRes, err := execWithTimeout(ctx, timeout, client, origSQL)
	if err != nil {
		return fmt.Errorf("tlp %s original transport error: %w", mode, err)
	}
	partRes, err := execWithTimeout(ctx, timeout, client, partSQL)
	if err != nil {
		return fmt.Errorf("tlp %s partition transport error: %w", mode, err)
	}
	report.ChecksRun++

	if origRes.Err != nil || partRes.Err != nil {
		if origRes.Err != nil && partRes.Err != nil && origRes.Err.Code == partRes.Err.Code {
			report.ChecksErrored++
			return nil
		}
		report.Violations = append(report.Violations, TLPViolation{
			Seed:         seed,
			Engine:       engine,
			Mode:         mode,
			Predicate:    pred,
			OriginalSQL:  origSQL,
			PartitionSQL: partSQL,
			Reason:       "error mismatch between original and TLP-partitioned query",
			Original:     summarizeResult(origRes, nil),
			Partitioned:  summarizeResult(partRes, nil),
		})
		return nil
	}

	origNorm := origRes
	partNorm := partRes
	origNorm.CommandTag = "TLP"
	partNorm.CommandTag = "TLP"
	comp := CompareResults(origNorm, partNorm, false)
	if !comp.Match {
		report.Violations = append(report.Violations, TLPViolation{
			Seed:         seed,
			Engine:       engine,
			Mode:         mode,
			Predicate:    pred,
			OriginalSQL:  origSQL,
			PartitionSQL: partSQL,
			Reason:       comp.Reason,
			Original:     summarizeResult(origRes, comp.PGRows),
			Partitioned:  summarizeResult(partRes, comp.VibeRows),
		})
		return nil
	}
	report.ChecksPassed++
	return nil
}

// MinimizeTLPPredicates verifies which predicates are still failing (helper for tests).
func FilterTLPViolations(vs []TLPViolation, mode TLPMode) []TLPViolation {
	return slices.DeleteFunc(slices.Clone(vs), func(v TLPViolation) bool {
		return v.Mode != mode
	})
}
