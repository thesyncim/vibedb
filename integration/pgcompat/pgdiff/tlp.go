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
	TLPWhere     TLPMode = "WHERE"
	TLPDistinct  TLPMode = "DISTINCT"
	TLPAggregate TLPMode = "AGGREGATE_COUNT"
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
		"(1 = ANY(tags))",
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

// MinimizeTLPPredicates verifies which predicates are still failing (helper for tests).
func FilterTLPViolations(vs []TLPViolation, mode TLPMode) []TLPViolation {
	return slices.DeleteFunc(slices.Clone(vs), func(v TLPViolation) bool {
		return v.Mode != mode
	})
}
