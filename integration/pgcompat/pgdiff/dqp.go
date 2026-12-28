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
