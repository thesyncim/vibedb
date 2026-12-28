package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Explain plans q against the currently pinned generation without opening a
// shard connection. It applies the same parameter binding, route admission,
// statistics, rules, objective, and memory limits as Query.
func (e *Executor) Explain(ctx context.Context, q Query) (*Explanation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if e.resourceGuard != nil {
		if err := e.resourceGuard.AdmitRead(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateTypedQuery(ctx, &q); err != nil {
		return nil, err
	}
	var argsBuf [8]any
	args, err := queryRuntimeArgsInto(q.Params, argsBuf[:0])
	if err != nil {
		return nil, err
	}
	var snap *Snapshot
	var lease catalogLease
	var prepared *PreparedPlan
	refreshedMiss := false
	for {
		snap, lease, err = e.pin(ctx, 0, 0)
		if err != nil {
			return nil, err
		}
		prepared, err = snap.Prepare(ctx, q.SQL)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrTableNotPlaced) || refreshedMiss {
			lease.release()
			return nil, err
		}
		refreshedMiss = true
		staleGeneration := lease.generation
		lease.release()
		refreshCtx, cancel := tightenTimeout(ctx, e.profileFor(q.Class).GlobalDeadline)
		refreshErr := e.refreshAfterCatalogMiss(refreshCtx, staleGeneration)
		cancel()
		if refreshErr != nil {
			return nil, preserveCatalogMiss(err, refreshErr)
		}
	}
	defer lease.release()
	if prepared.statement.Kind != sqlast.KindSelect {
		// Explain is a read-path diagnostic: it plans a distributed SELECT and
		// never dispatches a mutation, so it refuses non-SELECT statements.
		return nil, &WriteNotSupportedError{Kind: prepared.statement.Kind}
	}
	profile := e.profileFor(q.Class)
	return e.explainPrepared(ctx, snap, q, prepared, profile, args)
}

func (e *Executor) explainPrepared(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*Explanation, error) {
	if prepared.manifest == nil {
		return e.explainCoordinator(ctx, snap, q, prepared, profile, args)
	}
	bindScratch := planBindScratchPool.Get().(*planBindScratch)
	defer planBindScratchPool.Put(bindScratch)
	var boundPlan BoundPlan
	if err := prepared.bindIntoWithScratch(args, &boundPlan, bindScratch); err != nil {
		return nil, err
	}
	bound := &boundPlan
	if bound.useGlobalIndexRead() {
		giBound := bound
		if bound.requiresShardSQLRewrite() {
			copyBound := *bound
			if copyBound.avg != nil {
				copyBound.aggregates = copyBound.avg.outputKinds
				copyBound.aggHeaders = copyBound.avg.outputHeaders
			}
			giBound = &copyBound
		}
		if giBound.alwaysReason != "" || (giBound.globalEmpty && giBound.emptyReason != "") {
			reason := giBound.alwaysReason
			if reason == "" {
				reason = giBound.emptyReason
			}
			return nil, &PlanError{
				Table: giBound.table, Reason: reason,
				cause: ErrDistributedPlanUnsupported,
			}
		}
		route, shards, indexKeys, routeErr := giBound.globalIndexExplainRoute(profile)
		if routeErr != nil {
			return nil, routeErr
		}
		baseKind, admissionErr := admitGlobalIndexTargets(
			len(route.Targets), giBound.manifest.ShardCount(), profile,
		)
		if admissionErr != nil {
			return nil, admissionErr
		}
		route.Kind = baseKind
		candidateRows := -1
		if giBound.globalEmpty {
			candidateRows = 0
		} else if giBound.globalIndex != nil &&
			giBound.globalIndex.program.metadata.Flags&IndexUnique != 0 {
			candidateRows = indexKeys
		}
		physical, planning, planErr := optimizeGlobalIndexPlan(
			ctx, snap, giBound, route, profile, candidateRows,
		)
		if planErr != nil {
			return nil, planErr
		}
		kind := baseKind
		if shards > 1 && baseKind != distribution.RouteScatter {
			kind = distribution.RouteTargeted
		}
		scatter := ScatterNone
		if kind == distribution.RouteScatter {
			scatter = ScatterAllShards
		}
		return &Explanation{
			PhysicalPlan: physical.String(), PlanFingerprint: physical.Fingerprint(),
			Cost: physical.Cost, Planning: planning,
			RouteKind: kind, Generation: snap.Generation(),
			Shards: shards, ScatterReason: scatter,
		}, nil
	}
	physical, err := e.routeContext(ctx, snap, &q, bound, profile)
	if errors.Is(err, ErrDistributedPlanUnsupported) {
		return e.explainCoordinator(ctx, snap, q, prepared, profile, args)
	}
	if err != nil {
		return nil, err
	}
	return &Explanation{
		PhysicalPlan: physical.physical.String(), PlanFingerprint: physical.physical.Fingerprint(),
		Cost: physical.physical.Cost, Planning: physical.planning,
		RouteKind: physical.kind, Generation: physical.generation,
		Shards: len(physical.calls), ScatterReason: physical.scatter,
	}, nil
}

type explainAnalyzeStats struct {
	Elapsed      time.Duration
	Rows         int
	ShardsFanned int
}

func (e *Executor) executeExplain(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*Result, error) {
	exp, err := e.explainPrepared(ctx, snap, q, prepared, profile, args)
	if err != nil {
		return nil, err
	}
	var analyzed *explainAnalyzeStats
	if prepared.statement.Analyze {
		inner := q
		inner.SQL = stripLeadingExplain(q.SQL)
		started := time.Now()
		res, runErr := e.queryWithProfileValidation(ctx, inner, profile, -1, nil)
		if runErr != nil {
			return nil, runErr
		}
		analyzed = &explainAnalyzeStats{
			Elapsed:      time.Since(started),
			Rows:         res.Rows.Len(),
			ShardsFanned: res.ShardsFanned,
		}
	}
	return snap.formatExplainResult(exp, analyzed), nil
}

func (snap *Snapshot) formatExplainResult(exp *Explanation, analyzed *explainAnalyzeStats) *Result {
	var b strings.Builder
	if exp.PhysicalPlan != "" {
		b.WriteString(exp.PhysicalPlan)
	} else {
		fmt.Fprintf(&b, "DistributedPlan(route=%s, shards=%d)", exp.RouteKind, exp.Shards)
	}
	fmt.Fprintf(&b, "\nRoute: %s, Shards: %d", exp.RouteKind, exp.Shards)
	if exp.ScatterReason != ScatterNone {
		fmt.Fprintf(&b, ", Scatter: %s", exp.ScatterReason)
	}
	if exp.PlanFingerprint != "" {
		fmt.Fprintf(&b, "\nFingerprint: %s", exp.PlanFingerprint)
	}
	if analyzed != nil {
		fmt.Fprintf(&b, "\nActual Rows: %d, Shards Fanned: %d, Execution Time: %.3f ms",
			analyzed.Rows, analyzed.ShardsFanned, float64(analyzed.Elapsed.Nanoseconds())/1e6)
	}
	lines := strings.Split(b.String(), "\n")
	rows := colwire.NewRows(1, len(lines))
	for _, line := range lines {
		_, cell, err := query.AppendTextCell(nil, line)
		if err != nil {
			cell = query.NullCell()
		}
		rows.AppendRow(cell)
	}
	return &Result{
		Kind:            shardservice.ResponseRows,
		Columns:         []shardservice.Column{{Name: "QUERY PLAN", TypeOID: 25}},
		Rows:            rows,
		Generation:      snap.Generation(),
		RouteKind:       exp.RouteKind,
		ShardsFanned:    exp.Shards,
		ScatterReason:   exp.ScatterReason,
		PlanFingerprint: exp.PlanFingerprint,
		Planning:        exp.Planning,
	}
}

func stripLeadingExplain(text string) string {
	rest := strings.TrimSpace(text)
	if len(rest) >= 7 && strings.EqualFold(rest[:7], "EXPLAIN") {
		rest = strings.TrimSpace(rest[7:])
		if len(rest) >= 7 && strings.EqualFold(rest[:7], "ANALYZE") {
			rest = strings.TrimSpace(rest[7:])
		}
	}
	return rest
}
