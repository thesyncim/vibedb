package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func (executor *Executor) executeReplicatedDMLRead(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	readQuery Query,
	profile Profile,
	remainingMutations uint64,
	remainingBytes uint64,
	hasLimit bool,
	hasOffsetOrGrouping bool,
) (*Result, error) {
	if executor == nil || data == nil || snapshot == nil {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	if remainingMutations == 0 {
		return nil, ErrTransactionMutationLimit
	}
	if remainingBytes == 0 {
		return nil, ErrTransactionByteLimit
	}
	readProfile := profile.withDefaults()
	readProfile.Policy = distribution.NewRoutePolicy(
		distribution.AdmissionAllowScatter, distribution.RouteLimits{},
	)
	readProfile.ReadPolicy = shardservice.ReadStrong
	if !hasOffsetOrGrouping && readProfile.PerShardRows > remainingMutations {
		readProfile.PerShardRows = remainingMutations
	}
	if !hasLimit && !hasOffsetOrGrouping && readProfile.MaxAggregateRows > remainingMutations {
		readProfile.MaxAggregateRows = remainingMutations
	}
	const minPlannerAggregateBytes = 1 << 20
	readByteCap := max(remainingBytes, minPlannerAggregateBytes)
	if !hasLimit && !hasOffsetOrGrouping && readProfile.MaxAggregateBytes > readByteCap {
		readProfile.MaxAggregateBytes = readByteCap
	}
	if !hasOffsetOrGrouping && readProfile.PerShardBytes > readByteCap {
		readProfile.PerShardBytes = readByteCap
	}
	var readExec *Executor
	if transport, ok := executor.client.(*ReplicatedSQLTransport); ok &&
		transport != nil && transport.Executor == data &&
		executor.catalog != nil && executor.catalog.Current() == snapshot {
		// Fast path: reuse the existing Executor (its plan cache, router pool,
		// and HLC clock) when its transport and catalog snapshot already match.
		readExec = executor
	} else {
		readExec = NewExecutor(
			&ReplicatedSQLTransport{Executor: data},
			NewCatalogHolder(snapshot),
			Options{
				MaxRetries:        -1,
				InternalAuthority: executor.internalAuthority,
				ResourceGuard:     executor.resourceGuard,
			},
		)
	}
	res, err := readExec.queryWithProfile(ctx, readQuery, readProfile)
	if err != nil {
		if errors.Is(err, ErrResultLimit) {
			if strings.Contains(err.Error(), "bytes") {
				return nil, errors.Join(ErrTransactionByteLimit, err)
			}
			return nil, errors.Join(ErrTransactionMutationLimit, err)
		}
		return nil, err
	}
	if uint64(res.Rows.Len()) > remainingMutations {
		return nil, ErrTransactionMutationLimit
	}
	return res, nil
}

func (p *PreparedPlan) bindGlobalIndexInsertDocuments(
	bound *BoundWritePlan,
	docs [][]byte,
) error {
	if len(p.writeGlobalIndexes) == 0 || p.writeInsertConflict || len(docs) == 0 {
		return nil
	}
	bound.globalIndexes = make([]boundGlobalIndexMutation, 0, len(docs)*len(p.writeGlobalIndexes))
	bound.globalIndexArena = bound.globalIndexArena[:0]
	workspace := GlobalIndexWorkspace{locatorJSON: &bound.globalIndexLocatorJSON}
	baseMapper := distribution.NewNativeMapperWithBucketBits(
		bound.spec.Arity, bound.spec.EffectiveBucketBits(),
	)
	for rowOrdinal, document := range docs {
		basePoint, err := baseMapper.PointFor(bound.rowKeys[rowOrdinal])
		if err != nil {
			return fmt.Errorf("global index base row %d: %w", rowOrdinal, err)
		}
		baseTarget, ok := bound.manifest.ResolvePointTarget(basePoint)
		if !ok {
			return &CatalogError{Reason: "global index base row maps outside active manifest"}
		}
		for indexOrdinal := range p.writeGlobalIndexes {
			prepared := &p.writeGlobalIndexes[indexOrdinal]
			route, present, routeErr := prepared.program.RouteDocumentOptional(document, &workspace)
			if routeErr != nil {
				return fmt.Errorf(
					"global index %s row %d: %w",
					prepared.program.metadata.Name, rowOrdinal, routeErr,
				)
			}
			if !present {
				continue
			}
			if !sameWriteTarget(route.BaseTarget, baseTarget) {
				return &CatalogError{Reason: "global index locator does not identify the inserted base owner"}
			}
			bound.appendGlobalIndexRouteForRow(prepared, route, shardservice.MutationGlobalIndexPut, rowOrdinal)
		}
	}
	return nil
}

func isReplicatedExactPKUpdate(
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	primaryKeys []string,
) bool {
	if prepared == nil || bound == nil || prepared.statement.Kind != sqlast.KindUpdate {
		return false
	}
	update := prepared.statement.Update
	if update == nil || len(update.OrderBy) != 0 || update.Limit != nil ||
		!replicatedSQLExactPrimaryFilter(update.Filter, primaryKeys) {
		return false
	}
	_, ok := replicatedSQLExactConstraint(bound.constraints, len(primaryKeys))
	return ok
}

func isReplicatedFinitePKDelete(
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	primaryKeys []string,
) bool {
	if prepared == nil || bound == nil || prepared.statement.Kind != sqlast.KindDelete {
		return false
	}
	del := prepared.statement.Delete
	if del == nil || del.All || len(del.OrderBy) != 0 || del.Limit != nil ||
		!replicatedSQLFinitePrimaryFilter(del.Filter, primaryKeys) {
		return false
	}
	if len(primaryKeys) == 1 {
		return len(bound.constraints) == 1 &&
			bound.constraints[0].Kind == distribution.DomainFinite &&
			len(bound.constraints[0].Values) > 0
	}
	_, ok := replicatedSQLExactConstraint(bound.constraints, len(primaryKeys))
	return ok
}
