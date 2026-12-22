package shardservice

import (
	"context"
	"runtime/trace"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type replicatedSQLAsOfReadSource interface {
	NewAsOfReadSession(
		context.Context,
		*replicatedstate.AsOfReadCut,
		query.ExecOptions,
	) (*sqldriver.ReplicatedReadSession, error)
}

func executeFencedSQLBudgetAsOf(
	ctx context.Context,
	source replicatedSQLAsOfReadSource,
	cut *replicatedstate.AsOfReadCut,
	req *ShardRequest,
	budget replicatedSQLBudget,
	frame *replicatedSQLLease,
	semanticDirect bool,
) (res fencedSQLResult, err error) {
	defer func() {
		err = replicatedSQLContextError(ctx, err)
		if err != nil {
			res = fencedSQLResult{}
		}
	}()
	maxBytes := budget.resultBytes
	if req.ExecutionMode != ExecutionReadOnly || !req.ReadPolicy.valid() ||
		req.Transaction.Operation != 0 || req.Exchange.Operation != 0 || req.Repartition.present() ||
		req.DocumentScan.present() || req.GlobalIndexLookup.present() || req.mutationCapturePresent() ||
		!req.ReadFenceID.IsZero() || req.HasMinPosition || req.RowBatch.present() {
		errResp := NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode")
		if semanticDirect {
			if !replicatedSQLResponseFits(errResp, budget.resultBytes) {
				return fencedSQLResult{}, errSQLReadFrameBound
			}
			return fencedSQLResult{semantic: errResp}, nil
		}
		encoded, encErr := encodeSQLReadError(errResp, budget.resultBytes)
		return fencedSQLResult{encoded: encoded}, encErr
	}
	rows := replicatedSQLMaxRows
	if req.MaxRows > 0 && req.MaxRows < uint64(rows) {
		rows = int(req.MaxRows)
	}
	if req.MaxResultBytes > 0 && req.MaxResultBytes < uint64(maxBytes) {
		maxBytes = int(req.MaxResultBytes)
	}
	flag := &frame.cancel
	flag.Reset()
	flag.BindDone(ctx.Done())
	defer flag.BindDone(nil)
	options := query.ExecOptions{
		Clock:  req.SQLClock,
		Cancel: flag, ResultRows: rows, ResultBytes: int64(maxBytes),
		MemoryBytes: budget.workingBytes, IntermediateBytes: budget.workingBytes,
		GrowWorkBudgetOnIndexDecline: budget.workingBytes < replicatedSQLWorkingBytes,
		AggregateBytes:               budget.workingBytes,
		SpillBytes:                   budget.spillBytes,
	}
	options.Memory = beginReplicatedSQLMemory(&frame.memory, flag)
	defer func() { err = endReplicatedSQLMemory(&frame.memory, flag, err) }()

	session, err := source.NewAsOfReadSession(ctx, cut, options)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer session.Close()
	prepared, err := prepareShardSQL(
		ctx, session, req.SQL, req.ParamTypes, req.PartialAggregate,
	)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer prepared.Close()
	cursor := &frame.cursor
	defer cursor.Close()
	if !semanticDirect && !req.PrimaryKeyRead.present() {
		encoded, err := encodeSQLReadInto(ctx, frame.encodedBuf, prepared, runtimeArgs(req.Params), cursor, budget.resultBytes, flag)
		if err != nil {
			return fencedSQLResult{}, err
		}
		frame.encodedBuf = encoded
		return fencedSQLResult{encoded: encoded}, nil
	}
	if req.PrimaryKeyRead.present() {
		err = prepared.QueryCandidateKeysInto(ctx, runtimeArgs(req.Params), req.PrimaryKeyRead.PrimaryPaths, req.PrimaryKeyRead.Keys, cursor)
	} else {
		err = prepared.QueryInto(ctx, runtimeArgs(req.Params), cursor)
	}
	if err != nil {
		return fencedSQLResult{}, err
	}
	encoding := trace.StartRegion(ctx, "sql.read.encode")
	defer encoding.End()
	if semanticDirect {
		if frame.directSQL != nil {
			sem, matErr := materializeSQLReadCursorDirect(cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag, frame.directSQL)
			return fencedSQLResult{semantic: sem}, matErr
		}
		sem, matErr := materializeSQLReadCursor(cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag)
		return fencedSQLResult{semantic: sem}, matErr
	}
	encoded, encErr := encodeSQLReadCursorInto(frame.encodedBuf, cursor.Snapshot(), prepared.Columns(), budget.resultBytes, flag)
	if encErr == nil {
		frame.encodedBuf = encoded
	}
	return fencedSQLResult{encoded: encoded}, encErr
}
