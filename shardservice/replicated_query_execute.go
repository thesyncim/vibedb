package shardservice

import (
	"context"
	"errors"
	"runtime/trace"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

type fencedSQLResult struct {
	encoded  []byte
	semantic *ShardResponse
}

// fitsSQLBudget reports whether response is of a shape an RF3 SQL
// reply may have and is within limit bytes. Rows are checked for their shape
// and are not charged: their encoder or materializer bounded their values, and
// a decoded frame is bounded by its length and its DecodeLimits.
func (response *ShardResponse) fitsSQLBudget(limit int) bool {
	if response == nil || response.HasReadPosition || !response.ReadPosition.IsZero() ||
		!response.DocumentScan.canonical() || response.DocumentScan.Present || !response.Exchange.canonical() || response.Exchange.present() ||
		response.Transaction.validate() != nil || response.Transaction.Role != TransactionRoleNone ||
		response.RowBatch != (RowBatchReply{}) || response.RowsAffected != 0 {
		return false
	}
	remaining := limit
	take := func(n int) bool {
		if n < 0 || n > remaining {
			return false
		}
		remaining -= n
		return true
	}
	// Five-byte header, version, kind and absent read-position marker.
	if !take(8) {
		return false
	}
	if !response.ObservedTimestamp().IsEmpty() && !take(1+hlc.BinarySize) {
		return false
	}
	if response.CursorID != 0 && (response.Kind != ResponseRows || !take(1+8)) {
		return false
	}
	switch response.Kind {
	case ResponseRows:
		if len(response.Columns) > maxColumns || response.Rows.Len() > maxRows || len(response.Records) != 0 || response.ErrorKind != 0 || response.ErrorMessage != "" {
			return false
		}
		if !takeColumns(take, response.Columns) {
			return false
		}
		if response.Rows.Len() == 0 {
			return true
		}
		return len(response.Columns) != 0 && response.Rows.Columns() == len(response.Columns)
	case ResponseRecords:
		if len(response.Columns) > maxColumns || len(response.Records) > maxRows || response.Rows.Len() != 0 ||
			response.ErrorKind != 0 || response.ErrorMessage != "" || !takeColumns(take, response.Columns) {
			return false
		}
		for _, record := range response.Records {
			if len(record) != len(response.Columns) {
				return false
			}
			for _, field := range record {
				if field.Null && len(field.Bytes) != 0 || !take(1) ||
					!field.Null && (!take(4) || !take(len(field.Bytes))) {
					return false
				}
			}
		}
		return true
	case ResponseError:
		return response.ErrorKind.valid() && len(response.Columns) == 0 && response.Rows.Len() == 0 && len(response.Records) == 0 &&
			take(5) && take(len(response.ErrorMessage))
	default:
		return false
	}
}

// takeColumns charges the column and row counts and the column names.
func takeColumns(take func(int) bool, columns []Column) bool {
	if !take(uvarintSize(uint64(len(columns))) + 4) {
		return false
	}
	for i := range columns {
		name := len(columns[i].Name)
		if !take(name) || !take(uvarintSize(uint64(name))+uvarintSize(uint64(uint32(columns[i].TypeOID)))) {
			return false
		}
	}
	return true
}

func (response *ShardResponse) validSemanticSQLResult() bool {
	return response != nil && response.Kind.AnswersRead() &&
		response.fitsSQLBudget(MaxReplicatedSQLResultBytes)
}

// sqlResultRows returns the per-reply row ceiling requested by req,
// or -1 when req omits MaxRows so ResultBytes and the node memory reservation
// bound the reply instead of a fixed row count.
func (req *ShardRequest) sqlResultRows() int {
	if req.MaxRows == 0 {
		return -1
	}
	return int(min(req.MaxRows, uint64(maxRows)))
}

// Only data snapshots support the global index lookup envelope.
func (req *ShardRequest) validFencedSQLRead(allowIndexLookup bool) bool {
	if req.ExecutionMode != ExecutionReadOnly || !req.ReadPolicy.valid() ||
		req.Transaction.Operation != 0 || req.Exchange.Operation != 0 || req.Repartition.present() ||
		req.DocumentScan.present() || req.mutationCapturePresent() ||
		!req.ReadFenceID.IsZero() || req.HasMinPosition || req.RowBatch.present() {
		return false
	}
	return !req.GlobalIndexLookup.present() || (allowIndexLookup && req.SQL == "" &&
		len(req.Params) == 0 && !req.PrimaryKeyRead.present() && req.GlobalIndexLookup.canonical())
}

// fencedSQLReply enforces the frame budget on errors and record replies,
// including replies delivered directly to an in-process caller.
func (resp *ShardResponse) fencedSQLReply(limit int, semanticDirect bool) (fencedSQLResult, error) {
	if semanticDirect {
		if !resp.fitsSQLBudget(limit) {
			return fencedSQLResult{}, errSQLReadFrameBound
		}
		return fencedSQLResult{semantic: resp}, nil
	}
	encoded, err := resp.encodeSQLReadError(limit)
	return fencedSQLResult{encoded: encoded}, err
}

func (budget replicatedSQLBudget) execOptions(req *ShardRequest, flag *query.CancelFlag) query.ExecOptions {
	maxBytes := budget.resultBytes
	if req.MaxResultBytes > 0 && req.MaxResultBytes < uint64(maxBytes) {
		maxBytes = int(req.MaxResultBytes)
	}
	return query.ExecOptions{
		Clock: req.SQLClock, Cancel: flag,
		ResultRows: req.sqlResultRows(), ResultBytes: int64(maxBytes),
		MemoryBytes: budget.workingBytes, IntermediateBytes: budget.workingBytes,
		GrowWorkBudgetOnIndexDecline: budget.workingBytes < replicatedSQLWorkingBytes,
		AggregateBytes:               budget.workingBytes, SpillBytes: budget.spillBytes,
	}
}

func (res *fencedSQLResult) checkContext(ctx context.Context, err *error) {
	*err = replicatedSQLContextError(ctx, *err)
	if *err != nil {
		*res = fencedSQLResult{}
	}
}

type replicatedSQLAsOfReadSource interface {
	NewAsOfReadSession(
		context.Context,
		*replicatedstate.AsOfReadCut,
		query.ExecOptions,
	) (*clusterdriver.ReplicatedReadSession, error)
}

func (frame *replicatedSQLLease) beginAttempt(ctx context.Context, budget replicatedSQLBudget, req *ShardRequest, withExtensions bool) (query.ExecOptions, func(), error) {
	flag := &frame.cancel
	flag.Reset()
	flag.BindDone(ctx.Done())
	options := budget.execOptions(req, flag)
	if withExtensions {
		var err error
		options.Extensions, err = ext.ManagerForImage(req.Extensions)
		if err != nil {
			flag.BindDone(nil)
			return query.ExecOptions{}, nil, err
		}
	}
	options.Memory = beginReplicatedSQLMemory(&frame.memory, flag)
	return options, func() { flag.BindDone(nil) }, nil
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
	defer res.checkContext(ctx, &err)
	if !req.validFencedSQLRead(false) {
		return NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode").fencedSQLReply(budget.resultBytes, semanticDirect)
	}
	options, unbind, err := frame.beginAttempt(ctx, budget, req, false)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer unbind()
	defer func() { err = endReplicatedSQLMemory(&frame.memory, &frame.cancel, err) }()

	session, err := source.NewAsOfReadSession(ctx, cut, options)
	if err != nil {
		return fencedSQLResult{}, err
	}
	return executeFencedSQLSession(ctx, session, req, budget, frame, semanticDirect)
}

func executeFencedSQLBudget(ctx context.Context, source interface {
	NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*clusterdriver.ReplicatedReadSession, error)
}, cut *replicatedstate.DataReadCut, req *ShardRequest, budget replicatedSQLBudget, frame *replicatedSQLLease, semanticDirect bool) (res fencedSQLResult, err error) {
	defer res.checkContext(ctx, &err)
	if !req.validFencedSQLRead(true) {
		return NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode").fencedSQLReply(budget.resultBytes, semanticDirect)
	}
	options, unbind, err := frame.beginAttempt(ctx, budget, req, true)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer unbind()
	defer func() { err = endReplicatedSQLMemory(&frame.memory, &frame.cancel, err) }()
	if req.GraphRead.Present() {
		return executeGraphProbe(ctx, source, cut, req, frame, int(options.ResultBytes), budget.workingBytes, semanticDirect)
	}
	if req.GlobalIndexLookup.present() {
		session, sessErr := source.NewDataReadSession(ctx, cut, options)
		if sessErr != nil {
			return fencedSQLResult{}, sessErr
		}
		defer session.Close()
		lookup := req.GlobalIndexLookup
		outRows := make([][]Cell, 0, initialRecordCapacity(options.ResultRows))
		lookupErr := session.LookupGlobalIndexKeys(
			ctx, byteview.String(lookup.Relation), lookup.IndexID,
			lookup.Incarnation, lookup.KeyTuples, lookup.LocatorCount,
			lookup.Unique, options.ResultRows, options.ResultBytes,
			func(locator []byte) error {
				owned := append([]byte(nil), locator...)
				outRows = append(outRows, []Cell{{Bytes: owned}})
				return nil
			},
		)
		var resp *ShardResponse
		if lookupErr != nil {
			resp = classifyError(lookupErr)
		} else {
			resp = RecordsResponse([]Column{{Name: "locator", TypeOID: pgOIDJSON}}, outRows)
		}
		return resp.fencedSQLReply(budget.resultBytes, semanticDirect)
	}
	if reusable, ok := source.(replicatedSQLDataReadReuseSource); ok {
		lease, acquireErr := reusable.AcquireReplicatedDataRead(
			ctx, cut, req.SQL, req.ParamTypes, req.PartialAggregate, options,
		)
		if acquireErr == nil {
			return executeFencedSQLLease(ctx, lease, req, budget, frame, semanticDirect)
		}
		if !errors.Is(acquireErr, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, acquireErr
		}
	}
	session, err := source.NewDataReadSession(ctx, cut, options)
	if err != nil {
		return fencedSQLResult{}, err
	}
	return executeFencedSQLSession(ctx, session, req, budget, frame, semanticDirect)
}

func executeFencedSQLPointBudget(
	ctx context.Context,
	source replicatedSQLPointReadSource,
	primary PrimaryKeyReadRequest,
	req *ShardRequest,
	budget replicatedSQLBudget,
	point replicatedstate.PointReadResult,
	frame *replicatedSQLLease,
	semanticDirect bool,
) (res fencedSQLResult, err error) {
	defer res.checkContext(ctx, &err)
	if !req.validFencedSQLRead(false) {
		return NewErrorResponse(ErrorMalformedRequest, "RF3 SQL read does not support this execution mode").fencedSQLReply(budget.resultBytes, semanticDirect)
	}
	options, unbind, err := frame.beginAttempt(ctx, budget, req, true)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer unbind()
	defer func() { err = endReplicatedSQLMemory(&frame.memory, &frame.cancel, err) }()
	if reusable, ok := source.(interface {
		AcquireReplicatedTrustedPointReadInto(context.Context, replication.RelationID, []byte,
			replicatedstate.PointReadResult, [][]byte, string, []sqldriver.ParamType, bool, query.ExecOptions, *clusterdriver.ReplicatedReadLease) error
	}); ok && point.Fence.Applied != 0 && point.Fence.RelationManifestDigest != ([32]byte{}) {
		err := reusable.AcquireReplicatedTrustedPointReadInto(ctx, primary.Relation, primary.Keys[0],
			point, primary.PrimaryPaths, req.SQL, req.ParamTypes, req.PartialAggregate, options, &frame.point)
		if err == nil {
			return executeFencedSQLLease(ctx, &frame.point, req, budget, frame, semanticDirect)
		}
		if !errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, err
		}
	}
	if reusable, ok := source.(interface {
		AcquireReplicatedPointReadInto(context.Context, replication.RelationID, []byte, bool,
			[]byte, [][]byte, string, []sqldriver.ParamType, bool, query.ExecOptions, *clusterdriver.ReplicatedReadLease) error
	}); ok {
		err := reusable.AcquireReplicatedPointReadInto(ctx, primary.Relation, primary.Keys[0],
			point.Found, point.Value, primary.PrimaryPaths, req.SQL, req.ParamTypes, req.PartialAggregate, options, &frame.point)
		if err == nil {
			return executeFencedSQLLease(ctx, &frame.point, req, budget, frame, semanticDirect)
		}
		if !errors.Is(err, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, err
		}
	}
	if reusable, ok := source.(replicatedSQLPointReadReuseSource); ok {
		lease, acquireErr := reusable.AcquireReplicatedPointRead(
			ctx, primary.Relation, primary.Keys[0], point.Found, point.Value,
			primary.PrimaryPaths, req.SQL, req.ParamTypes, req.PartialAggregate,
			options,
		)
		if acquireErr == nil {
			return executeFencedSQLLease(ctx, lease, req, budget, frame, semanticDirect)
		}
		if !errors.Is(acquireErr, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return fencedSQLResult{}, acquireErr
		}
	}
	session, err := source.NewPointReadSession(
		ctx, primary.Relation, primary.Keys[0], point.Found, point.Value,
		primary.PrimaryPaths, options,
	)
	if err != nil {
		return fencedSQLResult{}, err
	}
	return executeFencedSQLSession(ctx, session, req, budget, frame, semanticDirect)
}

// executeFencedSQLSession owns a one-shot session through materialization.
// The caller keeps its read cut and memory reservation alive for the call.
func executeFencedSQLSession(
	ctx context.Context,
	session *clusterdriver.ReplicatedReadSession,
	req *ShardRequest,
	budget replicatedSQLBudget,
	frame *replicatedSQLLease,
	semanticDirect bool,
) (fencedSQLResult, error) {
	defer session.Close()
	prepared, err := prepareShardSQL(ctx, session, req.SQL, req.ParamTypes, req.PartialAggregate)
	if err != nil {
		return fencedSQLResult{}, err
	}
	defer prepared.Close()
	defer frame.cursor.Close()
	args := runtimeArgs(req.Params)
	if !semanticDirect && !req.PrimaryKeyRead.present() {
		return frame.encodeWholeRead(ctx, prepared, args, budget.resultBytes)
	}
	if err := queryPreparedInto(ctx, prepared, args, req.PrimaryKeyRead, &frame.cursor); err != nil {
		return fencedSQLResult{}, err
	}
	return frame.cursorResult(ctx, prepared.Columns(), budget.resultBytes, semanticDirect)
}

func executeFencedSQLLease(
	ctx context.Context,
	lease *clusterdriver.ReplicatedReadLease,
	req *ShardRequest,
	budget replicatedSQLBudget,
	frame *replicatedSQLLease,
	semanticDirect bool,
) (res fencedSQLResult, err error) {
	if lease == nil {
		return fencedSQLResult{}, clusterdriver.ErrReplicatedReadLeaseClosed
	}
	// Finish invalidates the lease on normal return. During a panic these
	// defers close the cursor and retire its still-active execution slot.
	defer lease.Abort(nil)
	cursor := &frame.cursor
	defer cursor.Close()
	args := runtimeArgs(req.Params)
	primary := req.PrimaryKeyRead
	if !semanticDirect && !primary.present() {
		res, err = frame.encodeWholeRead(ctx, lease, args, budget.resultBytes)
	} else {
		if primary.present() {
			err = lease.QueryCandidateKeysInto(ctx, args, primary.PrimaryPaths, primary.Keys, cursor)
		} else {
			err = lease.QueryInto(ctx, args, cursor)
		}
		if err == nil {
			res, err = frame.cursorResult(ctx, lease.Columns(), budget.resultBytes, semanticDirect)
		}
	}
	if closeErr := cursor.Close(); err == nil {
		err = closeErr
	}
	if finishErr := lease.Finish(err); err == nil {
		err = finishErr
	}
	return res, err
}

// Whole wire reads can stream stored columns directly into the encoder.
func (frame *replicatedSQLLease) encodeWholeRead(ctx context.Context, reader sqlColumnReader, args []any, limit int) (fencedSQLResult, error) {
	encoded, err := encodeSQLReadInto(ctx, frame.encodedBuf, reader, args, &frame.cursor, limit, &frame.cancel)
	if err == nil {
		frame.encodedBuf = encoded
	}
	return fencedSQLResult{encoded: encoded}, err
}

func (frame *replicatedSQLLease) cursorResult(ctx context.Context, names []string, limit int, semanticDirect bool) (fencedSQLResult, error) {
	encoding := trace.StartRegion(ctx, "sql.read.encode")
	defer encoding.End()
	cursor := frame.cursor.Snapshot()
	if semanticDirect {
		if frame.directSQL != nil {
			resp, err := materializeSQLReadCursorDirect(cursor, names, limit, &frame.cancel, frame.directSQL)
			return fencedSQLResult{semantic: resp}, err
		}
		resp, err := materializeSQLReadCursor(cursor, names, limit, &frame.cancel)
		return fencedSQLResult{semantic: resp}, err
	}
	encoded, err := encodeSQLReadCursorInto(frame.encodedBuf, cursor, names, limit, &frame.cancel)
	if err == nil {
		frame.encodedBuf = encoded
	}
	return fencedSQLResult{encoded: encoded}, err
}
