package shardservice

import (
	"context"
	"errors"
	"math"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/settings"
)

type shardSQLPreparer interface {
	Prepare(context.Context, string) (*sqldriver.Prepared, error)
	PrepareWithParameterTypes(
		context.Context, string, []sqldriver.ParamType,
	) (*sqldriver.Prepared, error)
	PreparePartialAggregate(context.Context, string) (*sqldriver.Prepared, error)
	PreparePartialAggregateWithParameterTypes(
		context.Context, string, []sqldriver.ParamType,
	) (*sqldriver.Prepared, error)
}

func prepareShardSQL(
	ctx context.Context,
	preparer shardSQLPreparer,
	sqlText string,
	parameterTypes []sqldriver.ParamType,
	partialAggregate bool,
) (*sqldriver.Prepared, error) {
	if partialAggregate {
		if len(parameterTypes) != 0 {
			return preparer.PreparePartialAggregateWithParameterTypes(
				ctx, sqlText, parameterTypes,
			)
		}
		return preparer.PreparePartialAggregate(ctx, sqlText)
	}
	if len(parameterTypes) != 0 {
		return preparer.PrepareWithParameterTypes(ctx, sqlText, parameterTypes)
	}
	return preparer.Prepare(ctx, sqlText)
}

// pgOIDJSON is the type OID advertised for every result column. The shard wire
// carries each cell as JSON text, so every column names the JSON type rather
// than guessing a more specific type.
const pgOIDJSON = 114

func (c *shardConn) setExecutionLimits(rows int, resultBytes int64) error {
	if err := c.sess.SetResultLimits(rows, resultBytes); err != nil {
		return err
	}
	return c.sess.SetIntermediateLimit(c.server.opts.MaxIntermediateBytes)
}

// execute runs one admitted request against the borrowed Session and writes its
// typed response. Resource limits and the execution deadline are applied here;
// reads pin a snapshot and writes autocommit.
func (c *shardConn) execute(
	req *ShardRequest,
	write func(*ShardResponse) error,
) error {
	if err := c.setExecutionLimits(c.server.resultLimits(req)); err != nil {
		return write(classifyError(err))
	}

	ctx, cancel := c.server.requestContext(req)
	defer cancel()

	prep, columns, release, err := c.prepareCached(
		ctx, req.SQL, req.ParamTypes, req.PartialAggregate,
	)
	if err != nil {
		return write(classifyError(err))
	}
	defer release()
	if req.ExecutionMode == ExecutionReadOnly && prep.Kind() != sqlast.KindSelect {
		return write(NewErrorResponse(
			ErrorReadOnly,
			"shardservice: "+prep.Kind().String()+" is not permitted by a read-only request",
		))
	}

	args := runtimeArgs(req.Params)
	if prep.ReturnsRows() {
		if columns == nil {
			columns = responseColumns(prep)
		}
		if req.RowBatch.present() {
			return c.executeQueryBatches(ctx, req.SQL, prep, columns, args, req.PrimaryKeyRead, req.RowBatch, write)
		}
		resp := c.executeQuery(ctx, req.SQL, prep, columns, args, req.PrimaryKeyRead)
		if req.FTSGlobalScore.present() && resp.Kind == ResponseRows {
			resp = c.applyFTSGlobalScore(req, resp)
		}
		return write(resp)
	}
	return write(c.executeExec(ctx, req.SQL, prep, args))
}

// queryInto opens the same cursor for whole replies and row batches.
// Invalidate even on a failed RETURNING statement because the commit
// outcome may be unknown.
func (c *shardConn) queryInto(
	ctx context.Context, sqlText string, prep *sqldriver.Prepared,
	args []any, primary PrimaryKeyReadRequest, cur *sqldriver.Cursor,
) error {
	err := queryPreparedInto(ctx, prep, args, primary, cur)
	if prep.Kind() != sqlast.KindSelect {
		c.invalidateFTSForSQL(prep.Kind(), sqlText)
	}
	return err
}

func queryPreparedInto(
	ctx context.Context, prep *sqldriver.Prepared,
	args []any, primary PrimaryKeyReadRequest, cur *sqldriver.Cursor,
) error {
	if primary.present() {
		return prep.QueryCandidateKeysInto(ctx, args, primary.PrimaryPaths, primary.Keys, cur)
	}
	return prep.QueryInto(ctx, args, cur)
}

// executeQuery pins a read-only snapshot for the request, runs the SELECT against
// it, materializes the rows into owned wire cells, and releases the snapshot. A
// leader-only strong read is served from the shard's current snapshot.
func (c *shardConn) executeQuery(
	ctx context.Context,
	sqlText string,
	prep *sqldriver.Prepared,
	columns []Column,
	args []any,
	primaryRead PrimaryKeyReadRequest,
) *ShardResponse {
	// A SELECT is one statement-level snapshot. The SQL runtime defaults to
	// Read Committed, which refreshes the committed base before each statement;
	// pin this read-only transaction explicitly so a concurrent write cannot
	// leak into a result whose execution has already begun. A mutation with a
	// RETURNING projection must instead commit as a writable statement: pinning
	// it read-only would reject the DML, and the RETURNING rows are exactly the
	// rows the statement publishes, so autocommit is the correct cut.
	if prep.Kind() == sqlast.KindSelect {
		// Same single-statement closure pin as executeRepartition: the
		// SELECT observes one coherent cut leased only for its own tables.
		if err := c.sess.BeginPinnedRead(ctx, prep); err != nil {
			return classifyError(err)
		}
		// Release the snapshot unconditionally; a canceled request context must
		// not leave the pinned lease behind, so rollback runs on a background
		// context.
		defer c.sess.Rollback(context.Background())
	}

	var cur sqldriver.Cursor
	err := c.queryInto(ctx, sqlText, prep, args, primaryRead, &cur)
	if err != nil {
		return classifyError(err)
	}
	defer cur.Close()

	rows := ownResult(cur.Snapshot(), len(columns))
	return RowsResponse(columns, rows)
}

// executeQueryBatches consumes a materialized SQL cursor into independently
// bounded wire batches. Synchronous writes provide transport backpressure and
// the batch arenas are reused after each frame, avoiding a second whole-result
// copy. The SQL executor's own total row/byte budget remains authoritative.
func (c *shardConn) executeQueryBatches(
	ctx context.Context,
	sqlText string,
	prep *sqldriver.Prepared,
	columns []Column,
	args []any,
	primaryRead PrimaryKeyReadRequest,
	limits RowBatchRequest,
	write func(*ShardResponse) error,
) error {
	if prep.Kind() == sqlast.KindSelect {
		// Same single-statement closure pin: the batch cursor reads one
		// coherent cut leased only for its own tables.
		if err := c.sess.BeginPinnedRead(ctx, prep); err != nil {
			return write(classifyError(err))
		}
		defer c.sess.Rollback(context.Background())
	}

	var cur sqldriver.Cursor
	err := c.queryInto(ctx, sqlText, prep, args, primaryRead, &cur)
	if err != nil {
		return write(classifyError(err))
	}
	defer cur.Close()

	if len(columns) == 0 {
		return write(NewErrorResponse(ErrorMalformedRequest,
			"shardservice: a row batch requires at least one result column"))
	}
	return streamCursorBatches(&cur, columns, limits, write)
}

// streamCursorBatches sends the cursor's rows as frames within limits. Each
// frame encodes its cells where the cursor holds them. BatchBytes bounds the
// payload of a batch before compression, which is what the reader must hold.
func streamCursorBatches(
	cur *sqldriver.Cursor,
	cols []Column,
	limits RowBatchRequest,
	write func(*ShardResponse) error,
) error {
	ncols := len(cols)
	batchRows := max(1, min(int(limits.BatchRows), int(MaxRowBatchCells)/ncols))
	cursor := cur.Snapshot()
	var run colwire.Rows
	resp := &ShardResponse{Kind: ResponseRowBatch, Columns: cols, RowBatch: RowBatchReply{ColumnCount: uint32(ncols)}}
	for {
		n, err := cursor.NextRun(batchRows, nil)
		if err != nil {
			return write(classifyError(err))
		}
		if n == 0 {
			resp.Rows, resp.RowBatch.Final = colwire.Rows{}, true
			return write(resp)
		}
		run.SetRun(&cursor, ncols, n)
		fit, _ := run.Fit(0, int(limits.BatchBytes))
		if fit == 0 {
			return write(NewErrorResponse(ErrorResourceLimit,
				"shardservice: one encoded row exceeds the row-batch byte limit"))
		}
		cursor.Unread(n - fit)
		resp.Rows, resp.RowBatch.Final = run.Slice(0, fit), cursor.Exhausted()
		if err := write(resp); err != nil || resp.RowBatch.Final {
			return err
		}
		resp.Columns = nil
		resp.RowBatch.Sequence++
	}
}

// executeExec runs a DML or DDL statement and reports its affected-row count.
// Writes autocommit as one durable statement; DDL cannot run inside the
// read-only snapshot transaction reads use.
func (c *shardConn) executeExec(
	ctx context.Context,
	sqlText string,
	prep *sqldriver.Prepared,
	args []any,
) *ShardResponse {
	result, err := prep.Exec(ctx, args)
	c.invalidateFTSForSQL(prep.Kind(), sqlText)
	if err != nil {
		return classifyError(err)
	}
	return CompletionResponse(result.RowsAffected)
}

// responseColumns copies the prepared statement's output names into owned wire
// columns. The names are cloned because they borrow compiler storage the
// deferred Prepared.Close releases before the response is encoded.
func responseColumns(prep *sqldriver.Prepared) []Column {
	names := prep.Columns()
	cols := make([]Column, len(names))
	for i, name := range names {
		cols[i] = Column{Name: strings.Clone(name), TypeOID: pgOIDJSON}
	}
	return cols
}

// runtimeArgs materializes each typed parameter into the standard-library value
// the local Session binds. It allocates nothing for a parameterless statement.
func runtimeArgs(params []Param) []any {
	if len(params) == 0 {
		return nil
	}
	args := make([]any, len(params))
	for i := range params {
		args[i] = params[i].RuntimeValue()
	}
	return args
}

// resultLimits selects the row and byte caps for one request: a non-zero
// per-request cap overrides the server default; each is clamped to its signed
// domain before crossing into the Session.
func (s *Server) resultLimits(req *ShardRequest) (rows int, bytes int64) {
	rows = s.opts.MaxResultRows
	if req.MaxRows != 0 {
		requested := req.MaxRows
		if req.MaxRows > uint64(math.MaxInt32) {
			requested = math.MaxInt32
		}
		if s.opts.MaxResultRows != UnlimitedResults &&
			requested > uint64(s.opts.MaxResultRows) {
			requested = uint64(s.opts.MaxResultRows)
		}
		rows = int(requested)
	}
	bytes = s.opts.MaxResultBytes
	if req.MaxResultBytes != 0 {
		requested := req.MaxResultBytes
		if req.MaxResultBytes > uint64(math.MaxInt64) {
			requested = math.MaxInt64
		}
		if s.opts.MaxResultBytes != UnlimitedResults &&
			requested > uint64(s.opts.MaxResultBytes) {
			requested = uint64(s.opts.MaxResultBytes)
		}
		bytes = int64(requested)
	}
	return rows, bytes
}

// classifyError maps a preparation or execution failure to a typed error frame.
func classifyError(err error) *ShardResponse {
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return NewErrorResponse(ErrorCommitOutcomeUnknown, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, query.ErrCanceled) {
		return NewErrorResponse(ErrorDeadlineExceeded, err.Error())
	}
	if spill, ok := errors.AsType[*query.SpillBudgetError](err); ok {
		// Carry the session's temp_file_limit as a PostgreSQL diagnostic.
		def, _ := settings.Lookup(settings.TempFileLimit)
		limit := &settings.LimitError{What: "temporary file size", Setting: def.Name, Limit: def.FormatInt(spill.Limit / 1024)}
		if response, encoded := newSQLDiagnosticResponse(SQLDiagnostic{Code: limit.SQLState(), Message: limit.Error()}); encoded {
			return response
		}
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	if errors.Is(err, query.ErrResultBudget) ||
		errors.Is(err, clusterdriver.ErrGlobalIndexLookupTooLarge) ||
		errors.Is(err, query.ErrIntermediateBudget) ||
		errors.Is(err, query.ErrWorkBudget) ||
		errors.Is(err, query.ErrSpillBudget) ||
		errors.Is(err, query.ErrJoinPairBudget) ||
		errors.Is(err, query.ErrAggregateBudget) {
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	if diagnostic, ok := classifySQLDiagnostic(err); ok {
		if response, encoded := newSQLDiagnosticResponse(diagnostic); encoded {
			return response
		}
	}
	return NewErrorResponse(ErrorMalformedRequest, err.Error())
}
