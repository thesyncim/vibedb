package gateway

import (
	"context"
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	// ErrReplicatedSQLReadUnsupported fences SQL whose exact result cannot be
	// represented by one positional native document lookup. In particular,
	// joins, projections, ranges, aggregates, ordering, and limits continue
	// through the ordinary SQL executor; this API never silently weakens them.
	ErrReplicatedSQLReadUnsupported = errors.New(
		"gateway: SQL read shape is unavailable for replicated point batches",
	)
	// ErrReplicatedSQLReadMixed refuses a batch that crosses the RF3 and legacy
	// authorities. A request cannot partially run through one of each.
	ErrReplicatedSQLReadMixed = errors.New(
		"gateway: SQL read batch mixes replicated and non-replicated tables",
	)
)

// ReplicatedSQLBatchReadRequest is an ordered set of exact-primary-key SELECT
// statements. Use SELECT "$doc" for a whole document on any table. A star
// only qualifies when the catalog leaves it as a single document.
// There is no target-count ceiling: the packed request,
// result, and uint32 ordinal representation are the admission bounds.
type ReplicatedSQLBatchReadRequest struct {
	Queries        []Query
	MaxResultBytes uint32
}

// ReadSQLBatch lowers supported SELECTs directly to ReadScatterBatch's RF3
// path. Each successful position is the raw whole document selected by the
// corresponding query. The returned observation vector contains one honest
// ReadIndex cut per exact group; it is deliberately not a global MVCC snapshot.
// Any lower, route, intent, admission, or shard failure returns a zero result.
// A proven absent table gets one bounded catalog refresh before lowering again.
func (reader *ReplicatedDataReader) ReadSQLBatch(
	ctx context.Context,
	request ReplicatedSQLBatchReadRequest,
) (ReplicatedTableScatterReadResult, error) {
	if err := validateReplicatedSQLBatchReadRequest(reader, ctx, request); err != nil {
		return ReplicatedTableScatterReadResult{}, err
	}
	result, generation, err := reader.readSQLBatchPinned(ctx, request)
	if err == nil {
		return result, nil
	}
	if errors.Is(err, ErrTableNotPlaced) {
		if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
			return ReplicatedTableScatterReadResult{}, preserveCatalogMiss(err, refreshErr)
		}
		result, _, err = reader.readSQLBatchPinned(ctx, request)
		return result, err
	}
	for provesCatalogBehind(err) {
		// The replica applied a route this catalog does not publish yet; the
		// read executed nowhere. Wait for the covering publication, re-resolve.
		if _, waitErr := reader.awaitRouteConvergence(ctx, err); waitErr != nil {
			return ReplicatedTableScatterReadResult{}, waitErr
		}
		result, generation, err = reader.readSQLBatchPinned(ctx, request)
		if err == nil {
			return result, nil
		}
	}
	if !errors.Is(err, raftservice.ErrServingFence) {
		return result, err
	}
	if refreshErr := reader.refreshAfterFence(ctx, generation); refreshErr != nil {
		return ReplicatedTableScatterReadResult{}, errors.Join(err, refreshErr)
	}
	result, _, err = reader.readSQLBatchPinned(ctx, request)
	return result, err
}

func validateReplicatedSQLBatchReadRequest(
	reader *ReplicatedDataReader,
	ctx context.Context,
	request ReplicatedSQLBatchReadRequest,
) error {
	if reader == nil || reader.catalog == nil || reader.executor == nil || ctx == nil ||
		len(request.Queries) == 0 || request.MaxResultBytes == 0 ||
		request.MaxResultBytes > replicatedstate.MaxPointReadBatchBytes {
		return ErrReplicatedDataRead
	}
	count := uint64(len(request.Queries))
	if count > uint64(^uint32(0)) ||
		4+(count+7)/8+count*4 > uint64(request.MaxResultBytes) {
		return ErrReplicatedReadAdmission
	}
	// Bound parser/binder input before touching a catalog or network. Parameter
	// payload is borrowed and SQL is already caller-owned, but both influence
	// cold lowering work and therefore count against the physical batch bound.
	inputBytes := uint64(8)
	for queryIndex := range request.Queries {
		query := &request.Queries[queryIndex]
		if len(query.SQL) == 0 {
			return ErrReplicatedSQLReadUnsupported
		}
		if len(query.Params) > maxGatewaySQLParameters ||
			len(query.ParamTypes) > maxGatewaySQLParameters {
			return ErrReplicatedReadAdmission
		}
		if err := validateSQLParameterTypes(query.Params, query.ParamTypes); err != nil {
			return err
		}
		queryBytes := uint64(8) + uint64(len(query.SQL))
		queryBytes += uint64(len(query.ParamTypes))
		for paramIndex := range query.Params {
			if !query.Params[paramIndex].Valid() {
				return ErrPlanParameters
			}
			queryBytes += 8 + uint64(len(query.Params[paramIndex].Bytes))
		}
		if inputBytes > replicatedstate.MaxPointReadBatchBytes ||
			queryBytes > replicatedstate.MaxPointReadBatchBytes-inputBytes {
			return ErrReplicatedReadAdmission
		}
		inputBytes += queryBytes
	}
	// Semantic analysis happens only after the complete batch passed physical
	// admission above. In particular, neither parsing nor catalog access can be
	// amplified with an oversized parameter-type vector.
	if err := validateTypedQueriesSemantic(ctx, request.Queries); err != nil {
		return err
	}
	return nil
}

type sqlBatchReadWorkspace struct {
	points      []ReplicatedTableBatchPoint
	keyArena    []byte
	argsBuf     []any
	numArgsBuf  []query.Number
	strArgsBuf  []string
	bound       BoundPlan
	bindScratch planBindScratch
}

func (ws *sqlBatchReadWorkspace) reset() {
	ws.bound = BoundPlan{}
	clear(ws.points)
	if cap(ws.points) > 1024 {
		ws.points = nil
	} else {
		ws.points = ws.points[:0]
	}
	if cap(ws.keyArena) > 64<<10 {
		ws.keyArena = nil
	} else {
		ws.keyArena = ws.keyArena[:0]
	}
	clear(ws.argsBuf)
	if cap(ws.argsBuf) > 256 {
		ws.argsBuf = nil
	} else {
		ws.argsBuf = ws.argsBuf[:0]
	}
	clear(ws.numArgsBuf)
	if cap(ws.numArgsBuf) > 256 {
		ws.numArgsBuf = nil
	} else {
		ws.numArgsBuf = ws.numArgsBuf[:0]
	}
	clear(ws.strArgsBuf)
	if cap(ws.strArgsBuf) > 256 {
		ws.strArgsBuf = nil
	} else {
		ws.strArgsBuf = ws.strArgsBuf[:0]
	}
}

var sqlBatchReadWorkspacePool = sync.Pool{
	New: func() any {
		return &sqlBatchReadWorkspace{}
	},
}

func (reader *ReplicatedDataReader) readSQLBatchPinned(
	ctx context.Context,
	request ReplicatedSQLBatchReadRequest,
) (ReplicatedTableScatterReadResult, uint64, error) {
	lease := reader.catalog.pinCurrent()
	if lease.snapshot == nil {
		return ReplicatedTableScatterReadResult{}, 0, ErrNoCatalog
	}
	defer lease.release()

	ws := sqlBatchReadWorkspacePool.Get().(*sqlBatchReadWorkspace)
	defer func() {
		ws.reset()
		sqlBatchReadWorkspacePool.Put(ws)
	}()
	points, err := lowerReplicatedSQLBatchReadInto(ctx, lease.snapshot, request.Queries, ws)
	if err != nil {
		return ReplicatedTableScatterReadResult{}, lease.generation, err
	}
	return reader.readScatterBatchSnapshot(ctx, ReplicatedTableBatchReadRequest{
		Points: points, MaxResultBytes: request.MaxResultBytes,
	}, lease.snapshot, lease.generation)
}

func lowerReplicatedSQLBatchReadInto(
	ctx context.Context,
	snapshot *Snapshot,
	queries []Query,
	ws *sqlBatchReadWorkspace,
) ([]ReplicatedTableBatchPoint, error) {
	if snapshot == nil || len(queries) == 0 {
		return nil, ErrReplicatedSQLReadUnsupported
	}
	if cap(ws.points) < len(queries) {
		ws.points = make([]ReplicatedTableBatchPoint, len(queries))
	} else {
		ws.points = ws.points[:len(queries)]
	}
	points := ws.points
	needArena := min(len(queries), 256) * 32
	if cap(ws.keyArena) < needArena {
		ws.keyArena = make([]byte, 0, needArena)
	}
	keyArena := ws.keyArena[:0]
	seenReplicated, seenLegacy := false, false
	for queryIndex := range queries {
		query := &queries[queryIndex]
		var args []any
		var err error
		args, ws.argsBuf, ws.numArgsBuf, ws.strArgsBuf, err = queryRuntimeArgsRefInto(
			query.Params, ws.argsBuf, ws.numArgsBuf, ws.strArgsBuf,
		)
		if err != nil {
			return nil, err
		}
		prepared, err := snapshot.Prepare(ctx, query.SQL)
		if err != nil {
			return nil, err
		}
		if prepared.statement.Kind != sqlast.KindSelect || prepared.statement.Select == nil {
			return nil, ErrReplicatedSQLReadUnsupported
		}
		if err := prepared.bindIntoWithScratch(args, &ws.bound, &ws.bindScratch); err != nil {
			return nil, err
		}
		bound := &ws.bound
		entry, replicated := snapshot.replicatedTableAtBytes(byteview.Bytes(bound.table))
		if !replicated {
			seenLegacy = true
			if seenReplicated {
				return nil, ErrReplicatedSQLReadMixed
			}
			continue
		}
		seenReplicated = true
		if seenLegacy {
			return nil, ErrReplicatedSQLReadMixed
		}
		profile, ok := snapshot.replicatedTableProfileAt(entry)
		if !ok || !replicatedSQLWholeDocumentPointSelect(
			prepared.statement.Select, profile.PrimaryKeys,
		) {
			return nil, ErrReplicatedSQLReadUnsupported
		}
		tuple, ok := replicatedSQLExactConstraint(bound.constraints, len(profile.PrimaryKeys))
		if !ok {
			return nil, ErrReplicatedSQLReadUnsupported
		}
		start := len(keyArena)
		appended, ok := appendReplicatedSQLTupleKey(keyArena, tuple.slice())
		keyLen := len(appended) - start
		if !ok || keyLen == 0 || keyLen > int(profile.MaxKeyBytes) || keyLen > replication.MaxMutationKeyBytes {
			return nil, ErrReplicatedSQLReadUnsupported
		}
		keyArena = appended
		points[queryIndex] = ReplicatedTableBatchPoint{
			Table: byteview.Bytes(bound.table),
			Key:   keyArena[start:len(keyArena):len(keyArena)],
		}
	}
	ws.keyArena = keyArena
	if !seenReplicated {
		return nil, ErrReplicatedSQLReadUnsupported
	}
	return points, nil
}

func replicatedSQLWholeDocumentPointSelect(
	statement *sqlast.SelectStmt,
	primaries []string,
) bool {
	if statement == nil || statement.Distinct || len(statement.Windows) != 0 ||
		statement.Correlation != nil || len(statement.Columns) != 1 ||
		!replicatedSQLExactPrimaryFilter(statement, primaries) {
		return false
	}
	// The parser labels the explicit document root "$doc". The empty
	// source-zero path proves it is the root, even if a field is aliased "$doc".
	column := statement.Columns[0]
	return column.Agg == sqlast.AggNone && column.Path != nil &&
		column.Window == nil && column.Scalar == nil &&
		(column.Alias == "" || column.Alias == sqlast.DocumentColumn) &&
		column.Path.Source == 0 && column.Path.MergedUsing == 0 &&
		len(column.Path.Segments) == 0
}
