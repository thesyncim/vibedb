package driver

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"unsafe"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// Bounded replicated read-reuse constants and host helpers kept unconditional
// so read-reuse slot code stays decoupled from conn/stmt internals while
// preserving exact unsafe.Sizeof accounting and zero warm allocations.
const (
	replicatedReadReuseMaxSQL          = 64 << 10
	replicatedReadReuseMaxParams       = 32
	replicatedReadReuseMaxPath         = 256
	replicatedReadReuseMaxLimit        = 256
	replicatedReadReuseResultBytes     = 128 << 10
	readReusePreparedSize              = unsafe.Sizeof(Prepared{})
	readReuseCatalogLayoutIdentitySize = unsafe.Sizeof(catalogLayoutIdentity{})
	readReuseAnySize                   = unsafe.Sizeof(any(nil))
	readReuseParamTypeSize             = unsafe.Sizeof(ParamType(0))
)

// ErrReplicatedReadReuseUnsupported falls back to the ordinary SQL path.
var ErrReplicatedReadReuseUnsupported = errors.New(
	"vibedb: replicated read reuse does not support this request",
)

func (c *conn) readReuseArgsBytes() int64 {
	if c == nil {
		return 0
	}
	return int64(cap(c.args)) * int64(readReuseAnySize)
}

func (c *conn) resetForReadReuse() error {
	if c == nil {
		return nil
	}
	if c.open {
		return ErrCursorOpen
	}
	var err error
	// Preserve bounded, scrubbed result/scalar arrays. Snapshots, plans and
	// cancellation pointers are released by the executor reset.
	c.exec.ResetReadForReuse(replicatedReadReuseResultBytes)
	err = errors.Join(err, c.joinSnapshot.Close(), c.insertSnapshot.Close(), c.querySnap.Close(), c.columnarSnap.Close())
	clear(c.args[:cap(c.args)])
	if cap(c.args) > replicatedReadReuseMaxParams {
		c.args = nil
	} else {
		c.args = c.args[:0]
	}
	c.pointDocs = store.Segment{}
	c.pointSource = query.ValidatedRawSource{}
	c.pointRead = nil
	c.pointRaw = nil
	c.pointKeyRaw = nil
	c.pointKeyEnds = nil
	c.pointKeys = nil
	c.fileRange = query.FileRangeSource{}
	c.matchKeys = nil
	c.insertSeeds = nil
	c.insertKeyRaw = nil
	c.insertSeen = nil
	c.insertTape = nil
	c.joinCatalog = nil
	c.joinSnapshot = durable.DatabaseSnapshot{}
	c.insertSnapshot = durable.Snapshot{}
	c.querySnap = durable.Snapshot{}
	c.querySnapInUse = false
	c.columnarSnap = durable.Snapshot{}
	c.colKeys = nil
	c.colDocs = nil
	c.rowset = rows{closed: true}
	c.tx = nil
	c.routing = nil
	c.open = false
	c.closed = false
	return err
}

func (s *stmt) resetReadForReuse() error {
	if !s.replicatedReadReuseEligible() || s.query == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	if s.parser != nil {
		// Drop the request context's cancellation hook before parking.
		s.parser.SetCancellationCheck(nil)
	}
	queryBytes, ok := s.query.ResetReadBindingsForReuse()
	if !ok {
		return ErrReplicatedReadReuseUnsupported
	}
	if s.primaryRange != nil && !s.primaryRangePathOwned {
		// Own only these bytes rather than retaining a larger catalog source.
		s.primaryRange.path = strings.Clone(s.primaryRange.path)
		if len(s.primaryRange.paths) != 0 {
			s.primaryRange.paths = cloneStringSlice(s.primaryRange.paths)
		}
		s.primaryRangePathOwned = true
	}
	s.reuseRetainedBytes = queryBytes
	s.closed = false
	return nil
}

func (s *stmt) readReuseRetainedBytes() (int64, bool) {
	if s == nil || s.parser == nil || s.tree == nil || s.query == nil {
		return 0, false
	}
	parserBytes, ok := s.parser.ReadPreparationRetainedBytes()
	queryBytes := s.reuseRetainedBytes
	if !ok || parserBytes < 0 || queryBytes < 0 || parserBytes > math.MaxInt64-queryBytes {
		return 0, false
	}
	total := parserBytes + queryBytes
	if !addRetainedBytes(&total, int64(unsafe.Sizeof(*s))) || !addRetainedBytes(&total, int64(unsafe.Sizeof(*s.tree))) ||
		!addRetainedBytes(&total, int64(len(s.text))+int64(len(s.origText))+int64(len(s.pointPath))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramOrder), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramKinds), unsafe.Sizeof(ParamKind(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamKinds), unsafe.Sizeof(ParamKind(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramTypes), unsafe.Sizeof(ParamType(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamTypes), unsafe.Sizeof(ParamType(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramPositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamPositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramTypePositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamTypePositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramTypeTargetDefaults), unsafe.Sizeof(bool(false))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamTypeTargetDefaults), unsafe.Sizeof(bool(false))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramColumnTypes), unsafe.Sizeof(sqlast.SQLType(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.timestampCols), unsafe.Sizeof(sqlast.TimestampTypeKind(0))) {
		return 0, false
	}
	if s.primaryRange != nil &&
		(!addRetainedBytes(&total, int64(unsafe.Sizeof(*s.primaryRange))) ||
			!addRetainedCapacityBytes(&total, cap(s.primaryRange.terms), unsafe.Sizeof(primaryRangeTerm{})) ||
			!addRetainedBytes(&total, int64(len(s.primaryRange.path)))) {
		return 0, false
	}
	return total, true
}

func (statement *stmt) preparedReadPrimaryKeyPathsMatch(primaryPaths []string) bool {
	if statement == nil || len(primaryPaths) == 0 {
		return false
	}
	if len(primaryPaths) == 1 {
		return statement.preparedReadPrimaryPath() == primaryPaths[0]
	}
	if statement.primaryRange != nil && statement.primaryRange.exactPoint &&
		len(primaryPaths) == len(statement.primaryRange.paths) {
		for i := range primaryPaths {
			if statement.primaryRange.paths[i] != primaryPaths[i] {
				return false
			}
		}
		return true
	}
	return false
}

func (statement *stmt) preparedReadPrimaryPath() string {
	if statement == nil {
		return ""
	}
	if statement.primaryPoint {
		return statement.pointPath
	} else if statement.primaryRange != nil {
		return statement.primaryRange.path
	}
	return ""
}

func replicatedReadReuseTextBound(text string) bool {
	return len(text) != 0 && len(text) <= replicatedReadReuseMaxSQL
}

func replicatedReadReuseParamTypesBound(types []ParamType) bool {
	if len(types) > replicatedReadReuseMaxParams {
		return false
	}
	for _, typ := range types {
		if typ >= ParamTypeInvalid {
			return false
		}
	}
	return true
}

func replicatedReadPathBound(path *sqlast.PathExpr) bool {
	var scratch [replicatedReadReuseMaxPath]byte
	return len(path.AppendPointer(scratch[:0])) <= len(scratch)
}

func (s *stmt) replicatedReadReuseEligible() bool {
	if s == nil || s.closed || s.parser == nil || s.tree == nil ||
		s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		s.tree.Explain || s.tree.Analyze || s.query == nil ||
		s.query.RequiresCatalog() || s.query.NumJoins() != 0 ||
		s.views != nil || s.catalogJoin || s.insertSource != nil || s.dependencies != nil ||
		s.mutation != nil || !serializableDirectRelationSelect(
		s.tree.Select, s.query.Table(),
	) {
		return false
	}
	selectTree := s.tree.Select
	if selectTree.Distinct || len(selectTree.GroupBy) != 0 ||
		selectTree.Having != nil || len(selectTree.Windows) != 0 ||
		selectTree.Offset != nil || len(selectTree.From) != 1 {
		return false
	}
	for i := range selectTree.Columns {
		column := &selectTree.Columns[i]
		if column.Path == nil || column.Scalar != nil || column.Window != nil ||
			column.Agg != sqlast.AggNone || len(column.Path.Segments) == 0 ||
			!replicatedReadPathBound(column.Path) {
			return false
		}
	}
	for i := range selectTree.OrderBy {
		term := &selectTree.OrderBy[i]
		if term.Scalar != nil || term.Path == nil || term.Output != 0 ||
			!replicatedReadPathBound(term.Path) {
			return false
		}
	}
	if s.primaryPoint || (s.primaryRange != nil && s.primaryRange.exactPoint) {
		// Point sources yield at most one row; parameterized limits stay rejected.
	} else if s.primaryRange == nil || !s.primaryRange.coversPredicate {
		return false
	}
	if selectTree.Limit != nil {
		if selectTree.FetchWithTies() || selectTree.Limit.Kind != sqlast.OperandNumber {
			return false
		}
		limit, err := strconv.ParseInt(selectTree.Limit.Text, 10, 64)
		if err != nil || limit < 0 || limit > replicatedReadReuseMaxLimit {
			return false
		}
	} else if !s.primaryPoint && (s.primaryRange == nil || !s.primaryRange.exactPoint) {
		return false
	}
	return true
}

func addRetainedBytes(total *int64, value int64) bool {
	if value < 0 || *total > math.MaxInt64-value {
		return false
	}
	*total += value
	return true
}

func addRetainedCapacityBytes(total *int64, count int, element uintptr) bool {
	bytes, overflow := boundedCapacityBytes(count, element)
	return !overflow && addRetainedBytes(total, bytes)
}

func boundedCapacityBytes(count int, element uintptr) (int64, bool) {
	if count < 0 || element == 0 {
		return 0, count < 0
	}
	if uint64(count) > uint64(math.MaxInt64)/uint64(element) {
		return 0, true
	}
	return int64(uint64(count) * uint64(element)), false
}
