package gateway

import (
	"context"
	"fmt"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibemem/memlife"
)

func (p *postgresStatement) Exec(context.Context, []any) (driver.Result, error) {
	return driver.Result{}, ErrExecRequiresMutation
}

type postgresWriteStatement struct {
	session                   *postgresSession
	text                      string
	kind                      sqlast.Kind
	table                     string
	insertSelectSQL           string
	insertColumns             []string
	insertOnConflictDoNothing bool
	insertOneRow              bool
	params                    int
	documents                 writeDocParamSet
	compiled                  *query.DMLStatement
	returning                 *query.Statement
	activeReturning           *returningWorkspace
	directReturningLoses      bool
	distributedTxCompatible   bool
	requireDistributedTx      bool
	// foreignKeyTx reports that the statement can break or act on a foreign
	// key under the catalog at catalogGeneration.
	foreignKeyTx      bool
	txDDLTarget       bool
	paramTypes        []driver.ParamType
	catalogGeneration uint64
	closed            bool
}

// RetainedBytes accounts the one backend-owned allocation that an ordinary
// distributed VALUES write keeps after prepare: the statement wrapper and its
// owned SQL clone. Catalog validation and parsing use temporary storage, and
// this narrow shape has no compiled semantic plan, document map, or parameter
// type sidecar. Any future path that adds one of those fields must return
// false, preserving pgwire's conservative prepared-shape charge.
func (p *postgresWriteStatement) RetainedBytes() (bytes int, ok bool) {
	if p == nil || p.closed || p.compiled != nil || p.returning != nil || !p.documents.empty() || p.paramTypes != nil || p.requireDistributedTx {
		return 0, false
	}
	if len(p.text) > int(^uint(0)>>1)-int(unsafe.Sizeof(*p)) {
		return 0, false
	}
	return int(unsafe.Sizeof(*p)) + len(p.text), true
}

func (p *postgresWriteStatement) Kind() sqlast.Kind { return p.kind }
func (p *postgresWriteStatement) ReturnsRows() bool { return p.returning != nil }
func (p *postgresWriteStatement) NumParams() int    { return p.params }
func (p *postgresWriteStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.params {
		return driver.ParamInvalid
	}
	if p.documents.has(i) {
		return driver.ParamDocument
	}
	return driver.ParamScalar
}
func (p *postgresWriteStatement) ParamPosition(i int) int { return p.documents.pos(i) }
func (p *postgresWriteStatement) ParamType(i int) driver.ParamType {
	if p == nil || i < 0 || i >= p.params {
		return driver.ParamTypeInvalid
	}
	if p.compiled == nil {
		return driver.ParamTypeUnspecified
	}
	if i >= len(p.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}
func (p *postgresWriteStatement) ParamTypePosition(i int) int {
	if p == nil || p.compiled == nil {
		return -1
	}
	return p.compiled.ParameterTypePosition(i)
}
func (p *postgresWriteStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.compiled != nil &&
		p.compiled.ParameterTypeTargetDefault(i)
}
func (p *postgresWriteStatement) ReusableForParse() bool {
	if p == nil || p.closed || p.txDDLTarget || p.session == nil ||
		p.session.txDDL != nil ||
		p.session.state == driver.SessionClosed ||
		p.session.state == driver.SessionFailedTransaction {
		return false
	}
	snapshot := p.session.backend.Executor.catalog.Current()
	return snapshot != nil && snapshot.Generation() == p.catalogGeneration
}
func (p *postgresWriteStatement) Columns() []string {
	if p.returning != nil {
		return p.returning.Columns()
	}
	return nil
}
func (p *postgresWriteStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.returning != nil {
		return p.returning.AppendSchema(dst)
	}
	return dst
}
func (s *postgresSession) takeCachedWrite(
	text string,
	parameterTypes []driver.ParamType,
) *postgresWriteStatement {
	if s.txDDL != nil || len(parameterTypes) != 0 || s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return nil
	}
	gen := snapshot.Generation()
	materialize := func(c *postgresWriteCache) *postgresWriteStatement {
		statement := &postgresWriteStatement{
			session:                 s,
			text:                    c.text,
			kind:                    c.kind,
			table:                   c.table,
			params:                  c.params,
			catalogGeneration:       c.catalogGeneration,
			distributedTxCompatible: c.distributedTxCompatible,
			foreignKeyTx:            c.foreignKeyTx,
		}
		*c = postgresWriteCache{}
		s.statements[statement] = struct{}{}
		return statement
	}
	if s.writeCache.text == text && s.writeCache.text != "" && s.writeCache.catalogGeneration == gen {
		return materialize(&s.writeCache)
	}
	for i := range s.writeCacheExtra {
		if s.writeCacheExtra[i].text == text && s.writeCacheExtra[i].text != "" && s.writeCacheExtra[i].catalogGeneration == gen {
			return materialize(&s.writeCacheExtra[i])
		}
	}
	return nil
}

func (s *postgresSession) retainWrite(statement *postgresWriteStatement) {
	if s == nil || s.txDDL != nil || s.state == driver.SessionClosed || statement == nil ||
		statement.txDDLTarget ||
		statement.text == "" || statement.compiled != nil || statement.returning != nil ||
		!statement.documents.empty() || statement.paramTypes != nil ||
		statement.insertSelectSQL != "" || statement.insertColumns != nil ||
		statement.insertOnConflictDoNothing || statement.requireDistributedTx ||
		len(statement.text) > maxPostgresReadCacheSQLBytes ||
		statement.params > maxPostgresReadCacheParameters {
		return
	}
	if s.writeCache.text != "" {
		last := len(s.writeCacheExtra) - 1
		copy(s.writeCacheExtra[1:], s.writeCacheExtra[:last])
		s.writeCacheExtra[0] = s.writeCache
	}
	s.writeCache = postgresWriteCache{
		text:                    statement.text,
		kind:                    statement.kind,
		table:                   statement.table,
		params:                  statement.params,
		catalogGeneration:       statement.catalogGeneration,
		distributedTxCompatible: statement.distributedTxCompatible,
		foreignKeyTx:            statement.foreignKeyTx,
	}
}

func (p *postgresWriteStatement) Close() error {
	if !p.closed && p.session != nil {
		p.session.retainWrite(p)
	}
	p.closed = true
	p.text = ""
	p.documents.clear()
	p.paramTypes = nil
	if p.compiled != nil {
		p.compiled.Release()
		p.compiled = nil
	}
	if p.activeReturning != nil {
		p.detachReturning()
	} else if p.returning != nil {
		p.returning.Release()
		p.returning = nil
	}
	delete(p.session.statements, p)
	return nil
}

// Computed cells may borrow the projection's expression buffers. Transfer
// the plan to its open cursor on Close or when a second portal needs it.
func (p *postgresWriteStatement) detachReturning() {
	w := p.activeReturning
	w.owner = nil
	w.detached = p.returning
	p.activeReturning = nil
	p.returning = nil
}

func (p *postgresWriteStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if p.returning == nil {
		return fmt.Errorf("gateway: mutation returns no rows")
	}
	if p.activeReturning != nil {
		var parser sqlast.Parser
		tree := new(sqlast.Statement)
		snap := p.session.backend.Executor.catalog.Current()
		err := snap.parseSQL(ctx, &parser, tree, p.text)
		if err == nil {
			err = (gatewayColumnResolver{snapshot: snap, session: p.session}).bindTypes(ctx, tree, make([]sqlast.SQLType, tree.Params()))
		}
		if err != nil {
			return err
		}
		next, err := query.PrepareParsedStatement(p.text, statementReturningSelect(tree))
		if err != nil {
			return err
		}
		p.detachReturning()
		p.returning = next
	}
	// RETURNING only reads the written images, in mutation order. A segment
	// avoids creating a database, primary index and synthetic keys per write.
	w := returningWorkspaces.Get()
	if w.closeRows == nil {
		w.closeRows = w.release
	}
	_, docs, err := p.execWrite(ctx, args, &w.image)
	if err != nil {
		w.recycle()
		return err
	}
	var src query.Source
	if len(docs) == 1 {
		w.size = len(docs[0])
		w.raw.Bind(docs[0])
		src = query.FromValidatedRaw(&w.raw)
	} else {
		for _, doc := range docs {
			w.size += len(doc)
			if _, err := w.docs.Append(doc); err != nil {
				w.discard()
				return err
			}
		}
		src = query.FromSegment(&w.docs)
	}
	s := p.session
	w.exec.Options = query.ExecOptions{
		Clock:  p.session.clock.current,
		Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Sequences: s.sequenceSession(), Extensions: s.queryExtensions(), Settings: s.settings,
	}
	cursor, err := p.returning.RunInto(&w.exec, src, nil)
	if err != nil {
		w.discard()
		return err
	}
	if err := rows.SetMaterialized(cursor, w.closeRows); err != nil {
		w.discard()
		return err
	}
	w.owner = p
	p.activeReturning = w
	return nil
}

// The cursor exclusively owns the workspace until Close, even if the
// statement is closed or executed again before the rows are consumed.
var returningWorkspaces memlife.Pool[returningWorkspace]

type returningWorkspace struct {
	image     returningImage
	raw       query.ValidatedRawSource
	owner     *postgresWriteStatement
	detached  *query.Statement
	docs      store.Segment
	exec      query.Exec
	size      int
	closeRows func() error
}

func (w *returningWorkspace) discard() {
	w.exec.Release()
	w.exec.Options = query.ExecOptions{}
}

func (w *returningWorkspace) release() error {
	if w.owner != nil {
		w.owner.activeReturning = nil
		w.owner = nil
	} else {
		w.detached.Release()
		w.detached = nil
	}
	w.recycle()
	return nil
}

func (w *returningWorkspace) recycle() {
	w.image.row[0] = nil
	if cap(w.image.buf) > 16<<10 || w.docs.Len() > 64 || w.size > 16<<10 || w.exec.Result.RetainedBytes() > 64<<10 {
		w.discard()
		return
	}
	w.raw.Bind(nil)
	w.docs.Reset()
	w.size = 0
	w.exec.ResetReadForReuse(64 << 10)
	returningWorkspaces.Put(w)
}

const (
	maxRetainedPostgresWriteParams         = 256
	maxRetainedPostgresWriteParamTextBytes = 4 << 10
	maxRetainedPostgresWriteParamPayload   = 4 << 10
)

func appendReturningDocID(dst []byte, i int) []byte {
	if i >= 0 && i < 100_000_000 {
		var buf [8]byte
		v := i
		for pos := 7; pos >= 0; pos-- {
			buf[pos] = byte('0' + v%10)
			v /= 10
		}
		return append(dst, buf[:]...)
	}
	return fmt.Appendf(dst, "%08d", i)
}

func postgresWriteParam(value any, document bool) (shardservice.Param, error) {
	var buf []byte
	return postgresWriteParamInto(value, document, &buf)
}

func postgresRawValueWriteParam(v vibejson.RawValue, document bool) shardservice.Param {
	raw := v.TrimSpace().Src
	if document {
		return shardservice.DocumentBytesParam(raw)
	}
	if _, isNum := v.NumberBytes(); isNum {
		return shardservice.NumberBytesParam(raw)
	}
	return shardservice.StringBytesParam(raw)
}

func postgresWriteParamInto(value any, document bool, textBuf *[]byte) (shardservice.Param, error) {
	var param shardservice.Param
	switch v := value.(type) {
	case nil:
		param = shardservice.NullParam()
	case bool:
		param = shardservice.BoolParam(v)
	case *bool:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.BoolParam(*v)
		}
	case string:
		param = shardservice.StringParam(v)
	case *string:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.StringParam(*v)
		}
	case []byte:
		param = shardservice.StringBytesParam(v)
	case *[]byte:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.StringBytesParam(*v)
		}
	case uint:
		start := len(*textBuf)
		*textBuf = strconv.AppendUint(*textBuf, uint64(v), 10)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case int:
		start := len(*textBuf)
		*textBuf = strconv.AppendInt(*textBuf, int64(v), 10)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case int64:
		start := len(*textBuf)
		*textBuf = strconv.AppendInt(*textBuf, v, 10)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case *int64:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			start := len(*textBuf)
			*textBuf = strconv.AppendInt(*textBuf, *v, 10)
			end := len(*textBuf)
			param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
		}
	case float64:
		start := len(*textBuf)
		*textBuf = strconv.AppendFloat(*textBuf, v, 'g', -1, 64)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case *float64:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			start := len(*textBuf)
			*textBuf = strconv.AppendFloat(*textBuf, *v, 'g', -1, 64)
			end := len(*textBuf)
			param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
		}
	case query.Number:
		param = shardservice.NumberParam(string(v))
	case *query.Number:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.NumberParam(string(*v))
		}
	case vibejson.RawValue:
		param = postgresRawValueWriteParam(v, document)
	case *vibejson.RawValue:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = postgresRawValueWriteParam(*v, document)
		}
	default:
		return param, fmt.Errorf("gateway: unsupported PostgreSQL parameter %T", value)
	}
	if document {
		if param.Kind == shardservice.ParamString {
			param.Kind = shardservice.ParamDocument
		} else if param.Kind != shardservice.ParamDocument {
			return param, ErrPlanParameters
		}
	}
	if !param.Valid() {
		return param, ErrPlanParameters
	}
	return param, nil
}

func argsHaveRawJSONContainer(args []any) bool {
	for _, arg := range args {
		var rv vibejson.RawValue
		switch v := arg.(type) {
		case vibejson.RawValue:
			rv = v
		case *vibejson.RawValue:
			if v == nil {
				continue
			}
			rv = *v
		default:
			continue
		}
		if _, isNum := rv.NumberBytes(); !isNum {
			return true
		}
	}
	return false
}

// One session-local parse arena serves all short distributed writes. The
// syntax tree borrows owned statement text and holds the column types and
// typed literals of one catalog generation, so a later generation parses
// again; schema, routes and triggers are resolved on every execution.
type postgresWriteScratch struct {
	text       string
	generation uint64
	parser     sqlast.Parser
	stmt       sqlast.Statement
	types      []sqlast.SQLType // as in postgresStatement.columnTypes
}
