package pgwire

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// directPipelineDepth bounds concurrent in-flight direct writes per
// connection. It matches gatewayruntime's postgresDirectPool lane count so
// this pipeline can never present more concurrent direct writes than the
// backend already provisions capacity for.
const directPipelineDepth = 16

// pendingDirectKind distinguishes the queue items directPending can hold.
// The three handshake kinds carry no data and are never waited on — they
// exist so a deferred statement's ParseComplete/BindComplete/NoData are
// answered in the same submission-ordered queue as its eventual
// CommandComplete, instead of being written immediately and landing ahead of
// an earlier statement's still-pending result.
type pendingDirectKind uint8

const (
	pendingDirectParseComplete pendingDirectKind = iota
	pendingDirectBindComplete
	pendingDirectNoData
	pendingDirectExecResult
	// pendingDirectReadyForQuery is a Sync's own ReadyForQuery, queued
	// instead of written immediately when finishExtendedBatch finds more
	// already buffered to read — see its comment for why.
	pendingDirectReadyForQuery
)

// directPreparedCacheMaxEntries bounds the per-pooled-session prepared
// statement cache for pipelined async DML writes.
const directPreparedCacheMaxEntries = 32

type directExecWork struct {
	ctx      context.Context
	clock    query.Clock
	timeout  time.Duration
	text     string
	rawSQL   string
	kind     sqlast.Kind
	args     []any
	srv      *Server
	dbName   string
	userName string
}

type directCachedStmt struct {
	key  string
	stmt BackendStatement
}

// directPooledSession pairs one borrowed BackendSession with a small FIFO
// cache of prepared statements validated by BackendStatementParseReuser
// (layoutEpoch). Each pooled session is owned by at most one goroutine at a
// time, so its cache needs no lock.
type directPooledSession struct {
	sess    BackendSession
	cache   bytemap.Table[uint32]
	entries []directCachedStmt

	// Long-lived worker state for pipelined autocommit writes. At most one
	// job is in flight per pooled session at any time (guarded by directPool).
	workCh        chan directExecWork
	doneCh        chan struct{}
	workerDone    chan struct{}
	detachedArgs  []any
	detachedSlots []boundValueSlot
	detachedBuf   []byte
	clockCtx      query.ClockContext
	resKind       sqlast.Kind
	resRows       int64
	resErr        error
}

func (p *directPooledSession) startWorker() {
	if p.workCh != nil {
		return
	}
	p.workCh = make(chan directExecWork, 1)
	p.doneCh = make(chan struct{}, 1)
	p.workerDone = make(chan struct{})
	go p.workerLoop()
}

func (p *directPooledSession) workerLoop() {
	defer close(p.workerDone)
	const maxSerializationRetries = 8
	for job := range p.workCh {
		var execStart time.Time
		if job.srv != nil && job.srv.stmtStats != nil {
			execStart = time.Now()
		}
		p.resKind = 0
		p.resRows = 0
		p.resErr = nil
		var execCtx context.Context = &p.clockCtx
		p.clockCtx.Context, p.clockCtx.Clock = job.ctx, job.clock
		if job.ctx == nil {
			p.clockCtx.Context = context.Background()
		}
		var cancelTimeout context.CancelFunc
		if job.timeout > 0 {
			execCtx, cancelTimeout = context.WithTimeout(execCtx, job.timeout)
		}
		for attempt := 0; ; attempt++ {
			if err := execCtx.Err(); err != nil {
				p.resErr = err
				break
			}
			var (
				prepared BackendStatement
				cached   bool
				prepErr  error
			)
			if attempt == 0 {
				prepared, cached, prepErr = p.getOrPrepare(execCtx, job.text)
			} else {
				p.evict(job.text)
				prepared, prepErr = p.sess.Prepare(execCtx, job.text)
			}
			if prepErr != nil {
				p.resErr = prepErr
				break
			}
			result, execErr := prepared.Exec(execCtx, job.args)
			if execErr == nil {
				if !cached {
					if reuser, ok := prepared.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
						p.store(job.text, prepared)
					} else {
						_ = prepared.Close()
					}
				}
				if job.srv != nil && job.srv.stmtStats != nil {
					job.srv.recordStatementStat(job.dbName, job.userName, job.rawSQL, time.Since(execStart), result.RowsAffected)
				}
				p.resKind = job.kind
				p.resRows = result.RowsAffected
				break
			}
			if cached {
				p.evict(job.text)
			} else {
				_ = prepared.Close()
			}
			if execCtx.Err() != nil {
				p.resErr = execCtx.Err()
				break
			}
			if pg, ok := classifiedProtocolError(asPGErrorIn(execErr, job.text)); ok &&
				pg.code == sqlstateSerializationFailure && attempt < maxSerializationRetries {
				continue
			}
			p.resErr = execErr
			break
		}
		if cancelTimeout != nil {
			cancelTimeout()
		}
		p.doneCh <- struct{}{}
	}
}

func (p *directPooledSession) getOrPrepare(ctx context.Context, text string) (st BackendStatement, cached bool, err error) {
	if idx, ok := p.cache.GetString(text); ok {
		existing := p.entries[idx].stmt
		if reuser, ok := existing.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
			return existing, true, nil
		}
		p.evict(text)
	}
	st, err = p.sess.Prepare(ctx, text)
	if err != nil {
		return nil, false, err
	}
	if reuser, ok := st.(BackendStatementParseReuser); ok && reuser.ReusableForParse() {
		p.store(text, st)
		return st, true, nil
	}
	return st, false, nil
}

func (p *directPooledSession) reindexEntriesFrom(start int) {
	for i := start; i < len(p.entries); i++ {
		p.cache.PutString(p.entries[i].key, uint32(i))
	}
}

func (p *directPooledSession) removeEntryAt(idx int) {
	old := p.entries[idx]
	if old.stmt != nil {
		_ = old.stmt.Close()
	}
	p.cache.DeleteString(old.key)
	copy(p.entries[idx:], p.entries[idx+1:])
	p.entries[len(p.entries)-1] = directCachedStmt{}
	p.entries = p.entries[:len(p.entries)-1]
	p.reindexEntriesFrom(idx)
}

func (p *directPooledSession) store(text string, st BackendStatement) {
	if idx, exists := p.cache.GetString(text); exists {
		p.removeEntryAt(int(idx))
	}
	for len(p.entries) >= directPreparedCacheMaxEntries {
		p.removeEntryAt(0)
	}
	p.cache.PutString(text, uint32(len(p.entries)))
	p.entries = append(p.entries, directCachedStmt{key: text, stmt: st})
}

func (p *directPooledSession) evict(text string) {
	if idx, ok := p.cache.GetString(text); ok {
		p.removeEntryAt(int(idx))
	}
}

func (p *directPooledSession) clearCache() {
	if p == nil {
		return
	}
	for i := range p.entries {
		if p.entries[i].stmt != nil {
			_ = p.entries[i].stmt.Close()
		}
	}
	p.cache.Reset()
	clear(p.entries)
	p.entries = p.entries[:0]
}

func (p *directPooledSession) close() error {
	if p == nil {
		return nil
	}
	if p.workCh != nil {
		close(p.workCh)
		<-p.workerDone
		p.workCh = nil
		p.doneCh = nil
		p.workerDone = nil
	}
	p.clearCache()
	_ = p.cache.Close()
	p.entries = nil
	p.detachedArgs = nil
	p.detachedSlots = nil
	p.detachedBuf = nil
	if p.sess != nil {
		return p.sess.Close()
	}
	return nil
}

// pendingDirectExec is one queued, not-yet-written response for a
// direct-pipeline-deferred statement, answered in submission order by
// drainDirectPending.
type pendingDirectExec struct {
	kind pendingDirectKind
	// pooled and text apply only to pendingDirectExecResult.
	pooled *directPooledSession
	text   string
	// conflict metadata prevents out-of-order execution of dependent writes
	// across pooled backend sessions while preserving parallelism for
	// provably disjoint single-key operations.
	conflictTable  string
	conflictKind   sqlast.Kind
	conflictKeyCol string
	conflictKey    directPipelineKey
	conflictHasKey bool
	// txStatus applies only to pendingDirectReadyForQuery.
	txStatus byte
}

const (
	directPipelineKeyKindNone uint8 = iota
	directPipelineKeyKindNull
	directPipelineKeyKindBool
	directPipelineKeyKindInt64
	directPipelineKeyKindUint64
	directPipelineKeyKindFloat64
	directPipelineKeyKindNumber
	directPipelineKeyKindString
	directPipelineKeyKindBytes
)

// directPipelineKey is a comparable, allocation-free key value extracted from
// a pipelined write's literal or bound parameter. Any string/bytes field views
// an owned immutable buffer (lowered SQL for literals, or pooled.detachedBuf
// for in-flight parameterized writes) and never allocates.
type directPipelineKey struct {
	kind uint8
	i64  int64
	u64  uint64
	str  string
}

type directPipelineKeySource uint8

const (
	directPipelineKeyUnknown directPipelineKeySource = iota
	directPipelineKeyParam
	directPipelineKeyLiteral
)

type directPipelineSpec struct {
	table      string
	kind       sqlast.Kind
	keyCol     string
	keySource  directPipelineKeySource
	keyParam   int
	keyLiteral directPipelineKey
}

// directPipelineEligible reports whether stmt is a plain autocommit mutation
// this backend can run on a borrowed, independent BackendSession instead of
// s.sql. It must return no rows (the caller already restricts to that case)
// and must not be schema DDL or session-role control, which must execute
// directly on s.sql.
func directPipelineEligible(sqlSession BackendSession, stmt *prepared) bool {
	if stmt == nil || stmt.runtime == nil || stmt.runtime.ReturnsRows() || isSessionLocalStatement(stmt.runtime) {
		return false
	}
	if !autocommitWrites(sqlSession) && !directAutocommit(sqlSession) {
		return false
	}
	kind := stmt.runtime.Kind()
	// A routine can depend on session state and touch more than one key.
	if runtimeKindIsDDL(kind) || kind == sqlast.KindCloseCursor || kind == sqlast.KindCall || kind == sqlast.KindDo || kind == sqlast.KindMerge || kind == sqlast.KindSetRole || kind == sqlast.KindResetRole {
		return false
	}
	return true
}

func (s *session) canDeferPipeline(stmt *prepared) bool {
	return stmt != nil && stmt.pipelineDeferred && !s.activeRoleSet &&
		(s.sql == nil || s.sql.State() == sqldriver.SessionIdle)
}

// acquireDirectSession returns a spare backend session for a pipelined write,
// reusing one released by an earlier completed write when available and
// otherwise creating a new one up to directPipelineDepth. A nil, nil result
// means the pool is at capacity; the caller falls back to the ordinary
// synchronous path rather than wait, so a single connection never queues more
// concurrent direct writes than the backend provisioned lanes for.
func (s *session) acquireDirectSession() (*directPooledSession, error) {
	if s.directPool == nil {
		s.directPool = make(chan *directPooledSession, directPipelineDepth)
	}
	select {
	case pooled := <-s.directPool:
		return pooled, nil
	default:
	}
	if s.directCreated >= directPipelineDepth {
		return nil, nil
	}
	sess, err := s.server.backend.NewSession(s.operationContext(), SessionIdentity{User: s.user, Database: s.database})
	if err != nil {
		return nil, err
	}
	s.directCreated++
	return &directPooledSession{sess: sess}, nil
}

func analyzeDirectPipelineSpec(lowered string) directPipelineSpec {
	parsed, err := sqlast.ParseStatement(lowered)
	if err != nil || parsed == nil {
		return directPipelineSpec{}
	}
	extractOperand := func(op sqlast.Operand) (directPipelineKeySource, int, directPipelineKey) {
		switch op.Kind {
		case sqlast.OperandParam:
			return directPipelineKeyParam, op.Ordinal, directPipelineKey{}
		case sqlast.OperandString:
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindString, str: op.Text}
		case sqlast.OperandNumber:
			return directPipelineKeyLiteral, 0, parseNumericPipelineKey(op.Text)
		case sqlast.OperandBool:
			var b uint64
			if op.Bool {
				b = 1
			}
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindBool, u64: b}
		case sqlast.OperandNull:
			return directPipelineKeyLiteral, 0, directPipelineKey{kind: directPipelineKeyKindNull}
		default:
			return directPipelineKeyUnknown, 0, directPipelineKey{}
		}
	}
	extractWhereEq := func(sel *sqlast.SelectStmt) (string, directPipelineKeySource, int, directPipelineKey) {
		if sel == nil || sel.Where == nil || len(sel.From) != 1 || sel.Where.Kind != sqlast.ExprCompare || sel.Where.Op != sqlast.OpEq || sel.Where.RightPath != nil || sel.Where.Subquery != nil || sel.Where.Path == nil || len(sel.Where.Path.Segments) != 1 || sel.Where.Path.Segments[0].IsIndex {
			return "", directPipelineKeyUnknown, 0, directPipelineKey{}
		}
		src, param, lit := extractOperand(sel.Where.Value)
		if src == directPipelineKeyUnknown {
			return "", directPipelineKeyUnknown, 0, directPipelineKey{}
		}
		return asciiLowerIfUpper(sel.Where.Path.Segments[0].Key), src, param, lit
	}
	switch parsed.Kind {
	case sqlast.KindInsert:
		ins := parsed.Insert
		if ins == nil || ins.Source != nil || len(ins.Rows) != 1 || ins.HasConflictAction() || len(ins.Columns) == 0 || len(ins.Rows[0].Values) != len(ins.Columns) || len(ins.Rows[0].Exprs) != 0 {
			return directPipelineSpec{table: asciiLowerIfUpper(parsed.Table()), kind: parsed.Kind}
		}
		if ins.Columns[0] == nil || len(ins.Columns[0].Segments) != 1 || ins.Columns[0].Segments[0].IsIndex {
			return directPipelineSpec{table: asciiLowerIfUpper(ins.Table), kind: parsed.Kind}
		}
		src, param, lit := extractOperand(ins.Rows[0].Values[0])
		return directPipelineSpec{
			table:      asciiLowerIfUpper(ins.Table),
			kind:       sqlast.KindInsert,
			keyCol:     asciiLowerIfUpper(ins.Columns[0].Segments[0].Key),
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	case sqlast.KindUpdate:
		upd := parsed.Update
		if upd == nil {
			return directPipelineSpec{}
		}
		col, src, param, lit := extractWhereEq(upd.Filter)
		return directPipelineSpec{
			table:      asciiLowerIfUpper(upd.Table),
			kind:       sqlast.KindUpdate,
			keyCol:     col,
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	case sqlast.KindDelete:
		del := parsed.Delete
		if del == nil {
			return directPipelineSpec{}
		}
		col, src, param, lit := extractWhereEq(del.Filter)
		return directPipelineSpec{
			table:      asciiLowerIfUpper(del.Table),
			kind:       sqlast.KindDelete,
			keyCol:     col,
			keySource:  src,
			keyParam:   param,
			keyLiteral: lit,
		}
	default:
		return directPipelineSpec{table: asciiLowerIfUpper(parsed.Table()), kind: parsed.Kind}
	}
}

func parseNumericPipelineKey(s string) directPipelineKey {
	start, end := 0, len(s)
	for start < end && isPGWhitespace(s[start]) {
		start++
	}
	for end > start && isPGWhitespace(s[end-1]) {
		end--
	}
	s = s[start:end]
	if len(s) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	neg := false
	num := s
	switch num[0] {
	case '-':
		neg = true
		num = num[1:]
	case '+':
		num = num[1:]
	}
	if len(num) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	dot := -1
	for i := 0; i < len(num); i++ {
		b := num[i]
		if b >= '0' && b <= '9' {
			continue
		}
		if b == '.' && dot < 0 {
			dot = i
			continue
		}
		return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
	}
	intPart := num
	if dot >= 0 {
		intPart = num[:dot]
		fracPart := num[dot+1:]
		for len(fracPart) > 0 && fracPart[len(fracPart)-1] == '0' {
			fracPart = fracPart[:len(fracPart)-1]
		}
		if len(fracPart) > 0 {
			trimmed := s
			if trimmed[0] == '+' {
				trimmed = trimmed[1:]
			}
			for len(trimmed) > 0 && trimmed[len(trimmed)-1] == '0' {
				trimmed = trimmed[:len(trimmed)-1]
			}
			if !neg {
				for len(trimmed) > 1 && trimmed[0] == '0' && trimmed[1] != '.' {
					trimmed = trimmed[1:]
				}
			}
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: trimmed}
		}
	}
	for len(intPart) > 0 && intPart[0] == '0' {
		intPart = intPart[1:]
	}
	if len(intPart) == 0 {
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}
	}
	var mag uint64
	for i := 0; i < len(intPart); i++ {
		d := uint64(intPart[i] - '0')
		if mag > (math.MaxUint64-d)/10 {
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
		}
		mag = mag*10 + d
	}
	if neg {
		const maxNegMag = uint64(1) << 63
		if mag > maxNegMag {
			return directPipelineKey{kind: directPipelineKeyKindNumber, str: s}
		}
		if mag == maxNegMag {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: math.MinInt64}
		}
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: -int64(mag)}
	}
	if mag <= math.MaxInt64 {
		return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(mag)}
	}
	return directPipelineKey{kind: directPipelineKeyKindUint64, u64: mag}
}

func float64PipelineKey(v float64) directPipelineKey {
	if !math.IsNaN(v) && !math.IsInf(v, 0) {
		if v == 0 {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}
		}
		if v >= -9223372036854775808.0 && v < 9223372036854775808.0 && math.Trunc(v) == v {
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}
		}
	}
	return directPipelineKey{kind: directPipelineKeyKindFloat64, u64: math.Float64bits(v)}
}

func resolveDirectPipelineKey(spec directPipelineSpec, args []any) (directPipelineKey, bool) {
	if spec.table == "" || spec.keyCol == "" {
		return directPipelineKey{}, false
	}
	switch spec.keySource {
	case directPipelineKeyLiteral:
		return spec.keyLiteral, true
	case directPipelineKeyParam:
		if spec.keyParam < 0 || spec.keyParam >= len(args) {
			return directPipelineKey{}, false
		}
		switch v := args[spec.keyParam].(type) {
		case nil:
			return directPipelineKey{kind: directPipelineKeyKindNull}, true
		// Pointer-shaped scalar boxes from portal.valueSlots (bindArgs hot path):
		case *int64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: *v}, true
		case *query.Number:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return parseNumericPipelineKey(string(*v)), true
		case *string:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindString, str: *v}, true
		case *float64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return float64PipelineKey(*v), true
		case *bool:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			var b uint64
			if *v {
				b = 1
			}
			return directPipelineKey{kind: directPipelineKeyKindBool, u64: b}, true
		case *[]byte:
			if v == nil || *v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindBytes, str: byteview.String(*v)}, true
		case *int32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int16:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int8:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *int:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *uint64:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			if *v <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: *v}, true
		case *uint32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(*v)}, true
		case *float32:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return float64PipelineKey(float64(*v)), true
		// Value scalar types:
		case int64:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: v}, true
		case int32:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int16:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int8:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case int:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint64:
			if v <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: v}, true
		case uint32:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint16:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint8:
			return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
		case uint:
			if uint64(v) <= math.MaxInt64 {
				return directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(v)}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindUint64, u64: uint64(v)}, true
		case query.Number:
			return parseNumericPipelineKey(string(v)), true
		case string:
			return directPipelineKey{kind: directPipelineKeyKindString, str: v}, true
		case []byte:
			if v == nil {
				return directPipelineKey{kind: directPipelineKeyKindNull}, true
			}
			return directPipelineKey{kind: directPipelineKeyKindBytes, str: byteview.String(v)}, true
		case float64:
			return float64PipelineKey(v), true
		case float32:
			return float64PipelineKey(float64(v)), true
		case bool:
			var b uint64
			if v {
				b = 1
			}
			return directPipelineKey{kind: directPipelineKeyKindBool, u64: b}, true
		default:
			return directPipelineKey{}, false
		}
	default:
		return directPipelineKey{}, false
	}
}

func isNumericPipelineKeyKind(kind uint8) bool {
	return kind == directPipelineKeyKindInt64 ||
		kind == directPipelineKeyKindUint64 ||
		kind == directPipelineKeyKindFloat64 ||
		kind == directPipelineKeyKindNumber
}

func hasNumericExponent(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			return true
		}
	}
	return false
}

func hasNegLeadingZero(s string) bool {
	return len(s) > 2 && s[0] == '-' && s[1] == '0' && s[2] != '.'
}

func directPipelineKeysConflict(a, b directPipelineKey) bool {
	if a == b {
		return true
	}
	if a.kind == directPipelineKeyKindNumber || b.kind == directPipelineKeyKindNumber {
		if isNumericPipelineKeyKind(a.kind) && isNumericPipelineKeyKind(b.kind) {
			if a.kind != b.kind || hasNumericExponent(a.str) || hasNumericExponent(b.str) ||
				hasNegLeadingZero(a.str) || hasNegLeadingZero(b.str) {
				return true
			}
		}
	}
	return false
}

func (s *session) directPipelineConflicts(spec directPipelineSpec, keyVal directPipelineKey, hasKey bool) bool {
	for i := range s.directPending {
		item := &s.directPending[i]
		if item.kind != pendingDirectExecResult {
			continue
		}
		if !hasKey || !item.conflictHasKey {
			return true
		}
		if item.conflictTable == spec.table {
			if item.conflictKind != spec.kind || item.conflictKeyCol != spec.keyCol || directPipelineKeysConflict(item.conflictKey, keyVal) {
				return true
			}
		}
	}
	return false
}

func (s *session) ensureDirectPipelineContext() context.Context {
	s.cancelMu.Lock()
	defer s.cancelMu.Unlock()
	if s.directCtx == nil {
		s.directCtx, s.directCancel = context.WithCancel(s.operationContext())
		if s.cancelShutdown || s.queryCancel.Canceled() {
			s.directCancel()
		}
	}
	return s.directCtx
}

func (s *session) resetDirectPipelineContext() {
	s.cancelMu.Lock()
	if s.directCancel != nil {
		s.directCancel()
		s.directCancel = nil
		s.directCtx = nil
	}
	s.cancelMu.Unlock()
}

// executeRuntimeExecAsync submits an eligible autocommit mutation on a
// borrowed session and returns immediately without waiting for its durable
// commit, so the read loop can go on to parse, bind, and submit the next
// pipelined statement. Responses are held until drainDirectPending or
// finishExtendedBatch answers them, strictly in submission order.
//
// It returns handled=false when the statement is ineligible or the pipeline
// is momentarily at capacity; the caller then runs the ordinary synchronous
// path, which itself provides backpressure.
func (s *session) executeRuntimeExecAsync(p *portal) (handled bool, err error) {
	stmt := p.stmt
	if !stmt.pipelineDeferred {
		return false, nil
	}
	// stmt.pipelineDeferred means Parse (and Bind, and Describe, via
	// answerOrDefer) already queued this statement's handshake instead of
	// answering it directly. A path below that returns an error is safe
	// unchanged: every error reaches rejectExtended, which drains first (see
	// its comment) before reporting it. A path that falls through to the
	// ordinary synchronous executeRuntimeExec, though, is about to write a
	// CommandComplete directly — exactly the write answerOrDefer would drain
	// for, so it must drain here for the same reason.
	if p.state == portalExhausted || s.activeRoleSet || (s.sql != nil && s.sql.State() != sqldriver.SessionIdle) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		return false, nil
	}
	if s.takeCancel() {
		return true, s.queryCanceledError()
	}
	keyVal, hasKey := resolveDirectPipelineKey(stmt.pipelineSpec, p.args)
	if s.directPipelineConflicts(stmt.pipelineSpec, keyVal, hasKey) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
	}
	pooled, err := s.acquireDirectSession()
	if err != nil {
		return true, err
	}
	if pooled == nil {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		return false, nil
	}
	s.invalidateRuntimePortals(p)
	pooled.startWorker()
	args := detachBoundArgsInto(p.args, &pooled.detachedArgs, &pooled.detachedSlots, &pooled.detachedBuf)
	storedKey := keyVal
	if hasKey && storedKey.str != "" && stmt.pipelineSpec.keySource == directPipelineKeyParam {
		// Re-resolve from detached args so conflictKey.str views pooled.detachedBuf
		// (immutable until drainDirectPending returns pooled) rather than p.argStore.
		storedKey, hasKey = resolveDirectPipelineKey(stmt.pipelineSpec, args)
	}
	// lowered is what stmt.runtime was itself compiled from (numbered
	// parameters and schema-qualification already rewritten, see prepare);
	// stmt.sql is the original client text, kept only for error messages.
	pooled.workCh <- directExecWork{
		ctx:      s.ensureDirectPipelineContext(),
		clock:    s.clockCtx.Clock,
		timeout:  s.statementTimeout,
		text:     stmt.lowered,
		rawSQL:   stmt.sql,
		kind:     stmt.runtime.Kind(),
		args:     args,
		srv:      s.server,
		dbName:   s.database,
		userName: s.user,
	}
	p.state = portalExhausted
	s.directPending = append(s.directPending, pendingDirectExec{
		kind:           pendingDirectExecResult,
		pooled:         pooled,
		text:           stmt.sql,
		conflictTable:  stmt.pipelineSpec.table,
		conflictKind:   stmt.pipelineSpec.kind,
		conflictKeyCol: stmt.pipelineSpec.keyCol,
		conflictKey:    storedKey,
		conflictHasKey: hasKey,
	})
	return true, nil
}

// detachBoundArgs returns an owned copy of portal-bound arguments safe to read
// concurrently after the portal is rebound by a subsequent pipelined Bind
// message. Portal-bound scalars point into portal.valueSlots and alias
// portal.argStore / portal.decodeStore via byteview.String, so a shallow
// slices.Clone(p.args) races with the next Bind on the unnamed portal.
//
// All scalar boxes and byte payloads are packed into at most two contiguous
// backing allocations (one []boundValueSlot and one []byte arena) so heap
// allocations remain O(1) regardless of parameter count while preserving the
// exact pointer-shaped scalar types expected by the SQL runtime.
func detachBoundArgs(args []any) []any {
	var out []any
	var slots []boundValueSlot
	var buf []byte
	return detachBoundArgsInto(args, &out, &slots, &buf)
}

func detachBoundArgsInto(args []any, outPtr *[]any, slotsPtr *[]boundValueSlot, bufPtr *[]byte) []any {
	if len(args) == 0 {
		return nil
	}
	var totalBytes int
	var needSlots bool
	for _, a := range args {
		switch v := a.(type) {
		case *string:
			if v != nil {
				needSlots = true
				totalBytes += len(*v)
			}
		case *query.Number:
			if v != nil {
				needSlots = true
				totalBytes += len(*v)
			}
		case *int64:
			if v != nil {
				needSlots = true
			}
		case *float64:
			if v != nil {
				needSlots = true
			}
		case *bool:
			if v != nil {
				needSlots = true
			}
		case *[]byte:
			if v != nil {
				totalBytes += len(*v)
			}
		case string:
			needSlots = true
			totalBytes += len(v)
		case query.Number:
			needSlots = true
			totalBytes += len(v)
		case []byte:
			totalBytes += len(v)
		case vibejson.RawValue:
			totalBytes += len(v.Src)
		}
	}
	out := *outPtr
	if cap(out) < len(args) {
		out = make([]any, len(args))
	} else {
		out = out[:len(args)]
		clear(out)
	}
	*outPtr = out
	var slots []boundValueSlot
	if needSlots {
		slots = *slotsPtr
		if cap(slots) < len(args) {
			slots = make([]boundValueSlot, len(args))
		} else {
			slots = slots[:len(args)]
			clear(slots)
		}
		*slotsPtr = slots
	}
	var buf []byte
	if totalBytes > 0 {
		buf = *bufPtr
		if cap(buf) < totalBytes {
			buf = make([]byte, 0, totalBytes)
		} else {
			buf = buf[:0]
		}
	}
	copyString := func(s string) string {
		if len(s) == 0 {
			return ""
		}
		start := len(buf)
		buf = append(buf, s...)
		return byteview.String(buf[start:len(buf):len(buf)])
	}
	copyBytes := func(b []byte) []byte {
		if b == nil {
			return nil
		}
		if len(b) == 0 {
			return []byte{}
		}
		start := len(buf)
		buf = append(buf, b...)
		return buf[start:len(buf):len(buf)]
	}
	for i, a := range args {
		switch v := a.(type) {
		case nil:
			out[i] = nil
		case *string:
			if v != nil {
				slots[i].text = copyString(*v)
				out[i] = &slots[i].text
			}
		case *query.Number:
			if v != nil {
				slots[i].number = query.Number(copyString(string(*v)))
				out[i] = &slots[i].number
			}
		case *int64:
			if v != nil {
				slots[i].integer = *v
				out[i] = &slots[i].integer
			}
		case *float64:
			if v != nil {
				slots[i].floating = *v
				out[i] = &slots[i].floating
			}
		case *bool:
			if v != nil {
				slots[i].boolean = *v
				out[i] = &slots[i].boolean
			}
		case *[]byte:
			if v != nil {
				b := copyBytes(*v)
				out[i] = &b
			}
		case string:
			slots[i].text = copyString(v)
			out[i] = &slots[i].text
		case query.Number:
			slots[i].number = query.Number(copyString(string(v)))
			out[i] = &slots[i].number
		case []byte:
			out[i] = copyBytes(v)
		case vibejson.RawValue:
			out[i] = vibejson.RawValue{Src: copyBytes(v.Src)}
		default:
			out[i] = a
		}
	}
	if cap(buf) <= 16<<10 {
		*bufPtr = buf[:0]
	} else {
		*bufPtr = nil
	}
	return out
}

// drainDirectPendingIfAny is drainDirectPending guarded by a length check,
// for call sites on a path that doesn't already know the queue is non-empty.
func (s *session) drainDirectPendingIfAny() error {
	if len(s.directPending) == 0 {
		return nil
	}
	return s.drainDirectPending()
}

// drainDirectPending waits for every currently queued direct write, in
// submission order, and writes its deferred response. Because a single raft
// group commits log entries strictly in submission order, entries already
// resolve in the order they must be answered in — this never reorders.
func (s *session) drainDirectPending() error {
	for i := range s.directPending {
		item := s.directPending[i]
		switch item.kind {
		case pendingDirectParseComplete:
			s.w.parseComplete()
		case pendingDirectBindComplete:
			s.w.bindComplete()
		case pendingDirectNoData:
			s.w.noData()
		case pendingDirectExecResult:
			<-item.pooled.doneCh
			resKind := item.pooled.resKind
			resRows := item.pooled.resRows
			resErr := item.pooled.resErr
			s.directPool <- item.pooled
			if resErr != nil {
				if !isUnknownOutcomeError(resErr) {
					if errors.Is(resErr, context.DeadlineExceeded) {
						resErr = statementTimeoutCanceled()
					} else if errors.Is(resErr, context.Canceled) {
						resErr = s.queryCanceledError()
					}
				}
				pg, ok := classifiedProtocolError(asPGErrorIn(resErr, item.text))
				if !ok {
					// Drain remaining in-flight pooled workers back to directPool
					// so closeDirectPool can stop every goroutine cleanly.
					for j := i + 1; j < len(s.directPending); j++ {
						if rem := s.directPending[j]; rem.kind == pendingDirectExecResult && rem.pooled != nil {
							<-rem.pooled.doneCh
							s.directPool <- rem.pooled
						}
					}
					clear(s.directPending)
					s.directPending = s.directPending[:0]
					s.resetDirectPipelineContext()
					return resErr
				}
				s.w.errorResponse(pg)
			} else {
				s.w.commandCompleteRuntime(resKind, resRows, "")
			}
		case pendingDirectReadyForQuery:
			if item.txStatus == statusIdle {
				s.writePendingNotifications()
			}
			s.w.readyForQuery(item.txStatus)
		}
	}
	clear(s.directPending)
	s.directPending = s.directPending[:0]
	s.resetDirectPipelineContext()
	return s.flush()
}

func (s *session) clearDirectPoolCaches() {
	if s.directPool == nil {
		return
	}
	n := len(s.directPool)
	for i := 0; i < n; i++ {
		select {
		case pooled := <-s.directPool:
			pooled.clearCache()
			s.directPool <- pooled
		default:
			return
		}
	}
}
