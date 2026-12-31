package pgwire

import (
	"context"
	"errors"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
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

// pendingDirectExec is one queued, not-yet-written response for a
// direct-pipeline-deferred statement, answered in submission order by
// drainDirectPending.
type pendingDirectExec struct {
	// pooled and text apply only to pendingDirectExecResult.
	pooled *directPooledSession
	text   string
	// conflict metadata prevents out-of-order execution of dependent writes
	// across pooled backend sessions while preserving parallelism for
	// provably disjoint single-key operations.
	conflictTable  string
	conflictKeyCol string
	conflictKey    directPipelineKey
	kind           pendingDirectKind
	conflictKind   sqlast.Kind
	conflictHasKey bool
	// txStatus applies only to pendingDirectReadyForQuery.
	txStatus byte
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

func (p *directPooledSession) releasePrepared(text string, st BackendStatement, cached bool) {
	if cached {
		p.evict(text)
	} else {
		_ = st.Close()
	}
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
			p.releasePrepared(job.text, prepared, cached)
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

func (s *session) canDeferPipeline(stmt *prepared) bool {
	return stmt != nil && stmt.pipelineDeferred && !s.activeRoleSet &&
		s.defaultTransactionMode().autocommits() &&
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
	if p.state == portalExhausted || s.activeRoleSet || !s.defaultTransactionMode().autocommits() || (s.sql != nil && s.sql.State() != sqldriver.SessionIdle) {
		if err := s.drainDirectPendingIfAny(); err != nil {
			return true, err
		}
		if s.failed {
			return true, nil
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
		if s.failed {
			return true, nil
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
		if s.failed {
			return true, nil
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

// drainDirectPendingIfAny is drainDirectPending guarded by a length check,
// for call sites on a path that doesn't already know the queue is non-empty.
func (s *session) drainDirectPendingIfAny() error {
	if len(s.directPending) == 0 {
		return nil
	}
	return s.drainDirectPending()
}

func (s *session) drainRemainingDirectPending(rest []pendingDirectExec) {
	for _, rem := range rest {
		if rem.kind == pendingDirectExecResult && rem.pooled != nil {
			<-rem.pooled.doneCh
			s.directPool <- rem.pooled
		}
	}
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
			if !s.failed {
				s.w.parseComplete()
			}
		case pendingDirectBindComplete:
			if !s.failed {
				s.w.bindComplete()
			}
		case pendingDirectNoData:
			if !s.failed {
				s.w.noData()
			}
		case pendingDirectExecResult:
			<-item.pooled.doneCh
			resKind := item.pooled.resKind
			resRows := item.pooled.resRows
			resErr := item.pooled.resErr
			s.directPool <- item.pooled
			if s.failed {
				continue
			}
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
					s.drainRemainingDirectPending(s.directPending[i+1:])
					clear(s.directPending)
					s.directPending = s.directPending[:0]
					s.resetDirectPipelineContext()
					return resErr
				}
				s.failed = true
				s.w.errorResponse(pg)
				if pg.severity == "FATAL" {
					s.drainRemainingDirectPending(s.directPending[i+1:])
					clear(s.directPending)
					s.directPending = s.directPending[:0]
					s.resetDirectPipelineContext()
					_ = s.flush()
					return pg
				}
			} else {
				s.w.commandCompleteRuntime(resKind, resRows, "")
			}
		case pendingDirectReadyForQuery:
			s.failed = false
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
