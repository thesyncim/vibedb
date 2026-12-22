package shardservice

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// A shard cursor serves one read-only statement in pages from a single
// pinned data cut. The cut, the session and the operator state stay on this
// replica between pages; nothing runs between requests, so the consumer's
// pull is the only pace. One shared deadline releases abandoned cuts
// even if the server never receives another request.
const (
	// DefaultSQLCursorIdle is how long a cursor may wait for its next page
	// request before the registry closes it. Each served page
	// restarts the clock, so a slow but steady consumer never expires.
	DefaultSQLCursorIdle = 30 * time.Second
	// sqlCursorInputRows is the input page of one cursor step.
	sqlCursorInputRows = 1024
	// sqlCursorStepInputPages bounds the input one request reads while its
	// output page is still empty. A highly selective scan answers with an
	// empty, non-final page instead of holding the request open.
	sqlCursorStepInputPages = 64
	// sqlCursorWorkingBytes is each cursor's in-memory operator budget;
	// sorts and groups spill above it.
	sqlCursorWorkingBytes = replicatedSQLWorkingBytes
)

var errSQLCursorBusy = errors.New("shardservice: SQL cursor is serving another page")

type sqlCursor struct {
	registry *sqlCursorRegistry
	id       uint64
	// Identity checked on every page: the principal, serving fence and
	// statement text that opened it.
	authority serviceauthz.Authority
	fence     ReplicatedFence
	sql       string

	cut      raftservice.LinearizableDataReadCut
	session  *sqldriver.ReplicatedReadSession
	prepared *sqldriver.Prepared
	pages    sqldriver.ReplicatedPages
	pending  query.Cursor
	columns  []Column
	memory   nodemem.Reservation
	cancel   query.CancelFlag

	readApplied uint64
	state       ReplicatedMemberState
	observed    hlc.Timestamp

	lastProgress   time.Time
	prev, next     *sqlCursor
	busy           bool
	registered     bool
	closeRequested bool
}

// sqlCursorRegistry holds this server's open cursors in progress order: the
// head served a page most recently. Expiry scans from the tail and stops at
// the first cursor still inside its idle window.
type sqlCursorRegistry struct {
	mu         sync.Mutex
	byID       map[uint64]*sqlCursor
	head, tail *sqlCursor
	idle       time.Duration
	// wholeReply caps the reply served whole before a cursor opens;
	// zero means the full reply tier.
	wholeReply atomic.Int64
	now        func() time.Time
	wallClock  bool
	timer      *time.Timer
	armed      bool
	// pages counts the cursor pages served after each first page.
	pages atomic.Uint64
}

func (r *sqlCursorRegistry) init() {
	if r.byID == nil {
		r.byID = make(map[uint64]*sqlCursor)
	}
	if r.idle <= 0 {
		r.idle = DefaultSQLCursorIdle
	}
	if r.now == nil {
		r.now = time.Now
		r.wallClock = true
	}
}

func (r *sqlCursorRegistry) unlinkLocked(c *sqlCursor) {
	if c.prev != nil {
		c.prev.next = c.next
	} else {
		r.head = c.next
	}
	if c.next != nil {
		c.next.prev = c.prev
	} else {
		r.tail = c.prev
	}
	c.prev, c.next = nil, nil
}

func (r *sqlCursorRegistry) pushFrontLocked(c *sqlCursor) {
	c.next = r.head
	if r.head != nil {
		r.head.prev = c
	}
	r.head = c
	if r.tail == nil {
		r.tail = c
	}
}

// expireLocked detaches every idle cursor and returns them for closing
// outside the lock.
func (r *sqlCursorRegistry) expireLocked(now time.Time, dst []*sqlCursor) []*sqlCursor {
	for c := r.tail; c != nil; {
		prev := c.prev
		if now.Sub(c.lastProgress) < r.idle {
			break
		}
		if !c.busy {
			r.unlinkLocked(c)
			delete(r.byID, c.id)
			c.registered = false
			dst = append(dst, c)
		}
		c = prev
	}
	return dst
}

func closeSQLCursors(cursors []*sqlCursor) {
	for _, c := range cursors {
		c.release()
	}
}

// Each registry reuses one timer. Progress never resets it on the hot
// path. When it fires, recompute the next deadline from the oldest idle
// cursor. A busy cursor gets a fresh deadline in finish.
func (r *sqlCursorRegistry) armLocked(delay time.Duration) {
	if r.armed || !r.wallClock {
		return
	}
	r.armed = true
	if r.timer == nil {
		r.timer = time.AfterFunc(delay, r.expireIdle)
	} else {
		r.timer.Reset(delay)
	}
}

func (r *sqlCursorRegistry) stopLocked() {
	// If Stop loses the race, the pending callback still owns the timer.
	if r.armed && r.timer.Stop() {
		r.armed = false
	}
}

func (r *sqlCursorRegistry) armOldestLocked(now time.Time) {
	for c := r.tail; c != nil; c = c.prev {
		if !c.busy {
			r.armLocked(r.idle - now.Sub(c.lastProgress))
			return
		}
	}
}

func (r *sqlCursorRegistry) expireIdle() {
	r.mu.Lock()
	r.armed = false
	now := r.now()
	var buf [4]*sqlCursor
	expired := r.expireLocked(now, buf[:0])
	r.armOldestLocked(now)
	r.mu.Unlock()
	closeSQLCursors(expired)
}

// expire closes idle cursors. Every open, page and close calls it.
func (r *sqlCursorRegistry) expire() {
	r.mu.Lock()
	r.init()
	var buf [4]*sqlCursor
	expired := r.expireLocked(r.now(), buf[:0])
	r.mu.Unlock()
	closeSQLCursors(expired)
}

// register publishes an open cursor that has more pages.
func (r *sqlCursorRegistry) register(c *sqlCursor) {
	var id [8]byte
	r.mu.Lock()
	r.init()
	for {
		_, _ = rand.Read(id[:])
		c.id = binary.LittleEndian.Uint64(id[:])
		if _, taken := r.byID[c.id]; c.id != 0 && !taken {
			break
		}
	}
	now := r.now()
	var buf [4]*sqlCursor
	expired := r.expireLocked(now, buf[:0])
	c.registry, c.lastProgress, c.busy, c.registered = r, now, true, true
	c.closeRequested = false
	r.byID[c.id] = c
	r.pushFrontLocked(c)
	r.mu.Unlock()
	closeSQLCursors(expired)
}

// acquire claims a registered cursor for one page. A cursor that is
// missing, expired or opened by a different principal, fence or statement
// is reported as lost.
func (r *sqlCursorRegistry) acquire(request *ReplicatedRequest, inner *ShardRequest) (*sqlCursor, error) {
	r.mu.Lock()
	r.init()
	now := r.now()
	var buf [4]*sqlCursor
	expired := r.expireLocked(now, buf[:0])
	c := r.byID[inner.Cursor.ID]
	var err error
	switch {
	case c == nil || c.authority != inner.Authority || c.fence != request.Fence || c.sql != inner.SQL:
		c, err = nil, nil
	case c.busy:
		// A client that abandoned an in-flight Next can close it before
		// the page finishes. Only the serving goroutine releases its cut.
		if inner.Cursor.Op == SQLCursorClose {
			c.closeRequested = true
		}
		c, err = nil, errSQLCursorBusy
	default:
		c.busy = true
	}
	r.mu.Unlock()
	closeSQLCursors(expired)
	return c, err
}

// finish returns a claimed cursor after a page. A cursor with more pages
// records the progress and moves to the head; a finished or failed cursor
// is removed and released.
func (r *sqlCursorRegistry) finish(c *sqlCursor, keep bool) {
	if keep {
		// A parked cursor keeps its snapshot but not a read admission slot.
		c.cut.Park()
	}
	r.mu.Lock()
	if keep && !c.closeRequested {
		c.busy = false
		c.lastProgress = r.now()
		r.unlinkLocked(c)
		r.pushFrontLocked(c)
		r.armLocked(r.idle)
		r.mu.Unlock()
		return
	}
	if c.registered {
		r.unlinkLocked(c)
		delete(r.byID, c.id)
		c.registered = false
	}
	if r.head == nil {
		r.stopLocked()
	}
	r.mu.Unlock()
	c.release()
}

// A refused page is terminal. A second request to close the cursor can
// hit the same watermark, and an idle server may never see another page.
// Drop only an idle cursor matching the original owner, fence and SQL.
// This performs no read, probe or admission on behalf of the caller.
func (r *sqlCursorRegistry) refusedStep(request *ReplicatedRequest, inner *ShardRequest) {
	if r.Len() == 0 {
		return
	}
	if inner == nil {
		if len(request.Query) == 0 {
			return
		}
		inner = acquirePooledShardRequest()
		defer releasePooledShardRequest(inner)
		if decodeReplicatedSQLRequestInto(request.Query, inner) != nil {
			return
		}
	}
	if !inner.Cursor.canonical() || inner.Authority != request.Authority || (inner.Cursor.Op != SQLCursorNext && inner.Cursor.Op != SQLCursorClose) {
		return
	}
	r.remove(request, inner)
}

// The cancellation flag also trips on memory shedding. Preserve the
// SQL memory diagnostic before closing the session unbinds that flag.
func (c *sqlCursor) memoryError(err error) error {
	if err != nil && c.memory.Shed() && (errors.Is(err, query.ErrCanceled) || errors.Is(err, context.Canceled)) {
		return nodemem.ErrQueryShed
	}
	return err
}

// remove closes a matching cursor now or when its in-flight page finishes.
func (r *sqlCursorRegistry) remove(request *ReplicatedRequest, inner *ShardRequest) {
	c, err := r.acquire(request, inner)
	if err == nil && c != nil {
		r.finish(c, false)
	}
}

// closeAll releases every cursor, for server shutdown.
func (r *sqlCursorRegistry) closeAll() {
	r.mu.Lock()
	r.stopLocked()
	var all []*sqlCursor
	for c := r.head; c != nil; c = c.next {
		if !c.busy {
			all = append(all, c)
		} else {
			c.closeRequested = true
		}
	}
	for _, c := range all {
		r.unlinkLocked(c)
		delete(r.byID, c.id)
		c.registered = false
	}
	r.mu.Unlock()
	closeSQLCursors(all)
}

// Len reports the number of open cursors.
func (r *sqlCursorRegistry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byID)
}

// release frees everything the cursor pins: operator state and spill
// files, the prepared statement and session, the memory reservation and,
// last, the data cut's snapshot leases.
func (c *sqlCursor) release() {
	c.pending = query.Cursor{}
	_ = c.pages.Close()
	if c.prepared != nil {
		_ = c.prepared.Close()
		c.prepared = nil
	}
	if c.session != nil {
		_ = c.session.Close()
		c.session = nil
	}
	if c.memory.Active() {
		c.cancel.BindShed(nil)
		c.memory.Release()
	}
	_ = c.cut.Close()
}

type sqlCursorSource interface {
	NewDataReadSession(context.Context, *replicatedstate.DataReadCut, query.ExecOptions) (*sqldriver.ReplicatedReadSession, error)
}

// openSQLCursor prepares a cursor over its already pinned cut and serves
// the first page. handled is false when the statement has no resumable
// form; the caller then runs it on the materialized path over the same cut.
func (server *ReplicatedServer) openSQLCursor(
	ctx context.Context, c *sqlCursor, source sqlCursorSource, cut *replicatedstate.DataReadCut,
	request *ReplicatedRequest, inner *ShardRequest, state ReplicatedMemberState, readApplied uint64,
	observed hlc.Timestamp, semanticDirect bool, dst *ReplicatedResponse,
) (response *ReplicatedResponse, handled bool, err error) {
	if inner.PartialAggregate {
		return nil, false, nil
	}
	// From here on every handled outcome leaves the cut with the cursor,
	// which releases it on failure.
	defer func() {
		if handled && err != nil && c.registry == nil {
			err = c.memoryError(err)
			c.release()
		}
	}()
	extensions, err := ext.ManagerForImage(inner.Extensions)
	if err != nil {
		return nil, true, err
	}
	c.cancel.Reset()
	c.cancel.BindDone(ctx.Done())
	defer c.cancel.BindDone(nil)
	working := int64(sqlCursorWorkingBytes)
	if limit := inner.Cursor.WorkMemBytes; limit != 0 {
		working = limit
	}
	options := query.ExecOptions{
		Clock:  inner.SQLClock,
		Cancel: &c.cancel, ResultRows: -1, ResultBytes: -1,
		MemoryBytes: sqlCursorWorkingBytes, IntermediateBytes: working, AggregateBytes: working,
		SpillBytes: inner.Cursor.TempFileLimitBytes, Extensions: extensions,
	}
	c.memory.Begin(nodemem.Installed())
	if c.memory.Active() {
		c.cancel.BindShed(c.memory.ShedSignal())
		options.Memory = &c.memory
	}
	if c.session, err = source.NewDataReadSession(ctx, cut, options); err != nil {
		return nil, true, err
	}
	// The statement and its literals point into this text on every page, and
	// the request's bytes are reused after the first.
	sql := strings.Clone(inner.SQL)
	if c.prepared, err = prepareShardSQL(ctx, c.session, sql, inner.ParamTypes, false); err != nil {
		return nil, true, err
	}
	if err = c.prepared.OpenPages(ctx, runtimeArgs(inner.Params), &c.pages); err != nil {
		if errors.Is(err, sqldriver.ErrPagesUnsupported) {
			// The cut stays with the caller for the materialized path.
			_ = c.prepared.Close()
			_ = c.session.Close()
			c.prepared, c.session = nil, nil
			if c.memory.Active() {
				c.cancel.BindShed(nil)
				c.memory.Release()
			}
			return nil, false, nil
		}
		return nil, true, err
	}
	c.authority, c.fence, c.sql = inner.Authority, request.Fence, sql
	c.readApplied, c.state, c.observed = readApplied, state, observed
	names := c.pages.Columns()
	c.columns = make([]Column, len(names))
	for i, name := range names {
		c.columns[i] = Column{Name: strings.Clone(name), TypeOID: pgOIDJSON}
	}
	server.cursors.register(c)
	response, more, err := c.page(ctx, inner.Cursor.PageBytes, semanticDirect, dst)
	err = c.memoryError(err)
	server.cursors.finish(c, err == nil && more)
	return response, true, err
}

// stepSQLCursor serves Next and Close. A lost cursor is a definite
// statement error, never a refusal: retrying the page elsewhere cannot help.
func (server *ReplicatedServer) stepSQLCursor(
	ctx context.Context, request *ReplicatedRequest, inner *ShardRequest, state ReplicatedMemberState,
	semanticDirect bool, dst *ReplicatedResponse,
) *ReplicatedResponse {
	c, err := server.cursors.acquire(request, inner)
	// Fused reads skip the preliminary owner probe. Both ordinary pages
	// and terminal replies must use the witness from the same pinned cut.
	// Only a missing or busy cursor needs a status lookup.
	if c != nil {
		state = c.state
	} else if !validReplicatedMemberState(state) {
		probed, probeErr := server.owner.Probe(ctx, request.Fence.Group)
		if probeErr != nil || !replicatedSQLRequestMatchesState(request, inner, probed) {
			return replicatedReadSourceGoneResponseInto(dst)
		}
		state = replicatedWireState(probed)
	}
	if inner.Cursor.Op == SQLCursorClose {
		if c != nil {
			server.cursors.finish(c, false)
		}
		return sqlCursorTerminal(state, &ShardResponse{Kind: ResponseRows}, semanticDirect, dst)
	}
	if c == nil {
		msg := "shardservice: SQL cursor is gone"
		if err != nil {
			msg = err.Error()
		}
		return sqlCursorTerminal(state, NewErrorResponse(ErrorCursorLost, msg), semanticDirect, dst)
	}
	var response *ReplicatedResponse
	var more bool
	if c.memory.Shed() {
		// A page buffered before the shed may have no further execution
		// checkpoints. Release it without copying another page of rows.
		err = nodemem.ErrQueryShed
	} else {
		c.cancel.BindDone(ctx.Done())
		response, more, err = c.page(ctx, inner.Cursor.PageBytes, semanticDirect, dst)
		c.cancel.BindDone(nil)
	}
	server.cursors.pages.Add(1)
	if err != nil {
		err = c.memoryError(err)
		server.cursors.finish(c, false)
		if replicatedReadSourceGone(ctx, err) {
			return replicatedReadSourceGoneResponseInto(dst)
		}
		return sqlCursorTerminal(state, classifyError(replicatedSQLContextError(ctx, err)), semanticDirect, dst)
	}
	server.cursors.finish(c, more)
	return response
}

func sqlCursorTerminal(state ReplicatedMemberState, result *ShardResponse, semanticDirect bool, dst *ReplicatedResponse) *ReplicatedResponse {
	if state.Applied == 0 || !validReplicatedMemberState(state) {
		return replicatedReadSourceGoneResponseInto(dst)
	}
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{Kind: ReplicatedQueryResult, HasState: true, State: state, ReadApplied: state.Applied}
	if semanticDirect {
		response.sqlResult, response.sqlOwned = result, true
		return response
	}
	var encoded bytes.Buffer
	if err := EncodeResponse(&encoded, result); err != nil {
		*response = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
		return response
	}
	response.Value = encoded.Bytes()
	return response
}

// page fills one reply with whole rows up to pageBytes of cell payload. The
// first row is always taken, so a row larger than a page travels alone.
// Each page owns fresh storage: the consumer may retain its rows.
func (c *sqlCursor) page(ctx context.Context, pageBytes uint32, semanticDirect bool, dst *ReplicatedResponse) (*ReplicatedResponse, bool, error) {
	cols := len(c.columns)
	limit := int(pageBytes)
	page := sqlCursorPage{}
	if !semanticDirect {
		frame, err := beginCursorFrame(c.columns)
		if err != nil {
			return nil, false, err
		}
		page.wire = beginResultRows(frame, cols, maxFrameBody)
		defer page.abandon()
	}
	more := true
	steps := 0
fill:
	for {
		for {
			n, err := c.pending.NextRun(min(sqlCursorInputRows, maxRows-page.count), nil)
			if err != nil {
				return nil, false, err
			}
			if n == 0 {
				break
			}
			page.run.SetRun(&c.pending, cols, n)
			fit, size := page.run.Fit(0, limit)
			if fit == 0 && page.count == 0 {
				fit, size = 1, limit
			}
			c.pending.Unread(n - fit)
			if err := page.add(fit); err != nil {
				return nil, false, err
			}
			limit -= size
			if fit < n || limit <= 0 || page.count >= maxRows {
				break fill
			}
		}
		if steps == sqlCursorStepInputPages {
			break
		}
		cur, ok, err := c.pages.Next(ctx, sqlCursorInputRows)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			more = false
			c.pending = query.Cursor{}
			break
		}
		c.pending = cur
		steps++
	}
	cursorID := uint64(0)
	if more {
		cursorID = c.id
	}
	response := ensureReplicatedResponse(dst)
	*response = ReplicatedResponse{Kind: ReplicatedQueryResult, HasState: true, State: c.state, ReadApplied: c.readApplied}
	if semanticDirect {
		result := &ShardResponse{Kind: ResponseRows, Columns: c.columns, Rows: page.rows, CursorID: cursorID}
		if !c.observed.IsEmpty() {
			result.SetObservedTimestamp(c.observed)
		}
		response.sqlResult, response.sqlOwned = result, true
		return response, more, nil
	}
	frame, err := finishCursorFrame(page.finish(), c.observed, cursorID)
	if err != nil {
		return nil, false, err
	}
	response.Value = frame
	return response, more, nil
}

// sqlCursorPage collects one page: owned rows for a caller in this process,
// or the encoded reply for one behind a socket.
type sqlCursorPage struct {
	count int
	run   colwire.Rows
	rows  colwire.Rows
	wire  resultWriter
}

// add takes the first n rows of page.run, the last rows cursor returned.
func (p *sqlCursorPage) add(n int) error {
	if n == 0 {
		return nil
	}
	p.count += n
	if p.wire.StreamWriter != nil {
		run := p.run.Slice(0, n)
		if err := p.wire.EncodeRows(&run); err != nil {
			return errSQLReadFrameBound
		}
		return nil
	}
	p.rows.AppendOwned(&p.run, n)
	return nil
}

func (p *sqlCursorPage) finish() []byte {
	frame := p.wire.finish()
	p.wire = resultWriter{}
	return frame
}

func (p *sqlCursorPage) abandon() {
	if p.wire.StreamWriter != nil {
		p.wire.abandon()
	}
}

// SQLCursorCount reports the open shard cursors after closing idle ones.
func (server *ReplicatedServer) SQLCursorCount() int {
	server.cursors.expire()
	return server.cursors.Len()
}

// CloseSQLCursors closes all cursors, deferring busy cuts to their serving goroutines.
func (server *ReplicatedServer) CloseSQLCursors() { server.cursors.closeAll() }

// SetSQLCursorIdle sets how long a cursor may wait for its next page.
func (server *ReplicatedServer) SetSQLCursorIdle(idle time.Duration) {
	r := &server.cursors
	r.mu.Lock()
	r.idle = idle
	if r.head != nil {
		r.init()
		r.stopLocked()
		r.armOldestLocked(r.now())
	}
	r.mu.Unlock()
}

// SetSQLCursorWholeReply caps the reply a statement may return whole
// before it continues as a cursor; zero restores the full reply tier.
func (server *ReplicatedServer) SetSQLCursorWholeReply(bytes int) {
	server.cursors.wholeReply.Store(int64(bytes))
}

// CursorEligible reports whether req may be paged through a shard cursor.
func (r *ShardRequest) CursorEligible() bool {
	if r == nil || r.Cursor.present() {
		return false
	}
	probe := *r
	probe.Cursor = SQLCursorRequest{Op: SQLCursorOpen, PageBytes: 1}
	return validSQLCursorRequest(&probe)
}

// SQLCursorPages reports the cursor pages served after first pages.
func (server *ReplicatedServer) SQLCursorPages() uint64 { return server.cursors.pages.Load() }

// sqlCursorPool recycles the shells of cursors whose statement fit one
// reply, which is most opens.
var sqlCursorPool = sync.Pool{New: func() any { return new(sqlCursor) }}

// sqlCursorContinues reports a first-page failure that paging removes: the
// result outgrew one page, or a sort, group or join outgrew the working
// budget that paged operators spill past.
func sqlCursorContinues(err error) bool {
	return errors.Is(err, errSQLReadFrameBound) || errors.Is(err, query.ErrResultBudget) ||
		errors.Is(err, query.ErrIntermediateBudget) || errors.Is(err, query.ErrWorkBudget) ||
		errors.Is(err, query.ErrAggregateBudget) || errors.Is(err, query.ErrSpillBudget)
}
