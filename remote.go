package vibedb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Remote is a single-consumer native SQL session. Prepared statements are
// scoped to this connection. The client never reconnects or replays writes.
type Remote struct {
	conn             net.Conn
	watch            *remoteWatch
	state            SessionState
	send, recv, data packet
	plans            map[*remotePlan]struct{}
	direct           remotePlan
	active           *remotePlan
	result           query.Result
	cells            []query.Cell
	decoded          []byte
	portalData       []byte
	portals          []string
	readScratch      *remoteReadScratch
	portalScratch    *remotePortalScratch
	ordinal          int
	preview          bool
	previewData      packet
	consumed         byte
}

var _ DB = (*Remote)(nil)

// OpenRemote takes ownership of an authenticated stream to ServeRemote.
// Use TLS with peer verification across untrusted networks. Cancellation
// during a request closes the connection to avoid consuming a stale reply.
func OpenRemote(ctx context.Context, conn net.Conn) (*Remote, error) {
	if conn == nil {
		return nil, ErrRemoteProtocol
	}
	r := &Remote{conn: conn, plans: make(map[*remotePlan]struct{})}
	r.direct.owner = r
	r.direct.handle = driver.NewBackendPrepared(&r.direct)
	hello, err := r.call(ctx, r.send.start(helloOp))
	if err != nil {
		r.abort(err)
		return nil, err
	}
	r.preview = len(hello) > 0 && hello[0]&remotePreview != 0
	return r, nil
}

func (r *Remote) State() SessionState {
	if r == nil || r.conn == nil {
		return driver.SessionClosed
	}
	return r.state
}

// A transaction often uses one context for every round trip. Subscribe
// once per Done channel. The unbuffered switch fences cancellation from
// the previous context, while the atomic flag protects idle connections.
type remoteWatch struct {
	change  chan (<-chan struct{})
	current <-chan struct{} // accessed only by the caller
	armed   atomic.Bool
}

func (w *remoteWatch) run(c net.Conn, done <-chan struct{}) {
	for {
		select {
		case next, ok := <-w.change:
			if !ok {
				return
			}
			done = next
		case <-done:
			if w.armed.Swap(false) {
				c.Close()
				return
			}
			done = nil
		}
	}
}

func (r *Remote) stopWatcher() {
	if r.watch != nil {
		close(r.watch.change)
		r.watch = nil
	}
}

func (r *Remote) abort(err error) error {
	r.stopWatcher()
	r.state = driver.SessionClosed
	if r.conn != nil {
		r.conn.Close()
		r.conn = nil
	}
	return err
}
func (r *Remote) call(ctx context.Context, p packet) (packet, error) {
	if r.State() == driver.SessionClosed {
		return nil, driver.ErrSessionClosed
	}
	op := p[3]
	if r.active != nil && op != releaseOp {
		return nil, driver.ErrCursorOpen
	}
	if ctx == nil {
		return nil, errors.New("vibedb: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(p)-remoteHeader > remoteLimit {
		return nil, ErrRemoteLimit
	}
	if cap(p) <= 1<<20 {
		r.send = p[:0]
	} else {
		r.send = nil
	}
	done := ctx.Done()
	if done != nil {
		if r.watch == nil {
			r.watch = &remoteWatch{change: make(chan (<-chan struct{})), current: done}
			go r.watch.run(r.conn, done)
		} else if done != r.watch.current {
			r.watch.change <- done
			r.watch.current = done
		}
		r.watch.armed.Store(true)
		// Cancellation may have been observed while the connection was idle
		// between the initial context check and arming this request.
		if err := ctx.Err(); err != nil {
			if !r.watch.armed.Swap(false) {
				return nil, r.abort(err)
			}
			return nil, err
		}
	}
	if r.preview && r.active == nil && (op == queryOp || r.consumed > 0 || op == releaseOp) {
		p[3] |= (1 + r.consumed) << 4
		r.consumed = 0
	}
	err := p.send(r.conn)
	var status byte
	var body packet
	if err == nil {
		dst := &r.recv
		if op == queryOp {
			dst = &r.data
		}
		status, body, err = dst.readFrame(r.conn, nil)
	}
	if done != nil && !r.watch.armed.Swap(false) {
		err = ctx.Err()
	}
	if err != nil || len(body) == 0 || body[0] > byte(driver.SessionClosed) {
		if err == nil {
			err = ErrRemoteProtocol
		}
		if op == execOp || op == commitOp || op == queryOp {
			err = errors.Join(ErrRemoteOutcomeUnknown, err)
		}
		return nil, r.abort(errors.Join(ctx.Err(), err))
	}
	r.state = SessionState(body[0])
	body = body[1:]
	if cap(r.recv) > 1<<20 {
		r.recv = nil
	}
	if status != 0 {
		if status == remoteSQLStateStatus && len(body) >= 6 && validRemoteSQLState(string(body[1:6])) {
			causeCode := body[0]
			sqlstate := string(body[1:6])
			msg := string(body[6:])
			var cause error
			if int(causeCode) < len(remoteErrors) {
				cause = remoteErrors[causeCode]
				if op == queryOp && cause == ErrRemoteLimit {
					cause = errors.Join(cause, ErrRemoteOutcomeUnknown)
				}
			}
			return nil, &remoteError{msg: msg, cause: cause, sqlstate: sqlstate}
		}
		msg := string(body)
		if int(status) < len(remoteErrors) {
			cause := remoteErrors[status]
			if op == queryOp && cause == ErrRemoteLimit {
				// RETURNING may already have published before encoding failed.
				cause = errors.Join(cause, ErrRemoteOutcomeUnknown)
			}
			return nil, &remoteError{msg: msg, cause: cause}
		}
		return nil, errors.New(msg)
	}
	return body, nil
}

type remoteError struct {
	msg      string
	cause    error
	sqlstate string
}

func (e *remoteError) Error() string    { return e.msg }
func (e *remoteError) Unwrap() error    { return e.cause }
func (e *remoteError) SQLState() string { return e.sqlstate }

func (r *Remote) Close() error {
	if r == nil {
		return nil
	}
	r.stopWatcher()
	var err error
	if r.conn != nil {
		// Closing the transport also releases all server plans and rolls back.
		err = r.conn.Close()
		r.conn = nil
	}
	if r.active != nil {
		_ = r.active.handle.Close()
	}
	for p := range r.plans {
		_ = p.handle.Close()
	}
	r.direct.Names = nil
	r.direct.Schema = nil
	r.send, r.recv = nil, nil
	r.releaseScratch()
	return err
}
func (r *Remote) control(ctx context.Context, p packet) error {
	b, err := r.call(ctx, p)
	if err == nil && !b.done() {
		return r.abort(ErrRemoteProtocol)
	}
	return err
}
func (r *Remote) Begin(ctx context.Context, opts TxOptions) error {
	if r == nil {
		return driver.ErrSessionClosed
	}
	return r.control(ctx, append(r.send.start(beginOp), boolByte(opts.ReadOnly), byte(opts.Isolation)))
}
func (r *Remote) Commit(ctx context.Context) error {
	if r == nil {
		return driver.ErrSessionClosed
	}
	return r.control(ctx, r.send.start(commitOp))
}
func (r *Remote) Rollback(ctx context.Context) error {
	if r == nil {
		return driver.ErrSessionClosed
	}
	if ctx != nil && ctx.Err() != nil {
		ctx = context.WithoutCancel(ctx)
	}
	if plan := r.active; plan != nil {
		if err := plan.handle.CloseCursor(); err != nil {
			return errors.Join(err, r.control(ctx, r.send.start(rollbackOp)))
		}
	}
	return r.control(ctx, r.send.start(rollbackOp))
}
func (r *Remote) Savepoint(ctx context.Context, name string) error {
	if r == nil {
		return driver.ErrSessionClosed
	}
	return r.control(ctx, append(r.send.start(saveOp), name...))
}
func (r *Remote) RollbackTo(ctx context.Context, name string) error {
	if r == nil {
		return driver.ErrSessionClosed
	}
	return r.control(ctx, append(r.send.start(rollbackToOp), name...))
}
func (r *Remote) ReleaseSavepoint(ctx context.Context, name string) error {
	if r == nil {
		return driver.ErrSessionClosed
	}
	return r.control(ctx, append(r.send.start(releaseSaveOp), name...))
}
func (r *Remote) Tables(ctx context.Context) ([]TableInfo, error) {
	if r == nil {
		return nil, driver.ErrSessionClosed
	}
	b, err := r.call(ctx, r.send.start(tablesOp))
	if err != nil {
		return nil, err
	}
	var tables []TableInfo
	if json.Unmarshal(b, &tables) != nil {
		return nil, r.abort(ErrRemoteProtocol)
	}
	return tables, nil
}
func (r *Remote) PrepareInsert(ctx context.Context, table string, cols ...string) (*Prepared, error) {
	if r == nil {
		return nil, driver.ErrSessionClosed
	}
	text, err := driver.InsertSQL(table, cols...)
	if err != nil {
		return nil, err
	}
	return r.Prepare(ctx, text)
}
func (r *Remote) Prepare(ctx context.Context, text string) (*Prepared, error) {
	if r == nil {
		return nil, driver.ErrSessionClosed
	}
	if len(text) > remoteLimit {
		return nil, ErrRemoteLimit
	}
	b, err := r.call(ctx, append(r.send.start(prepareOp), text...))
	if err != nil {
		return nil, err
	}
	p := &remotePlan{owner: r}
	if json.Unmarshal(b, &p.descriptor) != nil || p.ID == 0 || len(p.Names) > 65535 {
		return nil, r.abort(ErrRemoteProtocol)
	}
	p.handle = driver.NewBackendPrepared(p)
	r.plans[p] = struct{}{}
	return p.handle, nil
}
func (r *Remote) Query(ctx context.Context, text string, args ...any) (*Cursor, error) {
	c := new(Cursor)
	if err := r.QueryInto(ctx, text, args, c); err != nil {
		return nil, err
	}
	return c, nil
}
func (r *Remote) QueryInto(ctx context.Context, text string, args []any, dst *Cursor) error {
	if r.State() == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	r.direct.text = text
	err := r.direct.handle.QueryInto(ctx, args, dst)
	r.direct.text = ""
	return err
}
func (r *Remote) Exec(ctx context.Context, text string, args ...any) (Result, error) {
	if r == nil {
		return Result{}, driver.ErrSessionClosed
	}
	r.direct.text = text
	res, err := r.direct.Exec(ctx, args)
	r.direct.text = ""
	return res, err
}

type remotePlan struct {
	descriptor
	owner  *Remote
	handle *Prepared
	text   string
}

func (p *remotePlan) Kind() sqlast.Kind { return p.Statement }
func (p *remotePlan) ReturnsRows() bool { return p.Rows }
func (p *remotePlan) NumParams() int    { return len(p.Params) }
func (p *remotePlan) param(i int) remoteParam {
	if i < 0 || i >= len(p.Params) {
		return remoteParam{Kind: driver.ParamInvalid, Type: driver.ParamTypeInvalid, Position: -1, TypePosition: -1}
	}
	return p.Params[i]
}
func (p *remotePlan) ParamKind(i int) driver.ParamKind  { return p.param(i).Kind }
func (p *remotePlan) ParamType(i int) driver.ParamType  { return p.param(i).Type }
func (p *remotePlan) ParamPosition(i int) int           { return p.param(i).Position }
func (p *remotePlan) ParamTypePosition(i int) int       { return p.param(i).TypePosition }
func (p *remotePlan) ParamTypeTargetDefault(i int) bool { return p.param(i).TargetDefault }
func (p *remotePlan) Columns() []string                 { return p.Names }
func (p *remotePlan) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return append(dst, p.Schema...)
}
func (p *remotePlan) Close() error {
	r := p.owner
	delete(r.plans, p)
	if r.State() == driver.SessionClosed || p.ID == 0 {
		return nil
	}
	return r.control(context.Background(), r.send.start(releaseOp).uint(p.ID))
}
func (p *remotePlan) execute(ctx context.Context, op byte, args []any) (packet, error) {
	r := p.owner
	if len(args) > maxRemoteParams || len(p.text) > remoteLimit {
		return nil, ErrRemoteLimit
	}
	b := r.send.start(op).uint(p.ID)
	if p.ID == 0 {
		b = b.text(p.text)
	}
	b = b.uint(uint32(len(args)))
	for _, arg := range args {
		var err error
		b, err = b.argument(arg)
		if err != nil {
			return nil, err
		}
		if len(b) > remoteHeader+remoteLimit {
			return nil, ErrRemoteLimit
		}
	}
	return r.call(ctx, b)
}
func (p *remotePlan) Exec(ctx context.Context, args []any) (Result, error) {
	b, err := p.execute(ctx, execOp, args)
	if err != nil {
		return Result{}, err
	}
	if len(b) != 8 {
		return Result{}, p.owner.abort(errors.Join(ErrRemoteProtocol, ErrRemoteOutcomeUnknown))
	}
	return Result{RowsAffected: int64(binary.LittleEndian.Uint64(b))}, nil
}

func (p *remotePlan) describe(b *packet, borrow bool) bool {
	n := int(b.u32())
	if n < 0 || n > 65535 {
		return false
	}
	if cap(p.Names) < n {
		// The inline scratch may outlive the larger replacement.
		clear(p.Names)
		p.Names = make([]string, n)
	}
	if n < len(p.Names) {
		clear(p.Names[n:])
	}
	p.Names = p.Names[:n]
	for i := range p.Names {
		v := b.bytes()
		if borrow {
			p.Names[i] = byteview.String(v)
		} else if string(v) != p.Names[i] {
			p.Names[i] = string(v)
		}
	}
	n = int(b.u32())
	if n < 0 || n > 65535 {
		return false
	}
	if cap(p.Schema) < n {
		clear(p.Schema)
		p.Schema = make([]query.OutputColumn, n)
	}
	if n < len(p.Schema) {
		clear(p.Schema[n:])
	}
	p.Schema = p.Schema[:n]
	for i := range p.Schema {
		c := &p.Schema[i]
		v := b.bytes()
		// Header and name usually encode the same immutable text.
		if borrow {
			c.Header = byteview.String(v)
		} else if i < len(p.Names) && string(v) == p.Names[i] {
			c.Header = p.Names[i]
		} else if string(v) != c.Header {
			c.Header = string(v)
		}
		c.Ordinal = b.u32()
		tail := b.take(6)
		if tail == nil {
			return false
		}
		c.Type = query.ValueType(binary.LittleEndian.Uint16(tail))
		c.Reduction = query.Reduction(tail[2])
		c.Representation = query.OutputRepresentation(tail[3])
		c.TimestampKind = sqlast.TimestampTypeKind(tail[4])
		c.IsTimestamp = tail[5] != 0
	}
	return *b != nil
}
func (p *remotePlan) QuerySnapshot(ctx context.Context, args []any) (query.Cursor, error) {
	if p.owner.readScratch == nil && p.owner.conn != nil {
		p.owner.initReadScratch()
	}
	b, err := p.execute(ctx, queryOp, args)
	if err != nil {
		return query.Cursor{}, err
	}
	return p.decodeRows(b, true)
}

func (p *remotePlan) decodeRows(b packet, initial bool) (query.Cursor, error) {
	r := p.owner
	r.decoded = r.decoded[:0]
	if p.ID == 0 && !p.describe(&b, !initial) {
		return query.Cursor{}, r.abort(ErrRemoteProtocol)
	}
	rows, n := int(b.u32()), len(p.Names)
	if b == nil || rows < 0 || rows > maxRemoteCells/max(1, n) || rows*n > len(b)/5 {
		return query.Cursor{}, r.abort(ErrRemoteProtocol)
	}
	if cap(r.cells) < rows*n {
		r.cells = make([]query.Cell, rows*n, max(4, rows*n))
	}
	r.cells = r.cells[:rows*n]
	if cap(r.result.Columns) < n {
		r.result.Columns = make([]query.ResultColumn, n)
	}
	r.result.Columns = r.result.Columns[:n]
	r.result.RowCount = rows
	for j, name := range p.Names {
		r.result.Columns[j] = query.ResultColumn{Header: name, Cells: r.cells[j*rows : (j+1)*rows]}
	}
	for i := range rows {
		for j := range n {
			raw := b.bytes()
			if len(raw) == 0 {
				return query.Cursor{}, r.abort(ErrRemoteProtocol)
			}
			cell, e := query.ParseJSONCellInto(raw, &r.decoded)
			if e != nil {
				return query.Cursor{}, r.abort(ErrRemoteProtocol)
			}
			r.cells[j*rows+i] = cell
		}
	}
	if len(b) > 0 {
		count := b.u32()
		if !initial || count == 0 || count > sqlast.MaxProcedureParams || rows != 1 || r.state != driver.SessionInTransaction {
			return query.Cursor{}, r.abort(ErrRemoteProtocol)
		}
		// Names outlive the frame on fallback FETCH. Copy just their bytes.
		names := b
		size := 0
		for range count {
			name := b.bytes()
			if len(name) == 0 {
				return query.Cursor{}, r.abort(ErrRemoteProtocol)
			}
			size += len(name)
		}
		if len(b) > 0 {
			if !r.preview || len(b) > previewBudget {
				return query.Cursor{}, r.abort(ErrRemoteProtocol)
			}
			r.previewData = b
			for i := uint32(0); len(b) > 0; i++ {
				if i >= count || i >= maxRemotePreviews || len(b.bytes()) == 0 {
					return query.Cursor{}, r.abort(ErrRemoteProtocol)
				}
			}
		}
		if r.portalScratch == nil {
			r.initPortalScratch()
		}
		if cap(r.portalData) < size {
			r.portalData = make([]byte, 0, size)
		}
		for range count {
			name := names.bytes()
			for _, old := range r.portals {
				if string(name) == old {
					return query.Cursor{}, r.abort(ErrRemoteProtocol)
				}
			}
			start := len(r.portalData)
			r.portalData = append(r.portalData, name...)
			r.portals = append(r.portals, byteview.String(r.portalData[start:]))
		}
	}
	if !b.done() {
		return query.Cursor{}, r.abort(ErrRemoteProtocol)
	}
	cur, err := query.NewResultCursor(&r.result)
	if err == nil {
		r.active = p
	}
	return cur, err
}
func (p *remotePlan) PendingResultSets() []string { return p.owner.portals }

func (p *remotePlan) FetchResultSet(ctx context.Context, name string) (query.Cursor, []string, []query.OutputColumn, error) {
	r := p.owner
	if r.active != p {
		return query.Cursor{}, nil, nil, driver.ErrCursorOpen
	}
	// Keep the original CALL descriptor intact across differently shaped
	// results. The active lease stays with the original prepared statement.
	if r.ordinal >= len(r.portals) {
		return query.Cursor{}, nil, nil, ErrRemoteProtocol
	}
	next := &r.portalScratch.next
	r.ordinal++
	r.active = nil
	clear(r.cells)
	clear(r.result.Columns)
	var b packet
	var err error
	if len(r.previewData) != 0 {
		if err = ctx.Err(); err == nil {
			b = r.previewData.bytes()
			r.consumed++
		}
	} else {
		b, err = r.call(ctx, r.send.start(queryOp).fetchRequest(name))
	}
	var cur query.Cursor
	if err == nil {
		cur, err = next.decodeRows(b, false)
	}
	r.active = p
	return cur, next.Names, next.Schema, err
}

func (p *remotePlan) ReleaseRows() error {
	r := p.owner
	clear(r.portals)
	r.portals = r.portals[:0]
	if r.portalScratch != nil && cap(r.portals) > len(r.portalScratch.portals) {
		r.portals = r.portalScratch.portals[:0]
	}
	r.portalData = r.portalData[:0]
	if cap(r.portalData) > 65536 {
		r.portalData = r.portalScratch.data[:0]
	}
	if cap(r.decoded) > 1<<20 {
		r.decoded = r.readScratch.decoded[:0]
	}
	// The descriptor borrows strings from the current wire frame. Drop
	// all references before releasing or replacing the frame.
	if b := r.portalScratch; b != nil {
		d := &b.next
		clear(d.Names)
		clear(d.Schema)
		if cap(d.Names) > 256 {
			d.Names = b.names[:0]
		}
		if cap(d.Schema) > 256 {
			d.Schema = b.schema[:0]
		}
	}
	r.ordinal = 0
	r.previewData = nil
	r.active = nil
	clear(r.cells)
	clear(r.result.Columns)
	if cap(r.data) > 1<<20 {
		r.data = r.readScratch.data[:0]
	}
	if cap(r.result.Columns) > 256 {
		r.result.Columns = r.readScratch.columns[:0]
	}
	if cap(r.cells) > 16384 {
		r.cells = r.readScratch.cells[:0]
	}
	return nil
}

func (r *Remote) Jobs(ctx context.Context) ([]JobInfo, error) {
	if r == nil {
		return nil, driver.ErrSessionClosed
	}
	b, err := r.call(ctx, r.send.start(jobsOp))
	if err != nil {
		return nil, err
	}
	var jobs []JobInfo
	if json.Unmarshal(b, &jobs) != nil {
		return nil, r.abort(ErrRemoteProtocol)
	}
	return jobs, nil
}
func (r *Remote) CancelJob(ctx context.Context, id uint64) (bool, error) {
	if r == nil {
		return false, driver.ErrSessionClosed
	}
	b, err := r.call(ctx, binary.BigEndian.AppendUint64(r.send.start(cancelJobOp), id))
	if err != nil {
		return false, err
	}
	if len(b) != 1 || b[0] > 1 {
		return false, r.abort(ErrRemoteProtocol)
	}
	return b[0] == 1, nil
}
