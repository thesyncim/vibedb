package vibedb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

type remoteParam struct {
	Kind                   driver.ParamKind
	Type                   driver.ParamType
	Position, TypePosition int
	TargetDefault          bool
}
type descriptor struct {
	ID        uint32
	Statement sqlast.Kind
	Rows      bool
	Params    []remoteParam
	Names     []string
	Schema    []query.OutputColumn
}

type remoteServer struct {
	db        DB
	plans     map[uint32]*Prepared
	next      uint32
	args      []any
	slots     []bindSlot
	argBuf    [4]any
	slotBuf   [4]bindSlot
	rows      Cursor
	schema    []query.OutputColumn
	lastSQL   string
	expected  packet
	fetchBuf  [64]byte
	schemaBuf [4]query.OutputColumn
	preview   bool
	offered   byte
}

// ServeRemote owns conn and a dedicated, already authorized session until
// disconnect. Authenticate peers before calling it (for example with mTLS).
// The protocol supplies no authentication, encryption or identity override.
// Cancel ctx to terminate this session. A disconnect closes the DB, including
// any outstanding transaction. Never share db between connections.
// A DB implementation borrows parameter pointers and their data only during
// execution and row consumption. Retained portal data must be independent.
func ServeRemote(ctx context.Context, conn net.Conn, db DB) (err error) {
	if conn == nil || db == nil || ctx == nil {
		return ErrRemoteProtocol
	}
	defer conn.Close()
	defer func() {
		if e := db.Close(); e != nil {
			err = errors.Join(err, e)
		}
	}()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	s := remoteServer{db: db, plans: make(map[uint32]*Prepared)}
	s.expected = s.fetchBuf[:0]
	s.schema = s.schemaBuf[:0]
	defer s.rows.Close()
	var req, pending, out packet
	for first := true; ; first = false {
		op, in, e := req.readFrame(conn, &pending)
		if e != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if e == io.EOF {
				return nil
			}
			return e
		}
		if first != (op == helloOp) {
			return ErrRemoteProtocol
		}
		out = append(out.start(0), 0)
		out, e = s.dispatch(ctx, op, in, out)
		if e == nil && len(out) > remoteHeader+remoteLimit {
			e = ErrRemoteLimit
		}
		if e != nil {
			code := byte(255)
			for i, cause := range remoteErrors[1:] {
				if errors.Is(e, cause) {
					code = byte(i + 1)
					break
				}
			}
			var sqlstate string
			var stateErr interface{ SQLState() string }
			if errors.As(e, &stateErr) {
				if s := stateErr.SQLState(); validRemoteSQLState(s) {
					sqlstate = s
				}
			}
			msg := e.Error()
			if len(msg) > 65536 {
				msg = msg[:65536]
			}
			if sqlstate != "" {
				out = append(out.start(remoteSQLStateStatus), 0, code)
				out = append(out, sqlstate...)
			} else {
				out = append(out.start(code), 0)
			}
			out = append(out, msg...)
		}
		out[remoteHeader] = byte(db.State())
		if e = out.send(conn); e != nil {
			return e
		}

		if cap(out) > 1<<20 {
			out = nil
		}
		if cap(req) > 1<<20 {
			req = nil
		}
	}
}
func (s *remoteServer) dispatch(ctx context.Context, op byte, in, out packet) (packet, error) {
	// Exported portals are already transaction-scoped. Keep the CALL lease
	// only until the next request, so an exact FETCH can advance the existing
	// result without compiling SQL. All other frames release it first.
	tag := op >> 4
	op &= 15
	if op < helloOp || op > cancelJobOp ||
		tag == 1 && op != queryOp && op != releaseOp ||
		tag > 1 && (tag-1 > s.offered || op == helloOp || len(s.expected) == 0) {
		return out, ErrRemoteProtocol
	}
	s.preview = tag != 0
	// Closing another statement while the CALL cursor is open must retain
	// its pending lease. Such a release carries no acknowledgement.
	if len(s.expected) != 0 && !(op == releaseOp && tag == 0 && s.offered > 0) {
		if tag > 1 {
			if !s.rows.ConsumeResultSets(int(tag - 1)) {
				return out, ErrRemoteProtocol
			}
			s.expected = s.expected[:0]
			var buf [8]string
			if names := s.rows.AppendResultSetNames(buf[:0]); len(names) > 0 && len(names[0]) <= 2048 {
				s.expected = s.expected.fetchRequest(names[0])
			}
		}
		s.offered = 0
		match := len(s.expected) > 0 && op == queryOp && bytes.Equal(in, s.expected)
		s.expected = s.expected[:0]
		if match {
			ok, err := s.rows.NextResultSet()
			if !ok && err == nil {
				err = ErrRemoteProtocol
			}
			return s.finishQuery(out, true, false, err)
		}
		if err := s.rows.Close(); err != nil {
			return out, err
		}
	}
	switch op {
	case cancelJobOp:
		if len(in) != 8 {
			return out, ErrRemoteProtocol
		}
		ok, err := s.db.CancelJob(ctx, binary.BigEndian.Uint64(in))
		if ok {
			return append(out, 1), err
		}
		return append(out, 0), err
	case helloOp, commitOp, rollbackOp, tablesOp, jobsOp:
		if !in.done() {
			return out, ErrRemoteProtocol
		}
		switch op {
		case helloOp:
			return append(out, remotePreview), nil
		case commitOp:
			return out, s.db.Commit(ctx)
		case rollbackOp:
			return out, s.db.Rollback(ctx)
		case jobsOp:
			jobs, err := s.db.Jobs(ctx)
			if err != nil {
				return out, err
			}
			data, err := json.Marshal(jobs)
			return append(out, data...), err
		case tablesOp:
			t, err := s.db.Tables(ctx)
			if err != nil {
				return out, err
			}
			data, err := json.Marshal(t)
			return append(out, data...), err
		}
		return out, nil
	case beginOp:
		if len(in) != 2 || in[0] > 1 || in[1] > byte(IsolationSerializable) {
			return out, ErrRemoteProtocol
		}
		return out, s.db.Begin(ctx, TxOptions{ReadOnly: in[0] != 0, Isolation: IsolationLevel(in[1])})
	case saveOp:
		return out, s.db.Savepoint(ctx, string(in))
	case releaseSaveOp:
		return out, s.db.ReleaseSavepoint(ctx, string(in))
	case rollbackToOp:
		return out, s.db.RollbackTo(ctx, string(in))
	case prepareOp:
		if len(s.plans) >= 1024 || s.next == ^uint32(0) {
			return out, ErrRemoteLimit
		}
		p, err := s.db.Prepare(ctx, string(in))
		if err != nil {
			return out, err
		}
		s.next++
		d := descriptor{ID: s.next, Statement: p.Kind(), Rows: p.ReturnsRows(), Names: p.Columns(), Schema: p.AppendSchema(nil), Params: make([]remoteParam, p.NumParams())}
		for i := range d.Params {
			d.Params[i] = remoteParam{p.ParamKind(i), p.ParamType(i), p.ParamPosition(i), p.ParamTypePosition(i), p.ParamTypeTargetDefault(i)}
		}
		data, err := json.Marshal(d)
		if err != nil || len(data) >= remoteLimit {
			p.Close()
			if err == nil {
				err = ErrRemoteLimit
			}
			return out, err
		}
		s.plans[s.next] = p
		return append(out, data...), nil
	case releaseOp:
		id := in.u32()
		if !in.done() {
			return out, ErrRemoteProtocol
		}
		p := s.plans[id]
		if p == nil {
			return out, driver.ErrPreparedClosed
		}
		delete(s.plans, id)
		return out, p.Close()
	case execOp, queryOp:
		return s.execute(ctx, op, in, out)
	}
	return out, ErrRemoteProtocol
}

func (s *remoteServer) execute(ctx context.Context, op byte, in, out packet) (packet, error) {
	id := in.u32()
	var text string
	p := s.plans[id]
	if id == 0 {
		raw := in.bytes()
		if len(raw) > 2048 {
			text = string(raw)
		} else {
			if string(raw) != s.lastSQL {
				s.lastSQL = string(raw)
			}
			text = s.lastSQL
		}
	} else if p == nil {
		return out, driver.ErrPreparedClosed
	}
	n := int(in.u32())
	if n < 0 || n > maxRemoteParams || n > len(in) {
		return out, ErrRemoteProtocol
	}
	// Storage belongs to this connection through its last request. Bound
	// growth by the protocol limit and release every frame view at return,
	// including on a partial bind. Common arities need no separate storage.
	if cap(s.slots) < n {
		if n <= len(s.slotBuf) {
			s.slots, s.args = s.slotBuf[:], s.argBuf[:]
		} else {
			s.slots = make([]bindSlot, n)
			s.args = make([]any, n)
		}
	}
	s.slots, s.args = s.slots[:n], s.args[:n]
	defer clear(s.args)
	defer clear(s.slots)
	var err error
	for i := range s.args {
		s.args[i], err = in.bind(&s.slots[i])
		if err != nil {
			return out, err
		}
	}
	if !in.done() {
		return out, ErrRemoteProtocol
	}
	if op == execOp {
		var r Result
		if p != nil {
			r, err = p.Exec(ctx, s.args)
		} else {
			r, err = s.db.Exec(ctx, text, s.args...)
		}
		return binary.LittleEndian.AppendUint64(out, uint64(r.RowsAffected)), err
	}
	if p != nil {
		err = p.QueryInto(ctx, s.args, &s.rows)
	} else {
		err = s.db.QueryInto(ctx, text, s.args, &s.rows)
	}
	if err != nil {
		return out, err
	}
	return s.finishQuery(out, p == nil, true, nil)
}

func (s *remoteServer) finishQuery(out packet, describe, initial bool, err error) (packet, error) {
	if err == nil {
		out, err = s.encodeRows(out, describe, initial)
		if err == nil && len(out) <= remoteHeader+remoteLimit && len(s.expected) > 0 {
			return out, nil
		}
	}
	s.expected = s.expected[:0]
	if e := s.rows.Close(); e != nil {
		err = errors.Join(err, e)
	}
	return out, err
}

func (s *remoteServer) encodeRows(out packet, describe, initial bool) (packet, error) {
	names := s.rows.Columns()
	if len(names) > 65535 {
		return out, ErrRemoteLimit
	}
	if describe {
		s.schema = s.rows.AppendBorrowedSchema(s.schema[:0])
		defer clear(s.schema)
		out = out.description(names, s.schema)
	}
	offset := len(out)
	out = out.uint(0)
	count := 0
	for s.rows.Next() {
		count++
		if count > maxRemoteCells/max(1, len(names)) {
			return out, ErrRemoteLimit
		}
		for j := range names {
			cell := s.rows.Cell(j)
			if len(cell.Payload()) > remoteLimit {
				return out, ErrRemoteLimit
			}
			start := len(out)
			out = cell.AppendJSON(out.uint(0))
			if len(out) > remoteLimit+remoteHeader {
				return out, ErrRemoteLimit
			}
			binary.LittleEndian.PutUint32(out[start:], uint32(len(out)-start-4))
		}
	}
	binary.LittleEndian.PutUint32(out[offset:], uint32(count))
	// Every portal remains fetchable independently of the preview budget.
	var buf [8]string
	if names := s.rows.AppendResultSetNames(buf[:0]); len(names) > 0 {
		if len(names[0]) <= 2048 {
			s.expected = s.expected[:0].fetchRequest(names[0])
		}
		if initial {
			out = out.uint(uint32(len(names)))
			for _, name := range names {
				out = out.text(name)
			}
			if s.preview && len(s.expected) > 0 {
				out = s.previews(out, len(names))
			}
		}
	}
	return out, nil
}
func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}
