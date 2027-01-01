package vibedb

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Each direction has one frame in flight. Length excludes the eight byte
// header. Requests carry an operation, responses a status and session state.
const (
	remoteLimit     = 16 << 20
	maxRemoteCells  = 1 << 20
	maxRemoteParams = 65535
	remoteHeader    = 8
)
const (
	helloOp byte = iota + 1
	prepareOp
	releaseOp
	queryOp
	execOp
	beginOp
	commitOp
	rollbackOp
	saveOp
	rollbackToOp
	releaseSaveOp
	tablesOp
	jobsOp
	cancelJobOp
)

var (
	ErrRemoteProtocol = errors.New("vibedb: invalid native frame")
	ErrRemoteLimit    = errors.New("vibedb: native session limit exceeded")
	// ErrRemoteOutcomeUnknown means the connection failed after dispatch.
	// Resolve the outcome before retrying a mutation or commit.
	ErrRemoteOutcomeUnknown = errors.New("vibedb: remote operation outcome unknown")
	// These indices are wire IDs. Only append new errors within version 1.
	remoteErrors = []error{
		nil, ErrRemoteProtocol, ErrRemoteLimit, driver.ErrDuplicatePrimaryKey, driver.ErrNoTransaction,
		driver.ErrTransactionActive, driver.ErrTransactionFailed, driver.ErrPreparedClosed, driver.ErrSessionClosed,
		driver.ErrCursorOpen, context.Canceled, context.DeadlineExceeded, durable.ErrCommitOutcomeUnknown,
		driver.ErrTransactionConflict, driver.ErrUniqueConstraint, driver.ErrForeignKeyViolation,
		driver.ErrReadOnlyTransaction, driver.ErrTableNotFound, driver.ErrTableExists,
		driver.ErrSavepointNotFound, driver.ErrUnsupportedIsolation, driver.ErrTransactionTooLarge,
		driver.ErrDDLInTransaction, driver.ErrTransactionUnsupportedLane, ErrRemoteOutcomeUnknown,
		driver.ErrGraphLimit, driver.ErrGraphVertex,
		query.ErrScalarDivisionByZero, query.ErrScalarInvalidText, query.ErrScalarNumericRange,
		query.ErrScalarType, driver.ErrCheckViolation, driver.ErrPermissionDenied,
		driver.ErrDeadlockDetected, driver.ErrLockNotAvailable,
	}
)

// remoteSQLStateStatus carries a sentinel error code and a 5-byte ASCII
// SQLSTATE prefix before the message text while remaining v1 wire-compatible.
const remoteSQLStateStatus byte = 254

func validRemoteSQLState(code string) bool {
	if len(code) != 5 {
		return false
	}
	for i := range code {
		c := code[i]
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') {
			return false
		}
	}
	return true
}

type packet []byte

func (p packet) start(code byte) packet {
	return append(p[:0], 'V', 'D', 1, code, 0, 0, 0, 0)
}
func (p packet) send(c net.Conn) error {
	if len(p)-remoteHeader > remoteLimit {
		return ErrRemoteLimit
	}
	binary.LittleEndian.PutUint32(p[4:], uint32(len(p)-remoteHeader))
	n, err := c.Write(p)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}

// Keep net.Conn throughout the loop. Repeated conversions to io.Reader
// can grow the runtime interface assertion cache on a hot connection.
func readFrameBytes(c net.Conn, dst []byte, need int) (int, error) {
	n := 0
	for n < need {
		got, err := c.Read(dst[n:])
		n += got
		if err != nil && n < need {
			if n > 0 && err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return n, err
		}
	}
	return n, nil
}

// A client has exactly one outstanding request and passes nil for pending.
// Servers read short requests in one syscall, keeping any pipelined bytes
// in the same buffer until the next call. Bound the lookahead so a large
// request never turns a pipeline of tiny frames into large repeated copies.
func (p *packet) readFrame(c net.Conn, pending *packet) (byte, packet, error) {
	const prefix = 128
	if cap(*p) < remoteHeader {
		*p = make(packet, remoteHeader, prefix)
	}
	dst := (*p)[:cap(*p)]
	read := 0
	if pending != nil {
		dst = dst[:min(prefix, len(dst))]
		read = copy(dst, *pending)
		*pending = nil
	}
	if read < remoteHeader {
		n, err := readFrameBytes(c, dst[read:], remoteHeader-read)
		if err != nil {
			if read > 0 && err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return 0, nil, err
		}
		read += n
	}
	h := dst[:remoteHeader]
	if h[0] != 'V' || h[1] != 'D' || h[2] != 1 {
		return 0, nil, ErrRemoteProtocol
	}
	n := binary.LittleEndian.Uint32(h[4:])
	if n > remoteLimit {
		return 0, nil, ErrRemoteLimit
	}
	end := int(n) + remoteHeader
	if read > end {
		if pending == nil {
			return 0, nil, ErrRemoteProtocol
		}
		*pending = dst[end:read]
		return h[3], dst[remoteHeader:end:end], nil
	}
	if cap(*p) < end {
		*p = make(packet, end)
		copy(*p, dst[:read])
	}
	if read == end {
		return h[3], (*p)[remoteHeader:end], nil
	}
	body := (*p)[remoteHeader : remoteHeader+int(n)]
	_, err := readFrameBytes(c, body[read-remoteHeader:], end-read)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return h[3], body, err
}
func (p packet) uint(v uint32) packet { return binary.LittleEndian.AppendUint32(p, v) }
func (p packet) text(s string) packet { return append(p.uint(uint32(len(s))), s...) }
func (p *packet) take(n int) packet {
	if n < 0 || len(*p) < n {
		*p = nil
		return nil
	}
	b := (*p)[:n:n]
	*p = (*p)[n:]
	return b
}
func (p *packet) u32() uint32 {
	if b := p.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}
func (p *packet) bytes() packet { return p.take(int(p.u32())) }
func (p packet) done() bool     { return p != nil && len(p) == 0 }

const (
	argNull byte = iota
	argFalse
	argTrue
	argInt
	argFloat
	argString
	argBytes
	argNumber
	argRaw
	argUint
	argTime
)

func (p packet) word(tag byte, v uint64) packet {
	return binary.LittleEndian.AppendUint64(append(p, tag), v)
}

// Encode values directly into the caller's frame. Pointer arguments borrow
// the pointee only for this call and never need a second interface value.
func (p packet) argumentText(tag byte, text string) (packet, error) {
	if len(text) > remoteLimit {
		return nil, ErrRemoteLimit
	}
	return append(p, tag).text(text), nil
}

func (p packet) argumentBytes(tag byte, data []byte) (packet, error) {
	if len(data) > remoteLimit {
		return nil, ErrRemoteLimit
	}
	return append(append(p, tag).uint(uint32(len(data))), data...), nil
}

func (p packet) argumentTime(v time.Time) packet {
	p = append(p, argTime)
	start := len(p)
	p = v.UTC().AppendFormat(p.uint(0), time.RFC3339Nano)
	binary.LittleEndian.PutUint32(p[start:], uint32(len(p)-start-4))
	return p
}

func (p packet) argument(a any) (packet, error) {
	switch v := a.(type) {
	case nil:
	case bool:
		return append(p, argFalse+boolByte(v)), nil
	case *bool:
		if v != nil {
			return append(p, argFalse+boolByte(*v)), nil
		}
	case int:
		return p.word(argInt, uint64(v)), nil
	case int8:
		return p.word(argInt, uint64(v)), nil
	case int16:
		return p.word(argInt, uint64(v)), nil
	case int32:
		return p.word(argInt, uint64(v)), nil
	case int64:
		return p.word(argInt, uint64(v)), nil
	case *int64:
		if v != nil {
			return p.word(argInt, uint64(*v)), nil
		}
	case uint:
		return p.word(argUint, uint64(v)), nil
	case uint8:
		return p.word(argUint, uint64(v)), nil
	case uint16:
		return p.word(argUint, uint64(v)), nil
	case uint32:
		return p.word(argUint, uint64(v)), nil
	case uint64:
		return p.word(argUint, v), nil
	case float32:
		return p.word(argFloat, math.Float64bits(float64(v))), nil
	case float64:
		return p.word(argFloat, math.Float64bits(v)), nil
	case *float64:
		if v != nil {
			return p.word(argFloat, math.Float64bits(*v)), nil
		}
	case string:
		return p.argumentText(argString, v)
	case *string:
		if v != nil {
			return p.argumentText(argString, *v)
		}
	case []byte:
		if v != nil {
			return p.argumentBytes(argBytes, v)
		}
	case *[]byte:
		if v != nil && *v != nil {
			return p.argumentBytes(argBytes, *v)
		}
	case query.Number:
		return p.argumentText(argNumber, string(v))
	case *query.Number:
		if v != nil {
			return p.argumentText(argNumber, string(*v))
		}
	case vibejson.RawValue:
		return p.argumentBytes(argRaw, v.Bytes())
	case time.Time:
		return p.argumentTime(v), nil
	case *time.Time:
		if v != nil {
			return p.argumentTime(*v), nil
		}
	case sql.NullTime:
		if v.Valid {
			return p.argumentTime(v.Time), nil
		}
	case *sql.NullTime:
		if v != nil && v.Valid {
			return p.argumentTime(v.Time), nil
		}
	default:
		return nil, fmt.Errorf("vibedb: unsupported native parameter %T", a)
	}
	return append(p, argNull), nil
}

// The session lends these slots and the request bytes to one synchronous
// execution. execute clears both the values and the slots on every return,
// before the next request can overwrite its frame.
type bindSlot struct {
	i int64
	f float64
	s string
	b []byte
	n query.Number
	t time.Time
}

func (p *packet) bind(s *bindSlot) (any, error) {
	tag := p.take(1)
	if tag == nil {
		return nil, ErrRemoteProtocol
	}
	switch tag[0] {
	case argNull:
		return nil, nil
	case argFalse, argTrue:
		return tag[0] == argTrue, nil
	case argInt, argFloat, argUint:
		b := p.take(8)
		if b == nil {
			return nil, ErrRemoteProtocol
		}
		v := binary.LittleEndian.Uint64(b)
		if tag[0] == argFloat {
			s.f = math.Float64frombits(v)
			return &s.f, nil
		}
		if tag[0] == argUint && v > math.MaxInt64 {
			return v, nil
		}
		s.i = int64(v)
		return &s.i, nil
	case argString, argBytes, argRaw, argNumber, argTime:
		b := p.bytes()
		if b == nil {
			return nil, ErrRemoteProtocol
		}
		switch tag[0] {
		case argBytes:
			s.b = b[:len(b):len(b)]
			return &s.b, nil
		case argRaw:
			return vibejson.RawValue{Src: b}, nil
		case argNumber:
			s.n = query.Number(byteview.String(b))
			return &s.n, nil
		case argTime:
			ts, err := time.Parse(time.RFC3339Nano, string(b))
			if err != nil {
				return nil, err
			}
			s.t = ts
			return &s.t, nil
		}
		s.s = byteview.String(b)
		return &s.s, nil
	}
	return nil, ErrRemoteProtocol
}

// fetchRequest encodes the ordinary v1 direct query without constructing
// an intermediate SQL string. Quote each embedded identifier delimiter.
func (p packet) fetchRequest(name string) packet {
	const prefix = `FETCH ALL FROM "`
	// Direct request header, SQL length, quoted identifier and argument count.
	// Keep room for generated names when the first portal has a short name.
	if n := len(p) + 13 + len(prefix) + len(name) + strings.Count(name, `"`); cap(p) < n {
		buf := make(packet, len(p), max(n, 64))
		copy(buf, p)
		p = buf
	}
	p = p.uint(0)
	start := len(p)
	p = append(p.uint(0), prefix...)
	for i := 0; i < len(name); i++ {
		p = append(p, name[i])
		if name[i] == '"' {
			p = append(p, '"')
		}
	}
	p = append(p, '"')
	binary.LittleEndian.PutUint32(p[start:], uint32(len(p)-start-4))
	return p.uint(0)
}
