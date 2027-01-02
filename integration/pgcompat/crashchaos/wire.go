package crashchaos

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// pgError represents a PostgreSQL ErrorResponse ('E') message.
type pgError struct {
	Severity string
	Code     string
	Message  string
	Detail   string
}

func (e *pgError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return fmt.Sprintf("SQLSTATE %s: %s", e.Code, e.Message)
	}
	return e.Message
}

// queryResult holds the result of a single simple-protocol query.
type queryResult struct {
	Columns        []string
	Rows           [][]string
	Nulls          [][]bool
	CommandTag     string
	SawCmdComplete bool
	Err            *pgError
	TxStatus       byte
}

// wireConn is a minimal PostgreSQL v3 simple-query TCP client that exposes
// SawCmdComplete even if the server crashes with SIGKILL between sending
// CommandComplete ('C') and ReadyForQuery ('Z').
type wireConn struct {
	conn net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
}

func dialWire(ctx context.Context, addr, user, database, appName string) (*wireConn, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	wc := &wireConn{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		bw:   bufio.NewWriterSize(conn, 16*1024),
	}
	if err := wc.applyDeadline(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	defer func() { _ = wc.conn.SetDeadline(time.Time{}) }()

	if err := wc.startup(user, database, appName); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return wc, nil
}

func (c *wireConn) applyDeadline(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dl, ok := ctx.Deadline(); ok {
		return c.conn.SetDeadline(dl)
	}
	return c.conn.SetDeadline(time.Time{})
}

func (c *wireConn) startup(user, database, appName string) error {
	var body bytes.Buffer
	var proto [4]byte
	binary.BigEndian.PutUint32(proto[:], 196608) // v3.0
	body.Write(proto[:])
	writeCStr(&body, "user")
	writeCStr(&body, user)
	if database != "" {
		writeCStr(&body, "database")
		writeCStr(&body, database)
	}
	writeCStr(&body, "client_encoding")
	writeCStr(&body, "UTF8")
	writeCStr(&body, "application_name")
	writeCStr(&body, appName)
	body.WriteByte(0)

	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(body.Len()+4))
	if _, err := c.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := c.bw.Write(body.Bytes()); err != nil {
		return err
	}
	if err := c.bw.Flush(); err != nil {
		return err
	}

	for {
		tag, payload, err := c.readMsg()
		if err != nil {
			return fmt.Errorf("startup read: %w", err)
		}
		switch tag {
		case 'R':
			if len(payload) < 4 {
				return errors.New("short auth message")
			}
			authType := int32(binary.BigEndian.Uint32(payload[:4]))
			if authType != 0 {
				return fmt.Errorf("unexpected auth type %d (expected trust)", authType)
			}
		case 'S', 'K', 'N':
		case 'E':
			return fmt.Errorf("startup error: %w", parseErrorPayload(payload))
		case 'Z':
			return nil
		default:
			return fmt.Errorf("unexpected startup tag %q", tag)
		}
	}
}

// exec sends a simple query ('Q'). If CommandComplete ('C') is received and
// the transport subsequently drops before ReadyForQuery ('Z'), res.SawCmdComplete
// is still true and res.CommandTag holds the acknowledged command tag alongside
// the returned transport error so callers can still witness committed acks.
func (c *wireConn) exec(ctx context.Context, sql string) (queryResult, error) {
	if err := c.applyDeadline(ctx); err != nil {
		return queryResult{}, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	if err := c.bw.WriteByte('Q'); err != nil {
		return queryResult{}, err
	}
	if err := binary.Write(c.bw, binary.BigEndian, int32(4+len(sql)+1)); err != nil {
		return queryResult{}, err
	}
	if _, err := c.bw.WriteString(sql); err != nil {
		return queryResult{}, err
	}
	if err := c.bw.WriteByte(0); err != nil {
		return queryResult{}, err
	}
	if err := c.bw.Flush(); err != nil {
		return queryResult{}, err
	}

	var res queryResult
	for {
		tag, payload, err := c.readMsg()
		if err != nil {
			return res, err
		}
		switch tag {
		case 'T':
			cols, err := parseRowDesc(payload)
			if err != nil {
				return res, err
			}
			res.Columns = cols
		case 'D':
			vals, nulls, err := parseDataRowStrings(payload)
			if err != nil {
				return res, err
			}
			res.Rows = append(res.Rows, vals)
			res.Nulls = append(res.Nulls, nulls)
		case 'C':
			res.CommandTag = strings.TrimRight(string(payload), "\x00")
			res.SawCmdComplete = true
		case 'I':
		case 'E':
			res.Err = parseErrorPayload(payload)
		case 'N', 'S', 'A', 'K':
		case 'Z':
			if len(payload) >= 1 {
				res.TxStatus = payload[0]
			}
			return res, nil
		default:
			return res, fmt.Errorf("unexpected backend message tag %q", tag)
		}
	}
}

func (c *wireConn) close() {
	if c == nil || c.conn == nil {
		return
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
	_, _ = c.bw.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.bw.Flush()
	_ = c.conn.Close()
}

func (c *wireConn) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	tag := hdr[0]
	n := int(binary.BigEndian.Uint32(hdr[1:5]))
	if n < 4 || n > 64*1024*1024 {
		return 0, nil, fmt.Errorf("invalid message length %d for tag %q", n, tag)
	}
	var payload []byte
	if n > 4 {
		payload = make([]byte, n-4)
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return 0, nil, err
		}
	}
	return tag, payload, nil
}

func writeCStr(b *bytes.Buffer, s string) {
	b.WriteString(s)
	b.WriteByte(0)
}

func parseErrorPayload(payload []byte) *pgError {
	e := &pgError{}
	for len(payload) > 0 {
		code := payload[0]
		payload = payload[1:]
		if code == 0 {
			break
		}
		idx := bytes.IndexByte(payload, 0)
		if idx < 0 {
			break
		}
		val := string(payload[:idx])
		payload = payload[idx+1:]
		switch code {
		case 'S':
			e.Severity = val
		case 'C':
			e.Code = val
		case 'M':
			e.Message = val
		case 'D':
			e.Detail = val
		}
	}
	return e
}

func parseRowDesc(payload []byte) ([]string, error) {
	if len(payload) < 2 {
		return nil, errors.New("short RowDescription")
	}
	n := int(binary.BigEndian.Uint16(payload[:2]))
	off := 2
	cols := make([]string, 0, n)
	for range n {
		idx := bytes.IndexByte(payload[off:], 0)
		if idx < 0 {
			return nil, errors.New("unterminated column name")
		}
		cols = append(cols, string(payload[off:off+idx]))
		off += idx + 1
		if off+18 > len(payload) {
			return nil, errors.New("short column metadata")
		}
		off += 18
	}
	return cols, nil
}

func parseDataRowStrings(payload []byte) ([]string, []bool, error) {
	if len(payload) < 2 {
		return nil, nil, errors.New("short DataRow")
	}
	n := int(binary.BigEndian.Uint16(payload[:2]))
	off := 2
	vals := make([]string, n)
	nulls := make([]bool, n)
	for i := range n {
		if off+4 > len(payload) {
			return nil, nil, errors.New("short DataRow field len")
		}
		l := int32(binary.BigEndian.Uint32(payload[off : off+4]))
		off += 4
		if l == -1 {
			nulls[i] = true
			continue
		}
		if l < 0 || off+int(l) > len(payload) {
			return nil, nil, errors.New("corrupt DataRow field len")
		}
		vals[i] = string(payload[off : off+int(l)])
		off += int(l)
	}
	return vals, nulls, nil
}

func mustInt64(s string, field string) (int64, error) {
	v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse int64 %s=%q: %w", field, s, err)
	}
	return v, nil
}
