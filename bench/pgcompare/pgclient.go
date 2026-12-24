// Package pgcompare runs live head-to-head benchmarks over PGv3 TCP comparing
// VibeDB's durable pgwire server against a native ephemeral PostgreSQL instance.
package pgcompare

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// PGError carries a server ErrorResponse ('E') over PGv3.
type PGError struct {
	Code    string
	Message string
	Detail  string
}

func (e *PGError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("postgres %s: %s (%s)", e.Code, e.Message, e.Detail)
	}
	return fmt.Sprintf("postgres %s: %s", e.Code, e.Message)
}

// PGClient is a minimal, zero-dependency PGv3 client supporting both simple
// queries and extended prepared statements over TCP with trust authentication.
type PGClient struct {
	conn net.Conn
	br   *bufio.Reader
	buf  []byte
	hdr  [5]byte
	msg  []byte
}

// DialPG connects to a PGv3 server at addr over TCP using trust auth.
func DialPG(addr, user, database string, timeout time.Duration) (*PGClient, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return newPGClient(conn, user, database)
}

// DialUnix connects to a PGv3 server over an AF_UNIX socket using trust auth.
func DialUnix(sockPath, user, database string, timeout time.Duration) (*PGClient, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	conn, err := net.DialTimeout("unix", sockPath, timeout)
	if err != nil {
		return nil, err
	}
	return newPGClient(conn, user, database)
}

func newPGClient(conn net.Conn, user, database string) (*PGClient, error) {
	c := &PGClient{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		buf:  make([]byte, 0, 4096),
		msg:  make([]byte, 0, 4096),
	}
	if err := c.startup(user, database); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// Close sends Terminate ('X') and closes the TCP connection.
func (c *PGClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *PGClient) startup(user, database string) error {
	if user == "" {
		user = "postgres"
	}
	if database == "" {
		database = "postgres"
	}
	p := c.buf[:0]
	p = binary.BigEndian.AppendUint32(p, 0)      // length placeholder
	p = binary.BigEndian.AppendUint32(p, 196608) // protocol 3.0
	p = appendCString(p, "user")
	p = appendCString(p, user)
	p = appendCString(p, "database")
	p = appendCString(p, database)
	p = appendCString(p, "client_encoding")
	p = appendCString(p, "UTF8")
	p = append(p, 0)
	binary.BigEndian.PutUint32(p[0:4], uint32(len(p)))
	c.buf = p
	if _, err := c.conn.Write(p); err != nil {
		return err
	}

	for {
		typ, body, err := c.readMsg()
		if err != nil {
			return err
		}
		switch typ {
		case 'R':
			if len(body) < 4 {
				return errors.New("pgcompare: short Authentication message")
			}
			auth := binary.BigEndian.Uint32(body[0:4])
			if auth != 0 {
				return fmt.Errorf("pgcompare: unsupported auth method %d (want trust=0)", auth)
			}
		case 'Z':
			return nil
		case 'E':
			return parsePGError(body)
		}
	}
}

// ExecSimple runs a simple query ('Q') and returns the number of DataRows seen.
func (c *PGClient) ExecSimple(sql string) (int64, error) {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'Q', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, sql)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	if _, err := c.conn.Write(c.buf); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

// QuerySimpleFirstRow runs a simple query and returns total row count plus the
// raw text cells of the first row.
func (c *PGClient) QuerySimpleFirstRow(sql string) (int64, []string, error) {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'Q', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, sql)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	if _, err := c.conn.Write(c.buf); err != nil {
		return 0, nil, err
	}
	var rows int64
	var first []string
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			return rows, first, err
		}
		switch typ {
		case 'D':
			if rows == 0 {
				first = decodeDataRowText(body)
			}
			rows++
		case 'E':
			if firstErr == nil {
				firstErr = parsePGError(body)
			}
		case 'Z':
			return rows, first, firstErr
		}
	}
}

// Prepare creates a named prepared statement via Parse ('P') + Sync ('S').
func (c *PGClient) Prepare(name, sql string) error {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'P', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, name)
	c.buf = appendCString(c.buf, sql)
	c.buf = binary.BigEndian.AppendUint16(c.buf, 0) // infer parameter OIDs
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	c.buf = append(c.buf, 'S', 0, 0, 0, 4)
	if _, err := c.conn.Write(c.buf); err != nil {
		return err
	}
	_, err := c.drainUntilReady()
	return err
}

// QueryPrepared executes a named prepared statement with text parameters via
// Bind ('B') + Execute ('E') + Sync ('S'), returning the DataRow count.
func (c *PGClient) QueryPrepared(name string, params ...string) (int64, error) {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'B', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, "") // unnamed portal
	c.buf = appendCString(c.buf, name)
	c.buf = binary.BigEndian.AppendUint16(c.buf, 0) // all text param format
	c.buf = binary.BigEndian.AppendUint16(c.buf, uint16(len(params)))
	for _, p := range params {
		c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(p)))
		c.buf = append(c.buf, p...)
	}
	c.buf = binary.BigEndian.AppendUint16(c.buf, 0) // all text result format
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))

	execStart := len(c.buf)
	c.buf = append(c.buf, 'E', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, "")
	c.buf = binary.BigEndian.AppendUint32(c.buf, 0) // unlimited rows
	binary.BigEndian.PutUint32(c.buf[execStart+1:execStart+5], uint32(len(c.buf)-execStart-1))

	c.buf = append(c.buf, 'S', 0, 0, 0, 4)
	if _, err := c.conn.Write(c.buf); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

// QueryPreparedInt executes a prepared statement with one int64 parameter
// formatted into a stack buffer (zero heap allocations).
func (c *PGClient) QueryPreparedInt(name string, v int64) (int64, error) {
	var tmp [24]byte
	s := strconv.AppendInt(tmp[:0], v, 10)
	return c.QueryPreparedBytes(name, s)
}

// QueryPreparedIntPipeline executes len(ids) invocations of a single-int64
// prepared statement using standard PGv3 pipeline mode: it writes all
// Bind+Execute+Sync frames in a single buffered write and then drains all
// len(ids) ReadyForQuery replies, returning total DataRows observed.
func (c *PGClient) QueryPreparedIntPipeline(name string, ids []int64) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	c.buf = c.buf[:0]
	var tmp [24]byte
	for _, v := range ids {
		p := strconv.AppendInt(tmp[:0], v, 10)
		bindStart := len(c.buf)
		c.buf = append(c.buf, 'B', 0, 0, 0, 0)
		c.buf = appendCString(c.buf, "")
		c.buf = appendCString(c.buf, name)
		c.buf = binary.BigEndian.AppendUint16(c.buf, 0)
		c.buf = binary.BigEndian.AppendUint16(c.buf, 1)
		c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(p)))
		c.buf = append(c.buf, p...)
		c.buf = binary.BigEndian.AppendUint16(c.buf, 0)
		binary.BigEndian.PutUint32(c.buf[bindStart+1:bindStart+5], uint32(len(c.buf)-bindStart-1))

		execStart := len(c.buf)
		c.buf = append(c.buf, 'E', 0, 0, 0, 0)
		c.buf = appendCString(c.buf, "")
		c.buf = binary.BigEndian.AppendUint32(c.buf, 0)
		binary.BigEndian.PutUint32(c.buf[execStart+1:execStart+5], uint32(len(c.buf)-execStart-1))

		c.buf = append(c.buf, 'S', 0, 0, 0, 4)
	}
	if _, err := c.conn.Write(c.buf); err != nil {
		return 0, err
	}
	var rows int64
	var firstErr error
	for range len(ids) {
		r, err := c.drainUntilReady()
		rows += r
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return rows, firstErr
}

// QueryPreparedBytes executes a prepared statement with raw text byte params.
func (c *PGClient) QueryPreparedBytes(name string, params ...[]byte) (int64, error) {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'B', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, "")
	c.buf = appendCString(c.buf, name)
	c.buf = binary.BigEndian.AppendUint16(c.buf, 0)
	c.buf = binary.BigEndian.AppendUint16(c.buf, uint16(len(params)))
	for _, p := range params {
		c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(p)))
		c.buf = append(c.buf, p...)
	}
	c.buf = binary.BigEndian.AppendUint16(c.buf, 0)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))

	execStart := len(c.buf)
	c.buf = append(c.buf, 'E', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, "")
	c.buf = binary.BigEndian.AppendUint32(c.buf, 0)
	binary.BigEndian.PutUint32(c.buf[execStart+1:execStart+5], uint32(len(c.buf)-execStart-1))

	c.buf = append(c.buf, 'S', 0, 0, 0, 4)
	if _, err := c.conn.Write(c.buf); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

func (c *PGClient) drainUntilReady() (int64, error) {
	var rows int64
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			// A FATAL ErrorResponse precedes the close: report it, not the EOF.
			if firstErr != nil {
				return rows, firstErr
			}
			return rows, err
		}
		switch typ {
		case 'D':
			rows++
		case 'E':
			if firstErr == nil {
				firstErr = parsePGError(body)
			}
		case 'Z':
			return rows, firstErr
		}
	}
}

func (c *PGClient) readMsg() (byte, []byte, error) {
	if _, err := io.ReadFull(c.br, c.hdr[:]); err != nil {
		return 0, nil, err
	}
	typ := c.hdr[0]
	n := int(binary.BigEndian.Uint32(c.hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("pgcompare: invalid message length %d", n+4)
	}
	if cap(c.msg) < n {
		c.msg = make([]byte, n)
	} else {
		c.msg = c.msg[:n]
	}
	if n > 0 {
		if _, err := io.ReadFull(c.br, c.msg); err != nil {
			return 0, nil, err
		}
	}
	return typ, c.msg, nil
}

func appendCString(dst []byte, s string) []byte {
	dst = append(dst, s...)
	return append(dst, 0)
}

func parsePGError(body []byte) error {
	var pe PGError
	for i := 0; i < len(body) && body[i] != 0; {
		kind := body[i]
		i++
		end := i
		for end < len(body) && body[end] != 0 {
			end++
		}
		val := string(body[i:end])
		switch kind {
		case 'C':
			pe.Code = val
		case 'M':
			pe.Message = val
		case 'D':
			pe.Detail = val
		}
		i = end + 1
	}
	if pe.Message == "" {
		pe.Message = "unknown error"
	}
	return &pe
}

func decodeDataRowText(body []byte) []string {
	if len(body) < 2 {
		return nil
	}
	cols := int(binary.BigEndian.Uint16(body[0:2]))
	out := make([]string, cols)
	off := 2
	for i := range cols {
		if off+4 > len(body) {
			break
		}
		sz := int32(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		if sz < 0 {
			out[i] = "NULL"
			continue
		}
		end := off + int(sz)
		if end > len(body) {
			break
		}
		out[i] = string(body[off:end])
		off = end
	}
	return out
}

// ParseRowCountSuffix extracts a trailing integer row count from a command tag
// string (for tests).
func ParseRowCountSuffix(tag string) (int64, bool) {
	idx := strings.LastIndexByte(tag, ' ')
	if idx < 0 || idx+1 >= len(tag) {
		return 0, false
	}
	n, err := strconv.ParseInt(tag[idx+1:], 10, 64)
	return n, err == nil
}
