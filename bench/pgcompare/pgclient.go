// Package pgcompare runs live head-to-head benchmarks over PGv3 TCP comparing
// VibeDB's durable pgwire server against a native ephemeral PostgreSQL instance.
package pgcompare

import (
	"bufio"
	"bytes"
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
	if err := c.writeSimpleQuery(sql); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

// QuerySimpleFirstRow runs a simple query and returns total row count plus the
// raw text cells of the first row.
func (c *PGClient) QuerySimpleFirstRow(sql string) (int64, []string, error) {
	if err := c.writeSimpleQuery(sql); err != nil {
		return 0, nil, err
	}
	var rows int64
	var first []string
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return rows, first, firstErr
			}
			return rows, first, err
		}
		switch typ {
		case 'D':
			if rows == 0 {
				decoded, derr := decodeDataRowText(body, "NULL")
				if derr != nil && firstErr == nil {
					firstErr = derr
				}
				first = decoded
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

// QuerySimpleRows runs a simple query and returns all decoded text rows,
// representing SQL NULL columns as nullText.
func (c *PGClient) QuerySimpleRows(sql, nullText string) ([][]string, error) {
	if err := c.writeSimpleQuery(sql); err != nil {
		return nil, err
	}
	var rows [][]string
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return rows, firstErr
			}
			return rows, err
		}
		switch typ {
		case 'D':
			row, derr := decodeDataRowText(body, nullText)
			if derr != nil {
				if firstErr == nil {
					firstErr = derr
				}
				continue
			}
			rows = append(rows, row)
		case 'E':
			if firstErr == nil {
				firstErr = parsePGError(body)
			}
		case 'Z':
			return rows, firstErr
		}
	}
}

// CopyInStart sends sql and waits for CopyInResponse ('G'). Callers follow it
// with zero or more SendCopyData calls and then CopyInFinish.
func (c *PGClient) CopyInStart(sql string) error {
	if err := c.writeSimpleQuery(sql); err != nil {
		return err
	}
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return firstErr
			}
			return err
		}
		switch typ {
		case 'G':
			return nil
		case 'E':
			if firstErr == nil {
				firstErr = parsePGError(body)
			}
		case 'Z':
			if firstErr != nil {
				return firstErr
			}
			return errors.New("pgcompare: unexpected ReadyForQuery before CopyInResponse")
		}
	}
}

// SendCopyData writes a single CopyData ('d') frame.
func (c *PGClient) SendCopyData(chunk []byte) error {
	return c.sendFrame('d', chunk)
}

// CopyInFinish sends CopyDone ('c') and returns the row count from CommandComplete.
func (c *PGClient) CopyInFinish() (int64, error) {
	if err := c.sendFrame('c', nil); err != nil {
		return 0, err
	}
	var count int64
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return count, firstErr
			}
			return count, err
		}
		switch typ {
		case 'C':
			tag := strings.TrimRight(string(body), "\x00")
			if n, ok := ParseRowCountSuffix(tag); ok {
				count = n
			}
		case 'E':
			if firstErr == nil {
				firstErr = parsePGError(body)
			}
		case 'Z':
			return count, firstErr
		}
	}
}

// CopyIn executes a COPY ... FROM STDIN query, splitting payload into frames
// of at most chunkBytes (defaulting to 64 KiB when chunkBytes <= 0).
func (c *PGClient) CopyIn(sql string, payload []byte, chunkBytes int) (int64, error) {
	if chunkBytes <= 0 {
		chunkBytes = 64 << 10
	}
	if err := c.CopyInStart(sql); err != nil {
		return 0, err
	}
	for off := 0; off < len(payload); off += chunkBytes {
		end := min(off+chunkBytes, len(payload))
		if err := c.SendCopyData(payload[off:end]); err != nil {
			return 0, err
		}
	}
	return c.CopyInFinish()
}

// CopyOut executes a COPY ... TO STDOUT query and returns all CopyData bytes.
func (c *PGClient) CopyOut(sql string) ([]byte, error) {
	if err := c.writeSimpleQuery(sql); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			if firstErr != nil {
				return out.Bytes(), firstErr
			}
			return out.Bytes(), err
		}
		switch typ {
		case 'd':
			out.Write(body)
		case 'E':
			if firstErr == nil {
				firstErr = parsePGError(body)
			}
		case 'Z':
			return out.Bytes(), firstErr
		}
	}
}

func (c *PGClient) writeSimpleQuery(sql string) error {
	c.buf = c.buf[:0]
	c.buf = append(c.buf, 'Q', 0, 0, 0, 0)
	c.buf = appendCString(c.buf, sql)
	binary.BigEndian.PutUint32(c.buf[1:5], uint32(len(c.buf)-1))
	_, err := c.conn.Write(c.buf)
	return err
}

func (c *PGClient) sendFrame(tag byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = tag
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)+4))
	if _, err := c.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := c.conn.Write(payload)
		return err
	}
	return nil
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
	var bindStart int
	c.buf, bindStart = appendBindExecSyncPrefix(c.buf, name, len(params))
	for _, p := range params {
		c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(p)))
		c.buf = append(c.buf, p...)
	}
	c.buf = appendBindExecSyncSuffix(c.buf, bindStart)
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
		var bindStart int
		c.buf, bindStart = appendBindExecSyncPrefix(c.buf, name, 1)
		c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(p)))
		c.buf = append(c.buf, p...)
		c.buf = appendBindExecSyncSuffix(c.buf, bindStart)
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
	var bindStart int
	c.buf, bindStart = appendBindExecSyncPrefix(c.buf, name, len(params))
	for _, p := range params {
		c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(len(p)))
		c.buf = append(c.buf, p...)
	}
	c.buf = appendBindExecSyncSuffix(c.buf, bindStart)
	if _, err := c.conn.Write(c.buf); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

func appendBindExecSyncPrefix(dst []byte, stmt string, nParams int) ([]byte, int) {
	bindStart := len(dst)
	dst = append(dst, 'B', 0, 0, 0, 0)
	dst = appendCString(dst, "") // unnamed portal
	dst = appendCString(dst, stmt)
	dst = binary.BigEndian.AppendUint16(dst, 0) // all text param format
	dst = binary.BigEndian.AppendUint16(dst, uint16(nParams))
	return dst, bindStart
}

func appendBindExecSyncSuffix(dst []byte, bindStart int) []byte {
	dst = binary.BigEndian.AppendUint16(dst, 0) // all text result format
	binary.BigEndian.PutUint32(dst[bindStart+1:bindStart+5], uint32(len(dst)-bindStart-1))

	execStart := len(dst)
	dst = append(dst, 'E', 0, 0, 0, 0)
	dst = appendCString(dst, "")
	dst = binary.BigEndian.AppendUint32(dst, 0) // unlimited rows
	binary.BigEndian.PutUint32(dst[execStart+1:execStart+5], uint32(len(dst)-execStart-1))

	return append(dst, 'S', 0, 0, 0, 4)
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
		rel := bytes.IndexByte(body[i:], 0)
		var val string
		if rel < 0 {
			val = string(body[i:])
			i = len(body)
		} else {
			val = string(body[i : i+rel])
			i += rel + 1
		}
		switch kind {
		case 'C':
			pe.Code = val
		case 'M':
			pe.Message = val
		case 'D':
			pe.Detail = val
		}
	}
	if pe.Message == "" {
		pe.Message = "unknown error"
	}
	return &pe
}

func decodeDataRowText(body []byte, nullText string) ([]string, error) {
	if len(body) < 2 {
		return nil, errors.New("pgcompare: truncated DataRow")
	}
	cols := int(binary.BigEndian.Uint16(body[0:2]))
	out := make([]string, cols)
	off := 2
	for i := range cols {
		if off+4 > len(body) {
			return nil, errors.New("pgcompare: truncated DataRow column")
		}
		sz := int32(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		if sz < 0 {
			out[i] = nullText
			continue
		}
		end := off + int(sz)
		if end > len(body) {
			return nil, errors.New("pgcompare: truncated DataRow value")
		}
		out[i] = string(body[off:end])
		off = end
	}
	return out, nil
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
