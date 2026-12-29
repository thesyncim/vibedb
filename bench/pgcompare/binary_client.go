package pgcompare

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	vdb1OpPrepare         byte = 1
	vdb1OpExecInt64       byte = 2
	vdb1OpClose           byte = 3
	vdb1OpExecTypedInsert byte = 4

	vdb1TypedArgInt64 byte = 0
	vdb1TypedArgText  byte = 1

	vdb1FlagBinaryResult byte = 1 << 0
	vdb1StatusOK         byte = 0

	vdb1ExecReq1Len = 16
	vdb1ReplyHdrLen = 9
)

var vdb1Magic = [8]byte{'V', 'D', 'B', '1', 0x00, 0x01, 0x00, 0x00}

// BinaryClient speaks the VDB1 compact binary wire protocol over TCP or AF_UNIX
// against any pgwire.Server listener. Warm ExecInt64 and ExecInt64Pipeline calls
// allocate 0 B/op.
type BinaryClient struct {
	conn   net.Conn
	br     *bufio.Reader
	reqBuf [16]byte
	hdrBuf [vdb1ReplyHdrLen]byte
	pipeTx []byte
}

// BinaryInsertArg holds one typed scalar parameter for
// BinaryClient.ExecTypedInsertPipeline.
type BinaryInsertArg struct {
	IntVal  int64
	TextVal []byte
	IsText  bool
}

// DialBinary connects to a pgwire.Server over network ("tcp" or "unix") and
// negotiates VDB1 binary mode.
func DialBinary(network, addr, user, database string) (*BinaryClient, error) {
	conn, err := net.Dial(network, addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var hs []byte
	hs = append(hs, vdb1Magic[:]...)
	hs = binary.BigEndian.AppendUint16(hs, uint16(len(user)))
	hs = append(hs, user...)
	hs = binary.BigEndian.AppendUint16(hs, uint16(len(database)))
	hs = append(hs, database...)
	if _, err := conn.Write(hs); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReaderSize(conn, 16<<10)
	status, err := br.ReadByte()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if status != vdb1StatusOK {
		var lbuf [2]byte
		_, _ = io.ReadFull(br, lbuf[:])
		msg := make([]byte, binary.BigEndian.Uint16(lbuf[:]))
		_, _ = io.ReadFull(br, msg)
		_ = conn.Close()
		return nil, fmt.Errorf("pgwire binary auth failed (status=%d): %s", status, string(msg))
	}
	_ = conn.SetDeadline(time.Time{})
	return &BinaryClient{conn: conn, br: br}, nil
}

// Prepare compiles sql on the server and returns its integer stmtID and output
// column OIDs.
func (c *BinaryClient) Prepare(sql string) (uint32, []int32, error) {
	req := make([]byte, 5+len(sql))
	req[0] = vdb1OpPrepare
	binary.BigEndian.PutUint32(req[1:5], uint32(len(sql)))
	copy(req[5:], sql)
	if _, err := c.conn.Write(req); err != nil {
		return 0, nil, err
	}
	status, err := c.br.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	if status != vdb1StatusOK {
		return 0, nil, c.readBinaryErr(status)
	}
	var hdr [6]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	stmtID := binary.BigEndian.Uint32(hdr[0:4])
	nCols := int(binary.BigEndian.Uint16(hdr[4:6]))
	oids := make([]int32, nCols)
	if nCols > 0 {
		raw := make([]byte, 4*nCols)
		if _, err := io.ReadFull(c.br, raw); err != nil {
			return 0, nil, err
		}
		for i := range nCols {
			oids[i] = int32(binary.BigEndian.Uint32(raw[4*i : 4*i+4]))
		}
	}
	return stmtID, oids, nil
}

func (c *BinaryClient) readBinaryErr(status byte) error {
	var lbuf [4]byte
	if _, err := io.ReadFull(c.br, lbuf[:]); err != nil {
		return err
	}
	msg := make([]byte, binary.BigEndian.Uint32(lbuf[:]))
	if _, err := io.ReadFull(c.br, msg); err != nil {
		return err
	}
	return fmt.Errorf("pgwire binary error (status=%d): %s", status, string(msg))
}

// ExecInt64 executes a single prepared statement taking one int64 parameter and
// appends the packed binary row payload into dst with zero allocations warm.
func (c *BinaryClient) ExecInt64(stmtID uint32, param int64, dst []byte) (uint32, []byte, error) {
	c.reqBuf[0] = vdb1OpExecInt64
	c.reqBuf[1] = vdb1FlagBinaryResult
	binary.BigEndian.PutUint16(c.reqBuf[2:4], 1)
	binary.BigEndian.PutUint32(c.reqBuf[4:8], stmtID)
	binary.BigEndian.PutUint64(c.reqBuf[8:16], uint64(param))
	if _, err := c.conn.Write(c.reqBuf[:]); err != nil {
		return 0, dst, err
	}
	return c.readOneReply(dst)
}

func growVDB1Dst(dst []byte, need int) ([]byte, int) {
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start, start+need)
		copy(grown, dst)
		dst = grown
	}
	return dst[:start+need], start
}

func decodeBufferedVDB1Reply(hdr, dst []byte) (rows uint32, next []byte, step int, ok bool, err error) {
	if len(hdr) < vdb1ReplyHdrLen {
		return 0, dst, 0, false, nil
	}
	if hdr[0] != vdb1StatusOK {
		return 0, dst, vdb1ReplyHdrLen, false, fmt.Errorf("pgwire binary exec error (status=%d)", hdr[0])
	}
	rows = binary.BigEndian.Uint32(hdr[1:5])
	plen := int(binary.BigEndian.Uint32(hdr[5:9]))
	step = vdb1ReplyHdrLen + plen
	if len(hdr) < step {
		return 0, dst, 0, false, nil
	}
	var start int
	dst, start = growVDB1Dst(dst, plen)
	if plen > 0 {
		copy(dst[start:], hdr[vdb1ReplyHdrLen:step])
	}
	return rows, dst, step, true, nil
}

func (c *BinaryClient) readOneReply(dst []byte) (uint32, []byte, error) {
	if peek, err := c.br.Peek(vdb1ReplyHdrLen); err == nil {
		if avail := c.br.Buffered(); avail > len(peek) {
			peek, _ = c.br.Peek(avail)
		}
		rows, next, step, ok, derr := decodeBufferedVDB1Reply(peek, dst)
		if derr != nil {
			_, _ = c.br.Discard(step)
			return 0, next, derr
		}
		if ok {
			_, _ = c.br.Discard(step)
			return rows, next, nil
		}
	}
	if _, err := io.ReadFull(c.br, c.hdrBuf[:]); err != nil {
		return 0, dst, err
	}
	if c.hdrBuf[0] != vdb1StatusOK {
		return 0, dst, fmt.Errorf("pgwire binary exec error (status=%d)", c.hdrBuf[0])
	}
	rows := binary.BigEndian.Uint32(c.hdrBuf[1:5])
	plen := int(binary.BigEndian.Uint32(c.hdrBuf[5:9]))
	var start int
	dst, start = growVDB1Dst(dst, plen)
	if plen > 0 {
		if _, err := io.ReadFull(c.br, dst[start:]); err != nil {
			return 0, dst[:start], err
		}
	}
	return rows, dst, nil
}

// ExecInt64Pipeline writes len(ids) 16-byte ExecInt64 requests in one Write
// call and reads all replies back into dst with zero allocations warm.
func (c *BinaryClient) ExecInt64Pipeline(stmtID uint32, ids []int64, dst []byte) (uint64, []byte, error) {
	need := len(ids) * vdb1ExecReq1Len
	if cap(c.pipeTx) < need {
		c.pipeTx = make([]byte, need)
	}
	buf := c.pipeTx[:need]
	for i, id := range ids {
		off := i * vdb1ExecReq1Len
		buf[off] = vdb1OpExecInt64
		buf[off+1] = vdb1FlagBinaryResult
		binary.BigEndian.PutUint16(buf[off+2:off+4], 1)
		binary.BigEndian.PutUint32(buf[off+4:off+8], stmtID)
		binary.BigEndian.PutUint64(buf[off+8:off+16], uint64(id))
	}
	if _, err := c.conn.Write(buf); err != nil {
		return 0, dst, err
	}
	var total uint64
	done := 0
	for done < len(ids) {
		if avail := c.br.Buffered(); avail < vdb1ReplyHdrLen {
			if _, err := c.br.Peek(vdb1ReplyHdrLen); err != nil {
				rows, next, rerr := c.readOneReply(dst)
				if rerr != nil {
					return total, next, rerr
				}
				total += uint64(rows)
				dst = next
				done++
				continue
			}
		}
		peek, err := c.br.Peek(c.br.Buffered())
		if err != nil {
			return total, dst, err
		}
		off := 0
		for done < len(ids) && len(peek)-off >= vdb1ReplyHdrLen {
			rows, next, step, ok, derr := decodeBufferedVDB1Reply(peek[off:], dst)
			if derr != nil {
				_, _ = c.br.Discard(off + step)
				return total, next, derr
			}
			if !ok {
				break
			}
			dst = next
			total += uint64(rows)
			off += step
			done++
		}
		if off > 0 {
			_, _ = c.br.Discard(off)
			continue
		}
		rows, next, rerr := c.readOneReply(dst)
		if rerr != nil {
			return total, next, rerr
		}
		total += uint64(rows)
		dst = next
		done++
	}
	return total, dst, nil
}

// ExecTypedInsertPipeline writes len(rows) vdb1OpExecTypedInsert frames in one
// Write call and reads all replies back, returning total inserted rows.
// Zero allocations warm.
func (c *BinaryClient) ExecTypedInsertPipeline(stmtID uint32, rows [][]BinaryInsertArg) (uint64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	buf := c.pipeTx[:0]
	for _, row := range rows {
		nParams := len(row)
		buf = append(buf, vdb1OpExecTypedInsert, 0)
		buf = binary.BigEndian.AppendUint16(buf, uint16(nParams))
		buf = binary.BigEndian.AppendUint32(buf, stmtID)
		for i := range nParams {
			arg := &row[i]
			if arg.IsText {
				buf = append(buf, vdb1TypedArgText)
				buf = binary.BigEndian.AppendUint16(buf, uint16(len(arg.TextVal)))
				buf = append(buf, arg.TextVal...)
			} else {
				buf = append(buf, vdb1TypedArgInt64)
				buf = binary.BigEndian.AppendUint64(buf, uint64(arg.IntVal))
			}
		}
	}
	c.pipeTx = buf
	if _, err := c.conn.Write(buf); err != nil {
		return 0, err
	}
	var total uint64
	for range rows {
		rowsAffected, _, err := c.readOneReply(nil)
		if err != nil {
			return total, err
		}
		total += uint64(rowsAffected)
	}
	return total, nil
}

// Close sends vdb1OpClose and closes the underlying connection.
func (c *BinaryClient) Close() error {
	_, _ = c.conn.Write([]byte{vdb1OpClose})
	return c.conn.Close()
}
