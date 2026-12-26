package pgwire

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"

	"github.com/thesyncim/vibedb/internal/netpoll"
)

// VBPClientConfig configures DialVBP and NewVBPClient.
type VBPClientConfig struct {
	User          string
	Database      string
	MaxFrameBytes int
	ReadTimeout   time.Duration
	WriteTimeout  time.Duration
	// Stateful enables lockstep connection-scoped ring-dictionary and temporal
	// anchor delta coding across batches (0 extra RTTs).
	Stateful bool
}

func (c VBPClientConfig) maxFrame() int {
	if c.MaxFrameBytes <= 0 {
		return maxMessageBody
	}
	return c.MaxFrameBytes
}

// VBPClient speaks the unified VBP compact binary pipeline protocol over a live
// net.Conn with single-write request framing and zero heap allocations warm.
// Not safe for concurrent use.
type VBPClient struct {
	conn         net.Conn
	maxFrame     int
	readTimeout  time.Duration
	writeTimeout time.Duration
	reqSess      *VBPSession
	respSess     *VBPSession

	rxBuf    []byte
	rxOff    int
	rxEnd    int
	reqBuf   []byte
	respBuf  []byte
	lastReq  int
	lastResp int
}

// DialVBP connects to addr over TCP, enables TCP_NODELAY, and negotiates
// _vibedb_wire=vbp during PostgreSQL v3 startup.
func DialVBP(addr string, cfg VBPClientConfig) (*VBPClient, error) {
	d := net.Dialer{Timeout: cfg.ReadTimeout}
	conn, err := d.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c, err := NewVBPClient(conn, cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// NewVBPClient negotiates _vibedb_wire=vbp on an already-connected net.Conn.
func NewVBPClient(conn net.Conn, cfg VBPClientConfig) (*VBPClient, error) {
	if conn == nil {
		return nil, ErrSOTAWireProtocol
	}
	conn = netpoll.WrapAdaptivePollConn(conn)
	if err := sendVBPStartup(conn, cfg); err != nil {
		return nil, err
	}
	if err := expectVBPStartupOK(conn, cfg.ReadTimeout); err != nil {
		return nil, err
	}
	initCap := min(sotaWireDefaultBufBytes, cfg.maxFrame()) + 4
	var reqSess, respSess *VBPSession
	if cfg.Stateful {
		reqSess = NewVBPSession(0)
		respSess = NewVBPSession(0)
	}
	return &VBPClient{
		conn:         conn,
		maxFrame:     cfg.maxFrame(),
		readTimeout:  cfg.ReadTimeout,
		writeTimeout: cfg.WriteTimeout,
		reqSess:      reqSess,
		respSess:     respSess,
		rxBuf:        make([]byte, 4096),
		reqBuf:       make([]byte, 4, initCap),
		respBuf:      make([]byte, 0, initCap),
	}, nil
}

// readResponseFrame reads one 4-byte length-prefixed VBP response frame using
// a small read-ahead buffer so typical header+payload responses arrive in a
// single Read syscall with zero allocations warm.
func (c *VBPClient) readResponseFrame() ([]byte, error) {
	// Ensure 4-byte length prefix is available.
	for c.rxEnd-c.rxOff < 4 {
		if c.rxOff > 0 {
			c.rxEnd = copy(c.rxBuf, c.rxBuf[c.rxOff:c.rxEnd])
			c.rxOff = 0
		}
		n, err := c.conn.Read(c.rxBuf[c.rxEnd:])
		c.rxEnd += n
		if err != nil {
			if c.rxEnd-c.rxOff >= 4 {
				break
			}
			return nil, err
		}
	}
	respLen := int(binary.LittleEndian.Uint32(c.rxBuf[c.rxOff : c.rxOff+4]))
	c.rxOff += 4
	if respLen < vbpBaseHdrBytes || respLen > c.maxFrame {
		return nil, ErrSOTAWireFrameLimit
	}
	avail := c.rxEnd - c.rxOff
	if avail >= respLen {
		frame := c.rxBuf[c.rxOff : c.rxOff+respLen]
		c.rxOff += respLen
		if c.rxOff == c.rxEnd {
			c.rxOff = 0
			c.rxEnd = 0
		}
		return frame, nil
	}
	if cap(c.respBuf) < respLen {
		c.respBuf = make([]byte, respLen)
	}
	frame := c.respBuf[:respLen]
	copied := copy(frame, c.rxBuf[c.rxOff:c.rxEnd])
	c.rxOff = 0
	c.rxEnd = 0
	if _, err := io.ReadFull(c.conn, frame[copied:]); err != nil {
		return nil, err
	}
	return frame, nil
}

// DoBatchInto encodes req into a single length-prefixed VBP frame, emits it in
// one Write syscall, reads the response frame, and decodes it into decSc.
// Warm calls allocate 0 B/op and 0 allocs/op.
func (c *VBPClient) DoBatchInto(req *VBPRequest, encSc, decSc *VBPScratch) (*VBPResponse, error) {
	if c == nil || c.conn == nil {
		return nil, ErrSOTAWireProtocol
	}
	out, err := EncodeVBPRequestInto(c.reqBuf[:4], req, c.reqSess, encSc)
	if err != nil {
		return nil, err
	}
	payloadLen := len(out) - 4
	if payloadLen < vbpBaseHdrBytes || payloadLen > c.maxFrame {
		return nil, ErrSOTAWireFrameLimit
	}
	binary.LittleEndian.PutUint32(out[0:4], uint32(payloadLen))
	c.reqBuf = out
	c.lastReq = len(out)

	setSOTADeadline(c.conn, c.conn.SetWriteDeadline, c.writeTimeout)
	if err := WriteVBPFrame(c.conn, out); err != nil {
		return nil, err
	}

	setSOTADeadline(c.conn, c.conn.SetReadDeadline, c.readTimeout)
	frame, err := c.readResponseFrame()
	if err != nil {
		return nil, err
	}
	c.lastResp = 4 + len(frame)
	return DecodeVBPResponseViewInto(frame, c.respSess, decSc)
}

// LastReqBytes returns the wire size (including the 4-byte length prefix) of
// the most recent request frame sent.
func (c *VBPClient) LastReqBytes() int { return c.lastReq }

// LastRespBytes returns the wire size (including the 4-byte length prefix) of
// the most recent response frame received.
func (c *VBPClient) LastRespBytes() int { return c.lastResp }

// Close sends a 4-byte zero sentinel best-effort and closes the connection.
func (c *VBPClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	var zero [4]byte
	_, _ = c.conn.Write(zero[:])
	err := c.conn.Close()
	c.conn = nil
	return err
}

func sendVBPStartup(conn net.Conn, cfg VBPClientConfig) error {
	user := cfg.User
	if user == "" {
		user = "postgres"
	}
	db := cfg.Database
	if db == "" {
		db = "postgres"
	}
	var buf [256]byte
	out := buf[:0]
	out = append(out, 0, 0, 0, 0)
	out = binary.BigEndian.AppendUint32(out, protocolVersion30)
	out = appendStartupKV(out, "user", user)
	out = appendStartupKV(out, "database", db)
	out = appendStartupKV(out, SOTAWireParam, SOTAWireVBP)
	out = append(out, 0)
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	setSOTADeadline(conn, conn.SetWriteDeadline, cfg.WriteTimeout)
	return WriteVBPFrame(conn, out)
}

func appendStartupKV(dst []byte, k, v string) []byte {
	dst = append(dst, k...)
	dst = append(dst, 0)
	dst = append(dst, v...)
	dst = append(dst, 0)
	return dst
}

func expectVBPStartupOK(conn net.Conn, timeout time.Duration) error {
	var hdr [5]byte
	var buf [256]byte
	sawAuthOK := false
	sawVBP := false

	for {
		setSOTADeadline(conn, conn.SetReadDeadline, timeout)
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return err
		}
		tag := hdr[0]
		msgLen := int(binary.BigEndian.Uint32(hdr[1:5]))
		if msgLen < 4 || msgLen > sotaWireMaxStartupBytes {
			return ErrSOTAWireProtocol
		}
		bodyLen := msgLen - 4
		var body []byte
		if bodyLen <= len(buf) {
			body = buf[:bodyLen]
		} else {
			body = make([]byte, bodyLen)
		}
		if bodyLen > 0 {
			if _, err := io.ReadFull(conn, body); err != nil {
				return err
			}
		}

		switch tag {
		case msgAuthentication:
			if len(body) != 4 || binary.BigEndian.Uint32(body) != 0 {
				return ErrSOTAWireUnsupported
			}
			sawAuthOK = true
		case msgParameterStatus:
			k, v, ok := splitKV(body)
			if !ok {
				return ErrSOTAWireProtocol
			}
			if k == SOTAWireParam && v == SOTAWireVBP {
				sawVBP = true
			}
		case msgBackendKeyData:
		case msgReadyForQuery:
			if !sawAuthOK || !sawVBP || len(body) != 1 || body[0] != statusIdle {
				return ErrSOTAWireUnsupported
			}
			return nil
		case msgErrorResponse:
			return errors.New("pgwire: server rejected VBP startup")
		default:
			return ErrSOTAWireProtocol
		}
	}
}

func splitKV(body []byte) (key, val string, ok bool) {
	if len(body) == 0 || body[len(body)-1] != 0 {
		return "", "", false
	}
	i := 0
	for i < len(body) && body[i] != 0 {
		i++
	}
	if i >= len(body)-1 {
		return "", "", false
	}
	return string(body[:i]), string(body[i+1 : len(body)-1]), true
}
