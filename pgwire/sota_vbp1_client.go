package pgwire

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"
)

// VBP1ClientConfig configures DialVBP1 and NewVBP1Client.
type VBP1ClientConfig struct {
	User          string
	Database      string
	MaxFrameBytes int
	ReadTimeout   time.Duration
	WriteTimeout  time.Duration
}

func (c VBP1ClientConfig) maxFrame() int {
	if c.MaxFrameBytes <= 0 {
		return maxMessageBody
	}
	return c.MaxFrameBytes
}

// VBP1Client speaks the VBP1 compact binary pipeline protocol over a live
// net.Conn with single-write request framing and zero heap allocations warm.
// Not safe for concurrent use.
type VBP1Client struct {
	conn         net.Conn
	maxFrame     int
	readTimeout  time.Duration
	writeTimeout time.Duration

	lenHdr   [4]byte
	reqBuf   []byte
	respBuf  []byte
	lastReq  int
	lastResp int
}

// DialVBP1 connects to addr over TCP, enables TCP_NODELAY, and negotiates
// _vibedb_wire=vbp1 during PostgreSQL v3 startup.
func DialVBP1(addr string, cfg VBP1ClientConfig) (*VBP1Client, error) {
	d := net.Dialer{Timeout: cfg.ReadTimeout}
	conn, err := d.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c, err := NewVBP1Client(conn, cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// NewVBP1Client negotiates _vibedb_wire=vbp1 on an already-connected net.Conn.
func NewVBP1Client(conn net.Conn, cfg VBP1ClientConfig) (*VBP1Client, error) {
	if conn == nil {
		return nil, ErrSOTAWireProtocol
	}
	if err := sendVBP1Startup(conn, cfg); err != nil {
		return nil, err
	}
	if err := expectVBP1StartupOK(conn, cfg.ReadTimeout); err != nil {
		return nil, err
	}
	initCap := min(sotaWireDefaultBufBytes, cfg.maxFrame()) + 4
	return &VBP1Client{
		conn:         conn,
		maxFrame:     cfg.maxFrame(),
		readTimeout:  cfg.ReadTimeout,
		writeTimeout: cfg.WriteTimeout,
		reqBuf:       make([]byte, 4, initCap),
		respBuf:      make([]byte, 0, initCap),
	}, nil
}

// DoBatchInto encodes req into a single length-prefixed VBP1 frame, emits it
// in one Write syscall, reads the response frame, and decodes it into decSc.
// Warm calls allocate 0 B/op and 0 allocs/op.
func (c *VBP1Client) DoBatchInto(req *VBP1Request, encSc, decSc *VBP1Scratch) (*VBP1Response, error) {
	if c == nil || c.conn == nil {
		return nil, ErrSOTAWireProtocol
	}
	out, err := EncodeVBP1RequestInto(c.reqBuf[:4], req, encSc)
	if err != nil {
		return nil, err
	}
	payloadLen := len(out) - 4
	if payloadLen < vbp1HeaderBytes || payloadLen > c.maxFrame {
		return nil, ErrSOTAWireFrameLimit
	}
	binary.LittleEndian.PutUint32(out[0:4], uint32(payloadLen))
	c.reqBuf = out
	c.lastReq = len(out)

	setSOTADeadline(c.conn, c.conn.SetWriteDeadline, c.writeTimeout)
	if err := WriteVBP1Frame(c.conn, out); err != nil {
		return nil, err
	}

	setSOTADeadline(c.conn, c.conn.SetReadDeadline, c.readTimeout)
	if _, err := io.ReadFull(c.conn, c.lenHdr[:]); err != nil {
		return nil, err
	}
	respLen := int(binary.LittleEndian.Uint32(c.lenHdr[:]))
	if respLen < vbp1HeaderBytes || respLen > c.maxFrame {
		return nil, ErrSOTAWireFrameLimit
	}
	if cap(c.respBuf) < respLen {
		c.respBuf = make([]byte, respLen)
	}
	frame := c.respBuf[:respLen]
	if _, err := io.ReadFull(c.conn, frame); err != nil {
		return nil, err
	}
	c.lastResp = 4 + respLen
	return DecodeVBP1ResponseViewInto(frame, decSc)
}

// LastReqBytes returns the wire size (including the 4-byte length prefix) of
// the most recent request frame sent.
func (c *VBP1Client) LastReqBytes() int { return c.lastReq }

// LastRespBytes returns the wire size (including the 4-byte length prefix) of
// the most recent response frame received.
func (c *VBP1Client) LastRespBytes() int { return c.lastResp }

// Close sends a 4-byte zero sentinel best-effort and closes the connection.
func (c *VBP1Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	var zero [4]byte
	_, _ = c.conn.Write(zero[:])
	err := c.conn.Close()
	c.conn = nil
	return err
}

func sendVBP1Startup(conn net.Conn, cfg VBP1ClientConfig) error {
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
	out = append(out, 0, 0, 0, 0) // length placeholder
	out = binary.BigEndian.AppendUint32(out, protocolVersion30)
	out = appendStartupKV(out, "user", user)
	out = appendStartupKV(out, "database", db)
	out = appendStartupKV(out, SOTAWireParam, SOTAWireVBP1)
	out = append(out, 0)
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	setSOTADeadline(conn, conn.SetWriteDeadline, cfg.WriteTimeout)
	return WriteVBP1Frame(conn, out)
}

func appendStartupKV(dst []byte, k, v string) []byte {
	dst = append(dst, k...)
	dst = append(dst, 0)
	dst = append(dst, v...)
	dst = append(dst, 0)
	return dst
}

func expectVBP1StartupOK(conn net.Conn, timeout time.Duration) error {
	var hdr [5]byte
	var buf [256]byte
	sawAuthOK := false
	sawVBP1 := false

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
			if k == SOTAWireParam && v == SOTAWireVBP1 {
				sawVBP1 = true
			}
		case msgBackendKeyData:
			// Ignore optional BackendKeyData.
		case msgReadyForQuery:
			if !sawAuthOK || !sawVBP1 || len(body) != 1 || body[0] != statusIdle {
				return ErrSOTAWireUnsupported
			}
			return nil
		case msgErrorResponse:
			return errors.New("pgwire: server rejected VBP1 startup")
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
	key = string(body[:i])
	val = string(body[i+1 : len(body)-1])
	return key, val, true
}
