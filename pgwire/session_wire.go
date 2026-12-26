package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"

	"github.com/thesyncim/vibedb/internal/netpoll"
)

// SOTAWireParam is the PostgreSQL v3 startup parameter name used to negotiate
// compact binary pipelining on a connection.
const SOTAWireParam = "_vibedb_wire"

// SOTAWireVBP is the startup parameter value that selects unified VBP framing.
const SOTAWireVBP = "vbp"

// SOTAWireVZW1 is the startup parameter value that selects VZW1
// zero-recompress columnar passthrough framing.
const SOTAWireVZW1 = "vzw1"

// SOTAWirePGv3 is the startup parameter value (and default) for PostgreSQL v3
// extended pipelining.
const SOTAWirePGv3 = "pgv3"

// SOTAWireMode identifies the negotiated framing mode for a live connection.
type SOTAWireMode uint8

const (
	// SOTAWireModePGv3 selects PostgreSQL v3 extended-protocol batch execution.
	SOTAWireModePGv3 SOTAWireMode = iota
	// SOTAWireModeVBP selects unified VBP compact binary batch framing.
	SOTAWireModeVBP
	// SOTAWireModeVZW1 selects VZW1 zero-recompress columnar passthrough framing.
	SOTAWireModeVZW1
)

const (
	sotaWireMaxStartupBytes = 65536
	sotaWireDefaultBufBytes = 64 * 1024
)

var (
	// ErrSOTAWireUnsupported reports an unknown or unconfigured wire mode.
	ErrSOTAWireUnsupported = errors.New("pgwire: unsupported wire mode")
	// ErrSOTAWireFrameLimit reports a VBP or startup frame outside safety bounds.
	ErrSOTAWireFrameLimit = errors.New("pgwire: wire frame exceeds safety limit")
	// ErrSOTAWireCRCRequired reports a VBP request missing VBPFlagCRC32C when
	// RequireCRC32C is enabled.
	ErrSOTAWireCRCRequired = errors.New("pgwire: VBP CRC32C flag required")
	// ErrSOTAWireProtocol reports malformed startup or framing bytes.
	ErrSOTAWireProtocol = errors.New("pgwire: malformed wire protocol frame")
)

// SOTAWireConfig configures ServeSOTAWireConn and HandlePipelinedOrVBP.
type SOTAWireConfig struct {
	MaxFrameBytes int
	Limits        PipelineBatchLimits
	ReadTimeout   time.Duration
	WriteTimeout  time.Duration
	PipelineExec  PipelineBatchExecutor
	VBPExec       VBPBatchExecutor
	VZW1Handler   func(net.Conn, *WireMemBudget, *VZW1SharedDictCache) error
	VZW1Budget    *WireMemBudget
	VZW1Dicts     *VZW1SharedDictCache
	StartupParams func(params map[string]string) error
	RequireCRC32C bool
	OnFrame       func(mode SOTAWireMode, reqBytes, respBytes int)
}

func (c SOTAWireConfig) maxFrame() int {
	if c.MaxFrameBytes <= 0 {
		return maxMessageBody
	}
	return c.MaxFrameBytes
}

// ServeSOTAWireConn performs PostgreSQL v3 startup negotiation (including
// optional _vibedb_wire=vbp switching) on conn and serves batches until clean
// close, EOF, or protocol error.
func ServeSOTAWireConn(conn net.Conn, cfg SOTAWireConfig) error {
	if conn == nil {
		return ErrSOTAWireProtocol
	}
	conn = netpoll.WrapAdaptivePollConn(conn)
	modeVal, params, err := readSOTAStartupParams(conn, cfg.ReadTimeout, cfg.StartupParams != nil)
	if err != nil {
		return err
	}
	if cfg.StartupParams != nil {
		if err := cfg.StartupParams(params); err != nil {
			_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateInvalidAuthorization, err.Error())
			return err
		}
	}

	var mode SOTAWireMode
	var ackVal string
	switch modeVal {
	case "", SOTAWirePGv3:
		if cfg.PipelineExec == nil {
			err := ErrSOTAWireUnsupported
			_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateFeatureNotSupported, err.Error())
			return err
		}
		mode = SOTAWireModePGv3
		ackVal = SOTAWirePGv3
	case SOTAWireVBP:
		if cfg.VBPExec == nil {
			err := ErrSOTAWireUnsupported
			_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateFeatureNotSupported, err.Error())
			return err
		}
		mode = SOTAWireModeVBP
		ackVal = SOTAWireVBP
	case SOTAWireVZW1:
		if cfg.VZW1Handler == nil {
			err := ErrSOTAWireUnsupported
			_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateFeatureNotSupported, err.Error())
			return err
		}
		mode = SOTAWireModeVZW1
		ackVal = SOTAWireVZW1
	default:
		err := ErrSOTAWireUnsupported
		_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateFeatureNotSupported, "unsupported _vibedb_wire mode")
		return err
	}

	if err := writeSOTAStartupOK(conn, cfg.WriteTimeout, ackVal); err != nil {
		return err
	}
	return HandlePipelinedOrVBP(conn, mode, cfg)
}

// HandlePipelinedOrVBP runs the negotiated live framing loop on conn after
// startup completes. Both modes reuse caller/session-local scratch buffers and
// emit each batch response in a single Write syscall.
func HandlePipelinedOrVBP(conn net.Conn, mode SOTAWireMode, cfg SOTAWireConfig) error {
	if conn == nil {
		return ErrSOTAWireProtocol
	}
	conn = netpoll.WrapAdaptivePollConn(conn)
	switch mode {
	case SOTAWireModeVBP:
		if cfg.VBPExec == nil {
			return ErrSOTAWireUnsupported
		}
		return serveVBPLoop(conn, cfg)
	case SOTAWireModePGv3:
		if cfg.PipelineExec == nil {
			return ErrSOTAWireUnsupported
		}
		return servePGv3PipelineLoop(conn, cfg)
	case SOTAWireModeVZW1:
		if cfg.VZW1Handler == nil {
			return ErrSOTAWireUnsupported
		}
		return cfg.VZW1Handler(conn, cfg.VZW1Budget, cfg.VZW1Dicts)
	default:
		return ErrSOTAWireUnsupported
	}
}

func serveVBPLoop(conn net.Conn, cfg SOTAWireConfig) error {
	maxFrame := cfg.maxFrame()
	var lenHdr [4]byte
	inBuf := make([]byte, min(sotaWireDefaultBufBytes, maxFrame))
	respBuf := make([]byte, 4, min(sotaWireDefaultBufBytes, maxFrame)+4)
	var reqSc, respSc VBPScratch
	var reqSess, respSess *VBPSession

	for {
		setSOTADeadline(conn, conn.SetReadDeadline, cfg.ReadTimeout)
		if _, err := io.ReadFull(conn, lenHdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		frameLen := int(binary.LittleEndian.Uint32(lenHdr[:]))
		if frameLen == 0 {
			return nil
		}
		if frameLen < vbpBaseHdrBytes || frameLen > maxFrame {
			return ErrSOTAWireFrameLimit
		}
		if cap(inBuf) < frameLen {
			inBuf = make([]byte, frameLen)
		}
		frame := inBuf[:frameLen]
		if _, err := io.ReadFull(conn, frame); err != nil {
			return err
		}
		if cfg.RequireCRC32C && frame[5]&VBPFlagCRC32C == 0 {
			return ErrSOTAWireCRCRequired
		}

		// Stateless frames pass nil sessions; stateful frames lazily initialize
		// lockstep per-connection ring-dictionary & temporal anchor sessions.
		var curReqSess, curRespSess *VBPSession
		if frame[5]&VBPFlagStateless == 0 {
			if reqSess == nil {
				reqSess = NewVBPSession(0)
				respSess = NewVBPSession(0)
			}
			curReqSess = reqSess
			curRespSess = respSess
		}

		out, err := ExecuteVBPBatchInto(respBuf[:4], frame, cfg.VBPExec, curReqSess, curRespSess, &reqSc, &respSc)
		if err != nil {
			return err
		}
		payloadLen := len(out) - 4
		if payloadLen > maxFrame {
			return ErrSOTAWireFrameLimit
		}
		binary.LittleEndian.PutUint32(out[0:4], uint32(payloadLen))
		respBuf = out

		setSOTADeadline(conn, conn.SetWriteDeadline, cfg.WriteTimeout)
		if err := WriteVBPFrame(conn, out); err != nil {
			return err
		}
		if cfg.OnFrame != nil {
			cfg.OnFrame(SOTAWireModeVBP, 4+frameLen, len(out))
		}
	}
}

func servePGv3PipelineLoop(conn net.Conn, cfg SOTAWireConfig) error {
	maxFrame := cfg.maxFrame()
	lim := cfg.Limits.normalized()
	if lim.MaxMessageBytes > maxFrame {
		lim.MaxMessageBytes = maxFrame
	}
	inBuf := make([]byte, min(sotaWireDefaultBufBytes, maxFrame))
	outBuf := make([]byte, 0, min(sotaWireDefaultBufBytes, maxFrame))
	var sc PipelineBatchScratch
	buffered := 0

	for {
		if buffered == len(inBuf) {
			if len(inBuf) >= maxFrame {
				return ErrSOTAWireFrameLimit
			}
			nextCap := min(len(inBuf)*2, maxFrame)
			grown := make([]byte, nextCap)
			copy(grown, inBuf[:buffered])
			inBuf = grown
		}
		setSOTADeadline(conn, conn.SetReadDeadline, cfg.ReadTimeout)
		n, rerr := conn.Read(inBuf[buffered:])
		if n > 0 {
			buffered += n
		}
		if buffered == 0 {
			if rerr == nil {
				continue
			}
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}

		// Strip trailing PG Terminate ('X', len=4) if present at a frame boundary.
		batch := inBuf[:buffered]
		terminate := false
		if len(batch) >= 5 && batch[0] == msgTerminate && binary.BigEndian.Uint32(batch[1:5]) == 4 {
			return nil
		}
		if len(batch) >= 5 {
			batch, terminate = splitBeforeTerminate(batch)
		}

		if len(batch) > 0 {
			// Wait for a Sync or Flush boundary (or Terminate) before running
			// the batch so split TCP reads still execute under one Begin/End
			// snapshot and emit one single Write syscall.
			if !terminate && !hasPipelineFlushOrSync(batch) {
				if rerr != nil {
					if errors.Is(rerr, io.EOF) {
						return nil
					}
					return rerr
				}
				continue
			}
			out, res, err := ExecutePipelinedBatchInto(outBuf[:0], batch, cfg.PipelineExec, &sc, lim)
			if err != nil {
				return err
			}
			outBuf = out
			if len(outBuf) > 0 {
				setSOTADeadline(conn, conn.SetWriteDeadline, cfg.WriteTimeout)
				if err := WritePipelineBatch(conn, outBuf); err != nil {
					return err
				}
				if cfg.OnFrame != nil {
					cfg.OnFrame(SOTAWireModePGv3, res.Consumed, len(outBuf))
				}
			}
			if terminate && !res.NeedMore {
				return nil
			}
			if res.Consumed > 0 {
				rem := buffered - res.Consumed
				if rem > 0 {
					copy(inBuf, inBuf[res.Consumed:buffered])
				}
				buffered = rem
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
	}
}

// splitBeforeTerminate returns the prefix of valid PG v3 frames preceding a
// Terminate ('X', length 4) message at a frame boundary, or (in, false) if none
// is found or an incomplete frame is encountered first.
func splitBeforeTerminate(in []byte) ([]byte, bool) {
	pos := 0
	for len(in)-pos >= 5 {
		tag := in[pos]
		msgLen := binary.BigEndian.Uint32(in[pos+1 : pos+5])
		if msgLen < 4 {
			return in, false
		}
		frameLen := 1 + uint64(msgLen)
		if frameLen > uint64(len(in)-pos) {
			return in, false
		}
		if tag == msgTerminate && msgLen == 4 {
			return in[:pos], true
		}
		pos += int(frameLen)
	}
	return in, false
}

func hasPipelineFlushOrSync(in []byte) bool {
	pos := 0
	for len(in)-pos >= 5 {
		tag := in[pos]
		msgLen := binary.BigEndian.Uint32(in[pos+1 : pos+5])
		if msgLen < 4 {
			// Let ExecutePipelinedBatchInto report the malformed frame.
			return true
		}
		frameLen := 1 + uint64(msgLen)
		if frameLen > uint64(len(in)-pos) {
			return false
		}
		if tag == msgSync || tag == msgFlush || tag == msgTerminate {
			return true
		}
		pos += int(frameLen)
	}
	return false
}

const sotaWireStackStartupBytes = 512

func readSOTAStartupParams(conn net.Conn, timeout time.Duration, needMap bool) (string, map[string]string, error) {
	var hdr [8]byte
	var stack [sotaWireStackStartupBytes]byte
	for {
		setSOTADeadline(conn, conn.SetReadDeadline, timeout)
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return "", nil, err
		}
		pktLen := binary.BigEndian.Uint32(hdr[0:4])
		code := binary.BigEndian.Uint32(hdr[4:8])
		if pktLen < 8 || pktLen > sotaWireMaxStartupBytes {
			return "", nil, ErrSOTAWireFrameLimit
		}
		if code == codeSSLRequest || code == codeGSSENCRequest {
			if pktLen != 8 {
				return "", nil, ErrSOTAWireProtocol
			}
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return "", nil, err
			}
			continue
		}
		if code != protocolVersion30 {
			return "", nil, ErrSOTAWireProtocol
		}
		bodyLen := int(pktLen - 8)
		var body []byte
		if bodyLen <= len(stack) {
			body = stack[:bodyLen]
		} else {
			body = make([]byte, bodyLen)
		}
		if bodyLen > 0 {
			if _, err := io.ReadFull(conn, body); err != nil {
				return "", nil, err
			}
		}
		if needMap {
			return parseSOTAStartupBodyMap(body)
		}
		modeVal, err := parseSOTAStartupBody(body)
		return modeVal, nil, err
	}
}

func internSOTAWireMode(raw []byte) string {
	switch string(raw) {
	case "":
		return ""
	case SOTAWirePGv3:
		return SOTAWirePGv3
	case SOTAWireVBP:
		return SOTAWireVBP
	case SOTAWireVZW1:
		return SOTAWireVZW1
	default:
		return string(raw)
	}
}

// parseSOTAStartupBody validates a PostgreSQL v3 startup parameter body and
// extracts _vibedb_wire without allocating a map or key/value strings.
func parseSOTAStartupBody(body []byte) (string, error) {
	if len(body) == 0 || body[len(body)-1] != 0 {
		return "", ErrSOTAWireProtocol
	}
	var modeVal string
	pos := 0
	for pos < len(body) {
		kEnd := bytes.IndexByte(body[pos:], 0)
		if kEnd < 0 {
			return "", ErrSOTAWireProtocol
		}
		if kEnd == 0 {
			if pos+1 != len(body) {
				return "", ErrSOTAWireProtocol
			}
			return modeVal, nil
		}
		key := body[pos : pos+kEnd]
		pos += kEnd + 1
		vEnd := bytes.IndexByte(body[pos:], 0)
		if vEnd < 0 {
			return "", ErrSOTAWireProtocol
		}
		if string(key) == SOTAWireParam {
			modeVal = internSOTAWireMode(body[pos : pos+vEnd])
		}
		pos += vEnd + 1
	}
	return "", ErrSOTAWireProtocol
}

func parseSOTAStartupBodyMap(body []byte) (string, map[string]string, error) {
	if len(body) == 0 || body[len(body)-1] != 0 {
		return "", nil, ErrSOTAWireProtocol
	}
	params := make(map[string]string, 4)
	pos := 0
	for pos < len(body) {
		kEnd := bytes.IndexByte(body[pos:], 0)
		if kEnd < 0 {
			return "", nil, ErrSOTAWireProtocol
		}
		if kEnd == 0 {
			if pos+1 != len(body) {
				return "", nil, ErrSOTAWireProtocol
			}
			return params[SOTAWireParam], params, nil
		}
		key := string(body[pos : pos+kEnd])
		pos += kEnd + 1
		vEnd := bytes.IndexByte(body[pos:], 0)
		if vEnd < 0 {
			return "", nil, ErrSOTAWireProtocol
		}
		params[key] = string(body[pos : pos+vEnd])
		pos += vEnd + 1
	}
	return "", nil, ErrSOTAWireProtocol
}

func writeSOTAStartupOK(conn net.Conn, timeout time.Duration, modeVal string) error {
	var buf [128]byte
	out := buf[:0]
	// AuthenticationOK ('R', len=8, code=0)
	out = append(out, msgAuthentication, 0, 0, 0, 8, 0, 0, 0, 0)
	// ParameterStatus ('S', len, "_vibedb_wire\0", modeVal+"\0")
	out = appendSOTAParamStatus(out, SOTAWireParam, modeVal)
	// ReadyForQuery ('Z', len=5, 'I')
	out = appendReadyForQuery(out, statusIdle)
	setSOTADeadline(conn, conn.SetWriteDeadline, timeout)
	return WriteVBPFrame(conn, out)
}

func writeSOTAStartupError(conn net.Conn, timeout time.Duration, code, msg string) error {
	var buf [256]byte
	out := appendPipelineError(buf[:0], &PipelineError{
		Severity: "FATAL",
		Code:     code,
		Message:  msg,
	})
	setSOTADeadline(conn, conn.SetWriteDeadline, timeout)
	return WriteVBPFrame(conn, out)
}

func appendSOTAParamStatus(dst []byte, key, val string) []byte {
	bodyLen := 4 + len(key) + 1 + len(val) + 1
	start := len(dst)
	dst = append(dst, msgParameterStatus, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(bodyLen))
	dst = append(dst, key...)
	dst = append(dst, 0)
	dst = append(dst, val...)
	dst = append(dst, 0)
	return dst
}

func setSOTADeadline(conn net.Conn, fn func(time.Time) error, d time.Duration) {
	if d <= 0 {
		return
	}
	_ = fn(time.Now().Add(d))
}
