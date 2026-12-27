package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/netpoll"
)

// SOTAWireParam is the PostgreSQL v3 startup parameter for the wire mode.
const SOTAWireParam = "_vibedb_wire"

// SOTAWirePGv3 is the startup parameter value (and default) for PostgreSQL v3
// extended pipelining.
const SOTAWirePGv3 = "pgv3"

// SOTAWireMode identifies the framing used by the OnFrame callback.
type SOTAWireMode uint8

// SOTAWireModePGv3 identifies a PostgreSQL v3 extended-protocol batch.
const SOTAWireModePGv3 SOTAWireMode = 0

const (
	sotaWireMaxStartupBytes = 65536
	sotaWireDefaultBufBytes = 64 * 1024
)

var (
	// ErrSOTAWireUnsupported reports an unknown or unconfigured wire mode.
	ErrSOTAWireUnsupported = errors.New("pgwire: unsupported wire mode")
	// ErrSOTAWireFrameLimit reports a startup packet or pipeline batch outside safety bounds.
	ErrSOTAWireFrameLimit = errors.New("pgwire: wire frame exceeds safety limit")
	// ErrSOTAWireProtocol reports malformed startup or framing bytes.
	ErrSOTAWireProtocol = errors.New("pgwire: malformed wire protocol frame")
)

// SOTAWireConfig configures ServeSOTAWireConn.
type SOTAWireConfig struct {
	MaxFrameBytes int
	Limits        PipelineBatchLimits
	ReadTimeout   time.Duration
	WriteTimeout  time.Duration
	PipelineExec  PipelineBatchExecutor
	StartupParams func(params map[string]string) error
	OnFrame       func(mode SOTAWireMode, reqBytes, respBytes int)
}

func (c SOTAWireConfig) maxFrame() int {
	if c.MaxFrameBytes <= 0 {
		return maxMessageBody
	}
	return c.MaxFrameBytes
}

// ServeSOTAWireConn performs PostgreSQL v3 startup and serves pipeline batches
// until the client terminates the connection or a protocol error occurs.
func ServeSOTAWireConn(conn net.Conn, cfg SOTAWireConfig) error {
	if conn == nil {
		return ErrSOTAWireProtocol
	}
	conn = netpoll.WrapAdaptivePollConn(conn)
	supported, params, err := readSOTAStartupParams(conn, cfg.ReadTimeout, cfg.StartupParams != nil)
	if err != nil {
		return err
	}
	if cfg.StartupParams != nil {
		if err := cfg.StartupParams(params); err != nil {
			_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateInvalidAuthorization, err.Error())
			return err
		}
	}

	if !supported {
		_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateFeatureNotSupported, "unsupported _vibedb_wire mode")
		return ErrSOTAWireUnsupported
	}
	if cfg.PipelineExec == nil {
		_ = writeSOTAStartupError(conn, cfg.WriteTimeout, sqlstateFeatureNotSupported, ErrSOTAWireUnsupported.Error())
		return ErrSOTAWireUnsupported
	}
	if err := writeSOTAStartupOK(conn, cfg.WriteTimeout); err != nil {
		return err
	}
	return servePGv3PipelineLoop(conn, cfg)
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

func readSOTAStartupParams(conn net.Conn, timeout time.Duration, needMap bool) (bool, map[string]string, error) {
	var hdr [8]byte
	var stack [sotaWireStackStartupBytes]byte
	for {
		setSOTADeadline(conn, conn.SetReadDeadline, timeout)
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return false, nil, err
		}
		pktLen := binary.BigEndian.Uint32(hdr[0:4])
		code := binary.BigEndian.Uint32(hdr[4:8])
		if pktLen < 8 || pktLen > sotaWireMaxStartupBytes {
			return false, nil, ErrSOTAWireFrameLimit
		}
		if code == codeSSLRequest || code == codeGSSENCRequest {
			if pktLen != 8 {
				return false, nil, ErrSOTAWireProtocol
			}
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return false, nil, err
			}
			continue
		}
		if code != protocolVersion30 {
			return false, nil, ErrSOTAWireProtocol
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
				return false, nil, err
			}
		}
		if needMap {
			params := make(map[string]string, 4)
			supported, err := parseSOTAStartupBodyMap(body, params)
			return supported, params, err
		}
		supported, err := parseSOTAStartupBody(body)
		return supported, nil, err
	}
}

func supportedStartupWireMode(value string) bool {
	return value == "" || value == SOTAWirePGv3
}

// parseSOTAStartupBody checks the startup parameters without copying them.
func parseSOTAStartupBody(body []byte) (bool, error) {
	return parseSOTAStartupBodyMap(body, nil)
}

// parseSOTAStartupBodyMap reports whether the client requested PGv3. Only
// callers with a startup callback need a copy of the parameters.
func parseSOTAStartupBodyMap(body []byte, params map[string]string) (bool, error) {
	if len(body) == 0 || body[len(body)-1] != 0 {
		return false, ErrSOTAWireProtocol
	}
	supported := true
	pos := 0
	for pos < len(body) {
		kEnd := bytes.IndexByte(body[pos:], 0)
		if kEnd < 0 {
			return false, ErrSOTAWireProtocol
		}
		if kEnd == 0 {
			if pos+1 != len(body) {
				return false, ErrSOTAWireProtocol
			}
			return supported, nil
		}
		key := body[pos : pos+kEnd]
		pos += kEnd + 1
		vEnd := bytes.IndexByte(body[pos:], 0)
		if vEnd < 0 {
			return false, ErrSOTAWireProtocol
		}
		value := body[pos : pos+vEnd]
		if string(key) == SOTAWireParam && !supportedStartupWireMode(string(value)) {
			supported = false
		}
		if params != nil {
			params[string(key)] = string(value)
		}
		pos += vEnd + 1
	}
	return false, ErrSOTAWireProtocol
}

func writeSOTAStartupOK(conn net.Conn, timeout time.Duration) error {
	var buf [128]byte
	out := buf[:0]
	// AuthenticationOK ('R', len=8, code=0)
	out = append(out, msgAuthentication, 0, 0, 0, 8, 0, 0, 0, 0)
	// ParameterStatus ('S', len, "_vibedb_wire\0", "pgv3\0")
	out = appendSOTAParamStatus(out, SOTAWireParam, SOTAWirePGv3)
	// ReadyForQuery ('Z', len=5, 'I')
	out = appendReadyForQuery(out, statusIdle)
	setSOTADeadline(conn, conn.SetWriteDeadline, timeout)
	return WritePipelineBatch(conn, out)
}

func writeSOTAStartupError(conn net.Conn, timeout time.Duration, code, msg string) error {
	var buf [256]byte
	out := appendPipelineError(buf[:0], &PipelineError{
		Severity: "FATAL",
		Code:     code,
		Message:  msg,
	})
	setSOTADeadline(conn, conn.SetWriteDeadline, timeout)
	return WritePipelineBatch(conn, out)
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

// DefaultMaxConnMemBytes caps scratch memory per connection at 64 KiB.
const DefaultMaxConnMemBytes int64 = 64 << 10

// ErrWireBudgetExceeded reports a refused connection or global reservation.
var ErrWireBudgetExceeded = errors.New("pgwire: wire memory budget exceeded")

// WireMemBudget enforces both a hard per-connection byte cap (MaxConnMemBytes)
// and a lock-free atomic global memory ceiling across all connections.
// Contains zero GC pointers.
type WireMemBudget struct {
	used         atomic.Int64
	peak         atomic.Int64
	rejected     atomic.Uint64
	limit        int64
	maxConnBytes int64
}

// NewWireMemBudget creates a global budget with per-connection cap maxConnBytes
// (defaults to DefaultMaxConnMemBytes when <= 0).
func NewWireMemBudget(globalLimit, maxConnBytes int64) *WireMemBudget {
	if maxConnBytes <= 0 {
		maxConnBytes = DefaultMaxConnMemBytes
	}
	if globalLimit < maxConnBytes {
		globalLimit = maxConnBytes
	}
	return &WireMemBudget{
		limit:        globalLimit,
		maxConnBytes: maxConnBytes,
	}
}

// Limit returns the global memory ceiling in bytes.
func (b *WireMemBudget) Limit() int64 { return b.limit }

// MaxConnMemBytes returns the hard per-connection byte cap.
func (b *WireMemBudget) MaxConnMemBytes() int64 { return b.maxConnBytes }

// Used returns currently reserved bytes across all connections.
func (b *WireMemBudget) Used() int64 { return b.used.Load() }

// Peak returns the high-water mark of global reserved bytes.
func (b *WireMemBudget) Peak() int64 { return b.peak.Load() }

// Rejected returns the count of refused reservations due to caps.
func (b *WireMemBudget) Rejected() uint64 { return b.rejected.Load() }

// Reserve atomically reserves n bytes if used+n <= limit.
func (b *WireMemBudget) Reserve(n int64) bool {
	if n <= 0 {
		return true
	}
	if n > b.limit {
		b.rejected.Add(1)
		return false
	}
	for {
		cur := b.used.Load()
		if cur > b.limit-n {
			b.rejected.Add(1)
			return false
		}
		next := cur + n
		if b.used.CompareAndSwap(cur, next) {
			for {
				p := b.peak.Load()
				if next <= p || b.peak.CompareAndSwap(p, next) {
					break
				}
			}
			return true
		}
	}
}

// Release frees n previously reserved bytes.
func (b *WireMemBudget) Release(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := b.used.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if b.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

// WireConnBudget enforces the connection limit and reserves the same bytes
// against the shared WireMemBudget.
type WireConnBudget struct {
	used   atomic.Int64
	limit  int64
	global *WireMemBudget
}

// AcquireConnBudget uses the global per-connection cap unless wantLimit
// specifies a smaller positive limit.
func (b *WireMemBudget) AcquireConnBudget(wantLimit int64) *WireConnBudget {
	lim := b.maxConnBytes
	if wantLimit > 0 && wantLimit < lim {
		lim = wantLimit
	}
	return &WireConnBudget{
		limit:  lim,
		global: b,
	}
}

// Reserve enforces both the per-connection cap and the global budget.
func (cb *WireConnBudget) Reserve(n int64) error {
	if n <= 0 {
		return nil
	}
	for {
		cur := cb.used.Load()
		if cur > cb.limit-n {
			cb.global.rejected.Add(1)
			return ErrWireBudgetExceeded
		}
		if cb.used.CompareAndSwap(cur, cur+n) {
			break
		}
	}
	if !cb.global.Reserve(n) {
		cb.used.Add(-n)
		return ErrWireBudgetExceeded
	}
	return nil
}

// Release returns n bytes to both connection and global budgets.
func (cb *WireConnBudget) Release(n int64) {
	if n <= 0 {
		return
	}
	cb.used.Add(-n)
	cb.global.Release(n)
}

// Used returns bytes currently held by this connection.
func (cb *WireConnBudget) Used() int64 { return cb.used.Load() }

// Close releases any remaining reserved bytes.
func (cb *WireConnBudget) Close() {
	rem := cb.used.Swap(0)
	if rem > 0 {
		cb.global.Release(rem)
	}
}
