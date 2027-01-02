package pgwire

import (
	"encoding/binary"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Exact wire bytes for consecutive Execute(portal="", maxRows=0) + Sync.
const (
	fusedExecuteSyncLen        = 15
	fusedTailLo         uint64 = uint64(msgExecute)<<56 | 9<<24
	fusedTailHi         uint64 = uint64(msgSync)<<32 | 4
	pipeDMLMaxBatch            = 16
	pipeReadMaxBatch           = 32
)

var (
	fusedExecuteSyncBytes = [fusedExecuteSyncLen]byte{
		msgExecute, 0, 0, 0, 9, 0, 0, 0, 0, 0,
		msgSync, 0, 0, 0, 4,
	}
	fusedSelect1Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '1', 0}
	fusedSelect0Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '0', 0}
	fusedUpdate1Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '1', 0}
	fusedUpdate0Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '0', 0}
	fusedDelete1Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '1', 0}
	fusedDelete0Bytes = [14]byte{msgCommandComplete, 0, 0, 0, 13, 'D', 'E', 'L', 'E', 'T', 'E', ' ', '0', 0}
	fusedInsert1Bytes = [16]byte{msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '1', 0}
)

type fusedBESFlusher struct {
	s           *session
	fn          func([]byte) error
	resultFmts  [pgMaxBindParamSpans]int16
	dmlParams   [pipeDMLMaxBatch][2]int64
	dmlAffected [pipeDMLMaxBatch]int64
	dmlErrs     [pipeDMLMaxBatch]error
	insRows     [pipeDMLMaxBatch]sqldriver.DirectInsertRow
	wireParams  [sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam
	// The session processes one binary turn at a time. Header reads,
	// arguments and replies use this scratch in sequence. Write consumes
	// the bytes synchronously before another frame can overwrite them.
	binHdr [max(binExecReq2Len, pipeDMLMaxBatch*binReplyHdrLen)]byte
	sent   bool
}

func (f *fusedBESFlusher) reset() {
	f.s = nil
	f.sent = false
}

func (f *fusedBESFlusher) flush(buf []byte) error {
	if len(buf) == 0 {
		return nil
	}
	if f.s.takeCancel() {
		return f.s.queryCanceledError()
	}
	f.sent = true
	f.s.w.out = f.s.w.out[:0]
	return f.s.w.writeRaw(buf)
}

func fusedTailMatches(tail []byte) bool {
	if len(tail) < fusedExecuteSyncLen {
		return false
	}
	return binary.BigEndian.Uint64(tail[:8]) == fusedTailLo &&
		binary.BigEndian.Uint64(tail[7:15]) == fusedTailHi
}

// fusedDescribe is the Describe of the unnamed portal that libpq sends between
// Bind and Execute.
var fusedDescribe = [7]byte{msgDescribe, 0, 0, 0, 6, targetPortal, 0}

// fusedSelectTail is the length of what follows a Bind when it executes the
// portal to its end, or 0, and whether it asks for the description of the rows.
func fusedSelectTail(tail []byte) (n int, describe bool) {
	if len(tail) >= len(fusedDescribe) &&
		tail[0] == msgDescribe &&
		binary.BigEndian.Uint32(tail[1:5]) == 6 &&
		tail[5] == targetPortal &&
		tail[6] == 0 {
		describe = true
		n = len(fusedDescribe)
	}
	if !fusedTailMatches(tail[n:]) {
		return 0, false
	}
	return n + fusedExecuteSyncLen, describe
}

func appendFusedCommandCompleteCount(dst []byte, prefix string, count int64) []byte {
	start := len(dst)
	dst = append(dst, msgCommandComplete, 0, 0, 0, 0)
	dst = append(dst, prefix...)
	dst = strconv.AppendInt(dst, count, 10)
	dst = append(dst, 0)
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func (s *session) replaceUnnamedPortal() {
	if old := s.portals.unnamed; old != nil {
		s.portals.delete("")
		s.portalBytes -= old.retainedBytes
		s.recyclePortal(old)
	}
}

func (s *session) fusedIdle(checkRate, checkNotify bool) bool {
	return s != nil && len(s.directPending) == 0 && !s.failed &&
		!s.implicitExtended && !s.extendedStandalone && !s.extendedSessionChange &&
		(!checkRate || s.rate == nil) && (!checkNotify || !s.notifyPending.Load()) &&
		s.sql != nil && s.sql.State() == sqldriver.SessionIdle
}

func (s *session) peekFusedTail() ([]byte, bool) {
	if s.r == nil || s.r.br == nil || s.r.buffered() < fusedExecuteSyncLen {
		return nil, false
	}
	pending := s.r.pendingBytes()
	peek, err := s.r.br.Peek(s.r.br.Buffered())
	if err != nil || len(peek) < pending {
		return nil, false
	}
	return peek[pending:], true
}

func (s *session) stmtStatsStart() (*stmtStatsRegistry, time.Time) {
	if s.server != nil && s.server.stmtStats != nil {
		return s.server.stmtStats, time.Now()
	}
	return nil, time.Time{}
}

func sliceBindFrame(data []byte) (body, rest []byte, ok bool) {
	if len(data) < 5+fusedExecuteSyncLen || data[0] != msgBind {
		return nil, nil, false
	}
	end := 1 + int(binary.BigEndian.Uint32(data[1:5]))
	if end < 5 || end > len(data) {
		return nil, nil, false
	}
	return data[5:end], data[end:], true
}

func appendFusedCommandCompletePair(dst []byte, prefix string, one, zero []byte, count int64) []byte {
	switch count {
	case 1:
		return append(dst, one...)
	case 0:
		return append(dst, zero...)
	default:
		return appendFusedCommandCompleteCount(dst, prefix, count)
	}
}

func appendFusedCommandCompleteSelect(dst []byte, rows int64) []byte {
	return appendFusedCommandCompletePair(dst, "SELECT ", fusedSelect1Bytes[:], fusedSelect0Bytes[:], rows)
}

func appendFusedCommandCompleteDML(dst []byte, kind sqlast.Kind, affected int64) []byte {
	switch kind {
	case sqlast.KindInsert:
		if affected == 1 {
			return append(dst, fusedInsert1Bytes[:]...)
		}
		if affected >= 0 && affected <= 9 {
			return append(dst, msgCommandComplete, 0, 0, 0, 15, 'I', 'N', 'S', 'E', 'R', 'T', ' ', '0', ' ', '0'+byte(affected), 0)
		}
		return appendFusedCommandCompleteCount(dst, "INSERT 0 ", affected)
	case sqlast.KindUpdate:
		return appendFusedCommandCompletePair(dst, "UPDATE ", fusedUpdate1Bytes[:], fusedUpdate0Bytes[:], affected)
	default:
		return appendFusedCommandCompletePair(dst, "DELETE ", fusedDelete1Bytes[:], fusedDelete0Bytes[:], affected)
	}
}

func validResultFormats(fmts []int16) bool {
	for _, f := range fmts {
		if f != formatText && f != formatBinary {
			return false
		}
	}
	return true
}

func inlineRejectFlush(_ []byte) error {
	return errInlineFlushNeeded
}

var errInlineFlushNeeded = errInlineFlush{}

type errInlineFlush struct{}

func (errInlineFlush) Error() string { return "pgwire: inline fused reply requires flush" }
