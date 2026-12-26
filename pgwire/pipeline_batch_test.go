package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
)

func encodeTestBind(dst []byte, portal, stmt string, pfmts []int16, params [][]byte, rfmts []int16) []byte {
	start := len(dst)
	dst = append(dst, msgBind, 0, 0, 0, 0)
	dst = append(dst, portal...)
	dst = append(dst, 0)
	dst = append(dst, stmt...)
	dst = append(dst, 0)
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(pfmts)))
	for _, f := range pfmts {
		dst = binary.BigEndian.AppendUint16(dst, uint16(f))
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			dst = binary.BigEndian.AppendUint32(dst, ^uint32(0)) // -1 NULL
			continue
		}
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(p)))
		dst = append(dst, p...)
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(rfmts)))
	for _, f := range rfmts {
		dst = binary.BigEndian.AppendUint16(dst, uint16(f))
	}
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func encodeTestExecute(dst []byte, portal string, maxRows int32) []byte {
	start := len(dst)
	dst = append(dst, msgExecute, 0, 0, 0, 0)
	dst = append(dst, portal...)
	dst = append(dst, 0)
	dst = binary.BigEndian.AppendUint32(dst, uint32(maxRows))
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func encodeTestDescribe(dst []byte, target byte, name string) []byte {
	start := len(dst)
	dst = append(dst, msgDescribe, 0, 0, 0, 0, target)
	dst = append(dst, name...)
	dst = append(dst, 0)
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func encodeTestClose(dst []byte, target byte, name string) []byte {
	start := len(dst)
	dst = append(dst, msgClose, 0, 0, 0, 0, target)
	dst = append(dst, name...)
	dst = append(dst, 0)
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func encodeTestSync(dst []byte) []byte {
	return append(dst, msgSync, 0, 0, 0, 4)
}

func parseBackendTags(t *testing.T, raw []byte) []byte {
	t.Helper()
	var tags []byte
	pos := 0
	for pos < len(raw) {
		if len(raw)-pos < 5 {
			t.Fatalf("truncated backend header at %d/%d", pos, len(raw))
		}
		tag := raw[pos]
		n := int(binary.BigEndian.Uint32(raw[pos+1 : pos+5]))
		if n < 4 || len(raw)-pos < 1+n {
			t.Fatalf("invalid backend frame tag=%q len=%d at %d/%d", tag, n, pos, len(raw))
		}
		tags = append(tags, tag)
		pos += 1 + n
	}
	return tags
}

type mockPipelineExecutor struct {
	begins     int
	ends       int
	binds      int
	execs      int
	describes  int
	closes     int
	syncs      int
	lastMaxRow int32
	failOnStmt []byte
	rowVals    [1][]byte
	txStatus   byte
	binCol     []BlitColumn
	useBinary  bool
	bindErr    PipelineError
	sawNull    bool
	sawEmpty   bool
	sawBinary  bool
	sawText    bool
}

func (m *mockPipelineExecutor) Begin() (byte, error) {
	m.begins++
	if m.txStatus == 0 {
		return statusIdle, nil
	}
	return m.txStatus, nil
}

func (m *mockPipelineExecutor) End() {
	m.ends++
}

func (m *mockPipelineExecutor) Bind(b *PipelineBind) *PipelineError {
	m.binds++
	if len(m.failOnStmt) > 0 && bytes.Equal(b.Statement, m.failOnStmt) {
		m.bindErr = PipelineError{Severity: "ERROR", Code: "42601", Message: "syntax error", Detail: "bad stmt"}
		return &m.bindErr
	}
	for i, p := range b.Params {
		if p == nil {
			m.sawNull = true
		} else if len(p) == 0 {
			m.sawEmpty = true
		}
		if i < len(b.ParamFormats) {
			if b.ParamFormats[i] == formatBinary {
				m.sawBinary = true
			} else {
				m.sawText = true
			}
		}
		if len(p) > 0 {
			m.rowVals[0] = p
		} else if p == nil {
			m.rowVals[0] = nil
		} else {
			m.rowVals[0] = emptyPipelineParam[:]
		}
	}
	return nil
}

func (m *mockPipelineExecutor) Execute(_ []byte, maxRows int32, dst []byte) ([]byte, string, *PipelineError) {
	m.execs++
	m.lastMaxRow = maxRows
	if m.useBinary {
		out, err := AppendPipelineBinaryDataRows(dst, m.binCol, 1)
		if err != nil {
			return dst, "", &PipelineError{Code: "XX000", Message: err.Error()}
		}
		return out, "SELECT 1", nil
	}
	dst = AppendPipelineTextDataRow(dst, m.rowVals[:])
	return dst, "SELECT 1", nil
}

func (m *mockPipelineExecutor) Describe(target byte, _ []byte, dst []byte) ([]byte, *PipelineError) {
	m.describes++
	if target == targetPortal {
		return append(dst, msgNoData, 0, 0, 0, 4), nil
	}
	return append(dst, msgNoData, 0, 0, 0, 4), nil
}

func (m *mockPipelineExecutor) Close(_ byte, _ []byte) *PipelineError {
	m.closes++
	return nil
}

func (m *mockPipelineExecutor) Sync(hadError bool) byte {
	m.syncs++
	if hadError && m.txStatus == statusInTx {
		return statusFailedT
	}
	if m.txStatus == 0 {
		return statusIdle
	}
	return m.txStatus
}

type countingWriter struct {
	w      io.Writer
	writes atomic.Int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.w.Write(p)
}

func TestExecutePipelinedBatchSizesAndSingleLock(t *testing.T) {
	for _, n := range []int{0, 1, 8, 64, 1024} {
		var in []byte
		val := []byte("42")
		for range n {
			in = encodeTestBind(in, "", "s1", []int16{formatText}, [][]byte{val}, []int16{formatText})
			in = encodeTestExecute(in, "", 0)
		}
		if n > 0 {
			in = encodeTestSync(in)
		}
		var sc PipelineBatchScratch
		var exec mockPipelineExecutor
		dst := make([]byte, 0, 64*n+64)
		out, res, err := ExecutePipelinedBatchInto(dst, in, &exec, &sc, PipelineBatchLimits{})
		if err != nil {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if res.Consumed != len(in) || res.NeedMore {
			t.Fatalf("n=%d consumed=%d/%d needMore=%v", n, res.Consumed, len(in), res.NeedMore)
		}
		if n == 0 {
			if exec.begins != 0 || len(out) != 0 {
				t.Fatalf("empty batch should not call Begin or emit bytes: begins=%d len=%d", exec.begins, len(out))
			}
			continue
		}
		if exec.begins != 1 || exec.ends != 1 {
			t.Fatalf("n=%d expected single Begin/End, got %d/%d", n, exec.begins, exec.ends)
		}
		if exec.binds != n || exec.execs != n || exec.syncs != 1 {
			t.Fatalf("n=%d binds=%d execs=%d syncs=%d", n, exec.binds, exec.execs, exec.syncs)
		}
		tags := parseBackendTags(t, out)
		wantLen := 3*n + 1
		if len(tags) != wantLen {
			t.Fatalf("n=%d tag count=%d want %d", n, len(tags), wantLen)
		}
		if tags[len(tags)-1] != msgReadyForQuery {
			t.Fatalf("n=%d last tag=%q want ReadyForQuery", n, tags[len(tags)-1])
		}
	}
}

func TestExecutePipelinedBatchParamsNullEmptyBinaryDescribeClose(t *testing.T) {
	var in []byte
	binInt := []byte{0, 0, 0, 0, 0, 0, 0, 7}
	in = encodeTestBind(in, "p1", "s1", []int16{formatText, formatText, formatBinary}, [][]byte{nil, {}, binInt}, []int16{formatBinary})
	in = encodeTestDescribe(in, targetPortal, "p1")
	in = encodeTestExecute(in, "p1", 10)
	in = encodeTestClose(in, targetPortal, "p1")
	in = encodeTestSync(in)

	var sc PipelineBatchScratch
	exec := mockPipelineExecutor{
		useBinary: true,
		binCol:    []BlitColumn{{Kind: BlitInt64, Int64: []int64{7}}},
	}
	out, res, err := ExecutePipelinedBatchInto(nil, in, &exec, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	if !exec.sawNull || !exec.sawEmpty || !exec.sawBinary || !exec.sawText {
		t.Fatalf("param flags null=%v empty=%v bin=%v text=%v", exec.sawNull, exec.sawEmpty, exec.sawBinary, exec.sawText)
	}
	if exec.lastMaxRow != 10 || exec.describes != 1 || exec.closes != 1 || res.Syncs != 1 {
		t.Fatalf("maxRow=%d desc=%d close=%d syncs=%d", exec.lastMaxRow, exec.describes, exec.closes, res.Syncs)
	}
	tags := parseBackendTags(t, out)
	want := []byte{msgBindComplete, msgNoData, msgDataRow, msgCommandComplete, msgCloseComplete, msgReadyForQuery}
	if !bytes.Equal(tags, want) {
		t.Fatalf("tags=%q want=%q", tags, want)
	}
}

func TestExecutePipelinedBatchErrorRecoveryAcrossTCPChunks(t *testing.T) {
	var full []byte
	full = encodeTestBind(full, "", "bad", nil, nil, nil)
	full = encodeTestExecute(full, "", 0)
	full = encodeTestBind(full, "", "good", nil, [][]byte{[]byte("ok")}, nil)
	full = encodeTestExecute(full, "", 0)
	full = encodeTestSync(full)
	full = encodeTestBind(full, "", "good", nil, [][]byte{[]byte("after")}, nil)
	full = encodeTestExecute(full, "", 0)
	full = encodeTestSync(full)

	// Feed 1 byte at a time until complete, confirming exact protocol recovery.
	var sc PipelineBatchScratch
	exec := mockPipelineExecutor{failOnStmt: []byte("bad"), txStatus: statusInTx}
	var allOut []byte
	var pending []byte
	for _, b := range full {
		pending = append(pending, b)
		var res PipelineBatchResult
		var err error
		allOut, res, err = ExecutePipelinedBatchInto(allOut, pending, &exec, &sc, PipelineBatchLimits{})
		if err != nil {
			t.Fatalf("chunk err=%v", err)
		}
		if res.Consumed > 0 {
			copy(pending, pending[res.Consumed:])
			pending = pending[:len(pending)-res.Consumed]
		}
	}
	if len(pending) != 0 {
		t.Fatalf("leftover pending=%d bytes", len(pending))
	}
	if exec.binds != 2 || exec.execs != 1 || exec.syncs != 2 {
		t.Fatalf("binds=%d execs=%d syncs=%d (want 2, 1, 2)", exec.binds, exec.execs, exec.syncs)
	}
	tags := parseBackendTags(t, allOut)
	want := []byte{msgErrorResponse, msgReadyForQuery, msgBindComplete, msgDataRow, msgCommandComplete, msgReadyForQuery}
	if !bytes.Equal(tags, want) {
		t.Fatalf("tags=%q want=%q", tags, want)
	}
}

func TestExecutePipelinedBatchBoundsAndMalformed(t *testing.T) {
	var sc PipelineBatchScratch
	var exec mockPipelineExecutor

	cases := []struct {
		name   string
		in     []byte
		limits PipelineBatchLimits
		want   error
	}{
		{"unknown_tag", []byte{'?', 0, 0, 0, 4}, PipelineBatchLimits{}, ErrPipelineProtocol},
		{"short_length", []byte{msgSync, 0, 0, 0, 3}, PipelineBatchLimits{}, ErrPipelineProtocol},
		{"oversized_frame", []byte{msgSync, 0, 0, 0, 32}, PipelineBatchLimits{MaxMessageBytes: 16}, ErrPipelineProtocol},
		{"negative_maxrows", []byte{msgExecute, 0, 0, 0, 9, 0, 0xff, 0xff, 0xff, 0xff}, PipelineBatchLimits{}, ErrPipelineProtocol},
		{"bad_target", []byte{msgDescribe, 0, 0, 0, 6, 'X', 0}, PipelineBatchLimits{}, ErrPipelineProtocol},
		{"sync_with_body", []byte{msgSync, 0, 0, 0, 5, 0}, PipelineBatchLimits{}, ErrPipelineProtocol},
		{"too_many_msgs", append(encodeTestSync(nil), encodeTestSync(nil)...), PipelineBatchLimits{MaxMessages: 1}, ErrPipelineTooManyMessages},
		{"output_limit", encodeTestSync(nil), PipelineBatchLimits{MaxOutputBytes: 4}, ErrPipelineOutputLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sc.Reset()
			_, _, err := ExecutePipelinedBatchInto(nil, tc.in, &exec, &sc, tc.limits)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want %v", err, tc.want)
			}
		})
	}
}

func TestExecutePipelinedBatchLoopbackSingleWriteSyscall(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	acceptCh := make(chan net.Conn, 1)
	go func() {
		conn, aerr := ln.Accept()
		if aerr == nil {
			acceptCh <- conn
		}
	}()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c1.Close()
	c2 := <-acceptCh
	defer c2.Close()

	const n = 64
	var in []byte
	for range n {
		in = encodeTestBind(in, "", "s1", []int16{formatText}, [][]byte{[]byte("99")}, nil)
		in = encodeTestExecute(in, "", 0)
	}
	in = encodeTestSync(in)

	var sc PipelineBatchScratch
	var exec mockPipelineExecutor
	out, res, err := ExecutePipelinedBatchInto(make([]byte, 0, 4096), in, &exec, &sc, PipelineBatchLimits{})
	if err != nil || res.OpsExecuted != 2*n || exec.begins != 1 {
		t.Fatalf("err=%v ops=%d begins=%d", err, res.OpsExecuted, exec.begins)
	}

	cw := &countingWriter{w: c1}
	done := make(chan []byte, 1)
	go func() {
		buf := make([]byte, len(out))
		_, _ = io.ReadFull(c2, buf)
		done <- buf
	}()
	if err := WritePipelineBatch(cw, out); err != nil {
		t.Fatalf("WritePipelineBatch: %v", err)
	}
	got := <-done
	if cw.writes.Load() != 1 {
		t.Fatalf("expected 1 write syscall, got %d", cw.writes.Load())
	}
	if !bytes.Equal(got, out) {
		t.Fatal("loopback payload mismatch")
	}
}

func TestExecutePipelinedBatchZeroAllocsWarm(t *testing.T) {
	const n = 64
	var in []byte
	for range n {
		in = encodeTestBind(in, "", "s1", []int16{formatText}, [][]byte{[]byte("12345")}, []int16{formatText})
		in = encodeTestExecute(in, "", 0)
	}
	in = encodeTestSync(in)

	var sc PipelineBatchScratch
	var exec mockPipelineExecutor
	dst := make([]byte, 0, 8192)
	var err error
	dst, _, err = ExecutePipelinedBatchInto(dst[:0], in, &exec, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		var e error
		dst, _, e = ExecutePipelinedBatchInto(dst[:0], in, &exec, &sc, PipelineBatchLimits{})
		if e != nil {
			t.Fatal(e)
		}
	})
	if allocs != 0 {
		t.Fatalf("ExecutePipelinedBatchInto warm allocs=%.2f, want 0", allocs)
	}
}

type mockWriteBatchExecutor struct {
	mockPipelineExecutor
	wbBegins  int
	wbLastN   int
	wbCommits int
	wbAborts  int
	failAtOp  int // 1-indexed Execute call to fail; 0 disables
	commitErr error
	execCalls int
}

func (m *mockWriteBatchExecutor) BeginWriteBatch(n int) error {
	m.wbBegins++
	m.wbLastN = n
	return nil
}

func (m *mockWriteBatchExecutor) CommitWriteBatch() error {
	if m.commitErr != nil {
		return m.commitErr
	}
	m.wbCommits++
	return nil
}

func (m *mockWriteBatchExecutor) AbortWriteBatch() {
	m.wbAborts++
}

func (m *mockWriteBatchExecutor) Execute(portal []byte, maxRows int32, dst []byte) ([]byte, string, *PipelineError) {
	m.execCalls++
	if m.failAtOp > 0 && m.execCalls == m.failAtOp {
		return dst, "", &PipelineError{Code: "23505", Message: "duplicate key value violates unique constraint"}
	}
	return dst, "INSERT 0 1", nil
}

func TestPipelineWriteBatchCoalesceAndMidBatchAbort(t *testing.T) {
	const n = 16
	var in []byte
	for range n {
		in = encodeTestBind(in, "", "ins", []int16{formatText}, [][]byte{[]byte("1")}, nil)
		in = encodeTestExecute(in, "", 0)
	}
	in = encodeTestSync(in)

	// Happy path: N=16 writes coalesce into ONE BeginWriteBatch + ONE CommitWriteBatch + 1 TCP write.
	var sc PipelineBatchScratch
	exec := &mockWriteBatchExecutor{}
	dst := make([]byte, 0, 2048)
	out, res, err := ExecutePipelinedBatchInto(dst[:0], in, exec, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatalf("happy batch err: %v", err)
	}
	if exec.wbBegins != 1 || exec.wbLastN != n || exec.wbCommits != 1 || exec.wbAborts != 0 {
		t.Fatalf("write batch stats = (begins=%d n=%d commits=%d aborts=%d), want (1 %d 1 0)",
			exec.wbBegins, exec.wbLastN, exec.wbCommits, exec.wbAborts, n)
	}
	if res.WriteBatchesCommitted != 1 || res.WriteBatchesAborted != 0 || res.Errors != 0 || res.Syncs != 1 || res.OpsExecuted != 2*n {
		t.Fatalf("unexpected result: %+v", res)
	}
	// Verify exact wire framing: N x (BindComplete + CommandComplete("INSERT 0 1")) + ReadyForQuery('I').
	var want []byte
	for range n {
		want = append(want, pipelineBindComplete[:]...)
		want = appendPipelineCommandComplete(want, "INSERT 0 1")
	}
	want = appendReadyForQuery(want, statusIdle)
	if !bytes.Equal(out, want) {
		t.Fatalf("wire output mismatch:\n got=%x\nwant=%x", out, want)
	}
	var sink bytes.Buffer
	cw := &countingWriter{w: &sink}
	if err := WritePipelineBatch(cw, out); err != nil {
		t.Fatalf("WritePipelineBatch: %v", err)
	}
	if cw.writes.Load() != 1 {
		t.Fatalf("expected 1 write call, got %d", cw.writes.Load())
	}

	// Warm allocs must be exactly 0.00.
	allocs := testing.AllocsPerRun(100, func() {
		var e error
		dst, _, e = ExecutePipelinedBatchInto(dst[:0], in, exec, &sc, PipelineBatchLimits{})
		if e != nil {
			t.Fatal(e)
		}
	})
	if allocs != 0 {
		t.Fatalf("write batch warm allocs = %.2f, want 0", allocs)
	}

	// Mid-batch error (duplicate PK at op 5): AbortWriteBatch, 0 CommitWriteBatch, skip until Sync.
	sc.Reset()
	execErr := &mockWriteBatchExecutor{failAtOp: 5}
	outErr, resErr, err := ExecutePipelinedBatchInto(dst[:0], in, execErr, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatalf("mid-batch err unexpected return err: %v", err)
	}
	if execErr.wbBegins != 1 || execErr.wbCommits != 0 || execErr.wbAborts != 1 {
		t.Fatalf("mid-batch stats = (begins=%d commits=%d aborts=%d), want (1 0 1)",
			execErr.wbBegins, execErr.wbCommits, execErr.wbAborts)
	}
	if resErr.WriteBatchesCommitted != 0 || resErr.WriteBatchesAborted != 1 || resErr.Errors != 1 || resErr.Syncs != 1 || resErr.InErrorRecovery {
		t.Fatalf("mid-batch result = %+v", resErr)
	}
	if !bytes.Contains(outErr, []byte("23505")) || outErr[len(outErr)-1] != statusIdle {
		t.Fatalf("expected SQLSTATE 23505 and trailing ReadyForQuery('I'), got %q", outErr)
	}

	// Commit failure: ErrorResponse + AbortWriteBatch + ReadyForQuery.
	sc.Reset()
	execCE := &mockWriteBatchExecutor{commitErr: errors.New("sync failed")}
	outCE, resCE, err := ExecutePipelinedBatchInto(dst[:0], in, execCE, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatalf("commit err unexpected return err: %v", err)
	}
	if execCE.wbBegins != 1 || execCE.wbCommits != 0 || execCE.wbAborts != 1 || resCE.Errors != 1 || resCE.WriteBatchesAborted != 1 {
		t.Fatalf("commit fail stats/result: exec=(%d,%d,%d) res=%+v", execCE.wbBegins, execCE.wbCommits, execCE.wbAborts, resCE)
	}
	if !bytes.Contains(outCE, []byte("58030")) || outCE[len(outCE)-1] != statusIdle {
		t.Fatalf("expected SQLSTATE 58030 and trailing ReadyForQuery('I'), got %q", outCE)
	}

	// Single-op batch (N=1) must bypass BeginWriteBatch.
	sc.Reset()
	var single []byte
	single = encodeTestBind(single, "", "ins", []int16{formatText}, [][]byte{[]byte("1")}, nil)
	single = encodeTestExecute(single, "", 0)
	single = encodeTestSync(single)
	execOne := &mockWriteBatchExecutor{}
	_, _, err = ExecutePipelinedBatchInto(dst[:0], single, execOne, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatalf("single op err: %v", err)
	}
	if execOne.wbBegins != 0 || execOne.wbCommits != 0 {
		t.Fatalf("single op should bypass write batch, got begins=%d commits=%d", execOne.wbBegins, execOne.wbCommits)
	}

	// Non-matching Bind/Execute portal names must decline coalescing cleanly.
	sc.Reset()
	var mismatch []byte
	mismatch = encodeTestBind(mismatch, "p1", "ins", nil, nil, nil)
	mismatch = encodeTestExecute(mismatch, "p2", 0)
	mismatch = encodeTestBind(mismatch, "p1", "ins", nil, nil, nil)
	mismatch = encodeTestExecute(mismatch, "p2", 0)
	mismatch = encodeTestSync(mismatch)
	execMis := &mockWriteBatchExecutor{}
	_, _, err = ExecutePipelinedBatchInto(dst[:0], mismatch, execMis, &sc, PipelineBatchLimits{})
	if err != nil {
		t.Fatalf("mismatch err: %v", err)
	}
	if execMis.wbBegins != 0 {
		t.Fatalf("portal mismatch should decline write batch, got begins=%d", execMis.wbBegins)
	}

	// Output-limit exit mid-batch must abort active write batch and report it.
	sc.Reset()
	execLim := &mockWriteBatchExecutor{}
	_, resLim, err := ExecutePipelinedBatchInto(dst[:0], in, execLim, &sc, PipelineBatchLimits{MaxOutputBytes: 4})
	if !errors.Is(err, ErrPipelineOutputLimit) {
		t.Fatalf("limit err = %v, want ErrPipelineOutputLimit", err)
	}
	if execLim.wbBegins != 1 || execLim.wbCommits != 0 || execLim.wbAborts != 1 || resLim.WriteBatchesAborted != 1 {
		t.Fatalf("limit abort stats/result: exec=(%d,%d,%d) res=%+v", execLim.wbBegins, execLim.wbCommits, execLim.wbAborts, resLim)
	}
}

func BenchmarkPipelineBatchExecute(b *testing.B) {
	for _, n := range []int{1, 8, 64, 256} {
		var in []byte
		for range n {
			in = encodeTestBind(in, "", "s1", []int16{formatText}, [][]byte{[]byte("12345")}, []int16{formatText})
			in = encodeTestExecute(in, "", 0)
		}
		in = encodeTestSync(in)

		var sc PipelineBatchScratch
		var exec mockPipelineExecutor
		dst := make([]byte, 0, 64*n+64)
		var outLen int
		// Warm up.
		dst, _, err := ExecutePipelinedBatchInto(dst[:0], in, &exec, &sc, PipelineBatchLimits{})
		if err != nil {
			b.Fatal(err)
		}
		outLen = len(dst)

		b.Run("batch_N="+itoaBench(n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var e error
				dst, _, e = ExecutePipelinedBatchInto(dst[:0], in, &exec, &sc, PipelineBatchLimits{})
				if e != nil {
					b.Fatal(e)
				}
			}
			elapsedNS := float64(b.Elapsed().Nanoseconds())
			qps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(elapsedNS/float64(b.N*n), "ns/query")
			b.ReportMetric(qps, "queries/s")
			b.ReportMetric(float64(outLen)/float64(n), "B/query")
		})
	}

	// Per-query legacy decodeFrontend + writer framing baseline (1 Sync per query).
	var single []byte
	single = encodeTestBind(single, "", "s1", []int16{formatText}, [][]byte{[]byte("12345")}, []int16{formatText})
	single = encodeTestExecute(single, "", 0)
	single = encodeTestSync(single)
	var fm frontendMessage
	var sink bytes.Buffer
	w := newWriter(&sink, 4096)
	var oneRow [1][]byte
	oneRow[0] = []byte("12345")
	b.Run("per_query_decodeFrontend_writer", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			sink.Reset()
			pos := 0
			for pos < len(single) {
				tag := single[pos]
				mlen := int(binary.BigEndian.Uint32(single[pos+1 : pos+5]))
				body := single[pos+5 : pos+1+mlen]
				pos += 1 + mlen
				if err := decodeFrontend(&fm, tag, body); err != nil {
					b.Fatal(err)
				}
				switch tag {
				case msgBind:
					w.bindComplete()
				case msgExecute:
					w.begin(msgDataRow)
					w.int16(1)
					w.int32(int32(len(oneRow[0])))
					w.raw(oneRow[0])
					w.end()
					w.commandComplete("SELECT 1")
				case msgSync:
					w.readyForQuery(statusIdle)
				}
			}
			if err := w.flush(); err != nil {
				b.Fatal(err)
			}
		}
		elapsedNS := float64(b.Elapsed().Nanoseconds())
		b.ReportMetric(elapsedNS/float64(b.N), "ns/query")
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "queries/s")
		b.ReportMetric(float64(sink.Len()), "B/query")
	})
}

func itoaBench(n int) string {
	switch n {
	case 1:
		return "1"
	case 8:
		return "8"
	case 64:
		return "64"
	case 256:
		return "256"
	default:
		return "n"
	}
}
