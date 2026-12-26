package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestReaderResetClearsPendingFrame(t *testing.T) {
	payload := bytes.Repeat([]byte("row-00001\tval\n"), 20)
	wire := encodeBenchCopyInWire(payload)

	var br bytes.Reader
	br.Reset(wire)
	r := newReader(&br, 64<<10)

	tag, body, err := r.next(maxMessageBody)
	if err != nil || tag != msgCopyData || !bytes.Equal(body, payload) {
		t.Fatalf("iter1 CopyData: tag=%q err=%v", tag, err)
	}
	tag, _, err = r.next(maxMessageBody)
	if err != nil || tag != msgCopyDone {
		t.Fatalf("iter1 CopyDone: tag=%q err=%v", tag, err)
	}
	if r.pending == 0 {
		t.Fatal("expected non-zero pending after zero-copy CopyDone read")
	}

	br.Reset(wire)
	r.reset(&br)
	if r.pending != 0 {
		t.Fatalf("expected pending=0 after reset, got %d", r.pending)
	}
	tag, body, err = r.next(maxMessageBody)
	if err != nil || tag != msgCopyData || !bytes.Equal(body, payload) {
		t.Fatalf("iter2 CopyData after reset: tag=%q err=%v", tag, err)
	}
}

func TestReactorRingReleasesOversizedBufferWhenEmpty(t *testing.T) {
	big := bytes.Repeat([]byte{'x'}, maxRetainedReactorRingCap+1024)
	small := bytes.Repeat([]byte{'y'}, 512)

	t.Run("Read", func(t *testing.T) {
		var r reactorRing
		r.Write(big)
		if r.Cap() <= maxRetainedReactorRingCap {
			t.Fatalf("expected grown cap > %d, got %d", maxRetainedReactorRingCap, r.Cap())
		}
		dst := make([]byte, len(big))
		if n := r.Read(dst); n != len(big) {
			t.Fatalf("Read n=%d want %d", n, len(big))
		}
		if r.Cap() != 0 {
			t.Fatalf("expected oversized ring buffer released after Read, cap=%d", r.Cap())
		}
		r.Write(small)
		r.Read(dst[:len(small)])
		if r.Cap() == 0 || r.Cap() > maxRetainedReactorRingCap {
			t.Fatalf("expected normal ring buffer retained, cap=%d", r.Cap())
		}
	})

	t.Run("Discard", func(t *testing.T) {
		var r reactorRing
		r.Write(big)
		r.Discard(len(big))
		if r.Cap() != 0 {
			t.Fatalf("expected oversized ring buffer released after Discard, cap=%d", r.Cap())
		}
	})

	t.Run("DrainInto", func(t *testing.T) {
		var r reactorRing
		r.Write(big)
		out := r.DrainInto(nil)
		if len(out) != len(big) || r.Cap() != 0 {
			t.Fatalf("DrainInto len=%d cap=%d, want len=%d cap=0", len(out), r.Cap(), len(big))
		}
	})
}

type beginErrWriteBatchExecutor struct {
	mockWriteBatchExecutor
	beginErr error
}

func (m *beginErrWriteBatchExecutor) BeginWriteBatch(int) error {
	return m.beginErr
}

func TestPipelineWriteBatchPreservesUnknownOutcomeSQLSTATE(t *testing.T) {
	var in []byte
	for range 2 {
		in = encodeTestBind(in, "", "ins", []int16{formatText}, [][]byte{[]byte("1")}, nil)
		in = encodeTestExecute(in, "", 0)
	}
	in = encodeTestSync(in)

	unknownJoined := errors.Join(query.ErrCanceled, durable.ErrCommitOutcomeUnknown)
	var sc PipelineBatchScratch

	t.Run("commit_unknown_dominates_cancel", func(t *testing.T) {
		sc.Reset()
		exec := &mockWriteBatchExecutor{commitErr: unknownJoined}
		out, res, err := ExecutePipelinedBatchInto(nil, in, exec, &sc, PipelineBatchLimits{})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if res.Errors != 1 || !bytes.Contains(out, []byte(sqlstateStatementCompletionUnknown)) {
			t.Fatalf("expected SQLSTATE %s, got res=%+v out=%q", sqlstateStatementCompletionUnknown, res, out)
		}
	})

	t.Run("begin_unknown_preserves_40003", func(t *testing.T) {
		sc.Reset()
		exec := &beginErrWriteBatchExecutor{beginErr: durable.ErrCommitOutcomeUnknown}
		out, res, err := ExecutePipelinedBatchInto(nil, in, exec, &sc, PipelineBatchLimits{})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if res.Errors != 1 || !bytes.Contains(out, []byte(sqlstateStatementCompletionUnknown)) {
			t.Fatalf("expected SQLSTATE %s, got res=%+v out=%q", sqlstateStatementCompletionUnknown, res, out)
		}
	})

	t.Run("commit_pgerror_preserves_sqlstate", func(t *testing.T) {
		sc.Reset()
		exec := &mockWriteBatchExecutor{commitErr: newError(sqlstateSerializationFailure, "conflict")}
		out, res, err := ExecutePipelinedBatchInto(nil, in, exec, &sc, PipelineBatchLimits{})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if res.Errors != 1 || !bytes.Contains(out, []byte(sqlstateSerializationFailure)) {
			t.Fatalf("expected SQLSTATE %s, got res=%+v out=%q", sqlstateSerializationFailure, res, out)
		}
	})

	t.Run("commit_untyped_defaults_58030", func(t *testing.T) {
		sc.Reset()
		exec := &mockWriteBatchExecutor{commitErr: errors.New("disk I/O failed")}
		out, res, err := ExecutePipelinedBatchInto(nil, in, exec, &sc, PipelineBatchLimits{})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if res.Errors != 1 || !bytes.Contains(out, []byte("58030")) {
			t.Fatalf("expected SQLSTATE 58030, got res=%+v out=%q", res, out)
		}
	})
}

func TestPipelineBatchMaxMessageBytesMatchesBodyBound(t *testing.T) {
	// Close frame body is target (1 byte) + name (N bytes) + NUL (1 byte).
	// Total body size = 1 + 10 + 1 = 12 bytes, msgLen = 16 bytes.
	var frame []byte
	frame = encodeTestClose(frame, targetPortal, "0123456789")
	frame = encodeTestSync(frame)

	var sc PipelineBatchScratch
	var exec mockPipelineExecutor
	if _, _, err := ExecutePipelinedBatchInto(nil, frame, &exec, &sc, PipelineBatchLimits{MaxMessageBytes: 12}); err != nil {
		t.Fatalf("exact body bound 12 rejected: %v", err)
	}
	sc.Reset()
	if _, _, err := ExecutePipelinedBatchInto(nil, frame, &exec, &sc, PipelineBatchLimits{MaxMessageBytes: 11}); !errors.Is(err, ErrPipelineProtocol) {
		t.Fatalf("over body bound 11 got err=%v, want ErrPipelineProtocol", err)
	}
}

func TestSOTAWirePipelineRejectsMalformedTerminateWithoutHanging(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- HandlePipelinedOrVBP(c2, SOTAWireModePGv3, SOTAWireConfig{
			PipelineExec: &mockPipelineExecutor{},
			ReadTimeout:  500 * time.Millisecond,
		})
	}()

	// Malformed Terminate: length=5 with one trailing byte.
	malformed := []byte{msgTerminate, 0, 0, 0, 5, 0}
	if _, err := c1.Write(malformed); err != nil {
		t.Fatalf("write malformed terminate: %v", err)
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrPipelineProtocol) {
			t.Fatalf("got err=%v, want ErrPipelineProtocol", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("malformed Terminate hung waiting for Sync")
	}
}

func TestFlushFusedReadBurstEndsCancelableOnPipelineWait(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 16)
	s, conn := newFusedTestSession(t, srv, true)

	// Queue a complete Sync message in the reader buffer so pipelineWait is true.
	var nextMsg [5]byte
	nextMsg[0] = msgSync
	binary.BigEndian.PutUint32(nextMsg[1:5], 4)
	conn.in.Reset(nextMsg[:])
	if _, err := s.r.br.Peek(5); err != nil {
		t.Fatal(err)
	}

	s.statementTimeout = 5 * time.Second
	s.beginCancelable()
	s.w.out = append(s.w.out, fusedReadyIdle[:]...)

	handled, err := s.flushFusedReadBurst(0, false)
	if !handled || err != nil {
		t.Fatalf("flushFusedReadBurst = (%v, %v), want (true, nil)", handled, err)
	}
	s.cancelMu.Lock()
	active := s.cancelActive
	state := s.activityState
	s.cancelMu.Unlock()
	if active || state != "idle" {
		t.Fatalf("after pipelineWait: cancelActive=%v activityState=%q, want (false, \"idle\")", active, state)
	}

	// Also verify notifyPending path ends cancelable.
	s.notifyPending.Store(true)
	s.beginCancelable()
	s.w.out = append(s.w.out, fusedReadyIdle[:]...)
	handled, err = s.flushFusedReadBurst(0, false)
	if !handled || err != nil {
		t.Fatalf("flushFusedReadBurst notify = (%v, %v), want (true, nil)", handled, err)
	}
	s.cancelMu.Lock()
	active = s.cancelActive
	state = s.activityState
	s.cancelMu.Unlock()
	if active || state != "idle" {
		t.Fatalf("after notifyPending: cancelActive=%v activityState=%q, want (false, \"idle\")", active, state)
	}
}
