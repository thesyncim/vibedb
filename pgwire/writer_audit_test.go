package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

type partialWriteSink struct {
	buf       bytes.Buffer
	maxChunk  int
	failAfter int // -1 = never fail
	written   int
	failErr   error
}

func (s *partialWriteSink) Write(p []byte) (int, error) {
	if s.failAfter >= 0 && s.written >= s.failAfter {
		return 0, s.failErr
	}
	n := len(p)
	if s.maxChunk > 0 && n > s.maxChunk {
		n = s.maxChunk
	}
	if s.failAfter >= 0 && s.written+n > s.failAfter {
		n = s.failAfter - s.written
		s.buf.Write(p[:n])
		s.written += n
		return n, s.failErr
	}
	s.buf.Write(p[:n])
	s.written += n
	return n, nil
}

func TestWriterPartialWritesAndOversizedRelease(t *testing.T) {
	sink := &partialWriteSink{maxChunk: 13, failAfter: -1}
	w := newWriter(sink, writeFlushThreshold)

	// Emit a message larger than retainedBuffer (> 256 KiB).
	bigLen := retainedBuffer + 4096
	bigPayload := bytes.Repeat([]byte("A"), bigLen)
	w.begin(msgDataRow)
	w.int16(1)
	w.int32(int32(len(bigPayload)))
	w.raw(bigPayload)
	w.end()
	if err := w.flush(); err != nil {
		t.Fatalf("flush oversized: %v", err)
	}
	if w.out != nil {
		t.Fatalf("expected oversized w.out to be released (nil), got cap=%d", cap(w.out))
	}

	// Follow up with a tiny message and writeRaw to ensure clean recovery.
	w.readyForQuery(statusIdle)
	rawMsg := []byte{msgCommandComplete, 0, 0, 0, 9, 'O', 'K', ' ', '1', 0}
	if err := w.writeRaw(rawMsg); err != nil {
		t.Fatalf("writeRaw: %v", err)
	}
	if err := w.flush(); err != nil {
		t.Fatalf("final flush: %v", err)
	}

	got := sink.buf.Bytes()
	wantRowLen := 1 + 4 + 2 + 4 + bigLen
	if len(got) != wantRowLen+6+len(rawMsg) {
		t.Fatalf("total bytes = %d, want %d", len(got), wantRowLen+6+len(rawMsg))
	}
	if got[0] != msgDataRow || int(binary.BigEndian.Uint32(got[1:5])) != wantRowLen-1 {
		t.Fatalf("corrupt DataRow header")
	}
	if !bytes.Equal(got[11:11+bigLen], bigPayload) {
		t.Fatalf("corrupt DataRow payload")
	}
	tail := got[wantRowLen:]
	if !bytes.Equal(tail[:6], frameReadyIdle[:]) {
		t.Fatalf("expected ReadyForQuery(I) before writeRaw, got %v", tail[:6])
	}
	if !bytes.Equal(tail[6:], rawMsg) {
		t.Fatalf("expected rawMsg after ReadyForQuery, got %v", tail[6:])
	}
}

func TestWriterErrorLatchingAndShortWrite(t *testing.T) {
	boom := errors.New("broken pipe")
	sink := &partialWriteSink{maxChunk: 5, failAfter: 7, failErr: boom}
	w := newWriter(sink, writeFlushThreshold)

	if err := w.writeRaw(bytes.Repeat([]byte{0x42}, 32)); !errors.Is(err, boom) {
		t.Fatalf("writeRaw err = %v, want %v", err, boom)
	}
	// All subsequent operations must be no-ops and flush must preserve boom.
	w.begin(msgDataRow)
	w.int16(1)
	w.int32(4)
	w.rawString("test")
	w.end()
	w.readyForQuery(statusFailedT)
	if err := w.flush(); !errors.Is(err, boom) {
		t.Fatalf("latched flush err = %v, want %v", err, boom)
	}
	if len(sink.buf.Bytes()) != 7 {
		t.Fatalf("expected exactly 7 bytes written before failure, got %d", len(sink.buf.Bytes()))
	}
}
