package vibedb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestRemoteInvalidFrames(t *testing.T) {
	for _, test := range []struct {
		name  string
		frame packet
		want  error
	}{
		{"version", packet{'V', 'D', 2, helloOp, 0, 0, 0, 0}, ErrRemoteProtocol},
		{"size", packet{'V', 'D', 1, helloOp, 1, 0, 0, 1}, ErrRemoteLimit},
		{"handshake", packet(nil).start(execOp), ErrRemoteProtocol},
	} {
		t.Run(test.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer b.Close()
			db := OpenMemory()
			done := make(chan error, 1)
			go func() { done <- ServeRemote(t.Context(), a, db) }()
			if _, err := b.Write(test.frame); err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, test.want) {
				t.Fatal(err)
			}
			if db.State() != driver.SessionClosed {
				t.Fatal("server retained session")
			}
		})
	}
}

func TestRemoteInterruptedCommit(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		a, b := net.Pipe()
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		seen := make(chan error, 1)
		go func() {
			defer a.Close()
			var buf, pending packet
			op, _, err := buf.readFrame(a, &pending)
			if err != nil || op != helloOp {
				seen <- ErrRemoteProtocol
				return
			}
			if err = append(packet(nil).start(0), 0).send(a); err != nil {
				seen <- err
				return
			}
			op, _, err = buf.readFrame(a, &pending)
			if err != nil || op != commitOp {
				seen <- ErrRemoteProtocol
				return
			}
			if cancel {
				stop()
				_, _, _ = buf.readFrame(a, &pending)
			}
			seen <- nil
		}()
		db, err := OpenRemote(ctx, b)
		if err != nil {
			stop()
			t.Fatal(err)
		}
		err = db.Commit(ctx)
		if !errors.Is(err, ErrRemoteOutcomeUnknown) || db.State() != driver.SessionClosed {
			stop()
			t.Fatal(err)
		}
		if cancel && !errors.Is(err, context.Canceled) {
			stop()
			t.Fatal(err)
		}
		stop()
		db.Close()
		if err := <-seen; err != nil {
			t.Fatal(err)
		}
	}
}

func TestRemoteMalformedArgumentsDoNotExecute(t *testing.T) {
	s := remoteServer{db: OpenMemory()}
	defer s.db.Close()
	request := packet(nil).uint(0).text("CREATE TABLE scores (id INTEGER PRIMARY KEY)").uint(1)
	for _, tail := range []packet{{argString, 2, 0, 0, 0, 'a'}, {argInt, 1}, {255}, {argNull, 1}} {
		if _, err := s.execute(t.Context(), execOp, append(request, tail...), nil); !errors.Is(err, ErrRemoteProtocol) {
			t.Fatal(err)
		}
	}
	tables, err := s.db.Tables(t.Context())
	if err != nil || len(tables) != 0 {
		t.Fatal(tables, err)
	}
}

func FuzzRemoteBind(f *testing.F) {
	f.Add([]byte{argNull})
	f.Add(binary.LittleEndian.AppendUint64([]byte{argInt}, 123))
	f.Add([]byte{argBytes, 255, 255, 255, 255})
	f.Fuzz(func(t *testing.T, b []byte) {
		p := packet(b)
		var slot bindSlot
		if _, err := p.bind(&slot); err == nil && (p == nil || len(p) >= len(b)) {
			t.Fatal("invalid consumption")
		}
	})
}

func TestRemoteInvalidPreviewTags(t *testing.T) {
	s := remoteServer{db: OpenMemory()}
	defer s.db.Close()
	request := packet(nil).uint(0).text("CREATE TABLE scores (id INTEGER PRIMARY KEY)").uint(0)
	for _, op := range []byte{0x10 | execOp, 0x20 | execOp, 0x20 | queryOp, 0x10 | helloOp, 0x10, 0x1f} {
		if _, err := s.dispatch(t.Context(), op, request, nil); !errors.Is(err, ErrRemoteProtocol) {
			t.Fatalf("opcode %x: %v", op, err)
		}
	}
	if tables, err := s.db.Tables(t.Context()); err != nil || len(tables) != 0 {
		t.Fatal(tables, err)
	}
}

type frameSource struct {
	net.Conn
	input *bytes.Reader
	reads int
}

func (s *frameSource) Read(dst []byte) (int, error) {
	s.reads++
	return s.input.Read(dst)
}

func TestRemotePipelinedFrames(t *testing.T) {
	// Leave part or all of the second header in the first read, followed
	// by a frame that forces buffer growth and two back-to-back frames.
	for split := 0; split <= remoteHeader+1; split++ {
		var stream packet
		sizes := []int{128 - split - remoteHeader, 4096, 0, 7}
		for i, size := range sizes {
			frame := packet(nil).start(byte(i + 1))
			binary.LittleEndian.PutUint32(frame[4:], uint32(size))
			stream = append(stream, frame...)
			stream = append(stream, bytes.Repeat([]byte{byte(i)}, size)...)
		}
		c := &frameSource{input: bytes.NewReader(stream)}
		var buf, pending packet
		for i, size := range sizes {
			code, body, err := buf.readFrame(c, &pending)
			if err != nil || code != byte(i+1) || !bytes.Equal(body, bytes.Repeat([]byte{byte(i)}, size)) {
				t.Fatalf("split %d frame %d: code=%d len=%d err=%v", split, i, code, len(body), err)
			}
			if i == 0 && (c.reads != 1 || len(pending) != split) {
				t.Fatalf("reads=%d pending=%d want %d", c.reads, len(pending), split)
			}
		}
		if _, _, err := buf.readFrame(c, &pending); err != io.EOF {
			t.Fatal(err)
		}
	}
}

func TestRemotePartialPipelinedHeader(t *testing.T) {
	input := append(packet(nil).start(helloOp), 'V')
	c := &frameSource{input: bytes.NewReader(input)}
	var buf, pending packet
	if _, _, err := buf.readFrame(c, &pending); err != nil {
		t.Fatal(err)
	}
	if _, _, err := buf.readFrame(c, &pending); err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
	c.input.Reset(input)
	if _, _, err := buf.readFrame(c, nil); !errors.Is(err, ErrRemoteProtocol) {
		t.Fatal(err)
	}
}

func TestRemoteFragmentedReply(t *testing.T) {
	for _, split := range []int{1, remoteHeader, remoteHeader + 3, 128, 4096} {
		a, b := net.Pipe()
		frame := packet(nil).start(3).text(strings.Repeat("x", 4096))
		binary.LittleEndian.PutUint32(frame[4:], uint32(len(frame)-remoteHeader))
		go func() {
			defer a.Close()
			a.Write(frame[:split])
			a.Write(frame[split:])
		}()
		var scratch packet
		code, body, err := scratch.readFrame(b, nil)
		b.Close()
		if err != nil || code != 3 || !bytes.Equal(body, frame[remoteHeader:]) {
			t.Fatal(split, code, len(body), err)
		}
	}
}

func TestRemoteIdleCancellation(t *testing.T) {
	a, b := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- ServeRemote(t.Context(), a, OpenMemory()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db, err := OpenRemote(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := range 64 {
		call, stop := context.WithCancel(ctx)
		if err := db.Begin(call, TxOptions{}); err != nil {
			stop()
			t.Fatal(i, err)
		}
		stop()
		if err := db.Savepoint(call, "cancelled"); !errors.Is(err, context.Canceled) {
			t.Fatal(i, err)
		}
		if err := db.Rollback(ctx); err != nil {
			t.Fatal(i, err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRemoteTimeArgumentRoundTripZeroAlloc(t *testing.T) {
	ts := time.Date(2026, 12, 26, 19, 42, 40, 123456789, time.FixedZone("UTC+2", 2*3600))
	var arg any = ts
	buf := make(packet, 0, 64)
	allocs := testing.AllocsPerRun(50, func() {
		var err error
		buf, err = buf[:0].argument(arg)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("argument(time.Time) allocs=%.2f, want 0.00", allocs)
	}
	p := buf
	var slot bindSlot
	got, err := p.bind(&slot)
	if err != nil || !p.done() {
		t.Fatalf("bind: got=%v err=%v done=%v", got, err, p.done())
	}
	gotTime, ok := got.(*time.Time)
	if !ok || gotTime != &slot.t || !gotTime.Equal(ts) || gotTime.Location() != time.UTC {
		t.Fatalf("got %v (%v), want %v UTC", got, ok, ts.UTC())
	}
}

func remoteBindParams() []any {
	text := "steady-state"
	data := []byte("{\"id\":321}")
	n := query.Number("123.456")
	ts := time.Date(2026, 12, 26, 19, 42, 40, 123456789, time.UTC)
	opt := sql.NullTime{Time: ts, Valid: true}
	return []any{&text, &data, &n, &ts, opt, &opt}
}

func remoteBindRoundTrip(t testing.TB) func() {
	args := remoteBindParams()
	slots := make([]bindSlot, len(args))
	values := make([]any, len(args))
	buf := make(packet, 0, 512)
	return func() {
		var err error
		buf = buf[:0]
		for _, arg := range args {
			buf, err = buf.argument(arg)
			if err != nil {
				t.Fatal(err)
			}
		}
		in := buf
		for i := range args {
			values[i], err = in.bind(&slots[i])
			if err != nil {
				t.Fatal(err)
			}
		}
		if !in.done() {
			t.Fatal("short bind")
		}
		clear(values)
		clear(slots)
	}
}

func TestRemoteBindParametersZeroAlloc(t *testing.T) {
	run := remoteBindRoundTrip(t)
	if got := testing.AllocsPerRun(1, func() {
		for range 32 {
			run()
		}
	}); got != 0 {
		t.Fatalf("32 mixed native parameter round trips allocated %g objects", got)
	}
}

func BenchmarkRemoteBindParameters(b *testing.B) {
	run := remoteBindRoundTrip(b)
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func TestRemoteBindReleasesBorrowedFrame(t *testing.T) {
	var s remoteServer
	ctx := t.Context()
	req := packet(nil).uint(0).text("").uint(4)
	for _, arg := range remoteBindParams()[:3] {
		var err error
		req, err = req.argument(arg)
		if err != nil {
			t.Fatal(err)
		}
	}
	req = append(req, 255)
	if got := testing.AllocsPerRun(1, func() {
		// Start each attempt with no retained scratch. A malformed final
		// argument must release every earlier borrow without executing SQL.
		s.slots, s.args = nil, nil
		if _, err := s.execute(ctx, execOp, req, nil); err != ErrRemoteProtocol {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("cold partial bind allocated %g objects", got)
	}
	if len(s.slots) != 4 || &s.slots[0] != &s.slotBuf[0] {
		t.Fatal("small request bypassed session storage")
	}
	for i, slot := range s.slots {
		if s.args[i] != nil || slot.b != nil || slot.s != "" || slot.n != "" {
			t.Fatalf("slot %d retained a borrowed value", i)
		}
	}
	large := packet(nil).uint(0).text("").uint(maxRemoteParams + 1)
	large = append(large, make([]byte, maxRemoteParams+1)...)
	if _, err := s.execute(ctx, execOp, large, nil); err != ErrRemoteProtocol {
		t.Fatal(err)
	}
	if &s.slots[0] != &s.slotBuf[0] || &s.args[0] != &s.argBuf[0] {
		t.Fatal("invalid parameter count grew the session scratch")
	}
}
