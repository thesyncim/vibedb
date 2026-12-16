package vibedb

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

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
			var buf packet
			op, _, err := buf.receive(a)
			if err != nil || op != helloOp {
				seen <- ErrRemoteProtocol
				return
			}
			if err = append(packet(nil).start(0), 0).send(a); err != nil {
				seen <- err
				return
			}
			op, _, err = buf.receive(a)
			if err != nil || op != commitOp {
				seen <- ErrRemoteProtocol
				return
			}
			if cancel {
				stop()
				_, _, _ = buf.receive(a)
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
