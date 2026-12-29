//go:build !norepl

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

type probeLedger struct{ vibedb.DB }

func (probeLedger) Close() error { return nil }

// One serial native server session per connection. Keep the table alive
// across disconnects so a new session can observe the prior decision.
func probeFixture(t testing.TB) (*voterProbe, dbimage.Job, vibedb.DB, *int) {
	t.Helper()
	ctx := t.Context()
	db := vibedb.OpenMemory()
	t.Cleanup(func() { db.Close() })
	if err := snapshot.InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	job := journalJob(t)
	job.Phase = "prepared"
	job.RaftTail = true
	h := snapshot.Handoff{Name: "move", Ledger: db}
	poll := snapshot.ClaimPoll{RecordPosition: true}
	pos, err := snapshot.ParsePosition(job.Online)
	if err != nil {
		t.Fatal(err)
	}
	if err = poll.TryClaim(ctx, h, pos, job.ID); err != snapshot.ErrNotReady {
		t.Fatal(err)
	}
	poll.Close()
	fixture := httptest.NewTLSServer(nil)
	cert := fixture.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	fixture.Close()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, e := listener.Accept()
			if e != nil {
				return
			}
			_ = vibedb.ServeRemote(ctx, conn, probeLedger{db})
			conn.Close()
		}
	}()
	t.Cleanup(func() { listener.Close(); <-done })
	probe := voterRecovery{name: "move", standby: true}.newProbe()
	calls := 0
	dial := tls.Dialer{Config: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}
	probe.ledger.dial = func(ctx context.Context) (net.Conn, error) {
		calls++
		return dial.DialContext(ctx, "tcp", listener.Addr().String())
	}
	t.Cleanup(probe.close)
	return &probe, job, db, &calls
}

func TestVoterProbeReconnect(t *testing.T) {
	probe, job, _, calls := probeFixture(t)
	for range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, err := probe.activation(ctx, job, 1)
		cancel()
		if !errors.Is(err, snapshot.ErrNotReady) || *calls != 1 {
			t.Fatal(err, *calls)
		}
	}
	if _, err := probe.handoff.Ledger.Exec(t.Context(), "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); err != nil {
		t.Fatal(err)
	}
	if err := probe.ledger.conn.Close(); err != nil {
		t.Fatal(err)
	}
	active, err := probe.activation(t.Context(), job, 5)
	if err != nil || !active.Active() || *calls != 2 || probe.ledger.conn != nil {
		t.Fatal(active, err, *calls)
	}
	other := job
	other.ID = strings.Repeat("c", 64)
	if _, err := probe.activation(t.Context(), other, 1); !errors.Is(err, snapshot.ErrNotReady) {
		t.Fatal(err)
	}
}

func BenchmarkVoterLedgerProbe(b *testing.B) {
	for _, mode := range []string{"redial", "reuse", "warm", "checkpoint", "ahead"} {
		b.Run(mode, func(b *testing.B) {
			probe, job, db, calls := probeFixture(b)
			pos, err := snapshot.ParsePosition(job.Online)
			if err != nil {
				b.Fatal(err)
			}
			if mode == "checkpoint" || mode == "ahead" {
				pos.End = 512
				pos.Digest[0]++
				writer := snapshot.ClaimPoll{RecordPosition: mode == "checkpoint"}
				defer writer.Close()
				if err := writer.TryClaim(b.Context(), snapshot.Handoff{Name: "move", Ledger: db}, pos, job.ID); err != snapshot.ErrNotReady {
					b.Fatal(err)
				}
			}
			if mode == "warm" || mode == "checkpoint" || mode == "ahead" {
				if _, err = probe.idle(b.Context(), job, pos); err != snapshot.ErrNotReady {
					b.Fatal(err)
				}
			}
			before := *calls
			b.ReportAllocs()
			for b.Loop() {
				_, err := probe.idle(b.Context(), job, pos)
				if !errors.Is(err, snapshot.ErrNotReady) {
					b.Fatal(err)
				}
				if mode == "redial" {
					probe.close()
				}
			}
			b.ReportMetric(float64(*calls-before), "dials")
		})
	}
}

func TestVoterProbePartition(t *testing.T) {
	probe, job, db, _ := probeFixture(t)
	if _, err := db.Exec(t.Context(), "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); err != nil {
		t.Fatal(err)
	}
	dial := probe.ledger.dial
	attempts := 0
	probe.ledger.dial = func(ctx context.Context) (net.Conn, error) {
		attempts++
		if attempts <= 6 {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: net.ErrClosed}
		}
		return dial(ctx)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	active, err := probe.recover(ctx, job)
	if err != nil || attempts != 7 || !active.Active() {
		t.Fatal(attempts, active, err)
	}
}

func TestVoterProbeNoFence(t *testing.T) {
	probe, job, _, calls := probeFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2500*time.Millisecond)
	defer cancel()
	active, err := probe.recover(ctx, job)
	if !errors.Is(err, context.DeadlineExceeded) || active.Active() || *calls != 1 {
		t.Fatal(*calls, active, err)
	}
}

// Each exact checkpoint poll reads the registration and its ticket.
// Release on the sixth poll, beyond the original launcher-loss window.
type lateRelease struct {
	vibedb.DB
	reads int
}

func (l *lateRelease) QueryInto(ctx context.Context, q string, args []any, rows *vibedb.Cursor) error {
	l.reads++
	if l.reads == 11 {
		if _, err := l.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); err != nil {
			return err
		}
	}
	return l.DB.QueryInto(ctx, q, args, rows)
}

func TestVoterProbeDelayedRelease(t *testing.T) {
	probe, job, _, calls := probeFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := probe.ledger.connect(ctx, &probe.handoff); err != nil {
		t.Fatal(err)
	}
	l := &lateRelease{DB: probe.handoff.Ledger}
	probe.handoff.Ledger = l
	active, err := probe.recover(ctx, job)
	if err != nil || !active.Active() || active.ID != job.ID || *calls != 1 || l.reads < 12 {
		t.Fatal(active, err, *calls, l.reads)
	}
}

func TestVoterProbeNoRegistration(t *testing.T) {
	probe, job, _, _ := probeFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	if _, err := probe.activation(ctx, job, 1); err != snapshot.ErrNotReady || !probe.poll.AwaitingRelease() {
		t.Fatal(err)
	}
	job.ID = strings.Repeat("c", 64)
	active, err := probe.recover(ctx, job)
	if !errors.Is(err, snapshot.ErrNotReady) || active.Active() || probe.poll.AwaitingRelease() {
		t.Fatal(active, err)
	}
}

func TestVoterReleasePollBackoff(t *testing.T) {
	for _, tc := range []struct{ elapsed, want time.Duration }{
		{0, 100 * time.Millisecond}, {15 * time.Second, 500 * time.Millisecond}, {time.Minute, 2 * time.Second},
	} {
		if got := releasePollDelay(tc.elapsed); got != tc.want {
			t.Fatal(tc.elapsed, got)
		}
	}
	var probe voterProbe
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := probe.wait(ctx, time.Hour); err != context.Canceled {
		t.Fatal(err)
	}
	timer := probe.retry
	if err := probe.wait(t.Context(), 0); err != nil || timer != probe.retry {
		t.Fatal(err)
	}
}

func BenchmarkVoterReleaseTimer(b *testing.B) {
	var probe voterProbe
	if err := probe.wait(b.Context(), 0); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := probe.wait(b.Context(), 0); err != nil {
			b.Fatal(err)
		}
	}
}
