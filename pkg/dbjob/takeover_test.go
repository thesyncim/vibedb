package dbjob

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFileJournalReopenAndTornWrite(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/jobs"
	f := &FileStore{Path: path}
	r := Registry{Store: f}
	job, err := r.BeginDurable(ctx, "alice", Spec{Schema, "accounts", "ALTER TABLE"}, true)
	id := job.ID
	if err != nil || id == 0 {
		t.Fatal(err)
	}
	before, err := r.Inspect(ctx, "alice")
	if err != nil || len(before) != 1 {
		t.Fatal(before, err)
	}
	if err = job.Complete(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	f = &FileStore{Path: path}
	r.Store = f
	after, err := r.Inspect(ctx, "alice")
	if err != nil || len(after) != 1 || after[0].State != "succeeded" {
		t.Fatal(after, err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Truncate(path, slotSize+header+10); err != nil {
		t.Fatal(err)
	}
	f = &FileStore{Path: path}
	r.Store = f
	if err = r.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := r.Inspect(ctx, "alice")
	if err != nil || len(got) != 1 || got[0].State != "unknown" || before[0].State != "committing" {
		t.Fatal(got, before, err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	// Torn write truncated inside the second slot's header (io.ErrUnexpectedEOF)
	// must still fall back to the valid previous slot.
	if err = os.Truncate(path, slotSize+10); err != nil {
		t.Fatal(err)
	}
	f = &FileStore{Path: path}
	defer f.Close()
	r.Store = f
	got, err = r.Inspect(ctx, "alice")
	if err != nil || len(got) != 1 || got[0].State != "committing" {
		t.Fatalf("expected recovery from slot 0 after truncated slot 1 header, got %+v, err=%v", got, err)
	}
}

func TestFileStoreRejectsPreSlotLegacyFile(t *testing.T) {
	d := directory{
		Revision: 1,
		Active: []Record{{
			Info: Info{ID: 1, Kind: Schema, Table: "t", Operation: "ALTER TABLE", State: "running"},
		}},
	}
	raw, err := encode(&d)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	legacy := append(sum[:], raw...)
	path := t.TempDir() + "/legacy.jobs"
	if err := os.WriteFile(path, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	f := &FileStore{Path: path}
	defer f.Close()
	if _, err := f.LoadJobs(t.Context()); !errors.Is(err, ErrJobDirectory) {
		t.Fatalf("LoadJobs on pre-slot legacy file = %v, want %v", err, ErrJobDirectory)
	}
}

func TestTakeoverLeaseAndFence(t *testing.T) {
	ctx := t.Context()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	a := Registry{Store: f, Coordinator: "a"}
	b := Registry{Store: f, Coordinator: "b"}
	c := Registry{Store: f, Coordinator: "c"}
	live := Monitor{Registry: &a}
	peer := Monitor{Registry: &b}
	job, j, err := a.Begin(ctx, "alice", "t", "CREATE INDEX")
	if err != nil {
		t.Fatal(err)
	}
	if err = TrackCheckpoint(job, "private"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var candidate Record
	offer := func(rec Record) bool { candidate = rec; return true }
	for _, step := range []struct {
		m     *Monitor
		delta time.Duration
	}{{&peer, 0}, {&live, JobInterval}, {&peer, jobSilence}} {
		if err = step.m.Tick(ctx, start.Add(step.delta), offer); err != nil || candidate.ID != 0 {
			t.Fatal(candidate, err)
		}
	}
	if err = peer.Tick(ctx, start.Add(2*jobSilence), offer); err != nil || candidate.ID == 0 {
		t.Fatal(candidate, err)
	}
	// A renewal racing with a delayed observer must win.
	if err = live.Tick(ctx, start.Add(2*jobSilence), offer); err != nil {
		t.Fatal(err)
	}
	if err = b.RecoverOne(ctx, candidate, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.RequestCancel(ctx, "alice", j.ID); !ok || err != nil {
		t.Fatal(ok, err)
	}
	candidate = Record{}
	for _, n := range []int{3, 4} {
		if err = peer.Tick(ctx, start.Add(time.Duration(n)*jobSilence), offer); err != nil {
			t.Fatal(err)
		}
	}
	var calls atomic.Int32
	discard := func(_ context.Context, rec Record) (bool, error) {
		calls.Add(1)
		if rec.Checkpoint != "private" || !errors.Is(Seal(job), ErrJobLost) {
			t.Error("old coordinator could publish")
		}
		if !errors.Is(j.Complete(job, nil), ErrJobLost) {
			t.Error("old job finished during recovery")
		}
		return false, nil
	}
	var wg sync.WaitGroup
	for _, r := range []*Registry{&b, &c} {
		wg.Go(func() {
			if err := r.RecoverOne(ctx, candidate, discard); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	jobs, err := b.Inspect(ctx, "alice")
	if err != nil || calls.Load() != 1 || len(jobs) != 1 || jobs[0].State != "cancelled" {
		t.Fatal(calls.Load(), jobs, err)
	}
}

// No transport or disk in this benchmark. The store returns immutable
// catalog bytes exactly as they are supplied to the lease observer.
type benchDirectory struct{ raw []byte }

func (s *benchDirectory) LoadJobs(context.Context) ([]byte, error) { return s.raw, nil }
func (s *benchDirectory) SwapJobs(_ context.Context, _, next []byte) (bool, error) {
	s.raw = append(s.raw[:0], next...)
	return true, nil
}
func BenchmarkJobMonitor(b *testing.B) {
	for _, mode := range []string{"idle", "observe", "renew"} {
		b.Run(mode, func(b *testing.B) {
			ctx := b.Context()
			s := &benchDirectory{}
			r := Registry{Store: s, Coordinator: "owner"}
			if mode != "idle" {
				if _, _, err := r.Begin(ctx, "alice", "accounts", "CREATE INDEX"); err != nil {
					b.Fatal(err)
				}
			}
			if mode == "observe" {
				r.Coordinator = "peer"
			}
			m := Monitor{Registry: &r}
			now := time.Now()
			offer := func(Record) bool { return false }
			b.ReportAllocs()
			for b.Loop() {
				if err := m.Tick(ctx, now, offer); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestTakeoverCleanupRetry(t *testing.T) {
	ctx := t.Context()
	s := &FileStore{Path: t.TempDir() + "/jobs"}
	defer s.Close()
	a := Registry{Store: s, Coordinator: "a"}
	b := Registry{Store: s, Coordinator: "b"}
	c := Registry{Store: s, Coordinator: "c"}
	job, j, err := a.Begin(ctx, "alice", "accounts", "CREATE INDEX")
	if err != nil {
		t.Fatal(err)
	}
	if err = TrackCheckpoint(job, "private"); err != nil {
		t.Fatal(err)
	}
	read := func() Record {
		d, _, e := load(ctx, s)
		if e != nil || len(d.Active) != 1 {
			t.Fatal(d, e)
		}
		return d.Active[0]
	}
	failure := errors.New("replica offline")
	discard := func(context.Context, Record) (bool, error) { return false, failure }
	if err = b.RecoverOne(ctx, read(), discard); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	stalled := read()
	if err = b.RecoverOne(ctx, stalled, discard); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err = c.RecoverOne(ctx, stalled, func(ctx context.Context, a Record) (bool, error) {
		m := Monitor{Registry: &c, Recovering: a.ID}
		return false, m.Tick(ctx, time.Now(), func(Record) bool { return false })
	}); err != nil {
		t.Fatal(err)
	}
	got, err := a.Inspect(ctx, "alice")
	if err != nil || len(got) != 1 || got[0].ID != j.ID || got[0].State != "interrupted" {
		t.Fatal(got, err)
	}
}

func TestQueuedImmediateJobStillCancellable(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f}
	spec := Spec{Schema, "accounts", "ALTER TABLE"}
	first, err := r.BeginDurable(ctx, "alice", spec, true)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := r.RequestCancel(ctx, "alice", first.ID); err != nil || ok {
		t.Fatal(ok, err)
	}
	done := make(chan error, 1)
	go func() { _, err := r.BeginDurable(ctx, "alice", spec, true); done <- err }()
	for {
		jobs, e := r.Inspect(ctx, "alice")
		if e != nil {
			t.Fatal(e)
		}
		if len(jobs) == 2 {
			if jobs[1].State != "queued" {
				t.Fatal(jobs)
			}
			if ok, e := r.RequestCancel(ctx, "alice", jobs[1].ID); e != nil || !ok {
				t.Fatal(ok, e)
			}
			break
		}
		time.Sleep(time.Millisecond)
	}
	if e := <-done; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if err = first.Complete(ctx, nil); err != nil {
		t.Fatal(err)
	}
}

func TestTakeoverRestartBuild(t *testing.T) {
	ctx := t.Context()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f, Coordinator: "same"}
	old, j, err := r.Begin(ctx, "alice", "accounts", "CREATE INDEX")
	if err != nil {
		t.Fatal(err)
	}
	if err = TrackBuild(old, "checkpoint", "plan"); err != nil {
		t.Fatal(err)
	}
	if err = r.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = BeforeDiscard(old); !errors.Is(err, ErrJobLost) {
		t.Fatal(err)
	}
	m := Monitor{Registry: &r}
	var candidate Record
	if err = m.Tick(ctx, time.Now(), func(a Record) bool { candidate = a; return true }); err != nil || candidate.ID != j.ID {
		t.Fatal(candidate, err)
	}
	if err = r.ResumeBuild(ctx, candidate, func(c context.Context, a Record) error {
		if err := TrackBuild(c, "checkpoint", "plan"); err != nil {
			return err
		}
		return Seal(c)
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := r.Inspect(ctx, "alice")
	if err != nil || len(rows) != 1 || rows[0].State != "succeeded" {
		t.Fatal(rows, err)
	}
}

func TestCatalogJobJournalOrder(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/jobs"
	f := &FileStore{Path: path}
	r := Registry{Store: f}
	stage := func() []byte {
		j, err := r.BeginCatalog(ctx, "alice", Spec{Schema, "accounts", "CREATE TABLE"})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := f.PrepareCatalog(j.ID)
		if err != nil {
			t.Fatal(err)
		}
		snapshot := append([]byte(nil), frame...)
		f.FinishCatalog(j.ID, true)
		return snapshot
	}
	first := stage()
	j, err := r.BeginDurable(ctx, "alice", Spec{Import, "accounts", "COPY"}, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.Complete(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	reopen := func(snapshot []byte, count int) {
		f = &FileStore{Path: path}
		r.Store = f
		if err := f.RestoreCatalog(snapshot); err != nil {
			t.Fatal(err)
		}
		rows, err := r.Inspect(ctx, "alice")
		if err != nil || len(rows) != count {
			t.Fatal(rows, err)
		}
	}
	reopen(first, 2)
	last := stage()
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	reopen(last, 3)
	defer f.Close()
}

// A job that sealed and then failed before its change took effect still owns
// the private state its token names. It keeps its table's queue position
// until a monitor settles it, and the settlement decides whether the change
// was completed or discarded.
func TestSealedJobFailureKeepsTokenUntilSettled(t *testing.T) {
	for _, committed := range []bool{false, true} {
		ctx := t.Context()
		f := &FileStore{Path: t.TempDir() + "/jobs"}
		r := Registry{Store: f, Coordinator: "a"}
		jc, job, err := r.Begin(ctx, "alice", "accounts", "ALTER TABLE")
		if err != nil {
			t.Fatal(err)
		}
		if err = Seal(jc); err != nil {
			t.Fatal(err)
		}
		if err = TrackBuild(jc, "token", "ALTER TABLE accounts ADD COLUMN n TEXT"); err != nil {
			t.Fatalf("sealed job could not record its token: %v", err)
		}
		failure := errors.New("drain timed out")
		if err = job.Complete(jc, failure); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		d, _, err := load(ctx, f)
		if err != nil || len(d.Active) != 1 || d.Active[0].State != "cleaning_commit" ||
			d.Active[0].Checkpoint != "token" || d.Active[0].Plan == "" {
			t.Fatalf("failed sealed job: %+v err=%v", d, err)
		}
		// The next job on the table queues behind the settlement.
		probe, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		next, err := r.BeginDurable(probe, "bob", Spec{Schema, "accounts", "ALTER TABLE"}, false)
		cancel()
		if err == nil {
			_ = next.Complete(ctx, nil)
			t.Fatal("a job on the same table ran ahead of an unsettled shadow")
		}
		f.Close()
		f = &FileStore{Path: f.Path}
		r.Store = f
		var settled Record
		err = r.RecoverOne(ctx, d.Active[0], func(_ context.Context, rec Record) (bool, error) {
			settled = rec
			return committed, nil
		})
		if err != nil || settled.State != "recovering_commit" || settled.Plan == "" {
			t.Fatalf("settle claim %+v err=%v", settled, err)
		}
		jobs, err := r.Inspect(ctx, "alice")
		want := "interrupted"
		if committed {
			want = "succeeded"
		}
		if err != nil || len(jobs) != 1 || jobs[0].State != want {
			t.Fatalf("settled job %+v err=%v, want %s", jobs, err, want)
		}
		f.Close()
	}
}

// A sealed build whose change took effect releases its token, so the job
// completes as succeeded and a later build of the same job records its own.
func TestSealedJobConsumedTokenCompletes(t *testing.T) {
	ctx := t.Context()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f, Coordinator: "a"}
	jc, job, err := r.Begin(ctx, "alice", "accounts", "CREATE INDEX")
	if err != nil {
		t.Fatal(err)
	}
	if err = Seal(jc); err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"first", "second"} {
		if err = TrackBuild(jc, token, "plan "+token); err != nil {
			t.Fatalf("record %s: %v", token, err)
		}
		if err = Consumed(jc, token); err != nil {
			t.Fatal(err)
		}
	}
	if err = job.Complete(jc, nil); err != nil {
		t.Fatal(err)
	}
	jobs, err := r.Inspect(ctx, "alice")
	if err != nil || len(jobs) != 1 || jobs[0].State != "succeeded" {
		t.Fatal(jobs, err)
	}
}

// The next job on a table settles a predecessor its own coordinator left
// cleaning, inline, instead of waiting for a monitor tick; a failed
// settlement is reported to that next job.
func TestQueuedJobSettlesCleaningPredecessorInline(t *testing.T) {
	ctx := t.Context()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f, Coordinator: "a"}
	jc, job, err := r.Begin(ctx, "alice", "accounts", "ALTER TABLE")
	if err != nil {
		t.Fatal(err)
	}
	if err = Seal(jc); err != nil {
		t.Fatal(err)
	}
	if err = TrackBuild(jc, "token", "ALTER TABLE accounts ADD COLUMN n TEXT"); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("drain timed out")
	if err = job.Complete(jc, failure); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	settleErr := errors.New("replica unreachable")
	r.Settle = func(context.Context, Record) (bool, error) { return false, settleErr }
	if _, err = r.BeginDurable(ctx, "bob", Spec{Schema, "accounts", "ALTER TABLE"}, false); !errors.Is(err, settleErr) {
		t.Fatalf("failed inline settlement: %v", err)
	}
	if d, _, err := load(ctx, f); err != nil || len(d.Active) != 1 || d.Active[0].State != "cleaning_commit" {
		t.Fatalf("after the failed settlement: %+v err=%v", d.Active, err)
	}
	var settled []Record
	r.Settle = func(_ context.Context, rec Record) (bool, error) {
		settled = append(settled, rec)
		return false, nil
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	next, err := r.BeginDurable(probe, "bob", Spec{Schema, "accounts", "ALTER TABLE"}, false)
	if err != nil {
		t.Fatalf("next job after inline settlement: %v", err)
	}
	if len(settled) != 1 || settled[0].Checkpoint != "token" {
		t.Fatalf("settled %+v", settled)
	}
	if err = next.Complete(ctx, nil); err != nil {
		t.Fatal(err)
	}
}

func TestFileImageRetirement(t *testing.T) {
	ctx := t.Context()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f}
	spec := Spec{Import, "items", "COPY FROM"}
	j, err := r.BeginDurable(ctx, "operator", spec, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.StageImage(func(string) error { t.Fatal("copied active job"); return nil }); err == nil {
		t.Fatal("active job accepted")
	}
	if ok, err := f.RetireImage(0); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := j.Complete(ctx, nil); err != nil {
		t.Fatal(err)
	}
	rev, err := f.ImageRevision()
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := f.RetireImage(rev); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := r.BeginDurable(ctx, "operator", spec, false); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	if ok, err := r.RequestCancel(ctx, "operator", j.ID); ok || !errors.Is(err, os.ErrClosed) {
		t.Fatal(ok, err)
	}
}

func TestSettlementFencesWorkerAndPreviousClaim(t *testing.T) {
	ctx := t.Context()
	f := &FileStore{Path: t.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f, Coordinator: "a"}
	jc, j, err := r.Begin(ctx, "alice", "accounts", "ALTER TABLE")
	if err != nil {
		t.Fatal(err)
	}
	if err = Seal(jc); err != nil {
		t.Fatal(err)
	}
	if err = TrackBuild(jc, "token", "plan"); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("lost response")
	if err = j.Complete(jc, failed); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	if err = j.Complete(jc, nil); !errors.Is(err, ErrJobLost) {
		t.Fatal("late completion", err)
	}
	if err = Cleared(jc); !errors.Is(err, ErrJobLost) {
		t.Fatal("late cleanup", err)
	}
	if err = j.Report(jc, 1); !errors.Is(err, ErrJobLost) {
		t.Fatal("late progress", err)
	}
	get := func() Record {
		t.Helper()
		d, _, err := load(ctx, f)
		if err != nil || len(d.Active) != 1 || d.Active[0].Checkpoint != "token" {
			t.Fatal(d, err)
		}
		return d.Active[0].clone()
	}
	err = r.RecoverOne(ctx, get(), func(ctx context.Context, first Record) (bool, error) {
		err := r.RecoverOne(ctx, get(), func(_ context.Context, second Record) (bool, error) {
			if second.Attempt <= first.Attempt || second.Pulse != first.Pulse {
				t.Fatal(first, second)
			}
			return false, failed
		})
		if !errors.Is(err, failed) {
			t.Fatal(err)
		}
		return true, nil
	})
	if !errors.Is(err, ErrJobLost) || get().State != "cleaning_commit" {
		t.Fatal(err)
	}
	if err = r.RecoverOne(ctx, get(), func(_ context.Context, a Record) (bool, error) {
		if a.State != "recovering_commit" {
			t.Fatal(a)
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
}
