package dbjob

import (
	"context"
	"fmt"
	"runtime"
	"testing"
)

func TestSchemaJobSealAndHistory(t *testing.T) {
	var r Registry
	for i := range 40 {
		ctx, j := r.Start(t.Context(), "owner", "a", "ALTER TABLE")
		if r.Cancel("other", j.ID) || Seal(ctx) != nil || r.Cancel("owner", j.ID) {
			t.Fatal("unsafe cancellation")
		}
		j.Finish(nil)
		if last := r.List("owner"); last[len(last)-1].ID != j.ID || len(last) != min(i+1, 32) {
			t.Fatal("history")
		}
	}
}
func TestSchemaJobFIFO(t *testing.T) {
	var r Registry
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, a := r.Start(ctx, "u", "a", "DROP TABLE")
	next := make(chan *Job, 2)
	for i := range 2 {
		go func() { _, j := r.Start(ctx, "u", "a", "DROP TABLE"); next <- j }()
		for len(r.List("u")) < i+2 {
			runtime.Gosched()
		}
	}
	ids := r.List("u")
	a.Finish(nil)
	for _, want := range ids[1:] {
		j := <-next
		if j.ID != want.ID {
			t.Fatal("out of order")
		}
		j.Finish(nil)
	}
}
func BenchmarkSchemaJob(b *testing.B) {
	var r Registry
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		c, j := r.Start(ctx, "u", "scores", "CREATE INDEX")
		j.Finish(Seal(c))
	}
}

func TestDurableRecovery(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/history"
	r := Registry{Store: &FileStore{Path: path}}
	_, _, err := r.Begin(ctx, "alice", "users", "CREATE TABLE")
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := r.Begin(ctx, "alice", "orders", "DROP TABLE")
	if err != nil {
		t.Fatal(err)
	}
	if err = Seal(c); err != nil {
		t.Fatal(err)
	}
	if err := r.Store.(*FileStore).Close(); err != nil {
		t.Fatal(err)
	}
	reopened := Registry{Store: &FileStore{Path: path}}
	defer reopened.Store.(*FileStore).Close()
	if err := reopened.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	jobs, err := reopened.Inspect(ctx, "alice")
	if err != nil || len(jobs) != 2 || jobs[0].State != "interrupted" || jobs[1].State != "unknown" {
		t.Fatalf("jobs=%+v err=%v", jobs, err)
	}
}

// A starting node reads and writes only the job directory: it leaves the
// changes that need a table's replicas to the monitor.
func TestRecoverHandsOpenJobsToTheMonitor(t *testing.T) {
	ctx := t.Context()
	r := Registry{Store: &FileStore{Path: t.TempDir() + "/history"}, Coordinator: "me",
		Settle: func(context.Context, Record) (bool, error) { t.Error("a start settled a job"); return false, nil }}
	defer r.Store.(*FileStore).Close()
	states := map[string]string{ // with a checkpoint
		"running": "cleaning", "recovering": "cleaning", "cleaning": "cleaning",
		"committing": "cleaning_commit", "recovering_commit": "cleaning_commit",
		"cancelling": "recovering_cancel", "recovering_cancel": "recovering_cancel",
	}
	want := make(map[string]string)
	if err := update(ctx, r.Store, func(d *directory) (bool, error) {
		for state, next := range states {
			for _, coordinator := range []string{"me", "other"} {
				id := uint64(len(d.Active) + 1)
				d.Active = append(d.Active, Record{Info: Info{ID: id, Kind: Schema, Table: "t", Operation: "op", State: state}, Coordinator: coordinator, Checkpoint: "c", Attempt: 1})
				key := fmt.Sprint(id)
				if want[key] = next; coordinator == "other" {
					want[key] = state
				}
			}
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // again changes nothing
		if err := r.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		d, _, err := load(ctx, r.Store)
		if err != nil {
			t.Fatal(err)
		}
		if len(d.Active) != len(want) {
			t.Fatalf("%d jobs, want %d", len(d.Active), len(want))
		}
		for _, a := range d.Active {
			if want[fmt.Sprint(a.ID)] != a.State {
				t.Errorf("job %d of %s: %s, want %s", a.ID, a.Coordinator, a.State, want[fmt.Sprint(a.ID)])
			}
		}
	}
}

func BenchmarkJobLifecycle(b *testing.B) {
	for _, mode := range []string{"memory", "file"} {
		b.Run(mode, func(b *testing.B) {
			var r Registry
			if mode == "file" {
				r.Store = &FileStore{Path: b.TempDir() + "/history"}
				defer r.Store.(*FileStore).Close()
			}
			ctx := b.Context()
			run := func() {
				c, j, err := r.Begin(ctx, "alice", "scores", "CREATE INDEX")
				if err != nil {
					b.Fatal(err)
				}
				if err := j.Complete(c, Seal(c)); err != nil {
					b.Fatal(err)
				}
			}
			for range historyLimit {
				run()
			}
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

func TestBackupAndImportShareDirectory(t *testing.T) {
	ctx := t.Context()
	s := &FileStore{Path: t.TempDir() + "/jobs"}
	defer s.Close()
	a := Registry{Store: s, Coordinator: "node-a"}
	b := Registry{Store: s, Coordinator: "node-b"}
	c, j, err := a.Admit(ctx, "", Spec{Kind: Backup, Operation: "BACKUP"})
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Report(c, 3); err != nil {
		t.Fatal(err)
	}
	if visible, err := b.Inspect(ctx, ""); err != nil || len(visible) != 0 {
		t.Fatalf("backup leaked: %v %v", visible, err)
	}
	visible, err := b.InspectWithBackups(ctx, "operator", true)
	if err != nil || len(visible) != 1 || visible[0].Progress != 3 || visible[0].Kind != Backup {
		t.Fatalf("backup missing: %v %v", visible, err)
	}
	if ok, err := b.RequestCancel(ctx, "", j.ID); ok || err != nil {
		t.Fatal("unprivileged cancellation")
	}
	if ok, err := b.CancelWithBackups(ctx, "operator", j.ID, true); !ok || err != nil {
		t.Fatal(err)
	}
	if err := j.Complete(c, Seal(c)); err != context.Canceled {
		t.Fatal(err)
	}
}
func TestJobRecordCodecTruncation(t *testing.T) {
	d := directory{Revision: 1, Active: []Record{{Info: Info{ID: 1, Kind: Import, Operation: "COPY FROM", State: "running", Progress: 5}}}}
	raw, err := encode(&d)
	if err != nil {
		t.Fatal(err)
	}
	for i := range raw {
		if decode(raw[:i], &directory{}) == nil {
			t.Fatalf("accepted %d bytes", i)
		}
	}
	var got directory
	if err := decode(raw, &got); err != nil || len(got.Active) != 1 || got.Active[0] != d.Active[0] {
		t.Fatalf("%v %v", got, err)
	}
}

func TestSchemaJobNestedAdmission(t *testing.T) {
	var r, other Registry
	ctx, j := r.Start(t.Context(), "owner", "a", "CREATE TABLE")
	if r.Committing(ctx, "owner", "a") || Seal(ctx) != nil {
		t.Fatal("job must be sealed before accepting nested statements")
	}
	if !r.Committing(ctx, "owner", "a") || r.Committing(ctx, "other", "a") || r.Committing(ctx, "owner", "b") || other.Committing(ctx, "owner", "a") {
		t.Fatal("nested statement must match registry, owner and target")
	}
	j.Finish(nil)
	if r.Committing(ctx, "owner", "a") {
		t.Fatal("finished job still admitted nested work")
	}
}

func TestSchemaJobReuse(t *testing.T) {
	var r Registry
	var j Job
	ctx := t.Context()
	if !r.TryStartSealed(ctx, &j, "u", "a", "TRUNCATE") || r.Cancel("u", j.ID) || r.TryStartSealed(ctx, &j, "u", "a", "TRUNCATE") {
		t.Fatal("sealed job must preserve exclusive admission")
	}
	id := j.ID
	j.Finish(nil)
	if !r.TryStartSealed(ctx, &j, "v", "b", "TRUNCATE") {
		t.Fatal("reuse failed")
	}
	j.Finish(context.Canceled)
	a, b := r.List("u"), r.List("v")
	if len(a) != 1 || a[0].ID != id || a[0].Table != "a" || a[0].State != "succeeded" || len(b) != 1 || b[0].Table != "b" || b[0].State != "failed" || b[0].ID == id {
		t.Fatal(a, b)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if r.TryStartSealed(cancelled, &j, "u", "a", "TRUNCATE") {
		t.Fatal("admitted cancelled job")
	}
}

func TestForwardJobSender(t *testing.T) {
	ctx := t.Context()
	store := &FileStore{Path: t.TempDir() + "/jobs"}
	defer store.Close()
	sender := Registry{Store: store, Coordinator: "origin"}
	worker := Registry{Store: store, Coordinator: "executor"}
	c, j, err := sender.Begin(ctx, "alice", "t", "CREATE INDEX")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Attach(ctx, ID(c), "another"); err != ErrJobLost {
		t.Fatalf("unrelated sender accepted: %v", err)
	}
	remote, err := worker.Attach(ctx, ID(c), "origin")
	if err != nil {
		t.Fatal(err)
	}
	if err := Seal(remote); err != nil {
		t.Fatal(err)
	}
	if ID(remote) != 0 {
		t.Fatal("sealed job would be reattached")
	}
	if err := j.Complete(c, nil); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkJobSealedReuse(b *testing.B) {
	var r Registry
	var j Job
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if !r.TryStartSealed(ctx, &j, "alice", "scores", "TRUNCATE") {
			b.Fatal("unexpected contention")
		}
		j.Finish(nil)
	}
}

func BenchmarkFileCommit(b *testing.B) {
	for _, mode := range []string{"immediate", "cancellable"} {
		b.Run(mode, func(b *testing.B) {
			f := &FileStore{Path: b.TempDir() + "/jobs"}
			defer f.Close()
			r := Registry{Store: f}
			ctx := b.Context()
			run := func() {
				j, err := r.BeginDurable(ctx, "alice", Spec{Schema, "scores", "CREATE INDEX"}, mode == "immediate")
				if err != nil {
					b.Fatal(err)
				}
				if mode == "cancellable" {
					err = j.Seal(ctx)
				}
				if err := j.Complete(ctx, err); err != nil {
					b.Fatal(err)
				}
			}
			for range historyLimit {
				run()
			}
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

// BenchmarkCatalogJobStage excludes the shared catalog I/O measured by BenchmarkCatalogJobDDL.
func BenchmarkCatalogJobStage(b *testing.B) {
	ctx := b.Context()
	f := &FileStore{Path: b.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f}
	run := func() {
		j, err := r.BeginCatalog(ctx, "alice", Spec{Schema, "accounts", "CREATE TABLE"})
		if err != nil {
			b.Fatal(err)
		}
		if _, err = f.PrepareCatalog(j.ID); err != nil {
			b.Fatal(err)
		}
		f.FinishCatalog(j.ID, true)
		if err = j.Complete(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
	for range historyLimit + 2 {
		run()
	}
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

func BenchmarkDirectImport(b *testing.B) {
	f := &FileStore{Path: b.TempDir() + "/jobs"}
	defer f.Close()
	r := Registry{Store: f}
	run := func() {
		c, h, err := r.BeginDirect(b.Context(), "alice", Spec{Import, "accounts", "COPY"})
		if err != nil {
			b.Fatal(err)
		}
		j := h.Job()
		if err = j.Complete(c, j.Publish(c, 10)); err != nil {
			b.Fatal(err)
		}
	}
	for range historyLimit + 2 {
		run()
	}
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}
