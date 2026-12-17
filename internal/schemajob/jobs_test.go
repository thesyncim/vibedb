package schemajob

import (
	"context"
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
