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
