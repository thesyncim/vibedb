package dbjob

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestReusableRunningJob(t *testing.T) {
	var r Registry
	var job Job
	var stop atomic.Bool
	ctx := t.Context()
	start := func() {
		if !r.TryStartRunning(ctx, &job, "owner", "v", "refresh", &stop) || stop.Load() || job.Progress != 0 {
			t.Fatal("did not reset reusable job")
		}
	}
	start()
	first := job.ID
	if !r.Cancel("owner", first) || !stop.Load() {
		t.Fatal("missing cancellation")
	}
	err := job.Publish(ctx, 42)
	if !errors.Is(err, context.Canceled) {
		t.Fatal("published despite cancellation", err)
	}
	job.Finish(err)
	start()
	if r.Cancel("owner", first) {
		t.Fatal("prior ID cancelled later refresh")
	}
	if err = job.Publish(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if r.Cancel("owner", job.ID) {
		t.Fatal("cancelled after publication")
	}
	job.Finish(nil)
	history, err := r.Inspect(ctx, "owner")
	if err != nil || len(history) != 2 || history[0].State != "cancelled" || history[1].State != "succeeded" || history[1].Progress != 2 {
		t.Fatal(history, err)
	}
}
