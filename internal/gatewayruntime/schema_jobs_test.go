package gatewayruntime

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestSchemaJobCancelledMiddleWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q schemaJobs
		head, err := q.enter(t.Context(), "a")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		middle := make(chan error, 1)
		go func() { _, err := q.enter(ctx, "a"); middle <- err }()
		synctest.Wait()
		tail := make(chan *schemaJob, 1)
		go func() { j, _ := q.enter(t.Context(), "a"); tail <- j }()
		synctest.Wait()
		cancel()
		if err := <-middle; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(tail) != 0 {
			t.Fatal("skipped active predecessor")
		}
		head.leave()
		j := <-tail
		if j == nil {
			t.Fatal("lost successor")
		}
		j.leave()
		if !q.startRecovery() {
			t.Fatal("leaked queue")
		}
		q.endRecovery()
	})
}
