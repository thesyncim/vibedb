package durable

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

// Go through queue admission even with one client. The uncontended public
// API bypasses both scratch checkout and completion signalling.
func TestQueuedFieldDeltaAfterGC(t *testing.T) {
	tbl, ops := repeatedFieldDeltaBatch(t)
	fc := tbl.getOrCreateFieldDeltaCombiner()
	apply := func() {
		if err := tbl.submitFieldDeltaBatchGroup(fc, ops, len(ops)); err != nil {
			t.Fatal(err)
		}
		for _, op := range ops {
			if !op.Handled || !op.Updated || op.Err != nil {
				t.Fatalf("unexpected result %+v", op)
			}
		}
	}
	apply()
	warmup := true
	n := testing.AllocsPerRun(1, func() {
		if warmup {
			warmup = false
			runtime.GC()
			runtime.GC()
			return
		}
		apply()
	})
	if n != 0 {
		t.Fatalf("first queued batch after GC allocated %g objects", n)
	}
}

func BenchmarkQueuedFieldDelta(b *testing.B) {
	for _, collect := range []bool{false, true} {
		b.Run(fmt.Sprintf("collect=%t", collect), func(b *testing.B) {
			tbl, ops := repeatedFieldDeltaBatch(b)
			fc := tbl.getOrCreateFieldDeltaCombiner()
			if err := tbl.submitFieldDeltaBatchGroup(fc, ops, len(ops)); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if collect {
					runtime.GC()
					runtime.GC()
				}
				if err := tbl.submitFieldDeltaBatchGroup(fc, ops, len(ops)); err != nil || !ops[len(ops)-1].Updated {
					b.Fatalf("batch failed: %+v %v", ops[len(ops)-1], err)
				}
			}
		})
	}
}

func TestQueuedFieldDeltaSplit(t *testing.T) {
	tbl, ops := repeatedFieldDeltaBatch(t)
	fc := tbl.getOrCreateFieldDeltaCombiner()
	first := make([]FieldDeltaBatchOp, groupCommitMaxBatch-1)
	for i := range first {
		first[i] = ops[0]
	}
	// Block the first leader until both submissions are queued. The first
	// group consumes exactly one request from ops, then promotes its caller.
	done := make(chan error, 2)
	func() {
		tbl.writer.Lock()
		defer tbl.writer.Unlock()
		enqueue := func(batch []FieldDeltaBatchOp, want int32) {
			go func() { done <- tbl.submitFieldDeltaBatchGroup(fc, batch, len(batch)) }()
			deadline := time.Now().Add(5 * time.Second)
			for fc.queueLen.Load() != want {
				if time.Now().After(deadline) {
					t.Fatalf("queue length %d, want %d", fc.queueLen.Load(), want)
				}
				runtime.Gosched()
			}
		}
		enqueue(first, int32(len(first)-1))
		enqueue(ops, int32(len(first)+len(ops)-1))
	}()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("lost batch promotion or completion")
		}
	}
	for _, batch := range [][]FieldDeltaBatchOp{first, ops} {
		for i, op := range batch {
			if !op.Handled || !op.Updated || op.Err != nil {
				t.Fatalf("op %d: %+v", i, op)
			}
		}
	}
	for i, want := range []int{100000 + len(first) + 4, 100004} {
		got, found, err := tbl.AppendRaw(nil, ops[i].Key)
		if err != nil || !found || string(got) != fmt.Sprintf(`{"val":%d}`, want) {
			t.Fatalf("key %d: %s, expected %d: %v", i, got, want, err)
		}
	}
}

func TestQueuedFieldDeltaRejection(t *testing.T) {
	// A caller that raced shutdown may have a combiner but cannot enqueue.
	// Reuse a wider submission with an old error to exercise both paths.
	fc := &fieldDeltaCombiner{stopped: true}
	s := fc.takeSubmission(groupCommitMaxBatch)
	for i := range s.reqs {
		s.initRequest(i, []byte("key"), []byte(`"v":`), FieldDeltaAddInt64, 1)
		s.reqs[i].err = ErrClosed
	}
	fc.releaseSubmission(s)
	tbl, ops := repeatedFieldDeltaBatch(t)
	if err := tbl.submitFieldDeltaBatchGroup(fc, ops, len(ops)); err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		if op.Handled || op.Updated || op.Err != nil {
			t.Fatalf("rejected update returned stale result %+v", op)
		}
	}
	idle := fc.idle.Get()
	if idle != s || len(idle.wake) != 0 || idle.remaining != 0 || len(idle.reqs) != 0 {
		t.Fatal("rejected submission was not returned cleanly")
	}
	for i, r := range idle.reqs[:cap(idle.reqs)] {
		if r.err != nil || r.owner != nil || r.keyLen != 0 || r.fieldKeyLen != 0 {
			t.Fatalf("request %d retained submission data", i)
		}
	}
}
