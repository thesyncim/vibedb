package durable

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestCheckpointGroupReadersDuringMemberDeviceCommit pins down what a reader
// waits on while a group checkpoint holds a member's device commit open.
//
// A member checkpoint holds that member's writer across its committer flush.
// Point reads resolve through a read epoch and never take the writer, so they
// complete while the device commit is stalled. A snapshot cut and an unrooted
// current scan take every member writer to fold and pin a consistent cut, so
// they wait for the stalled member's flush to finish. The test documents both
// halves so a change to either is visible.
func TestCheckpointGroupReadersDuringMemberDeviceCommit(t *testing.T) {
	for _, mode := range readFenceModes() {
		t.Run(mode.name, func(t *testing.T) {
			devices := &readFenceDevices{devices: map[string]*storeio.FaultDevice{}}
			previous := storeCommitterFactory
			storeCommitterFactory = devices.factory()
			t.Cleanup(func() { storeCommitterFactory = previous })
			f := newReadFenceGroup(t, mode.walBacked, 1<<20)
			f.apply(t, func(ub *WriteBatch) error {
				for i := range 200 {
					if err := ub.Put(readFenceKey(i), readFenceDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			})
			if err := f.group.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			f.apply(t, func(ub *WriteBatch) error { return ub.Put(readFenceKey(1), readFenceDoc(1, 1)) })

			hold := make(chan struct{})
			user := devices.devices["user.vjc"]
			target := user.Commits()
			// The completed-commit fault keeps the stalled commit fully durable
			// and only then surfaces; the test cares about the stall window.
			user.Program(storeio.FaultPlan{
				Commit: target, Phase: storeio.FaultAfterFinalSync, Hold: hold,
			})
			checkpointDone := make(chan error, 1)
			go func() { checkpointDone <- f.group.Checkpoint() }()
			// Commit counts the call before it parks on Hold.
			deadline := time.Now().Add(10 * time.Second)
			for user.Commits() == target {
				if time.Now().After(deadline) {
					t.Fatal("checkpoint never reached the user device commit")
				}
				time.Sleep(time.Millisecond)
			}

			pointDone := make(chan error, 1)
			go func() {
				_, _, err := f.user.AppendRaw(nil, readFenceKey(1))
				pointDone <- err
			}()
			select {
			case err := <-pointDone:
				if err != nil {
					t.Fatalf("point read during stalled commit: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("point read blocked behind a stalled member device commit")
			}

			cutDone := make(chan error, 1)
			go func() {
				var cut DatabaseSnapshot
				err := SnapshotCollectionsInto(&cut, f.members)
				_ = cut.Close()
				cutDone <- err
			}()
			select {
			case <-cutDone:
				t.Fatal("snapshot cut completed while a member writer was held across its device commit")
			case <-time.After(200 * time.Millisecond):
			}
			stalled := time.Now()
			close(hold)
			<-checkpointDone
			select {
			case <-cutDone:
			case <-time.After(10 * time.Second):
				t.Fatal("snapshot cut did not resume after the device commit finished")
			}
			t.Logf("mode=%s point read: not blocked; snapshot cut: blocked until the member flush finished (resumed %v after release)",
				mode.name, time.Since(stalled))
		})
	}
}
