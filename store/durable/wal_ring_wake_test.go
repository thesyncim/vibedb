package durable

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A leader gives up leadership before it wakes the callers it committed for.
// Holding it there lets later leaders finish whole batches in between, which
// must not disturb the first leader's wake list.
func TestWALRingWakeSurvivesNextLeader(t *testing.T) {
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "wake.db"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(f, Options{Durability: DurabilitySync, RecoveryJournal: true})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()
	// Hold every other leader until the two after it have passed this point.
	var passed atomic.Int64
	walRingBeforeWakeHook = func() {
		n := passed.Add(1)
		if n%2 == 0 {
			return
		}
		for deadline := time.Now().Add(2 * time.Millisecond); passed.Load() < n+2 && time.Now().Before(deadline); {
			runtime.Gosched()
		}
	}
	defer func() { walRingBeforeWakeHook = nil }()

	const callers, rounds = 48, 100
	done := make(chan struct{})
	errs := make(chan error, callers)
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for caller := range callers {
			wg.Go(func() {
				// Even callers submit one row at a time, odd ones two.
				n := 1 + caller&1
				entries := make([]TypedInsertEntry, n)
				published, rowErrs := make([]bool, n), make([]error, n)
				for round := range rounds {
					for i := range entries {
						id := caller*rounds*2 + round*2 + i
						entries[i] = TypedInsertEntry{
							Key:    binary.BigEndian.AppendUint64(nil, uint64(id)),
							Doc:    fmt.Appendf(nil, `{"id":%d}`, id),
							Before: tbl.Generation(),
						}
					}
					tbl.SubmitTypedInsertBatch(entries, published, rowErrs)
					for i := range entries {
						if !published[i] || rowErrs[i] != nil {
							errs <- fmt.Errorf("caller %d round %d: published=%v err=%v", caller, round, published[i], rowErrs[i])
							return
						}
						// A caller woken early would not see its own row yet.
						if found, err := tbl.ContainsKey(entries[i].Key); err != nil || !found {
							errs <- fmt.Errorf("caller %d round %d: acknowledged row found=%v err=%v", caller, round, found, err)
							return
						}
					}
				}
			})
		}
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("a caller was never woken")
	}
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	if got, want := tbl.Len(), callers/2*rounds*3; int(got) != want {
		t.Fatalf("rows = %d, want %d", got, want)
	}
}
