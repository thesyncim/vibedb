package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pageio"
)

func openSyncGroupCommitTable(t testing.TB, opts Options) (*Table, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "group-commit.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(file, opts)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = tbl.Close()
		_ = file.Close()
	})
	return tbl, path
}

func TestDurableGroupCommitConcurrencyAndCrashRecovery(t *testing.T) {
	for _, workers := range []int{16, 32, 64} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			opts := syncPrimaryJournalTestOptions()
			tbl, path := openSyncGroupCommitTable(t, opts)

			const opsPerWorker = 16
			const hotKeys = 4
			// Pre-seed one set of keys that workers will delete so Delete
			// exercises real tombstones alongside inserts and overwrites.
			for w := 0; w < workers; w++ {
				key := fmt.Appendf(nil, "del-%03d", w)
				val := fmt.Appendf(nil, `{"seed":%d}`, w)
				created, err := tbl.Put(key, val)
				if err != nil || !created {
					t.Fatalf("seed put %q: created=%v err=%v", key, created, err)
				}
			}

			// Record the final surviving state for each worker-owned key and
			// the set of valid payloads ever written to hot shared keys.
			expected := make(map[string]string, workers*2)
			var expectedMu sync.Mutex
			hotValues := make([]map[string]bool, hotKeys)
			for i := range hotValues {
				hotValues[i] = make(map[string]bool)
			}
			var hotMu sync.Mutex

			before := tbl.Stats()
			var start, done sync.WaitGroup
			start.Add(1)
			done.Add(workers)
			var totalOps atomic.Uint64
			var invalidErrs atomic.Uint64

			for w := 0; w < workers; w++ {
				go func(id int) {
					defer done.Done()
					start.Wait()
					for step := 0; step < opsPerWorker; step++ {
						switch step % 4 {
						case 0:
							// Unique per-worker insert/overwrite.
							key := fmt.Appendf(nil, "own-%03d-%02d", id, step)
							val := fmt.Appendf(nil, `{"s":%d,"w":%d}`, step, id)
							created, err := tbl.Put(key, val)
							if err != nil {
								t.Errorf("worker %d put %q: %v", id, key, err)
								return
							}
							if !created {
								t.Errorf("worker %d put %q created=false, want true", id, key)
							}
							expectedMu.Lock()
							expected[string(key)] = string(val)
							expectedMu.Unlock()
							totalOps.Add(1)

						case 1:
							// Hot shared-key overwrite.
							hk := (id + step) % hotKeys
							key := fmt.Appendf(nil, "hot-%02d", hk)
							val := fmt.Appendf(nil, `{"s":%d,"w":%d}`, step, id)
							if _, err := tbl.Put(key, val); err != nil {
								t.Errorf("worker %d hot put %q: %v", id, key, err)
								return
							}
							hotMu.Lock()
							hotValues[hk][string(val)] = true
							hotMu.Unlock()
							totalOps.Add(1)

						case 2:
							// Delete seeded key once; repeat delete reports false.
							key := fmt.Appendf(nil, "del-%03d", id)
							wantDeleted := step == 2
							deleted, err := tbl.Delete(key)
							if err != nil {
								t.Errorf("worker %d delete %q: %v", id, key, err)
								return
							}
							if deleted != wantDeleted {
								t.Errorf("worker %d step %d delete %q deleted=%v, want %v", id, step, key, deleted, wantDeleted)
							}
							totalOps.Add(1)

						case 3:
							// Inject malformed JSON from a subset of workers to
							// verify per-writer error isolation inside a batch.
							if id%8 == 0 && step == 3 {
								key := fmt.Appendf(nil, "bad-%03d", id)
								_, err := tbl.Put(key, []byte(`{invalid-json`))
								if err == nil {
									t.Errorf("worker %d invalid put unexpectedly succeeded", id)
									return
								}
								invalidErrs.Add(1)
								totalOps.Add(1)
							} else {
								key := fmt.Appendf(nil, "own-%03d-00", id)
								val := fmt.Appendf(nil, `{"s":%d,"upd":true,"w":%d}`, step, id)
								created, err := tbl.Put(key, val)
								if err != nil {
									t.Errorf("worker %d overwrite %q: %v", id, key, err)
									return
								}
								if created {
									t.Errorf("worker %d overwrite %q created=true, want false", id, key)
								}
								expectedMu.Lock()
								expected[string(key)] = string(val)
								expectedMu.Unlock()
								totalOps.Add(1)
							}
						}
					}
				}(w)
			}

			start.Done()
			done.Wait()

			after := tbl.Stats()
			ops := totalOps.Load()
			validOps := ops - invalidErrs.Load()
			syncs := after.JournalStrictSyncs - before.JournalStrictSyncs
			if syncs >= validOps {
				t.Fatalf("expected group commit coalescing: syncs=%d validOps=%d", syncs, validOps)
			}
			wantInvalid := uint64(workers / 8)
			if got := invalidErrs.Load(); got != wantInvalid {
				t.Fatalf("invalid JSON errors=%d, want %d", got, wantInvalid)
			}
			t.Logf("workers=%d ops=%d validOps=%d syncs=%d fsyncs/tx=%.4f writes/fsync=%.2f",
				workers, ops, validOps, syncs, float64(syncs)/float64(validOps), float64(validOps)/float64(max(1, syncs)))

			// Verify live state before close, then close and reopen to verify
			// full crash-recovery parity from the durable WAL / root.
			verifyState := func(label string, cur *Table) {
				t.Helper()
				for k, want := range expected {
					got, found, err := cur.AppendRaw(nil, []byte(k))
					if err != nil {
						t.Fatalf("%s read %q: %v", label, k, err)
					}
					if !found || string(got) != want {
						t.Fatalf("%s key %q = %q (found=%v), want %q", label, k, got, found, want)
					}
				}
				for w := 0; w < workers; w++ {
					key := fmt.Appendf(nil, "del-%03d", w)
					if _, found, err := cur.AppendRaw(nil, key); err != nil {
						t.Fatalf("%s read deleted %q: %v", label, key, err)
					} else if found {
						t.Fatalf("%s deleted key %q still present", label, key)
					}
				}
				for w := 0; w < workers; w += 8 {
					key := fmt.Appendf(nil, "bad-%03d", w)
					if _, found, err := cur.AppendRaw(nil, key); err != nil {
						t.Fatalf("%s read invalid %q: %v", label, key, err)
					} else if found {
						t.Fatalf("%s invalid key %q unexpectedly committed", label, key)
					}
				}
				for hk := 0; hk < hotKeys; hk++ {
					key := fmt.Appendf(nil, "hot-%02d", hk)
					got, found, err := cur.AppendRaw(nil, key)
					if err != nil {
						t.Fatalf("%s read hot %q: %v", label, key, err)
					}
					if !found || !hotValues[hk][string(got)] {
						t.Fatalf("%s hot key %q = %q (found=%v), not an acknowledged value", label, key, got, found)
					}
				}
			}

			verifyState("live", tbl)
			if err := tbl.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			rfile, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rfile.Close() }()
			reopened, err := Open(rfile, opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			verifyState("reopened", reopened)
		})
	}
}

func TestDurableGroupCommitSameKeyFIFO(t *testing.T) {
	opts := syncPrimaryJournalTestOptions()
	tbl, path := openSyncGroupCommitTable(t, opts)

	key := []byte("fifo-shared-key")
	reqs := []*primaryMutationRequest{
		acquirePrimaryMutationRequestBorrowed(primaryMutationPut, key, []byte(`{"v":1}`)),
		acquirePrimaryMutationRequestBorrowed(primaryMutationPut, key, []byte(`{"v":2}`)),
		acquirePrimaryMutationRequestBorrowed(primaryMutationDelete, key, nil),
		acquirePrimaryMutationRequestBorrowed(primaryMutationDelete, key, nil),
		acquirePrimaryMutationRequestBorrowed(primaryMutationPut, key, []byte(`{"v":3}`)),
	}
	defer func() {
		for _, r := range reqs {
			releasePrimaryMutationRequest(r)
		}
	}()

	tbl.writer.Lock()
	needsDirect := tbl.applyPrimaryMutationGroupLocked(reqs)
	tbl.writer.Unlock()
	if needsDirect {
		t.Fatal("unexpected fallback to direct path")
	}

	want := []struct {
		created bool
		deleted bool
	}{
		{created: true, deleted: false},
		{created: false, deleted: false},
		{created: false, deleted: true},
		{created: false, deleted: false},
		{created: true, deleted: false},
	}
	for i, r := range reqs {
		if r.err != nil {
			t.Fatalf("req %d err=%v", i, r.err)
		}
		if r.created != want[i].created || r.deleted != want[i].deleted {
			t.Fatalf("req %d got (created=%v, deleted=%v), want (created=%v, deleted=%v)",
				i, r.created, r.deleted, want[i].created, want[i].deleted)
		}
	}

	if err := tbl.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	rfile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rfile.Close() }()
	reopened, err := Open(rfile, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	got, found, err := reopened.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, []byte(`{"v":3}`)) {
		t.Fatalf("reopened %q = %q (found=%v, err=%v), want {\"v\":3}", key, got, found, err)
	}
}

func TestDurableGroupCommitCloseWakesWaitersAndNoBackgroundGoroutines(t *testing.T) {
	opts := syncPrimaryJournalTestOptions()
	tbl, _ := openSyncGroupCommitTable(t, opts)

	baseGoroutines := runtime.NumGoroutine()
	const writers = 32
	var start, done sync.WaitGroup
	start.Add(1)
	done.Add(writers)
	for w := 0; w < writers; w++ {
		go func(id int) {
			defer done.Done()
			start.Wait()
			for i := 0; i < 64; i++ {
				key := fmt.Appendf(nil, "close-%02d-%02d", id, i)
				val := fmt.Appendf(nil, `{"w":%d,"i":%d}`, id, i)
				_, err := tbl.Put(key, val)
				if err != nil {
					if !errors.Is(err, ErrClosed) {
						t.Errorf("writer %d iter %d err=%v, want ErrClosed", id, i, err)
					}
					return
				}
			}
		}(w)
	}
	start.Done()
	time.Sleep(5 * time.Millisecond)
	if err := tbl.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	finished := make(chan struct{})
	go func() {
		done.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for concurrent writers to wake after Close")
	}
	if after := runtime.NumGoroutine(); after > baseGoroutines+2 {
		t.Fatalf("unexpected background goroutines retained: before=%d after=%d", baseGoroutines, after)
	}
}

func BenchmarkDurableGroupCommit(b *testing.B) {
	for _, clients := range []int{1, 8, 16, 32, 64} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			opts := syncPrimaryJournalTestOptions()
			opts.MaxBatchDocuments = 256
			tbl, _ := openSyncGroupCommitTable(b, opts)

			// Seed one key per client so writes hit steady-state same-size
			// updates in the durable WAL without split noise.
			keys := make([][]byte, clients)
			vals := make([][][]byte, clients)
			for c := 0; c < clients; c++ {
				keys[c] = fmt.Appendf(nil, "gc-key-%04d", c)
				vals[c] = make([][]byte, 64)
				for i := range vals[c] {
					vals[c][i] = fmt.Appendf(nil, `{"id":"%04d","seq":"%016d"}`, c, i+1)
				}
				if _, err := tbl.Put(keys[c], vals[c][0]); err != nil {
					b.Fatalf("seed put: %v", err)
				}
			}

			before := tbl.Stats()
			totalOps := max(b.N, clients)
			perClient := (totalOps + clients - 1) / clients

			var startBarrier, done sync.WaitGroup
			ready := make(chan struct{})
			startBarrier.Add(clients)
			done.Add(clients)
			var errOnce sync.Once
			var firstErr error
			var completed atomic.Uint64

			b.ResetTimer()
			started := time.Now()
			for c := 0; c < clients; c++ {
				go func(id int) {
					defer done.Done()
					k := keys[id]
					v := vals[id]
					startBarrier.Done()
					<-ready
					for i := 0; i < perClient; i++ {
						if _, err := tbl.Put(k, v[i&63]); err != nil {
							errOnce.Do(func() { firstErr = err })
							return
						}
						completed.Add(1)
					}
				}(c)
			}
			startBarrier.Wait()
			started = time.Now()
			close(ready)
			done.Wait()
			elapsed := time.Since(started)
			b.StopTimer()
			if firstErr != nil {
				b.Fatal(firstErr)
			}

			after := tbl.Stats()
			ops := completed.Load()
			syncs := after.JournalStrictSyncs - before.JournalStrictSyncs
			txPerSec := float64(ops) / elapsed.Seconds()
			fsyncsPerTx := float64(syncs) / float64(max(1, ops))
			b.ReportMetric(txPerSec, "tx/s")
			b.ReportMetric(fsyncsPerTx, "fsyncs/tx")
			b.ReportMetric(float64(ops)/float64(max(1, syncs)), "writes/fsync")
		})
	}
	b.Run("serialized_direct/clients=16", func(b *testing.B) {
		opts := syncPrimaryJournalTestOptions()
		opts.MaxBatchDocuments = 256
		tbl, _ := openSyncGroupCommitTable(b, opts)
		const clients = 16
		keys := make([][]byte, clients)
		vals := make([][][]byte, clients)
		for c := 0; c < clients; c++ {
			keys[c] = fmt.Appendf(nil, "ser-key-%04d", c)
			vals[c] = make([][]byte, 64)
			for i := range vals[c] {
				vals[c][i] = fmt.Appendf(nil, `{"id":"%04d","seq":"%016d"}`, c, i+1)
			}
			if _, err := tbl.Put(keys[c], vals[c][0]); err != nil {
				b.Fatalf("seed put: %v", err)
			}
		}
		before := tbl.Stats()
		totalOps := max(b.N, clients)
		perClient := (totalOps + clients - 1) / clients
		var startBarrier, done sync.WaitGroup
		ready := make(chan struct{})
		startBarrier.Add(clients)
		done.Add(clients)
		var errOnce sync.Once
		var firstErr error
		var completed atomic.Uint64
		b.ResetTimer()
		started := time.Now()
		for c := 0; c < clients; c++ {
			go func(id int) {
				defer done.Done()
				k := keys[id]
				v := vals[id]
				startBarrier.Done()
				<-ready
				for i := 0; i < perClient; i++ {
					if _, err := tbl.putPrimaryWithSplit(k, v[i&63]); err != nil {
						errOnce.Do(func() { firstErr = err })
						return
					}
					completed.Add(1)
				}
			}(c)
		}
		startBarrier.Wait()
		started = time.Now()
		close(ready)
		done.Wait()
		elapsed := time.Since(started)
		b.StopTimer()
		if firstErr != nil {
			b.Fatal(firstErr)
		}
		after := tbl.Stats()
		ops := completed.Load()
		syncs := after.JournalStrictSyncs - before.JournalStrictSyncs
		b.ReportMetric(float64(ops)/elapsed.Seconds(), "tx/s")
		b.ReportMetric(float64(syncs)/float64(max(1, ops)), "fsyncs/tx")
		b.ReportMetric(float64(ops)/float64(max(1, syncs)), "writes/fsync")
	})
}

// A group must accept and reject exactly what a lone Put does: rows in either
// format commit together, and a bad row fails alone.
func TestDurableGroupCommitAcceptsTypedRowsLikeSinglePut(t *testing.T) {
	_, tbl, schema := openPureVRT1TestTable(t, false)
	_, solo, _ := openPureVRT1TestTable(t, false)
	defer tbl.Close()
	defer solo.Close()
	typed := func(id int64) []byte {
		row, err := EncodeTypedTupleInto(nil, schema, []TypedValue{
			{Kind: TypedColInt64, Int64: id}, {Kind: TypedColInt64, Int64: id % 3},
			{Kind: TypedColInt64, Int64: id * 7}, {Kind: TypedColText, Text: []byte("body")},
		})
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	corrupt := append(typed(90), 0xff)
	truncated := typed(91)[:typedTupleHeaderBytes+1]
	rows := []struct {
		name  string
		value []byte
		bad   bool
	}{
		{"typed-0", typed(0), false},
		{"typed-1", typed(1), false},
		{"json", []byte(`{"id":2,"grp":2,"val":14,"body":"body"}`), false},
		{"trailing", corrupt, true},
		{"truncated", truncated, true},
		{"bad-json", []byte(`{"id":`), true},
		{"typed-3", typed(3), false},
	}

	errs := make([]error, len(rows))
	var wg sync.WaitGroup
	// Holding the writer makes every Put join one group.
	tbl.writer.Lock()
	for i := range rows {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = tbl.Put([]byte(rows[i].name), rows[i].value)
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for int(tbl.mutationCombiner.queueLen.Load()) != len(rows)-1 {
		if time.Now().After(deadline) {
			tbl.writer.Unlock()
			t.Fatalf("queued %d puts, want %d", tbl.mutationCombiner.queueLen.Load(), len(rows)-1)
		}
		time.Sleep(time.Millisecond)
	}
	tbl.writer.Unlock()
	wg.Wait()

	for i, row := range rows {
		_, soloErr := solo.Put([]byte(row.name), row.value)
		if (soloErr != nil) != row.bad || (errs[i] != nil) != row.bad {
			t.Errorf("%s: group error %v, single error %v, want rejected=%v", row.name, errs[i], soloErr, row.bad)
		}
		found, err := tbl.ContainsKey([]byte(row.name))
		if err != nil || found == row.bad {
			t.Errorf("%s: stored=%v err=%v, want stored=%v", row.name, found, err, !row.bad)
		}
	}
}

func TestValidatePrimaryMutationPayloadTypedRowAllocs(t *testing.T) {
	_, tbl, schema := openPureVRT1TestTable(t, false)
	defer tbl.Close()
	row, err := EncodeTypedTupleInto(nil, schema, []TypedValue{
		{Kind: TypedColInt64, Int64: 1}, {Kind: TypedColInt64, Int64: 1},
		{Kind: TypedColInt64, Int64: 1}, {Kind: TypedColText, Text: []byte("body")},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := &primaryMutationRequest{kind: primaryMutationPut, key: []byte("k"), value: row}
	if n := alloctest.PerRun(100, func() {
		if err := tbl.validatePrimaryMutationPayload(request); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("validation allocated %v times, want 0", n)
	}
}

func TestGroupCommitEWMAFullSyncAdaptationAndCacheLineIsolation(t *testing.T) {
	// Verify sharp upward step reacts faster (alpha = 1/4) than steady state (1/8)
	// and F_FULLFSYNC windows adapt to observed barrier duration.
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsyncWritethrough); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	var ewma syncDurationEWMA
	if got := adaptiveFullSyncWait(ewma.load()); got != groupCommitBurstWait {
		t.Fatalf("cold full-sync wait = %v, want %v", got, groupCommitBurstWait)
	}
	if got := adaptiveSyncHold(pageio.WALSyncFsyncWritethrough, ewma.load(), false); got != groupCommitBurstHold {
		t.Fatalf("cold full-sync hold = %v, want %v", got, groupCommitBurstHold)
	}
	ewma.record(200 * time.Microsecond)
	ewma.record(1000 * time.Microsecond) // 5x jump -> alpha=1/4 -> 400us
	if got := time.Duration(ewma.load()); got != 400*time.Microsecond {
		t.Fatalf("sharp upward step ewma = %v, want 400us", got)
	}
	fastFullWait := adaptiveFullSyncWait(int64(480 * time.Microsecond))
	slowFullWait := adaptiveFullSyncWait(int64(4 * time.Millisecond))
	if fastFullWait != 80*time.Microsecond || slowFullWait != groupCommitBurstWait {
		t.Fatalf("adaptiveFullSyncWait: fast=%v slow=%v", fastFullWait, slowFullWait)
	}
	fastFullHold := adaptiveSyncHold(pageio.WALSyncFsyncWritethrough, int64(500*time.Microsecond), false)
	slowFullHold := adaptiveSyncHold(pageio.WALSyncFsyncWritethrough, int64(4*time.Millisecond), false)
	if fastFullHold != 100*time.Microsecond || slowFullHold != groupCommitBurstHold {
		t.Fatalf("adaptiveSyncHold full: fast=%v slow=%v", fastFullHold, slowFullHold)
	}

	// Verify linearizable concurrent mode switches produce zero torn reads.
	var modeEWMA syncDurationEWMA
	var wg sync.WaitGroup
	done := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 2000 {
			modeEWMA.recordForMode(pageio.WALSyncFsync, 25*time.Microsecond)
			modeEWMA.recordForMode(pageio.WALSyncFsyncWritethrough, 3*time.Millisecond)
		}
		close(done)
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				if v := modeEWMA.loadForMode(pageio.WALSyncFsync); v != 0 && v != int64(25*time.Microsecond) {
					t.Errorf("torn fsync ewma sample: %d", v)
					return
				}
				if v := modeEWMA.loadForMode(pageio.WALSyncFsyncWritethrough); v != 0 && v != int64(3*time.Millisecond) {
					t.Errorf("torn full-sync ewma sample: %d", v)
					return
				}
			}
		}
	}()
	wg.Wait()

	// Verify cache-line isolation across hot fields in combiner and walRing.
	assertSeparated := func(name string, typ reflect.Type, a, b string) {
		fa, ok := typ.FieldByName(a)
		if !ok {
			t.Fatalf("%s missing field %s", name, a)
		}
		fb, ok := typ.FieldByName(b)
		if !ok {
			t.Fatalf("%s missing field %s", name, b)
		}
		if fb.Offset-fa.Offset < combinerCacheLineBytes {
			t.Fatalf("%s.%s (%d) and %s (%d) share cache line (<%d)", name, a, fa.Offset, b, fb.Offset, combinerCacheLineBytes)
		}
	}
	combType := reflect.TypeOf(primaryMutationCombiner{})
	assertSeparated("primaryMutationCombiner", combType, "cond", "closedFlag")
	assertSeparated("primaryMutationCombiner", combType, "lastBatchSize", "queueLen")
	assertSeparated("primaryMutationCombiner", combType, "syncEWMA", "mu")
	assertSeparated("primaryMutationCombiner", combType, "closed", "group")

	ringType := reflect.TypeOf(walRing{})
	assertSeparated("walRing", ringType, "freeMask", "leaderState")
	assertSeparated("walRing", ringType, "lastBatchSize", "queueLen")
	assertSeparated("walRing", ringType, "syncEWMA", "mu")
}

func TestGroupCommitErrBatchTooLargePreservesSameKeyFIFO(t *testing.T) {
	opts := syncPrimaryJournalTestOptions()
	opts.MaxKeyBytes = 16
	opts.InlineValueBytes = 128
	opts.MaxDocumentBytes = 128
	opts.MaxBatchDocuments = 2
	opts.MaxBatchBytes = 160 // holds one max doc (128) + all batch keys (2*16)
	tbl, path := openSyncGroupCommitTable(t, opts)

	key := []byte("shared")
	// req0 consumes 105 bytes of the 160-byte batch budget.
	// req1 adds 86 bytes (191 > 160 -> ErrBatchTooLarge), while req2 adds only
	// 17 bytes (122 <= 160). Before the fix, req2 bypassed req1 inside the
	// batch and req1 overwrote it afterward, leaving oldVal instead of small.
	filler := fmt.Appendf(nil, `{"f":"%s"}`, bytes.Repeat([]byte("a"), 92))
	oldVal := fmt.Appendf(nil, `{"v":"old","p":"%s"}`, bytes.Repeat([]byte("x"), 62))
	small := []byte(`{"v":"new"}`)

	reqs := []*primaryMutationRequest{
		acquirePrimaryMutationRequestBorrowed(primaryMutationPut, []byte("other"), filler),
		acquirePrimaryMutationRequestBorrowed(primaryMutationPut, key, oldVal),
		acquirePrimaryMutationRequestBorrowed(primaryMutationPut, key, small),
	}
	defer func() {
		for _, r := range reqs {
			releasePrimaryMutationRequest(r)
		}
	}()

	tbl.writer.Lock()
	needsDirect := tbl.applyPrimaryMutationGroupLocked(reqs)
	tbl.writer.Unlock()
	if !needsDirect {
		t.Fatal("expected ErrBatchTooLarge to defer to direct path")
	}
	for _, r := range reqs {
		if r.needsDirect {
			r.needsDirect = false
			tbl.applyPrimaryMutationDirect(r)
		}
		if r.err != nil {
			t.Fatalf("req err=%v", r.err)
		}
	}
	if !reqs[1].created || reqs[2].created {
		t.Fatalf("created flags = (%v, %v), want (true, false)", reqs[1].created, reqs[2].created)
	}

	got, found, err := tbl.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, small) {
		t.Fatalf("live %q = %q (found=%v, err=%v), want %q", key, got, found, err, small)
	}

	if err := tbl.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	rfile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rfile.Close() }()
	reopened, err := Open(rfile, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	got, found, err = reopened.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, small) {
		t.Fatalf("reopened %q = %q (found=%v, err=%v), want %q", key, got, found, err, small)
	}
}
