package durable

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/store"
)

func setTestWALSyncFsync(t testing.TB) {
	t.Helper()
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })
}

func openTestSyncTable(t testing.TB, path string, create bool) (*Table, *os.File) {
	t.Helper()
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	var tbl *Table
	if create {
		tbl, err = Create(f, Options{Durability: DurabilitySync})
	} else {
		tbl, err = Open(f, Options{Durability: DurabilitySync})
	}
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	return tbl, f
}

func TestPutIfAbsentConcurrentGroupCommitAndReopen(t *testing.T) {
	setTestWALSyncFsync(t)
	path := filepath.Join(t.TempDir(), "pia.db")
	tbl, f := openTestSyncTable(t, path, true)

	const (
		workers  = 16
		numKeys  = 256
		rounds   = 4
		totalOps = workers * rounds
	)
	var createdTotal atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			var key [8]byte
			var val [96]byte
			for r := range rounds {
				for k := range numKeys {
					id := uint64(k + 1)
					binary.BigEndian.PutUint64(key[:], id)
					doc := fmt.Appendf(val[:0], `{"id":%d,"r":%d,"w":%d}`, id, r, w)
					created, err := tbl.PutIfAbsent(key[:], doc)
					if err != nil {
						t.Errorf("PutIfAbsent(id=%d): %v", id, err)
						return
					}
					if created {
						createdTotal.Add(1)
					}
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	if got := createdTotal.Load(); got != numKeys {
		t.Fatalf("created = %d, want exactly %d (out of %d ops)", got, numKeys, totalOps*numKeys)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	reopened, rf := openTestSyncTable(t, path, false)
	defer func() {
		_ = reopened.Close()
		_ = rf.Close()
	}()
	for k := range numKeys {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(k+1))
		present, err := reopened.ContainsKey(key[:])
		if err != nil || !present {
			t.Fatalf("after reopen key %d: present=%v err=%v", k+1, present, err)
		}
	}
}

func TestUpdateJSONIntFieldDirectGroupCommitAndHotKey(t *testing.T) {
	setTestWALSyncFsync(t)
	path := filepath.Join(t.TempDir(), "fd_gc.db")
	tbl, f := openTestSyncTable(t, path, true)

	const numRows = 512
	var kbuf [8]byte
	var vbuf [128]byte
	for start := 1; start <= numRows; start += 64 {
		end := min(numRows, start+63)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i <= end; i++ {
				binary.BigEndian.PutUint64(kbuf[:], uint64(i))
				doc := fmt.Appendf(vbuf[:0], `{"body":"row %d","grp":%d,"id":%d,"val":%d}`, i, i%32, i, 100)
				if err := b.Put(kbuf[:], doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tbl.CreateIndex(store.IndexDefinition{Name: "grp_idx", Paths: []string{"/grp"}}); err != nil {
		t.Fatal(err)
	}

	fieldKey := []byte(`"val":`)
	// 1. Hot-key coalescing: 64 goroutines x 20 increments on id=1.
	const (
		hotWorkers = 64
		hotIters   = 20
	)
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for range hotWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			var lk [8]byte
			binary.BigEndian.PutUint64(lk[:], 1)
			for range hotIters {
				h, upd, err := tbl.UpdateJSONIntFieldDirect(lk[:], fieldKey, FieldDeltaAddInt64, 1)
				if err != nil {
					t.Errorf("hot UpdateJSONIntFieldDirect: %v", err)
					return
				}
				if !h || !upd {
					h, upd, err = tbl.UpdateJSONIntFieldDirect(lk[:], fieldKey, FieldDeltaAddInt64, 1)
					if err != nil || !h || !upd {
						t.Errorf("hot retry: h=%v upd=%v err=%v", h, upd, err)
						return
					}
				}
			}
		}()
	}
	close(gate)
	wg.Wait()

	// 2. Random concurrent updates across rows 2..numRows + missing row.
	const (
		randWorkers = 16
		randIters   = 50
	)
	var expected [numRows + 1]atomic.Int64
	expected[1].Store(100 + hotWorkers*hotIters)
	for i := 2; i <= numRows; i++ {
		expected[i].Store(100)
	}
	gate = make(chan struct{})
	for w := range randWorkers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-gate
			var lk [8]byte
			for i := range randIters {
				id := ((w*37 + i*13) % (numRows - 1)) + 2
				binary.BigEndian.PutUint64(lk[:], uint64(id))
				h, upd, err := tbl.UpdateJSONIntFieldDirect(lk[:], fieldKey, FieldDeltaAddInt64, 3)
				if err != nil {
					t.Errorf("rand id=%d: %v", id, err)
					return
				}
				if h && upd {
					expected[id].Add(3)
				}
			}
			binary.BigEndian.PutUint64(lk[:], 999999)
			h, upd, err := tbl.UpdateJSONIntFieldDirect(lk[:], fieldKey, FieldDeltaAddInt64, 1)
			if err != nil || (h && upd) {
				t.Errorf("missing key: h=%v upd=%v err=%v", h, upd, err)
			}
		}(w)
	}
	close(gate)
	wg.Wait()

	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	reopened, rf := openTestSyncTable(t, path, false)
	defer func() {
		_ = reopened.Close()
		_ = rf.Close()
	}()
	var raw []byte
	for i := 1; i <= numRows; i++ {
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		var found bool
		var err error
		raw, found, err = reopened.AppendRaw(raw[:0], kbuf[:])
		if err != nil || !found {
			t.Fatalf("row %d after reopen: found=%v err=%v", i, found, err)
		}
		var doc struct {
			Val int64 `json:"val"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("row %d json: %v", i, err)
		}
		if doc.Val != expected[i].Load() {
			t.Fatalf("row %d val = %d, want %d", i, doc.Val, expected[i].Load())
		}
	}
}

func TestUpdateJSONIntFieldDirectLargeUnindexedFold(t *testing.T) {
	setTestWALSyncFsync(t)
	path := filepath.Join(t.TempDir(), "fd_large.db")
	tbl, f := openTestSyncTable(t, path, true)

	// Unindexed table with 1,000 rows forces compact leaves with >256 rows.
	const numRows = 1000
	var kbuf [8]byte
	var vbuf [128]byte
	for start := 1; start <= numRows; start += 64 {
		end := min(numRows, start+63)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i <= end; i++ {
				binary.BigEndian.PutUint64(kbuf[:], uint64(i))
				doc := fmt.Appendf(vbuf[:0], `{"body":"item payload %d","grp":%d,"id":%d,"val":%d}`, i, i%200, i, i)
				if err := b.Put(kbuf[:], doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	fieldKey := []byte(`"val":`)
	var expected [numRows + 1]int64
	for i := 1; i <= numRows; i++ {
		expected[i] = int64(i)
	}
	for i := 1; i <= numRows; i++ {
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		h, upd, err := tbl.UpdateJSONIntFieldDirect(kbuf[:], fieldKey, FieldDeltaAddInt64, 1)
		if err != nil {
			t.Fatalf("update row %d: %v", i, err)
		}
		if h && upd {
			expected[i]++
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatalf("Flush after large unindexed field deltas: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	reopened, rf := openTestSyncTable(t, path, false)
	defer func() {
		_ = reopened.Close()
		_ = rf.Close()
	}()
	var raw []byte
	for i := 1; i <= numRows; i++ {
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		var found bool
		var err error
		raw, found, err = reopened.AppendRaw(raw[:0], kbuf[:])
		if err != nil || !found {
			t.Fatalf("row %d after reopen: found=%v err=%v", i, found, err)
		}
		var doc struct {
			Val int64 `json:"val"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("row %d json: %v", i, err)
		}
		if doc.Val != expected[i] {
			t.Fatalf("row %d val = %d, want %d", i, doc.Val, expected[i])
		}
	}
}

func TestFieldDeltaBatchBatonHandoff16cPipe16(t *testing.T) {
	setTestWALSyncFsync(t)
	path := filepath.Join(t.TempDir(), "fd_baton_16c.db")
	tbl, f := openTestSyncTable(t, path, true)
	defer func() {
		_ = tbl.Close()
		_ = f.Close()
	}()

	const (
		conns   = 16
		batches = 10
		pipe    = 16
		numRows = conns * pipe
	)
	var kbuf [8]byte
	for start := 1; start <= numRows; start += 32 {
		end := min(start+31, numRows)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i <= end; i++ {
				binary.BigEndian.PutUint64(kbuf[:], uint64(i))
				doc := fmt.Sprintf(`{"body":"r%d","grp":%d,"id":%d,"val":0}`, i, (i%8)+1, i)
				if err := b.Put(kbuf[:], []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	fieldKey := []byte(`"val":`)
	var wg sync.WaitGroup
	errs := make(chan error, conns)
	start := make(chan struct{})
	for c := range conns {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			keys := make([][8]byte, pipe)
			ops := make([]FieldDeltaBatchOp, pipe)
			for i := range pipe {
				id := uint64(worker*pipe + i + 1)
				binary.BigEndian.PutUint64(keys[i][:], id)
				ops[i] = FieldDeltaBatchOp{
					Key:      keys[i][:],
					FieldKey: fieldKey,
					Op:       FieldDeltaAddInt64,
					Operand:  1,
				}
			}
			<-start
			for range batches {
				if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
					errs <- err
					return
				}
				for i := range ops {
					if !ops[i].Handled || !ops[i].Updated || ops[i].Err != nil {
						errs <- fmt.Errorf("worker %d op %d: handled=%v updated=%v err=%v",
							worker, i, ops[i].Handled, ops[i].Updated, ops[i].Err)
						return
					}
				}
			}
		}(c)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	var raw []byte
	for i := 1; i <= numRows; i++ {
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		var found bool
		var err error
		raw, found, err = tbl.AppendRaw(raw[:0], kbuf[:])
		if err != nil || !found {
			t.Fatalf("row %d: found=%v err=%v", i, found, err)
		}
		var doc struct {
			Val int64 `json:"val"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("row %d json: %v", i, err)
		}
		if doc.Val != batches {
			t.Fatalf("row %d val = %d, want %d", i, doc.Val, batches)
		}
	}

	// Verify groupCommitBurstHoldForSyncMode distinguishes batch vs single waves.
	if got, want := groupCommitBurstHoldForSyncMode(true), groupCommitBatchHoldFastSync; got != want {
		t.Fatalf("batch hold = %v, want %v", got, want)
	}
	if got, want := groupCommitBurstHoldForSyncMode(false), groupCommitBurstHoldFastSync; got != want {
		t.Fatalf("single hold = %v, want %v", got, want)
	}
}

func BenchmarkFieldDeltaGroupCommit(b *testing.B) {
	setTestWALSyncFsync(b)
	for _, clients := range []int{1, 16, 64, 256} {
		b.Run(fmt.Sprintf("hot_key/clients=%d", clients), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "fd_bench.db")
			tbl, f := openTestSyncTable(b, path, true)
			defer func() {
				_ = tbl.Close()
				_ = f.Close()
			}()
			var kbuf [8]byte
			binary.BigEndian.PutUint64(kbuf[:], 1)
			if _, err := tbl.Put(kbuf[:], []byte(`{"body":"hot","grp":1,"id":1,"val":0}`)); err != nil {
				b.Fatal(err)
			}
			if _, err := tbl.CreateIndex(store.IndexDefinition{Name: "grp_idx", Paths: []string{"/grp"}}); err != nil {
				b.Fatal(err)
			}
			fieldKey := []byte(`"val":`)
			before := tbl.Stats().JournalStrictSyncs
			totalOps := max(b.N, clients*4)
			perClient := (totalOps + clients - 1) / clients
			totalActual := perClient * clients

			var wg sync.WaitGroup
			ready := make(chan struct{})
			b.ResetTimer()
			started := time.Now()
			for range clients {
				wg.Add(1)
				go func() {
					defer wg.Done()
					var lk [8]byte
					binary.BigEndian.PutUint64(lk[:], 1)
					<-ready
					for range perClient {
						_, _, _ = tbl.UpdateJSONIntFieldDirect(lk[:], fieldKey, FieldDeltaAddInt64, 1)
					}
				}()
			}
			close(ready)
			wg.Wait()
			elapsed := time.Since(started)
			b.StopTimer()
			syncs := tbl.Stats().JournalStrictSyncs - before
			b.ReportMetric(float64(totalActual)/elapsed.Seconds(), "ops/s")
			b.ReportMetric(float64(totalActual)/float64(max(1, syncs)), "ops/sync")
		})
	}
}
