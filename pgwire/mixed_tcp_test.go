package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/pkg/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibemem/memlife"
)

// Each worker owns a physical PGv3 connection and a disjoint range of
// the seeded table. Keep the expected state independent of the database.
type mixedTCPWorker struct {
	c      *rawPGClient
	first  int
	values []uint64
	seq    int
	buf    [96]byte
	err    error
}

func newMixedTCPWorkers(tb testing.TB, count int) []mixedTCPWorker {
	tb.Helper()
	// A closed database returns mappings to the process pools. Compare
	// with those idle reservations drained on both sides of shutdown.
	drain := func() {
		if err := sqldriver.DrainSpillAddressPool(); err != nil {
			tb.Error(err)
		}
		if err := storeio.DrainPooledArenas(); err != nil {
			tb.Error(err)
		}
	}
	drain()
	initial := memlife.Snapshot()
	tb.Cleanup(func() {
		drain()
		memlife.AssertDeltaZero(tb, initial, memlife.TagStoreMem, memlife.TagStoreIOArena, memlife.TagSpill, memlife.TagScratchLease)
	})
	addr, stop := setupSub15usServer(tb, Options{DefaultTypedResults: true})
	tb.Cleanup(stop)
	workers := make([]mixedTCPWorker, count)
	for i := range workers {
		w := &workers[i]
		w.c = dialRawPG(tb, addr)
		tb.Cleanup(func() {
			if err := w.c.Close(); err != nil {
				tb.Error(err)
			}
		})
		// The long fixed-count benchmark can exceed ten minutes. Keep a
		// finite deadline for stuck connections without timing each request.
		if err := w.c.conn.SetDeadline(time.Now().Add(time.Hour)); err != nil {
			tb.Fatal(err)
		}
		// Even when count doesn't divide 1,000, exercise every seeded key.
		start, end := i*1000/count, (i+1)*1000/count
		w.values = make([]uint64, end-start)
		w.first = start + 1
		for j := range w.values {
			w.values[j] = uint64(((w.first+j-1)*73 + 19) % 10000)
		}
		req := appendPGMsg(nil, 'P', parseMsg("r", "SELECT val FROM items WHERE id = $1", 20))
		req = appendPGMsg(req, 'P', parseMsg("w", "UPDATE items SET val = $1 WHERE id = $2", 20, 20))
		req = appendPGMsg(req, 'S', nil)
		if _, err := w.c.conn.Write(req); err != nil {
			tb.Fatal(err)
		}
		w.c.readUntilReady(tb)
	}
	return workers
}

// One operation includes a complete Bind/Execute/Sync and all responses.
// The read immediately following each update checks read-your-writes.
func (w *mixedTCPWorker) step() error {
	i := w.seq
	w.seq++
	index := (i/5*73 + max(0, i%5-1)*97) % len(w.values)
	write := i%5 == 0
	var key, val [8]byte
	binary.BigEndian.PutUint64(key[:], uint64(w.first+index))
	formats := [1]int16{1}
	var req []byte
	if write {
		w.values[index] = 1<<32 + uint64(i)
		binary.BigEndian.PutUint64(val[:], w.values[index])
		req = encodeTestBind(w.buf[:0], "", "w", formats[:], [][]byte{val[:], key[:]}, nil)
	} else {
		req = encodeTestBind(w.buf[:0], "", "r", formats[:], [][]byte{key[:]}, formats[:])
	}
	req = encodeTestExecute(req, "", 0)
	req = appendPGMsg(req, 'S', nil)
	if n, err := w.c.conn.Write(req); err != nil {
		return err
	} else if n != len(req) {
		return io.ErrShortWrite
	}
	tags := "2DCZ"
	if write {
		tags = "2CZ"
	}
	for j := range len(tags) {
		tag, body, err := w.c.readFrame()
		if err != nil {
			return err
		}
		if tag != tags[j] {
			return fmt.Errorf("operation %d expected %c, got %c %q", i, tags[j], tag, body)
		}
		switch tag {
		case '2':
			if len(body) != 0 {
				return fmt.Errorf("bad BindComplete %x", body)
			}
		case 'D':
			if len(body) != 14 || binary.BigEndian.Uint16(body) != 1 ||
				binary.BigEndian.Uint32(body[2:]) != 8 ||
				binary.BigEndian.Uint64(body[6:]) != w.values[index] {
				return fmt.Errorf("key %d expected %d, got %x", w.first+index, w.values[index], body)
			}
		case 'C':
			if write && string(body) != "UPDATE 1\x00" || !write && string(body) != "SELECT 1\x00" {
				return fmt.Errorf("bad command %q", body)
			}
		case 'Z':
			if string(body) != "I" {
				return fmt.Errorf("bad transaction status %q", body)
			}
		}
	}
	return nil
}

func (w *mixedTCPWorker) run(n int) {
	for range n {
		if err := w.step(); err != nil {
			w.err = err
			return
		}
	}
}

// Give each worker its own goroutine before timing. The measured interval
// includes both ends of each TCP exchange and concurrent database work.
func runMixedTCP(tb testing.TB, workers []mixedTCPWorker, n int, start, stop func()) {
	tb.Helper()
	var ready, gate, done sync.WaitGroup
	ready.Add(len(workers))
	gate.Add(1)
	for i := range workers {
		done.Go(func() {
			ready.Done()
			gate.Wait()
			workers[i].run((n + len(workers) - 1 - i) / len(workers))
		})
	}
	ready.Wait()
	start()
	gate.Done()
	done.Wait()
	stop()
	for i := range workers {
		if err := workers[i].err; err != nil {
			tb.Fatalf("client %d: %v", i, err)
		}
	}
}

func TestMixedPGWireTCP(t *testing.T) {
	// Memory counters and idle mappings are process-wide. Other server
	// tests can still be releasing their resources after returning.
	const child = "VIBEDB_MIXED_TCP_CHILD"
	if os.Getenv(child) != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMixedPGWireTCP$")
		cmd.Env = append(os.Environ(), child+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated TCP test: %v\n%s", err, out)
		}
		return
	}
	for _, clients := range []int{4, 32, 128} {
		t.Run(fmt.Sprintf("Clients%d", clients), func(t *testing.T) {
			workers := newMixedTCPWorkers(t, clients)
			runMixedTCP(t, workers, 23*clients, func() {}, func() {})
			// Start at another point in the cycle and split a partial
			// round across clients, as the benchmark does during ramp-up.
			runMixedTCP(t, workers, 77*clients+1, func() {}, func() {})
		})
	}
}

func BenchmarkMixedPGWireTCP(b *testing.B) {
	for _, clients := range []int{1, 4, 32, 128} {
		b.Run(fmt.Sprintf("Clients%d", clients), func(b *testing.B) {
			workers := newMixedTCPWorkers(b, clients)
			runMixedTCP(b, workers, 500*clients, func() {}, func() {})
			var before, after runtime.MemStats
			var start, end memlife.Stats
			b.ReportAllocs()
			runMixedTCP(b, workers, b.N, func() {
				start = memlife.Snapshot()
				runtime.ReadMemStats(&before)
				b.ResetTimer()
			}, func() {
				b.StopTimer()
				runtime.ReadMemStats(&after)
				end = memlife.Snapshot()
			})
			b.ReportMetric(float64(end.TotalAllocs-start.TotalAllocs), "tracked-allocs")
			b.ReportMetric(float64(end.TotalFrees-start.TotalFrees), "tracked-frees")
			b.ReportMetric(float64(int64(end.TotalLiveBytes)-int64(start.TotalLiveBytes)), "tracked-live-B-delta")
			b.ReportMetric(float64(after.Mallocs-before.Mallocs), "heap-allocs")
			b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "heap-B")
			b.ReportMetric(float64(after.NumGC-before.NumGC), "gc-cycles")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "statements/s")
		})
	}
}

// Take profiles in a separate process. Forced collections flush the Go
// profile counters and never run in the throughput benchmark.
func TestMixedPGWireProfile(t *testing.T) {
	prefix := os.Getenv("VIBEDB_PGWIRE_PROFILE")
	if prefix == "" {
		t.Skip("set VIBEDB_PGWIRE_PROFILE to a profile output prefix")
	}
	capture := func(t *testing.T, name string) {
		runtime.GC()
		f, err := os.Create(prefix + name)
		if err != nil {
			t.Fatal(err)
		}
		err = pprof.WriteHeapProfile(f)
		if closeErr := f.Close(); err != nil || closeErr != nil {
			t.Fatalf("profile: %v close: %v", err, closeErr)
		}
	}
	count := func(key string, fallback, minimum int) int {
		raw := os.Getenv(key)
		if raw == "" {
			return fallback
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < minimum {
			t.Fatalf("invalid %s %q", key, raw)
		}
		return n
	}
	n := count("VIBEDB_PGWIRE_PROFILE_STATEMENTS", 10000, 1)
	warmup := count("VIBEDB_PGWIRE_PROFILE_WARMUP", 0, 0)
	for _, clients := range []int{1, 4, 32, 128} {
		name := fmt.Sprintf("Clients%d", clients)
		t.Run(name, func(t *testing.T) {
			workers := newMixedTCPWorkers(t, clients)
			runMixedTCP(t, workers, 500*clients, func() {}, func() {})
			// Keep the same sessions and database across both windows.
			// The second delta distinguishes first use from recurring growth.
			if warmup > 0 {
				runMixedTCP(t, workers, warmup, func() {}, func() {})
			}
			capture(t, "."+name+".start")
			runMixedTCP(t, workers, n, func() {}, func() {})
			capture(t, "."+name+".middle")
			runMixedTCP(t, workers, n, func() {}, func() {})
			capture(t, "."+name+".end")
		})
	}
}
