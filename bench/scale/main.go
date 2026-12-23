// Command scale is a reproducible out-of-RAM throughput, tail-latency,
// memory, GC, and FD-leak benchmark/soak harness for store/durable.
package main

import (
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/store/durable"
)

type config struct {
	rows         int
	cacheMB      int
	writers      int
	duration     time.Duration
	fsync        bool
	payloadBytes int
	batchSize    int
	seed         uint64
	dir          string
	ops          int
}

func main() {
	var cfg config
	flag.IntVar(&cfg.rows, "rows", 100_000, "number of rows in the working set")
	flag.IntVar(&cfg.cacheMB, "cache-mb", 8, "configured Table ResidentBytes budget in MiB")
	flag.IntVar(&cfg.writers, "writers", 1, "number of concurrent read/write workers")
	flag.DurationVar(&cfg.duration, "duration", 0, "optional soak duration (e.g. 10m, 72h); 0 runs fixed -ops")
	flag.BoolVar(&cfg.fsync, "fsync", false, "use DurabilitySync instead of DurabilityBufferedVisible")
	flag.IntVar(&cfg.payloadBytes, "payload-bytes", 512, "incompressible JSON payload bytes per row")
	flag.IntVar(&cfg.batchSize, "batch-size", 64, "rows per seed WriteBatch")
	flag.Uint64Var(&cfg.seed, "seed", 42, "deterministic PRNG seed")
	flag.StringVar(&cfg.dir, "dir", "", "optional data directory (auto-created temp dir removed on exit if empty)")
	flag.IntVar(&cfg.ops, "ops", 20_000, "mixed read/update operations when -duration=0")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "scale: %v\n", err)
		os.Exit(1)
	}
}

func run(cfg config) error {
	if cfg.rows < 1 || cfg.cacheMB < 1 || cfg.writers < 1 || cfg.payloadBytes < 16 || cfg.batchSize < 1 {
		return fmt.Errorf("invalid flags: rows=%d cache-mb=%d writers=%d payload-bytes=%d batch-size=%d",
			cfg.rows, cfg.cacheMB, cfg.writers, cfg.payloadBytes, cfg.batchSize)
	}

	dir := cfg.dir
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "vibedb-scale-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(dir, "scale.vdb")

	durability := durable.DurabilityBufferedVisible
	if cfg.fsync {
		durability = durable.DurabilitySync
	}
	maxDoc := cfg.payloadBytes + 128
	if maxDoc < 1024 {
		maxDoc = 1024
	}
	cacheBytes := int64(cfg.cacheMB) << 20
	opts := durable.Options{
		ResidentBytes:     cacheBytes,
		MaxKeyBytes:       32,
		MaxDocumentBytes:  maxDoc,
		MaxBatchDocuments: cfg.batchSize,
		Durability:        durability,
	}

	fdBefore := openFDCount()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	tbl, err := durable.Create(f, opts)
	if err != nil {
		_ = f.Close()
		return err
	}

	// Seed dataset sequentially using caller-owned scratch.
	seedStart := time.Now()
	var docBuf, keyBuf []byte
	for start := 0; start < cfg.rows; start += cfg.batchSize {
		end := start + cfg.batchSize
		if end > cfg.rows {
			end = cfg.rows
		}
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				keyBuf = formatKey(keyBuf[:0], uint64(i))
				docBuf = makeDoc(docBuf[:0], uint64(i), 1, cfg.payloadBytes, cfg.seed)
				if err := b.Put(keyBuf, docBuf); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = tbl.Close()
			return fmt.Errorf("seed batch %d: %w", start, err)
		}
	}
	if err := tbl.Flush(); err != nil {
		_ = tbl.Close()
		return fmt.Errorf("seed flush: %w", err)
	}
	seedElapsed := time.Since(seedStart)

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	// Mixed workload: 70% point reads, 30% updates.
	const maxLatSamples = 100_000
	var doneOps atomic.Int64
	var readOps atomic.Int64
	var writeOps atomic.Int64
	var firstErr atomic.Pointer[error]
	deadline := time.Time{}
	if cfg.duration > 0 {
		deadline = time.Now().Add(cfg.duration)
	}
	perWorkerOps := (cfg.ops + cfg.writers - 1) / cfg.writers

	latMu := sync.Mutex{}
	latencies := make([]int64, 0, min(cfg.ops, maxLatSamples))

	runStart := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < cfg.writers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := cfg.seed ^ uint64(workerID+1)*0x9e3779b97f4a7c15
			var wk, wv, wgot []byte
			localLat := make([]int64, 0, 4096)
			for i := 0; ; i++ {
				if firstErr.Load() != nil {
					break
				}
				if cfg.duration > 0 {
					if i&255 == 0 && time.Now().After(deadline) {
						break
					}
				} else if i >= perWorkerOps {
					break
				}
				rng = nextRand(rng)
				id := rng % uint64(cfg.rows)
				wk = formatKey(wk[:0], id)
				isWrite := (rng>>32)%10 < 3
				t0 := time.Now()
				var err error
				if isWrite {
					wv = makeDoc(wv[:0], id, uint64(i+2), cfg.payloadBytes, cfg.seed)
					_, err = tbl.Put(wk, wv)
					writeOps.Add(1)
				} else {
					wgot, _, err = tbl.AppendRaw(wgot[:0], wk)
					readOps.Add(1)
				}
				ns := time.Since(t0).Nanoseconds()
				if err != nil {
					e := err
					firstErr.CompareAndSwap(nil, &e)
					break
				}
				doneOps.Add(1)
				if len(localLat) < cap(localLat) {
					localLat = append(localLat, ns)
				}
			}
			latMu.Lock()
			if len(latencies) < maxLatSamples {
				take := len(localLat)
				if rem := maxLatSamples - len(latencies); rem < take {
					take = rem
				}
				latencies = append(latencies, localLat[:take]...)
			}
			latMu.Unlock()
		}(w)
	}
	wg.Wait()
	runElapsed := time.Since(runStart)

	if errPtr := firstErr.Load(); errPtr != nil {
		_ = tbl.Close()
		return *errPtr
	}
	if err := tbl.Flush(); err != nil {
		_ = tbl.Close()
		return fmt.Errorf("final flush: %w", err)
	}

	st := tbl.Stats()
	if err := tbl.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}

	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	diskBytes := fi.Size()

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	fdAfter := openFDCount()

	p50, p95, p99 := percentiles(latencies)
	gcPauseP99 := gcPausePercentile99(&memAfter)
	totalOps := doneOps.Load()
	opsPerSec := float64(totalOps) / runElapsed.Seconds()
	hitDenom := st.CacheHits + st.CacheMisses
	hitRate := 0.0
	if hitDenom > 0 {
		hitRate = float64(st.CacheHits) * 100.0 / float64(hitDenom)
	}
	rssMB := peakRSSMiB()
	fdDelta := -1
	if fdBefore >= 0 && fdAfter >= 0 {
		fdDelta = fdAfter - fdBefore
	}

	fmt.Printf("rows=%d cache_mb=%d writers=%d fsync=%v payload_bytes=%d seed_s=%.2f run_s=%.2f\n",
		cfg.rows, cfg.cacheMB, cfg.writers, cfg.fsync, cfg.payloadBytes, seedElapsed.Seconds(), runElapsed.Seconds())
	fmt.Printf("disk_bytes=%d disk_b_per_row=%.2f disk_to_cache=%.2fx\n",
		diskBytes, float64(diskBytes)/float64(cfg.rows), float64(diskBytes)/float64(cacheBytes))
	fmt.Printf("ops=%d reads=%d writes=%d ops_per_sec=%.0f p50_us=%.2f p95_us=%.2f p99_us=%.2f\n",
		totalOps, readOps.Load(), writeOps.Load(), opsPerSec,
		float64(p50)/1000.0, float64(p95)/1000.0, float64(p99)/1000.0)
	fmt.Printf("cache_hits=%d cache_misses=%d cache_hit_pct=%.2f evictions=%d\n",
		st.CacheHits, st.CacheMisses, hitRate, st.Evictions)
	fmt.Printf("peak_rss_mb=%.2f heap_alloc_before_mb=%.2f heap_alloc_after_mb=%.2f heap_inuse_mb=%.2f gc_cycles=%d gc_pause_p99_us=%.2f fd_delta=%d\n",
		rssMB, float64(memBefore.HeapAlloc)/(1<<20), float64(memAfter.HeapAlloc)/(1<<20),
		float64(memAfter.HeapInuse)/(1<<20), memAfter.NumGC-memBefore.NumGC,
		float64(gcPauseP99)/1000.0, fdDelta)
	return nil
}

func nextRand(s uint64) uint64 {
	s += 0x9e3779b97f4a7c15
	z := s
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func formatKey(dst []byte, id uint64) []byte {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], id)
	var hx [16]byte
	hex.Encode(hx[:], raw[:])
	dst = append(dst, 'k')
	return append(dst, hx[:]...)
}

func makeDoc(dst []byte, id, version uint64, payloadBytes int, seed uint64) []byte {
	dst = append(dst, `{"id":"`...)
	dst = formatKey(dst, id)
	dst = append(dst, `","p":"`...)
	const alphabet = " !#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_`abcdefghijklmnopqrstuvwxyz{|}"
	state := seed ^ id*0x9e3779b97f4a7c15 ^ version*0xbf58476d1ce4e5b9
	var raw [8]byte
	for written := 0; written < payloadBytes; {
		state = nextRand(state)
		binary.LittleEndian.PutUint64(raw[:], state)
		for j := 0; j < 8 && written < payloadBytes; j++ {
			dst = append(dst, alphabet[int(raw[j])%len(alphabet)])
			written++
		}
	}
	dst = append(dst, `","v":`...)
	dst = appendUint(dst, version)
	return append(dst, '}')
}

func appendUint(dst []byte, v uint64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, buf[i:]...)
}

func percentiles(samples []int64) (p50, p95, p99 int64) {
	if len(samples) == 0 {
		return 0, 0, 0
	}
	slices.Sort(samples)
	n := len(samples)
	return samples[(n-1)*50/100], samples[(n-1)*95/100], samples[(n-1)*99/100]
}

func gcPausePercentile99(m *runtime.MemStats) uint64 {
	n := int(m.NumGC)
	if n == 0 {
		return 0
	}
	if n > len(m.PauseNs) {
		n = len(m.PauseNs)
	}
	pauses := make([]uint64, n)
	for i := 0; i < n; i++ {
		pauses[i] = m.PauseNs[i]
	}
	slices.Sort(pauses)
	return pauses[(n-1)*99/100]
}

func openFDCount() int {
	for _, p := range []string{"/proc/self/fd", "/dev/fd"} {
		entries, err := os.ReadDir(p)
		if err == nil {
			return len(entries)
		}
	}
	return -1
}

func peakRSSMiB() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return -1
	}
	// macOS reports Maxrss in bytes; Linux reports KiB.
	if runtime.GOOS == "darwin" {
		return float64(ru.Maxrss) / (1 << 20)
	}
	return float64(ru.Maxrss) / 1024.0
}
