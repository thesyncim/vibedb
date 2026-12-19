package durable

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func processCPU() time.Duration {
	var u syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// ingestLetters is a fixed table of pseudo-random letters the generator
// slices values from.
var ingestLetters = func() []byte {
	b := make([]byte, 1<<20)
	x := uint64(0x243f6a8885a308d3)
	for i := range b {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = 'a' + byte(x%26)
	}
	return b
}()

// genIngestSource generates rows [next, end) without allocating: key i is
// 16 decimal digits, and its value is a JSON string of pseudo-random
// letters derived from i, so a rewind regenerates the same bytes.
type genIngestSource struct {
	next, mark, end uint64
	width           int
	key, value      []byte
	bytes           uint64
}

func (g *genIngestSource) Next() ([]byte, []byte, bool, bool, error) {
	if g.next >= g.end {
		return nil, nil, false, false, nil
	}
	i := g.next
	g.next++
	g.key = strconv.AppendUint(g.key[:0], 1e15+i, 10)
	g.value = append(g.value[:0], `{"p":"`...)
	x := (i * 0x9e3779b97f4a7c15) >> 40 % uint64(len(ingestLetters)-g.width)
	g.value = append(g.value, ingestLetters[x:x+uint64(g.width-len(g.value)-2)]...)
	g.value = append(g.value, `"}`...)
	g.bytes += uint64(len(g.key) + len(g.value))
	return g.key, g.value, false, true, nil
}

func (g *genIngestSource) Mark() { g.mark = max(g.next, 1) - 1 }

func (g *genIngestSource) Rewind() error { g.next = g.mark; return nil }

// BenchmarkIngestSorted appends VIBEDB_INGEST_BENCH_MB (default 64) MiB of
// incompressible-ish rows to an existing table in 32 MiB segments, the way
// a spilled commit applies them, and reports throughput, the spread of
// per-segment throughput, and space and write amplification.
func BenchmarkIngestSorted(b *testing.B) {
	totalMB, width := 64, 200
	if n, err := strconv.Atoi(os.Getenv("VIBEDB_INGEST_BENCH_MB")); err == nil && n > 0 {
		totalMB = n
	}
	if n, err := strconv.Atoi(os.Getenv("VIBEDB_INGEST_BENCH_WIDTH")); err == nil && n > 16 {
		width = n
	}
	const segmentBytes = 32 << 20
	chunks := os.Getenv("VIBEDB_INGEST_BENCH_CHUNKS") != ""
	rowBytes := uint64(16 + width)
	rows := uint64(totalMB) << 20 / rowBytes
	b.SetBytes(int64(rows * rowBytes))
	b.ReportAllocs()
	for range b.N {
		b.StopTimer()
		path := filepath.Join(b.TempDir(), "store")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		options := ingestTestOptions()
		options.Durability = DurabilitySync
		coll, err := Create(file, options)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := coll.Put([]byte("0"), []byte(`{"seed":true}`)); err != nil {
			b.Fatal(err)
		}
		deviceBefore := coll.Stats().DeviceBytes
		src := &genIngestSource{end: rows, width: width}
		var rates []float64
		b.StartTimer()
		start, cpuStart := time.Now(), processCPU()
		if err := coll.BeginRedoOwned(); err != nil {
			b.Fatal(err)
		}
		for src.next < rows {
			segStart, before := time.Now(), src.bytes
			src.end = min(rows, src.next+segmentBytes/rowBytes)
			if chunks {
				// The chunk path: 64-row write batches, as before sorted
				// ingest.
				for done := false; !done; {
					err := coll.Update(func(batch *WriteBatch) error {
						for range 64 {
							key, value, _, ok, err := src.Next()
							if err != nil || !ok {
								done = true
								return err
							}
							if err := batch.Put(key, value); err != nil {
								return err
							}
						}
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
				}
			} else if _, err := coll.IngestSorted(src); err != nil {
				b.Fatal(err)
			}
			if err := coll.CheckpointRedoOwned(); err != nil {
				b.Fatal(err)
			}
			rates = append(rates, float64(src.bytes-before)/(1<<20)/time.Since(segStart).Seconds())
		}
		if err := coll.EndRedoOwned(); err != nil {
			b.Fatal(err)
		}
		elapsed, cpu := time.Since(start), processCPU()-cpuStart
		b.StopTimer()
		device := coll.Stats().DeviceBytes - deviceBefore
		if err := coll.Close(); err != nil {
			b.Fatal(err)
		}
		info, err := file.Stat()
		if err != nil {
			b.Fatal(err)
		}
		_ = file.Close()
		logical := float64(src.bytes)
		b.ReportMetric(logical/(1<<20)/elapsed.Seconds(), "MiB/s")
		b.ReportMetric(logical/(1<<20)/cpu.Seconds(), "MiB/cpu-s")
		if len(rates) > 1 {
			rates = rates[:len(rates)-1] // the short final segment
		}
		slices.Sort(rates)
		b.ReportMetric(rates[0], "minseg-MiB/s")
		b.ReportMetric(rates[len(rates)/2], "p50seg-MiB/s")
		b.ReportMetric(float64(device)/logical, "write-amp")
		b.ReportMetric(float64(info.Size())/logical, "space-amp")
		b.StartTimer()
	}
}
