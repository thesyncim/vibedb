package durable

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Match the original formatted input without allocating strings or boxing
// integer arguments in the timed loop.
func benchWriterInput(key, doc []byte, i int64) ([]byte, []byte) {
	keyBuf := append(key, "key-"...)
	for threshold := int64(100000000); threshold > i && threshold > 1; threshold /= 10 {
		keyBuf = append(keyBuf, '0')
	}
	keyBuf = strconv.AppendInt(keyBuf, i, 10)
	value := strconv.AppendInt(append(doc, `{"id":`...), i, 10)
	value = strconv.AppendInt(append(value, `,"name":"row-`...), i, 10)
	value = strconv.AppendInt(append(value, `","score":`...), i%97, 10)
	value = append(value, `.5,"tag":"benchmark"}`...)
	return keyBuf, value
}
func TestBenchWriterInput(t *testing.T) {
	var key [32]byte
	var doc [128]byte
	for _, i := range []int{0, 1, 9, 10, 99, 255, 256, 999999999, 1000000000} {
		k, v := benchWriterInput(key[:0], doc[:0], int64(i))
		if string(k) != fmt.Sprintf("key-%09d", i) || string(v) != string(benchDocument(i)) {
			t.Fatal(i, string(k), string(v))
		}
	}
}

// runTableWriters drives exactly writers concurrent Put loops over b.N
// operations. It does not use RunParallel, because SetParallelism multiplies by
// GOMAXPROCS and so cannot express the one case the durability trade turns on:
// a single serialized writer, which never has a second generation queued to
// group with and therefore pays any coalescing window as pure added latency.
func runTableWriters(b *testing.B, collection *Table, writers int) {
	b.Helper()
	var next atomic.Int64
	var group sync.WaitGroup
	limit := int64(b.N)
	for range writers {
		group.Go(func() {
			// Per-goroutine reused key scratch: unique keys, no per-op key
			// allocation in the timed loop (Put borrows the key).
			var key [32]byte
			var doc [128]byte
			for {
				i := next.Add(1) - 1
				if i >= limit {
					return
				}
				keyBuf, value := benchWriterInput(key[:0], doc[:0], i)
				if _, err := collection.Put(keyBuf, value); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	group.Wait()
}

// BenchmarkFileStoreCommitGrouping sweeps the group-commit knobs against the
// two shapes of writer that behave differently under them. It exists to
// justify the defaults rather than to track a number, because the answer is a
// policy choice about latency rather than a throughput fact.
func BenchmarkFileStoreCommitGrouping(b *testing.B) {
	type knob struct {
		name     string
		queue    int
		group    int
		coalesce time.Duration
	}
	knobs := []knob{
		{"default", 0, 0, 0},
		{"group=2", 4, 2, 0},
		{"group=64", 64, 64, 0},
		{"coalesce=1ms", 0, 0, time.Millisecond},
		{"group=64+coalesce=1ms", 64, 64, time.Millisecond},
	}
	for _, synchronous := range []bool{false, true} {
		for _, writers := range []int{1, 8, 64} {
			for _, k := range knobs {
				name := fmt.Sprintf("sync=%v/writers=%d/%s", synchronous, writers, k.name)
				b.Run(name, func(b *testing.B) {
					options := benchWriteOptions()
					if synchronous {
						options.Durability = DurabilitySync
					} else {
						options.Durability = DurabilityAsyncVisible
					}
					options.QueueSlots = k.queue
					options.GroupLimit = k.group
					options.CommitCoalesce = k.coalesce
					collection, done := openBenchTable(b, options)
					defer done()
					base := collection.Stats()
					b.ResetTimer()
					runTableWriters(b, collection, writers)
					b.StopTimer()
					if err := collection.Flush(); err != nil {
						b.Fatal(err)
					}
					stats := collection.Stats()
					reportWriteAmplification(b, stats, base, b.N)
					b.ReportMetric(float64(stats.LargestCommitGroup), "maxgroup")
				})
			}
		}
	}
}
