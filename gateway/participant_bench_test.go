package gateway

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

func makeBenchReadKeys(n int) [][]byte {
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = fmt.Appendf(nil, "orders\x00%08d", i)
	}
	return keys
}

func BenchmarkTxnReadLogRecordLookup(b *testing.B) {
	val := []byte(`{"id":1,"status":"paid","total":42}`)
	for _, n := range []int{16, 64, 256} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			keys := makeBenchReadKeys(n)
			// Warm pool once.
			warm := acquireTxnReadLog()
			for i := range keys {
				warm.record(keys[i], true, val, int64(i))
			}
			releaseTxnReadLog(warm)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				log := acquireTxnReadLog()
				for i := range keys {
					log.record(keys[i], true, val, int64(i))
				}
				for i := range keys {
					if _, ok := log.lookup(keys[i]); !ok {
						b.Fatalf("missing key %d", i)
					}
				}
				releaseTxnReadLog(log)
			}
		})
	}
}

func BenchmarkTxnReadLogClonePooled(b *testing.B) {
	val := []byte(`{"id":1,"status":"paid","total":42}`)
	keys := makeBenchReadKeys(64)
	src := acquireTxnReadLog()
	defer releaseTxnReadLog(src)
	for i := range keys {
		src.record(keys[i], true, val, int64(i))
	}
	warm := src.clonePooled()
	releaseTxnReadLog(warm)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst := src.clonePooled()
		releaseTxnReadLog(dst)
	}
}

func BenchmarkTxnReadLogGCPause(b *testing.B) {
	const logsCount = 1000
	const keysPerLog = 64
	keys := makeBenchReadKeys(keysPerLog)
	val := []byte(`{"id":1,"status":"paid","total":42}`)
	logs := make([]*txnReadLog, logsCount)
	for i := range logs {
		l := acquireTxnReadLog()
		for j := range keys {
			l.record(keys[j], true, val, int64(j))
		}
		logs[i] = l
	}
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	var minD, medD, maxD time.Duration
	const samples = 5
	durs := make([]time.Duration, samples)
	for i := range samples {
		start := time.Now()
		runtime.GC()
		durs[i] = time.Since(start)
	}
	for i := range samples {
		for j := i + 1; j < samples; j++ {
			if durs[j] < durs[i] {
				durs[i], durs[j] = durs[j], durs[i]
			}
		}
	}
	minD, medD, maxD = durs[0], durs[samples/2], durs[samples-1]
	b.ResetTimer()
	for b.Loop() {
		if _, ok := logs[0].lookup(keys[keysPerLog/2]); !ok {
			b.Fatal("missing")
		}
	}
	b.ReportMetric(float64(ms.HeapObjects), "heap_objs")
	b.ReportMetric(float64(ms.HeapAlloc)/(1024*1024), "heap_MB")
	b.ReportMetric(float64(medD.Microseconds()), "gc_med_us")
	b.ReportMetric(float64(minD.Microseconds()), "gc_min_us")
	b.ReportMetric(float64(maxD.Microseconds()), "gc_max_us")
	for _, l := range logs {
		releaseTxnReadLog(l)
	}
}
