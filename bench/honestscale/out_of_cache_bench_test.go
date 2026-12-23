package honestscale

import (
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/store/durable"
)

var (
	honestRows = flag.Int("honest-rows", 16384, "row count for out-of-cache and whole-table compression tests")
	honestOps  = flag.Int("honest-ops", 1000, "mixed update/read iterations per distribution in out-of-cache benchmark")
)

type zipfSampler struct {
	n   int
	s   float64
	cdf []float64
}

func newZipfSampler(n int, s float64) *zipfSampler {
	cdf := make([]float64, n)
	var sum float64
	for i := range n {
		sum += 1.0 / math.Pow(float64(i+1), s)
		cdf[i] = sum
	}
	inv := 1.0 / sum
	for i := range n {
		cdf[i] *= inv
	}
	return &zipfSampler{n: n, s: s, cdf: cdf}
}

func (z *zipfSampler) sample(rng *rand.Rand) int {
	u := rng.Float64()
	lo, hi := 0, z.n-1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if z.cdf[mid] < u {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func maxRSSBytes() uint64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	// On Darwin ru.Maxrss is in bytes; on Linux it is in KiB.
	if runtime.GOOS == "darwin" {
		return uint64(ru.Maxrss)
	}
	return uint64(ru.Maxrss) * 1024
}

func runOutOfCacheWorkload(t *testing.T, name string, rows, ops int, useZipf bool) {
	t.Helper()
	// Each doc is ~256 B of structured relational fields.
	const approxDocBytes = 256
	logicalLiveBytes := int64(rows * approxDocBytes)
	// Constrain cache budget strictly to data / 8 (minimum 1 MiB for durable page geometry).
	cacheBudget := max(int64(1<<20), logicalLiveBytes/8)

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "ooc.vdb")
	f, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Ensure ResidentBytes meets durable's single-transaction minimum if rows is small.
	tbl, err := durable.Create(f, durable.Options{
		ResidentBytes:     cacheBudget,
		Backend:           durable.BackendPortable,
		Durability:        durable.DurabilitySync,
		MaxBatchDocuments: 256,
	})
	if err != nil {
		if rErr, ok := err.(*durable.ResidentCapacityError); ok {
			cacheBudget = int64(rErr.Required)
			_ = f.Truncate(0)
			_, _ = f.Seek(0, 0)
			tbl, err = durable.Create(f, durable.Options{
				ResidentBytes:     cacheBudget,
				Backend:           durable.BackendPortable,
				Durability:        durable.DurabilitySync,
				MaxBatchDocuments: 256,
			})
		}
		if err != nil {
			t.Fatalf("create table (budget=%d): %v", cacheBudget, err)
		}
	}
	defer tbl.Close()

	// Bulk load dataset in 256-row batches.
	var exactLogical int64
	payloadPad := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for base := 0; base < rows; base += 256 {
		end := min(base+256, rows)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				key := fmt.Appendf(nil, "ent-%08d", i)
				doc := fmt.Appendf(nil,
					`{"entity_id":%d,"tenant_id":%d,"region":"us-east-1","status":"active","score":%d,"attrs":"%s%s"}`,
					i, i%64, i*13, payloadPad, payloadPad,
				)
				exactLogical += int64(len(key) + len(doc))
				if err := b.Put(key, doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	initFI, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	initBytes := initFI.Size()

	rng := rand.New(rand.NewPCG(2026, uint64(rows)))
	var zipf *zipfSampler
	if useZipf {
		zipf = newZipfSampler(rows, 0.99)
	}
	pickKey := func() int {
		if zipf != nil {
			return zipf.sample(rng)
		}
		return rng.IntN(rows)
	}

	commitDurs := make([]time.Duration, 0, ops)
	readDurs := make([]time.Duration, 0, ops)
	var readBuf []byte
	var logicalChurnBytes int64
	for i := range ops {
		k := pickKey()
		key := fmt.Appendf(nil, "ent-%08d", k)
		doc := fmt.Appendf(nil,
			`{"entity_id":%d,"tenant_id":%d,"region":"eu-west-1","status":"updated","score":%d,"attrs":"%s%s"}`,
			k, k%64, 50000+i, payloadPad, payloadPad,
		)
		logicalChurnBytes += int64(len(key) + len(doc))

		// Commit latency.
		ts := time.Now()
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			return b.Put(key, doc)
		}); err != nil {
			t.Fatal(err)
		}
		commitDurs = append(commitDurs, time.Since(ts))

		// Point-read latency on a freshly sampled key.
		rk := pickKey()
		rKey := fmt.Appendf(nil, "ent-%08d", rk)
		tr := time.Now()
		snap, err := tbl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		var ok bool
		readBuf, ok, err = snap.AppendRaw(readBuf[:0], rKey)
		_ = snap.Close()
		if err != nil || !ok || len(readBuf) == 0 {
			t.Fatalf("point read %q failed: ok=%v err=%v", rKey, ok, err)
		}
		readDurs = append(readDurs, time.Since(tr))
	}

	finalFI, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	finalBytes := finalFI.Size()
	fileGrowth := finalBytes - initBytes
	spaceAmp := float64(finalBytes) / float64(max(1, exactLogical))
	fileGrowthWA := float64(fileGrowth) / float64(max(1, logicalChurnBytes))
	cp50, cp99, cmax := summarizeDurations(commitDurs)
	rp50, rp99, rmax := summarizeDurations(readDurs)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	cp999 := percentile(commitDurs, 999, 1000)
	rp999 := percentile(readDurs, 999, 1000)
	t.Logf("[%s] rows=%d ops=%d | logical=%.2f MiB | cacheBudget=%.2f MiB (ratio=1:%.1f)",
		name, rows, ops, float64(exactLogical)/(1<<20), float64(cacheBudget)/(1<<20),
		float64(exactLogical)/float64(max(1, cacheBudget)))
	t.Logf("  commit: p50=%s p99=%s p99.9=%s max=%s",
		cp50.Round(time.Microsecond), cp99.Round(time.Microsecond), cp999.Round(time.Microsecond), cmax.Round(time.Microsecond))
	t.Logf("  read  : p50=%s p99=%s p99.9=%s max=%s",
		rp50.Round(time.Microsecond), rp99.Round(time.Microsecond), rp999.Round(time.Microsecond), rmax.Round(time.Microsecond))
	t.Logf("  disk  : init=%.2f MiB final=%.2f MiB | spaceAmp=%.2fx | fileGrowthWA=%.2fx",
		float64(initBytes)/(1<<20), float64(finalBytes)/(1<<20), spaceAmp, fileGrowthWA)
	t.Logf("  mem   : heapAlloc=%.2f MiB | processMaxRSS=%.2f MiB",
		float64(ms.HeapAlloc)/(1<<20), float64(maxRSSBytes())/(1<<20))
}

func percentile(d []time.Duration, num, den int) time.Duration {
	if len(d) == 0 {
		return 0
	}
	cp := make([]time.Duration, len(d))
	copy(cp, d)
	for i := 1; i < len(cp); i++ {
		v := cp[i]
		j := i - 1
		for j >= 0 && cp[j] > v {
			cp[j+1] = cp[j]
			j--
		}
		cp[j+1] = v
	}
	idx := (len(cp) * num) / den
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func TestOutOfCacheScaleBench(t *testing.T) {
	rows := *honestRows
	ops := *honestOps
	if rows < 256 {
		rows = 256
	}
	if ops < 100 {
		ops = 100
	}
	t.Run("Uniform", func(t *testing.T) {
		runOutOfCacheWorkload(t, "Uniform", rows, ops, false)
	})
	t.Run("Zipf_0.99", func(t *testing.T) {
		runOutOfCacheWorkload(t, "Zipf_0.99", rows, ops, true)
	})
}
