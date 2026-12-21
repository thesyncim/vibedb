package durable

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

// TestCheckpointGroupWALBackedStoreLoop is the WAL-backed store loop: a
// steady-state mixed insert/update/delete workload on one checkpoint group
// (system + user member) that prints a per-interval time series of
// throughput, apply-latency tails, checkpoints, space amplification and write
// amplification. It is a measurement, not a regression test, and runs only
// when VIBEDB_STORE_LOOP is set to a duration (for example 3m).
//
// Each replicated index appends loopRowsPerUpdate rows at the tail, rewrites
// loopUpdatesPerUpdate random live rows with a size drawn from three classes
// (so leaves both grow and shrink), and once the window holds loopWindowRows
// rows deletes the oldest loopRowsPerUpdate rows. The logical table size is
// therefore flat after warm-up, and any growth in allocated bytes is space
// amplification, not data.
//
// Optional knobs: VIBEDB_STORE_LOOP_WINDOW (live rows, default 20000) and
// VIBEDB_STORE_LOOP_PAD (base value pad, default 100).
func TestCheckpointGroupWALBackedStoreLoop(t *testing.T) {
	raw := os.Getenv("VIBEDB_STORE_LOOP")
	if raw == "" {
		t.Skip("set VIBEDB_STORE_LOOP=<duration> to run the WAL-backed store loop")
	}
	duration, err := time.ParseDuration(raw)
	if err != nil {
		t.Fatalf("VIBEDB_STORE_LOOP: %v", err)
	}
	window := loopEnvInt(t, "VIBEDB_STORE_LOOP_WINDOW", 20000)
	// Run the SQL/RF3 profile: replicated groups keep leaves within the
	// 256-slot overlay geometry. VIBEDB_STORE_LOOP_SLOTS=0 runs wide leaves.
	walBackedTestOverlaySlots = os.Getenv("VIBEDB_STORE_LOOP_SLOTS") != "0"
	defer func() { walBackedTestOverlaySlots = false }()
	pad := loopEnvInt(t, "VIBEDB_STORE_LOOP_PAD", splitRowPad)
	const (
		loopRowsPerUpdate    = 48
		loopUpdatesPerUpdate = 16
		interval             = 5 * time.Second
	)

	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroupQueue(t, dir, 1024, loopEnvInt(t, "VIBEDB_STORE_LOOP_QUEUE", 64))
	defer cleanup()
	userPath := filepath.Join(dir, "user.vjc")
	members := []NamedTable{{Name: "system", Table: sys}, {Name: "user", Table: user}}
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}

	sizes := make(map[int]int, window+loopRowsPerUpdate)
	var logical, written int64
	oldest, next := 0, 0
	value := func(row int, idx uint64, n int) []byte {
		return []byte(`{"i":` + strconv.FormatUint(idx, 10) + `,"r":` + strconv.Itoa(row) +
			`,"p":"` + splitWorkloadPad(row, idx, n) + `"}`)
	}
	put := func(b *WriteBatch, row int, v []byte) error {
		key := splitWorkloadKey(row)
		if err := b.Put(key, v); err != nil {
			return err
		}
		logical += int64(len(key)+len(v)) - int64(sizes[row])
		sizes[row] = len(key) + len(v)
		written += int64(len(key) + len(v))
		return nil
	}

	gaps := make([]time.Duration, 0, 1<<16)
	var allGaps []time.Duration
	start := time.Now()
	last := start
	lastUpdates, lastWritten := uint64(0), int64(0)
	var lastDevice uint64
	var peakAmp, peakPending float64
	// Space amplification is sampled per interval; the second and last
	// quarters of the run must agree, or space grows with time.
	var midAmp, lateAmp []float64
	t.Logf("%6s %8s %8s %7s %7s %7s %7s %5s %6s %6s %8s %8s %8s %6s %6s",
		"t(s)", "updates", "MB/s", "p50ms", "p99ms", "p999ms", "maxms",
		"ckpts", "devc", "autoc", "logMB", "allocMB", "pendMB", "space", "wamp")
	for idx := uint64(1); ; idx++ {
		began := time.Now()
		err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
			sb, err := db.TableHandle(sys)
			if err != nil {
				return err
			}
			ub, err := db.TableHandle(user)
			if err != nil {
				return err
			}
			var state [8]byte
			binary.LittleEndian.PutUint64(state[:], idx)
			if err := sb.Put([]byte("state"), state[:]); err != nil {
				return err
			}
			for range loopRowsPerUpdate {
				if err := put(ub, next, value(next, idx, pad)); err != nil {
					return err
				}
				next++
			}
			live := next - oldest
			for j := range loopUpdatesPerUpdate {
				row := oldest + int((idx*7919+uint64(j)*104729)%uint64(live))
				n := pad / 2
				switch (idx + uint64(j)) % 3 {
				case 1:
					n = pad
				case 2:
					n = 3 * pad
				}
				if err := put(ub, row, value(row, idx, n)); err != nil {
					return err
				}
			}
			for next-oldest > window {
				if err := ub.Delete(splitWorkloadKey(oldest)); err != nil {
					return err
				}
				logical -= int64(sizes[oldest])
				delete(sizes, oldest)
				oldest++
			}
			return nil
		})
		if err != nil {
			t.Fatalf("update %d: %v (group %+v)", idx, err, group.Stats())
		}
		now := time.Now()
		gaps = append(gaps, now.Sub(began))
		if now.Sub(last) < interval && now.Sub(start) < duration {
			continue
		}
		slices.Sort(gaps)
		allGaps = append(allGaps, gaps...)
		gs := group.Stats()
		us := user.Stats()
		alloc := allocatedBytes(t, userPath)
		secs := now.Sub(last).Seconds()
		device := us.DeviceBytes
		space := float64(alloc) / float64(max(logical, 1))
		wamp := float64(device-lastDevice) / float64(max(written-lastWritten, 1))
		pending := float64(us.PendingRetiredBytes) / float64(max(logical, 1))
		if elapsed := now.Sub(start); elapsed > duration/4 {
			peakAmp = max(peakAmp, space)
			peakPending = max(peakPending, pending)
			if elapsed <= duration/2 {
				midAmp = append(midAmp, space)
			} else if elapsed > 3*duration/4 {
				lateAmp = append(lateAmp, space)
			}
		}
		t.Logf("%6.0f %8d %8.2f %7.2f %7.2f %7.2f %7.2f %5d %6d %6d %8.2f %8.2f %8.2f %6.2f %6.2f",
			now.Sub(start).Seconds(), idx-lastUpdates,
			float64(written-lastWritten)/secs/(1<<20),
			loopMillis(loopQuantile(gaps, 0.50)), loopMillis(loopQuantile(gaps, 0.99)),
			loopMillis(loopQuantile(gaps, 0.999)), loopMillis(gaps[len(gaps)-1]),
			gs.Checkpoints, us.DeviceCommits, us.AutomaticCheckpoints, float64(logical)/(1<<20), float64(alloc)/(1<<20),
			float64(us.PendingRetiredBytes)/(1<<20), space, wamp)
		gaps = gaps[:0]
		last, lastUpdates, lastWritten, lastDevice = now, idx, written, device
		if now.Sub(start) >= duration {
			slices.Sort(allGaps)
			t.Logf("total: %d updates in %s, %.2f MB/s, p50 %.2f p99 %.2f p999 %.2f max %.2f ms, "+
				"%d checkpoints (%d pressure), checkpoints/update %.4f, "+
				"write amp %.2f, peak space amp %.2f, peak pending/logical %.2f, final %+v",
				idx, now.Sub(start).Round(time.Millisecond),
				float64(written)/now.Sub(start).Seconds()/(1<<20),
				loopMillis(loopQuantile(allGaps, 0.50)), loopMillis(loopQuantile(allGaps, 0.99)),
				loopMillis(loopQuantile(allGaps, 0.999)), loopMillis(allGaps[len(allGaps)-1]),
				gs.Checkpoints, gs.PressureCheckpoints, float64(gs.Checkpoints)/float64(idx),
				float64(device)/float64(max(written, 1)), peakAmp, peakPending, gs)
			t.Logf("dbg trig queue=%d dirty=%d retired=%d superseded=%d | overlay folds=%d barrier=%d pressure=%d ckptfold=%d splits=%d empties=%d merges=%d matbatches=%d",
				dbgTrig[0].Load(), dbgTrig[1].Load(), dbgTrig[2].Load(), dbgTrig[3].Load(),
				us.PrimaryOverlayFolds, us.PrimaryOverlayBarrierFolds, us.PrimaryOverlayPressureFolds, us.PrimaryOverlayCheckpointFolds,
				us.PrimaryLeafSplits, us.PrimaryEmptyReclaims, us.PrimaryLeafMerges, us.MaterializedBatches)
			t.Logf("dbg gens published=%d durable=%d devc=%d committed=%d superseded pages=%d", us.PublishedGeneration, us.DurableGeneration, us.DeviceCommits, us.CommittedBatches, us.SupersededRootWrites)
			if gs.PressureCheckpoints != 0 {
				t.Errorf("%d pressure checkpoints; the byte budget must checkpoint first", gs.PressureCheckpoints)
			}
			// A fold retires every re-placed leaf's base page at once, so the
			// count can step past the budget by one fold before the next
			// update's check.
			if budget := defaultWALBackedCheckpointBytes; gs.PeakSupersededBytes > 3*budget {
				t.Errorf("peak superseded %d B exceeds the %d B budget plus one fold", gs.PeakSupersededBytes, budget)
			}
			if mid, late := loopMean(midAmp), loopMean(lateAmp); mid > 0 && late > 1.15*mid {
				t.Errorf("space amplification grew from %.2f to %.2f", mid, late)
			}
			return
		}
	}
}

func loopEnvInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q: want a positive integer", name, raw)
	}
	return n
}

func loopQuantile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(len(sorted)-1, int(q*float64(len(sorted))))]
}

func loopMean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func loopMillis(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
