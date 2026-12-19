package gateway

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestRF3CommitScale measures one large interactive RF3 commit on the
// in-process three-replica harness (WAL-backed apply, as production). It is
// gated: VIBEDB_RF3_SCALE_ROWS sets the row count, VIBEDB_RF3_SCALE_PAD the
// padding bytes per row (default 100). It reports throughput per
// group, a per-TB extrapolation, per-operation latency percentiles and a
// per-second timeline, replicated command bytes per logical byte, on-disk
// growth per logical byte and peak heap.
func TestRF3CommitScale(t *testing.T) {
	rows, _ := strconv.Atoi(os.Getenv("VIBEDB_RF3_SCALE_ROWS"))
	if rows <= 0 {
		t.Skip("set VIBEDB_RF3_SCALE_ROWS to run")
	}
	pad := 100
	if v := os.Getenv("VIBEDB_RF3_SCALE_PAD"); v != "" {
		pad, _ = strconv.Atoi(v)
	}

	h := newLiveRF3MultiShardHarness(t)
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog: h.holder, Executor: h.replicated, Authority: h.userAuth, RecoveryAuthority: h.internalAuth,
	})
	if err != nil {
		t.Fatal(err)
	}
	scratch := t.TempDir()
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(), Participants: store,
		Isolation: distributedtxn.IsolationSerializable, ScratchDir: scratch,
	})
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(scratch)
	diskBefore := treeBytes(root)
	groupStats := func() (sum durable.CheckpointGroupStats) {
		for _, g := range []*liveRF3ShardGroup{h.left, h.right} {
			for _, a := range g.applies {
				st, err := a.DurabilityStats()
				if err != nil {
					t.Fatal(err)
				}
				sum.Updates += st.Updates
				sum.PhysicalCheckpoints += st.PhysicalCheckpoints
				sum.PeriodicCheckpoints += st.PeriodicCheckpoints
				sum.PressureCheckpoints += st.PressureCheckpoints
				sum.Checkpoints += st.Checkpoints
			}
		}
		return sum
	}

	ctx := context.Background()
	dtx, err := h.executor.BeginDistributedTx(ctx, coord, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	padding := strings.Repeat("x", pad)
	var logical int64
	writeStart := time.Now()
	const perStatement = 500
	var b strings.Builder
	for i := 0; i < rows; i += perStatement {
		b.Reset()
		b.WriteString("INSERT INTO messages (id, n, pad) VALUES ")
		for j := i; j < min(i+perStatement, rows); j++ {
			if j > i {
				b.WriteString(", ")
			}
			id := fmt.Sprintf("scale-%010d", j)
			fmt.Fprintf(&b, "('%s', %d, '%s')", id, j, padding)
			logical += int64(len(id) + 8 + pad)
		}
		if _, err := dtx.ExecSQL(ctx, b.String(), nil); err != nil {
			t.Fatalf("insert at %d: %v", i, err)
		}
	}
	writeTime := time.Since(writeStart)

	type event struct {
		at    time.Duration
		op    distributedtxn.ReplicatedOperation
		group uint64
		bytes int
	}
	var (
		mu     sync.Mutex
		events []event
		groups = map[uint64]struct{}{}
	)
	statsBefore := groupStats()
	commitStart := time.Now()
	store.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, group uint64, cmd []byte) {
		at := time.Since(commitStart)
		mu.Lock()
		events = append(events, event{at: at, op: op, group: group, bytes: len(cmd)})
		groups[group] = struct{}{}
		mu.Unlock()
	})
	var peak uint64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapInuse)
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	_, err = dtx.Commit(ctx)
	commitTime := time.Since(commitStart)
	close(stop)
	<-sampled
	store.setBeforeProposeHook(nil)
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	diskAfter := treeBytes(root)
	statsAfter := groupStats()
	t.Logf("store, summed over 6 replicas: updates=%d checkpoints=%d physical=%d periodic=%d pressure=%d",
		statsAfter.Updates-statsBefore.Updates, statsAfter.Checkpoints-statsBefore.Checkpoints,
		statsAfter.PhysicalCheckpoints-statsBefore.PhysicalCheckpoints,
		statsAfter.PeriodicCheckpoints-statsBefore.PeriodicCheckpoints,
		statsAfter.PressureCheckpoints-statsBefore.PressureCheckpoints)

	mu.Lock()
	defer mu.Unlock()
	nGroups := max(len(groups), 1)
	mbps := float64(logical) / commitTime.Seconds() / 1e6
	perGroup := mbps / float64(nGroups)
	t.Logf("rows=%d pad=%d logical=%.1f MB groups=%d", rows, pad, float64(logical)/1e6, nGroups)
	t.Logf("statements: %s (%.1f MB/s into the workspace)", writeTime.Round(time.Millisecond), float64(logical)/writeTime.Seconds()/1e6)
	t.Logf("commit: %s, %.0f rows/s, %.3f MB/s total, %.3f MB/s per group, %.1f days per TB per group",
		commitTime.Round(time.Millisecond), float64(rows)/commitTime.Seconds(), mbps, perGroup, 1e12/(perGroup*1e6)/86400)
	// The heap covers the gateway and all six replicas in this process. The
	// disk figure counts allocated blocks under the harness root: stores and
	// Raft logs of every replica. Raft logs are preallocated, so their
	// growth shows in the command bytes below, and the participant's
	// scratch files are unlinked and not visible here.
	t.Logf("peak heap during commit (whole process): %d MiB; allocated disk growth %.1f MB (%.2fx logical)",
		peak>>20, float64(diskAfter-diskBefore)/1e6, float64(diskAfter-diskBefore)/float64(logical))

	// Per-operation counts, bytes and the latency between consecutive
	// proposals of the same operation on the same group (one in-flight
	// command per group today, so this is the per-command round trip).
	byOp := map[distributedtxn.ReplicatedOperation][]time.Duration{}
	opBytes := map[distributedtxn.ReplicatedOperation]int64{}
	opCount := map[distributedtxn.ReplicatedOperation]int{}
	last := map[[2]uint64]time.Duration{}
	var commandBytes int64
	for _, e := range events {
		key := [2]uint64{uint64(e.op), e.group}
		if prev, ok := last[key]; ok {
			byOp[e.op] = append(byOp[e.op], e.at-prev)
		}
		last[key] = e.at
		opBytes[e.op] += int64(e.bytes)
		opCount[e.op]++
		commandBytes += int64(e.bytes)
	}
	ops := make([]distributedtxn.ReplicatedOperation, 0, len(opCount))
	for op := range opCount {
		ops = append(ops, op)
	}
	slices.Sort(ops)
	for _, op := range ops {
		lat := byOp[op]
		slices.Sort(lat)
		t.Logf("op %2d: n=%d bytes=%.1f MB  gap p50=%s p99=%s p999=%s max=%s", op, opCount[op], float64(opBytes[op])/1e6,
			pct(lat, 0.50), pct(lat, 0.99), pct(lat, 0.999), pct(lat, 1))
	}
	t.Logf("replicated command bytes: %.1f MB (%.2fx logical; each command is logged by 3 replicas and sent to 2 followers)",
		float64(commandBytes)/1e6, float64(commandBytes)/float64(logical))
	// Per-second timeline of proposed command bytes: flat means steady speed.
	if len(events) > 0 {
		secs := int(events[len(events)-1].at/time.Second) + 1
		buckets := make([]int64, secs)
		for _, e := range events {
			buckets[int(e.at/time.Second)] += int64(e.bytes)
		}
		var line strings.Builder
		for i, v := range buckets {
			fmt.Fprintf(&line, " %d:%.2f", i, float64(v)/1e6)
		}
		t.Logf("command MB proposed per second:%s", line.String())
	}
}

func pct(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(q * float64(len(sorted)-1))
	return sorted[i].Round(100 * time.Microsecond)
}

func treeBytes(root string) int64 {
	var n int64
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			// Allocated blocks, not apparent size: stores preallocate and
			// punch holes.
			if st, ok := info.Sys().(*syscall.Stat_t); ok {
				n += st.Blocks * 512
			} else {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}
