package durable

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func openCoalesceTestTable(t testing.TB, name string, seedCount int, valSize int) (*Table, *os.File, map[string][]byte) {
	t.Helper()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(202612, 42))
	live := make(map[string][]byte, seedCount)
	buf := make([]byte, valSize)
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	for i := range seedCount {
		key := fmt.Sprintf("k-%06d", i)
		for j := range valSize {
			buf[j] = alphabet[rng.IntN(len(alphabet))]
		}
		doc := fmt.Appendf(nil, `{"id":%d,"payload":"%s"}`, i, buf)
		if err := builder.Append([]byte(key), doc); err != nil {
			t.Fatal(err)
		}
		live[key] = doc
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
	}
	if _, err := CreateFromPrimary(built, file, opts); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	tbl, err := Open(file, opts)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	return tbl, file, live
}

func verifyTableMatchesMap(t *testing.T, tbl *Table, want map[string][]byte, totalSeeded int) {
	t.Helper()
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var rawBuf []byte
	for i := range totalSeeded {
		key := fmt.Sprintf("k-%06d", i)
		got, found, err := snap.AppendRaw(rawBuf[:0], []byte(key))
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		rawBuf = got
		exp, wantFound := want[key]
		if found != wantFound {
			t.Fatalf("key %s found=%v want=%v", key, found, wantFound)
		}
		if found && !bytes.Equal(got, exp) {
			t.Fatalf("key %s value mismatch", key)
		}
	}
}

func TestPrimaryLeafCoalesce80PctRandomDeletes(t *testing.T) {
	const totalRows = 6400
	const valSize = 320 // incompressible payload -> ~30+ compact leaves
	tbl, file, live := openCoalesceTestTable(t, "coalesce-80.vibe", totalRows, valSize)
	defer func() {
		_ = tbl.Close()
		_ = file.Close()
	}()

	before := collectUnifiedLeafCensus(t, tbl)
	if before.leaves < 10 {
		t.Fatalf("expected >=10 initial leaves to exercise coalescing, got %d", before.leaves)
	}

	// Delete 80% of rows randomly in deterministic order.
	rng := rand.New(rand.NewPCG(99, 101))
	keys := make([]string, 0, totalRows)
	for k := range live {
		keys = append(keys, k)
	}
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	delCount := (totalRows * 80) / 100
	for i := range delCount {
		k := keys[i]
		ok, err := tbl.Delete([]byte(k))
		if err != nil || !ok {
			t.Fatalf("delete %s: ok=%v err=%v", k, ok, err)
		}
		delete(live, k)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}

	afterFlush := collectUnifiedLeafCensus(t, tbl)
	// Run bounded K=2/flush inline coalescing passes until convergence.
	var totalStats PrimaryCoalesceStats
	for range 64 {
		st, err := tbl.CoalesceUnderfilledLeaves(PrimaryCoalescePairsPerFlush)
		if err != nil {
			t.Fatal(err)
		}
		totalStats.EmptyDrops += st.EmptyDrops
		totalStats.MergedPairs += st.MergedPairs
		totalStats.BytesSaved += st.BytesSaved
		totalStats.Passes += st.Passes
		totalStats.Skipped += st.Skipped
		if st.EmptyDrops == 0 && st.MergedPairs == 0 {
			break
		}
	}
	after := collectUnifiedLeafCensus(t, tbl)
	shrinkPct := float64(before.leaves-after.leaves) * 100.0 / float64(before.leaves)
	t.Logf("leaves: before=%d (payload=%dB extent=%dB) after_flush=%d (payload=%dB extent=%dB) after_coalesce=%d (payload=%dB extent=%dB) shrink=%.1f%% stats=%+v",
		before.leaves, before.payloadBytes, before.extentBytes,
		afterFlush.leaves, afterFlush.payloadBytes, afterFlush.extentBytes,
		after.leaves, after.payloadBytes, after.extentBytes,
		shrinkPct, totalStats)

	if shrinkPct < 60.0 {
		if r := tbl.primaryRouter.Load(); r != nil {
			for i := range r.Len() {
				rt, ok := r.RouteAtRank(i)
				if !ok {
					continue
				}
				l, err := r.AcquireLeaf(tbl.cache, rt)
				if err != nil {
					continue
				}
				t.Logf("  leaf[%d] bucket=%d payload=%d extent=%d", i, rt.Bucket, l.Header().PayloadLength, rt.Ref.Length)
				l.Release()
			}
		}
		t.Fatalf("expected >=60%% leaf shrink after 80%% deletes, got %.1f%% (%d -> %d)", shrinkPct, before.leaves, after.leaves)
	}
	verifyTableMatchesMap(t, tbl, live, totalRows)
	if _, err := Verify(file); err != nil {
		t.Fatalf("verify failed: %v", err)
	}
}

func TestPrimaryLeafCoalesceChurnStaysFlat(t *testing.T) {
	const baseRows = 800
	const valSize = 220
	tbl, file, live := openCoalesceTestTable(t, "coalesce-churn.vibe", baseRows, valSize)
	defer func() {
		_ = tbl.Close()
		_ = file.Close()
	}()

	rng := rand.New(rand.NewPCG(7, 19))
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	buf := make([]byte, valSize)
	nextID := baseRows
	var counts []int
	var liveKeys []string
	for k := range live {
		liveKeys = append(liveKeys, k)
	}

	for round := range 6 {
		// Delete ~40% of live rows and insert the same number of fresh keys.
		rng.Shuffle(len(liveKeys), func(i, j int) { liveKeys[i], liveKeys[j] = liveKeys[j], liveKeys[i] })
		churn := len(liveKeys) / 3
		for i := range churn {
			k := liveKeys[i]
			if _, err := tbl.Delete([]byte(k)); err != nil {
				t.Fatalf("round %d delete %s: %v", round, k, err)
			}
			delete(live, k)
		}
		liveKeys = liveKeys[churn:]
		for range churn {
			k := fmt.Sprintf("k-%06d", nextID)
			nextID++
			for j := range valSize {
				buf[j] = alphabet[rng.IntN(len(alphabet))]
			}
			doc := fmt.Appendf(nil, `{"id":%d,"payload":"%s"}`, nextID, buf)
			if _, err := tbl.Put([]byte(k), doc); err != nil {
				t.Fatalf("round %d put %s: %v", round, k, err)
			}
			live[k] = doc
			liveKeys = append(liveKeys, k)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.CoalesceUnderfilledLeaves(PrimaryCoalescePairsPerFlush); err != nil {
			t.Fatal(err)
		}
		c := collectUnifiedLeafCensus(t, tbl)
		counts = append(counts, c.leaves)
		t.Logf("churn round %d: leaves=%d rows=%d payload=%dB extent=%dB fill=%.1f%%",
			round, c.leaves, c.rows, c.payloadBytes, c.extentBytes,
			float64(c.payloadBytes)*100.0/float64(max(c.extentBytes, 1)))
	}
	t.Logf("churn leaf counts across 6 rounds: %v", counts)
	// Final leaf count must stay bounded (no runaway growth vs round 1).
	if counts[len(counts)-1] > counts[0]*2+4 {
		t.Fatalf("runaway leaf bloat under churn: %v", counts)
	}
}

func TestPrimaryLeafCoalesceIdleZeroAllocs(t *testing.T) {
	tbl, file, _ := openCoalesceTestTable(t, "coalesce-idle.vibe", 400, 128)
	defer func() {
		_ = tbl.Close()
		_ = file.Close()
	}()
	// Warm once so no lazy init interferes.
	if _, err := tbl.CoalesceUnderfilledLeaves(PrimaryCoalescePairsPerFlush); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(50, func() {
		if _, err := tbl.CoalesceUnderfilledLeaves(PrimaryCoalescePairsPerFlush); err != nil {
			t.Fatal(err)
		}
	})
	if !raceDetectorEnabled && allocs != 0 {
		t.Fatalf("idle CoalesceUnderfilledLeaves allocated %.2f allocs/run, want 0.00", allocs)
	}
}
