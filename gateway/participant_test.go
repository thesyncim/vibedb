package gateway

import (
	"fmt"
	"runtime"
	"testing"
)

func TestTxnReadLogNoscanAndOperations(t *testing.T) {
	val := []byte(`{"id":1,"status":"paid","total":42}`)
	val2 := []byte(`{"id":1,"status":"void","total":0}`)
	keys := makeBenchReadKeys(128)

	log := acquireTxnReadLog()
	defer releaseTxnReadLog(log)
	for i := range keys {
		log.record(keys[i], true, val, int64(i))
	}
	// Duplicate record must not overwrite original observation.
	log.record(keys[10], true, val2, 999)
	obs, ok := log.lookup(keys[10])
	if !ok || !obs.matches(true, val) {
		t.Fatalf("duplicate record overwrote key 10")
	}
	if log.len() != len(keys) {
		t.Fatalf("len=%d, want %d", log.len(), len(keys))
	}
	if len(log.index) < len(keys)*2 {
		t.Fatalf("index len=%d, want >= %d", len(log.index), len(keys)*2)
	}
	// Verify every key matches and missing key fails.
	for i := range keys {
		if _, ok := log.lookup(keys[i]); !ok {
			t.Fatalf("missing key %d", i)
		}
	}
	if _, ok := log.lookup([]byte("orders\x00missing")); ok {
		t.Fatal("found missing key")
	}
	// Verify recordLockedPreimage updates existing key and sets locked flag.
	log.recordLockedPreimage(keys[5], true, val2, 1000)
	obs, ok = log.lookup(keys[5])
	if !ok || !obs.locked || !obs.matches(true, val2) {
		t.Fatalf("locked preimage update failed: ok=%v obs=%+v", ok, obs)
	}
	// Verify markWritten and clearLockedFlag.
	log.markWritten(keys[5])
	obs, _ = log.lookup(keys[5])
	if !obs.written {
		t.Fatal("markWritten did not set written flag")
	}
	log.clearLockedFlag([][]byte{keys[5]})
	obs, _ = log.lookup(keys[5])
	if obs.locked {
		t.Fatal("clearLockedFlag did not clear locked flag")
	}
	// Verify clonePooled preserves every key and index.
	cloned := log.clonePooled()
	defer releaseTxnReadLog(cloned)
	if cloned.len() != log.len() {
		t.Fatalf("cloned len=%d, want %d", cloned.len(), log.len())
	}
	for i := range keys {
		if _, ok := cloned.lookup(keys[i]); !ok {
			t.Fatalf("cloned missing key %d", i)
		}
	}
	// Verify GC sees zero per-entry pointers for 1,000 logs × 64 keys.
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	logs := make([]*txnReadLog, 1000)
	for i := range logs {
		l := acquireTxnReadLog()
		for j := range 64 {
			l.record(keys[j], true, val, int64(j))
		}
		logs[i] = l
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	for _, l := range logs {
		releaseTxnReadLog(l)
	}
	t.Logf("1000x64 txnReadLog: HeapObjects %d -> %d (+%d, %.2f/log)",
		before.HeapObjects, after.HeapObjects,
		after.HeapObjects-before.HeapObjects,
		float64(after.HeapObjects-before.HeapObjects)/1000.0)
	if after.HeapObjects-before.HeapObjects > 5000 {
		t.Fatalf("unexpected heap objects delta=%d (expected <= 5000 pointer-free slabs)",
			after.HeapObjects-before.HeapObjects)
	}
}

func TestTxnReadLogZeroAllocsWarm(t *testing.T) {
	val := []byte(`{"id":1,"status":"paid","total":42}`)
	keys := makeBenchReadKeys(128)
	for _, n := range []int{16, 64, 128} {
		t.Run(fmt.Sprintf("record_lookup_%d", n), func(t *testing.T) {
			sub := keys[:n]
			warm := acquireTxnReadLog()
			for i := range sub {
				warm.record(sub[i], true, val, int64(i))
			}
			releaseTxnReadLog(warm)
			allocs := testing.AllocsPerRun(200, func() {
				l := acquireTxnReadLog()
				for i := range sub {
					l.record(sub[i], true, val, int64(i))
				}
				for i := range sub {
					if _, ok := l.lookup(sub[i]); !ok {
						t.Fatalf("missing key %d", i)
					}
				}
				releaseTxnReadLog(l)
			})
			if allocs != 0 {
				t.Fatalf("allocs=%v, want 0", allocs)
			}
		})
	}
	t.Run("clone_pooled_64", func(t *testing.T) {
		src := acquireTxnReadLog()
		defer releaseTxnReadLog(src)
		for i := range 64 {
			src.record(keys[i], true, val, int64(i))
		}
		warm := src.clonePooled()
		releaseTxnReadLog(warm)
		allocs := testing.AllocsPerRun(200, func() {
			dst := src.clonePooled()
			releaseTxnReadLog(dst)
		})
		if allocs != 0 {
			t.Fatalf("allocs=%v, want 0", allocs)
		}
	})
}
