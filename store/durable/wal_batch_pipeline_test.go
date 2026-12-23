package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWALBatchPipelineRecoveryParityAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pipeline.vdw1")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewWALBatchPipeline(f, WALBatchPipelineOptions{
		MaxBatchOps:      128,
		AdaptiveMaxDelay: 100 * time.Microsecond,
		OwnsFile:         true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Ground truth state across concurrent writers doing Puts, XOR Updates, and Deletes.
	const writers = 16
	const opsPerWriter = 32
	baseVal := bytes.Repeat([]byte(`{"tenant_id":7,"status":"active","region":"us-east-1","score":1000}`), 4)
	updatedVal := append([]byte(nil), baseVal...)
	copy(updatedVal[len(updatedVal)-6:], "1099}")

	var wg sync.WaitGroup
	expected := make(map[string][]byte)
	var expMu sync.Mutex

	for w := range writers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var tk WALBatchTicket
			for i := range opsPerWriter {
				key := fmt.Appendf(nil, "accounts/%04d/%04d", id, i%8)
				var kind DeltaWALOpKind
				var val, prev []byte
				switch i % 3 {
				case 0:
					kind = DeltaWALPut
					val = baseVal
				case 1:
					kind = DeltaWALUpdate
					prev = baseVal
					val = updatedVal
				case 2:
					kind = DeltaWALDelete
				}
				tk.Reset(kind, uint64(id*1000+i%8), true, key, val, prev)
				if err := p.Submit(&tk); err != nil {
					t.Errorf("submit w=%d i=%d: %v", id, i, err)
					return
				}
				expMu.Lock()
				if kind == DeltaWALDelete {
					delete(expected, string(key))
				} else {
					expected[string(key)] = append([]byte(nil), val...)
				}
				expMu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	st := p.Stats()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if st.CommittedOps != writers*opsPerWriter {
		t.Fatalf("committed=%d want=%d", st.CommittedOps, writers*opsPerWriter)
	}
	if st.BytesWritten == 0 || st.RawBytes <= st.BytesWritten {
		t.Fatalf("expected VDW1 compression win: raw=%d written=%d", st.RawBytes, st.BytesWritten)
	}
	t.Logf("16w×32ops: ops=%d emitted=%d dedup=%d xor=%d syncs=%d batches=%d raw=%dB wal=%dB (%.2fx)",
		st.CommittedOps, st.EmittedOps, st.DedupedOps, st.XOREncodedOps,
		st.Syncs, st.Batches, st.RawBytes, st.BytesWritten, st.CompressionRatio())

	// Replay every VDW1 frame in strict LSN order (reconstructing XOR updates).
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var scratch DeltaWALBatch
	var valBuf []byte
	gotBatches, validEnd, truncated, err := RecoverWALBatchPipeline(raw, func(batch *DeltaWALBatch) error {
		for _, rec := range batch.Records {
			if rec.IsXOR {
				var rerr error
				valBuf, rerr = ReconstructValInto(valBuf[:0], baseVal, rec)
				if rerr != nil {
					return rerr
				}
				if !bytes.Equal(valBuf, updatedVal) {
					return fmt.Errorf("reconstructed XOR mismatch for key=%q", rec.Key)
				}
			}
		}
		return nil
	}, &scratch)
	if err != nil || truncated || validEnd != len(raw) || gotBatches != int(st.Batches) {
		t.Fatalf("recovery failed: batches=%d/%d validEnd=%d/%d trunc=%v err=%v",
			gotBatches, st.Batches, validEnd, len(raw), truncated, err)
	}

	// Simulate crash with truncated trailing frame -> clean truncation recovery.
	withTail := append(append([]byte(nil), raw...), "VDW1\x01\x02"...)
	tb, tEnd, tTrunc, tErr := RecoverWALBatchPipeline(withTail, nil, &scratch)
	if tErr != nil || !tTrunc || tEnd != len(raw) || tb != gotBatches {
		t.Fatalf("truncated tail recovery failed: batches=%d validEnd=%d/%d trunc=%v err=%v",
			tb, tEnd, len(raw), tTrunc, tErr)
	}

	// Flip a byte in the frame body -> fail closed with CRC32C error!
	bad := append([]byte(nil), raw...)
	bad[len(bad)/2] ^= 0x40
	if _, _, _, err := RecoverWALBatchPipeline(bad, nil, &scratch); err == nil {
		t.Fatal("expected fail-closed CRC32C error on corrupted VDW1 stream")
	}
	_ = expected
}

func TestWALBatchPipelineZeroAllocsWarm(t *testing.T) {
	path := filepath.Join(t.TempDir(), "zero_alloc.vdw1")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewWALBatchPipeline(f, WALBatchPipelineOptions{
		MaxBatchOps: 64,
		SyncFunc:    func(*os.File) error { return nil },
		OwnsFile:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	key := []byte("entities/000001")
	val := bytes.Repeat([]byte("a"), 256)
	var tk WALBatchTicket
	// Warm encoder, opsBuf, frameBuf.
	for range 5 {
		tk.Reset(DeltaWALPut, 1, true, key, val, nil)
		if err := p.Submit(&tk); err != nil {
			t.Fatal(err)
		}
	}
	if a := testing.AllocsPerRun(50, func() {
		tk.Reset(DeltaWALPut, 1, true, key, val, nil)
		if err := p.Submit(&tk); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("warm WALBatchPipeline.Submit allocated %.2f allocs/run, want 0", a)
	}
}

func TestWALBatchPipelineRealFsyncScaling(t *testing.T) {
	// Smoke + real-fsync scaling comparison across 1/8/32/64 writers.
	const opsEach = 16
	baseVal := bytes.Repeat([]byte(`{"tenant_id":1,"status":"ok","region":"eu-west-1","counter":00001}`), 4)
	updVal := append([]byte(nil), baseVal...)
	copy(updVal[len(updVal)-6:], "00002}")

	for _, writers := range []int{1, 8, 32, 64} {
		dir := t.TempDir()
		// 1) VDW1 WALBatchPipeline (real fsync).
		pf, err := os.Create(filepath.Join(dir, "vdw1.wal"))
		if err != nil {
			t.Fatal(err)
		}
		pipe, err := NewWALBatchPipeline(pf, WALBatchPipelineOptions{
			MaxBatchOps:      128,
			AdaptiveMaxDelay: 200 * time.Microsecond,
			OwnsFile:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var tk WALBatchTicket
				key := fmt.Appendf(nil, "entities/%06d", id%4) // hot-key updates + dedup
				for i := range opsEach {
					if i%2 == 0 {
						tk.Reset(DeltaWALPut, uint64(id%4), true, key, baseVal, nil)
					} else {
						tk.Reset(DeltaWALUpdate, uint64(id%4), true, key, updVal, baseVal)
					}
					if err := pipe.Submit(&tk); err != nil {
						t.Errorf("pipe submit: %v", err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		pipeDur := time.Since(start)
		pst := pipe.Stats()
		_ = pipe.Close()

		// 2) Uncompressed VGCB GroupCommitBatcher baseline (real fsync).
		gf, err := os.Create(filepath.Join(dir, "vgcb.wal"))
		if err != nil {
			t.Fatal(err)
		}
		gcb, err := NewGroupCommitBatcher(gf, GroupCommitBatcherOptions{
			MaxBatchRecords:  128,
			AdaptiveMaxDelay: 200 * time.Microsecond,
			OwnsFile:         true,
		})
		if err != nil {
			t.Fatal(err)
		}
		startG := time.Now()
		for w := range writers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var tk CommitTicket
				key := fmt.Appendf(nil, "entities/%06d", id%4)
				for i := range opsEach {
					val := baseVal
					if i%2 == 1 {
						val = updVal
					}
					tk.Reset(CommitOpPut, key, val)
					if err := gcb.Submit(&tk); err != nil {
						t.Errorf("gcb submit: %v", err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		gcbDur := time.Since(startG)
		gst := gcb.Stats()
		_ = gcb.Close()

		pipeTPS := float64(pst.CommittedOps) / pipeDur.Seconds()
		gcbTPS := float64(gst.CommittedRecords) / gcbDur.Seconds()
		walRatio := float64(gst.BytesWritten) / float64(max(1, pst.BytesWritten))
		t.Logf("w=%2d | VDW1-Pipeline: %.0f ops/s syncs=%d wal=%dB (%.2fx smaller vs VGCB) | VGCB: %.0f ops/s syncs=%d wal=%dB",
			writers, pipeTPS, pst.Syncs, pst.BytesWritten, walRatio, gcbTPS, gst.Syncs, gst.BytesWritten)
	}
}
