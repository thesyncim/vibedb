package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGroupCommitBatcherRoundTripAndCrashRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "accounts.gcwal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	var durableCallbacks atomic.Uint64
	b, err := NewGroupCommitBatcher(f, GroupCommitBatcherOptions{
		OwnsFile:         true,
		AdaptiveMaxDelay: 0,
		OnBatchDurable: func(batchGen uint64, tickets []*CommitTicket) error {
			durableCallbacks.Add(uint64(len(tickets)))
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var tk CommitTicket
	for i := range 10 {
		key := fmt.Appendf(nil, "accounts:%04d", i)
		val := fmt.Appendf(nil, "tenant_id=%d;entity_id=%d", (i%3)+1, i+1)
		tk.Reset(CommitOpPut, key, val)
		if err := b.Submit(&tk); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
		if tk.LSN != uint64(i+1) || tk.BatchGen != uint64(i+1) {
			t.Fatalf("unexpected ticket metadata: lsn=%d gen=%d", tk.LSN, tk.BatchGen)
		}
	}
	tk.Reset(CommitOpDelete, []byte("accounts:0003"), nil)
	if err := b.Submit(&tk); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if durableCallbacks.Load() != 11 {
		t.Fatalf("OnBatchDurable saw %d records, want 11", durableCallbacks.Load())
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got []GroupCommitRecord
	validEnd, batches, recs, err := ScanGroupCommitBytes(raw, func(rec GroupCommitRecord) error {
		got = append(got, rec)
		return nil
	})
	if err != nil || validEnd != len(raw) || batches != 11 || recs != 11 {
		t.Fatalf("scan clean: validEnd=%d/%d batches=%d recs=%d err=%v", validEnd, len(raw), batches, recs, err)
	}
	if len(got) != 11 || got[10].Op != CommitOpDelete || string(got[10].Key) != "accounts:0003" {
		t.Fatalf("unexpected trailing record: %+v", got[len(got)-1])
	}

	// Truncated trailing batch (torn write with next batchGen=12) stops cleanly at previous intact boundary.
	lastStart := bytes.LastIndex(raw, []byte{gcbMagic0, gcbMagic1, gcbMagic2, gcbMagic3})
	tornBatch := bytes.Clone(raw[lastStart : len(raw)-5])
	binary.LittleEndian.PutUint64(tornBatch[8:16], 12)
	binary.LittleEndian.PutUint32(tornBatch[gcbHeaderBodySize:gcbHeaderSize], crc32.Checksum(tornBatch[:gcbHeaderBodySize], gcbCastagnoliTable))
	withTorn := append(append([]byte(nil), raw...), tornBatch...)
	tornEnd, _, tornRecs, err := ScanGroupCommitBytes(withTorn, nil)
	if err != nil || tornEnd != len(raw) || tornRecs != 11 {
		t.Fatalf("torn tail: end=%d/%d recs=%d err=%v", tornEnd, len(raw), tornRecs, err)
	}
	// Duplicate batchGen=11 trailing batch fails closed (monotonic batchGen enforcement).
	withDupGen := append(append([]byte(nil), raw...), raw[lastStart:]...)
	if _, _, _, err := ScanGroupCommitBytes(withDupGen, nil); !errors.Is(err, ErrGroupCommitCorrupt) {
		t.Fatalf("dup batchGen err = %v, want ErrGroupCommitCorrupt", err)
	}
	// Trailing garbage without a valid "VGCB" prefix fails closed.
	withGarbage := append(append([]byte(nil), raw...), 0xde, 0xad, 0xbe, 0xef)
	if _, _, _, err := ScanGroupCommitBytes(withGarbage, nil); !errors.Is(err, ErrGroupCommitCorrupt) {
		t.Fatalf("garbage tail err = %v, want ErrGroupCommitCorrupt", err)
	}
	// Torn magic header prefix stops cleanly.
	withPrefix := append(append([]byte(nil), raw...), gcbMagic0, gcbMagic1, gcbMagic2)
	pfxEnd, _, pfxRecs, err := ScanGroupCommitBytes(withPrefix, nil)
	if err != nil || pfxEnd != len(raw) || pfxRecs != 11 {
		t.Fatalf("torn prefix: end=%d/%d recs=%d err=%v", pfxEnd, len(raw), pfxRecs, err)
	}
	// All-zero preallocated tail stops cleanly.
	withZeros := append(append([]byte(nil), raw...), make([]byte, 128)...)
	zeroEnd, _, zeroRecs, err := ScanGroupCommitBytes(withZeros, nil)
	if err != nil || zeroEnd != len(raw) || zeroRecs != 11 {
		t.Fatalf("zero tail: end=%d/%d recs=%d err=%v", zeroEnd, len(raw), zeroRecs, err)
	}
	// Mid-stream bit-flip fails closed.
	corruptPayload := bytes.Clone(raw)
	corruptPayload[gcbHeaderSize+5] ^= 0x40
	if _, _, _, err := ScanGroupCommitBytes(corruptPayload, nil); !errors.Is(err, ErrGroupCommitCorrupt) {
		t.Fatalf("corrupt payload err = %v, want ErrGroupCommitCorrupt", err)
	}
	// Header CRC bit-flip fails closed.
	corruptHdr := bytes.Clone(raw)
	corruptHdr[10] ^= 0x01
	if _, _, _, err := ScanGroupCommitBytes(corruptHdr, nil); !errors.Is(err, ErrGroupCommitCorrupt) {
		t.Fatalf("corrupt header err = %v, want ErrGroupCommitCorrupt", err)
	}
}

func TestGroupCommitBatcherWarmZeroAllocs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "entities.gcwal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewGroupCommitBatcher(f, GroupCommitBatcherOptions{
		OwnsFile:         true,
		AdaptiveMaxDelay: 0,
		SyncFunc:         func(*os.File) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	key := []byte("entities:00001")
	val := []byte("tenant_id=1;entity_id=1;attrs=ok")
	var tk CommitTicket
	// Warmup once.
	tk.Reset(CommitOpPut, key, val)
	if err := b.Submit(&tk); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(500, func() {
		tk.Reset(CommitOpPut, key, val)
		if err := b.Submit(&tk); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm Submit allocs/run = %.2f, want 0", allocs)
	}
}

func TestGroupCommitBatcherRaceStressAndBatching(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.gcwal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewGroupCommitBatcher(f, GroupCommitBatcherOptions{
		OwnsFile:         true,
		MaxBatchRecords:  128,
		AdaptiveMaxDelay: 200 * time.Microsecond,
		SyncFunc:         func(*os.File) error { time.Sleep(150 * time.Microsecond); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}

	const writers = 64
	const perWriter = 40
	var wg sync.WaitGroup
	wg.Add(writers)
	for w := range writers {
		go func(id int) {
			defer wg.Done()
			var tk CommitTicket
			var kbuf [24]byte
			var vbuf [32]byte
			for i := range perWriter {
				k := fmt.Appendf(kbuf[:0], "orders:%02d:%03d", id, i)
				v := fmt.Appendf(vbuf[:0], "tenant=%d;seq=%d", id%8, i)
				tk.Reset(CommitOpPut, k, v)
				if err := b.Submit(&tk); err != nil {
					panic(err)
				}
			}
		}(w)
	}
	wg.Wait()
	st := b.Stats()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	wantTotal := uint64(writers * perWriter)
	if st.CommittedRecords != wantTotal {
		t.Fatalf("CommittedRecords=%d, want %d", st.CommittedRecords, wantTotal)
	}
	if st.Syncs >= wantTotal/4 {
		t.Fatalf("expected strong group-commit coalescing, got syncs=%d for %d records", st.Syncs, wantTotal)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	validEnd, _, scanned, err := ScanGroupCommitBytes(raw, nil)
	if err != nil || validEnd != len(raw) || scanned != wantTotal {
		t.Fatalf("recovery mismatch: validEnd=%d/%d scanned=%d want=%d err=%v", validEnd, len(raw), scanned, wantTotal, err)
	}
	t.Logf("64-writer stress: %d records in %d syncs (%.2fx coalescing, maxBatch=%d)",
		st.CommittedRecords, st.Syncs, float64(st.CommittedRecords)/float64(st.Syncs), st.MaxBatchSeen)
}

func BenchmarkGroupCommitBatcherRealFsync(b *testing.B) {
	key := []byte("accounts:00001")
	val := []byte("tenant_id=7;entity_id=1001;attrs=active")

	for _, writers := range []int{1, 8, 32, 64, 128} {
		b.Run(fmt.Sprintf("pipelined/writers=%d", writers), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "bench.gcwal")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			batcher, err := NewGroupCommitBatcher(f, GroupCommitBatcherOptions{
				OwnsFile:         true,
				MaxBatchRecords:  256,
				AdaptiveMaxDelay: 100 * time.Microsecond,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer batcher.Close()

			latMu := sync.Mutex{}
			var lats []time.Duration
			var done atomic.Int64
			target := int64(b.N)

			b.ReportAllocs()
			start := time.Now()
			b.ResetTimer()
			var wg sync.WaitGroup
			wg.Add(writers)
			for range writers {
				go func() {
					defer wg.Done()
					var tk CommitTicket
					var local []time.Duration
					for {
						if done.Add(1) > target {
							break
						}
						t0 := time.Now()
						tk.Reset(CommitOpPut, key, val)
						if err := batcher.Submit(&tk); err != nil {
							panic(err)
						}
						local = append(local, time.Since(t0))
					}
					latMu.Lock()
					lats = append(lats, local...)
					latMu.Unlock()
				}()
			}
			wg.Wait()
			elapsed := time.Since(start)
			b.StopTimer()
			st := batcher.Stats()
			tps := float64(b.N) / elapsed.Seconds()
			var p99 float64
			if len(lats) > 0 {
				slices.Sort(lats)
				p99 = float64(lats[(len(lats)*99)/100].Microseconds()) / 1000.0
			}
			b.ReportMetric(tps, "tps")
			b.ReportMetric(p99, "p99_ms")
			if st.Syncs > 0 {
				b.ReportMetric(float64(st.CommittedRecords)/float64(st.Syncs), "ops/sync")
			}
		})
	}
	b.Run("serialized_fsync/writers=1", func(b *testing.B) {
		path := filepath.Join(b.TempDir(), "serial.wal")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		var buf [64]byte
		copy(buf[:], key)
		copy(buf[len(key):], val)
		b.ReportAllocs()
		start := time.Now()
		b.ResetTimer()
		for range b.N {
			if _, err := f.Write(buf[:]); err != nil {
				b.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				b.Fatal(err)
			}
		}
		elapsed := time.Since(start)
		b.StopTimer()
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "tps")
	})
}
