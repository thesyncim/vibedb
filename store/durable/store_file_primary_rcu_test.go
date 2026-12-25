package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func openRCUBenchTable(t testing.TB, count int, buffered bool) (*Table, *os.File, [][]byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rcu.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	dur := DurabilitySync
	if buffered {
		dur = DurabilityBufferedVisible
	}
	tbl, err := Create(f, Options{
		Durability: dur,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	keys := make([][]byte, count)
	const batchSize = 64
	for base := 0; base < count; base += batchSize {
		end := min(base+batchSize, count)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := base; i < end; i++ {
				k := fmt.Appendf(nil, "k%08d", i)
				keys[i] = k
				v := fmt.Appendf(nil, `{"id":%d,"k":"val-%05d","n":%d}`, i, i%97, i*3)
				if err := b.Put(k, v); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatal(err)
	}
	return tbl, f, keys
}

func BenchmarkTableRCUAppendRawParallel(b *testing.B) {
	for _, mode := range []struct {
		name     string
		buffered bool
	}{
		{"sync", false},
		{"buffered", true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			tbl, f, keys := openRCUBenchTable(b, 4096, mode.buffered)
			defer func() { _ = tbl.Close(); _ = f.Close() }()
			mask := uint64(len(keys) - 1)
			var seq atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				buf := make([]byte, 0, 256)
				id := seq.Add(1)
				idx := id * 2654435761
				for pb.Next() {
					idx++
					out, found, err := tbl.AppendRaw(buf[:0], keys[idx&mask])
					if err != nil || !found || len(out) == 0 {
						b.Fatalf("AppendRaw failed: found=%v err=%v len=%d", found, err, len(out))
					}
					buf = out
				}
			})
		})
	}
}

func BenchmarkTableRCUContainsKeyParallel(b *testing.B) {
	tbl, f, keys := openRCUBenchTable(b, 4096, true)
	defer func() { _ = tbl.Close(); _ = f.Close() }()
	mask := uint64(len(keys) - 1)
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := seq.Add(1) * 2654435761
		for pb.Next() {
			idx++
			found, err := tbl.ContainsKey(keys[idx&mask])
			if err != nil || !found {
				b.Fatalf("ContainsKey failed: found=%v err=%v", found, err)
			}
		}
	})
}

func BenchmarkTableRCUSnapshotIntoParallel(b *testing.B) {
	for _, mode := range []struct {
		name     string
		buffered bool
	}{
		{"sync", false},
		{"buffered", true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			tbl, f, _ := openRCUBenchTable(b, 4096, mode.buffered)
			defer func() { _ = tbl.Close(); _ = f.Close() }()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var snap Snapshot
				for pb.Next() {
					if err := tbl.SnapshotInto(&snap); err != nil {
						b.Fatalf("SnapshotInto: %v", err)
					}
					if err := snap.Close(); err != nil {
						b.Fatalf("Close: %v", err)
					}
				}
			})
		})
	}
}

func TestTableRCUZeroAllocs(t *testing.T) {
	for _, mode := range []struct {
		name     string
		buffered bool
	}{
		{"sync", false},
		{"buffered", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			tbl, f, keys := openRCUBenchTable(t, 512, mode.buffered)
			defer func() { _ = tbl.Close(); _ = f.Close() }()
			key := keys[123]
			buf := make([]byte, 0, 256)
			var snap Snapshot

			// Warm up once.
			if out, ok, err := tbl.AppendRaw(buf[:0], key); err != nil || !ok || len(out) == 0 {
				t.Fatalf("warm AppendRaw failed: ok=%v err=%v", ok, err)
			}
			if ok, err := tbl.ContainsKey(key); err != nil || !ok {
				t.Fatalf("warm ContainsKey failed: ok=%v err=%v", ok, err)
			}
			if err := tbl.SnapshotInto(&snap); err != nil {
				t.Fatal(err)
			}
			if err := snap.Close(); err != nil {
				t.Fatal(err)
			}

			if allocs := alloctest.PerRun(100, func() {
				out, ok, err := tbl.AppendRaw(buf[:0], key)
				if err != nil || !ok || len(out) == 0 {
					t.Fatalf("AppendRaw failed: ok=%v err=%v", ok, err)
				}
				buf = out
			}); allocs != 0 {
				t.Fatalf("AppendRaw allocs/run = %v, want 0", allocs)
			}

			if allocs := alloctest.PerRun(100, func() {
				ok, err := tbl.ContainsKey(key)
				if err != nil || !ok {
					t.Fatalf("ContainsKey failed: ok=%v err=%v", ok, err)
				}
			}); allocs != 0 {
				t.Fatalf("ContainsKey allocs/run = %v, want 0", allocs)
			}

			if allocs := alloctest.PerRun(100, func() {
				if err := tbl.SnapshotInto(&snap); err != nil {
					t.Fatalf("SnapshotInto: %v", err)
				}
				if err := snap.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}); allocs != 0 {
				t.Fatalf("SnapshotInto+Close allocs/run = %v, want 0", allocs)
			}
		})
	}
}

func TestTableRCU64SlotNoOverflow(t *testing.T) {
	var epochs primaryRCUEpochs
	var held [32]primaryRCUEpoch
	for i := range held {
		ep, ok := epochs.Enter(uint64(i + 1))
		if !ok {
			t.Fatalf("Enter(%d) failed unexpectedly with 64 slots", i+1)
		}
		held[i] = ep
	}
	if !epochs.AnyActive() {
		t.Fatal("expected AnyActive() == true")
	}
	if got := epochs.Minimum(100); got != 1 {
		t.Fatalf("Minimum(100) = %d, want 1", got)
	}
	stats := epochs.Stats(100)
	if stats.Active != 32 || stats.MinimumGeneration != 1 {
		t.Fatalf("Stats(100) = %+v, want active=32 min=1", stats)
	}
	for i := range held {
		held[i].Exit()
	}
	if epochs.AnyActive() {
		t.Fatal("expected AnyActive() == false after releasing all slots")
	}
}

func TestTableRCUConcurrentReadersWritersCheckpointsSplitsClose(t *testing.T) {
	tbl, f, keys := openRCUBenchTable(t, 1024, true)
	done := make(chan struct{})
	errCh := make(chan error, 32)
	report := func(err error) {
		if err == nil {
			return
		}
		select {
		case errCh <- err:
		default:
		}
	}

	var readersDone atomic.Int32
	const numReaders = 12
	for r := range numReaders {
		go func(id int) {
			defer readersDone.Add(1)
			buf := make([]byte, 0, 256)
			var snap Snapshot
			idx := uint64(id * 97)
			for {
				select {
				case <-done:
					return
				default:
				}
				idx++
				k := keys[idx%uint64(len(keys))]
				out, _, err := tbl.AppendRaw(buf[:0], k)
				if err != nil {
					report(err)
					return
				}
				buf = out
				if _, err := tbl.ContainsKey(k); err != nil {
					report(err)
					return
				}
				if idx%7 == 0 {
					if err := tbl.SnapshotInto(&snap); err != nil {
						report(err)
						return
					}
					if idx%21 == 0 {
						var seen int
						if err := snap.RangeRaw(func(_, _ []byte) error {
							seen++
							return nil
						}); err != nil {
							_ = snap.Close()
							report(err)
							return
						}
					}
					if err := snap.Close(); err != nil {
						report(err)
						return
					}
				}
			}
		}(r)
	}

	var writersDone atomic.Int32
	for w := range 2 {
		go func(id int) {
			defer writersDone.Add(1)
			for round := range 25 {
				base := 1024 + id*1000 + round*16
				if err := tbl.Update(func(b *WriteBatch) error {
					for i := range 16 {
						k := fmt.Appendf(nil, "k%08d", base+i)
						v := fmt.Appendf(nil, `{"id":%d,"w":%d,"r":%d}`, base+i, id, round)
						if err := b.Put(k, v); err != nil {
							return err
						}
					}
					// Also overwrite and delete an existing key occasionally.
					if round%2 == 0 {
						if err := b.Put(keys[(round+id*31)%len(keys)], fmt.Appendf(nil, `{"id":%d,"upd":%d}`, round, id)); err != nil {
							return err
						}
					} else {
						if err := b.Delete(keys[(round+id*53)%len(keys)]); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					report(err)
					return
				}
			}
		}(w)
	}

	compactDone := make(chan struct{})
	go func() {
		defer close(compactDone)
		for range 4 {
			if err := tbl.Flush(); err != nil {
				report(err)
				return
			}
			if _, err := tbl.CompactOnline(); err != nil && !errors.Is(err, storeio.ErrGenerationMigrationStarved) {
				report(err)
				return
			}
		}
	}()

	<-compactDone
	for writersDone.Load() < 2 {
		select {
		case err := <-errCh:
			close(done)
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		default:
		}
	}
	close(done)
	for readersDone.Load() < numReaders {
	}
	select {
	case err := <-errCh:
		_ = tbl.Close()
		_ = f.Close()
		t.Fatal(err)
	default:
	}
	if err := tbl.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if report, err := Verify(f); err != nil || !report.OK() {
		_ = f.Close()
		t.Fatalf("Verify failed: err=%v findings=%+v", err, report.Findings)
	}
	_ = f.Close()
}
