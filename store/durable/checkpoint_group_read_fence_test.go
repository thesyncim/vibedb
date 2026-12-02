package durable

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// readFenceGroup is a two-member checkpoint group in one of the two replicated
// apply modes: journal-backed (BufferedJournalWrites, certificate + member
// recovery journals) or WAL-backed (exact-root vector, no member journals).
type readFenceGroup struct {
	dir       string
	walBacked bool
	system    *Collection
	user      *Collection
	files     []*os.File
	log       *TxnLog
	group     *CheckpointGroup
	members   []NamedCollection
	applied   uint64
	limits    TxnLimits
}

func readFenceMemberOptions(walBacked, opaque bool) Options {
	o := Options{
		OpaqueValues:      opaque,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
		MaxSnapshotLeases: 256,
		MaxRetiredExtents: 4096,
	}
	if walBacked {
		o.Durability = DurabilityBufferedVisible
	} else {
		o.Durability = DurabilitySync
		o.SealedRecoveryJournalBytes = 16 << 20
		o.PortableSealedCapacity = true
	}
	return o
}

func readFenceTxnLogOptions(walBacked bool) TxnLogOptions {
	if walBacked {
		return TxnLogOptions{}
	}
	return TxnLogOptions{Capacity: 1 << 20, SealedCapacity: true, PortableCapacity: true}
}

func readFenceGroupOptions(walBacked bool, every uint64) CheckpointGroupOptions {
	return CheckpointGroupOptions{
		CheckpointEvery:       every,
		WALBacked:             walBacked,
		BufferedJournalWrites: !walBacked,
		OverlaySlotGeometry:   true,
	}
}

func newReadFenceGroup(t testing.TB, walBacked bool, every uint64) *readFenceGroup {
	t.Helper()
	f := &readFenceGroup{
		dir: t.TempDir(), walBacked: walBacked,
		limits: TxnLimits{MaxCollections: 4, MaxDocuments: 1024, MaxBytes: 4 << 20},
	}
	open := func(name string, opaque bool) *Collection {
		file, err := os.OpenFile(
			filepath.Join(f.dir, name+".vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		f.files = append(f.files, file)
		c, err := Create(file, readFenceMemberOptions(walBacked, opaque))
		if err != nil {
			t.Fatalf("Create(%s): %v", name, err)
		}
		return c
	}
	f.system = open("system", true)
	f.user = open("user", false)
	log, err := NewTxnLog(f.dir, readFenceTxnLogOptions(walBacked))
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	f.log = log
	f.members = []NamedCollection{
		{Name: "system", Collection: f.system},
		{Name: "user", Collection: f.user},
	}
	f.group, err = NewCheckpointGroup(log, f.members, readFenceGroupOptions(walBacked, every))
	if err != nil {
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(f.close)
	return f
}

func (f *readFenceGroup) close() {
	if f.group != nil {
		_ = f.group.Close()
	}
	if f.log != nil {
		_ = f.log.Close()
	}
	for _, c := range []*Collection{f.system, f.user} {
		if c != nil {
			_ = c.Close()
		}
	}
	for _, file := range f.files {
		_ = file.Close()
	}
	f.group, f.log, f.system, f.user, f.files = nil, nil, nil, nil, nil
}

// apply publishes one replicated apply index writing the system state row
// plus fn's user mutations.
func (f *readFenceGroup) apply(t testing.TB, fn func(user *WriteBatch) error) {
	t.Helper()
	f.applied++
	applied := f.applied
	err := f.group.UpdateConsecutive(applied, applied, f.members, f.limits,
		func(db *DatabaseBatch) error {
			sb, err := db.CollectionHandle(f.system)
			if err != nil {
				return err
			}
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], applied)
			if err := sb.Put([]byte("state"), buf[:]); err != nil {
				return err
			}
			ub, err := db.CollectionHandle(f.user)
			if err != nil {
				return err
			}
			return fn(ub)
		})
	if err != nil {
		t.Fatalf("UpdateConsecutive(%d): %v", applied, err)
	}
}

// syncs is every device/journal/certificate sync issued by the group and its
// members since open.
func (f *readFenceGroup) syncs() uint64 {
	total := uint64(0)
	for _, c := range []*Collection{f.system, f.user} {
		s := c.syncCounters.Snapshot()
		total += s.DataBarriers + s.RootSyncs + s.MaterializationBarriers +
			s.MaterializationRootSyncs + s.JournalSyncs + s.JournalHeaderSyncs
	}
	g := f.group.Stats()
	return total + g.MarkerSyncs + g.CertificateSyncs
}

func readFenceKey(i int) []byte { return []byte(fmt.Sprintf("user-key-%08d", i)) }

func readFenceDoc(i, version int) []byte {
	return []byte(fmt.Sprintf(`{"id":%d,"v":%d}`, i, version))
}

// grow inserts rows until the user member has a structural deferred lane
// (pending parents) or the bound is reached; it reports whether the lane is
// unrooted.
func (f *readFenceGroup) growUntilUnrooted(t testing.TB, start, limit int) (int, bool) {
	t.Helper()
	next := start
	for next < limit {
		lo := next
		f.apply(t, func(ub *WriteBatch) error {
			for i := lo; i < lo+64 && i < limit; i++ {
				if err := ub.Put(readFenceKey(i), readFenceDoc(i, 0)); err != nil {
					return err
				}
			}
			return nil
		})
		next = min(lo+64, limit)
		f.user.writer.Lock()
		unrooted := len(f.user.primaryPendingParents) != 0
		f.user.writer.Unlock()
		if unrooted {
			return next, true
		}
	}
	return next, false
}

func readFenceModes() []struct {
	name      string
	walBacked bool
} {
	return []struct {
		name      string
		walBacked bool
	}{{"journal", false}, {"wal", true}}
}

// TestCheckpointGroupReadAfterWriteSyncCounts reports and bounds the device
// syncs one read after one group write costs in each replicated apply mode.
func TestCheckpointGroupReadAfterWriteSyncCounts(t *testing.T) {
	for _, mode := range readFenceModes() {
		t.Run(mode.name, func(t *testing.T) {
			f := newReadFenceGroup(t, mode.walBacked, 1<<20)
			next, unrooted := f.growUntilUnrooted(t, 0, 4096)
			if err := f.group.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			// write, then snapshot cut
			f.apply(t, func(ub *WriteBatch) error { return ub.Put(readFenceKey(1), readFenceDoc(1, 1)) })
			before := f.syncs()
			var cut DatabaseSnapshot
			if err := SnapshotCollectionsInto(&cut, f.members); err != nil {
				t.Fatalf("SnapshotCollectionsInto: %v", err)
			}
			_ = cut.Close()
			snapshotSyncs := f.syncs() - before

			// write, then point read
			f.apply(t, func(ub *WriteBatch) error { return ub.Put(readFenceKey(2), readFenceDoc(2, 1)) })
			before = f.syncs()
			if _, _, err := f.user.AppendRaw(nil, readFenceKey(2)); err != nil {
				t.Fatalf("AppendRaw: %v", err)
			}
			pointSyncs := f.syncs() - before

			// write (structural), then current scan on an unrooted lane
			next, unrooted = f.growUntilUnrooted(t, next, next+4096)
			before = f.syncs()
			rows := 0
			if err := f.user.RangeRawCurrent(func(_, _ []byte) error { rows++; return nil }); err != nil {
				t.Fatalf("RangeRawCurrent: %v", err)
			}
			scanSyncs := f.syncs() - before
			t.Logf("mode=%s snapshot-after-write=%d point-after-write=%d "+
				"current-scan-after-write=%d (unrooted=%v rows=%d)",
				mode.name, snapshotSyncs, pointSyncs, scanSyncs, unrooted, rows)
			if rows != next {
				t.Fatalf("current scan rows = %d, want %d", rows, next)
			}
			if snapshotSyncs != 0 || pointSyncs != 0 || scanSyncs != 0 {
				t.Fatalf("reads after a write synced: snapshot=%d point=%d scan=%d",
					snapshotSyncs, pointSyncs, scanSyncs)
			}
		})
	}
}

// TestCheckpointGroupCurrentReadsAllocationFree keeps the warmed point read
// and current scan of a group member allocation-free while the group carries
// an uncertified suffix.
func TestCheckpointGroupCurrentReadsAllocationFree(t *testing.T) {
	for _, mode := range readFenceModes() {
		t.Run(mode.name, func(t *testing.T) {
			f := newReadFenceGroup(t, mode.walBacked, 1<<20)
			f.apply(t, func(ub *WriteBatch) error {
				for i := range 200 {
					if err := ub.Put(readFenceKey(i), readFenceDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			})
			if err := f.group.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			f.apply(t, func(ub *WriteBatch) error { return ub.Put(readFenceKey(3), readFenceDoc(3, 1)) })
			key := readFenceKey(3)
			point := make([]byte, 0, 256)
			var scratch []byte
			visit := func(_, _ []byte) error { return nil }
			var err error
			// Warm: the first scan may fold a deferred lane and size scratch.
			if scratch, err = f.user.RangeRawCurrentBuffer(scratch, visit); err != nil {
				t.Fatal(err)
			}
			syncs := f.syncs()
			if allocs := testing.AllocsPerRun(100, func() {
				if _, _, err := f.user.AppendRaw(point[:0], key); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("point read allocated %.1f times per run", allocs)
			}
			if allocs := testing.AllocsPerRun(20, func() {
				if scratch, err = f.user.RangeRawCurrentBuffer(scratch, visit); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("current scan allocated %.1f times per run", allocs)
			}
			if got := f.syncs() - syncs; got != 0 {
				t.Fatalf("warmed reads issued %d syncs", got)
			}
		})
	}
}

// checkpointCount is the number of group checkpoints that advanced the
// certificate or root vector: cadence, pressure, marker, explicit, and the
// certification-only structural path each count once.
func (f *readFenceGroup) checkpointCount() uint64 {
	s := f.group.Stats()
	return s.Checkpoints + s.PhysicalCheckpoints
}

// explicitCheckpointCount counts group checkpoints requested through
// CheckpointGroup.Checkpoint, which is how a pressured read reaches one.
func (f *readFenceGroup) explicitCheckpointCount() uint64 {
	return f.group.Stats().ExplicitCheckpoints
}

// TestCheckpointGroupWriteThenReadLoopSyncsOnlyAtCheckpoints alternates one
// group write with one snapshot read and one current scan. A read may sync
// only when it trips bounded pressure, and then only through a counted group
// checkpoint; the measured ratio of reads per such checkpoint is reported.
func TestCheckpointGroupWriteThenReadLoopSyncsOnlyAtCheckpoints(t *testing.T) {
	const iterations = 600
	for _, mode := range readFenceModes() {
		t.Run(mode.name, func(t *testing.T) {
			f := newReadFenceGroup(t, mode.walBacked, 128)
			f.apply(t, func(ub *WriteBatch) error {
				for i := range 256 {
					if err := ub.Put(readFenceKey(i), readFenceDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			})
			var cut DatabaseSnapshot
			readCheckpoints, readSyncs := uint64(0), uint64(0)
			writeSyncs := uint64(0)
			var maxQuiet, maxTripped time.Duration
			next, oldest := 256, 256
			for i := range iterations {
				before := f.syncs()
				f.apply(t, func(ub *WriteBatch) error {
					// Mixed churn: overwrite, grow by two, and delete the
					// oldest grown row so structural lanes appear between reads.
					switch i % 3 {
					case 0:
						return ub.Put(readFenceKey(i%256), readFenceDoc(i%256, i))
					case 1:
						if err := ub.Put(readFenceKey(next), readFenceDoc(next, i)); err != nil {
							return err
						}
						next++
						err := ub.Put(readFenceKey(next), readFenceDoc(next, i))
						next++
						return err
					default:
						oldest++
						return ub.Delete(readFenceKey(oldest - 1))
					}
				})
				writeSyncs += f.syncs() - before

				before = f.syncs()
				checkpoints := f.checkpointCount()
				explicit := f.explicitCheckpointCount()
				started := time.Now()
				if err := SnapshotCollectionsInto(&cut, f.members); err != nil {
					t.Fatalf("SnapshotCollectionsInto: %v", err)
				}
				_ = cut.Close()
				if err := f.user.RangeRawCurrent(func(_, _ []byte) error { return nil }); err != nil {
					t.Fatalf("RangeRawCurrent: %v", err)
				}
				elapsed := time.Since(started)
				synced := f.syncs() - before
				tripped := f.checkpointCount() - checkpoints
				readSyncs += synced
				readCheckpoints += f.explicitCheckpointCount() - explicit
				if tripped == 0 {
					maxQuiet = max(maxQuiet, elapsed)
				} else {
					maxTripped = max(maxTripped, elapsed)
				}
				if synced != 0 && tripped == 0 {
					t.Fatalf("iteration %d: read issued %d syncs without a group checkpoint", i, synced)
				}
			}
			ratio := "none"
			if readCheckpoints != 0 {
				ratio = fmt.Sprintf("%.1f", float64(iterations)/float64(readCheckpoints))
			}
			stats := f.group.Stats()
			t.Logf("mode=%s iterations=%d read-syncs=%d read-group-checkpoints=%d reads-per-read-checkpoint=%s "+
				"write-syncs=%d periodic=%d pressure=%d max-read-latency(no checkpoint)=%v "+
				"max-read-latency(tripped checkpoint)=%v",
				mode.name, iterations, readSyncs, readCheckpoints, ratio, writeSyncs,
				stats.PeriodicCheckpoints, stats.PressureCheckpoints, maxQuiet, maxTripped)
		})
	}
}

// BenchmarkCurrentScanPrefixProbe measures the apply-time prefix probe as it
// runs today: a full RangeRawCurrent scan filtered by prefix, with no match.
// Its cost grows with the member's row count, not with the matches.
func BenchmarkCurrentScanPrefixProbe(b *testing.B) {
	for _, rows := range []int{1_000, 100_000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			f := newReadFenceGroup(b, true, 1<<20)
			for start := 0; start < rows; start += 500 {
				lo := start
				f.apply(b, func(ub *WriteBatch) error {
					for i := lo; i < lo+500 && i < rows; i++ {
						if err := ub.Put(readFenceKey(i), readFenceDoc(i, 0)); err != nil {
							return err
						}
					}
					return nil
				})
			}
			if err := f.group.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			prefix := []byte("absent-prefix")
			var scratch []byte
			var err error
			visit := func(key, _ []byte) error {
				if len(key) >= len(prefix) && string(key[:len(prefix)]) == string(prefix) {
					return errReadFenceStop
				}
				return nil
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if scratch, err = f.user.RangeRawCurrentBuffer(scratch, visit); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

var errReadFenceStop = fmt.Errorf("read fence: stop")

// BenchmarkCheckpointGroupWriteThenRead measures one group write followed by
// one snapshot-cut read, reporting device syncs per iteration.
func BenchmarkCheckpointGroupWriteThenRead(b *testing.B) {
	for _, mode := range readFenceModes() {
		b.Run(mode.name, func(b *testing.B) {
			f := newReadFenceGroup(b, mode.walBacked, 1024)
			f.apply(b, func(ub *WriteBatch) error {
				for i := range 256 {
					if err := ub.Put(readFenceKey(i), readFenceDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			})
			var cut DatabaseSnapshot
			start := f.syncs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f.apply(b, func(ub *WriteBatch) error {
					return ub.Put(readFenceKey(i%256), readFenceDoc(i%256, i))
				})
				if err := SnapshotCollectionsInto(&cut, f.members); err != nil {
					b.Fatalf("SnapshotCollectionsInto: %v", err)
				}
				_ = cut.Close()
			}
			b.StopTimer()
			b.ReportMetric(float64(f.syncs()-start)/float64(b.N), "syncs/op")
		})
	}
}
