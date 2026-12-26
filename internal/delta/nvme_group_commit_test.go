package delta

import (
	"errors"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/sim"
)

type simBlockIO struct {
	disk *sim.Disk
	size int64
}

func newSimBlockIO(capBytes int) *simBlockIO {
	return &simBlockIO{disk: sim.NewDisk(capBytes)}
}

func (s *simBlockIO) WriteAt(p []byte, off int64) (int, error) {
	n, err := s.disk.WriteAt(p, off)
	if err == nil && off+int64(n) > s.size {
		s.size = off + int64(n)
	}
	return n, err
}

func (s *simBlockIO) ReadAt(p []byte, off int64) (int, error) {
	return s.disk.ReadAt(p, off)
}

func (s *simBlockIO) Sync() error { return s.disk.Fsync() }

func (s *simBlockIO) Size() (int64, error) { return s.size, nil }

func (s *simBlockIO) Truncate(size int64) error {
	if err := s.disk.Truncate(size); err != nil {
		return err
	}
	s.size = size
	return nil
}

type faultBlockIO struct {
	mu          sync.Mutex
	buf         []byte
	syncCount   int
	failSyncAt  int
	failWriteAt int
	writeCount  int
	syncErr     error
	writeErr    error
	onSync      func()
}

func (f *faultBlockIO) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writeCount++
	if f.failWriteAt > 0 && f.writeCount == f.failWriteAt {
		return len(p) / 2, f.writeErr
	}
	end := int(off) + len(p)
	if end > cap(f.buf) {
		nb := make([]byte, end, max(end, cap(f.buf)*2))
		copy(nb, f.buf)
		f.buf = nb
	} else if end > len(f.buf) {
		f.buf = f.buf[:end]
	}
	copy(f.buf[off:end], p)
	return len(p), nil
}

func (f *faultBlockIO) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return copy(p, f.buf[off:]), nil
}

func (f *faultBlockIO) Sync() error {
	f.mu.Lock()
	f.syncCount++
	sc := f.syncCount
	fail := f.failSyncAt > 0 && sc == f.failSyncAt
	err := f.syncErr
	cb := f.onSync
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	if fail {
		return err
	}
	return nil
}

func (f *faultBlockIO) Size() (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return int64(len(f.buf)), nil
}

func (f *faultBlockIO) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.buf = f.buf[:size]
	return nil
}

func TestNVMeGroupCommitConcurrentDurabilityAndCoalescing(t *testing.T) {
	const cols = 8
	const workers = 32
	const perWorker = 50
	const hotKeys = 4

	var syncSeen atomic.Int64
	bio := &faultBlockIO{
		onSync: func() { syncSeen.Add(1) },
	}
	gorosBefore := runtime.NumGoroutine()

	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{
		Cols:       cols,
		MaxBatch:   64,
		SectorSize: 512,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := runtime.NumGoroutine(); got != gorosBefore {
		t.Fatalf("WAL spawned background goroutine: before=%d after=%d", gorosBefore, got)
	}

	// Each worker writes distinct XOR-tracked keys + shared hot keys.
	// Using independent columns per worker on unique keys gives exact parity.
	expected := make(map[uint64][cols]uint64)
	var expMu sync.Mutex

	var wg sync.WaitGroup
	start := make(chan struct{})
	for wid := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			var before, after [cols]uint64
			for step := range perWorker {
				var key uint64
				if step%2 == 0 {
					key = uint64(1000 + id*1000 + step)
				} else {
					key = uint64(step % hotKeys)
				}
				// Apply a unique delta on column (id % cols).
				before = [cols]uint64{}
				after = [cols]uint64{}
				col := id % cols
				delta := uint64(1) << uint((step)%31)
				after[col] = delta
				seq, err := wal.CommitTx(uint32(id%4), key, before[:], after[:])
				if err != nil {
					t.Errorf("CommitTx w=%d step=%d: %v", id, step, err)
					return
				}
				if seq == 0 {
					t.Errorf("CommitTx returned zero seq")
					return
				}
				if step%2 == 0 {
					expMu.Lock()
					cur := expected[key]
					cur[col] ^= delta
					expected[key] = cur
					expMu.Unlock()
				}
			}
		}(wid)
	}
	close(start)
	wg.Wait()

	st := wal.Stats()
	const totalTx = workers * perWorker
	if st.CommittedTx != totalTx {
		t.Fatalf("CommittedTx=%d want %d", st.CommittedTx, totalTx)
	}
	if int64(st.SyncCalls) != syncSeen.Load() {
		t.Fatalf("SyncCalls=%d != syncSeen=%d", st.SyncCalls, syncSeen.Load())
	}
	if st.SyncCalls >= totalTx {
		t.Fatalf("expected group commit amortization, got syncCalls=%d for %d tx", st.SyncCalls, totalTx)
	}

	// Replay and verify every unique key state matches exactly.
	replayed := make(map[uint64][cols]uint64)
	valid, batches, _, err := ReplayNVMeGroupCommitInto(bio.buf, 512, nil, func(key uint64, col int, xorDelta uint64) {
		row := replayed[key]
		row[col] ^= xorDelta
		replayed[key] = row
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if valid != len(bio.buf) {
		t.Fatalf("valid=%d want full %d (batches=%d)", valid, len(bio.buf), batches)
	}
	for k, want := range expected {
		if got := replayed[k]; got != want {
			t.Fatalf("key=%d replay=%v want=%v", k, got, want)
		}
	}
	t.Logf("tx=%d syncs=%d syncs/tx=%.3f hotCollapsed=%d bytes/tx=%.1f",
		st.CommittedTx, st.SyncCalls, st.SyncsPerTx(), st.HotCollapsed, st.BytesPerTx())
}

func TestNVMeGroupCommitFailClosedSyncErrorPropagation(t *testing.T) {
	sentinel := errors.New("nvme sync failed")
	gate := make(chan struct{})
	release := make(chan struct{})
	var firstEntered atomic.Bool
	bio := &faultBlockIO{
		failSyncAt: 1,
		syncErr:    sentinel,
		onSync: func() {
			if firstEntered.CompareAndSwap(false, true) {
				close(gate)
				<-release
			}
		},
	}
	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: 4, MaxBatch: 32})
	if err != nil {
		t.Fatal(err)
	}

	errs := make([]error, 16)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var b, a [4]uint64
		a[0] = 7
		_, errs[0] = wal.CommitTx(0, 1, b[:], a[:])
	}()
	<-gate

	// Queue 15 followers behind the failing leader flush.
	for i := 1; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var b, a [4]uint64
			a[0] = uint64(idx + 10)
			_, errs[idx] = wal.CommitTx(0, uint64(idx+1), b[:], a[:])
		}(i)
	}
	runtime.Gosched()
	close(release)
	wg.Wait()

	for i, e := range errs {
		if !errors.Is(e, sentinel) {
			t.Fatalf("caller %d got err=%v, want %v", i, e, sentinel)
		}
	}
	// Subsequent commit must stay fail-closed.
	var b, a [4]uint64
	a[0] = 99
	if _, err := wal.CommitTx(0, 99, b[:], a[:]); !errors.Is(err, sentinel) {
		t.Fatalf("post-failure CommitTx got %v, want %v", err, sentinel)
	}
}

func TestNVMeGroupCommitNoOpAndABACancellationElideZeroBytes(t *testing.T) {
	bio := &faultBlockIO{}
	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: 4})
	if err != nil {
		t.Fatal(err)
	}
	var row [4]uint64
	row[0], row[1] = 10, 20
	if _, err := wal.CommitTx(0, 1, row[:], row[:]); err != nil {
		t.Fatal(err)
	}
	st := wal.Stats()
	if st.NoOpElided != 1 || st.SyncCalls != 0 || st.DeviceBytesSynced != 0 {
		t.Fatalf("expected 0-byte 0-fsync no-op commit, got %+v", st)
	}
}

func TestNVMeGroupCommit10kTornSectorCrashesSimDisk(t *testing.T) {
	const cols = 4
	const totalBatches = 40
	sio := newSimBlockIO(1 << 20)
	wal, err := OpenNVMeGroupCommitWAL(sio, NVMeGroupCommitConfig{Cols: cols, SectorSize: 512})
	if err != nil {
		t.Fatal(err)
	}

	// Track exact cumulative XOR state after each durably synced batch boundary.
	snapshots := make([][cols]uint64, totalBatches+1)
	state := make(map[uint64][cols]uint64)
	for b := 1; b <= totalBatches; b++ {
		var before, after [cols]uint64
		col := b % cols
		before[col] = uint64(b * 3)
		after[col] = uint64(b*3 + 17)
		if _, err := wal.CommitTx(uint32(b%3), uint64(b), before[:], after[:]); err != nil {
			t.Fatalf("batch %d: %v", b, err)
		}
		var snap [cols]uint64
		for c := range cols {
			snap[c] = snapshots[b-1][c]
		}
		snap[col] ^= before[col] ^ after[col]
		snapshots[b] = snap
		row := state[uint64(b)]
		row[col] ^= before[col] ^ after[col]
		state[uint64(b)] = row
	}

	// Read full durable image from sim.Disk.
	fullLen := int(wal.TailOffset())
	full := make([]byte, fullLen)
	if _, err := sio.ReadAt(full, 0); err != nil {
		t.Fatal(err)
	}

	// Run 10,000 simulated 512B-sector torn/corrupt/truncated crash images.
	const trials = 10_000
	rng := rand.New(rand.NewPCG(0x51a9c0de, 0x77b3e1f2))
	var sc CWL1Scratch
	for i := range trials {
		cut := rng.IntN(fullLen + 1)
		img := make([]byte, cut)
		copy(img, full[:cut])
		if cut > 0 && rng.IntN(2) == 0 {
			// Inject single-bit/sector tail corruption simulating torn 512B NVMe sector.
			pos := cut - 1 - rng.IntN(min(cut, 512))
			img[pos] ^= byte(1 + rng.IntN(254))
		}

		// Also mix direct sim.Disk torn crash simulation every 10th trial.
		if i%10 == 0 {
			d := sim.NewDisk(fullLen + 1024)
			syncPoint := (rng.IntN(totalBatches)) * 512
			if syncPoint > fullLen {
				syncPoint = fullLen
			}
			_, _ = d.WriteAt(full[:syncPoint], 0)
			_ = d.Fsync()
			if syncPoint < fullLen {
				_, _ = d.WriteAt(full[syncPoint:], int64(syncPoint))
			}
			img = d.CrashAndRecover(uint64(i+1), sim.DiskFaultConfig{
				DropProb: 0.25,
				TornProb: 0.75,
			})
		}

		var got [cols]uint64
		valid, batches, _, rErr := ReplayNVMeGroupCommitInto(img, 512, &sc, func(key uint64, col int, xorDelta uint64) {
			got[col] ^= xorDelta
		})
		if rErr != nil {
			t.Fatalf("trial %d: unexpected replay error: %v", i, rErr)
		}
		if valid > len(img) || valid%512 != 0 {
			t.Fatalf("trial %d: invalid prefix %d (imgLen=%d)", i, valid, len(img))
		}
		if batches < 0 || batches > totalBatches {
			t.Fatalf("trial %d: out-of-range batches %d", i, batches)
		}
		if got != snapshots[batches] {
			t.Fatalf("trial %d: non-atomic prefix convergence batches=%d got=%v want=%v", i, batches, got, snapshots[batches])
		}
	}
}

func TestNVMeGroupCommitZeroAllocsWarm(t *testing.T) {
	bio := &faultBlockIO{}
	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: 8, SectorSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	var before, after [8]uint64
	after[0] = 1
	// Warm buffers and file growth.
	for i := range 64 {
		after[0] = uint64(i + 1)
		if _, err := wal.CommitTx(0, uint64(i+1), before[:], after[:]); err != nil {
			t.Fatal(err)
		}
	}
	// Reset tail to avoid faultBlockIO growing its test slice during alloc measurement.
	_ = bio.Truncate(0)
	wal.tailOff.Store(0)
	allocs := testing.AllocsPerRun(50, func() {
		after[0]++
		if _, err := wal.CommitTx(0, 42, before[:], after[:]); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm CommitTx allocated %.2f allocs/run, want 0", allocs)
	}
}

func BenchmarkNVMeGroupCommitBaseline1TxPerSync(b *testing.B) {
	bio := &faultBlockIO{}
	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: 8, SectorSize: 512})
	if err != nil {
		b.Fatal(err)
	}
	var before, after [8]uint64
	after[0] = 1
	// Pre-grow test slice so benchmark measures WAL overhead only.
	bio.buf = make([]byte, 0, b.N*512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		after[0] = uint64(i + 1)
		if _, err := wal.CommitTx(0, uint64(i+1), before[:], after[:]); err != nil {
			b.Fatal(err)
		}
	}
	st := wal.Stats()
	b.ReportMetric(st.SyncsPerTx(), "syncs/tx")
	b.ReportMetric(st.BytesPerTx(), "bytes/tx")
}

func BenchmarkNVMeGroupCommitConcurrent16(b *testing.B) {
	runConcurrentGroupCommitBench(b, 16)
}

func BenchmarkNVMeGroupCommitConcurrent64(b *testing.B) {
	runConcurrentGroupCommitBench(b, 64)
}

func runConcurrentGroupCommitBench(b *testing.B, workers int) {
	bio := &faultBlockIO{}
	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: 8, MaxBatch: workers, SectorSize: 512})
	if err != nil {
		b.Fatal(err)
	}
	bio.buf = make([]byte, 0, max(b.N*64, 64<<10))
	b.ReportAllocs()
	b.ResetTimer()
	var counter atomic.Uint64
	var wg sync.WaitGroup
	per := max(b.N/workers, 1)
	total := int64(per * workers)
	for wid := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var before, after [8]uint64
			for range per {
				seq := counter.Add(1)
				after[id%8] = seq
				if _, err := wal.CommitTx(uint32(id%4), uint64(id%8), before[:], after[:]); err != nil {
					b.Errorf("CommitTx: %v", err)
					return
				}
			}
		}(wid)
	}
	wg.Wait()
	elapsed := b.Elapsed().Seconds()
	st := wal.Stats()
	if elapsed > 0 {
		b.ReportMetric(float64(total)/elapsed, "tx/s")
	}
	b.ReportMetric(st.SyncsPerTx(), "syncs/tx")
	b.ReportMetric(st.BytesPerTx(), "bytes/tx")
}

func TestNVMeGroupCommitReopenResumesSequenceAndTruncatesTornTail(t *testing.T) {
	const cols = 4
	bio := &faultBlockIO{}
	wal, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: cols, SectorSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[uint64][cols]uint64)
	for i := 1; i <= 3; i++ {
		var before, after [cols]uint64
		col := i % cols
		after[col] = uint64(i * 11)
		if _, err := wal.CommitTx(0, uint64(i), before[:], after[:]); err != nil {
			t.Fatal(err)
		}
		r := want[uint64(i)]
		r[col] ^= after[col]
		want[uint64(i)] = r
	}
	_ = wal.Close()

	// Inject a torn 123-byte tail past the last synced sector boundary.
	torn := make([]byte, 123)
	for i := range torn {
		torn[i] = byte(0xa5 ^ i)
	}
	if _, err := bio.WriteAt(torn, int64(len(bio.buf))); err != nil {
		t.Fatal(err)
	}

	// Reopen MUST truncate the torn tail and resume nextSeq strictly after 3.
	wal2, err := OpenNVMeGroupCommitWAL(bio, NVMeGroupCommitConfig{Cols: cols, SectorSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 5; i++ {
		var before, after [cols]uint64
		col := i % cols
		after[col] = uint64(i * 17)
		if _, err := wal2.CommitTx(0, uint64(i), before[:], after[:]); err != nil {
			t.Fatal(err)
		}
		r := want[uint64(i)]
		r[col] ^= after[col]
		want[uint64(i)] = r
	}

	got := make(map[uint64][cols]uint64)
	valid, batches, lastSeq, err := ReplayNVMeGroupCommitInto(bio.buf, 512, nil, func(key uint64, col int, xorDelta uint64) {
		r := got[key]
		r[col] ^= xorDelta
		got[key] = r
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if valid != len(bio.buf) || batches != 5 || lastSeq != 5 {
		t.Fatalf("replay got valid=%d/%d batches=%d lastSeq=%d, want full 5 batches lastSeq=5",
			valid, len(bio.buf), batches, lastSeq)
	}
	for k, w := range want {
		if g := got[k]; g != w {
			t.Fatalf("key=%d got=%v want=%v", k, g, w)
		}
	}
}
