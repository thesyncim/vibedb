// Package resourceguard provides lock-free, bounded-interval process memory
// and filesystem free-space watermark admission control, plus startup
// detection of host limits (cgroup memory, RLIMIT_NOFILE) used to derive
// defaults and to fail closed on an unfittable descriptor budget.
//
// Samples are refreshed at most once per SampleInterval. The memory sample is
// resident anonymous memory: on Linux RssAnon from a retained
// /proc/self/status descriptor (see MemorySource); elsewhere, or when that
// read fails, an upper bound from Go's lock-free runtime/metrics
// (/memory/classes/total:bytes minus heap/released, avoiding ReadMemStats STW
// pauses) plus the storemem and storeio anonymous mmap arena counters, which
// the Go runtime cannot see. Disk uses platform free-space queries. Hot-path
// AdmitRead and AdmitWrite calls perform only atomic loads in steady state.
//
// A serving node also binds the node memory ledger (StartNode): every memory
// sample is passed to nodemem.Ledger.Observe, which sheds running statements
// above the watermark, so the memory bound applies to admitted work and not
// only to new requests.
package resourceguard

import (
	"errors"
	"fmt"
	"io"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
)

var (
	// ErrResourceWatermarkExceeded is the parent sentinel for all watermark rejections.
	ErrResourceWatermarkExceeded = errors.New("vibedb: resource watermark exceeded")
	// ErrMemoryWatermarkExceeded is returned when process memory exceeds MaxMemoryBytes.
	ErrMemoryWatermarkExceeded = fmt.Errorf("%w: memory ceiling exceeded", ErrResourceWatermarkExceeded)
	// ErrDiskWatermarkExceeded is returned when available disk space falls below MinFreeDiskBytes.
	ErrDiskWatermarkExceeded = fmt.Errorf("%w: disk free-space floor breached", ErrResourceWatermarkExceeded)
)

const (
	defaultSampleInterval = 250 * time.Millisecond

	flagMemTripped  = uint64(1 << 0)
	flagDiskTripped = uint64(1 << 1)
	packedTimeShift = 4
)

// Options configures hard process memory and disk free-space watermarks.
// A zero limit disables that check.
type Options struct {
	// MaxMemoryBytes bounds the memory sample described on MemorySource:
	// resident anonymous bytes (Linux RssAnon) or, as an upper-bound fallback,
	// Go-runtime memory not released to the OS plus OffHeapMappedBytes.
	MaxMemoryBytes   uint64
	DiskPath         string
	MinFreeDiskBytes uint64
	SampleInterval   time.Duration

	// DiskGuard, when non-nil, supplies tiered ENOSPC headroom survivability
	// (SoftPressure / HardReserve / Critical emergency headroom) across one or
	// more data/WAL directories for AdmitWrite and AdmitWriteClass.
	DiskGuard *DiskSpaceGuard

	// Ledger, when non-nil, observes every memory sample: a sample above the
	// node plan's watermark sheds in-flight statements (nodemem.Ledger.Observe).
	// The ledger's slow path in turn drives MaybeRefresh, so statement growth
	// samples memory without a timer.
	Ledger *nodemem.Ledger

	// Optional test hooks overriding the OS/runtime samplers.
	sampleMemory func() uint64
	// now overrides the sample clock (nanoseconds); nil uses the wall clock.
	now        func() int64
	sampleDisk func(path string) (uint64, error)
	// statusReader replaces the retained /proc/self/status descriptor; a
	// non-nil value is used on every platform.
	statusReader io.ReaderAt
}

// Snapshot reports the latest observed resource measurements and cumulative
// watermark rejections. MemoryBytes is measured as MemorySource says.
type Snapshot struct {
	MemoryBytes      uint64
	MemorySource     MemorySource
	FreeDiskBytes    uint64
	MaxMemoryBytes   uint64
	MinFreeDiskBytes uint64
	MemoryTripped    bool
	DiskTripped      bool
	DiskTier         DiskTier
	MemoryRejections uint64
	DiskRejections   uint64
}

// Guard enforces process memory and disk free-space admission ceilings with
// cached atomic sampling so hot-path checks incur no syscalls or STW pauses.
type Guard struct {
	// Hot read-only / rarely-written admission state isolated on its own
	// 128-byte cache line so 64-core AdmitRead/AdmitWrite reads stay in L1
	// Shared state without false sharing against refreshMu or reject counters.
	maxMemoryBytes   uint64
	minFreeDiskBytes uint64
	sampleIntervalNS int64
	sampleIntervalUS int64
	diskGuard        *DiskSpaceGuard
	useCoarseClock   bool
	packedState      atomic.Uint64 // bits 4..63: lastSampleMicros, bit 0: memTripped, bit 1: diskTripped
	_                [72]byte

	diskPath     string
	sampleMemory func() uint64
	// now is the sample clock in nanoseconds; tests replace it.
	now        func() int64
	sampleDisk func(path string) (uint64, error)
	status     io.ReaderAt
	ledger     *nodemem.Ledger

	refreshMu sync.Mutex
	// statusBuf is the fixed pread target for status; guarded by refreshMu.
	statusBuf      [procStatusBufBytes]byte
	runtimeSamples [2]metrics.Sample
	memSource      atomic.Uint32
	lastSampleNS   atomic.Int64
	memoryBytes    atomic.Uint64
	freeDisk       atomic.Uint64
	memRejects     atomic.Uint64
	diskRejects    atomic.Uint64
}

// New constructs a Guard and performs one initial sample so watermarks are
// enforced immediately.
func New(opts Options) *Guard {
	interval := opts.SampleInterval
	if interval <= 0 {
		interval = defaultSampleInterval
	}
	status := opts.statusReader
	if status == nil && opts.sampleMemory == nil && opts.MaxMemoryBytes > 0 {
		status = procSelfStatus()
	}
	diskFn := opts.sampleDisk
	if diskFn == nil {
		diskFn = freeDiskBytes
	}
	useCoarse := opts.now == nil && interval >= coarseClockMinInterval
	if useCoarse {
		ensureCoarseClock()
	}
	nowFn := opts.now
	if nowFn == nil {
		nowFn = func() int64 { return time.Now().UnixNano() }
	}
	g := &Guard{
		maxMemoryBytes:   opts.MaxMemoryBytes,
		diskPath:         opts.DiskPath,
		minFreeDiskBytes: opts.MinFreeDiskBytes,
		sampleIntervalNS: interval.Nanoseconds(),
		sampleIntervalUS: interval.Microseconds(),
		diskGuard:        opts.DiskGuard,
		useCoarseClock:   useCoarse,
		sampleMemory:     opts.sampleMemory,
		now:              nowFn,
		sampleDisk:       diskFn,
		status:           status,
		ledger:           opts.Ledger,
	}
	g.Refresh()
	return g
}

func (g *Guard) loadPackedFresh() uint64 {
	packed := g.packedState.Load()
	if g.useCoarseClock && coarseNowMicros()-int64(packed>>packedTimeShift) < g.sampleIntervalUS {
		return packed
	}
	return g.refreshPackedSlow()
}

func (g *Guard) refreshPackedSlow() uint64 {
	if g.useCoarseClock {
		g.maybeRefreshCoarse()
	} else {
		g.maybeRefreshExact()
	}
	return g.packedState.Load()
}

// AdmitRead admits a read operation unless the process memory ceiling is
// currently tripped. Low disk space never blocks reads.
func (g *Guard) AdmitRead() error {
	if g == nil || g.maxMemoryBytes == 0 {
		return nil
	}
	if g.loadPackedFresh()&flagMemTripped != 0 {
		g.memRejects.Add(1)
		return ErrMemoryWatermarkExceeded
	}
	return nil
}

// AdmitWrite admits a user write operation unless either the process memory
// ceiling or the disk free-space floor (or attached DiskSpaceGuard hard
// reserve) is currently tripped.
func (g *Guard) AdmitWrite() error {
	if g == nil || (g.maxMemoryBytes == 0 && g.minFreeDiskBytes == 0 && g.diskGuard == nil) {
		return nil
	}
	packed := g.loadPackedFresh()
	if packed&(flagMemTripped|flagDiskTripped) != 0 {
		return g.rejectWriteTripped(packed)
	}
	if g.diskGuard != nil {
		return g.admitDiskGuardWrite(WriteClassUser)
	}
	return nil
}

func (g *Guard) rejectWriteTripped(packed uint64) error {
	if g.maxMemoryBytes > 0 && packed&flagMemTripped != 0 {
		g.memRejects.Add(1)
		return ErrMemoryWatermarkExceeded
	}
	if g.minFreeDiskBytes > 0 && packed&flagDiskTripped != 0 {
		g.diskRejects.Add(1)
		return ErrDiskWatermarkExceeded
	}
	if g.diskGuard != nil {
		return g.admitDiskGuardWrite(WriteClassUser)
	}
	return nil
}

func (g *Guard) admitDiskGuardWrite(class WriteClass) error {
	if err := g.diskGuard.Admit(class); err != nil {
		g.diskRejects.Add(1)
		return err
	}
	return nil
}

// AdmitWriteClass enforces memory watermarks and tiered disk headroom rules
// for class. WriteClassCritical (Raft WAL, checkpoints, compaction, deletes/GC)
// bypasses disk hard-reserve rejections so the node can always free space and
// recover from ENOSPC pressure.
func (g *Guard) AdmitWriteClass(class WriteClass) error {
	if g == nil {
		return nil
	}
	if class == WriteClassCritical {
		return nil
	}
	if g.maxMemoryBytes > 0 {
		if err := g.AdmitRead(); err != nil {
			return err
		}
	}
	if g.diskGuard != nil {
		if err := g.diskGuard.Admit(class); err != nil {
			g.diskRejects.Add(1)
			return err
		}
		return nil
	}
	return g.admitDiskFloor()
}

// admitDiskFloor applies the legacy free-byte floor (no DiskSpaceGuard).
func (g *Guard) admitDiskFloor() error {
	if g.minFreeDiskBytes == 0 {
		return nil
	}
	packed := g.packedState.Load()
	if g.useCoarseClock {
		if coarseNowMicros()-int64(packed>>packedTimeShift) >= g.sampleIntervalUS {
			g.maybeRefreshCoarse()
			packed = g.packedState.Load()
		}
	} else {
		g.maybeRefreshExact()
		packed = g.packedState.Load()
	}
	if packed&flagDiskTripped != 0 {
		g.diskRejects.Add(1)
		return ErrDiskWatermarkExceeded
	}
	return nil
}

// DiskGuard returns the tiered DiskSpaceGuard attached to g, or nil.
func (g *Guard) DiskGuard() *DiskSpaceGuard {
	if g == nil {
		return nil
	}
	return g.diskGuard
}

// Refresh forces an immediate synchronous sample of configured resources.
func (g *Guard) Refresh() {
	if g == nil {
		return
	}
	g.refreshMu.Lock()
	var nowUS, nowNS int64
	if g.useCoarseClock {
		nowUS = monotonicMicros()
		coarseClockRef.micros.Store(nowUS)
	} else {
		nowNS = g.now()
	}
	g.refreshLocked(nowUS, nowNS)
	g.refreshMu.Unlock()
	if g.diskGuard != nil {
		g.diskGuard.Refresh()
	}
}

// Snapshot returns the most recently sampled values and rejection counts.
func (g *Guard) Snapshot() Snapshot {
	if g == nil {
		return Snapshot{}
	}
	packed := g.packedState.Load()
	diskTripped := packed&flagDiskTripped != 0
	diskTier := DiskTierNormal
	freeDisk := g.freeDisk.Load()
	if g.diskGuard != nil {
		ds := g.diskGuard.Snapshot()
		diskTier = ds.Tier
		if diskTier == DiskTierHardReserve {
			diskTripped = true
		}
		if g.minFreeDiskBytes == 0 {
			freeDisk = ds.MinAvailableBytes
		}
	} else if diskTripped {
		diskTier = DiskTierHardReserve
	}
	return Snapshot{
		MemoryBytes:      g.memoryBytes.Load(),
		MemorySource:     MemorySource(g.memSource.Load()),
		FreeDiskBytes:    freeDisk,
		MaxMemoryBytes:   g.maxMemoryBytes,
		MinFreeDiskBytes: g.minFreeDiskBytes,
		MemoryTripped:    packed&flagMemTripped != 0,
		DiskTripped:      diskTripped,
		DiskTier:         diskTier,
		MemoryRejections: g.memRejects.Load(),
		DiskRejections:   g.diskRejects.Load(),
	}
}

// MaybeRefresh samples if the last sample is older than the sample interval
// and no other goroutine is sampling. It is the node ledger's slow-path
// sampler: lock-free (TryLock) and syscall-free while the sample is fresh.
func (g *Guard) MaybeRefresh() {
	if g == nil {
		return
	}
	if g.useCoarseClock {
		if coarseNowMicros()-int64(g.packedState.Load()>>packedTimeShift) >= g.sampleIntervalUS {
			g.maybeRefreshCoarse()
		}
		return
	}
	g.maybeRefreshExact()
}

func (g *Guard) maybeRefreshCoarse() {
	nowUS := coarseNowMicros()
	if !g.refreshMu.TryLock() {
		return
	}
	defer g.refreshMu.Unlock()
	if nowUS-int64(g.packedState.Load()>>packedTimeShift) < g.sampleIntervalUS {
		return
	}
	g.refreshLocked(nowUS, 0)
}

func (g *Guard) maybeRefreshExact() {
	now := g.now()
	if now-g.lastSampleNS.Load() < g.sampleIntervalNS {
		return
	}
	if !g.refreshMu.TryLock() {
		return
	}
	defer g.refreshMu.Unlock()
	if now-g.lastSampleNS.Load() < g.sampleIntervalNS {
		return
	}
	g.refreshLocked(0, now)
}

func (g *Guard) refreshLocked(nowUS, nowNS int64) {
	prevFlags := g.packedState.Load() & (flagMemTripped | flagDiskTripped)
	flags := prevFlags
	if g.maxMemoryBytes > 0 {
		mem, source := g.sampleMemoryLocked()
		g.memSource.Store(uint32(source))
		g.memoryBytes.Store(mem)
		if mem > g.maxMemoryBytes {
			flags |= flagMemTripped
		} else {
			flags &^= flagMemTripped
		}
		g.ledger.Observe(mem)
	}
	if g.minFreeDiskBytes > 0 && g.diskPath != "" {
		if avail, err := g.sampleDisk(g.diskPath); err == nil {
			g.freeDisk.Store(avail)
			if avail < g.minFreeDiskBytes {
				flags |= flagDiskTripped
			} else {
				flags &^= flagDiskTripped
			}
		}
	}
	if g.useCoarseClock {
		g.packedState.Store((uint64(nowUS) << packedTimeShift) | flags)
	} else {
		g.packedState.Store(flags)
		g.lastSampleNS.Store(nowNS)
	}
}

// OffHeapMappedBytes returns the live anonymous mmap bytes owned by storemem
// Blocks and storeio arenas. Both are single atomic loads. File-backed and
// io_uring queue mappings are not included.
func OffHeapMappedBytes() uint64 {
	return storemem.MappedBytes() + storeio.ArenaMappedBytes()
}
