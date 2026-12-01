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

const defaultSampleInterval = 250 * time.Millisecond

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
	MemoryRejections uint64
	DiskRejections   uint64
}

// Guard enforces process memory and disk free-space admission ceilings with
// cached atomic sampling so hot-path checks incur no syscalls or STW pauses.
type Guard struct {
	maxMemoryBytes   uint64
	diskPath         string
	minFreeDiskBytes uint64
	sampleIntervalNS int64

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
	lastSample     atomic.Int64
	memoryBytes    atomic.Uint64
	freeDisk       atomic.Uint64
	memTripped     atomic.Bool
	diskTripped    atomic.Bool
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
	g := &Guard{
		maxMemoryBytes:   opts.MaxMemoryBytes,
		diskPath:         opts.DiskPath,
		minFreeDiskBytes: opts.MinFreeDiskBytes,
		sampleIntervalNS: interval.Nanoseconds(),
		sampleMemory:     opts.sampleMemory,
		now:              opts.now,
		sampleDisk:       diskFn,
		status:           status,
		ledger:           opts.Ledger,
	}
	if g.now == nil {
		g.now = func() int64 { return time.Now().UnixNano() }
	}
	g.Refresh()
	return g
}

// AdmitRead admits a read operation unless the process memory ceiling is
// currently tripped. Low disk space never blocks reads.
func (g *Guard) AdmitRead() error {
	if g == nil || g.maxMemoryBytes == 0 {
		return nil
	}
	g.maybeRefresh()
	if g.memTripped.Load() {
		g.memRejects.Add(1)
		return ErrMemoryWatermarkExceeded
	}
	return nil
}

// AdmitWrite admits a write operation unless either the process memory ceiling
// or the disk free-space floor is currently tripped.
func (g *Guard) AdmitWrite() error {
	if g == nil || (g.maxMemoryBytes == 0 && g.minFreeDiskBytes == 0) {
		return nil
	}
	g.maybeRefresh()
	if g.maxMemoryBytes > 0 && g.memTripped.Load() {
		g.memRejects.Add(1)
		return ErrMemoryWatermarkExceeded
	}
	if g.minFreeDiskBytes > 0 && g.diskTripped.Load() {
		g.diskRejects.Add(1)
		return ErrDiskWatermarkExceeded
	}
	return nil
}

// Refresh forces an immediate synchronous sample of configured resources.
func (g *Guard) Refresh() {
	if g == nil {
		return
	}
	g.refreshMu.Lock()
	defer g.refreshMu.Unlock()
	g.refreshLocked(g.now())
}

// Snapshot returns the most recently sampled values and rejection counts.
func (g *Guard) Snapshot() Snapshot {
	if g == nil {
		return Snapshot{}
	}
	return Snapshot{
		MemoryBytes:      g.memoryBytes.Load(),
		MemorySource:     MemorySource(g.memSource.Load()),
		FreeDiskBytes:    g.freeDisk.Load(),
		MaxMemoryBytes:   g.maxMemoryBytes,
		MinFreeDiskBytes: g.minFreeDiskBytes,
		MemoryTripped:    g.memTripped.Load(),
		DiskTripped:      g.diskTripped.Load(),
		MemoryRejections: g.memRejects.Load(),
		DiskRejections:   g.diskRejects.Load(),
	}
}

// MaybeRefresh samples if the last sample is older than the sample interval
// and no other goroutine is sampling. It is the node ledger's slow-path
// sampler: lock-free (TryLock) and syscall-free while the sample is fresh.
func (g *Guard) MaybeRefresh() {
	if g != nil {
		g.maybeRefresh()
	}
}

func (g *Guard) maybeRefresh() {
	now := g.now()
	last := g.lastSample.Load()
	if now-last < g.sampleIntervalNS {
		return
	}
	if !g.refreshMu.TryLock() {
		return
	}
	defer g.refreshMu.Unlock()
	if now-g.lastSample.Load() < g.sampleIntervalNS {
		return
	}
	g.refreshLocked(now)
}

func (g *Guard) refreshLocked(nowNS int64) {
	if g.maxMemoryBytes > 0 {
		mem, source := g.sampleMemoryLocked()
		g.memSource.Store(uint32(source))
		g.memoryBytes.Store(mem)
		g.memTripped.Store(mem > g.maxMemoryBytes)
		g.ledger.Observe(mem)
	}
	if g.minFreeDiskBytes > 0 && g.diskPath != "" {
		if avail, err := g.sampleDisk(g.diskPath); err == nil {
			g.freeDisk.Store(avail)
			g.diskTripped.Store(avail < g.minFreeDiskBytes)
		}
	}
	g.lastSample.Store(nowNS)
}

// OffHeapMappedBytes returns the live anonymous mmap bytes owned by storemem
// Blocks and storeio arenas. Both are single atomic loads. File-backed and
// io_uring queue mappings are not included.
func OffHeapMappedBytes() uint64 {
	return storemem.MappedBytes() + storeio.ArenaMappedBytes()
}
