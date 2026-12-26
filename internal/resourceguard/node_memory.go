package resourceguard

import (
	"fmt"
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

var installedGuard atomic.Pointer[Guard]

// InstallGuard sets the process-wide resource guard checked by mid-operation
// free-disk watermarks (COPY FROM chunks, online compaction). Pass nil to clear.
func InstallGuard(g *Guard) { installedGuard.Store(g) }

// InstalledGuard returns the active process-wide resource guard, or nil.
func InstalledGuard() *Guard { return installedGuard.Load() }

// CheckDiskWatermark refreshes the installed resource guard (when due) and
// returns ErrDiskWatermarkExceeded if free disk space is below the configured
// watermark. Returns nil when no process guard or disk watermark is installed.
func CheckDiskWatermark() error {
	g := installedGuard.Load()
	if g == nil || (g.minFreeDiskBytes == 0 && g.diskGuard == nil) {
		return nil
	}
	if g.minFreeDiskBytes > 0 {
		g.MaybeRefresh()
		if g.packedState.Load()&flagDiskTripped != 0 {
			return ErrDiskWatermarkExceeded
		}
	}
	if g.diskGuard != nil {
		return g.diskGuard.AdmitUserWrite()
	}
	return nil
}

// StartNode is the serving-node counterpart of New. It builds the node
// memory ledger from plan.Node, binds it to the guard (every memory sample
// feeds nodemem.Ledger.Observe; ledger growth drives MaybeRefresh), and
// installs it as the process ledger the query executor and the durable page
// cache charge. It returns nil when neither a memory nor a disk watermark is
// in force; with no finite plan nothing is installed and the node keeps
// admission-only behaviour. Call it once per process, from a command entry
// point, after ConfigureProcessMemory.
func StartNode(plan MemoryPlan, opts Options) *Guard {
	opts.MaxMemoryBytes = plan.MaxMemoryBytes
	if opts.MaxMemoryBytes == 0 && opts.MinFreeDiskBytes == 0 && opts.DiskGuard == nil {
		return nil
	}
	ledger := nodemem.NewLedger(plan.Node)
	opts.Ledger = ledger
	guard := New(opts)
	if ledger != nil {
		ledger.SetSampler(guard.MaybeRefresh)
		ledger.SetLogf(func(format string, args ...any) {
			fmt.Fprintf(os.Stderr, format+"\n", args...)
		})
		nodemem.Install(ledger)
	}
	InstallGuard(guard)
	return guard
}

// NodeLedger returns the ledger bound to g, or nil.
func (g *Guard) NodeLedger() *nodemem.Ledger {
	if g == nil {
		return nil
	}
	return g.ledger
}
