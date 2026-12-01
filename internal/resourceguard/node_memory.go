package resourceguard

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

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
	if opts.MaxMemoryBytes == 0 && opts.MinFreeDiskBytes == 0 {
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
	return guard
}

// NodeLedger returns the ledger bound to g, or nil.
func (g *Guard) NodeLedger() *nodemem.Ledger {
	if g == nil {
		return nil
	}
	return g.ledger
}
