package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/resourceguard"
)

// rf3ResourceFlags are the process resource watermark flags shared by
// serve-rf3 and serve-node.
type rf3ResourceFlags struct {
	fs                *flag.FlagSet
	maxMemoryBytes    *uint64
	minFreeDiskBytes  *uint64
	diskWatermarkPath *string
}

func registerRF3ResourceFlags(fs *flag.FlagSet) *rf3ResourceFlags {
	return &rf3ResourceFlags{
		fs:                fs,
		maxMemoryBytes:    fs.Uint64("max-memory-bytes", 0, resourceguard.MaxMemoryFlagUsage),
		minFreeDiskBytes:  fs.Uint64("min-free-disk-bytes", 0, "optional hard minimum free filesystem bytes admission watermark (0 disables)"),
		diskWatermarkPath: fs.String("disk-watermark-path", "", "filesystem path sampled for -min-free-disk-bytes (defaults to manifest directory)"),
	}
}

// configure is the command-entry memory and admission setup: it resolves the
// memory watermark, node memory plan, and Go soft memory limit once through
// resourceguard.ConfigureProcessMemory (process-global, so never called from
// library paths), installs the node memory ledger through
// resourceguard.StartNode, and returns the guard to bind, or nil when neither
// a memory nor a disk watermark is in force.
func (flags *rf3ResourceFlags) configure(manifestPath string) (*resourceguard.Guard, resourceguard.MemoryPlan, string) {
	set := false
	flags.fs.Visit(func(f *flag.Flag) { set = set || f.Name == "max-memory-bytes" })
	plan := resourceguard.ConfigureProcessMemory(*flags.maxMemoryBytes, set)
	if line := plan.Describe(); line != "" {
		fmt.Fprintf(os.Stderr, "RF3 %s\n", line)
	}
	if !plan.Node.Finite() {
		fmt.Fprintf(os.Stderr, "RF3 %s\n", plan.Node.Describe())
	}
	diskPath := *flags.diskWatermarkPath
	if diskPath == "" && *flags.minFreeDiskBytes > 0 {
		diskPath = filepath.Dir(manifestPath)
	}
	return resourceguard.StartNode(plan, resourceguard.Options{
		DiskPath:         diskPath,
		MinFreeDiskBytes: *flags.minFreeDiskBytes,
	}), plan, diskPath
}
