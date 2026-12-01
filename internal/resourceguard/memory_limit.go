package resourceguard

import (
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"strings"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

// MaxMemoryFlagUsage is the shared help text of every command's
// -max-memory-bytes flag, whose unset/explicit distinction ConfigureProcessMemory
// consumes.
const MaxMemoryFlagUsage = "memory bound in bytes: the admission watermark and the node memory plan that reserves query and page-cache memory and sheds the largest statements above it, measured over resident anonymous memory " +
	"(Linux: RssAnon from /proc/self/status; elsewhere or on read failure: Go-runtime memory not released to the OS " +
	"plus mapped off-heap arenas, an upper bound); unset derives 90% of a finite cgroup memory limit " +
	"(none: disabled), explicit 0 disables"

// MemoryPlan is the process memory configuration resolved once at startup.
type MemoryPlan struct {
	// CgroupLimitBytes is CgroupMemoryLimit() at planning time (0: none).
	CgroupLimitBytes uint64
	// MaxMemoryBytes is the admission watermark to pass to Options. It is the
	// operator's value when one was given, else DerivedMaxMemoryBytes of the
	// cgroup limit, else 0 (disabled).
	MaxMemoryBytes uint64
	// Derived reports that MaxMemoryBytes came from the cgroup limit.
	Derived bool
	// GoMemoryLimitBytes is the soft limit installed with debug.SetMemoryLimit
	// when GoMemoryLimitSet is true.
	GoMemoryLimitBytes int64
	GoMemoryLimitSet   bool
	// Node is the node memory plan derived from NodeBoundBytes(MaxMemoryBytes,
	// CgroupLimitBytes). It is the zero plan when admission is disabled.
	Node nodemem.Plan
}

// NodeBoundBytes is the bound the node memory plan divides: the admission
// watermark, capped by the derived watermark of a finite cgroup limit so an
// operator value above the cgroup cannot plan memory the kernel will not
// grant. Zero (admission disabled or nothing known) means no plan.
func NodeBoundBytes(maxMemoryBytes, cgroupLimit uint64) uint64 {
	if maxMemoryBytes == 0 {
		return 0
	}
	if cgroupLimit == 0 {
		return maxMemoryBytes
	}
	return min(maxMemoryBytes, DerivedMaxMemoryBytes(cgroupLimit))
}

// DerivedMaxMemoryBytes returns the admission watermark derived from a finite
// cgroup limit: limit - limit/10 (90%), compared against the resident
// anonymous sample. The 10% between admission and the kernel OOM killer
// absorbs work admitted just before the trip, cgroup-charged memory outside
// RssAnon (page cache, kernel socket buffers, page tables, io_uring rings),
// and the sampling interval. Returns 0 for no limit.
func DerivedMaxMemoryBytes(cgroupLimit uint64) uint64 {
	return cgroupLimit - cgroupLimit/10
}

// GoMemoryLimitFor returns the Go soft memory limit for a finite bound, and
// whether one applies. bound is the minimum non-zero value of cgroupLimit and
// configuredMax (the operator's explicit admission watermark; a derived
// watermark is never passed here). The limit is bound - bound/5 (80%). It
// governs only Go-managed memory (heap, stacks, runtime metadata); the
// storemem/storeio arenas are mmapped outside it and the GC never accounts
// them. The resulting order is: the GC works to hold Go-managed memory at 80%
// of the bound, so uncollected garbage cannot by itself carry the resident
// sample (Go-managed resident pages plus touched arena pages) past the 90%
// derived watermark; admission trips only when live heap plus resident arenas
// exceed it; the OOM killer sits at 100%. envSet (GOMEMLIMIT present in the
// environment, any value including "off") or no finite bound yields no limit.
func GoMemoryLimitFor(envSet bool, configuredMax, cgroupLimit uint64) (int64, bool) {
	bound := minFiniteLimit(configuredMax, cgroupLimit)
	if envSet || bound == 0 {
		return 0, false
	}
	limit := bound - bound/5
	if limit > math.MaxInt64 {
		limit = math.MaxInt64
	}
	return int64(limit), true
}

// ConfigureProcessMemory is the single startup helper for process memory
// bounds. It reads the cgroup limit once, resolves the admission watermark
// (configuredMax is authoritative when configuredSet, including an explicit 0
// that disables the memory check; otherwise a finite cgroup limit derives it),
// derives the node memory plan from it, and, only when GOMEMLIMIT is unset and
// a finite bound exists, installs the Go soft limit with
// debug.SetMemoryLimit. With a plan, the soft limit is the plan's Go-managed
// part (nodemem.Plan.GoHeapBytes: the bound minus the off-heap page-cache
// share). An explicit 0 disables admission and the plan, but a cgroup limit
// still bounds the GC through GoMemoryLimitFor. With no cgroup limit, no
// operator value, or GOMEMLIMIT set, it changes nothing in the runtime. The
// Go memory limit is process-global: call this only from command entry
// points.
func ConfigureProcessMemory(configuredMax uint64, configuredSet bool) MemoryPlan {
	plan := planProcessMemory(configuredMax, configuredSet, CgroupMemoryLimit(), envGOMEMLIMITSet())
	if plan.GoMemoryLimitSet {
		debug.SetMemoryLimit(plan.GoMemoryLimitBytes)
	}
	return plan
}

// Describe returns a one-line startup record of host-derived memory settings,
// or "" when nothing was derived from the host or installed in the runtime.
func (plan MemoryPlan) Describe() string {
	if !plan.Derived && !plan.GoMemoryLimitSet && !plan.Node.Finite() {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "memory: cgroup limit %d bytes, admission watermark %d bytes", plan.CgroupLimitBytes, plan.MaxMemoryBytes)
	if plan.Derived {
		b.WriteString(" (derived)")
	}
	if plan.GoMemoryLimitSet {
		fmt.Fprintf(&b, ", Go soft memory limit %d bytes", plan.GoMemoryLimitBytes)
	}
	if plan.Node.Finite() {
		b.WriteString("; ")
		b.WriteString(plan.Node.Describe())
	}
	return b.String()
}

func envGOMEMLIMITSet() bool {
	_, set := os.LookupEnv("GOMEMLIMIT")
	return set
}

func planProcessMemory(configuredMax uint64, configuredSet bool, cgroupLimit uint64, envSet bool) MemoryPlan {
	plan := MemoryPlan{CgroupLimitBytes: cgroupLimit, MaxMemoryBytes: configuredMax}
	if !configuredSet && configuredMax == 0 && cgroupLimit != 0 {
		plan.MaxMemoryBytes, plan.Derived = DerivedMaxMemoryBytes(cgroupLimit), true
	}
	plan.Node = nodemem.PlanFor(NodeBoundBytes(plan.MaxMemoryBytes, cgroupLimit))
	if plan.Node.Finite() {
		if !envSet {
			plan.GoMemoryLimitBytes = int64(min(plan.Node.GoHeapBytes(), math.MaxInt64))
			plan.GoMemoryLimitSet = true
		}
		return plan
	}
	// No plan (admission disabled): only the operator's value or the cgroup
	// limit bounds the Go limit; the derived watermark is already a fraction
	// of cgroupLimit and would compound the headroom.
	plan.GoMemoryLimitBytes, plan.GoMemoryLimitSet = GoMemoryLimitFor(envSet, configuredMax, cgroupLimit)
	return plan
}
