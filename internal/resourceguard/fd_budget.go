package resourceguard

import (
	"errors"
	"fmt"
	"strings"
)

// FDReserve is the fixed descriptor reserve added to the listener socket
// capacity at startup. It covers everything that is not an accepted inbound
// connection: listening sockets, store/WAL/journal/catalog files, outbound
// Raft peer streams and shard dials up to their idle working set, the
// unbounded-but-small metrics HTTP endpoint, pipes, and runtime internals
// (netpoller, io_uring rings). Outbound pools are lazily grown and capped by
// their own connection bounds; they are not budgeted beyond this reserve.
const FDReserve = 1024

// ErrFDBudgetExceeded is returned by CheckFDBudget when the configured socket
// capacity plus FDReserve cannot fit under RLIMIT_NOFILE.
var ErrFDBudgetExceeded = errors.New("vibedb: file descriptor budget exceeds RLIMIT_NOFILE")

// FDDemand is one listener's worst-case accepted-connection descriptor count.
type FDDemand struct {
	Name  string
	Count int
}

// CheckFDBudget fails when the sum of demands plus FDReserve exceeds the
// process's soft RLIMIT_NOFILE (after the Go runtime has raised it to the hard
// limit at startup). An unknown or infinite limit admits any budget. The error
// names every demand and the exact limit to configure.
func CheckFDBudget(demands ...FDDemand) error {
	limit, known := FDSoftLimit()
	return checkFDBudget(limit, known, demands)
}

func checkFDBudget(limit uint64, known bool, demands []FDDemand) error {
	if !known {
		return nil
	}
	required := uint64(FDReserve)
	for _, demand := range demands {
		required += uint64(max(demand.Count, 0))
	}
	if required <= limit {
		return nil
	}
	var parts strings.Builder
	for index, demand := range demands {
		if index != 0 {
			parts.WriteString(" + ")
		}
		fmt.Fprintf(&parts, "%s %d", demand.Name, max(demand.Count, 0))
	}
	if len(demands) != 0 {
		parts.WriteString(" + ")
	}
	fmt.Fprintf(&parts, "reserve %d", FDReserve)
	return fmt.Errorf("%w: need %d descriptors (%s) but the soft limit is %d; "+
		"raise the hard and soft nofile limit to at least %d (ulimit -n, systemd LimitNOFILE=, "+
		"container --ulimit nofile=) or lower the listener connection caps",
		ErrFDBudgetExceeded, required, parts.String(), limit, required)
}
