//go:build !race

package gateway

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
)

// TestRCUHotTablesMetricsZeroAllocs verifies Metrics hot-path observations do
// not allocate. It runs without -race because Go's race detector intentionally
// drops sync.Pool entries on Put, which forces cold shard creation.
func TestRCUHotTablesMetricsZeroAllocs(t *testing.T) {
	var m Metrics
	m.observeRoute(distribution.RouteSingle, 1, ScatterNone)
	m.ObserveReadLatency(100 * time.Microsecond)
	if a := testing.AllocsPerRun(200, func() {
		m.observeRoute(distribution.RouteSingle, 1, ScatterNone)
		m.ObserveReadLatency(100 * time.Microsecond)
	}); a != 0 {
		t.Fatalf("metrics observe allocated %.2f", a)
	}
}
