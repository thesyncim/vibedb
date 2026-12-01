// Package nodemem is the node memory plan and its reservation ledger.
//
// A serving node derives one Plan from its finite memory bound (the
// resourceguard admission watermark) at start and installs one Ledger for the
// whole process. Two shares are enforced by reservation before the memory
// they describe is allocated: query workspaces (statement reservations that
// grow in quanta as the per-query budgets grow) and page-cache arenas (each
// collection's resident budget is granted from the share when the collection
// is opened and returned when it is closed). The raft and connection shares
// are reported, not enforced: their worst cases are products of per-object
// constants and live object counts, so they are published as gauges against
// their share instead of refusing a replica or a client. Headroom is never
// charged; it covers Go runtime overhead, goroutine stacks, and memory no
// share accounts.
//
// When the process memory sample crosses the watermark, Ledger.Observe sheds
// in-flight statements largest-reservation-first until the query share's
// live reservations fall to half of what they were at the trip (and to at
// most half the share). Shedding is driven by the
// sample itself and is hysteretic: it starts above the watermark and stops
// only once a sample falls below the clear level.
//
// The package is a leaf: query, store/durable, and resourceguard import it,
// and it imports none of them.
package nodemem

import (
	"fmt"
	"strings"
)

// Share percentages of the bound. They sum to 100.
const (
	pageCachePercent   = 30
	queryPercent       = 35
	raftPercent        = 15
	connectionsPercent = 10
	headroomPercent    = 10
)

// Plan is the node memory plan derived once from the bound.
type Plan struct {
	// BoundBytes is the memory the plan divides: the resourceguard admission
	// watermark (operator -max-memory-bytes, else 90% of a finite cgroup
	// limit). Zero means the node has no finite bound and no plan: every share
	// is zero and nothing is reserved or shed.
	BoundBytes uint64
	// PageCacheBytes is the enforced share for collection page-cache arenas.
	PageCacheBytes uint64
	// QueryBytes is the enforced share for statement workspaces and results.
	QueryBytes uint64
	// RaftBytes is the reported share for Raft group buffers.
	RaftBytes uint64
	// ConnectionBytes is the reported share for client connection buffers.
	ConnectionBytes uint64
	// HeadroomBytes is never charged.
	HeadroomBytes uint64
}

// PlanFor derives the plan for bound (0: no finite bound, zero plan).
func PlanFor(bound uint64) Plan {
	if bound == 0 {
		return Plan{}
	}
	share := func(percent uint64) uint64 { return bound / 100 * percent }
	plan := Plan{
		BoundBytes:      bound,
		PageCacheBytes:  share(pageCachePercent),
		QueryBytes:      share(queryPercent),
		RaftBytes:       share(raftPercent),
		ConnectionBytes: share(connectionsPercent),
	}
	plan.HeadroomBytes = bound - plan.PageCacheBytes - plan.QueryBytes - plan.RaftBytes - plan.ConnectionBytes
	return plan
}

// Finite reports whether the plan has a bound.
func (p Plan) Finite() bool { return p.BoundBytes != 0 }

// GoHeapBytes is the part of the bound that lives in Go-managed memory: every
// share except the page cache, whose arenas are anonymous mappings the Go
// runtime neither sees nor collects. It is the Go soft memory limit the plan
// implies (0 without a bound).
func (p Plan) GoHeapBytes() uint64 { return p.BoundBytes - p.PageCacheBytes }

// TripBytes is the process memory sample above which shedding starts: the
// bound itself, which is also the admission watermark.
func (p Plan) TripBytes() uint64 { return p.BoundBytes }

// ClearBytes is the sample below which shedding stops: 1/16 of the bound
// under the trip level, so one sample oscillating around the watermark does
// not toggle shedding on and off.
func (p Plan) ClearBytes() uint64 { return p.BoundBytes - p.BoundBytes/16 }

// ReleaseBytes is the most query-share charge shedding leaves running: half
// the query share (lower when the charge at the trip was lower; see
// Ledger.Observe).
func (p Plan) ReleaseBytes() uint64 { return p.QueryBytes / 2 }

// Describe is the one-line startup record of the plan.
func (p Plan) Describe() string {
	if !p.Finite() {
		return "memory plan: no finite bound (no -max-memory-bytes and no cgroup limit); " +
			"no shares are reserved and no statement is shed"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "memory plan: bound %d bytes; page cache %d, query %d (enforced); raft %d, connections %d (reported); headroom %d",
		p.BoundBytes, p.PageCacheBytes, p.QueryBytes, p.RaftBytes, p.ConnectionBytes, p.HeadroomBytes)
	return b.String()
}
