// Package nodemem is the node memory plan and its reservation ledger.
//
// A serving node derives one Plan from its finite memory bound (the
// resourceguard admission watermark) at start and installs one Ledger for the
// whole process. The query share is enforced by reservation before the
// memory it describes is allocated: statement reservations grow in quanta as
// the per-query budgets grow and fail when the share is full. The page-cache
// share is enforced above each table's dirty-transaction minimum: a
// table always gets that minimum (a grant past the share is
// recorded, never an open failure) and gets more only while the share has
// room. The raft and connection shares are reported, not enforced: their
// worst cases are products of per-object constants and live object counts,
// so they are published as gauges against their share instead of refusing a
// replica or a client. Headroom is never charged; it covers Go runtime
// overhead, goroutine stacks, and memory no share accounts.
//
// When the process memory sample crosses the watermark, Ledger.Observe sheds
// in-flight statements largest-reservation-first until the query share's
// live reservations fall to half of what they were at the trip (and to at
// most half the share). Shedding is driven by the sample itself and is
// hysteretic: it starts above the watermark and stops only once a sample
// falls below the clear level.
//
// Adding a share is one change: a ShareID constant before numShares and its
// row in shareSpecs. Plan, Ledger, Stats, the startup record, and the
// vibedb_memory_* metrics all iterate the table.
//
// The package is a leaf: query, store/durable, and resourceguard import it,
// and it imports none of them.
package nodemem

import (
	"fmt"
	"math"
	"strings"
)

// ShareID names one share of the plan.
type ShareID int

// The plan's shares, in table order. Headroom is the remainder and is not a
// share.
const (
	SharePageCache ShareID = iota
	ShareQuery
	ShareRaft
	ShareConnections
	numShares
)

// ShareMode says how a share's charge is governed.
type ShareMode uint8

const (
	// ShareEnforced shares refuse (or, for the page-cache minimum, record grants past the share for) charges beyond
	// their size.
	ShareEnforced ShareMode = iota
	// ShareReported shares publish a worst-case charge and never refuse.
	ShareReported
)

func (m ShareMode) String() string {
	if m == ShareReported {
		return "reported"
	}
	return "enforced"
}

// ShareSpec is one row of the share table.
type ShareSpec struct {
	// Name is the metric label and startup-log name.
	Name string
	// Percent of the bound. All percents sum to at most 100; the rest is
	// headroom.
	Percent uint64
	Mode    ShareMode
}

var shareSpecs = [numShares]ShareSpec{
	SharePageCache:   {Name: "page_cache", Percent: 30, Mode: ShareEnforced},
	ShareQuery:       {Name: "query", Percent: 35, Mode: ShareEnforced},
	ShareRaft:        {Name: "raft", Percent: 15, Mode: ShareEnforced},
	ShareConnections: {Name: "connections", Percent: 10, Mode: ShareEnforced},
}

// Shares returns every share id in table order.
func Shares() []ShareID {
	ids := make([]ShareID, numShares)
	for i := range ids {
		ids[i] = ShareID(i)
	}
	return ids
}

// Spec returns the share's table row.
func (id ShareID) Spec() ShareSpec { return shareSpecs[id] }

// Plan is the node memory plan derived once from the bound.
type Plan struct {
	// BoundBytes is the memory the plan divides: the resourceguard admission
	// watermark (operator -max-memory-bytes, else 90% of a finite cgroup
	// limit). Zero means the node has no finite bound and no plan: every share
	// is zero and nothing is reserved or shed.
	BoundBytes uint64
	// ShareBytes is each share's size, indexed by ShareID.
	ShareBytes [numShares]uint64
	// HeadroomBytes is the never-charged remainder.
	HeadroomBytes uint64
}

// PlanFor derives the plan for bound (0: no finite bound, zero plan).
func PlanFor(bound uint64) Plan {
	if bound == 0 {
		return Plan{}
	}
	plan := Plan{BoundBytes: bound, HeadroomBytes: bound}
	for id, spec := range shareSpecs {
		plan.ShareBytes[id] = bound / 100 * spec.Percent
		plan.HeadroomBytes -= plan.ShareBytes[id]
	}
	return plan
}

// Bytes is the size of share id.
func (p Plan) Bytes(id ShareID) uint64 { return p.ShareBytes[id] }

// Finite reports whether the plan has a bound.
func (p Plan) Finite() bool { return p.BoundBytes != 0 }

// GoHeapBytes is the part of the bound that lives in Go-managed memory: every
// share except the page cache, whose arenas are anonymous mappings the Go
// runtime neither sees nor collects. It is the Go soft memory limit the plan
// implies (0 without a bound).
func (p Plan) GoHeapBytes() uint64 { return p.BoundBytes - p.Bytes(SharePageCache) }

// PressureLevel classifies the node's memory pressure with hysteresis so
// clean-memory reclamation starts proactively before query shedding trips.
type PressureLevel uint8

const (
	// PressureNormal indicates memory usage is comfortably below the soft
	// reclamation threshold.
	PressureNormal PressureLevel = iota
	// PressureSoft indicates memory usage crossed SoftTripBytes (87.5% of the
	// bound) and triggers proactive clean-memory reclamation without shedding
	// active queries; it clears below SoftClearBytes (81.25% of the bound).
	PressureSoft
	// PressureCritical indicates memory usage crossed TripBytes (100% of the
	// bound) and activates both emergency reclamation and largest-first query
	// shedding; it clears below ClearBytes (93.75% of the bound).
	PressureCritical
)

// String returns the stable metric label for level.
func (level PressureLevel) String() string {
	switch level {
	case PressureSoft:
		return "soft"
	case PressureCritical:
		return "critical"
	default:
		return "normal"
	}
}

// TripBytes is the process memory sample above which shedding starts: the
// bound itself, which is also the admission watermark.
func (p Plan) TripBytes() uint64 { return p.BoundBytes }

// ClearBytes is the sample below which shedding stops: 1/16 of the bound
// under the trip level, so one sample oscillating around the watermark does
// not toggle shedding on and off.
func (p Plan) ClearBytes() uint64 { return p.BoundBytes - p.BoundBytes/16 }

// SoftTripBytes is the process memory sample above which proactive
// clean-memory reclamation begins: 2/16 (12.5%) below the trip level.
func (p Plan) SoftTripBytes() uint64 { return p.BoundBytes - 2*(p.BoundBytes/16) }

// SoftClearBytes is the sample below which soft memory pressure clears:
// 3/16 (18.75%) below the trip level, giving a 6.25% hysteresis band.
func (p Plan) SoftClearBytes() uint64 { return p.BoundBytes - 3*(p.BoundBytes/16) }

// ReleaseBytes is the most query-share charge shedding leaves running: half
// the query share (lower when the charge at the trip was lower; see
// Ledger.Observe).
func (p Plan) ReleaseBytes() uint64 { return p.Bytes(ShareQuery) / 2 }

// BoundCovering is the smallest bound whose page-cache share covers
// pageCacheBytes: what an operator sets to remove a page-cache grant past the share.
func BoundCovering(pageCacheBytes uint64) uint64 {
	percent := shareSpecs[SharePageCache].Percent
	if pageCacheBytes > math.MaxUint64-(percent-1) {
		return math.MaxUint64
	}
	q := (pageCacheBytes + percent - 1) / percent
	if q > math.MaxUint64/100 {
		return math.MaxUint64
	}
	return q * 100
}

// Describe is the one-line startup record of the plan.
func (p Plan) Describe() string {
	if !p.Finite() {
		return "memory plan: no finite bound (no -max-memory-bytes and no cgroup limit); " +
			"no shares are reserved and no statement is shed"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "memory plan: bound %d bytes;", p.BoundBytes)
	for id, spec := range shareSpecs {
		fmt.Fprintf(&b, " %s %d (%s),", spec.Name, p.ShareBytes[id], spec.Mode)
	}
	fmt.Fprintf(&b, " headroom %d", p.HeadroomBytes)
	return b.String()
}
