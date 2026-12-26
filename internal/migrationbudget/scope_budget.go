package migrationbudget

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

type scopeCount struct {
	key   string
	count int
}

type scopeCounter struct {
	entries []scopeCount
}

func (c *scopeCounter) get(key string) int {
	for i := range c.entries {
		if c.entries[i].key == key {
			return c.entries[i].count
		}
	}
	return 0
}

func (c *scopeCounter) inc(key string) {
	for i := range c.entries {
		if c.entries[i].key == key {
			c.entries[i].count++
			return
		}
	}
	c.entries = append(c.entries, scopeCount{key: key, count: 1})
}

func (c *scopeCounter) dec(key string) {
	if key == "" {
		return
	}
	for i := range c.entries {
		if c.entries[i].key == key {
			if c.entries[i].count <= 1 {
				last := len(c.entries) - 1
				c.entries[i] = c.entries[last]
				c.entries[last] = scopeCount{}
				c.entries = c.entries[:last]
			} else {
				c.entries[i].count--
			}
			return
		}
	}
}

func (c *scopeCounter) len() int {
	return len(c.entries)
}

var (
	// ErrClusterConcurrencyLimit indicates cluster-wide concurrent split or
	// move slots are exhausted.
	ErrClusterConcurrencyLimit = errors.New("migrationbudget: cluster concurrency limit reached")
	// ErrTableConcurrencyLimit indicates per-table concurrent split slots are
	// exhausted, preventing a single hot table from causing a split storm.
	ErrTableConcurrencyLimit = errors.New("migrationbudget: per-table split concurrency limit reached")
	// ErrNodeConcurrencyLimit indicates per-node concurrent move slots are
	// exhausted for either the source or target physical node.
	ErrNodeConcurrencyLimit = errors.New("migrationbudget: per-node move concurrency limit reached")
	// ErrPressurePaused indicates foreground durability, disk, or memory
	// pressure has paused admission of new topology operations.
	ErrPressurePaused = errors.New("migrationbudget: paused due to foreground pressure")
)

// ConcurrencyPolicy bounds cluster-wide, per-table, and per-node concurrent
// topology mutations so split storms and rebalance bursts never starve
// foreground OLTP traffic or saturate disk/network I/O.
type ConcurrencyPolicy struct {
	MaxClusterSplits   int
	MaxPerTableSplits  int
	MaxClusterMoves    int
	MaxPerNodeMoves    int
	MaxTotalOperations int
	// NodeBudget is an optional physical node Budget whose foreground pressure
	// pause state suppresses new split and move admissions.
	NodeBudget *Budget
}

// DefaultConcurrencyPolicy returns conservative production bounds for
// multi-range clusters: at most 4 cluster splits (2 per table), 8 cluster
// moves (2 per node), and 8 total concurrent operations.
func DefaultConcurrencyPolicy() ConcurrencyPolicy {
	return ConcurrencyPolicy{
		MaxClusterSplits:   4,
		MaxPerTableSplits:  2,
		MaxClusterMoves:    8,
		MaxPerNodeMoves:    2,
		MaxTotalOperations: 8,
	}
}

// Validate verifies all concurrency limits are strictly bounded and coherent.
func (policy ConcurrencyPolicy) Validate() error {
	if policy.MaxClusterSplits <= 0 || policy.MaxClusterSplits > AbsoluteMaxActive ||
		policy.MaxPerTableSplits <= 0 || policy.MaxPerTableSplits > policy.MaxClusterSplits ||
		policy.MaxClusterMoves <= 0 || policy.MaxClusterMoves > AbsoluteMaxActive ||
		policy.MaxPerNodeMoves <= 0 || policy.MaxPerNodeMoves > policy.MaxClusterMoves ||
		policy.MaxTotalOperations <= 0 || policy.MaxTotalOperations > AbsoluteMaxActive*2 {
		return ErrInvalidConfig
	}
	return nil
}

// ConcurrencyMetrics is a detached snapshot of active topology permits and
// admission rejections.
type ConcurrencyMetrics struct {
	ActiveSplits       int
	ActiveMoves        int
	ActiveTotal        int
	PeakSplits         int
	PeakMoves          int
	PeakTotal          int
	ActiveTables       int
	ActiveNodes        int
	AcquiredSplits     uint64
	AcquiredMoves      uint64
	RejectedClusterCap uint64
	RejectedTableCap   uint64
	RejectedNodeCap    uint64
	RejectedPressure   uint64
}

// ConcurrencyBudget enforces bounded cluster-wide, per-table, and per-node
// concurrent split and replica-move permits. Entries in per-table and per-node
// counters are deleted immediately on release so memory stays O(active ops).
type ConcurrencyBudget struct {
	policy ConcurrencyPolicy

	mu           sync.Mutex
	closed       bool
	waiters      int
	wake         chan struct{}
	activeSplits int
	activeMoves  int
	peakSplits   int
	peakMoves    int
	peakTotal    int
	tableSplits  scopeCounter
	nodeMoves    scopeCounter

	acquiredSplits     uint64
	acquiredMoves      uint64
	rejectedClusterCap uint64
	rejectedTableCap   uint64
	rejectedNodeCap    uint64
	rejectedPressure   uint64
}

// NewConcurrencyBudget constructs a validated concurrency admission controller.
func NewConcurrencyBudget(policy ConcurrencyPolicy) (*ConcurrencyBudget, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &ConcurrencyBudget{
		policy:      policy,
		wake:        make(chan struct{}),
		tableSplits: scopeCounter{entries: make([]scopeCount, 0, min(policy.MaxClusterSplits, 16))},
		nodeMoves:   scopeCounter{entries: make([]scopeCount, 0, min(policy.MaxClusterMoves*2, 32))},
	}, nil
}

type scopeLeaseKind uint8

const (
	scopeLeaseSplit scopeLeaseKind = iota + 1
	scopeLeaseMove
)

// ScopeLease holds one active cluster/table split permit or cluster/node move
// permit. Release is idempotent and safe to defer.
type ScopeLease struct {
	budget     *ConcurrencyBudget
	kind       scopeLeaseKind
	table      string
	sourceNode string
	targetNode string
	released   atomic.Bool
}

// Release returns the permit exactly once and wakes waiting acquirers.
func (lease *ScopeLease) Release() {
	if lease == nil || lease.budget == nil || lease.released.Swap(true) {
		return
	}
	budget := lease.budget
	budget.mu.Lock()
	switch lease.kind {
	case scopeLeaseSplit:
		if budget.activeSplits > 0 {
			budget.activeSplits--
		}
		budget.tableSplits.dec(lease.table)
	case scopeLeaseMove:
		if budget.activeMoves > 0 {
			budget.activeMoves--
		}
		budget.nodeMoves.dec(lease.sourceNode)
		if lease.targetNode != lease.sourceNode {
			budget.nodeMoves.dec(lease.targetNode)
		}
	}
	if budget.waiters > 0 {
		budget.waiters = 0
		close(budget.wake)
		budget.wake = make(chan struct{})
	}
	budget.mu.Unlock()
}

// TryAcquireSplit attempts to admit one concurrent split for table without
// blocking. It enforces pressure pause, total operation cap, cluster split cap,
// and per-table split cap.
func (budget *ConcurrencyBudget) TryAcquireSplit(table string) (*ScopeLease, error) {
	if budget == nil || table == "" {
		return nil, ErrInvalidConfig
	}
	budget.mu.Lock()
	defer budget.mu.Unlock()
	return budget.tryAcquireSplitLocked(table)
}

// AcquireSplit blocks until a split permit for table is granted, ctx expires,
// or the budget is closed.
func (budget *ConcurrencyBudget) AcquireSplit(ctx context.Context, table string) (*ScopeLease, error) {
	if budget == nil || ctx == nil || table == "" {
		return nil, ErrInvalidConfig
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if budget.policy.NodeBudget != nil {
			if err := budget.policy.NodeBudget.WaitPressure(ctx); err != nil {
				return nil, err
			}
		}
		budget.mu.Lock()
		lease, err := budget.tryAcquireSplitLocked(table)
		if err == nil {
			budget.mu.Unlock()
			return lease, nil
		}
		if errors.Is(err, ErrClosed) {
			budget.mu.Unlock()
			return nil, ErrClosed
		}
		if errors.Is(err, ErrPressurePaused) {
			budget.mu.Unlock()
			if budget.policy.NodeBudget != nil {
				if waitErr := budget.policy.NodeBudget.WaitPressure(ctx); waitErr != nil {
					return nil, waitErr
				}
			}
			continue
		}
		budget.waiters++
		wake := budget.wake
		budget.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (budget *ConcurrencyBudget) tryAcquireSplitLocked(table string) (*ScopeLease, error) {
	if budget.closed {
		return nil, ErrClosed
	}
	if budget.policy.NodeBudget != nil && budget.policy.NodeBudget.Pressure().Paused {
		budget.rejectedPressure++
		return nil, ErrPressurePaused
	}
	total := budget.activeSplits + budget.activeMoves
	if total >= budget.policy.MaxTotalOperations || budget.activeSplits >= budget.policy.MaxClusterSplits {
		budget.rejectedClusterCap++
		return nil, ErrClusterConcurrencyLimit
	}
	if budget.tableSplits.get(table) >= budget.policy.MaxPerTableSplits {
		budget.rejectedTableCap++
		return nil, ErrTableConcurrencyLimit
	}
	budget.activeSplits++
	budget.tableSplits.inc(table)
	budget.acquiredSplits++
	if budget.activeSplits > budget.peakSplits {
		budget.peakSplits = budget.activeSplits
	}
	if newTotal := budget.activeSplits + budget.activeMoves; newTotal > budget.peakTotal {
		budget.peakTotal = newTotal
	}
	return &ScopeLease{budget: budget, kind: scopeLeaseSplit, table: table}, nil
}

// TryAcquireMove attempts to admit one concurrent replica move between
// sourceNode and targetNode without blocking.
func (budget *ConcurrencyBudget) TryAcquireMove(sourceNode, targetNode string) (*ScopeLease, error) {
	if budget == nil || sourceNode == "" || targetNode == "" || sourceNode == targetNode {
		return nil, ErrInvalidConfig
	}
	budget.mu.Lock()
	defer budget.mu.Unlock()
	return budget.tryAcquireMoveLocked(sourceNode, targetNode)
}

// AcquireMove blocks until a move permit for sourceNode -> targetNode is
// granted, ctx expires, or the budget is closed.
func (budget *ConcurrencyBudget) AcquireMove(ctx context.Context, sourceNode, targetNode string) (*ScopeLease, error) {
	if budget == nil || ctx == nil || sourceNode == "" || targetNode == "" || sourceNode == targetNode {
		return nil, ErrInvalidConfig
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if budget.policy.NodeBudget != nil {
			if err := budget.policy.NodeBudget.WaitPressure(ctx); err != nil {
				return nil, err
			}
		}
		budget.mu.Lock()
		lease, err := budget.tryAcquireMoveLocked(sourceNode, targetNode)
		if err == nil {
			budget.mu.Unlock()
			return lease, nil
		}
		if errors.Is(err, ErrClosed) {
			budget.mu.Unlock()
			return nil, ErrClosed
		}
		if errors.Is(err, ErrPressurePaused) {
			budget.mu.Unlock()
			if budget.policy.NodeBudget != nil {
				if waitErr := budget.policy.NodeBudget.WaitPressure(ctx); waitErr != nil {
					return nil, waitErr
				}
			}
			continue
		}
		budget.waiters++
		wake := budget.wake
		budget.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (budget *ConcurrencyBudget) tryAcquireMoveLocked(sourceNode, targetNode string) (*ScopeLease, error) {
	if budget.closed {
		return nil, ErrClosed
	}
	if budget.policy.NodeBudget != nil && budget.policy.NodeBudget.Pressure().Paused {
		budget.rejectedPressure++
		return nil, ErrPressurePaused
	}
	total := budget.activeSplits + budget.activeMoves
	if total >= budget.policy.MaxTotalOperations || budget.activeMoves >= budget.policy.MaxClusterMoves {
		budget.rejectedClusterCap++
		return nil, ErrClusterConcurrencyLimit
	}
	if budget.nodeMoves.get(sourceNode) >= budget.policy.MaxPerNodeMoves ||
		budget.nodeMoves.get(targetNode) >= budget.policy.MaxPerNodeMoves {
		budget.rejectedNodeCap++
		return nil, ErrNodeConcurrencyLimit
	}
	budget.activeMoves++
	budget.nodeMoves.inc(sourceNode)
	budget.nodeMoves.inc(targetNode)
	budget.acquiredMoves++
	if budget.activeMoves > budget.peakMoves {
		budget.peakMoves = budget.activeMoves
	}
	if newTotal := budget.activeSplits + budget.activeMoves; newTotal > budget.peakTotal {
		budget.peakTotal = newTotal
	}
	return &ScopeLease{
		budget:     budget,
		kind:       scopeLeaseMove,
		sourceNode: sourceNode,
		targetNode: targetNode,
	}, nil
}

// Close rejects future acquisitions and wakes all waiting acquirers.
func (budget *ConcurrencyBudget) Close() error {
	if budget == nil {
		return nil
	}
	budget.mu.Lock()
	if !budget.closed {
		budget.closed = true
		budget.waiters = 0
		close(budget.wake)
		budget.wake = make(chan struct{})
	}
	budget.mu.Unlock()
	return nil
}

// Metrics returns a detached snapshot of current occupancy and rejection stats.
func (budget *ConcurrencyBudget) Metrics() ConcurrencyMetrics {
	if budget == nil {
		return ConcurrencyMetrics{}
	}
	budget.mu.Lock()
	defer budget.mu.Unlock()
	return ConcurrencyMetrics{
		ActiveSplits:       budget.activeSplits,
		ActiveMoves:        budget.activeMoves,
		ActiveTotal:        budget.activeSplits + budget.activeMoves,
		PeakSplits:         budget.peakSplits,
		PeakMoves:          budget.peakMoves,
		PeakTotal:          budget.peakTotal,
		ActiveTables:       budget.tableSplits.len(),
		ActiveNodes:        budget.nodeMoves.len(),
		AcquiredSplits:     budget.acquiredSplits,
		AcquiredMoves:      budget.acquiredMoves,
		RejectedClusterCap: budget.rejectedClusterCap,
		RejectedTableCap:   budget.rejectedTableCap,
		RejectedNodeCap:    budget.rejectedNodeCap,
		RejectedPressure:   budget.rejectedPressure,
	}
}
