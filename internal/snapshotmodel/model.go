package snapshotmodel

import (
	"container/heap"
	"fmt"
	"math/rand"
	"strconv"

	"github.com/thesyncim/vibedb/internal/histcheck"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// Mutation selects one deliberately introduced bug. Each exists to prove
// that a named check catches exactly the bug it is for.
type Mutation uint32

const (
	// MutCommitAtMin commits a transaction at the minimum instead of the
	// maximum of its prepare timestamps, and the target guard that rejects
	// s < prepare ts is off.
	MutCommitAtMin Mutation = 1 << iota
	// MutClosureIgnoresPrepared computes closed = CommitClock, ignoring
	// prepared transactions.
	MutClosureIgnoresPrepared
	// MutReadFresherBelowFloor answers a read whose T is below the replica's
	// floor from what the window still holds instead of refusing.
	MutReadFresherBelowFloor
	// MutFloorNotResetOnSnapshot keeps the old floor when a replica installs
	// a snapshot and loses its before-images.
	MutFloorNotResetOnSnapshot
	// MutSkipTick never proposes the on-demand tick entry, so an idle group
	// never closes a read's T.
	MutSkipTick
	// MutNoClockHandoff stamps entries from the leader's HLC alone, without
	// absorbing the CommitClock, so a new leader with a slower clock goes
	// backwards.
	MutNoClockHandoff
	// MutParticipantVisibleEarly versions a non-coordinator participant's
	// writes at its own commit-entry stamp instead of the transaction's s.
	MutParticipantVisibleEarly
	// MutNoGatewayPropagation stops gateways from sending their observed
	// maximum timestamp with requests.
	MutNoGatewayPropagation
	// MutLeaderReadFromFollower serves leader reads from any replica.
	MutLeaderReadFromFollower
	// MutSessionFloorIgnored stops sessions from carrying their floor: their
	// highest read T and own commit timestamps.
	MutSessionFloorIgnored
	// MutStaleReadAtClosed picks a stale read's T as some replica's closed
	// timestamp, with no lower bound from the requested staleness.
	MutStaleReadAtClosed
	// MutAbortAppliesWrites applies an aborted transaction's prepared
	// writes when it releases them.
	MutAbortAppliesWrites
	// MutFloorNotResetOnReopen keeps the old floor when a replica reopens
	// without its in-memory before-images.
	MutFloorNotResetOnReopen
	// MutFloorNotResetOnTransition keeps the old floor when an ownership or
	// schema transition discards the before-images.
	MutFloorNotResetOnTransition
	// MutStrongReadGatewayClock takes a strong read's T from the gateway's
	// HLC instead of the leaders' CommitClocks.
	MutStrongReadGatewayClock
	// MutStrongReadMin takes the minimum instead of the maximum of the
	// leaders' CommitClocks.
	MutStrongReadMin
	// MutStrongReadNoClose answers a strong read's step 2 on a replica that
	// has not closed T.
	MutStrongReadNoClose
	// MutAckAtDecision acknowledges a transaction once its decision is
	// durable, before every participant applied it.
	MutAckAtDecision
	// MutLeaseObserverEarly has a peer drop a node from its must-ack set
	// after half the lease, while the node may still stamp on it.
	MutLeaseObserverEarly
	// MutHolderPastExpiry has a node treat its leases as valid for three
	// lease durations.
	MutHolderPastExpiry
	// MutSkipHandshake lets a restarted or joining node stamp before it
	// holds leases from a majority.
	MutSkipHandshake
	// MutJoinerNotAdded has a peer grant a restarted node's lease without
	// adding it to its must-ack set.
	MutJoinerNotAdded
	// MutNoRestartQuarantine lets a restarted node confirm timestamps at
	// once, while leases it granted before the restart may still be valid.
	MutNoRestartQuarantine
	// MutStamperSetOnly acknowledges once every member of the stamper's own
	// must-ack set absorbed the timestamp, instead of a majority of nodes
	// that each forward it to their must-ack sets.
	MutStamperSetOnly
	// MutAllPeerLeases requires a lease from every peer to stamp, instead
	// of from a majority.
	MutAllPeerLeases
	// MutNoCeiling drops the persisted HLC ceiling: a restarted node's
	// HLC starts from its physical clock and applied state only.
	MutNoCeiling
)

// Config fixes one run. Run takes it as given; start from DefaultConfig.
type Config struct {
	Seed     int64
	Groups   int
	Keys     int // per group
	Nodes    int // each node hosts one replica of every group
	Gateways int
	Sessions int
	// Workload is the true-time length of the faulty phase; Drain follows
	// with no faults and one last strong read of every group per session.
	Workload int64
	Drain    int64
	// MaxSkew bounds |physical clock - true time| for every node and
	// gateway, except the BadClock node.
	MaxSkew  int64
	MinDelay int64
	MaxDelay int64
	DropRate float64
	// Window is the number of before-images a replica keeps.
	Window int
	// StaleBound is the bound of stale reads.
	StaleBound int64
	// StallBound is how long a read may wait for closure before the model
	// records a closure stall and the client gives up.
	StallBound int64
	// WriteFraction is the share of operations that write; half of them
	// are multi-group transactions.
	WriteFraction float64
	// LeaderTransfers, Restarts and Transitions count the leader moves,
	// node restarts and ownership or schema transitions of the faulty phase.
	LeaderTransfers, Restarts, Transitions int
	// BadClock, when nonzero, sets node 0's physical clock that far ahead of
	// true time, outside MaxSkew.
	BadClock int64
	// StrictOrder selects clock rounds (strict.go): writes are acknowledged
	// only after a majority confirmed their timestamp.
	StrictOrder bool
	// LeaseDuration and Heartbeat time the stamping leases; RateDrift bounds
	// the rate error of every node's elapsed clock.
	LeaseDuration, Heartbeat int64
	// CeilingStep is how far past a confirmed timestamp a node raises its
	// persisted HLC ceiling, trading ceiling writes for clock jumps.
	CeilingStep int64
	RateDrift   float64
	// SlowNode, when nonzero, names node SlowNode-1, whose clock-protocol
	// messages take SlowDelay longer.
	SlowNode  int
	SlowDelay int64
	// PairPartitions cuts that many random node pairs for 100-500 ms;
	// Isolations cuts every pair of a random node for 100-500 ms. Cuts
	// affect the clock protocol only: Raft groups still commit.
	PairPartitions, Isolations int
	// KillNodeAt, when nonzero, stops node 1 for good that long into the
	// workload. JoinNode keeps the last node down until it joins at a random
	// instant of the workload.
	KillNodeAt int64
	JoinNode   bool
	// NodeSkews, when set, fixes node i's skew to NodeSkews[i].
	NodeSkews []int64
	// TargetNode, when nonzero, makes every restart and isolation hit node
	// TargetNode-1.
	TargetNode int
	// PinnedCut cuts nodes 0 and 1 apart for the whole faulty phase.
	PinnedCut bool
	// FastRestart brings a restarted node back within 5-35 ms instead of
	// 100-300 ms: faster than a stamping lease it granted can expire.
	FastRestart bool
	// GatewaysExact gives gateways skew-free clocks, so stale-read ticks do
	// not carry a fast gateway's time into every leader.
	GatewaysExact bool
	// CoordinatorDeath is the chance a transaction's coordinator dies
	// during the faulty phase.
	CoordinatorDeath float64
	// WriteTimeout is how long a client waits for a single-key write; a
	// transaction gets twice that. Past it the outcome is unknown.
	WriteTimeout int64
	Mutations    Mutation
}

// DefaultConfig is the configuration the sweep uses.
func DefaultConfig(seed int64) Config {
	return Config{
		Seed: seed, Groups: 3, Keys: 2, Nodes: 3, Gateways: 2, Sessions: 6,
		Workload: 3000 * ms, Drain: 6000 * ms,
		MaxSkew: 8 * ms, MinDelay: 1 * ms, MaxDelay: 6 * ms, DropRate: 0.03,
		Window: 6, StaleBound: 40 * ms, StallBound: 2500 * ms, WriteFraction: 0.5,
		LeaderTransfers: 4, Restarts: 2, Transitions: 2,
		LeaseDuration: 60 * ms, Heartbeat: 15 * ms, CeilingStep: 50 * ms, RateDrift: 0.01, WriteTimeout: 300 * ms,
		CoordinatorDeath: 0.08,
	}
}

// Stall is a liveness failure: a read's T never became closed on a group.
type Stall struct {
	Op     uint64
	Group  int
	T      hlc.Timestamp
	Closed hlc.Timestamp
}

func (s Stall) String() string {
	return "closure-stall: read " + strconv.FormatUint(s.Op, 10) +
		" at T=" + s.T.String() +
		" never closed on group " + strconv.Itoa(s.Group) +
		" (closed " + s.Closed.String() + ")"
}

// Stats counts what a run exercised, so a passing sweep is not vacuous.
type Stats struct {
	Writes, TxnWrites, UnknownWrites      int
	StrongReads, CrossGroupStrongReads    int
	StaleReads, LeaderReads               int
	HistoryUnavailable                    int
	CoordinatorDeaths, Recoveries         int
	SnapshotInstalls, LeaderChanges       int
	Reopens, Transitions, Ticks, Prunings int
	NotClosedRetries, AbortedTransactions int
	// ClockRegressions counts entries a replica applied with a stamp not
	// above its CommitClock; the unmutated model must have none.
	ClockRegressions int
	// StampsAhead counts entries stamped more than MaxSkew ahead of true
	// time; MaxStampAhead is the largest such lead, in nanoseconds.
	StampsAhead   int
	MaxStampAhead int64
	// StrictOrder: proposals held for want of a stamping lease, node
	// handshakes, clock-protocol messages, and node pairs cut.
	StampsHeld, Handshakes, ClockMessages, PairCuts int
	// StampsOutsideLease counts StrictOrder stamps the lease rules forbid;
	// only a lease mutation produces them.
	StampsOutsideLease int
	// HeartbeatMessages is the lease share of ClockMessages.
	HeartbeatMessages int
	// MaxStampHold is the longest a proposal waited for a stamping lease;
	// StampHoldsAbandoned counts proposals dropped after StallBound.
	MaxStampHold        int64
	StampHoldsAbandoned int
	// AckedAfterLeaseLost counts single-key writes acknowledged after their
	// stamper lost its lease majority.
	AckedAfterLeaseLost int
	// CeilingWrites counts persisted HLC ceiling writes.
	CeilingWrites int
	// ConfirmsAbandoned counts confirmation rounds and forward waits given
	// up after twice StallBound.
	ConfirmsAbandoned int
}

// Add accumulates o into s.
func (s *Stats) Add(o Stats) {
	s.Writes += o.Writes
	s.TxnWrites += o.TxnWrites
	s.UnknownWrites += o.UnknownWrites
	s.StrongReads += o.StrongReads
	s.CrossGroupStrongReads += o.CrossGroupStrongReads
	s.StaleReads += o.StaleReads
	s.LeaderReads += o.LeaderReads
	s.HistoryUnavailable += o.HistoryUnavailable
	s.CoordinatorDeaths += o.CoordinatorDeaths
	s.Recoveries += o.Recoveries
	s.SnapshotInstalls += o.SnapshotInstalls
	s.LeaderChanges += o.LeaderChanges
	s.Reopens += o.Reopens
	s.Transitions += o.Transitions
	s.Ticks += o.Ticks
	s.Prunings += o.Prunings
	s.NotClosedRetries += o.NotClosedRetries
	s.AbortedTransactions += o.AbortedTransactions
	s.ClockRegressions += o.ClockRegressions
	s.StampsAhead += o.StampsAhead
	s.MaxStampAhead = max(s.MaxStampAhead, o.MaxStampAhead)
	s.StampsHeld += o.StampsHeld
	s.Handshakes += o.Handshakes
	s.ClockMessages += o.ClockMessages
	s.PairCuts += o.PairCuts
	s.StampsOutsideLease += o.StampsOutsideLease
	s.HeartbeatMessages += o.HeartbeatMessages
	s.MaxStampHold = max(s.MaxStampHold, o.MaxStampHold)
	s.StampHoldsAbandoned += o.StampHoldsAbandoned
	s.ConfirmsAbandoned += o.ConfirmsAbandoned
	s.CeilingWrites += o.CeilingWrites
	s.AckedAfterLeaseLost += o.AckedAfterLeaseLost
}

// Result is what one run produced.
type Result struct {
	History *histcheck.History
	Stalls  []Stall
	// Invariants lists internal model assertions that failed; the
	// unmutated model must produce none.
	Invariants []string
	Stats      Stats
	// WriteLatencies holds invoke-to-acknowledgement times of OK writes;
	// ConfirmWaits holds StrictOrder confirmation round times.
	WriteLatencies, ConfirmWaits []int64
}

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type queue []event

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *queue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*q = old[:len(old)-1]
	return e
}

// clockNode is anything with a skewed physical clock and an HLC: a data
// node or a gateway.
type clockNode struct {
	skew  int64
	clock *hlc.Clock
}

type sim struct {
	cfg  Config
	rng  *rand.Rand
	now  int64
	seq  uint64
	q    queue
	mut  Mutation
	hist histcheck.History

	nodes    []node
	groups   []group
	gateways []gateway
	sessions []session
	nextID   uint64
	nextTxn  uint64

	stalls       []Stall
	strict       []strictNode
	cuts         []bool
	confirmWaits []int64
	latencies    []int64
	invariants   []string
	stats        Stats
}

func (s *sim) has(m Mutation) bool { return s.mut&m != 0 }

func (s *sim) at(t int64, fn func()) {
	s.seq++
	heap.Push(&s.q, event{at: t, seq: s.seq, fn: fn})
}

func (s *sim) after(d int64, fn func()) { s.at(s.now+d, fn) }

func (s *sim) faulty() bool { return s.now < s.cfg.Workload }

// send delivers fn after a network delay, or drops it during the faulty
// phase. Independent delays reorder messages.
func (s *sim) send(fn func()) {
	if s.faulty() && s.rng.Float64() < s.cfg.DropRate {
		return
	}
	s.after(s.cfg.MinDelay+s.rng.Int63n(s.cfg.MaxDelay-s.cfg.MinDelay+1), fn)
}

func (s *sim) newClockNode() *clockNode {
	c := &clockNode{skew: s.rng.Int63n(2*s.cfg.MaxSkew+1) - s.cfg.MaxSkew}
	c.reset(s)
	return c
}

// reset gives the node a fresh HLC, as after a process restart.
func (c *clockNode) reset(s *sim) {
	c.clock = hlc.NewClock(func() int64 { return s.now + c.skew }, 0)
}

func (c *clockNode) phys(s *sim) int64 { return s.now + c.skew }

func (s *sim) update(c *clockNode, t hlc.Timestamp) {
	if _, err := c.clock.Update(t); err != nil {
		s.invariant("hlc update: %v", err)
	}
}

func (s *sim) invariant(format string, args ...any) {
	s.invariants = append(s.invariants, "t="+strconv.FormatInt(s.now, 10)+": "+fmt.Sprintf(format, args...))
}

func (s *sim) record(op histcheck.Op) { s.hist.Ops = append(s.hist.Ops, op) }

// Run simulates one seeded configuration to completion. It is
// deterministic: equal configs produce equal results.
func Run(cfg Config) Result {
	s := &sim{cfg: cfg, rng: rand.New(rand.NewSource(cfg.Seed)), mut: cfg.Mutations}
	s.now = 1_000_000_000 // positive wall times even under negative skew
	s.nodes = make([]node, cfg.Nodes)
	for i := range cfg.Nodes {
		s.nodes[i] = node{clockNode: s.newClockNode(), up: true}
	}
	for i, skew := range cfg.NodeSkews {
		s.nodes[i].skew = skew
	}
	if cfg.BadClock != 0 {
		s.nodes[0].skew = cfg.BadClock
	}
	s.groups = make([]group, cfg.Groups)
	for g := range cfg.Groups {
		s.groups[g] = s.newGroup(g)
	}
	s.gateways = make([]gateway, cfg.Gateways)
	for i := range cfg.Gateways {
		gw := gateway{clockNode: s.newClockNode(), name: "gw" + strconv.Itoa(i)}
		if cfg.GatewaysExact {
			gw.skew = 0
		}
		s.gateways[i] = gw
	}
	start := s.now
	s.cfg.Workload += start
	s.cfg.Drain += s.cfg.Workload
	s.sessions = make([]session, cfg.Sessions)
	for i := range cfg.Sessions {
		s.sessions[i] = session{name: "c" + strconv.Itoa(i)}
		sess := &s.sessions[i]
		s.after(s.rng.Int63n(5_000_000), func() { s.nextOp(sess) })
	}
	s.cuts = make([]bool, cfg.Nodes*cfg.Nodes)
	if cfg.StrictOrder {
		s.strictInit()
	}
	if cfg.JoinNode {
		last := len(s.nodes) - 1
		s.nodes[last].up = false
		s.after(s.rng.Int63n(s.cfg.Workload-s.now), func() { s.startNode(last) })
	}
	s.scheduleFaults()
	for s.q.Len() > 0 {
		e := heap.Pop(&s.q).(event)
		s.now = e.at
		e.fn()
	}
	return Result{History: &s.hist, Stalls: s.stalls, Invariants: s.invariants, Stats: s.stats,
		WriteLatencies: s.latencies, ConfirmWaits: s.confirmWaits}
}

// scheduleFaults plans the faulty phase: leader transfers, node restarts,
// follower partitions (healed by catch-up or snapshot install), ownership
// or schema transitions, all at random instants.
func (s *sim) scheduleFaults() {
	span := s.cfg.Workload - s.now
	for range s.cfg.LeaderTransfers {
		s.after(s.rng.Int63n(span), func() {
			g := &s.groups[s.rng.Intn(len(s.groups))]
			s.changeLeader(g, s.rng.Intn(len(s.nodes)))
		})
	}
	for range s.cfg.Restarts {
		s.after(s.rng.Int63n(span), func() { s.restartNode(s.pickNode(s.cfg.TargetNode)) })
	}
	for range 6 {
		s.after(s.rng.Int63n(span), func() {
			g := &s.groups[s.rng.Intn(len(s.groups))]
			r := &g.replicas[s.rng.Intn(len(g.replicas))]
			if r.cut || g.leader == r.node {
				return
			}
			r.cut = true
			s.after(100_000_000+s.rng.Int63n(300_000_000), func() { s.heal(g, r) })
		})
	}
	for range s.cfg.PairPartitions {
		s.after(s.rng.Int63n(span), func() {
			a, b := s.rng.Intn(len(s.nodes)), s.rng.Intn(len(s.nodes))
			if a == b {
				return
			}
			idx := s.cutIndex(a, b)
			s.cuts[idx] = true
			s.stats.PairCuts++
			s.after(100*ms+s.rng.Int63n(400*ms), func() { s.cuts[idx] = false })
		})
	}
	for range s.cfg.Isolations {
		s.after(s.rng.Int63n(span), func() {
			n := s.pickNode(s.cfg.TargetNode)
			var indices []int
			for p := range s.nodes {
				if p != n {
					idx := s.cutIndex(n, p)
					s.cuts[idx] = true
					indices = append(indices, idx)
				}
			}
			s.stats.PairCuts += len(indices)
			s.after(100*ms+s.rng.Int63n(400*ms), func() {
				for _, idx := range indices {
					s.cuts[idx] = false
				}
			})
		})
	}
	if s.cfg.PinnedCut {
		idx := s.cutIndex(0, 1)
		s.cuts[idx] = true
		s.after(span, func() { s.cuts[idx] = false })
	}
	if s.cfg.KillNodeAt != 0 {
		s.after(s.cfg.KillNodeAt, func() {
			if s.nodes[1].up {
				s.stopNode(1)
			}
			s.nodes[1].dead = true
		})
	}
	for range s.cfg.Transitions {
		s.after(s.rng.Int63n(span), func() {
			g := &s.groups[s.rng.Intn(len(s.groups))]
			s.propose(g, entry{kind: entryTransition}, func(applyResult) { s.stats.Transitions++ })
		})
	}
}

func (s *sim) cutIndex(a, b int) int {
	if a > b {
		a, b = b, a
	}
	return a*len(s.nodes) + b
}

func (s *sim) pickNode(target int) int {
	if target > 0 {
		return target - 1
	}
	return s.rng.Intn(len(s.nodes))
}
