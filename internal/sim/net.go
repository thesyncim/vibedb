package sim

// NetFaultConfig configures deterministic packet-level faults in Net.
type NetFaultConfig struct {
	DropProb    float64 // probability a packet is dropped on Send
	DupProb     float64 // probability a sent packet is duplicated once
	ReorderProb float64 // probability a packet gets extra jitter to reorder delivery
	MinDelayNS  int64   // minimum delivery latency in nanoseconds
	MaxDelayNS  int64   // maximum delivery latency in nanoseconds
}

// NetStats records cumulative deterministic network delivery counters.
type NetStats struct {
	Sent             uint64
	Delivered        uint64
	Dropped          uint64
	PartitionDropped uint64
	Duplicated       uint64
	Reordered        uint64
}

type netPacket struct {
	seq         uint64
	deliverAtNS int64
	from        uint16
	to          uint16
	tag         uint32
	payloadOff  uint32
	payloadLen  uint32
	delivered   bool
}

// Net is a deterministic, goroutine-free simulated message network supporting
// packet drops, duplication, reordering, asymmetric partitions, and symmetric
// heals. Payloads live in a reusable pointer-free slab so steady-state Send
// and Step calls allocate 0 B/op warm.
//
// Not safe for concurrent use without external synchronization.
type Net struct {
	numNodes    int
	cfg         NetFaultConfig
	rng         RNG
	nextSeq     uint64
	blocked     []bool // flattened [from*numNodes + to] asymmetric matrix
	inFlight    []netPacket
	liveCount   int
	payloadSlab []byte
	readyIdx    []int
	stats       NetStats
}

// NewNet creates a deterministic network with numNodes endpoints (0..numNodes-1).
func NewNet(seed uint64, numNodes int, cfg NetFaultConfig) *Net {
	if numNodes < 1 {
		numNodes = 1
	}
	return &Net{
		numNodes: numNodes,
		cfg:      cfg,
		rng:      NewRNG(seed),
		blocked:  make([]bool, numNodes*numNodes),
	}
}

// SetConfig updates the fault-injection configuration.
func (n *Net) SetConfig(cfg NetFaultConfig) {
	n.cfg = cfg
}

// Stats returns cumulative network counters.
func (n *Net) Stats() NetStats {
	return n.stats
}

// InFlight returns the number of undelivered packets currently in transit.
func (n *Net) InFlight() int {
	return n.liveCount
}

// Partition blocks one-way traffic from -> to (asymmetric partition).
func (n *Net) Partition(from, to uint16) {
	if int(from) < n.numNodes && int(to) < n.numNodes {
		n.blocked[int(from)*n.numNodes+int(to)] = true
	}
}

// PartitionSymmetric blocks bidirectional traffic between a and b.
func (n *Net) PartitionSymmetric(a, b uint16) {
	n.Partition(a, b)
	n.Partition(b, a)
}

// Isolate disconnects node from all other endpoints in both directions.
func (n *Net) Isolate(node uint16) {
	if int(node) >= n.numNodes {
		return
	}
	for other := range n.numNodes {
		if other == int(node) {
			continue
		}
		n.PartitionSymmetric(node, uint16(other))
	}
}

// Heal restores one-way traffic from -> to.
func (n *Net) Heal(from, to uint16) {
	if int(from) < n.numNodes && int(to) < n.numNodes {
		n.blocked[int(from)*n.numNodes+int(to)] = false
	}
}

// HealSymmetric restores bidirectional traffic between a and b.
func (n *Net) HealSymmetric(a, b uint16) {
	n.Heal(a, b)
	n.Heal(b, a)
}

// HealAll removes every active partition rule.
func (n *Net) HealAll() {
	clear(n.blocked)
}

// IsPartitioned reports whether one-way traffic from -> to is blocked.
func (n *Net) IsPartitioned(from, to uint16) bool {
	if int(from) >= n.numNodes || int(to) >= n.numNodes {
		return true
	}
	return n.blocked[int(from)*n.numNodes+int(to)]
}

// Send enqueues a packet from -> to at virtual time nowNS, applying partition,
// drop, duplication, and reordering faults deterministically. Returns true if
// at least one copy was queued for delivery.
func (n *Net) Send(from, to uint16, tag uint32, payload []byte, nowNS int64) bool {
	n.stats.Sent++
	if n.IsPartitioned(from, to) {
		n.stats.PartitionDropped++
		return false
	}
	if n.rng.Bool(n.cfg.DropProb) {
		n.stats.Dropped++
		return false
	}

	off := uint32(len(n.payloadSlab))
	n.payloadSlab = append(n.payloadSlab, payload...)
	plen := uint32(len(payload))

	n.enqueuePacket(from, to, tag, off, plen, nowNS)
	if n.rng.Bool(n.cfg.DupProb) {
		n.stats.Duplicated++
		n.enqueuePacket(from, to, tag, off, plen, nowNS)
	}
	return true
}

func (n *Net) enqueuePacket(from, to uint16, tag uint32, off, plen uint32, nowNS int64) {
	n.nextSeq++
	delay := n.sampleDelayNS()
	if n.rng.Bool(n.cfg.ReorderProb) {
		span := max(int64(1), n.cfg.MaxDelayNS-n.cfg.MinDelayNS+1)
		delay += int64(n.rng.Uint64n(uint64(span * 2)))
		n.stats.Reordered++
	}
	n.inFlight = append(n.inFlight, netPacket{
		seq:         n.nextSeq,
		deliverAtNS: nowNS + delay,
		from:        from,
		to:          to,
		tag:         tag,
		payloadOff:  off,
		payloadLen:  plen,
	})
	n.liveCount++
}

func (n *Net) sampleDelayNS() int64 {
	lo := max(int64(0), n.cfg.MinDelayNS)
	hi := max(lo, n.cfg.MaxDelayNS)
	if hi == lo {
		return lo
	}
	return lo + int64(n.rng.Uint64n(uint64(hi-lo+1)))
}

// Step delivers every in-flight packet with deliverAtNS <= nowNS in strict
// (deliverAtNS, seq) order, dropping packets whose link became partitioned.
// Warm steady-state calls allocate 0 B/op.
func (n *Net) Step(nowNS int64, deliver func(from, to uint16, tag uint32, payload []byte)) int {
	if n.liveCount == 0 {
		return 0
	}
	n.readyIdx = n.readyIdx[:0]
	for i := range n.inFlight {
		pkt := &n.inFlight[i]
		if !pkt.delivered && pkt.deliverAtNS <= nowNS {
			n.readyIdx = append(n.readyIdx, i)
		}
	}
	if len(n.readyIdx) == 0 {
		return 0
	}
	// Insertion sort avoids closure/interface allocations and is tiny per step.
	for i := 1; i < len(n.readyIdx); i++ {
		cur := n.readyIdx[i]
		cp := n.inFlight[cur]
		j := i - 1
		for j >= 0 && pktLess(cp, n.inFlight[n.readyIdx[j]]) {
			n.readyIdx[j+1] = n.readyIdx[j]
			j--
		}
		n.readyIdx[j+1] = cur
	}

	delivered := 0
	for _, idx := range n.readyIdx {
		pkt := &n.inFlight[idx]
		pkt.delivered = true
		n.liveCount--
		if n.IsPartitioned(pkt.from, pkt.to) {
			n.stats.PartitionDropped++
			continue
		}
		n.stats.Delivered++
		delivered++
		if deliver != nil {
			payload := n.payloadSlab[pkt.payloadOff : pkt.payloadOff+pkt.payloadLen]
			deliver(pkt.from, pkt.to, pkt.tag, payload)
		}
	}
	if n.liveCount == 0 {
		n.inFlight = n.inFlight[:0]
		n.payloadSlab = n.payloadSlab[:0]
	}
	return delivered
}

func pktLess(a, b netPacket) bool {
	if a.deliverAtNS != b.deliverAtNS {
		return a.deliverAtNS < b.deliverAtNS
	}
	return a.seq < b.seq
}
