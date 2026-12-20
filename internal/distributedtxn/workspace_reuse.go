package distributedtxn

import "sync/atomic"

// Keep at most one large write prefix idle across the process, independent
// of the number of sessions and CPUs. Contending writers grow their own
// buffers and never wait. Only the first group's pointer-free arrays qualify.
// No disk handles, mapped slices or transaction identities enter this cache.
type writePrefix struct {
	arena  []byte
	writes []stagedWrite
	slots  []keySlot
}

var idleWritePrefix atomic.Pointer[writePrefix]

const (
	prefixThreshold = 256
	maxIdleArena    = 2 << 20
)

// Exchange the small workspace buffers for a previous writer's large ones.
// All workspace references are offsets or ordinals, so growing the underlying
// storage leaves savepoints and prior reads valid.
func (ws *txnWorkspace) growWritePrefix(g *txnGroupState) {
	p := idleWritePrefix.Swap(nil)
	if p == nil {
		ws.prefix = new(writePrefix)
		return
	}
	ws.prefix = p
	if cap(p.arena) > cap(ws.arena) {
		ws.arena, p.arena = append(p.arena[:0], ws.arena...), ws.arena[:0]
	} else {
		p.arena = nil
	}
	if cap(p.writes) > cap(g.writes.heap) {
		g.writes.heap, p.writes = append(p.writes[:0], g.writes.heap...), g.writes.heap[:0]
	} else {
		p.writes = nil
	}
	if len(p.slots) > len(g.writeMap.slots) {
		g.writeMap.slots, p.slots = p.slots, g.writeMap.slots
		for i, s := range p.slots {
			if s.hash != 0 {
				g.writeMap.place(s)
				p.slots[i] = keySlot{}
			}
		}
	} else {
		p.slots = nil
	}
}

func (ws *txnWorkspace) releaseWritePrefix() {
	p := ws.prefix
	ws.prefix = nil
	g := &ws.groups[0]
	ws.arena, p.arena = p.arena, ws.arena[:0]
	if cap(p.arena) > maxIdleArena {
		p.arena = nil
	}
	g.writes.heap, p.writes = p.writes, g.writes.heap[:0]
	clear(g.writeMap.slots)
	g.writeMap.slots, p.slots = p.slots, g.writeMap.slots
	g.writeMap.used = 0
	idleWritePrefix.CompareAndSwap(nil, p)
}

// A wide transaction can touch hundreds of shards with just one write
// each. Keep a single reusable group directory, never one per session.
type wideDirectory struct {
	groups []txnGroupState
	index  map[uint64]int
}

var idleDirectory atomic.Pointer[wideDirectory]

const smallDirectory = 256

func (ws *txnWorkspace) growDirectory() {
	d := idleDirectory.Swap(nil)
	if d == nil {
		d = &wideDirectory{groups: make([]txnGroupState, 0, 2*smallDirectory), index: make(map[uint64]int, 2*smallDirectory)}
	}
	ws.wide = d
	ws.groups, d.groups = append(d.groups[:0], ws.groups...), ws.groups
	clear(d.groups)
	ws.groupIndex, d.index = d.index, ws.groupIndex
	for i := range ws.groups {
		ws.groupIndex[ws.groups[i].groupID] = i
	}
}

// Called after resetting the groups. Only retain a single staged write
// per shard. Don't keep any spill descriptors, locks or index buffers.
func (ws *txnWorkspace) releaseDirectory() {
	d := ws.wide
	ws.wide = nil
	copy(d.groups, ws.groups)
	clear(ws.groups[:smallDirectory])
	ws.groups, d.groups = d.groups, ws.groups
	ws.groupIndex, d.index = d.index, ws.groupIndex
	if cap(d.groups) > 1536 {
		return
	}
	for i := smallDirectory; i < len(d.groups); i++ {
		writes := d.groups[i].writes.heap
		d.groups[i] = txnGroupState{}
		if cap(writes) == 1 {
			d.groups[i].writes.heap = writes
		}
	}
	clear(d.index)
	idleDirectory.CompareAndSwap(nil, d)
}
