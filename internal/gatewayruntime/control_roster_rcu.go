package gatewayruntime

import (
	"encoding/binary"
	"encoding/hex"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// controlRosterIncarnations holds the immutable incarnation set for one
// authorized control node. The common single-incarnation case stores its value
// inline without any heap allocation.
type controlRosterIncarnations struct {
	single uint64
	multi  []uint64
}

func (s controlRosterIncarnations) has(inc uint64) bool {
	if inc == 0 {
		return false
	}
	if len(s.multi) == 0 {
		return s.single == inc
	}
	for _, v := range s.multi {
		if v == inc {
			return true
		}
	}
	return false
}

func (s controlRosterIncarnations) add(inc uint64) (controlRosterIncarnations, bool) {
	if s.has(inc) {
		return s, false
	}
	if s.single == 0 && len(s.multi) == 0 {
		return controlRosterIncarnations{single: inc}, true
	}
	if len(s.multi) == 0 {
		return controlRosterIncarnations{multi: []uint64{s.single, inc}}, true
	}
	next := make([]uint64, len(s.multi)+1)
	copy(next, s.multi)
	next[len(s.multi)] = inc
	return controlRosterIncarnations{multi: next}, true
}

// controlRosterEntry is one occupied slot in controlRosterSnapshot.
type controlRosterEntry struct {
	node         rafttransport.NodeID
	incarnations controlRosterIncarnations
	occupied     bool
}

// controlRosterSnapshot is an immutable RCU snapshot of authorized control
// nodes and their known incarnations stored in a flat open-addressed table.
type controlRosterSnapshot struct {
	slots []controlRosterEntry
	mask  uint64
	count int
}

func buildControlRosterSnapshot(entries []controlRosterEntry) *controlRosterSnapshot {
	if len(entries) == 0 {
		return nil
	}
	need := len(entries) * 2
	if need < 8 {
		need = 8
	}
	capPow2 := 1 << bits.Len(uint(need-1))
	slots := make([]controlRosterEntry, capPow2)
	mask := uint64(capPow2 - 1)
	count := 0
	for _, e := range entries {
		if !e.occupied {
			continue
		}
		idx := hashNodeID64(e.node) & mask
		for slots[idx].occupied {
			if slots[idx].node == e.node {
				break
			}
			idx = (idx + 1) & mask
		}
		if !slots[idx].occupied {
			count++
		}
		slots[idx] = e
	}
	if count == 0 {
		return nil
	}
	return &controlRosterSnapshot{slots: slots, mask: mask, count: count}
}

func (s *controlRosterSnapshot) lookup(node rafttransport.NodeID) (controlRosterIncarnations, bool) {
	if s == nil || len(s.slots) == 0 {
		return controlRosterIncarnations{}, false
	}
	idx := hashNodeID64(node) & s.mask
	for {
		e := &s.slots[idx]
		if !e.occupied {
			return controlRosterIncarnations{}, false
		}
		if e.node == node {
			return e.incarnations, true
		}
		idx = (idx + 1) & s.mask
	}
}

func (s *controlRosterSnapshot) entries() []controlRosterEntry {
	if s == nil || s.count == 0 {
		return nil
	}
	out := make([]controlRosterEntry, 0, s.count)
	for i := range s.slots {
		if s.slots[i].occupied {
			out = append(out, s.slots[i])
		}
	}
	return out
}

func (runtime *Runtime) setControlRoster(entries []controlRosterEntry) {
	runtime.controlRosterMu.Lock()
	runtime.controlRoster.Store(buildControlRosterSnapshot(entries))
	runtime.controlRosterMu.Unlock()
}

func (runtime *Runtime) hasControlRosterNode(node rafttransport.NodeID) bool {
	_, ok := runtime.controlRoster.Load().lookup(node)
	return ok
}

func (runtime *Runtime) controlRosterIncarnations(node rafttransport.NodeID) (controlRosterIncarnations, bool) {
	return runtime.controlRoster.Load().lookup(node)
}

func hashNodeID64(id rafttransport.NodeID) uint64 {
	h := binary.LittleEndian.Uint64(id[0:8]) ^ (binary.LittleEndian.Uint64(id[8:16]) * 0x9e3779b97f4a7c15)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func hashGroupKey64(k raftmember.GroupKey) uint64 {
	h := binary.LittleEndian.Uint64(k.GroupID[0:8]) ^
		(binary.LittleEndian.Uint64(k.GroupID[8:16]) * 0x9e3779b97f4a7c15) ^
		binary.LittleEndian.Uint64(k.ShardIncarnation[0:8]) ^
		(k.TopologyRecoveryEpoch * 0xbf58476d1ce4e5b9)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

type nodeIDSlot[V any] struct {
	key      rafttransport.NodeID
	val      V
	occupied bool
}

// nodeIDTable is a zero-unsafe open-addressed table keyed by fixed-size
// rafttransport.NodeID ([16]byte).
type nodeIDTable[V any] struct {
	slots []nodeIDSlot[V]
	len   int
}

func newNodeIDTable[V any](hint int) nodeIDTable[V] {
	var t nodeIDTable[V]
	if hint > 0 {
		t.grow(hint * 2)
	}
	return t
}

func (t *nodeIDTable[V]) grow(newCap int) {
	if newCap < 8 {
		newCap = 8
	}
	if newCap&(newCap-1) != 0 {
		newCap = 1 << bits.Len(uint(newCap-1))
	}
	old := t.slots
	t.slots = make([]nodeIDSlot[V], newCap)
	mask := uint64(newCap - 1)
	t.len = 0
	for i := range old {
		if !old[i].occupied {
			continue
		}
		idx := hashNodeID64(old[i].key) & mask
		for t.slots[idx].occupied {
			idx = (idx + 1) & mask
		}
		t.slots[idx] = old[i]
		t.len++
	}
}

func (t *nodeIDTable[V]) get(key rafttransport.NodeID) (V, bool) {
	var zero V
	n := len(t.slots)
	if n == 0 {
		return zero, false
	}
	mask := uint64(n - 1)
	idx := hashNodeID64(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			return zero, false
		}
		if s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (t *nodeIDTable[V]) put(key rafttransport.NodeID, val V) {
	if len(t.slots) == 0 {
		t.grow(8)
	} else if (t.len+1)*4 >= len(t.slots)*3 {
		t.grow(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	idx := hashNodeID64(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			t.slots[idx] = nodeIDSlot[V]{key: key, val: val, occupied: true}
			t.len++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		idx = (idx + 1) & mask
	}
}

func (t *nodeIDTable[V]) forEach(fn func(key rafttransport.NodeID, val V)) {
	for i := range t.slots {
		if t.slots[i].occupied {
			fn(t.slots[i].key, t.slots[i].val)
		}
	}
}

type groupKeySlot[V any] struct {
	key      raftmember.GroupKey
	val      V
	occupied bool
}

// groupKeyTable is a zero-unsafe open-addressed table keyed by fixed-size
// raftmember.GroupKey.
type groupKeyTable[V any] struct {
	slots []groupKeySlot[V]
	len   int
}

func newGroupKeyTable[V any](hint int) groupKeyTable[V] {
	var t groupKeyTable[V]
	if hint > 0 {
		t.grow(hint * 2)
	}
	return t
}

func (t *groupKeyTable[V]) grow(newCap int) {
	if newCap < 8 {
		newCap = 8
	}
	if newCap&(newCap-1) != 0 {
		newCap = 1 << bits.Len(uint(newCap-1))
	}
	old := t.slots
	t.slots = make([]groupKeySlot[V], newCap)
	mask := uint64(newCap - 1)
	t.len = 0
	for i := range old {
		if !old[i].occupied {
			continue
		}
		idx := hashGroupKey64(old[i].key) & mask
		for t.slots[idx].occupied {
			idx = (idx + 1) & mask
		}
		t.slots[idx] = old[i]
		t.len++
	}
}

func (t *groupKeyTable[V]) get(key raftmember.GroupKey) (V, bool) {
	var zero V
	n := len(t.slots)
	if n == 0 {
		return zero, false
	}
	mask := uint64(n - 1)
	idx := hashGroupKey64(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			return zero, false
		}
		if s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (t *groupKeyTable[V]) put(key raftmember.GroupKey, val V) {
	if len(t.slots) == 0 {
		t.grow(8)
	} else if (t.len+1)*4 >= len(t.slots)*3 {
		t.grow(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	idx := hashGroupKey64(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			t.slots[idx] = groupKeySlot[V]{key: key, val: val, occupied: true}
			t.len++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		idx = (idx + 1) & mask
	}
}

func hexBytesString(src []byte) string {
	var buf [64]byte
	if len(src)*2 <= len(buf) {
		n := hex.Encode(buf[:], src)
		return string(buf[:n])
	}
	return hex.EncodeToString(src)
}
