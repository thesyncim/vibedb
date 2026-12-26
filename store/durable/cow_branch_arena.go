package durable

import (
	"hash/crc32"
	"slices"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// Pointer-free open-addressed hash tables, free-list node/leaf/branch pools,
// coalescing payload arena, and synchronous inline refcount reclamation.

type cowNode struct {
	children [cowBranchFan]uint32
	refCount uint32
	count    uint16
	shift    uint8
	inUse    uint8
}

type cowLeaf struct {
	digest   ContentHash
	dataOff  uint64
	dataLen  uint32
	dataCRC  uint32
	refCount uint32
	inUse    uint8
	_        [3]byte
}

type cowBranch struct {
	id           uint64
	root         uint32
	rootShift    uint8
	active       uint8
	_            [2]byte
	leafCount    uint64
	payloadBytes uint64
}

type cowDedupSlot struct {
	digest ContentHash
	slot   uint32
	_      uint32
}

type cowBranchSlot struct {
	id   uint64
	slot uint32
	_    uint32
}

type cowFreeSpan struct {
	off uint64
	len uint64
}

type cowDiffFrame struct {
	baseNode  uint32
	tgtNode   uint32
	baseShift uint8
	tgtShift  uint8
	_         [6]byte
	prefix    uint64
}

func mixU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func digestHash(d ContentHash) uint64 {
	return mixU64(d[0] ^ mixU64(d[1]))
}

func shiftForKey(k uint64) uint8 {
	shift := uint8(0)
	for shift < cowMaxShift && (k>>(shift+cowBranchBits)) != 0 {
		shift += cowBranchBits
	}
	return shift
}

func (s *CowBranchStore) lookupBranchSlot(id uint64) uint32 {
	if id == 0 || len(s.branchTable) == 0 {
		return cowNilBranch
	}
	mask := uint64(len(s.branchTable) - 1)
	i := mixU64(id) & mask
	for {
		e := s.branchTable[i]
		if e.slot == cowNilBranch {
			return cowNilBranch
		}
		if e.id == id {
			return e.slot
		}
		i = (i + 1) & mask
	}
}

func (s *CowBranchStore) growBranchTable() {
	newCap := len(s.branchTable) * 2
	if newCap < 32 {
		newCap = 32
	}
	old := s.branchTable
	s.branchTable = make([]cowBranchSlot, newCap)
	mask := uint64(newCap - 1)
	for _, e := range old {
		if e.slot == cowNilBranch {
			continue
		}
		i := mixU64(e.id) & mask
		for s.branchTable[i].slot != cowNilBranch {
			i = (i + 1) & mask
		}
		s.branchTable[i] = e
	}
}

func (s *CowBranchStore) insertBranchIndex(id uint64, slot uint32) {
	if (s.branchLen+1)*2 > len(s.branchTable) {
		s.growBranchTable()
	}
	mask := uint64(len(s.branchTable) - 1)
	i := mixU64(id) & mask
	for s.branchTable[i].slot != cowNilBranch {
		i = (i + 1) & mask
	}
	s.branchTable[i] = cowBranchSlot{id: id, slot: slot}
	s.branchLen++
}

func (s *CowBranchStore) deleteBranchIndex(id uint64) {
	mask := uint64(len(s.branchTable) - 1)
	i := mixU64(id) & mask
	for {
		e := s.branchTable[i]
		if e.slot == cowNilBranch {
			return
		}
		if e.id == id {
			break
		}
		i = (i + 1) & mask
	}
	j := (i + 1) & mask
	for s.branchTable[j].slot != cowNilBranch {
		ideal := mixU64(s.branchTable[j].id) & mask
		if ((j - ideal) & mask) >= ((j - i) & mask) {
			s.branchTable[i] = s.branchTable[j]
			i = j
		}
		j = (j + 1) & mask
	}
	s.branchTable[i] = cowBranchSlot{}
	s.branchLen--
}

func (s *CowBranchStore) lookupDedup(d ContentHash) uint32 {
	mask := uint64(len(s.dedupTable) - 1)
	i := digestHash(d) & mask
	for {
		e := s.dedupTable[i]
		if e.slot == cowNilLeaf {
			return cowNilLeaf
		}
		if e.digest == d {
			return e.slot
		}
		i = (i + 1) & mask
	}
}

func (s *CowBranchStore) growDedupTable() {
	newCap := len(s.dedupTable) * 2
	if newCap < 128 {
		newCap = 128
	}
	old := s.dedupTable
	s.dedupTable = make([]cowDedupSlot, newCap)
	mask := uint64(newCap - 1)
	for _, e := range old {
		if e.slot == cowNilLeaf {
			continue
		}
		i := digestHash(e.digest) & mask
		for s.dedupTable[i].slot != cowNilLeaf {
			i = (i + 1) & mask
		}
		s.dedupTable[i] = e
	}
}

func (s *CowBranchStore) insertDedup(d ContentHash, slot uint32) {
	if (s.dedupLen+1)*2 > len(s.dedupTable) {
		s.growDedupTable()
	}
	mask := uint64(len(s.dedupTable) - 1)
	i := digestHash(d) & mask
	for s.dedupTable[i].slot != cowNilLeaf {
		i = (i + 1) & mask
	}
	s.dedupTable[i] = cowDedupSlot{digest: d, slot: slot}
	s.dedupLen++
}

func (s *CowBranchStore) deleteDedup(d ContentHash) {
	mask := uint64(len(s.dedupTable) - 1)
	i := digestHash(d) & mask
	for {
		e := s.dedupTable[i]
		if e.slot == cowNilLeaf {
			return
		}
		if e.digest == d {
			break
		}
		i = (i + 1) & mask
	}
	j := (i + 1) & mask
	for s.dedupTable[j].slot != cowNilLeaf {
		ideal := digestHash(s.dedupTable[j].digest) & mask
		if ((j - ideal) & mask) >= ((j - i) & mask) {
			s.dedupTable[i] = s.dedupTable[j]
			i = j
		}
		j = (j + 1) & mask
	}
	s.dedupTable[i] = cowDedupSlot{}
	s.dedupLen--
}

func (s *CowBranchStore) allocNode(shift uint8) uint32 {
	var id uint32
	if n := len(s.freeNodes); n > 0 {
		id = s.freeNodes[n-1]
		s.freeNodes = s.freeNodes[:n-1]
		s.nodes[id] = cowNode{refCount: 1, shift: shift, inUse: 1}
	} else {
		id = uint32(len(s.nodes))
		s.nodes = append(s.nodes, cowNode{refCount: 1, shift: shift, inUse: 1})
	}
	s.liveNodes++
	return id
}

func (s *CowBranchStore) allocBranch(id uint64, root uint32, rootShift uint8, leafCount, payloadBytes uint64) uint32 {
	var slot uint32
	br := cowBranch{
		id:           id,
		root:         root,
		rootShift:    rootShift,
		active:       1,
		leafCount:    leafCount,
		payloadBytes: payloadBytes,
	}
	if n := len(s.freeBranches); n > 0 {
		slot = s.freeBranches[n-1]
		s.freeBranches = s.freeBranches[:n-1]
		s.branches[slot] = br
	} else {
		slot = uint32(len(s.branches))
		s.branches = append(s.branches, br)
	}
	s.insertBranchIndex(id, slot)
	return slot
}

func (s *CowBranchStore) allocPayload(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	for i := range s.freeSpans {
		sp := s.freeSpans[i]
		if sp.len >= n {
			off := sp.off
			if sp.len == n {
				last := len(s.freeSpans) - 1
				s.freeSpans[i] = s.freeSpans[last]
				s.freeSpans = s.freeSpans[:last]
			} else {
				s.freeSpans[i].off += n
				s.freeSpans[i].len -= n
			}
			return off
		}
	}
	off := uint64(len(s.payload))
	need := int(off + n)
	if cap(s.payload) < need {
		s.payload = slices.Grow(s.payload, int(n))
		s.retrackPayloadLocked(uint64(cap(s.payload)))
	}
	s.payload = s.payload[:need]
	clear(s.payload[off:need])
	return off
}

func (s *CowBranchStore) retrackPayloadLocked(newCap uint64) {
	if newCap == s.payloadTracked {
		return
	}
	if s.payloadTracked > 0 {
		memlife.RecordFree(memlife.TagCowBranch, s.payloadTrackID, s.payloadTracked)
		s.payloadTracked = 0
		s.payloadTrackID = 0
	}
	if newCap > 0 {
		s.payloadTrackID = memlife.RecordAlloc(memlife.TagCowBranch, newCap)
		s.payloadTracked = newCap
	}
}

func (s *CowBranchStore) releasePayloadLocked() {
	if s.payloadTracked > 0 {
		memlife.RecordFree(memlife.TagCowBranch, s.payloadTrackID, s.payloadTracked)
		s.payloadTracked = 0
		s.payloadTrackID = 0
	}
	s.payload = nil
}

func (s *CowBranchStore) freePayload(off, n uint64) {
	if n == 0 {
		return
	}
	end := off + n
	if end == uint64(len(s.payload)) {
		s.payload = s.payload[:off]
		s.trimTrailingFreeSpans()
		return
	}
	clear(s.payload[off:end])
	// Two-sided coalescing: merge with both a left neighbor ending at off and
	// a right neighbor starting at end so bridging frees never fragment the arena.
	leftIdx, rightIdx := -1, -1
	for i := range s.freeSpans {
		sp := s.freeSpans[i]
		if sp.off+sp.len == off {
			leftIdx = i
		} else if end == sp.off {
			rightIdx = i
		}
	}
	switch {
	case leftIdx >= 0 && rightIdx >= 0:
		s.freeSpans[leftIdx].len += n + s.freeSpans[rightIdx].len
		last := len(s.freeSpans) - 1
		s.freeSpans[rightIdx] = s.freeSpans[last]
		s.freeSpans = s.freeSpans[:last]
		s.trimTrailingFreeSpans()
	case leftIdx >= 0:
		s.freeSpans[leftIdx].len += n
		s.trimTrailingFreeSpans()
	case rightIdx >= 0:
		s.freeSpans[rightIdx].off = off
		s.freeSpans[rightIdx].len += n
		s.trimTrailingFreeSpans()
	default:
		s.freeSpans = append(s.freeSpans, cowFreeSpan{off: off, len: n})
	}
}

func (s *CowBranchStore) trimTrailingFreeSpans() {
	for changed := true; changed; {
		changed = false
		for i := 0; i < len(s.freeSpans); i++ {
			if s.freeSpans[i].off+s.freeSpans[i].len == uint64(len(s.payload)) {
				s.payload = s.payload[:s.freeSpans[i].off]
				last := len(s.freeSpans) - 1
				s.freeSpans[i] = s.freeSpans[last]
				s.freeSpans = s.freeSpans[:last]
				changed = true
				break
			}
		}
	}
}

func (s *CowBranchStore) allocLeaf(d ContentHash, payload []byte) uint32 {
	n := uint64(len(payload))
	off := s.allocPayload(n)
	if n > 0 {
		copy(s.payload[off:off+n], payload)
	}
	crc := crc32.Checksum(payload, cowCRCTable)
	var slot uint32
	lf := cowLeaf{digest: d, dataOff: off, dataLen: uint32(n), dataCRC: crc, inUse: 1}
	if k := len(s.freeLeaves); k > 0 {
		slot = s.freeLeaves[k-1]
		s.freeLeaves = s.freeLeaves[:k-1]
		s.leaves[slot] = lf
	} else {
		slot = uint32(len(s.leaves))
		s.leaves = append(s.leaves, lf)
	}
	s.insertDedup(d, slot)
	s.liveLeaves++
	s.uniqueBytes += n
	return slot
}

func (s *CowBranchStore) releaseLeaf(slot uint32) {
	if slot == cowNilLeaf {
		return
	}
	lf := &s.leaves[slot]
	lf.refCount--
	if lf.refCount > 0 {
		return
	}
	s.deleteDedup(lf.digest)
	s.freePayload(lf.dataOff, uint64(lf.dataLen))
	s.uniqueBytes -= uint64(lf.dataLen)
	s.liveLeaves--
	s.reclaimedL++
	*lf = cowLeaf{}
	s.freeLeaves = append(s.freeLeaves, slot)
}

func (s *CowBranchStore) releaseNode(root uint32) {
	if root == cowNilNode {
		return
	}
	stack := s.reclaimStack[:0]
	stack = append(stack, root)
	for len(stack) > 0 {
		top := len(stack) - 1
		id := stack[top]
		stack = stack[:top]
		nd := &s.nodes[id]
		nd.refCount--
		if nd.refCount > 0 {
			continue
		}
		if nd.shift == 0 {
			for i := 0; i < cowBranchFan; i++ {
				if c := nd.children[i]; c != cowNilLeaf {
					s.releaseLeaf(c)
				}
			}
		} else {
			for i := 0; i < cowBranchFan; i++ {
				if c := nd.children[i]; c != cowNilNode {
					stack = append(stack, c)
				}
			}
		}
		*nd = cowNode{}
		s.freeNodes = append(s.freeNodes, id)
		s.liveNodes--
		s.reclaimedN++
	}
	s.reclaimStack = stack[:0]
}

func (s *CowBranchStore) cloneNodeForPath(id uint32, skipIdx int) uint32 {
	src := s.nodes[id]
	cloneID := s.allocNode(src.shift)
	dst := &s.nodes[cloneID]
	dst.children = src.children
	dst.count = src.count
	for i := 0; i < cowBranchFan; i++ {
		if i == skipIdx {
			continue
		}
		c := src.children[i]
		if c == 0 {
			continue
		}
		if src.shift == 0 {
			s.leaves[c].refCount++
		} else {
			s.nodes[c].refCount++
		}
	}
	return cloneID
}
