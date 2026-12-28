package query

import (
	"math/bits"
)

func markMix(hash, part uint64, index int) uint64 {
	hash ^= bits.RotateLeft64(part+uint64(index)*0x517cc1b727220a95, (index*17+11)&63)
	return hash * 0x9ddfea08eb382d69
}

func (b *markBinding) hashInner(cols [][]scalar, row int, work *heapWorkBudget) (uint64, bool, error) {
	if len(b.keyKinds) != len(b.plan.innerKeys) {
		b.keyKinds = resize(b.keyKinds, len(b.plan.innerKeys))
		clear(b.keyKinds)
	}
	hash := uint64(0x9e3779b97f4a7c15)
	known := true
	for i, col := range b.plan.innerKeys {
		value := cols[col][row]
		if value.kind == kindNull {
			known = false
			continue
		}
		b.keyKinds[i] |= uint8(1) << uint8(value.kind)
		part, err := b.hashBuildScalar(value, work)
		if err != nil {
			return 0, false, err
		}
		hash = markMix(hash, part, i)
	}
	return hash, known, nil
}

func (b *markBinding) hashOuter(cols [][]scalar, row int, scratch *evalScratch) (uint64, bool) {
	if scratch.err != nil {
		return 0, false
	}
	hash := uint64(0x9e3779b97f4a7c15)
	known := true
	for i, col := range b.plan.outer {
		value := cols[col][row]
		if value.kind == kindNull {
			known = false
			continue
		}
		if err := b.validateKeyDomains(i, value); err != nil {
			scratch.parkError(err)
			return 0, false
		}
		part, ok := scratch.hashMarkScalar(b.seed, value)
		if !ok {
			return 0, false
		}
		hash = markMix(hash, part, i)
	}
	return hash, known
}

func (b *markBinding) validateKeyDomains(index int, outer scalar) error {
	if index < 0 || index >= len(b.keyKinds) || index >= len(b.plan.keyPositions) {
		return nil
	}
	for kind := kindBool; kind <= kindContainer; kind++ {
		if b.keyKinds[index]&(uint8(1)<<uint8(kind)) == 0 {
			continue
		}
		inner := scalar{kind: kind}
		left, right := inner, outer
		if index < len(b.plan.keyOuterFirst) && b.plan.keyOuterFirst[index] {
			left, right = outer, inner
		}
		if _, err := compareSQLPathScalars(
			b.plan.keyPositions[index], left, Eq, right,
		); err != nil {
			return err
		}
	}
	return nil
}

func (b *markBinding) sameInnerKey(group *markGroup, cols [][]scalar, row int, work *heapWorkBudget) (bool, error) {
	for i, col := range b.plan.innerKeys {
		equal, err := b.equalBuildCell(b.keys[group.key+i], cols[col][row], work)
		if err != nil || !equal {
			return false, err
		}
	}
	return true, nil
}

func (b *markBinding) sameOuterKey(group *markGroup, cols [][]scalar, row int, scratch *evalScratch) bool {
	for i, col := range b.plan.outer {
		if !scratch.equalMarkCell(b, b.keys[group.key+i], cols[col][row]) {
			return false
		}
	}
	return true
}

func (b *markBinding) findInnerGroup(hash uint64, cols [][]scalar, row int, work *heapWorkBudget) (int32, error) {
	if len(b.groupBuckets) == 0 {
		return markEmpty, nil
	}
	for group := b.groupBuckets[uint32(hash)&b.groupMask]; group != markEmpty; group = b.groups[group].next {
		g := &b.groups[group]
		if g.hash == hash {
			equal, err := b.sameInnerKey(g, cols, row, work)
			if err != nil || equal {
				return group, err
			}
		}
	}
	return markEmpty, nil
}

func (b *markBinding) findOuterGroup(hash uint64, cols [][]scalar, row int, scratch *evalScratch) int32 {
	if len(b.groupBuckets) == 0 {
		return markEmpty
	}
	for group := b.groupBuckets[uint32(hash)&b.groupMask]; group != markEmpty; group = b.groups[group].next {
		g := &b.groups[group]
		if g.hash == hash && b.sameOuterKey(g, cols, row, scratch) {
			return group
		}
	}
	return markEmpty
}
