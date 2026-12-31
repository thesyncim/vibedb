package query

import "math/bits"

func markMix(hash, part uint64, index int) uint64 {
	hash ^= bits.RotateLeft64(part+uint64(index)*0x517cc1b727220a95, (index*17+11)&63)
	return hash * 0x9ddfea08eb382d69
}

func (b *markBinding) hashInner(cols [][]scalar, row int, work *heapWorkBudget) (uint64, bool, error) {
	if len(b.keyKinds) != len(b.plan.innerKeys) {
		b.keyKinds = resize(b.keyKinds, len(b.plan.innerKeys))
		clear(b.keyKinds)
	}
	hash, known := uint64(0x9e3779b97f4a7c15), true
	for i, col := range b.plan.innerKeys {
		value := cols[col][row]
		if value.kind == kindNull {
			known = false
			continue
		}
		b.keyKinds[i] |= uint8(1) << uint8(value.kind)
		var sem semanticOrder
		if i < len(b.plan.keySem) {
			sem = b.plan.keySem[i]
		}
		part, err := b.hashBuildScalar(sem, value, work)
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
	hash, known := uint64(0x9e3779b97f4a7c15), true
	for i, col := range b.plan.outer {
		value := cols[col][row]
		if value.kind == kindNull {
			known = false
			continue
		}
		var sem semanticOrder
		if i < len(b.plan.keySem) {
			sem = b.plan.keySem[i]
		}
		if i < len(b.keyKinds) && i < len(b.plan.keyPositions) {
			probeFirst := i < len(b.plan.keyOuterFirst) && b.plan.keyOuterFirst[i]
			if err := validateMarkDomainMask(sem, b.keyKinds[i], b.plan.keyPositions[i], value, Eq, probeFirst); err != nil {
				scratch.parkError(err)
				return 0, false
			}
		}
		part, ok := scratch.hashMarkScalar(b.seed, sem, value)
		if !ok {
			return 0, false
		}
		hash = markMix(hash, part, i)
	}
	return hash, known
}

func validateMarkDomainMask(sem semanticOrder, mask uint8, pos int, probe scalar, op Op, probeFirst bool) error {
	for kind := kindBool; kind <= kindContainer; kind++ {
		if mask&(uint8(1)<<uint8(kind)) == 0 {
			continue
		}
		left, right := scalar{kind: kind}, probe
		if probeFirst {
			left, right = probe, scalar{kind: kind}
		}
		if _, err := compareSQLPathScalarsSemantic(sem, pos, left, op, right); err != nil {
			return err
		}
	}
	return nil
}

func (b *markBinding) findInnerGroup(hash uint64, cols [][]scalar, row int, work *heapWorkBudget) (int32, error) {
	if len(b.groupBuckets) == 0 {
		return markEmpty, nil
	}
	for group := b.groupBuckets[uint32(hash)&b.groupMask]; group != markEmpty; group = b.groups[group].next {
		g := &b.groups[group]
		if g.hash != hash {
			continue
		}
		equal := true
		for i, col := range b.plan.innerKeys {
			var sem semanticOrder
			if i < len(b.plan.keySem) {
				sem = b.plan.keySem[i]
			}
			ok, err := b.equalBuildCell(sem, b.keys[g.key+i], cols[col][row], work)
			if err != nil {
				return markEmpty, err
			}
			if !ok {
				equal = false
				break
			}
		}
		if equal {
			return group, nil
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
		if g.hash != hash {
			continue
		}
		equal := true
		for i, col := range b.plan.outer {
			var sem semanticOrder
			if i < len(b.plan.keySem) {
				sem = b.plan.keySem[i]
			}
			if !scratch.equalMarkCell(b, sem, b.keys[g.key+i], cols[col][row]) {
				equal = false
				break
			}
		}
		if equal {
			return group
		}
	}
	return markEmpty
}
