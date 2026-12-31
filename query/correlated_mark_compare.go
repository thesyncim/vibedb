package query

import (
	"hash/maphash"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/jsoncmp"
)

func markHashScalar(
	seed maphash.Seed,
	sem semanticOrder,
	value scalar,
	entries *[]vibejson.IndexEntry,
	reserved *int64,
	work *heapWorkBudget,
) (uint64, error) {
	if sem != semanticDefault {
		return hashSemanticValue(seed, sem, value), nil
	}
	if value.kind != kindContainer {
		return hashJoinValue(seed, value), nil
	}
	index, err := buildMarkIndex(value.raw, entries, reserved, work)
	if err != nil {
		return 0, err
	}
	return hashMarkNode(seed, index.Root()), nil
}

func markEqualCell(
	b *markBinding,
	sem semanticOrder,
	c markCell,
	v scalar,
	leftEntries *[]vibejson.IndexEntry, leftReserved *int64,
	rightEntries *[]vibejson.IndexEntry, rightReserved *int64,
	work *heapWorkBudget,
) (bool, error) {
	if sem != semanticDefault {
		return compareSemantic(sem, b.scalarOf(c), v) == 0, nil
	}
	ck := c.kind()
	if ck != v.kind {
		return false, nil
	}
	switch ck {
	case kindNull:
		return true, nil
	case kindBool:
		return c.bval() == v.bval, nil
	case kindNumber:
		if c.isInt() && v.isInt {
			return c.ival == v.ival, nil
		}
		return compareScalar(b.scalarOf(c), v) == 0, nil
	case kindString:
		return string(b.cellBytes(c)) == v.sval, nil
	default:
		a := b.scalarOf(c)
		if a.kind != kindContainer || v.kind != kindContainer {
			return compareScalar(a, v) == 0, nil
		}
		left, err := buildMarkIndex(a.raw, leftEntries, leftReserved, work)
		if err != nil {
			return false, err
		}
		right, err := buildMarkIndex(v.raw, rightEntries, rightReserved, work)
		if err != nil {
			return false, err
		}
		return equalMarkNodes(left.Root(), right.Root()), nil
	}
}

func (b *markBinding) hashBuildScalar(sem semanticOrder, value scalar, work *heapWorkBudget) (uint64, error) {
	return markHashScalar(b.seed, sem, value, &b.leftEntries, &b.leftReserved, work)
}

func (b *markBinding) equalBuildCell(sem semanticOrder, c markCell, v scalar, work *heapWorkBudget) (bool, error) {
	return markEqualCell(b, sem, c, v, &b.leftEntries, &b.leftReserved, &b.rightEntries, &b.rightReserved, work)
}

func (s *evalScratch) hashMarkScalar(seed maphash.Seed, sem semanticOrder, value scalar) (uint64, bool) {
	hash, err := markHashScalar(seed, sem, value, &s.markLeftEntries, &s.markLeftReserved, s.work)
	if err != nil {
		s.parkError(err)
		return 0, false
	}
	return hash, true
}

func (s *evalScratch) equalMarkCell(b *markBinding, sem semanticOrder, c markCell, v scalar) bool {
	eq, err := markEqualCell(b, sem, c, v, &s.markLeftEntries, &s.markLeftReserved, &s.markRightEntries, &s.markRightReserved, s.work)
	if err != nil {
		s.parkError(err)
		return false
	}
	return eq
}

func hashMarkNode(seed maphash.Seed, node vibejson.Node) uint64 {
	switch node.Kind() {
	case document.Null:
		return 0x243f6a8885a308d3
	case document.Bool:
		if v, _ := node.Bool(); v {
			return 0x9e3779b97f4a7c15
		}
		return 0xbf58476d1ce4e5b9
	case document.Number:
		number, _ := node.NumberBytes()
		return hashExactJoinNumber(seed, number)
	case document.String:
		var hash maphash.Hash
		hash.SetSeed(seed)
		_ = hash.WriteByte(byte(document.String))
		if clean, ok := node.StringBytes(); ok {
			_, _ = hash.Write(clean)
		} else {
			raw := node.Raw().Bytes()
			iter := jsoncmp.StringByteIter{Raw: raw[1 : len(raw)-1]}
			for {
				value, ok := iter.Next()
				if !ok {
					break
				}
				_ = hash.WriteByte(value)
			}
		}
		return hash.Sum64()
	case document.Array:
		hash := uint64(0x13198a2e03707344)
		iter, _ := node.ArrayIter()
		for index := 0; ; index++ {
			value, ok := iter.Next()
			if !ok {
				return markMix(hash, uint64(index), index)
			}
			hash = markMix(hash, hashMarkNode(seed, value), index)
		}
	case document.Object:
		// Three commutative accumulators make member order irrelevant while
		// retaining count and multiplicity; equalMarkNodes remains authoritative.
		var sum, xor, square uint64
		count := 0
		iter, _ := node.ObjectIter()
		for {
			key, value, ok := iter.Next()
			if !ok {
				break
			}
			pair := markMix(hashMarkNode(seed, key), hashMarkNode(seed, value), 1)
			mixed := pair ^ bits.RotateLeft64(pair, int(pair&63))
			sum += mixed
			xor ^= mixed
			square += mixed * mixed
			count++
		}
		var hash maphash.Hash
		hash.SetSeed(seed)
		_ = hash.WriteByte(byte(document.Object))
		hashJoinUint(&hash, uint64(count))
		hashJoinUint(&hash, sum)
		hashJoinUint(&hash, xor)
		hashJoinUint(&hash, square)
		return hash.Sum64()
	default:
		return 0
	}
}

func equalMarkNodes(a, b vibejson.Node) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	switch a.Kind() {
	case document.Null:
		return true
	case document.Bool:
		av, _ := a.Bool()
		bv, _ := b.Bool()
		return av == bv
	case document.Number:
		av, _ := a.NumberBytes()
		bv, _ := b.NumberBytes()
		return jsoncmp.NumberEqual(av, bv)
	case document.String:
		return jsoncmp.RawStringEqual(a.Raw().Bytes(), a.Entry.Flags(), b.Raw().Bytes(), b.Entry.Flags())
	case document.Array:
		ai, _ := a.ArrayIter()
		bi, _ := b.ArrayIter()
		for {
			av, aok := ai.Next()
			bv, bok := bi.Next()
			if aok != bok {
				return false
			}
			if !aok {
				return true
			}
			if !equalMarkNodes(av, bv) {
				return false
			}
		}
	case document.Object:
		an, _ := a.ObjectLen()
		bn, _ := b.ObjectLen()
		if an != bn {
			return false
		}
		// Match duplicate keys by occurrence order without allocating.
		outer, _ := a.ObjectIter()
		for outerIndex := 0; ; outerIndex++ {
			key, value, ok := outer.Next()
			if !ok {
				return true
			}
			occurrence := 0
			prefix, _ := a.ObjectIter()
			for index := 0; index <= outerIndex; index++ {
				if candidate, _, _ := prefix.Next(); equalMarkNodes(key, candidate) {
					occurrence++
				}
			}
			right, _ := b.ObjectIter()
			seen, found := 0, false
			for {
				rk, rv, ok := right.Next()
				if !ok {
					break
				}
				if equalMarkNodes(key, rk) {
					seen++
					if seen == occurrence {
						found = equalMarkNodes(value, rv)
						break
					}
				}
			}
			if !found {
				return false
			}
		}
	default:
		return false
	}
}
