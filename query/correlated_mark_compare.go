package query

import (
	"hash/maphash"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/jsoncmp"
)

func (b *markBinding) hashBuildScalar(value scalar, work *heapWorkBudget) (uint64, error) {
	if value.kind != kindContainer {
		return hashJoinValue(b.seed, value), nil
	}
	index, err := buildMarkIndex(value.raw, &b.leftEntries, &b.leftReserved, work)
	if err != nil {
		return 0, err
	}
	return hashMarkNode(b.seed, index.Root()), nil
}

func (b *markBinding) equalBuildCell(c markCell, v scalar, work *heapWorkBudget) (bool, error) {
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
		return b.equalBuildScalars(b.scalarOf(c), v, work)
	}
}

func (b *markBinding) equalBuildScalars(a, c scalar, work *heapWorkBudget) (bool, error) {
	if a.kind != kindContainer || c.kind != kindContainer {
		return compareScalar(a, c) == 0, nil
	}
	left, err := buildMarkIndex(a.raw, &b.leftEntries, &b.leftReserved, work)
	if err != nil {
		return false, err
	}
	right, err := buildMarkIndex(c.raw, &b.rightEntries, &b.rightReserved, work)
	if err != nil {
		return false, err
	}
	return equalMarkNodes(left.Root(), right.Root()), nil
}

func hashMarkNode(seed maphash.Seed, node vibejson.Node) uint64 {
	switch node.Kind() {
	case document.Null:
		return 0x243f6a8885a308d3
	case document.Bool:
		value, _ := node.Bool()
		if value {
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
		// retaining count and multiplicity. The hash only chooses a chain;
		// equalMarkNodes remains authoritative on every candidate.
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
		return jsoncmp.RawStringEqual(
			a.Raw().Bytes(), a.Entry.Flags(), b.Raw().Bytes(), b.Entry.Flags(),
		)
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
		// Canonical object order sorts decoded keys stably: order between
		// different keys is irrelevant, while duplicate values under one key
		// retain their authored order. Locate the corresponding occurrence of
		// each key without allocating a sort or matched bitmap.
		outer, _ := a.ObjectIter()
		outerIndex := 0
		for {
			key, value, ok := outer.Next()
			if !ok {
				return true
			}
			occurrence := 0
			prefix, _ := a.ObjectIter()
			for index := 0; index <= outerIndex; index++ {
				candidate, _, _ := prefix.Next()
				if equalMarkNodes(key, candidate) {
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
				if !equalMarkNodes(key, rk) {
					continue
				}
				seen++
				if seen == occurrence {
					found = equalMarkNodes(value, rv)
					break
				}
			}
			if !found {
				return false
			}
			outerIndex++
		}
	default:
		return false
	}
}

func (s *evalScratch) hashMarkScalar(seed maphash.Seed, value scalar) (uint64, bool) {
	if value.kind != kindContainer {
		return hashJoinValue(seed, value), true
	}
	index, err := buildMarkIndex(value.raw, &s.markLeftEntries, &s.markLeftReserved, s.work)
	if err != nil {
		s.parkError(err)
		return 0, false
	}
	return hashMarkNode(seed, index.Root()), true
}

func (s *evalScratch) equalMarkCell(b *markBinding, c markCell, v scalar) bool {
	ck := c.kind()
	if ck != v.kind {
		return false
	}
	switch ck {
	case kindNull:
		return true
	case kindBool:
		return c.bval() == v.bval
	case kindNumber:
		if c.isInt() && v.isInt {
			return c.ival == v.ival
		}
		return compareScalar(b.scalarOf(c), v) == 0
	case kindString:
		return string(b.cellBytes(c)) == v.sval
	default:
		return s.equalMarkScalars(b.scalarOf(c), v)
	}
}

func (s *evalScratch) equalMarkScalars(a, b scalar) bool {
	if a.kind != kindContainer || b.kind != kindContainer {
		return compareScalar(a, b) == 0
	}
	left, err := buildMarkIndex(a.raw, &s.markLeftEntries, &s.markLeftReserved, s.work)
	if err != nil {
		s.parkError(err)
		return false
	}
	right, err := buildMarkIndex(b.raw, &s.markRightEntries, &s.markRightReserved, s.work)
	if err != nil {
		s.parkError(err)
		return false
	}
	return equalMarkNodes(left.Root(), right.Root())
}
