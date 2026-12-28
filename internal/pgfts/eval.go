package pgfts

import "bytes"

// Match evaluates PostgreSQL's tsvector @@ tsquery match operator.
// It supports boolean logic (&, |, !), weight masks (:A..:D), prefix matching
// (:*), stripped tsvectors, and exact <N> / <-> positional phrase matching
// (including nested phrases and negated phrase operands).
//
// Match is read-only on both v and q (goroutine-safe) and executes with
// 0 B/op, 0 allocs/op.
func Match(v *TSVector, q *TSQuery) bool {
	if v == nil || q == nil || q.Empty() || len(v.Entries) == 0 {
		return false
	}
	return v.evalBool(q, q.Root)
}

func (v *TSVector) evalBool(q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		return v.hasLexeme(q, idx)
	case OpNot:
		return !v.evalBool(q, n.Left)
	case OpAnd:
		return v.evalBool(q, n.Left) && v.evalBool(q, n.Right)
	case OpOr:
		return v.evalBool(q, n.Left) || v.evalBool(q, n.Right)
	case OpPhrase:
		return v.evalPhraseAny(q, idx)
	default:
		return false
	}
}

func (v *TSVector) hasLexeme(q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
	if !n.Prefix {
		ei := v.FindLexeme(lex)
		if ei < 0 {
			return false
		}
		if n.WeightMask == 0 {
			return true
		}
		return v.entryMatchesWeight(ei, n.WeightMask)
	}
	ei := v.LowerBoundLexeme(lex)
	for ei < len(v.Entries) {
		if !bytes.HasPrefix(v.LexemeBytes(ei), lex) {
			break
		}
		if n.WeightMask == 0 || v.entryMatchesWeight(ei, n.WeightMask) {
			return true
		}
		ei++
	}
	return false
}

func (v *TSVector) entryMatchesWeight(ei int, mask uint8) bool {
	for _, p := range v.LexemePositions(ei) {
		if (uint8(1)<<p.Weight())&mask != 0 {
			return true
		}
	}
	return false
}

// matchLexemeAtPos reports whether lexeme node idx occurs at 1-based position
// pos in v (satisfying its WeightMask, if any).
func (v *TSVector) matchLexemeAtPos(q *TSQuery, idx int32, pos uint16) bool {
	n := q.Nodes[idx]
	lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
	if !n.Prefix {
		ei := v.FindLexeme(lex)
		if ei < 0 {
			return false
		}
		return v.entryHasPos(ei, pos, n.WeightMask)
	}
	ei := v.LowerBoundLexeme(lex)
	for ei < len(v.Entries) {
		if !bytes.HasPrefix(v.LexemeBytes(ei), lex) {
			break
		}
		if v.entryHasPos(ei, pos, n.WeightMask) {
			return true
		}
		ei++
	}
	return false
}

func (v *TSVector) entryHasPos(ei int, pos uint16, mask uint8) bool {
	positions := v.LexemePositions(ei)
	lo, hi := 0, len(positions)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if positions[mid].Pos() < pos {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(positions) && positions[lo].Pos() == pos {
		if mask == 0 {
			return true
		}
		return (uint8(1)<<positions[lo].Weight())&mask != 0
	}
	return false
}

// phraseNodeWidth returns the positional span width (endPos - startPos) of node
// idx inside a phrase expression, matching PostgreSQL's ExecPhraseData.width.
// fixed is false only when an OpOr combines sub-phrases of differing widths.
func (q *TSQuery) phraseNodeWidth(idx int32) (width int32, fixed bool) {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		return 0, true
	case OpNot:
		return q.phraseNodeWidth(n.Left)
	case OpPhrase:
		wL, fL := q.phraseNodeWidth(n.Left)
		wR, fR := q.phraseNodeWidth(n.Right)
		return wL + int32(n.Dist) + wR, fL && fR
	case OpAnd:
		wL, fL := q.phraseNodeWidth(n.Left)
		wR, fR := q.phraseNodeWidth(n.Right)
		if wL == wR && fL && fR {
			return wL, true
		}
		if wL < wR {
			return wR, false
		}
		return wL, false
	case OpOr:
		wL, fL := q.phraseNodeWidth(n.Left)
		wR, fR := q.phraseNodeWidth(n.Right)
		if wL == wR && fL && fR {
			return wL, true
		}
		return 0, false
	default:
		return 0, true
	}
}

// matchEndingAt reports whether node idx matches inside v with its anchor (end)
// position equal to endPos, restricted to positions within [minPos, maxPos]
// when bounded (minPos == 0 means unbounded).
func (v *TSVector) matchEndingAt(q *TSQuery, idx int32, endPos, minPos, maxPos int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if endPos < 1 || endPos > int32(MaxPosition) {
			return false
		}
		if minPos > 0 && (endPos < minPos || endPos > maxPos) {
			return false
		}
		return v.matchLexemeAtPos(q, idx, uint16(endPos))
	case OpNot:
		// Negated checks test global absence at endPos in v (never restricted
		// by a cover window, so a nearby excluded term cannot be hidden).
		return !v.matchEndingAt(q, n.Left, endPos, 0, 0)
	case OpAnd:
		return v.matchEndingAt(q, n.Left, endPos, minPos, maxPos) &&
			v.matchEndingAt(q, n.Right, endPos, minPos, maxPos)
	case OpOr:
		return v.matchEndingAt(q, n.Left, endPos, minPos, maxPos) ||
			v.matchEndingAt(q, n.Right, endPos, minPos, maxPos)
	case OpPhrase:
		return v.matchPhraseEndingAt(q, n.Left, int32(n.Dist), n.Right, endPos, minPos, maxPos)
	default:
		return false
	}
}

func (v *TSVector) matchPhraseEndingAt(q *TSQuery, leftIdx, dist, rightIdx, endPos, minPos, maxPos int32) bool {
	wR, fixed := q.phraseNodeWidth(rightIdx)
	if fixed {
		if !v.matchEndingAt(q, rightIdx, endPos, minPos, maxPos) {
			return false
		}
		return v.matchEndingAt(q, leftIdx, endPos-dist-wR, minPos, maxPos)
	}
	rn := q.Nodes[rightIdx]
	if rn.Op == OpOr {
		return v.matchPhraseEndingAt(q, leftIdx, dist, rn.Left, endPos, minPos, maxPos) ||
			v.matchPhraseEndingAt(q, leftIdx, dist, rn.Right, endPos, minPos, maxPos)
	}
	if !v.matchEndingAt(q, rightIdx, endPos, minPos, maxPos) {
		return false
	}
	return v.matchEndingAt(q, leftIdx, endPos-dist-wR, minPos, maxPos)
}

type phraseAnchor struct {
	leafIdx    int32
	deltaToEnd int32
	posCount   int
	impossible bool
}

// findRequiredAnchor locates the rarest required positive lexeme inside a
// phrase subtree together with its fixed positional offset to the phrase's
// endPos. If any required lexeme is missing from v, anchor.impossible is set.
func (v *TSVector) findRequiredAnchor(q *TSQuery, idx, deltaToEnd int32, best *phraseAnchor) {
	if best.impossible {
		return
	}
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		cnt := v.countLexemePositions(q, idx)
		if cnt == 0 {
			best.impossible = true
			return
		}
		if best.leafIdx == NoNode || cnt < best.posCount {
			best.leafIdx = idx
			best.deltaToEnd = deltaToEnd
			best.posCount = cnt
		}
	case OpAnd:
		v.findRequiredAnchor(q, n.Left, deltaToEnd, best)
		v.findRequiredAnchor(q, n.Right, deltaToEnd, best)
	case OpPhrase:
		v.findRequiredAnchor(q, n.Right, deltaToEnd, best)
		if best.impossible {
			return
		}
		if wR, fixed := q.phraseNodeWidth(n.Right); fixed {
			v.findRequiredAnchor(q, n.Left, deltaToEnd+int32(n.Dist)+wR, best)
		}
	}
}

func (v *TSVector) countLexemePositions(q *TSQuery, idx int32) int {
	n := q.Nodes[idx]
	lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
	if !n.Prefix {
		ei := v.FindLexeme(lex)
		if ei < 0 {
			return 0
		}
		return int(v.Entries[ei].PosLen)
	}
	ei := v.LowerBoundLexeme(lex)
	total := 0
	for ei < len(v.Entries) {
		if !bytes.HasPrefix(v.LexemeBytes(ei), lex) {
			break
		}
		total += int(v.Entries[ei].PosLen)
		ei++
	}
	return total
}

func (v *TSVector) evalPhraseAny(q *TSQuery, phraseIdx int32) bool {
	return v.evalPhraseInRange(q, phraseIdx, 0, 0)
}

// evalPhraseInRange checks whether phraseIdx matches anywhere in v, optionally
// restricting all matched lexeme positions to [minPos, maxPos] when minPos > 0.
func (v *TSVector) evalPhraseInRange(q *TSQuery, phraseIdx, minPos, maxPos int32) bool {
	if len(v.Positions) == 0 {
		return false
	}

	best := phraseAnchor{leafIdx: NoNode}
	v.findRequiredAnchor(q, phraseIdx, 0, &best)
	if best.impossible {
		return false
	}
	if best.leafIdx != NoNode {
		return v.testLeafAnchor(q, phraseIdx, best.leafIdx, best.deltaToEnd, minPos, maxPos)
	}

	// Fallback when no single required positive leaf exists (e.g., (a | b) <-> (c | d)
	// or !a <-> !b): try candidate end positions from any positive leaf, or scan
	// document positions if the entire phrase is negated.
	foundPositive := false
	if v.testAnyPositiveAnchor(q, phraseIdx, phraseIdx, 0, minPos, maxPos, &foundPositive) {
		return true
	}
	if foundPositive {
		return false
	}
	// Purely negated phrase (e.g. !a <-> !b).
	lo := int32(1)
	hi := int32(v.maxPos()) + int32(q.Nodes[phraseIdx].Dist) + 1
	if minPos > 0 {
		lo = minPos
		hi = maxPos
	}
	if hi > int32(MaxPosition) {
		hi = int32(MaxPosition)
	}
	for pos := lo; pos <= hi; pos++ {
		if v.matchEndingAt(q, phraseIdx, pos, minPos, maxPos) {
			return true
		}
	}
	return false
}

func (v *TSVector) testLeafAnchor(q *TSQuery, phraseIdx, leafIdx, deltaToEnd, minPos, maxPos int32) bool {
	n := q.Nodes[leafIdx]
	lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
	if !n.Prefix {
		ei := v.FindLexeme(lex)
		if ei < 0 {
			return false
		}
		for _, p := range v.LexemePositions(ei) {
			pos := int32(p.Pos())
			if minPos > 0 && (pos < minPos || pos > maxPos) {
				continue
			}
			if n.WeightMask != 0 && (uint8(1)<<p.Weight())&n.WeightMask == 0 {
				continue
			}
			if v.matchEndingAt(q, phraseIdx, pos+deltaToEnd, minPos, maxPos) {
				return true
			}
		}
		return false
	}
	ei := v.LowerBoundLexeme(lex)
	for ei < len(v.Entries) {
		if !bytes.HasPrefix(v.LexemeBytes(ei), lex) {
			break
		}
		for _, p := range v.LexemePositions(ei) {
			pos := int32(p.Pos())
			if minPos > 0 && (pos < minPos || pos > maxPos) {
				continue
			}
			if n.WeightMask != 0 && (uint8(1)<<p.Weight())&n.WeightMask == 0 {
				continue
			}
			if v.matchEndingAt(q, phraseIdx, pos+deltaToEnd, minPos, maxPos) {
				return true
			}
		}
		ei++
	}
	return false
}

func (v *TSVector) testAnyPositiveAnchor(q *TSQuery, phraseIdx, curIdx, deltaToEnd, minPos, maxPos int32, foundPositive *bool) bool {
	n := q.Nodes[curIdx]
	switch n.Op {
	case OpLexeme:
		*foundPositive = true
		return v.testLeafAnchor(q, phraseIdx, curIdx, deltaToEnd, minPos, maxPos)
	case OpNot:
		return false
	case OpOr, OpAnd:
		if v.testAnyPositiveAnchor(q, phraseIdx, n.Left, deltaToEnd, minPos, maxPos, foundPositive) {
			return true
		}
		return v.testAnyPositiveAnchor(q, phraseIdx, n.Right, deltaToEnd, minPos, maxPos, foundPositive)
	case OpPhrase:
		if v.testAnyPositiveAnchor(q, phraseIdx, n.Right, deltaToEnd, minPos, maxPos, foundPositive) {
			return true
		}
		if wR, fixed := q.phraseNodeWidth(n.Right); fixed {
			return v.testAnyPositiveAnchor(q, phraseIdx, n.Left, deltaToEnd+int32(n.Dist)+wR, minPos, maxPos, foundPositive)
		}
		return v.testVariableRightAnchor(q, phraseIdx, n.Left, int32(n.Dist), n.Right, deltaToEnd, minPos, maxPos, foundPositive)
	default:
		return false
	}
}

func (v *TSVector) testVariableRightAnchor(q *TSQuery, phraseIdx, leftIdx, dist, rightIdx, deltaToEnd, minPos, maxPos int32, foundPositive *bool) bool {
	if wR, fixed := q.phraseNodeWidth(rightIdx); fixed {
		return v.testAnyPositiveAnchor(q, phraseIdx, leftIdx, deltaToEnd+dist+wR, minPos, maxPos, foundPositive)
	}
	rn := q.Nodes[rightIdx]
	if rn.Op == OpOr {
		if v.testVariableRightAnchor(q, phraseIdx, leftIdx, dist, rn.Left, deltaToEnd, minPos, maxPos, foundPositive) {
			return true
		}
		return v.testVariableRightAnchor(q, phraseIdx, leftIdx, dist, rn.Right, deltaToEnd, minPos, maxPos, foundPositive)
	}
	wR, _ := q.phraseNodeWidth(rightIdx)
	return v.testAnyPositiveAnchor(q, phraseIdx, leftIdx, deltaToEnd+dist+wR, minPos, maxPos, foundPositive)
}
