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
	return evalBool(v, q, q.Root)
}

func evalBool(v *TSVector, q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		return matchLexemeExists(v, q, idx)
	case OpNot:
		return !evalBool(v, q, n.Left)
	case OpAnd:
		return evalBool(v, q, n.Left) && evalBool(v, q, n.Right)
	case OpOr:
		return evalBool(v, q, n.Left) || evalBool(v, q, n.Right)
	case OpPhrase:
		return evalPhraseAny(v, q, idx)
	default:
		return false
	}
}

func matchLexemeExists(v *TSVector, q *TSQuery, idx int32) bool {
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
		return entryMatchesWeight(v, ei, n.WeightMask)
	}
	ei := v.LowerBoundLexeme(lex)
	for ei < len(v.Entries) {
		if !bytes.HasPrefix(v.LexemeBytes(ei), lex) {
			break
		}
		if n.WeightMask == 0 || entryMatchesWeight(v, ei, n.WeightMask) {
			return true
		}
		ei++
	}
	return false
}

func entryMatchesWeight(v *TSVector, ei int, mask uint8) bool {
	for _, p := range v.LexemePositions(ei) {
		if (uint8(1)<<p.Weight())&mask != 0 {
			return true
		}
	}
	return false
}

// matchLexemeAtPos reports whether lexeme node idx occurs at 1-based position
// pos in v (satisfying its WeightMask, if any).
func matchLexemeAtPos(v *TSVector, q *TSQuery, idx int32, pos uint16) bool {
	n := q.Nodes[idx]
	lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
	if !n.Prefix {
		ei := v.FindLexeme(lex)
		if ei < 0 {
			return false
		}
		return entryHasPos(v, ei, pos, n.WeightMask)
	}
	ei := v.LowerBoundLexeme(lex)
	for ei < len(v.Entries) {
		if !bytes.HasPrefix(v.LexemeBytes(ei), lex) {
			break
		}
		if entryHasPos(v, ei, pos, n.WeightMask) {
			return true
		}
		ei++
	}
	return false
}

func entryHasPos(v *TSVector, ei int, pos uint16, mask uint8) bool {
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
func phraseNodeWidth(q *TSQuery, idx int32) (width int32, fixed bool) {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		return 0, true
	case OpNot:
		return phraseNodeWidth(q, n.Left)
	case OpPhrase:
		wL, fL := phraseNodeWidth(q, n.Left)
		wR, fR := phraseNodeWidth(q, n.Right)
		return wL + int32(n.Dist) + wR, fL && fR
	case OpAnd:
		wL, fL := phraseNodeWidth(q, n.Left)
		wR, fR := phraseNodeWidth(q, n.Right)
		if wL == wR && fL && fR {
			return wL, true
		}
		if wL < wR {
			return wR, false
		}
		return wL, false
	case OpOr:
		wL, fL := phraseNodeWidth(q, n.Left)
		wR, fR := phraseNodeWidth(q, n.Right)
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
func matchEndingAt(v *TSVector, q *TSQuery, idx int32, endPos, minPos, maxPos int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if endPos < 1 || endPos > int32(MaxPosition) {
			return false
		}
		if minPos > 0 && (endPos < minPos || endPos > maxPos) {
			return false
		}
		return matchLexemeAtPos(v, q, idx, uint16(endPos))
	case OpNot:
		// Negated checks test global absence at endPos in v (never restricted
		// by a cover window, so a nearby excluded term cannot be hidden).
		return !matchEndingAt(v, q, n.Left, endPos, 0, 0)
	case OpAnd:
		return matchEndingAt(v, q, n.Left, endPos, minPos, maxPos) &&
			matchEndingAt(v, q, n.Right, endPos, minPos, maxPos)
	case OpOr:
		return matchEndingAt(v, q, n.Left, endPos, minPos, maxPos) ||
			matchEndingAt(v, q, n.Right, endPos, minPos, maxPos)
	case OpPhrase:
		return matchPhraseEndingAt(v, q, n.Left, int32(n.Dist), n.Right, endPos, minPos, maxPos)
	default:
		return false
	}
}

func matchPhraseEndingAt(v *TSVector, q *TSQuery, leftIdx, dist, rightIdx, endPos, minPos, maxPos int32) bool {
	wR, fixed := phraseNodeWidth(q, rightIdx)
	if fixed {
		if !matchEndingAt(v, q, rightIdx, endPos, minPos, maxPos) {
			return false
		}
		return matchEndingAt(v, q, leftIdx, endPos-dist-wR, minPos, maxPos)
	}
	rn := q.Nodes[rightIdx]
	if rn.Op == OpOr {
		return matchPhraseEndingAt(v, q, leftIdx, dist, rn.Left, endPos, minPos, maxPos) ||
			matchPhraseEndingAt(v, q, leftIdx, dist, rn.Right, endPos, minPos, maxPos)
	}
	if !matchEndingAt(v, q, rightIdx, endPos, minPos, maxPos) {
		return false
	}
	return matchEndingAt(v, q, leftIdx, endPos-dist-wR, minPos, maxPos)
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
func findRequiredAnchor(v *TSVector, q *TSQuery, idx, deltaToEnd int32, best *phraseAnchor) {
	if best.impossible {
		return
	}
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		cnt := countLexemePositions(v, q, idx)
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
		findRequiredAnchor(v, q, n.Left, deltaToEnd, best)
		findRequiredAnchor(v, q, n.Right, deltaToEnd, best)
	case OpPhrase:
		findRequiredAnchor(v, q, n.Right, deltaToEnd, best)
		if best.impossible {
			return
		}
		if wR, fixed := phraseNodeWidth(q, n.Right); fixed {
			findRequiredAnchor(v, q, n.Left, deltaToEnd+int32(n.Dist)+wR, best)
		}
	}
}

func countLexemePositions(v *TSVector, q *TSQuery, idx int32) int {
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

func evalPhraseAny(v *TSVector, q *TSQuery, phraseIdx int32) bool {
	return evalPhraseInRange(v, q, phraseIdx, 0, 0)
}

// evalPhraseInRange checks whether phraseIdx matches anywhere in v, optionally
// restricting all matched lexeme positions to [minPos, maxPos] when minPos > 0.
func evalPhraseInRange(v *TSVector, q *TSQuery, phraseIdx, minPos, maxPos int32) bool {
	if len(v.Positions) == 0 {
		return false
	}

	best := phraseAnchor{leafIdx: NoNode}
	findRequiredAnchor(v, q, phraseIdx, 0, &best)
	if best.impossible {
		return false
	}
	if best.leafIdx != NoNode {
		return testLeafAnchor(v, q, phraseIdx, best.leafIdx, best.deltaToEnd, minPos, maxPos)
	}

	// Fallback when no single required positive leaf exists (e.g., (a | b) <-> (c | d)
	// or !a <-> !b): try candidate end positions from any positive leaf, or scan
	// document positions if the entire phrase is negated.
	foundPositive := false
	if testAnyPositiveAnchor(v, q, phraseIdx, phraseIdx, 0, minPos, maxPos, &foundPositive) {
		return true
	}
	if foundPositive {
		return false
	}
	// Purely negated phrase (e.g. !a <-> !b).
	lo := int32(1)
	hi := int32(maxPosOf(v)) + int32(q.Nodes[phraseIdx].Dist) + 1
	if minPos > 0 {
		lo = minPos
		hi = maxPos
	}
	if hi > int32(MaxPosition) {
		hi = int32(MaxPosition)
	}
	for pos := lo; pos <= hi; pos++ {
		if matchEndingAt(v, q, phraseIdx, pos, minPos, maxPos) {
			return true
		}
	}
	return false
}

func testLeafAnchor(v *TSVector, q *TSQuery, phraseIdx, leafIdx, deltaToEnd, minPos, maxPos int32) bool {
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
			if matchEndingAt(v, q, phraseIdx, pos+deltaToEnd, minPos, maxPos) {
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
			if matchEndingAt(v, q, phraseIdx, pos+deltaToEnd, minPos, maxPos) {
				return true
			}
		}
		ei++
	}
	return false
}

func testAnyPositiveAnchor(v *TSVector, q *TSQuery, phraseIdx, curIdx, deltaToEnd, minPos, maxPos int32, foundPositive *bool) bool {
	n := q.Nodes[curIdx]
	switch n.Op {
	case OpLexeme:
		*foundPositive = true
		return testLeafAnchor(v, q, phraseIdx, curIdx, deltaToEnd, minPos, maxPos)
	case OpNot:
		return false
	case OpOr, OpAnd:
		if testAnyPositiveAnchor(v, q, phraseIdx, n.Left, deltaToEnd, minPos, maxPos, foundPositive) {
			return true
		}
		return testAnyPositiveAnchor(v, q, phraseIdx, n.Right, deltaToEnd, minPos, maxPos, foundPositive)
	case OpPhrase:
		if testAnyPositiveAnchor(v, q, phraseIdx, n.Right, deltaToEnd, minPos, maxPos, foundPositive) {
			return true
		}
		if wR, fixed := phraseNodeWidth(q, n.Right); fixed {
			return testAnyPositiveAnchor(v, q, phraseIdx, n.Left, deltaToEnd+int32(n.Dist)+wR, minPos, maxPos, foundPositive)
		}
		return testAnyPositiveAnchorVarR(v, q, phraseIdx, n.Left, int32(n.Dist), n.Right, deltaToEnd, minPos, maxPos, foundPositive)
	default:
		return false
	}
}

func testAnyPositiveAnchorVarR(v *TSVector, q *TSQuery, phraseIdx, leftIdx, dist, rightIdx, deltaToEnd, minPos, maxPos int32, foundPositive *bool) bool {
	if wR, fixed := phraseNodeWidth(q, rightIdx); fixed {
		return testAnyPositiveAnchor(v, q, phraseIdx, leftIdx, deltaToEnd+dist+wR, minPos, maxPos, foundPositive)
	}
	rn := q.Nodes[rightIdx]
	if rn.Op == OpOr {
		if testAnyPositiveAnchorVarR(v, q, phraseIdx, leftIdx, dist, rn.Left, deltaToEnd, minPos, maxPos, foundPositive) {
			return true
		}
		return testAnyPositiveAnchorVarR(v, q, phraseIdx, leftIdx, dist, rn.Right, deltaToEnd, minPos, maxPos, foundPositive)
	}
	wR, _ := phraseNodeWidth(q, rightIdx)
	return testAnyPositiveAnchor(v, q, phraseIdx, leftIdx, deltaToEnd+dist+wR, minPos, maxPos, foundPositive)
}
