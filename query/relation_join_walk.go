package query

import (
	"fmt"
	"math"
	"math/bits"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

type stageWalkState struct {
	stage                                 *relationJoinStage
	left, right, probeSpool, buildSpool   *relationSpool
	page                                  *MultiOuterPage
	args                                  []any
	cancel                                *CancelFlag
	payload                               *int64
	frame                                 *statementFrame
	pairLimit, baseBytes                  int64
	copied, pairs                         int
	hasUsing, hasResidual, fastEmit       bool
	probeRightSide, isFull, emitUnmatched bool
}

func (j *statementRelationJoin) walkStage(
	stage *relationJoinStage, left, right *relationSpool, buildRight bool,
	args []any, cancel *CancelFlag, pairLimit, baseBytes int64,
	frame *statementFrame, payload *int64,
) (int, error) {
	ws := stageWalkState{
		stage: stage, left: left, right: right, args: args, cancel: cancel, payload: payload, frame: frame,
		pairLimit: pairLimit, baseBytes: baseBytes, copied: j.copiedColumns(stage),
		hasUsing:       len(stage.using) != 0 && payload != nil,
		hasResidual:    stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual,
		probeRightSide: stage.ref.Join == sqlast.JoinRight || (stage.ref.Join == sqlast.JoinInner && !buildRight && len(stage.keys) != 0),
	}
	j.pairLeft, j.pairRight = j.pairLeft[:0], j.pairRight[:0]
	if j.multiPages != nil && (stage.ref.Join == sqlast.JoinLeft || stage.ref.Join == sqlast.JoinRight || stage.ref.Join == sqlast.JoinFull) {
		ws.page = &j.multiPages[stage.index]
		if ws.page.rows == nil && (left.rows > len(ws.page.matched)*64 || right.rows > 64) {
			return 0, fmt.Errorf("query: multiway join page overflow")
		}
	}
	ws.fastEmit = ws.page == nil && !ws.hasUsing && pairLimit < 0 &&
		(frame == nil || (frame.intermediate.limit < 0 && frame.intermediate.node.res == nil))
	ws.isFull = !ws.probeRightSide && stage.ref.Join == sqlast.JoinFull
	ws.emitUnmatched = stage.ref.Join == sqlast.JoinRight || stage.ref.Join == sqlast.JoinLeft || ws.isFull
	ws.probeSpool, ws.buildSpool = left, right
	if ws.probeRightSide {
		ws.probeSpool, ws.buildSpool = right, left
	}
	var err error
	if len(stage.keys) == 0 {
		err = j.walkNestedLoop(&ws)
	} else if j.buildIntOnly {
		err = j.walkInt64Probe(&ws)
	} else {
		var probeStack [4]scalar
		probeBuf := probeStack[:0]
		if len(stage.keys) <= len(probeStack) {
			probeBuf = probeStack[:len(stage.keys)]
		} else {
			j.probeKeys = resize(j.probeKeys, len(stage.keys))
			probeBuf = j.probeKeys
		}
		err = j.walkHashProbe(&ws, probeBuf)
	}
	if err != nil {
		return ws.pairs, err
	}
	if ws.isFull {
		if err := j.walkEmitUnmatchedRight(&ws); err != nil {
			return ws.pairs, err
		}
	}
	return ws.pairs, cancel.err()
}

func (j *statementRelationJoin) walkEmit(ws *stageWalkState, lrow, rrow int) error {
	if ws.fastEmit {
		j.pairLeft = append(j.pairLeft, int32(lrow))
		j.pairRight = append(j.pairRight, int32(rrow))
		ws.pairs++
		return nil
	}
	return j.walkEmitChecked(ws, lrow, rrow)
}

func (j *statementRelationJoin) walkEmitChecked(ws *stageWalkState, lrow, rrow int) error {
	if ws.page != nil && !ws.page.accept(lrow, rrow) {
		return nil
	}
	next, err := relationJoinNextPair(ws.baseBytes, ws.pairs, ws.pairLimit)
	if err != nil {
		return err
	}
	nextPayload := int64(0)
	if ws.payload != nil {
		nextPayload = *ws.payload
	}
	if ws.hasUsing {
		for i := range ws.stage.using {
			value, err := j.usingValue(ws.stage, ws.left, ws.right, i, lrow, rrow)
			if err != nil {
				return err
			}
			if relationJoinOwnsDecodedText(value) {
				nextPayload = saturatedBytes(nextPayload, int64(len(value.sval)))
			}
		}
	}
	if ws.frame != nil {
		if limit := ws.frame.intermediate.limit; limit >= 0 {
			charge := relationSpoolRetainedBytes(next, ws.copied, nextPayload)
			required := saturatedBytes(ws.frame.intermediate.used, charge)
			if charge == math.MaxInt64 || required > limit {
				return &IntermediateBudgetError{Resource: "generalized join relation", Bytes: required, Limit: limit}
			}
		}
		if ws.frame.intermediate.node.res != nil {
			pairCharge := relationJoinPairBytes(ws.baseBytes, next)
			if err := ws.frame.intermediate.node.charge(saturatedBytes(ws.frame.intermediate.used, pairCharge)); err != nil {
				return err
			}
		}
	}
	j.pairLeft = append(j.pairLeft, int32(lrow))
	j.pairRight = append(j.pairRight, int32(rrow))
	if ws.payload != nil {
		*ws.payload = nextPayload
	}
	ws.pairs = next
	return nil
}

func (j *statementRelationJoin) walkEmitMatch(ws *stageWalkState, probeRow, buildRow int, found *bool) error {
	lrow, rrow := probeRow, buildRow
	if ws.probeRightSide {
		lrow, rrow = buildRow, probeRow
	}
	if ws.hasResidual {
		value, err := j.evalJoinExpr(ws.stage, ws.stage.ref.On.Expr, ws.left, ws.right, lrow, rrow, ws.args)
		if err != nil || value != triTrue {
			return err
		}
	}
	*found = true
	if ws.isFull {
		j.matched[buildRow] = j.epoch
	}
	return j.walkEmit(ws, lrow, rrow)
}

func (j *statementRelationJoin) walkEmitIfUnmatched(ws *stageWalkState, found bool, prow int) error {
	if found || !ws.emitUnmatched {
		return nil
	}
	if ws.probeRightSide {
		return j.walkEmit(ws, -1, prow)
	}
	return j.walkEmit(ws, prow, -1)
}

func (j *statementRelationJoin) walkNestedLoop(ws *stageWalkState) error {
	for prow := 0; prow < ws.probeSpool.rows; prow++ {
		if err := ws.cancel.checkpoint(prow); err != nil {
			return err
		}
		found := false
		for brow := 0; brow < ws.buildSpool.rows; brow++ {
			if err := j.walkEmitMatch(ws, prow, brow, &found); err != nil {
				return err
			}
		}
		if err := j.walkEmitIfUnmatched(ws, found, prow); err != nil {
			return err
		}
	}
	return nil
}

func (j *statementRelationJoin) walkInt64Probe(ws *stageWalkState) error {
	probePath := ws.stage.keys[0].left
	textScratch := &j.leftText
	if ws.probeRightSide {
		probePath = ws.stage.keys[0].right
		textScratch = &j.rightText
	}
	useRoot, probeCol, probeOwner := resolveSpoolRootCol(ws.probeSpool, probePath)
	nextChain := j.next
	pb := j.pinnedBuild
	for prow := 0; prow < ws.probeSpool.rows; prow++ {
		if ws.cancel != nil {
			if err := ws.cancel.checkpoint(prow); err != nil {
				return err
			}
		}
		probeKey, isNull, keyOK, val, err := readRelationJoinInt64(
			ws.probeSpool, probePath, prow, useRoot, probeCol, probeOwner, textScratch,
		)
		if err != nil {
			return err
		}
		found := false
		if !isNull {
			if !keyOK {
				if err := validateRelationJoinKeyDomains(
					ws.stage.keySemAt(0),
					ws.stage.keyPositions[0], ws.stage.keyReversed[0],
					j.keyKinds[0], val, ws.probeRightSide,
				); err != nil {
					return err
				}
				probeKey, keyOK = scalarExactInt64(val)
			}
			if keyOK && pb != nil {
				j.pinnedMatches = pb.AppendMatchesInt64(j.pinnedMatches[:0], probeKey)
				for _, row := range j.pinnedMatches {
					if err := j.walkEmitMatch(ws, prow, int(row), &found); err != nil {
						return err
					}
				}
			} else if keyOK {
				head := swissFindInt64Head(j.swissCtrl, j.swissSlots, j.buildI64, j.swissGroupMask, j.intSeed, probeKey)
				for at := head; at != relationJoinEmpty; at = nextChain[at] {
					if err := j.walkEmitMatch(ws, prow, int(at), &found); err != nil {
						return err
					}
				}
			}
		}
		if err := j.walkEmitIfUnmatched(ws, found, prow); err != nil {
			return err
		}
	}
	return nil
}

func (j *statementRelationJoin) walkHashProbe(ws *stageWalkState, probeBuf []scalar) error {
	mask := uint64(len(j.buckets) - 1)
	for prow := 0; prow < ws.probeSpool.rows; prow++ {
		if err := ws.cancel.checkpoint(prow); err != nil {
			return err
		}
		found := false
		hash, known, err := j.probeHashInto(ws.stage, ws.left, ws.right, prow, ws.probeRightSide, probeBuf)
		if err != nil {
			return err
		}
		if known {
			for at := j.buckets[hash&mask]; at != relationJoinEmpty; at = j.next[at] {
				if j.hashes[at] != hash {
					continue
				}
				matched, err := j.keysMatchCachedProbe(ws.stage, ws.buildSpool, int(at), ws.probeRightSide, probeBuf)
				if err != nil {
					return err
				}
				if !matched {
					continue
				}
				if err := j.walkEmitMatch(ws, prow, int(at), &found); err != nil {
					return err
				}
			}
		}
		if err := j.walkEmitIfUnmatched(ws, found, prow); err != nil {
			return err
		}
	}
	return nil
}

func (j *statementRelationJoin) walkEmitUnmatchedRight(ws *stageWalkState) error {
	for rrow := 0; rrow < ws.right.rows; rrow++ {
		if err := ws.cancel.checkpoint(rrow); err != nil {
			return err
		}
		if j.matched[rrow] == j.epoch {
			continue
		}
		if err := j.walkEmit(ws, -1, rrow); err != nil {
			return err
		}
	}
	return nil
}

func relationJoinPairBytes(base int64, pairs int) int64 {
	perPair := intBytesSize * 2
	return saturatedBytes(base, saturatedProduct(int64(pairs), perPair))
}

func relationJoinNextPair(base int64, pairs int, limit int64) (int, error) {
	if pairs == math.MaxInt {
		return pairs, &JoinPairBudgetError{
			Pairs: math.MaxInt, Bytes: math.MaxInt64, Limit: limit,
		}
	}
	next := pairs + 1
	bytes := relationJoinPairBytes(base, next)
	if limit >= 0 && bytes > limit {
		return pairs, &JoinPairBudgetError{
			Pairs: next, Bytes: bytes, Limit: limit,
		}
	}
	return next, nil
}

func swissFindInt64Head(ctrl []byte, slots []int32, buildI64 []int64, groupMask, intSeed uint64, key int64) int32 {
	h := swissHashInt64(key, intSeed)
	h2 := byte(h & 0x7f)
	for g := (h >> 7) & groupMask; ; g = (g + 1) & groupMask {
		base := g * swissGroupWidth
		grp := (*[16]byte)(ctrl[base:])
		for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
			cand := slots[base+uint64(bits.TrailingZeros16(match))]
			if buildI64[cand] == key {
				return cand
			}
		}
		if swissMatchEmpty(grp) != 0 {
			return relationJoinEmpty
		}
	}
}

func copyRelationSpoolSide(out, src *relationSpool, dstRow, srcRow, count, outOffset int, remap []int) {
	for col := 0; col < count; col++ {
		dst := outOffset + col
		if remap != nil {
			dst = remap[col]
		}
		out.columns[dst].owner = src.colOwner(col)
		if srcRow < 0 {
			out.columns[dst].cells[dstRow] = spoolNullBytesCell()
		} else {
			out.columns[dst].cells[dstRow] = src.columns[col].cells[srcRow]
		}
	}
}

func (j *statementRelationJoin) writePair(
	stage *relationJoinStage,
	left, right, out *relationSpool,
	row, lrow, rrow int,
) error {
	if j.keepPairs {
		return j.writeUsing(stage, left, right, out, row, lrow, rrow)
	}
	if len(stage.leftOutOffsets) != 0 {
		copyRelationSpoolSide(out, left, row, lrow, len(stage.leftOutOffsets), 0, stage.leftOutOffsets)
		copyRelationSpoolSide(out, right, row, rrow, len(stage.rightOutOffsets), 0, stage.rightOutOffsets)
		return nil
	}
	copyRelationSpoolSide(out, left, row, lrow, stage.leftColumns, 0, nil)
	copyRelationSpoolSide(out, right, row, rrow, len(right.columns), stage.rightOffset, nil)
	return j.writeUsing(stage, left, right, out, row, lrow, rrow)
}

// writeUsing writes the merged USING columns of one pair.
func (j *statementRelationJoin) writeUsing(
	stage *relationJoinStage,
	left, right, out *relationSpool,
	row, lrow, rrow int,
) error {
	for i := range stage.using {
		value, err := j.usingValue(stage, left, right, i, lrow, rrow)
		if err != nil {
			return err
		}
		if relationJoinOwnsDecodedText(value) {
			owned, err := out.appendOwnedBytes(byteview.Bytes(value.sval), nil)
			if err != nil {
				return err
			}
			value.sval = byteview.String(owned)
		}
		out.columns[stage.using[i].ordinal].cells[row] = out.cellFromOwnedScalar(value)
	}
	return nil
}

func (j *statementRelationJoin) usingValue(
	stage *relationJoinStage,
	left, right *relationSpool,
	using, lrow, rrow int,
) (scalar, error) {
	var lv, rv scalar
	var err error
	if lrow >= 0 {
		j.leftText = j.leftText[:0]
		lv, err = left.joinPathScalar(lrow, stage.using[using].left, &j.leftText)
		if err != nil {
			return scalar{}, err
		}
	}
	if rrow >= 0 {
		j.rightText = j.rightText[:0]
		rv, err = right.joinPathScalar(rrow, stage.using[using].right, &j.rightText)
		if err != nil {
			return scalar{}, err
		}
	}
	if lv.kind != kindNull {
		return lv, nil
	}
	if rv.kind != kindNull {
		return rv, nil
	}
	// A USING output is a declared SQL column. COALESCE(NULL, NULL) is
	// explicit NULL even when either document omitted its key.
	return scalar{kind: kindNull, raw: nullBytes}, nil
}

func relationJoinOwnsDecodedText(value scalar) bool {
	if value.kind != kindString {
		return false
	}
	for _, b := range value.raw {
		if b == '\\' {
			return true
		}
	}
	return false
}
