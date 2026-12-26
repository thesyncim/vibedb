package query

import (
	"fmt"
	"math"
	"math/bits"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (j *statementRelationJoin) walkStage(
	stage *relationJoinStage,
	left, right *relationSpool,
	buildRight bool,
	args []any,
	cancel *CancelFlag,
	pairLimit int64,
	baseBytes int64,
	frame *statementFrame,
	payload *int64,
) (int, error) {
	intermediateLimit := int64(-1)
	intermediateUsed := int64(0)
	if frame != nil {
		intermediateLimit = frame.intermediate.limit
		intermediateUsed = frame.intermediate.used
	}
	j.pairLeft = j.pairLeft[:0]
	j.pairRight = j.pairRight[:0]
	pairs := 0
	hasUsing := len(stage.using) != 0 && payload != nil
	copied := j.copiedColumns(stage)
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	var page *MultiOuterPage
	if j.multiPages != nil && (stage.ref.Join == sqlast.JoinLeft || stage.ref.Join == sqlast.JoinRight || stage.ref.Join == sqlast.JoinFull) {
		page = &j.multiPages[stage.index]
		if page.rows == nil && (left.rows > len(page.matched)*64 || right.rows > 64) {
			return 0, fmt.Errorf("query: multiway join page overflow")
		}
	}
	fastEmit := page == nil && !hasUsing && pairLimit < 0 && intermediateLimit < 0 &&
		(frame == nil || frame.intermediate.node.res == nil)
	emit := func(lrow, rrow int) error {
		if fastEmit {
			j.pairLeft = append(j.pairLeft, int32(lrow))
			j.pairRight = append(j.pairRight, int32(rrow))
			pairs++
			return nil
		}
		if page != nil && !page.accept(lrow, rrow) {
			return nil
		}
		next, err := relationJoinNextPair(baseBytes, pairs, pairLimit)
		if err != nil {
			return err
		}
		nextPayload := int64(0)
		if payload != nil {
			nextPayload = *payload
		}
		if hasUsing {
			for i := range stage.using {
				value, err := j.usingValue(stage, left, right, i, lrow, rrow)
				if err != nil {
					return err
				}
				if relationJoinOwnsDecodedText(value) {
					nextPayload = saturatedBytes(nextPayload, int64(len(value.sval)))
				}
			}
		}
		if intermediateLimit >= 0 {
			charge := relationSpoolRetainedBytes(next, copied, nextPayload)
			required := saturatedBytes(intermediateUsed, charge)
			if charge == math.MaxInt64 || required > intermediateLimit {
				return &IntermediateBudgetError{
					Resource: "generalized join relation",
					Bytes:    required,
					Limit:    intermediateLimit,
				}
			}
		}
		if frame != nil && frame.intermediate.node.res != nil {
			pairCharge := relationJoinPairBytes(baseBytes, next)
			if err := frame.intermediate.node.charge(saturatedBytes(intermediateUsed, pairCharge)); err != nil {
				return err
			}
		}
		j.pairLeft = append(j.pairLeft, int32(lrow))
		j.pairRight = append(j.pairRight, int32(rrow))
		if payload != nil {
			*payload = nextPayload
		}
		pairs = next
		return nil
	}

	evalResidual := func(lrow, rrow int) (bool, error) {
		if !hasResidual {
			return true, nil
		}
		value, err := j.evalJoinExpr(stage, stage.ref.On.Expr, left, right, lrow, rrow, args)
		return value == triTrue, err
	}

	var probeStack [4]scalar
	var probeBuf []scalar
	if len(stage.keys) > 0 && !j.buildIntOnly {
		if len(stage.keys) <= len(probeStack) {
			probeBuf = probeStack[:len(stage.keys)]
		} else {
			j.probeKeys = resize(j.probeKeys, len(stage.keys))
			probeBuf = j.probeKeys
		}
	}

	probeRightSide := stage.ref.Join == sqlast.JoinRight || (stage.ref.Join == sqlast.JoinInner && !buildRight && len(stage.keys) != 0)
	if probeRightSide {
		if len(stage.keys) == 0 {
			for rrow := 0; rrow < right.rows; rrow++ {
				if err := cancellationCheckpoint(cancel, rrow); err != nil {
					return pairs, err
				}
				found := false
				for lrow := 0; lrow < left.rows; lrow++ {
					ok, err := evalResidual(lrow, rrow)
					if err != nil {
						return pairs, err
					}
					if !ok {
						continue
					}
					found = true
					if err := emit(lrow, rrow); err != nil {
						return pairs, err
					}
				}
				if !found && stage.ref.Join == sqlast.JoinRight {
					if err := emit(-1, rrow); err != nil {
						return pairs, err
					}
				}
			}
			return pairs, cancellationError(cancel)
		}

		mask := uint64(len(j.buckets) - 1)
		if j.buildIntOnly {
			probePath := stage.keys[0].right
			var probeCol []spoolCell
			var probeOwner *relationSpool
			useRoot := probePath.root && probePath.column >= 0 && probePath.column < len(right.columns)
			if useRoot {
				probeCol = right.columns[probePath.column].cells
				probeOwner = right.colOwner(probePath.column)
			}
			nextChain := j.next
			pb := j.pinnedBuild
			for rrow := 0; rrow < right.rows; rrow++ {
				if cancel != nil {
					if err := cancellationCheckpoint(cancel, rrow); err != nil {
						return pairs, err
					}
				}
				var probeKey int64
				keyOK := false
				isNull := false
				var val scalar
				if useRoot {
					c := probeCol[rrow]
					if c.flags&spoolFlagExternal == 0 {
						switch c.kind() {
						case kindNull:
							isNull = true
						case kindNumber:
							if c.isInt() {
								probeKey = c.ival
								keyOK = true
							} else {
								val = probeOwner.scalarOf(c)
							}
						default:
							val = probeOwner.scalarOf(c)
						}
					} else {
						val = probeOwner.scalarOf(c)
					}
				} else if probePath.singleKeyOK {
					var err error
					probeKey, isNull, keyOK, val, err = relationJoinPathInt64Fast(right, rrow, probePath, &j.rightText)
					if err != nil {
						return pairs, err
					}
				} else {
					j.rightText = j.rightText[:0]
					var err error
					val, err = relationJoinPathScalar(right, rrow, probePath, &j.rightText)
					if err != nil {
						return pairs, err
					}
					if val.kind == kindNull {
						isNull = true
					} else if val.kind == kindNumber && val.isInt {
						probeKey = val.ival
						keyOK = true
					}
				}
				found := false
				if !isNull {
					if !keyOK {
						if err := validateRelationJoinKeyDomains(
							stage.keyPositions[0], stage.keyReversed[0],
							j.keyKinds[0], val, true,
						); err != nil {
							return pairs, err
						}
						probeKey, keyOK = scalarExactInt64(val)
					}
					if keyOK && pb != nil {
						h := hashExactJoinInt64(pb.seed, probeKey)
						if !pb.bloomOn || joinBloomTestBlock(&pb.bloom.blocks[uint32(h>>32)&pb.bloom.mask], uint32(h)) {
							for idx := pb.buckets[uint32(h)&pb.mask]; idx != joinBuildEmpty; idx = pb.next[idx] {
								if pb.intKeys[idx] != probeKey {
									continue
								}
								lrow := int(pb.rows[idx])
								if hasResidual {
									ok, err := evalResidual(lrow, rrow)
									if err != nil {
										return pairs, err
									}
									if !ok {
										continue
									}
								}
								found = true
								if err := emit(lrow, rrow); err != nil {
									return pairs, err
								}
							}
						}
					} else if keyOK {
						h := swissHashInt64(probeKey, j.intSeed)
						h2 := byte(h & 0x7f)
						head := int32(relationJoinEmpty)
						for g := (h >> 7) & j.swissGroupMask; ; g = (g + 1) & j.swissGroupMask {
							base := g * swissGroupWidth
							grp := (*[16]byte)(j.swissCtrl[base:])
							for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
								cand := j.swissSlots[base+uint64(bits.TrailingZeros16(match))]
								if j.buildI64[cand] == probeKey {
									head = cand
									goto foundRightSwiss
								}
							}
							if swissMatchEmpty(grp) != 0 {
								break
							}
						}
					foundRightSwiss:
						for at := head; at != relationJoinEmpty; at = nextChain[at] {
							if hasResidual {
								ok, err := evalResidual(int(at), rrow)
								if err != nil {
									return pairs, err
								}
								if !ok {
									continue
								}
							}
							found = true
							if err := emit(int(at), rrow); err != nil {
								return pairs, err
							}
						}
					}
				}
				if !found && stage.ref.Join == sqlast.JoinRight {
					if err := emit(-1, rrow); err != nil {
						return pairs, err
					}
				}
			}
			return pairs, cancellationError(cancel)
		}

		for rrow := 0; rrow < right.rows; rrow++ {
			if err := cancellationCheckpoint(cancel, rrow); err != nil {
				return pairs, err
			}
			found := false
			hash, known, err := j.probeHashInto(stage, left, right, rrow, true, probeBuf)
			if err != nil {
				return pairs, err
			}
			if known {
				for at := j.buckets[hash&mask]; at != relationJoinEmpty; at = j.next[at] {
					if j.hashes[at] != hash {
						continue
					}
					matched, err := j.keysMatchCachedProbe(stage, left, int(at), true, probeBuf)
					if err != nil {
						return pairs, err
					}
					if !matched {
						continue
					}
					if hasResidual {
						ok, err := evalResidual(int(at), rrow)
						if err != nil {
							return pairs, err
						}
						if !ok {
							continue
						}
					}
					found = true
					if err := emit(int(at), rrow); err != nil {
						return pairs, err
					}
				}
			}
			if !found && stage.ref.Join == sqlast.JoinRight {
				if err := emit(-1, rrow); err != nil {
					return pairs, err
				}
			}
		}
		return pairs, cancellationError(cancel)
	}

	// Probe left against right build side (INNER, LEFT, FULL, CROSS).
	if len(stage.keys) == 0 {
		for lrow := 0; lrow < left.rows; lrow++ {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				return pairs, err
			}
			found := false
			for rrow := 0; rrow < right.rows; rrow++ {
				ok, err := evalResidual(lrow, rrow)
				if err != nil {
					return pairs, err
				}
				if !ok {
					continue
				}
				found = true
				if stage.ref.Join == sqlast.JoinFull {
					j.matched[rrow] = j.epoch
				}
				if err := emit(lrow, rrow); err != nil {
					return pairs, err
				}
			}
			if !found && (stage.ref.Join == sqlast.JoinLeft || stage.ref.Join == sqlast.JoinFull) {
				if err := emit(lrow, -1); err != nil {
					return pairs, err
				}
			}
		}
	} else if j.buildIntOnly {
		probePath := stage.keys[0].left
		var probeCol []spoolCell
		var probeOwner *relationSpool
		useRoot := probePath.root && probePath.column >= 0 && probePath.column < len(left.columns)
		if useRoot {
			probeCol = left.columns[probePath.column].cells
			probeOwner = left.colOwner(probePath.column)
		}
		nextChain := j.next
		pb := j.pinnedBuild
		isFull := stage.ref.Join == sqlast.JoinFull
		emitUnmatchedLeft := stage.ref.Join == sqlast.JoinLeft || isFull
		for lrow := 0; lrow < left.rows; lrow++ {
			if cancel != nil {
				if err := cancellationCheckpoint(cancel, lrow); err != nil {
					return pairs, err
				}
			}
			var probeKey int64
			keyOK := false
			isNull := false
			var val scalar
			if useRoot {
				c := probeCol[lrow]
				if c.flags&spoolFlagExternal == 0 {
					switch c.kind() {
					case kindNull:
						isNull = true
					case kindNumber:
						if c.isInt() {
							probeKey = c.ival
							keyOK = true
						} else {
							val = probeOwner.scalarOf(c)
						}
					default:
						val = probeOwner.scalarOf(c)
					}
				} else {
					val = probeOwner.scalarOf(c)
				}
			} else if probePath.singleKeyOK {
				var err error
				probeKey, isNull, keyOK, val, err = relationJoinPathInt64Fast(left, lrow, probePath, &j.leftText)
				if err != nil {
					return pairs, err
				}
			} else {
				j.leftText = j.leftText[:0]
				var err error
				val, err = relationJoinPathScalar(left, lrow, probePath, &j.leftText)
				if err != nil {
					return pairs, err
				}
				if val.kind == kindNull {
					isNull = true
				} else if val.kind == kindNumber && val.isInt {
					probeKey = val.ival
					keyOK = true
				}
			}
			found := false
			if !isNull {
				if !keyOK {
					if err := validateRelationJoinKeyDomains(
						stage.keyPositions[0], stage.keyReversed[0],
						j.keyKinds[0], val, false,
					); err != nil {
						return pairs, err
					}
					probeKey, keyOK = scalarExactInt64(val)
				}
				if keyOK && pb != nil {
					h := hashExactJoinInt64(pb.seed, probeKey)
					if !pb.bloomOn || joinBloomTestBlock(&pb.bloom.blocks[uint32(h>>32)&pb.bloom.mask], uint32(h)) {
						for idx := pb.buckets[uint32(h)&pb.mask]; idx != joinBuildEmpty; idx = pb.next[idx] {
							if pb.intKeys[idx] != probeKey {
								continue
							}
							rrow := int(pb.rows[idx])
							if hasResidual {
								ok, err := evalResidual(lrow, rrow)
								if err != nil {
									return pairs, err
								}
								if !ok {
									continue
								}
							}
							found = true
							if isFull {
								j.matched[rrow] = j.epoch
							}
							if err := emit(lrow, rrow); err != nil {
								return pairs, err
							}
						}
					}
				} else if keyOK {
					h := swissHashInt64(probeKey, j.intSeed)
					h2 := byte(h & 0x7f)
					head := int32(relationJoinEmpty)
					for g := (h >> 7) & j.swissGroupMask; ; g = (g + 1) & j.swissGroupMask {
						base := g * swissGroupWidth
						grp := (*[16]byte)(j.swissCtrl[base:])
						for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
							cand := j.swissSlots[base+uint64(bits.TrailingZeros16(match))]
							if j.buildI64[cand] == probeKey {
								head = cand
								goto foundLeftSwiss
							}
						}
						if swissMatchEmpty(grp) != 0 {
							break
						}
					}
				foundLeftSwiss:
					for at := head; at != relationJoinEmpty; at = nextChain[at] {
						if hasResidual {
							ok, err := evalResidual(lrow, int(at))
							if err != nil {
								return pairs, err
							}
							if !ok {
								continue
							}
						}
						found = true
						if isFull {
							j.matched[at] = j.epoch
						}
						if err := emit(lrow, int(at)); err != nil {
							return pairs, err
						}
					}
				}
			}
			if !found && emitUnmatchedLeft {
				if err := emit(lrow, -1); err != nil {
					return pairs, err
				}
			}
		}
	} else {
		mask := uint64(len(j.buckets) - 1)
		isFull := stage.ref.Join == sqlast.JoinFull
		emitUnmatchedLeft := stage.ref.Join == sqlast.JoinLeft || isFull
		for lrow := 0; lrow < left.rows; lrow++ {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				return pairs, err
			}
			found := false
			hash, known, err := j.probeHashInto(stage, left, right, lrow, false, probeBuf)
			if err != nil {
				return pairs, err
			}
			if known {
				for at := j.buckets[hash&mask]; at != relationJoinEmpty; at = j.next[at] {
					if j.hashes[at] != hash {
						continue
					}
					matched, err := j.keysMatchCachedProbe(stage, right, int(at), false, probeBuf)
					if err != nil {
						return pairs, err
					}
					if !matched {
						continue
					}
					if hasResidual {
						ok, err := evalResidual(lrow, int(at))
						if err != nil {
							return pairs, err
						}
						if !ok {
							continue
						}
					}
					found = true
					if isFull {
						j.matched[at] = j.epoch
					}
					if err := emit(lrow, int(at)); err != nil {
						return pairs, err
					}
				}
			}
			if !found && emitUnmatchedLeft {
				if err := emit(lrow, -1); err != nil {
					return pairs, err
				}
			}
		}
	}

	if stage.ref.Join == sqlast.JoinFull {
		for rrow := 0; rrow < right.rows; rrow++ {
			if err := cancellationCheckpoint(cancel, rrow); err != nil {
				return pairs, err
			}
			if j.matched[rrow] == j.epoch {
				continue
			}
			if err := emit(-1, rrow); err != nil {
				return pairs, err
			}
		}
	}
	return pairs, cancellationError(cancel)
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

func (j *statementRelationJoin) writePair(
	stage *relationJoinStage,
	left, right, out *relationSpool,
	row, lrow, rrow int,
) error {
	if j.keepPairs {
		return j.writeUsing(stage, left, right, out, row, lrow, rrow)
	}
	if len(stage.leftOutOffsets) != 0 {
		for column, dst := range stage.leftOutOffsets {
			out.columns[dst].owner = left.colOwner(column)
			if lrow < 0 {
				out.columns[dst].cells[row] = spoolNullBytesCell()
			} else {
				out.columns[dst].cells[row] = left.columns[column].cells[lrow]
			}
		}
		for column, dst := range stage.rightOutOffsets {
			out.columns[dst].owner = right.colOwner(column)
			if rrow < 0 {
				out.columns[dst].cells[row] = spoolNullBytesCell()
			} else {
				out.columns[dst].cells[row] = right.columns[column].cells[rrow]
			}
		}
		return nil
	}
	for column := 0; column < stage.leftColumns; column++ {
		out.columns[column].owner = left.colOwner(column)
		if lrow < 0 {
			out.columns[column].cells[row] = spoolNullBytesCell()
		} else {
			out.columns[column].cells[row] = left.columns[column].cells[lrow]
		}
	}
	for column := 0; column < len(right.columns); column++ {
		out.columns[stage.rightOffset+column].owner = right.colOwner(column)
		if rrow < 0 {
			out.columns[stage.rightOffset+column].cells[row] = spoolNullBytesCell()
		} else {
			out.columns[stage.rightOffset+column].cells[row] = right.columns[column].cells[rrow]
		}
	}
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
		lv, err = relationJoinPathScalar(
			left, lrow, stage.using[using].left, &j.leftText,
		)
		if err != nil {
			return scalar{}, err
		}
	}
	if rrow >= 0 {
		j.rightText = j.rightText[:0]
		rv, err = relationJoinPathScalar(
			right, rrow, stage.using[using].right, &j.rightText,
		)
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
