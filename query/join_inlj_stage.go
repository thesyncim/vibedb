package query

import (
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (j *statementRelationJoin) tryRunStageINLJ(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	stageIdx int,
	stage *relationJoinStage,
	op *relationJoinOperand,
	opIdx int,
	left *relationSpool,
	out *relationSpool,
	args []any,
	frame *statementFrame,
) (used bool, charge int64, pairs int, probes uint64, err error) {
	if stage.ref.Join != sqlast.JoinInner && stage.ref.Join != sqlast.JoinLeft {
		return false, 0, 0, 0, nil
	}
	if len(stage.keys) == 0 {
		return false, 0, 0, 0, nil
	}
	prober, ok := idxSource.JoinProber(op.ref.Name)
	if !ok || prober == nil {
		return false, 0, 0, 0, nil
	}

	st := j.ensureINLJ()
	st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
	if len(st.indexesBuf) == 0 {
		return false, 0, 0, 0, nil
	}

	var innerEqs []inljLocalEq
	if stage.ref.Join == sqlast.JoinInner && opIdx < len(st.operandFilters) && !st.operandFilters[opIdx].nullable {
		innerEqs = st.operandFilters[opIdx].eqs
	} else if stage.ref.Join == sqlast.JoinLeft && stageIdx < len(st.stagePlans) {
		innerEqs = st.stagePlans[stageIdx].leftOnEqs
	}

	match, matched := matchStageJoinIndex(stage, st.indexesBuf, innerEqs)
	if !matched {
		return false, 0, 0, 0, nil
	}

	if stageIdx < len(st.stageFiltered) {
		st.stageFiltered[stageIdx] = true
	}
	earlyStopLimit := j.stageEarlyStopLimit(owner, stageIdx, args)
	interLimit := int64(-1)
	if frame != nil {
		interLimit = frame.intermediate.limit
	}
	if !shouldExecuteINLJ(left.rows, prober.RowCount(), prober.EstimatedBytes(), match, earlyStopLimit, interLimit) {
		// When a projected sorted-leaf batch PK prober is active with narrow
		// projection, PK probing beats scanning + hashing an equal-or-larger inner table.
		allowBatchPK := false
		if match.index.Primary && match.fullMatch && stageIdx < len(st.stagePlans) {
			pks := st.stagePlans[stageIdx].projKeys
			if len(pks) > 0 && len(pks) <= 4 && uint64(left.rows) <= prober.RowCount() {
				if _, ok := prober.(BatchJoinKeyProber); ok {
					allowBatchPK = true
				}
			}
		}
		if !allowBatchPK {
			if stageIdx < len(st.stageFiltered) {
				st.stageFiltered[stageIdx] = false
			}
			return false, 0, 0, 0, nil
		}
	}

	var extraWhere []*sqlast.Expr
	var projKeys []string
	if stageIdx < len(st.stagePlans) {
		extraWhere = st.stagePlans[stageIdx].extraWhere
		projKeys = st.stagePlans[stageIdx].projKeys
	}
	charge, pairs, probes, err = j.runStageINLJ(
		stage, op, prober, match, extraWhere, projKeys, earlyStopLimit,
		left, out, parent.Options, args, frame,
	)
	return true, charge, pairs, probes, err
}

func (j *statementRelationJoin) stageEarlyStopLimit(
	owner *Statement,
	stageIdx int,
	args []any,
) int {
	if owner == nil || owner.tree == nil || stageIdx != len(j.stages)-1 {
		return -1
	}
	if owner.tree.Limit == nil || len(owner.tree.OrderBy) != 0 ||
		len(owner.tree.GroupBy) != 0 || owner.tree.Distinct ||
		owner.tree.Having != nil || selectHasAggregate(owner.tree) ||
		owner.window() != nil || owner.distinctOn != nil || owner.extAgg != nil {
		return -1
	}
	// Verify every top-level WHERE conjunct has already been enforced by our
	// operand/stage filters so stopping early never returns too few rows after
	// post-join WHERE filtering.
	if owner.tree.Where != nil && !j.allWhereConjunctsCovered(owner.tree.Where) {
		return -1
	}
	limitVal, err := rowCount(owner.tree.Limit, args, "LIMIT")
	if err != nil {
		return -1
	}
	offsetVal := 0
	if owner.tree.Offset != nil {
		offsetVal, err = rowCount(owner.tree.Offset, args, "OFFSET")
		if err != nil {
			return -1
		}
	}
	bound := offsetVal + limitVal
	if bound < offsetVal {
		return -1
	}
	return bound
}

func (j *statementRelationJoin) allWhereConjunctsCovered(where *sqlast.Expr) bool {
	if j.inlj == nil {
		return false
	}
	conjuncts := j.inlj.whereConjuncts
	if len(conjuncts) == 0 && where != nil {
		return false
	}
	for _, c := range conjuncts {
		if c == nil {
			continue
		}
		covered := false
		for i := range j.inlj.operandFilters {
			if i >= len(j.inlj.operandFiltered) || !j.inlj.operandFiltered[i] {
				continue
			}
			for _, e := range j.inlj.operandFilters[i].exprs {
				if e == c {
					covered = true
					break
				}
			}
			if covered {
				break
			}
		}
		if !covered {
			for i := range j.inlj.stagePlans {
				if i >= len(j.inlj.stageFiltered) || !j.inlj.stageFiltered[i] {
					continue
				}
				for _, e := range j.inlj.stagePlans[i].extraWhere {
					if e == c {
						covered = true
						break
					}
				}
				if covered {
					break
				}
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

func (j *statementRelationJoin) runStageINLJ(
	stage *relationJoinStage,
	op *relationJoinOperand,
	prober JoinKeyProber,
	match inljIndexMatch,
	extraWhere []*sqlast.Expr,
	projKeys []string,
	earlyStopLimit int,
	left *relationSpool,
	out *relationSpool,
	options ExecOptions,
	args []any,
	frame *statementFrame,
) (charge int64, pairs int, probes uint64, err error) {
	cancel := options.Cancel
	if err := cancellationError(cancel); err != nil {
		return 0, 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(options)
	if err != nil {
		return 0, 0, 0, err
	}

	// Prepare op.spool to own probed right-hand JSON documents for the lifetime
	// of this statementRelationJoin execution (surviving j.spools[0/1] swaps!).
	op.spool.reset()
	op.active = 0
	op.bound = nil

	if err := out.beginGrow(0, stage.outputColumns); err != nil {
		return 0, 0, 0, err
	}
	if left.rows == 0 || earlyStopLimit == 0 {
		out.rows = 0
		out.plannedData = 0
		return 0, 0, 0, nil
	}

	// Pre-resolve any constant/parameter columns in the matched index once into st!
	st := j.inlj
	constNull := false
	for c := 0; c < match.arity; c++ {
		if match.sources[c].kind != inljKeyFromOperand {
			continue
		}
		val, known, err := j.joinOperand(match.sources[c].operand, args)
		if err != nil {
			return 0, 0, 0, err
		}
		if !known || val.kind == kindNull {
			constNull = true
			break
		}
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) <= len(st.stageConstText[c]) {
				n := copy(st.stageConstText[c][:], val.num)
				val.num = st.stageConstText[c][:n]
			} else {
				cp := make([]byte, len(val.num))
				copy(cp, val.num)
				val.num = cp
			}
		}
		st.stageConstKeys[c] = scalarToJoinKeyValue(val)
	}

	rowCellBytes := saturatedProduct(int64(stage.outputColumns), joinSpoolCellBytes)
	isLeft := stage.ref.Join == sqlast.JoinLeft
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	hasUsing := len(stage.using) != 0

	// Prepare reusable 1-row rightScratch spool for residual ON, extraWhere, USING.
	if err := st.rightScratch.beginGrow(1, 1); err != nil {
		return 0, 0, 0, err
	}
	st.rightScratch.rows = 1

	// If a pushed-down constant predicate was NULL, no inner row can match!
	if constNull {
		if isLeft {
			for lrow := 0; lrow < left.rows; lrow++ {
				if err := cancellationCheckpoint(cancel, lrow); err != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, 0, err
				}
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, left, out, lrow, nil, false, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, 0, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}
		out.rows = pairs
		out.plannedData = out.dataLen
		return charge, pairs, 0, nil
	}

	var leftKeyStack [4]scalar
	var leftKeys []scalar
	if len(stage.keys) <= len(leftKeyStack) {
		leftKeys = leftKeyStack[:len(stage.keys)]
	} else {
		j.probeKeys = resize(j.probeKeys, len(stage.keys))
		leftKeys = j.probeKeys
	}

	skipExactPKVerify := false
	if j.provenDomains && match.index.Primary && match.fullMatch {
		if ep, ok := prober.(ExactPrimaryKeyProber); ok && ep.ExactPrimaryKeyMatch() {
			allCovered := true
			for k := range stage.keys {
				if stage.keys[k].right.root {
					allCovered = false
					break
				}
				covered := false
				for c := 0; c < match.arity; c++ {
					if match.sources[c].kind == inljKeyFromJoin && match.sources[c].joinIdx == k {
						covered = true
						break
					}
				}
				if !covered {
					allCovered = false
					break
				}
			}
			skipExactPKVerify = allCovered
		}
	}

	var batchProber BatchJoinKeyProber
	if match.index.Primary && match.fullMatch {
		if bp, ok := prober.(BatchJoinKeyProber); ok {
			batchProber = bp
			batchProber.BeginPrimaryBatch()
			defer batchProber.EndPrimaryBatch()
		}
	}
	useProjBatch := batchProber != nil && skipExactPKVerify && len(projKeys) > 0 && len(projKeys) <= MaxProjectedJoinFields

	// Stack-compile extraWhere predicates against projKeys so projected PK
	// hits check filters directly on typed JoinProjectedValue scalars without
	// calling evalJoinExpr or findFlatObjectKeyLastWins.
	var stageExtraBuf [8]inljFastLocalPred
	var stageExtraFast []inljFastLocalPred
	extraAllFast := useProjBatch && len(extraWhere) > 0 && len(extraWhere) <= len(stageExtraBuf)
	if extraAllFast {
		stageExtraFast = stageExtraBuf[:len(extraWhere)]
		for idx, expr := range extraWhere {
			if expr == nil || expr.Negated || expr.Path == nil || expr.Path.MergedUsing != 0 ||
				len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex ||
				expr.RightPath != nil || expr.Subquery != nil ||
				expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
				extraAllFast = false
				break
			}
			key := expr.Path.Segments[0].Key
			colIdx := -1
			for ci, pk := range projKeys {
				if pk == key {
					colIdx = ci
					break
				}
			}
			if colIdx < 0 {
				extraAllFast = false
				break
			}
			switch {
			case expr.Kind == sqlast.ExprIsNull:
				stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalIsNull, colIdx: colIdx}
			case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
				val, known, vErr := j.joinOperand(expr.Value, args)
				if vErr != nil || !known {
					extraAllFast = false
					break
				}
				switch {
				case val.kind == kindNumber && val.isInt:
					stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalEqInt, colIdx: colIdx, ival: val.ival}
				case val.kind == kindString:
					stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalEqStr, colIdx: colIdx, sval: val.sval}
				case val.kind == kindBool:
					stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalEqBool, colIdx: colIdx, bval: val.bval}
				default:
					extraAllFast = false
				}
			default:
				extraAllFast = false
			}
			if !extraAllFast {
				break
			}
		}
	}

	for lrow := 0; lrow < left.rows; lrow++ {
		if cancel != nil {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, err
			}
		}

		// Extract all join keys for this outer row into stack buffer (0 allocs!).
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			val, keyErr := relationJoinPathScalar(left, lrow, stage.keys[k].left, &j.probeText)
			if keyErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, keyErr
			}
			leftKeys[k] = val
			if val.kind == kindNull {
				allKnown = false
			}
		}

		if !allKnown {
			if isLeft {
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, left, out, lrow, nil, false, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, probes, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
			continue
		}

		// Build index probe key tuple into st.stageProbeKeys (0 allocs!).
		probeable := true
		exactScalarKeys := skipExactPKVerify
		for c := 0; c < match.arity; c++ {
			src := match.sources[c]
			var kv JoinKeyValue
			if src.kind == inljKeyFromJoin {
				kv = scalarToJoinKeyValue(leftKeys[src.joinIdx])
				if kv.Kind == TypeNull || kv.Kind == TypeJSON || kv.Kind == TypeAny {
					probeable = false
					break
				}
			} else {
				kv = st.stageConstKeys[c]
			}
			if exactScalarKeys && kv.Kind != TypeBool && kv.Kind != TypeString && (kv.Kind != TypeNumber || !kv.IsInt) {
				exactScalarKeys = false
			}
			st.stageProbeKeys[c] = kv
		}

		matched := false
		extraAlreadyChecked := false
		if probeable {
			st.probe.Reset()
			probes++
			if match.index.Primary {
				if useProjBatch && exactScalarKeys {
					found, projected, pErr := batchProber.ProbePrimaryProjectedBatch(
						st.stageProbeKeys[:match.arity], projKeys, st.projVals[:len(projKeys)],
					)
					if pErr != nil {
						err = pErr
					} else if projected {
						if found {
							keep := true
							if extraAllFast {
								for _, fp := range stageExtraFast {
									v := st.projVals[fp.colIdx]
									switch fp.kind {
									case inljFastLocalIsNull:
										if !v.Missing && v.Kind != TypeNull {
											keep = false
										}
									case inljFastLocalEqInt:
										if v.Missing || v.Kind != TypeNumber || v.Int64 != fp.ival {
											keep = false
										}
									case inljFastLocalEqStr:
										if v.Missing || v.Kind != TypeString || string(v.Text) != fp.sval {
											keep = false
										}
									case inljFastLocalEqBool:
										if v.Missing || v.Kind != TypeBool || v.Bool != fp.bval {
											keep = false
										}
									}
									if !keep {
										break
									}
								}
								extraAlreadyChecked = true
							}
							if keep {
								st.projDocBuf = appendProjectedJSON(st.projDocBuf[:0], projKeys, st.projVals[:len(projKeys)])
								st.probe.AppendDocument(st.projDocBuf)
							}
						}
					} else {
						_, err = batchProber.ProbePrimaryBatchInto(st.stageProbeKeys[:match.arity], &st.probe)
					}
				} else if batchProber != nil {
					_, err = batchProber.ProbePrimaryBatchInto(st.stageProbeKeys[:match.arity], &st.probe)
				} else {
					_, err = prober.ProbePrimaryInto(st.stageProbeKeys[:match.arity], &st.probe)
				}
			} else {
				err = prober.ProbeIndexInto(match.index.Name, st.stageProbeKeys[:match.arity], &st.probe)
			}
			if err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, err
			}

			candCount := st.probe.Count()
			for d := 0; d < candCount; d++ {
				doc := st.probe.Document(d)

				// Exact verification of ALL join keys (skipped only for proven-domain
				// bijective exact ordered PK lookups on bool/string/int64 keys).
				keysOK := true
				if !exactScalarKeys {
					for k := range stage.keys {
						j.rightText = j.rightText[:0]
						rv, rErr := extractPhysicalDocScalar(doc, stage.keys[k].right, &j.rightText)
						if rErr != nil {
							out.reset()
							frame.intermediate.release(charge)
							return 0, 0, probes, rErr
						}
						eqOK, cmpErr := joinScalarsEqual(
							stage.keyPositions[k], stage.keyReversed[k],
							leftKeys[k], rv,
						)
						if cmpErr != nil {
							out.reset()
							frame.intermediate.release(charge)
							return 0, 0, probes, cmpErr
						}
						if !eqOK {
							keysOK = false
							break
						}
					}
				}
				if !keysOK {
					continue
				}

				needExtraEval := len(extraWhere) > 0 && !extraAlreadyChecked
				if hasResidual || needExtraEval {
					st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
					st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scalar{kind: kindContainer, raw: doc})
				}
				if hasResidual {
					tv, rErr := j.evalJoinExpr(stage, stage.ref.On.Expr, left, &st.rightScratch, lrow, 0, args)
					if rErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return 0, 0, probes, rErr
					}
					if tv != triTrue {
						continue
					}
				}
				if needExtraEval {
					whereOK := true
					for _, we := range extraWhere {
						tv, wErr := j.evalJoinExpr(stage, we, left, &st.rightScratch, lrow, 0, args)
						if wErr != nil {
							out.reset()
							frame.intermediate.release(charge)
							return 0, 0, probes, wErr
						}
						if tv != triTrue {
							whereOK = false
							break
						}
					}
					if !whereOK {
						continue
					}
				}

				matched = true
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, left, out, lrow, doc, true, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, probes, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}

		if !matched && isLeft {
			nextPairs, emitErr := j.emitStageINLJPair(
				stage, op, left, out, lrow, nil, false, hasUsing,
				pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
			)
			if emitErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, emitErr
			}
			pairs = nextPairs
		}
		if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
			break
		}
	}

	out.rows = pairs
	out.plannedData = out.dataLen
	return charge, pairs, probes, cancellationError(cancel)
}

func (j *statementRelationJoin) emitStageINLJPair(
	stage *relationJoinStage,
	op *relationJoinOperand,
	left *relationSpool,
	out *relationSpool,
	lrow int,
	rightDoc []byte,
	hasRight bool,
	hasUsing bool,
	pairs int,
	pairLimit int64,
	rowCellBytes int64,
	charge *int64,
	cancel *CancelFlag,
	frame *statementFrame,
) (int, error) {
	next, pairErr := relationJoinNextPair(0, pairs, pairLimit)
	if pairErr != nil {
		return pairs, pairErr
	}
	if err := reserveSpoolBytes(frame, "index nested-loop join relation", charge, rowCellBytes); err != nil {
		return pairs, err
	}
	var rightCell spoolCell
	var rightScalar scalar
	if hasRight {
		slabID, off, owned, copyErr := op.spool.appendOwnedBytesGrowSpan(
			rightDoc, cancel, frame, "index nested-loop join document", &op.active,
		)
		if copyErr != nil {
			return pairs, copyErr
		}
		rightCell = op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned)))
		rightScalar = scalar{kind: kindContainer, raw: owned}
	} else {
		rightCell = spoolNullBytesCell()
		rightScalar = scalar{kind: kindNull, raw: nullBytes}
	}

	if len(stage.leftOutOffsets) != 0 {
		for col, dst := range stage.leftOutOffsets {
			out.columns[dst].owner = left.colOwner(col)
			out.columns[dst].cells = append(out.columns[dst].cells, left.columns[col].cells[lrow])
		}
		dst := stage.rightOutOffsets[0]
		out.columns[dst].owner = &op.spool
		out.columns[dst].cells = append(out.columns[dst].cells, rightCell)
	} else {
		for col := 0; col < stage.leftColumns; col++ {
			out.columns[col].owner = left.colOwner(col)
			out.columns[col].cells = append(out.columns[col].cells, left.columns[col].cells[lrow])
		}
		out.columns[stage.rightOffset].owner = &op.spool
		out.columns[stage.rightOffset].cells = append(out.columns[stage.rightOffset].cells, rightCell)
		if hasUsing {
			st := j.inlj
			if hasRight {
				st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
				st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(rightScalar)
			}
			rrowIdx := -1
			if hasRight {
				rrowIdx = 0
			}
			for u := range stage.using {
				val, uErr := j.usingValue(stage, left, &st.rightScratch, u, lrow, rrowIdx)
				if uErr != nil {
					return pairs, uErr
				}
				if relationJoinOwnsDecodedText(val) {
					ownedText, tErr := op.spool.appendOwnedBytesGrow(
						byteview.Bytes(val.sval), cancel, frame,
						"index nested-loop join USING text", &op.active,
					)
					if tErr != nil {
						return pairs, tErr
					}
					val.sval = byteview.String(ownedText)
				}
				ord := stage.using[u].ordinal
				out.columns[ord].cells = append(out.columns[ord].cells, out.cellFromOwnedScalar(val))
			}
		}
	}
	return next, nil
}

// tryRunRightStage0INLJ handles a leading RIGHT OUTER JOIN by iterating the
// preserved right operand and probing the indexed physical left operand.
func (j *statementRelationJoin) tryRunRightStage0INLJ(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	stage *relationJoinStage,
	leftOp *relationJoinOperand,
	right *relationSpool,
	out *relationSpool,
	args []any,
	frame *statementFrame,
) (used bool, charge int64, pairs int, probes uint64, err error) {
	if len(stage.keys) == 0 || right == nil {
		return false, 0, 0, 0, nil
	}
	prober, ok := idxSource.JoinProber(leftOp.ref.Name)
	if !ok || prober == nil {
		return false, 0, 0, 0, nil
	}
	st := j.ensureINLJ()
	st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
	match, matched := matchRightStageLeftIndex(stage, st.indexesBuf)
	if !matched {
		return false, 0, 0, 0, nil
	}
	earlyStopLimit := j.stageEarlyStopLimit(owner, 0, args)
	interLimit := int64(-1)
	if frame != nil {
		interLimit = frame.intermediate.limit
	}
	if !shouldExecuteINLJ(right.rows, prober.RowCount(), prober.EstimatedBytes(), match, earlyStopLimit, interLimit) {
		return false, 0, 0, 0, nil
	}

	cancel := parent.Options.Cancel
	if err := cancellationError(cancel); err != nil {
		return true, 0, 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(parent.Options)
	if err != nil {
		return true, 0, 0, 0, err
	}
	leftOp.spool.reset()
	leftOp.active = 0
	leftOp.bound = nil
	if err := out.beginGrow(0, stage.outputColumns); err != nil {
		return true, 0, 0, 0, err
	}
	if right.rows == 0 || earlyStopLimit == 0 {
		out.rows = 0
		out.plannedData = 0
		return true, 0, 0, 0, nil
	}

	rowCellBytes := saturatedProduct(int64(stage.outputColumns), joinSpoolCellBytes)
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	hasUsing := len(stage.using) != 0

	if err := st.rightScratch.beginGrow(1, 1); err != nil {
		return true, 0, 0, 0, err
	}
	st.rightScratch.rows = 1

	var rightKeyStack [4]scalar
	var rightKeys []scalar
	if len(stage.keys) <= len(rightKeyStack) {
		rightKeys = rightKeyStack[:len(stage.keys)]
	} else {
		j.probeKeys = resize(j.probeKeys, len(stage.keys))
		rightKeys = j.probeKeys
	}

	for rrow := 0; rrow < right.rows; rrow++ {
		if cancel != nil {
			if err := cancellationCheckpoint(cancel, rrow); err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, err
			}
		}
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			val, keyErr := relationJoinPathScalar(right, rrow, stage.keys[k].right, &j.probeText)
			if keyErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, keyErr
			}
			rightKeys[k] = val
			if val.kind == kindNull {
				allKnown = false
			}
		}
		if !allKnown {
			nextPairs, emitErr := j.emitRightStage0INLJPair(
				stage, leftOp, right, out, nil, false, rrow, hasUsing,
				pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
			)
			if emitErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, emitErr
			}
			pairs = nextPairs
			if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
				break
			}
			continue
		}

		probeable := true
		for c := 0; c < match.arity; c++ {
			kv := scalarToJoinKeyValue(rightKeys[match.sources[c].joinIdx])
			if kv.Kind == TypeNull || kv.Kind == TypeJSON || kv.Kind == TypeAny {
				probeable = false
				break
			}
			st.stageProbeKeys[c] = kv
		}

		found := false
		if probeable {
			st.probe.Reset()
			probes++
			if match.index.Primary {
				_, err = prober.ProbePrimaryInto(st.stageProbeKeys[:match.arity], &st.probe)
			} else {
				err = prober.ProbeIndexInto(match.index.Name, st.stageProbeKeys[:match.arity], &st.probe)
			}
			if err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, err
			}
			for d := 0; d < st.probe.Count(); d++ {
				doc := st.probe.Document(d)
				keysOK := true
				for k := range stage.keys {
					j.leftText = j.leftText[:0]
					lv, lErr := extractPhysicalDocScalar(doc, stage.keys[k].left, &j.leftText)
					if lErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return true, 0, 0, probes, lErr
					}
					eqOK, cmpErr := joinScalarsEqual(
						stage.keyPositions[k], stage.keyReversed[k],
						lv, rightKeys[k],
					)
					if cmpErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return true, 0, 0, probes, cmpErr
					}
					if !eqOK {
						keysOK = false
						break
					}
				}
				if !keysOK {
					continue
				}
				if hasResidual {
					st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
					st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scalar{kind: kindContainer, raw: doc})
					tv, rErr := j.evalJoinExpr(stage, stage.ref.On.Expr, &st.rightScratch, right, 0, rrow, args)
					if rErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return true, 0, 0, probes, rErr
					}
					if tv != triTrue {
						continue
					}
				}
				found = true
				nextPairs, emitErr := j.emitRightStage0INLJPair(
					stage, leftOp, right, out, doc, true, rrow, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return true, 0, 0, probes, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}
		if !found {
			nextPairs, emitErr := j.emitRightStage0INLJPair(
				stage, leftOp, right, out, nil, false, rrow, hasUsing,
				pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
			)
			if emitErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, emitErr
			}
			pairs = nextPairs
		}
		if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
			break
		}
	}
	out.rows = pairs
	out.plannedData = out.dataLen
	return true, charge, pairs, probes, cancellationError(cancel)
}

func (j *statementRelationJoin) emitRightStage0INLJPair(
	stage *relationJoinStage,
	leftOp *relationJoinOperand,
	right *relationSpool,
	out *relationSpool,
	leftDoc []byte,
	hasLeft bool,
	rrow int,
	hasUsing bool,
	pairs int,
	pairLimit int64,
	rowCellBytes int64,
	charge *int64,
	cancel *CancelFlag,
	frame *statementFrame,
) (int, error) {
	next, pairErr := relationJoinNextPair(0, pairs, pairLimit)
	if pairErr != nil {
		return pairs, pairErr
	}
	if err := reserveSpoolBytes(frame, "index nested-loop right join relation", charge, rowCellBytes); err != nil {
		return pairs, err
	}
	var leftCell spoolCell
	var leftScalar scalar
	if hasLeft {
		slabID, off, owned, copyErr := leftOp.spool.appendOwnedBytesGrowSpan(
			leftDoc, cancel, frame, "index nested-loop right join document", &leftOp.active,
		)
		if copyErr != nil {
			return pairs, copyErr
		}
		leftCell = leftOp.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned)))
		leftScalar = scalar{kind: kindContainer, raw: owned}
	} else {
		leftCell = spoolNullBytesCell()
		leftScalar = scalar{kind: kindNull, raw: nullBytes}
	}
	out.columns[0].owner = &leftOp.spool
	out.columns[0].cells = append(out.columns[0].cells, leftCell)
	for col := 0; col < len(right.columns); col++ {
		out.columns[stage.rightOffset+col].owner = right.colOwner(col)
		out.columns[stage.rightOffset+col].cells = append(out.columns[stage.rightOffset+col].cells, right.columns[col].cells[rrow])
	}
	if hasUsing {
		st := j.inlj
		if hasLeft {
			st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
			st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(leftScalar)
		}
		lrowIdx := -1
		if hasLeft {
			lrowIdx = 0
		}
		for u := range stage.using {
			val, uErr := j.usingValue(stage, &st.rightScratch, right, u, lrowIdx, rrow)
			if uErr != nil {
				return pairs, uErr
			}
			if relationJoinOwnsDecodedText(val) {
				ownedText, tErr := leftOp.spool.appendOwnedBytesGrow(
					byteview.Bytes(val.sval), cancel, frame,
					"index nested-loop right join USING text", &leftOp.active,
				)
				if tErr != nil {
					return pairs, tErr
				}
				val.sval = byteview.String(ownedText)
			}
			ord := stage.using[u].ordinal
			out.columns[ord].cells = append(out.columns[ord].cells, out.cellFromOwnedScalar(val))
		}
	}
	return next, nil
}

func extractPhysicalDocScalar(
	doc []byte,
	path relationJoinPath,
	text *[]byte,
) (scalar, error) {
	if len(doc) == 0 {
		return scalar{kind: kindNull}, nil
	}
	if path.root {
		return scalar{kind: kindContainer, raw: doc}, nil
	}
	resolved, ok, err := path.suffix.GetRawTrusted(doc)
	if err != nil {
		return scalar{}, err
	}
	if !ok {
		return scalar{kind: kindNull}, nil
	}
	return classifyRawInto(resolved, text), nil
}

func joinScalarsEqual(
	pos int,
	reversed bool,
	left, right scalar,
) (bool, error) {
	if left.kind == kindNull || right.kind == kindNull {
		return false, nil
	}
	if left.kind == right.kind {
		switch left.kind {
		case kindNumber:
			if left.isInt && right.isInt {
				return left.ival == right.ival, nil
			}
		case kindString:
			return left.sval == right.sval, nil
		case kindBool:
			return left.bval == right.bval, nil
		}
	}
	if reversed {
		left, right = right, left
	}
	tv, err := compareSQLPathScalars(pos, left, Eq, right)
	if err != nil {
		return false, err
	}
	return tv == triTrue, nil
}

func scalarToJoinKeyValue(s scalar) JoinKeyValue {
	switch s.kind {
	case kindBool:
		return JoinKeyValue{Kind: TypeBool, Bool: s.bval, Raw: s.raw}
	case kindNumber:
		return JoinKeyValue{Kind: TypeNumber, IsInt: s.isInt, Int64: s.ival, Number: s.num, Raw: s.raw}
	case kindString:
		return JoinKeyValue{Kind: TypeString, String: s.sval, Raw: s.raw}
	case kindContainer:
		return JoinKeyValue{Kind: TypeJSON, Raw: s.raw}
	default:
		return JoinKeyValue{Kind: TypeNull}
	}
}
