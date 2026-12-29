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

	match, matched := stage.matchJoinIndex(st.indexesBuf, innerEqs)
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
	if err := cancel.err(); err != nil {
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
				if err := cancel.checkpoint(lrow); err != nil {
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
			if err := cancel.checkpoint(lrow); err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, err
			}
		}

		// Extract all join keys for this outer row into stack buffer (0 allocs!).
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			val, keyErr := left.joinPathScalar(lrow, stage.keys[k].left, &j.probeText)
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
	return charge, pairs, probes, cancel.err()
}

func (j *statementRelationJoin) emitINLJUsing(
	stage *relationJoinStage,
	op *relationJoinOperand,
	left, right *relationSpool,
	out *relationSpool,
	lrow, rrow int,
	hasScratch bool,
	scratchScalar scalar,
	scratchOnLeft bool,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
) error {
	st := j.inlj
	if hasScratch {
		st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
		st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scratchScalar)
		if scratchOnLeft {
			left, lrow = &st.rightScratch, 0
		} else {
			right, rrow = &st.rightScratch, 0
		}
	} else if scratchOnLeft {
		lrow = -1
	} else {
		rrow = -1
	}
	for u := range stage.using {
		val, uErr := j.usingValue(stage, left, right, u, lrow, rrow)
		if uErr != nil {
			return uErr
		}
		if relationJoinOwnsDecodedText(val) {
			ownedText, tErr := op.spool.appendOwnedBytesGrow(byteview.Bytes(val.sval), cancel, frame, resource, &op.active)
			if tErr != nil {
				return tErr
			}
			val.sval = byteview.String(ownedText)
		}
		ord := stage.using[u].ordinal
		out.columns[ord].cells = append(out.columns[ord].cells, out.cellFromOwnedScalar(val))
	}
	return nil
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
	if err := frame.reserveSpoolBytes("index nested-loop join relation", charge, rowCellBytes); err != nil {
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
		return next, nil
	}
	for col := 0; col < stage.leftColumns; col++ {
		out.columns[col].owner = left.colOwner(col)
		out.columns[col].cells = append(out.columns[col].cells, left.columns[col].cells[lrow])
	}
	out.columns[stage.rightOffset].owner = &op.spool
	out.columns[stage.rightOffset].cells = append(out.columns[stage.rightOffset].cells, rightCell)
	if hasUsing {
		if err := j.emitINLJUsing(stage, op, left, &j.inlj.rightScratch, out, lrow, 0, hasRight, rightScalar, false, cancel, frame, "index nested-loop join USING text"); err != nil {
			return pairs, err
		}
	}
	return next, nil
}
