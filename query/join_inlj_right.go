package query

import (
	"github.com/thesyncim/vibejson/x/byteview"
)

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
	match, matched := stage.matchLeftIndex(st.indexesBuf)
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
	if err := cancel.err(); err != nil {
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
			if err := cancel.checkpoint(rrow); err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, err
			}
		}
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			val, keyErr := right.joinPathScalar(rrow, stage.keys[k].right, &j.probeText)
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
	return true, charge, pairs, probes, cancel.err()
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
	if err := frame.reserveSpoolBytes("index nested-loop right join relation", charge, rowCellBytes); err != nil {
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
