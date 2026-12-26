package query

import (
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"

	sqlast "github.com/thesyncim/vibedb/sql"
)

const relationJoinEmpty = int32(-1)

var relationJoinEmpty16 = [16]int32{
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
}

var relationJoinSwissEmpty16 = [16]byte{
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
}

func fillRelationJoinSwissEmpty(ctrl []byte) {
	i := 0
	for ; i+16 <= len(ctrl); i += 16 {
		copy(ctrl[i:i+16], relationJoinSwissEmpty16[:])
	}
	for ; i < len(ctrl); i++ {
		ctrl[i] = swissCtrlEmpty
	}
}

func (j *statementRelationJoin) ensureBuckets(bucketCount int) {
	if cap(j.buckets) < bucketCount {
		j.buckets = make([]int32, bucketCount)
	} else {
		j.buckets = j.buckets[:bucketCount]
	}
	fillRelationJoinBucketsEmpty(j.buckets)
}

func fillRelationJoinBucketsEmpty(buckets []int32) {
	i := 0
	for ; i+16 <= len(buckets); i += 16 {
		copy(buckets[i:i+16], relationJoinEmpty16[:])
	}
	for ; i < len(buckets); i++ {
		buckets[i] = relationJoinEmpty
	}
}

func (j *statementRelationJoin) runStage(
	stage *relationJoinStage,
	left *relationSpool,
	right *relationSpool,
	out *relationSpool,
	options ExecOptions,
	args []any,
	frame *statementFrame,
) (charge int64, pairs int, buildRows int, buildRight bool, hashed bool, err error) {
	if left == nil || right == nil {
		return 0, 0, 0, true, false, fmt.Errorf("query: generalized join has an unbound operand")
	}
	if j.pagePairs > 0 && max(1, left.rows) > j.pagePairs/max(1, right.rows) {
		return 0, 0, 0, true, false, errSplitJoinPage
	}
	pairLimit, err := normalizeJoinPairBytes(options)
	if err != nil {
		return 0, 0, 0, true, false, err
	}
	if stage.onScalars != nil {
		// A computed ON condition does exact-decimal arithmetic per pair
		// under the statement's aggregate byte bound.
		if stage.onScalars.aggLimit, err = normalizeAggregateBytes(options); err != nil {
			return 0, 0, 0, true, false, err
		}
	}
	buildRows = right.rows
	buildRight = true
	if stage.ref.Join == sqlast.JoinRight {
		buildRows = left.rows
		buildRight = false
	} else if stage.ref.Join == sqlast.JoinInner && len(stage.keys) != 0 && left.rows < right.rows {
		// For inner equijoins, always build the hash table on the smaller
		// materialized side while preserving exact (lrow, rrow) output layout.
		buildRows = left.rows
		buildRight = false
	}
	if left.rows > math.MaxInt32 || right.rows > math.MaxInt32 {
		return 0, 0, 0, buildRight, false, fmt.Errorf("query: generalized join operand row count overflows int32")
	}
	baseBytes, err := j.prepareStageWorkspace(
		stage, left, right, buildRows, buildRight, pairLimit, frame, options.Cancel,
	)
	if err != nil {
		return 0, 0, 0, buildRight, false, err
	}
	hashed = len(stage.keys) != 0
	var payload int64
	pairs, err = j.walkStage(
		stage, left, right, buildRight, args, options.Cancel,
		pairLimit, baseBytes, frame, &payload,
	)
	if err != nil {
		return 0, 0, buildRows, buildRight, hashed, err
	}
	charge = relationSpoolRetainedBytes(pairs, j.copiedColumns(stage), payload)
	if charge == math.MaxInt64 {
		return 0, 0, buildRows, buildRight, hashed, &IntermediateBudgetError{
			Resource: "generalized join relation",
			Bytes:    math.MaxInt64,
			Limit:    frame.intermediate.limit,
		}
	}
	if err := frame.intermediate.reserve("generalized join relation", charge); err != nil {
		return 0, 0, buildRows, buildRight, hashed, err
	}
	if err := cancellationError(options.Cancel); err != nil {
		frame.intermediate.release(charge)
		return 0, 0, buildRows, buildRight, hashed, err
	}
	if j.keepPairs {
		err = out.beginPairs(
			j, stage, left, right, pairs, payload, relationJoinPairBytes(baseBytes, pairs), pairLimit,
		)
	} else {
		err = out.begin(pairs, stage.outputColumns, payload)
	}
	if err != nil {
		frame.intermediate.release(charge)
		return 0, 0, buildRows, buildRight, hashed, err
	}
	if j.keepPairs && j.copiedColumns(stage) == 0 {
		return charge, pairs, buildRows, buildRight, hashed, nil
	}
	for row := 0; row < pairs; row++ {
		if err := cancellationCheckpoint(options.Cancel, row); err != nil {
			out.reset()
			frame.intermediate.release(charge)
			return 0, 0, buildRows, buildRight, hashed, err
		}
		if err := j.writePair(
			stage, left, right, out, row,
			int(j.pairLeft[row]), int(j.pairRight[row]),
		); err != nil {
			out.reset()
			frame.intermediate.release(charge)
			return 0, 0, buildRows, buildRight, hashed, err
		}
	}
	return charge, pairs, buildRows, buildRight, hashed, nil
}

func (j *statementRelationJoin) prepareStageWorkspace(
	stage *relationJoinStage,
	left, right *relationSpool,
	buildRows int,
	buildRight bool,
	limit int64,
	frame *statementFrame,
	cancel *CancelFlag,
) (int64, error) {
	if err := j.validateStageComparisonDomains(
		stage, left, right, cancel,
	); err != nil {
		return 0, err
	}
	j.acquireScratch()
	j.buildIntOnly = false
	j.pinnedBuild = nil
	matchedBytes := int64(0)
	if stage.ref.Join == sqlast.JoinFull {
		matchedBytes = saturatedProduct(int64(right.rows), uint32Bytes)
	}
	base := matchedBytes
	if len(stage.keys) != 0 {
		j.keyKinds = resize(j.keyKinds, len(stage.keys))
		clear(j.keyKinds)
		bucketCount, err := joinBuildBuckets(buildRows)
		if err != nil {
			return 0, err
		}
		dirBytes := saturatedProduct(int64(bucketCount), int32Bytes)
		if len(stage.keys) == 1 {
			swissSlots := swissGroupCountForCapHint(buildRows) * swissGroupWidth
			swissBytes := saturatedProduct(int64(swissSlots), int32Bytes+1)
			if swissBytes > dirBytes {
				dirBytes = swissBytes
			}
		}
		base = saturatedBytes(base,
			saturatedProduct(int64(buildRows), uint64Bytes+int32Bytes))
		base = saturatedBytes(base, dirBytes)
		if limit >= 0 && base > limit {
			return 0, &JoinPairBudgetError{Bytes: base, Limit: limit}
		}
		if frame != nil {
			if err := frame.intermediate.node.charge(saturatedBytes(frame.intermediate.used, base)); err != nil {
				return 0, err
			}
		}
		if !j.seeded {
			j.seed = maphash.MakeSeed()
			j.intSeed = maphash.Comparable(j.seed, uint64(0x9e3779b97f4a7c15))
			j.seeded = true
		}
		j.next = resize(j.next, buildRows)
		mask := uint64(bucketCount - 1)

		// Single-key exact-int64 fast build: stores compact 8B/row int64 keys
		// directly in j.buildI64 and indexes distinct keys with a 16-way SIMD
		// SwissTable (duplicate rows chain via j.next in ascending row order).
		// Seamlessly bails out to the general bucket builder if any non-int64
		// value appears.
		builtFastInt := false
		if len(stage.keys) == 1 {
			buildPath := stage.keys[0].right
			buildSpool := right
			if !buildRight {
				buildPath = stage.keys[0].left
				buildSpool = left
			}
			var dimCacheKey PinnedDimCacheKey
			var dimCacheable bool
			if buildOp := j.findDimBuildOperand(buildSpool); buildOp != nil && buildOp.dimGen != 0 && buildOp.dimLen == buildRows && buildPath.spec != "" {
				tableID := relationJoinDimIDReg.lookup(buildOp.dimChunk)
				if tableID != 0 {
					keyMask := hashDimKeySpec(buildPath.spec)
					if registerDimKeySpec(tableID, keyMask, buildPath.spec) {
						dimCacheKey = PinnedDimCacheKey{
							TableID:    tableID,
							VisibleGen: buildOp.dimGen,
							KeyColMask: keyMask,
						}
						dimCacheable = true
						if cached := relationJoinDimCache.Lookup(dimCacheKey); cached != nil && cached.AllInt64() && cached.Len() <= buildRows {
							j.pinnedBuild = cached
							j.buildIntOnly = true
							if cached.Len() > 0 {
								j.keyKinds[0] |= uint8(1) << kindNumber
							}
							if stage.ref.Join == sqlast.JoinFull {
								if cap(j.matched) < right.rows {
									j.matched = make([]uint32, right.rows)
								} else {
									j.matched = j.matched[:right.rows]
								}
								j.epoch++
								if j.epoch == 0 {
									clear(j.matched)
									j.epoch = 1
								}
							}
							return base, cancellationError(cancel)
						}
					}
				}
			}
			j.buildI64 = resize(j.buildI64, buildRows)
			allInt := true
			bailAt := 0
			var rootCol []spoolCell
			var rootOwner *relationSpool
			useRoot := buildPath.root && buildSpool != nil && buildPath.column >= 0 && buildPath.column < len(buildSpool.columns)
			if useRoot {
				rootCol = buildSpool.columns[buildPath.column].cells
				rootOwner = buildSpool.colOwner(buildPath.column)
			}
			for row := 0; row < buildRows; row++ {
				if cancel != nil {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return 0, err
					}
				}
				if !useRoot && buildPath.singleKeyOK {
					k, isNull, fastOK, fb, err := relationJoinPathInt64Fast(buildSpool, row, buildPath, &j.rightText)
					if err != nil {
						return 0, err
					}
					if fastOK {
						j.keyKinds[0] |= uint8(1) << kindNumber
						j.buildI64[row] = k
						j.next[row] = 0
						continue
					}
					if isNull {
						j.next[row] = relationJoinEmpty
						continue
					}
					allInt = false
					bailAt = row
					_ = fb
					break
				}
				var val scalar
				if useRoot {
					c := rootCol[row]
					if c.flags&spoolFlagExternal == 0 {
						k := c.kind()
						if k == kindNull {
							j.next[row] = relationJoinEmpty
							continue
						}
						if k == kindNumber && c.isInt() {
							j.keyKinds[0] |= uint8(1) << kindNumber
							j.buildI64[row] = c.ival
							j.next[row] = 0
							continue
						}
					}
					val = rootOwner.scalarOf(c)
				} else {
					j.rightText = j.rightText[:0]
					var err error
					val, err = relationJoinPathScalar(buildSpool, row, buildPath, &j.rightText)
					if err != nil {
						return 0, err
					}
				}
				if val.kind == kindNull {
					j.next[row] = relationJoinEmpty
					continue
				}
				if val.kind == kindNumber && val.isInt {
					j.keyKinds[0] |= uint8(1) << kindNumber
					j.buildI64[row] = val.ival
					j.next[row] = 0
					continue
				}
				allInt = false
				bailAt = row
				break
			}
			if allInt {
				if dimCacheable {
					nonNullKeys := make([]int64, 0, buildRows)
					nonNullRows := make([]uint64, 0, buildRows)
					for row := 0; row < buildRows; row++ {
						if j.next[row] == relationJoinEmpty {
							continue
						}
						nonNullKeys = append(nonNullKeys, j.buildI64[row])
						nonNullRows = append(nonNullRows, uint64(row))
					}
					if cached, _, cacheErr := relationJoinDimCache.GetOrBuildInt64(dimCacheKey, nonNullKeys, nonNullRows); cacheErr == nil && cached != nil {
						j.pinnedBuild = cached
						j.buildIntOnly = true
						builtFastInt = true
					}
				}
			}
			if allInt && !builtFastInt {
				groups := swissGroupCountForCapHint(buildRows)
				slotCount := groups * swissGroupWidth
				j.swissGroupMask = uint64(groups - 1)
				if cap(j.swissCtrl) < slotCount {
					j.swissCtrl = make([]byte, slotCount)
				} else {
					j.swissCtrl = j.swissCtrl[:slotCount]
				}
				if cap(j.swissSlots) < slotCount {
					j.swissSlots = make([]int32, slotCount)
				} else {
					j.swissSlots = j.swissSlots[:slotCount]
				}
				fillRelationJoinSwissEmpty(j.swissCtrl)
				ctrl := j.swissCtrl
				slots := j.swissSlots
				buildI64 := j.buildI64
				nextChain := j.next
				intSeed := j.intSeed
				groupMask := j.swissGroupMask
				for row := buildRows - 1; row >= 0; row-- {
					if nextChain[row] == relationJoinEmpty {
						continue
					}
					key := buildI64[row]
					h := swissHashInt64(key, intSeed)
					h2 := byte(h & 0x7f)
					for g := (h >> 7) & groupMask; ; g = (g + 1) & groupMask {
						base := g * swissGroupWidth
						grp := (*[16]byte)(ctrl[base:])
						for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
							slot := base + uint64(bits.TrailingZeros16(match))
							head := slots[slot]
							if buildI64[head] == key {
								nextChain[row] = head
								slots[slot] = int32(row)
								goto swissInserted
							}
						}
						if empty := swissMatchEmpty(grp); empty != 0 {
							slot := base + uint64(bits.TrailingZeros16(empty))
							ctrl[slot] = h2
							nextChain[row] = relationJoinEmpty
							slots[slot] = int32(row)
							goto swissInserted
						}
					}
				swissInserted:
				}
				j.buildIntOnly = true
				builtFastInt = true
			} else {
				// Backfill hashes for [0, bailAt) and continue general build from bailAt.
				j.ensureBuckets(bucketCount)
				j.hashes = resize(j.hashes, buildRows)
				for prev := 0; prev < bailAt; prev++ {
					if j.next[prev] == relationJoinEmpty {
						j.hashes[prev] = 0
						continue
					}
					part := hashExactJoinInt64(j.seed, j.buildI64[prev])
					h := uint64(0x9e3779b97f4a7c15) ^ bits.RotateLeft64(part, 11)
					j.hashes[prev] = h * 0x9ddfea08eb382d69
				}
				for row := bailAt; row < buildRows; row++ {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return 0, err
					}
					hash, known, err := j.hashStageRow(
						stage, left, right, row, buildRight, true,
					)
					if err != nil {
						return 0, err
					}
					if !known {
						j.next[row] = relationJoinEmpty
						j.hashes[row] = 0
						continue
					}
					j.hashes[row] = hash
					j.next[row] = 0
				}
				for row := buildRows - 1; row >= 0; row-- {
					if j.next[row] == relationJoinEmpty {
						continue
					}
					slot := j.hashes[row] & mask
					j.next[row] = j.buckets[slot]
					j.buckets[slot] = int32(row)
				}
				builtFastInt = true
			}
		}

		if !builtFastInt {
			j.ensureBuckets(bucketCount)
			j.hashes = resize(j.hashes, buildRows)
			for row := 0; row < buildRows; row++ {
				if err := cancellationCheckpoint(cancel, row); err != nil {
					return 0, err
				}
				hash, known, err := j.hashStageRow(
					stage, left, right, row, buildRight, true,
				)
				if err != nil {
					return 0, err
				}
				if !known {
					j.next[row] = relationJoinEmpty
					j.hashes[row] = 0
					continue
				}
				j.hashes[row] = hash
				j.next[row] = 0
			}
			for row := buildRows - 1; row >= 0; row-- {
				if j.next[row] == relationJoinEmpty {
					continue
				}
				slot := j.hashes[row] & mask
				j.next[row] = j.buckets[slot]
				j.buckets[slot] = int32(row)
			}
		}
	} else {
		if limit >= 0 && base > limit {
			return 0, &JoinPairBudgetError{Bytes: base, Limit: limit}
		}
		if frame != nil && base > 0 {
			if err := frame.intermediate.node.charge(saturatedBytes(frame.intermediate.used, base)); err != nil {
				return 0, err
			}
		}
	}
	if stage.ref.Join == sqlast.JoinFull {
		if cap(j.matched) < right.rows {
			j.matched = make([]uint32, right.rows)
		} else {
			j.matched = j.matched[:right.rows]
		}
		j.epoch++
		if j.epoch == 0 {
			clear(j.matched)
			j.epoch = 1
		}
	}
	return base, cancellationError(cancel)
}

// validateStageComparisonDomains resolves every authored path-to-path ON
// operator before pair evaluation. Boolean short-circuiting and an empty hash
// bucket may decide that no pair needs the residual value, but PostgreSQL has
// already resolved its operator by then. Runtime-typed relations approximate
// that static step from every live domain on each operand, without retaining
// source text or allocating per execution.
//
// Comparisons already covered by hash equijoin keys (keyCovered) are validated
// in a single pass during hashStageRow build+probe instead of rescanning both
// spools upfront. If a later non-key comparison fails here, any skipped earlier
// key-covered comparisons are checked before returning so authored first-error
// precedence stays identical.
func (j *statementRelationJoin) validateStageComparisonDomains(
	stage *relationJoinStage,
	left, right *relationSpool,
	cancel *CancelFlag,
) error {
	skipKeyCovered := len(stage.keys) != 0
	for at := range stage.comparisons {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return err
		}
		comparison := &stage.comparisons[at]
		if skipKeyCovered && comparison.keyCovered {
			continue
		}
		if err := j.validateSingleStageComparison(
			stage, comparison, left, right, cancel,
		); err != nil {
			if skipKeyCovered {
				for prev := 0; prev < at; prev++ {
					earlier := &stage.comparisons[prev]
					if !earlier.keyCovered {
						continue
					}
					if earlierErr := j.validateSingleStageComparison(
						stage, earlier, left, right, cancel,
					); earlierErr != nil {
						return earlierErr
					}
				}
			}
			return err
		}
	}
	return cancellationError(cancel)
}

func (j *statementRelationJoin) validateSingleStageComparison(
	stage *relationJoinStage,
	comparison *relationJoinComparison,
	left, right *relationSpool,
	cancel *CancelFlag,
) error {
	leftKinds, leftCount, err := j.stagePathKinds(
		stage, comparison.left, left, right, -1, cancel,
	)
	if err != nil {
		return err
	}
	rightKinds, rightCount, err := j.stagePathKinds(
		stage, comparison.right, left, right, -1, cancel,
	)
	if err != nil {
		return err
	}
	for l := 0; l < leftCount; l++ {
		lk := leftKinds[l]
		for r := 0; r < rightCount; r++ {
			rk := rightKinds[r]
			if lk == rk && lk != kindContainer {
				continue
			}
			if _, err := compareSQLPathScalars(
				comparison.pos,
				scalar{kind: lk}, comparison.op,
				scalar{kind: rk},
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateLateralStageComparisonDomains is the APPLY counterpart of
// validateStageComparisonDomains. Each materialized right relation belongs to
// exactly one left row, so combining domains across different APPLY
// invocations could invent comparisons PostgreSQL never evaluates. Authored
// comparison order remains outermost, matching analysis-time operator
// resolution; rows only supply the runtime domains for that comparison.
func (j *statementRelationJoin) validateLateralStageComparisonDomains(
	stage *relationJoinStage,
	left *relationSpool,
	rights []relationSpool,
	cancel *CancelFlag,
) error {
	for at := range stage.comparisons {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return err
		}
		comparison := &stage.comparisons[at]
		for lrow := 0; lrow < left.rows; lrow++ {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				return err
			}
			if lrow >= len(rights) {
				return fmt.Errorf("query: LATERAL right relation is missing")
			}
			right := &rights[lrow]
			leftKinds, leftCount, err := j.stagePathKinds(
				stage, comparison.left, left, right, lrow, cancel,
			)
			if err != nil {
				return err
			}
			rightKinds, rightCount, err := j.stagePathKinds(
				stage, comparison.right, left, right, lrow, cancel,
			)
			if err != nil {
				return err
			}
			for l := 0; l < leftCount; l++ {
				for r := 0; r < rightCount; r++ {
					if _, err := compareSQLPathScalars(
						comparison.pos,
						scalar{kind: leftKinds[l]}, comparison.op,
						scalar{kind: rightKinds[r]},
					); err != nil {
						return err
					}
				}
			}
		}
	}
	return cancellationError(cancel)
}

func (j *statementRelationJoin) stagePathKinds(
	stage *relationJoinStage,
	path *sqlast.PathExpr,
	left, right *relationSpool,
	leftRow int,
	cancel *CancelFlag,
) ([4]scalarKind, int, error) {
	var kinds [4]scalarKind
	prepared := j.preparedPath(path)
	if prepared.column < 0 {
		return kinds, 0, fmt.Errorf("query: ON path is not prepared")
	}
	spool := left
	if path.MergedUsing == 0 && prepared.source == stage.index {
		prepared.column -= j.sources[stage.index].offset
		spool = right
	}
	lo, hi := 0, spool.rows
	if spool == left && leftRow >= 0 {
		if leftRow >= spool.rows {
			return kinds, 0, fmt.Errorf("query: LATERAL left row is out of range")
		}
		lo, hi = leftRow, leftRow+1
	}
	count := 0
	var seenMask uint8
	if prepared.root && prepared.column < len(spool.columns) {
		col := spool.columns[prepared.column].cells
		owner := spool.colOwner(prepared.column)
		for row := lo; row < hi; row++ {
			if err := cancellationCheckpoint(cancel, row-lo); err != nil {
				return kinds, count, err
			}
			c := col[row]
			kind := c.kind()
			if c.flags&spoolFlagExternal != 0 {
				kind = owner.extScalars[c.rawOff].kind
			}
			if kind == kindNull {
				continue
			}
			bit := uint8(1) << kind
			if seenMask&bit == 0 {
				seenMask |= bit
				kinds[count] = kind
				count++
			}
		}
		return kinds, count, cancellationError(cancel)
	}
	for row := lo; row < hi; row++ {
		if err := cancellationCheckpoint(cancel, row-lo); err != nil {
			return kinds, count, err
		}
		j.leftText = j.leftText[:0]
		value, err := relationJoinPathScalar(
			spool, row, prepared, &j.leftText,
		)
		if err != nil {
			return kinds, count, err
		}
		if value.kind == kindNull {
			continue
		}
		bit := uint8(1) << value.kind
		if seenMask&bit == 0 {
			seenMask |= bit
			kinds[count] = value.kind
			count++
		}
	}
	return kinds, count, cancellationError(cancel)
}

func (j *statementRelationJoin) hashStageRow(
	stage *relationJoinStage,
	left, right *relationSpool,
	row int,
	fromRight bool,
	build bool,
) (uint64, bool, error) {
	hash := uint64(0x9e3779b97f4a7c15)
	known := true
	for i := range stage.keys {
		path := stage.keys[i].right
		spool := right
		if !fromRight {
			path = stage.keys[i].left
			spool = left
		}
		j.rightText = j.rightText[:0]
		value, err := relationJoinPathScalar(spool, row, path, &j.rightText)
		if err != nil {
			return 0, false, err
		}
		if value.kind == kindNull {
			known = false
			continue
		}
		if build {
			j.keyKinds[i] |= uint8(1) << value.kind
		} else if err := validateRelationJoinKeyDomains(
			stage.keyPositions[i], stage.keyReversed[i],
			j.keyKinds[i], value, fromRight,
		); err != nil {
			return 0, false, err
		}
		part := hashJoinValue(j.seed, value)
		hash ^= bits.RotateLeft64(part+uint64(i)*0x517cc1b727220a95, (i*17+11)&63)
		hash *= 0x9ddfea08eb382d69
	}
	return hash, known, nil
}

func validateRelationJoinKeyDomains(
	operatorPos int,
	reversed bool,
	buildKinds uint8,
	probe scalar,
	probeRight bool,
) error {
	if buildKinds == 0 || (probe.kind != kindContainer && buildKinds == uint8(1)<<probe.kind) {
		return nil
	}
	for kind := kindBool; kind <= kindContainer; kind++ {
		if buildKinds&(uint8(1)<<kind) == 0 {
			continue
		}
		built := scalar{kind: kind}
		left, right := probe, built
		if probeRight {
			left, right = built, probe
		}
		if reversed {
			left, right = right, left
		}
		if _, err := compareSQLPathScalars(
			operatorPos, left, Eq, right,
		); err != nil {
			return err
		}
	}
	return nil
}
