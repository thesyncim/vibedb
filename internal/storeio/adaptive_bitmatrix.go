// Package storeio includes AdaptiveBitMatrix, a mid-scan self-reordering
// conjunctive predicate evaluator operating on 64-row uint64 survivor words.
//
// Features:
//   - Zero-touch word skip: when a 64-row survivor word becomes 0, all remaining
//     columns for that block are skipped without touching their cache lines.
//   - Dynamic dense-to-sparse switch: when popcount(mask) <= BMSparseThreshold,
//     remaining predicates point-probe only surviving rows via TrailingZeros64.
//   - Mid-scan Eddy micro-adaptivity: fixed-point EWMA pass-rate tracking per
//     4,096-row morsel reorders predicates toward lowest selectivity mid-query.
//
// Zero background goroutines, zero unsafe, and zero CGO are used. Warm calls
// reusing caller-owned dst and AdaptiveBMScratch perform 0 B/op, 0 allocs/op.
package storeio

import (
	"errors"
	"fmt"
	"math/bits"
)

const (
	// BMMaxPreds caps conjunctive predicates in one AdaptiveBitMatrix filter.
	BMMaxPreds = 16
	// BMSparseThreshold switches a 64-row word from dense eval to sparse probes.
	BMSparseThreshold = 4
	// BMMorselWords is the number of 64-row words per Eddy reorder window (4,096 rows).
	BMMorselWords = 64

	bmRateScale = 65536
	bmEWMAAlpha = 16384 // 0.25 old + 0.75 new for fast regime-flip adaptation
)

// BMPredOp identifies one scalar comparison operator.
type BMPredOp uint8

const (
	BMPredEq BMPredOp = iota
	BMPredNe
	BMPredLt
	BMPredLe
	BMPredGt
	BMPredGe
	BMPredBetween
	BMPredInMask // bit (val & 63) for non-negative values < 64
)

// BMPred describes one single-column conjunctive predicate.
type BMPred struct {
	Col  int
	Op   BMPredOp
	Lo   int64
	Hi   int64
	Mask uint64 // used by BMPredInMask
}

// BMColumn describes one immutable int64 column and optional LSB-first validity
// bitmap (bit 1 = non-NULL, bit 0 = NULL; nil means all rows are non-NULL).
type BMColumn struct {
	Vals  []int64
	Valid []uint64
}

// BMStats records pruning, dispatch, and adaptivity counters for one scan.
type BMStats struct {
	WordsTotal     int
	WordsSkipped   int
	DenseWordEvals int
	SparseProbes   int
	RowsEvaluated  int64
	Reorders       int
	FinalOrder     [BMMaxPreds]int
	NumPreds       int
}

// AdaptiveBMScratch holds single-consumer caller-owned EWMA and ordering state.
type AdaptiveBMScratch struct {
	order   [BMMaxPreds]int
	ewma    [BMMaxPreds]uint32
	inBits  [BMMaxPreds]uint64
	outBits [BMMaxPreds]uint64
}

// ErrBMInvalid reports invalid predicate definitions or mismatched column lengths.
var ErrBMInvalid = errors.New("storeio: invalid adaptive bitmatrix input")

// FilterAdaptiveBitMatrix evaluates all predicates in preds conjunctively over
// rows, appending matching row indices to dst[:0]. Warm calls allocate 0 B/op.
func FilterAdaptiveBitMatrix(
	dst []uint32,
	rows int,
	cols []BMColumn,
	preds []BMPred,
	sc *AdaptiveBMScratch,
) ([]uint32, BMStats, error) {
	out, st, err := filterBitMatrix(dst, rows, cols, preds, sc, true, false)
	return out, st.BMStats, err
}

// CountAdaptiveBitMatrix returns the exact matching row count without writing
// a row-ID slice. Warm calls allocate 0 B/op.
func CountAdaptiveBitMatrix(
	rows int,
	cols []BMColumn,
	preds []BMPred,
	sc *AdaptiveBMScratch,
) (int64, BMStats, error) {
	_, st, err := filterBitMatrix(nil, rows, cols, preds, sc, true, true)
	return st.matchedCount, st.BMStats, err
}

// FilterStaticBitMatrix evaluates preds in their caller-supplied static order
// using the exact same 64-row word loop (used as a comparison baseline).
func FilterStaticBitMatrix(
	dst []uint32,
	rows int,
	cols []BMColumn,
	preds []BMPred,
) ([]uint32, BMStats, error) {
	var sc AdaptiveBMScratch
	out, st, err := filterBitMatrix(dst, rows, cols, preds, &sc, false, false)
	return out, st.BMStats, err
}

// CountStaticBitMatrix counts matching rows in static predicate order.
func CountStaticBitMatrix(
	rows int,
	cols []BMColumn,
	preds []BMPred,
) (int64, BMStats, error) {
	var sc AdaptiveBMScratch
	_, st, err := filterBitMatrix(nil, rows, cols, preds, &sc, false, true)
	return st.matchedCount, st.BMStats, err
}

type bmInternalStats struct {
	BMStats
	matchedCount int64
}

func validateBMInput(rows int, cols []BMColumn, preds []BMPred) error {
	if rows < 0 {
		return fmt.Errorf("%w: negative rows %d", ErrBMInvalid, rows)
	}
	if len(preds) > BMMaxPreds {
		return fmt.Errorf("%w: %d predicates exceeds max %d", ErrBMInvalid, len(preds), BMMaxPreds)
	}
	needWords := (rows + 63) >> 6
	for i, p := range preds {
		if p.Op > BMPredInMask {
			return fmt.Errorf("%w: pred %d unknown op %d", ErrBMInvalid, i, p.Op)
		}
		if p.Col < 0 || p.Col >= len(cols) {
			return fmt.Errorf("%w: pred %d col %d out of range", ErrBMInvalid, i, p.Col)
		}
		c := &cols[p.Col]
		if len(c.Vals) < rows || (c.Valid != nil && len(c.Valid) < needWords) {
			return fmt.Errorf("%w: col %d shorter than %d rows", ErrBMInvalid, p.Col, rows)
		}
	}
	return nil
}

func filterBitMatrix(
	dst []uint32,
	rows int,
	cols []BMColumn,
	preds []BMPred,
	sc *AdaptiveBMScratch,
	adaptive bool,
	countOnly bool,
) ([]uint32, bmInternalStats, error) {
	if sc == nil {
		return dst, bmInternalStats{}, fmt.Errorf("%w: nil scratch", ErrBMInvalid)
	}
	if err := validateBMInput(rows, cols, preds); err != nil {
		return dst, bmInternalStats{}, err
	}
	if !countOnly {
		dst = dst[:0]
	}
	var st bmInternalStats
	nPreds := len(preds)
	st.NumPreds = nPreds
	for i := range nPreds {
		sc.order[i] = i
		sc.ewma[i] = bmRateScale / 2
		sc.inBits[i] = 0
		sc.outBits[i] = 0
	}
	if rows == 0 {
		for i := range nPreds {
			st.FinalOrder[i] = sc.order[i]
		}
		return dst, st, nil
	}
	if nPreds == 0 {
		st.matchedCount = int64(rows)
		if !countOnly {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, st, nil
	}

	words := (rows + 63) >> 6
	st.WordsTotal = words
	morselCounter := 0
	var order [BMMaxPreds]int
	var inBits, outBits [BMMaxPreds]uint64
	for i := range nPreds {
		order[i] = i
	}

	for w := range words {
		base := w << 6
		chunk := min(64, rows-base)
		mask := ^uint64(0)
		pop := 64
		if chunk < 64 {
			mask = (uint64(1) << uint(chunk)) - 1
			pop = chunk
		}
		wordIdx := w

		for pos := range nPreds {
			if mask == 0 {
				st.WordsSkipped++
				break
			}
			pi := order[pos]
			pr := preds[pi]
			col := &cols[pr.Col]
			inCnt := pop

			// Apply validity bitmap first when present (NULL fails every predicate).
			if col.Valid != nil {
				mask &= col.Valid[wordIdx]
				pop = bits.OnesCount64(mask)
				if mask == 0 {
					if adaptive {
						inBits[pi] += uint64(inCnt)
					}
					st.WordsSkipped++
					break
				}
			}

			vals := col.Vals[base : base+chunk]
			if pop <= BMSparseThreshold {
				// Sparse point-probe: touch only surviving rows.
				rem := mask
				for rem != 0 {
					lane := bits.TrailingZeros64(rem)
					rem &= rem - 1
					st.SparseProbes++
					st.RowsEvaluated++
					if !evalBMPred(pr, vals[lane]) {
						mask &^= uint64(1) << uint(lane)
						pop--
					}
				}
			} else {
				// Dense 64-row word evaluation into survivor bitmap.
				st.DenseWordEvals++
				st.RowsEvaluated += int64(chunk)
				mask &= evalBMPredWord(pr, vals, chunk)
				pop = bits.OnesCount64(mask)
			}

			if adaptive {
				inBits[pi] += uint64(inCnt)
				outBits[pi] += uint64(pop)
			}
		}

		if mask != 0 {
			st.matchedCount += int64(pop)
			if !countOnly {
				for mask != 0 {
					lane := bits.TrailingZeros64(mask)
					mask &= mask - 1
					dst = append(dst, uint32(base+lane))
				}
			}
		}

		if adaptive {
			morselCounter++
			if morselCounter == BMMorselWords {
				morselCounter = 0
				sc.order = order
				sc.inBits = inBits
				sc.outBits = outBits
				if reorderPredsEWMA(sc, nPreds) {
					st.Reorders++
					order = sc.order
				}
				inBits = [BMMaxPreds]uint64{}
				outBits = [BMMaxPreds]uint64{}
			}
		}
	}

	sc.order = order
	for i := range nPreds {
		st.FinalOrder[i] = order[i]
	}
	return dst, st, nil
}

// reorderPredsEWMA updates per-predicate fixed-point EWMA pass rates and
// insertion-sorts sc.order ascending by expected selectivity. Returns true if
// any predicate changed position.
func reorderPredsEWMA(sc *AdaptiveBMScratch, nPreds int) bool {
	for pi := range nPreds {
		in := sc.inBits[pi]
		if in < 32 {
			sc.inBits[pi], sc.outBits[pi] = 0, 0
			continue
		}
		inst := uint32((sc.outBits[pi] * bmRateScale) / in)
		sc.ewma[pi] = uint32((uint64(sc.ewma[pi])*bmEWMAAlpha + uint64(inst)*(bmRateScale-bmEWMAAlpha)) >> 16)
		sc.inBits[pi], sc.outBits[pi] = 0, 0
	}
	changed := false
	for i := 1; i < nPreds; i++ {
		cur := sc.order[i]
		curRate := sc.ewma[cur]
		j := i - 1
		for j >= 0 && sc.ewma[sc.order[j]] > curRate {
			sc.order[j+1] = sc.order[j]
			j--
			changed = true
		}
		sc.order[j+1] = cur
	}
	return changed
}

func evalBMPredWord(pr BMPred, vals []int64, chunk int) uint64 {
	var hit uint64
	lo, hi := pr.Lo, pr.Hi
	switch pr.Op {
	case BMPredEq:
		for i := range chunk {
			if vals[i] == lo {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredNe:
		for i := range chunk {
			if vals[i] != lo {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredLt:
		for i := range chunk {
			if vals[i] < lo {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredLe:
		for i := range chunk {
			if vals[i] <= lo {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredGt:
		for i := range chunk {
			if vals[i] > lo {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredGe:
		for i := range chunk {
			if vals[i] >= lo {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredBetween:
		for i := range chunk {
			v := vals[i]
			if v >= lo && v <= hi {
				hit |= uint64(1) << uint(i)
			}
		}
	case BMPredInMask:
		m := pr.Mask
		for i := range chunk {
			v := vals[i]
			if v >= 0 && v < 64 && (m&(uint64(1)<<uint(v))) != 0 {
				hit |= uint64(1) << uint(i)
			}
		}
	}
	return hit
}

func evalBMPred(pr BMPred, v int64) bool {
	switch pr.Op {
	case BMPredEq:
		return v == pr.Lo
	case BMPredNe:
		return v != pr.Lo
	case BMPredLt:
		return v < pr.Lo
	case BMPredLe:
		return v <= pr.Lo
	case BMPredGt:
		return v > pr.Lo
	case BMPredGe:
		return v >= pr.Lo
	case BMPredBetween:
		return v >= pr.Lo && v <= pr.Hi
	case BMPredInMask:
		return v >= 0 && v < 64 && (pr.Mask&(uint64(1)<<uint(v))) != 0
	default:
		return false
	}
}
