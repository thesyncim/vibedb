package query

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	vcc2CBOHdrLen    = 24
	vcc2CBODirLen    = 20
	vcc2CBOMaxCols   = 64
	vcc2CBOKindInt64 = 1
	vcc2CBOKindStr   = 2

	vcc2CBOEncIntConst      uint8 = 0
	vcc2CBOEncIntFOR        uint8 = 1
	vcc2CBOEncIntAffine     uint8 = 2
	vcc2CBOEncStrRaw        uint8 = 10
	vcc2CBOEncStrDict       uint8 = 11
	vcc2CBOEncStrFDFromDict uint8 = 12
)

// ErrVCC2CBOInvalid is returned when a VCC2 frame fails validation or exceeds CBO limits.
var ErrVCC2CBOInvalid = errors.New("query: invalid VCC2 frame for CBO bridge")

// VCC2PredKind distinguishes equality vs range predicates for selectivity estimation.
type VCC2PredKind uint8

const (
	VCC2PredEq VCC2PredKind = iota + 1
	VCC2PredRange
)

// VCC2CBOPredicate describes one single-column filter predicate passed to the
// correlation-aware selectivity estimator.
type VCC2CBOPredicate struct {
	Col      int
	Kind     VCC2PredKind
	Sel      float64 // single-column selectivity estimate in [0, 1]
	HasRange bool    // optional explicit int64 range [LoInt, HiInt]
	LoInt    int64
	HiInt    int64
}

// VCC2CBOColMeta holds zero-ANALYZE storage metadata extracted directly from a
// VCC2 MST frame directory for one column.
type VCC2CBOColMeta struct {
	Kind       uint8
	Encoding   uint8
	Parent     int // -1 for root
	BitWidth   uint8
	DictCount  uint32
	ExcCount   uint32
	ExcRate    float64
	Mul        int64
	Div        uint32
	Bias       int64
	ResidualBW uint8
	ExactFD    bool
	NDV        uint64
}

// VCC2CBOModel is a fixed-size, pointer-free, zero-unsafe correlation & FD model
// extracted straight from a VCC2 frame's header/directory with zero ANALYZE scan.
type VCC2CBOModel struct {
	TableID   uint32
	Rows      uint64
	ColCount  int
	EdgeCount int
	Cols      [vcc2CBOMaxCols]VCC2CBOColMeta
	corrBuf   [vcc2CBOMaxCols]storeio.VCS1CorrEntry
	corrCount int
}

// CorrEntries returns the exported VCS1CorrEntry hints (always ordered ColA < ColB).
// Zero allocations.
func (m *VCC2CBOModel) CorrEntries() []storeio.VCS1CorrEntry {
	if m == nil {
		return nil
	}
	return m.corrBuf[:m.corrCount]
}

// ColumnMeta returns extracted metadata for col. Zero allocations.
func (m *VCC2CBOModel) ColumnMeta(col int) (VCC2CBOColMeta, bool) {
	if m == nil || col < 0 || col >= m.ColCount {
		return VCC2CBOColMeta{}, false
	}
	return m.Cols[col], true
}

// ExtractVCC2CBOModelInto validates vcc2Raw via storeio.OpenVCC2ViewInto and
// populates dst (plus optional fdOut with exact & approximate FD edges) with
// zero ANALYZE scan cost and zero heap allocations warm (when fdOut == nil or
// pre-sized).
func ExtractVCC2CBOModelInto(tableID uint32, vcc2Raw []byte, fdOut *FDGraph, dst *VCC2CBOModel) error {
	if dst == nil {
		return ErrVCC2CBOInvalid
	}
	var view storeio.VCC2View
	if err := storeio.OpenVCC2ViewInto(vcc2Raw, &view); err != nil {
		return err
	}
	colCount := view.ColCount()
	rows := uint64(view.Rows())
	if colCount <= 0 || colCount > vcc2CBOMaxCols {
		return ErrVCC2CBOInvalid
	}
	payload := vcc2Raw[vcc2CBOHdrLen:]

	*dst = VCC2CBOModel{
		TableID:  tableID,
		Rows:     rows,
		ColCount: colCount,
	}

	// Pass 1: extract per-column directory metadata & affine parameters.
	for c := range colCount {
		de := payload[c*vcc2CBODirLen : (c+1)*vcc2CBODirLen]
		kind := de[0]
		enc := de[1]
		parent := int(int8(de[2]))
		bw := de[3]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		dictN := binary.LittleEndian.Uint32(de[12:16])
		excN := binary.LittleEndian.Uint32(de[16:20])

		var excRate float64
		if rows > 0 && excN > 0 {
			excRate = float64(excN) / float64(rows)
			if excRate > 1 {
				excRate = 1
			}
		}
		cm := VCC2CBOColMeta{
			Kind:      kind,
			Encoding:  enc,
			Parent:    parent,
			BitWidth:  bw,
			DictCount: dictN,
			ExcCount:  excN,
			ExcRate:   excRate,
		}
		switch enc {
		case vcc2CBOEncIntConst:
			if rows > 0 {
				cm.NDV = 1
			}
		case vcc2CBOEncIntFOR:
			if bw >= 62 {
				cm.NDV = rows
			} else {
				est := uint64(1) << bw
				if rows > 0 && est > rows {
					est = rows
				}
				cm.NDV = est
			}
		case vcc2CBOEncIntAffine:
			if off+26 <= len(payload) && dLen >= 26 {
				cm.Div = binary.LittleEndian.Uint32(payload[off+2 : off+6])
				cm.Mul = int64(binary.LittleEndian.Uint64(payload[off+6 : off+14]))
				cm.Bias = int64(binary.LittleEndian.Uint64(payload[off+14 : off+22]))
			}
			cm.ResidualBW = bw
			cm.NDV = rows
		case vcc2CBOEncStrDict:
			cm.NDV = uint64(dictN)
		case vcc2CBOEncStrFDFromDict:
			cm.NDV = uint64(dictN)
			cm.ExactFD = excN == 0
		case vcc2CBOEncStrRaw:
			cm.NDV = rows
		}
		if parent >= 0 {
			dst.EdgeCount++
		}
		dst.Cols[c] = cm
	}

	// Pass 2: emit VCS1CorrEntry hints (always ColA < ColB) and FDGraph edges.
	corrN := 0
	for c := range colCount {
		cm := &dst.Cols[c]
		p := cm.Parent
		if p < 0 {
			continue
		}
		pm := &dst.Cols[p]
		colA, colB := uint32(p), uint32(c)
		pIsA := true
		if p > c {
			colA, colB = uint32(c), uint32(p)
			pIsA = false
		}
		ce := storeio.VCS1CorrEntry{
			ColA: colA,
			ColB: colB,
		}
		switch cm.Encoding {
		case vcc2CBOEncStrFDFromDict:
			ce.Flags = storeio.VCS1CorrFlagVFD1
			fdMilli := uint16(1000)
			if rows > 0 && cm.ExcCount > 0 {
				m := int64(math.Round(1000.0 * (1.0 - cm.ExcRate)))
				if m < 0 {
					m = 0
				} else if m > 1000 {
					m = 1000
				}
				fdMilli = uint16(m)
			}
			// Reverse FD bound (child -> parent) from NDV ratio.
			revMilli := uint16(0)
			if pm.NDV > 0 && cm.NDV > 0 {
				if cm.NDV >= pm.NDV {
					revMilli = 1000
				} else {
					revMilli = uint16((cm.NDV * 1000) / pm.NDV)
				}
			}
			if pIsA {
				ce.FDABMilli = fdMilli
				ce.FDBAMilli = revMilli
			} else {
				ce.FDBAMilli = fdMilli
				ce.FDABMilli = revMilli
			}
			ce.CorrMilli = int16(fdMilli)
			jndv := pm.NDV + uint64(cm.ExcCount)
			if rows > 0 && jndv > rows {
				jndv = rows
			}
			ce.JointNDV = jndv
			if fdOut != nil {
				exact := cm.ExcCount == 0
				fdOut.Edges = append(fdOut.Edges, FDEdge{
					TableID:  tableID,
					DetColID: uint32(p),
					DepColID: uint32(c),
					Exact:    exact,
					NullSafe: exact, // VCC2 columns are dense (no NULLs)
				})
			}

		case vcc2CBOEncIntAffine:
			ce.Flags = storeio.VCS1CorrFlagVCD1
			corrMag := int64(math.Round(1000.0 * (1.0 - cm.ExcRate) * (1.0 - float64(cm.ResidualBW)/64.0)))
			if corrMag < 0 {
				corrMag = 0
			} else if corrMag > 1000 {
				corrMag = 1000
			}
			if cm.Mul < 0 {
				ce.CorrMilli = int16(-corrMag)
			} else {
				ce.CorrMilli = int16(corrMag)
			}
			resCards := uint64(1)
			if cm.ResidualBW < 62 {
				resCards = uint64(1) << cm.ResidualBW
			}
			// If residual is near zero (exact/near-exact affine relation), mark FD strength.
			if cm.ResidualBW == 0 && cm.ExcCount == 0 {
				if pIsA {
					ce.FDABMilli = 1000
				} else {
					ce.FDBAMilli = 1000
				}
				if fdOut != nil {
					fdOut.Edges = append(fdOut.Edges, FDEdge{
						TableID:  tableID,
						DetColID: uint32(p),
						DepColID: uint32(c),
						Exact:    true,
						NullSafe: true,
					})
				}
			}
			jndv := pm.NDV
			if resCards > 1 && jndv <= math.MaxUint64/resCards {
				jndv *= resCards
			}
			if rows > 0 && jndv > rows {
				jndv = rows
			}
			ce.JointNDV = jndv
		}
		dst.corrBuf[corrN] = ce
		corrN++
	}
	dst.corrCount = corrN
	return nil
}

// FDChainDetermines reports whether detCol transitively determines depCol along
// the VCC2 MST parent chain, returning (true, hops, pExact) where pExact is the
// product of (1 - excRate) along every edge on the path. Zero allocations.
func (m *VCC2CBOModel) FDChainDetermines(detCol, depCol int) (ok bool, hops int, pExact float64) {
	if m == nil || detCol < 0 || detCol >= m.ColCount || depCol < 0 || depCol >= m.ColCount {
		return false, 0, 0
	}
	if detCol == depCol {
		return true, 0, 1.0
	}
	cur := depCol
	pExact = 1.0
	for step := range m.ColCount {
		cm := &m.Cols[cur]
		p := cm.Parent
		if p < 0 || cm.Encoding != vcc2CBOEncStrFDFromDict {
			return false, 0, 0
		}
		pExact *= (1.0 - cm.ExcRate)
		if p == detCol {
			return true, step + 1, pExact
		}
		cur = p
	}
	return false, 0, 0
}

// EstimateNaiveSelectivity computes the independence-assumption product ∏ sel[i].
func EstimateNaiveSelectivity(preds []VCC2CBOPredicate) float64 {
	if len(preds) == 0 {
		return 1.0
	}
	sel := 1.0
	for i := range preds {
		s := clampSel(preds[i].Sel)
		sel *= s
	}
	return sel
}

func clampSel(s float64) float64 {
	if math.IsNaN(s) || s < 0 {
		return 0
	}
	if s > 1 {
		return 1
	}
	return s
}

func affinePredictF64(x int64, mul int64, div uint32, bias int64) float64 {
	d := float64(div)
	if d <= 0 {
		d = 1
	}
	return (float64(x)*float64(mul))/d + float64(bias)
}

// EstimateConjunctiveSelectivity estimates the combined selectivity of preds
// honoring transitive VCC2 FD chains (exact & approximate with exception rates)
// and affine/rational correlated int64 edges. Zero heap allocations warm.
func (m *VCC2CBOModel) EstimateConjunctiveSelectivity(preds []VCC2CBOPredicate) float64 {
	if len(preds) == 0 {
		return 1.0
	}
	if m == nil || m.ColCount == 0 {
		return EstimateNaiveSelectivity(preds)
	}

	// Track which columns are constrained by preds using fixed stack arrays (0 allocs).
	var predOf [vcc2CBOMaxCols]int
	for i := range m.ColCount {
		predOf[i] = -1
	}
	for i := range preds {
		c := preds[i].Col
		if c >= 0 && c < m.ColCount {
			predOf[c] = i
		}
	}

	totalSel := 1.0
	for i := range preds {
		p := &preds[i]
		s := clampSel(p.Sel)
		c := p.Col
		if c < 0 || c >= m.ColCount {
			totalSel *= s
			continue
		}
		cm := &m.Cols[c]

		// Case 1: String FD chain (city -> state -> country -> tz, exact or approximate).
		// Walk upward to the closest constrained ancestor; accumulate exactness product.
		if cm.Encoding == vcc2CBOEncStrFDFromDict {
			folded := false
			cur := c
			pExact := 1.0
			for step := 0; step < m.ColCount; step++ {
				curM := &m.Cols[cur]
				par := curM.Parent
				if par < 0 || curM.Encoding != vcc2CBOEncStrFDFromDict {
					break
				}
				pExact *= (1.0 - curM.ExcRate)
				if pi := predOf[par]; pi >= 0 && preds[pi].Kind == VCC2PredEq {
					// Dependent column matches with probability pExact when determinant is pinned;
					// only the exception fraction (1 - pExact) narrows by s.
					pExc := 1.0 - pExact
					cond := pExact + pExc*s
					if cond < s {
						cond = s
					}
					totalSel *= cond
					folded = true
					break
				}
				cur = par
			}
			if folded {
				continue
			}
		}

		// Case 2: Affine / rational int64 edge (orderdate -> shipdate -> receiptdate, price -> total).
		if cm.Encoding == vcc2CBOEncIntAffine && cm.Parent >= 0 {
			if pi := predOf[cm.Parent]; pi >= 0 {
				pp := &preds[pi]
				cond := s
				if p.HasRange && pp.HasRange {
					// Project parent's [LoInt, HiInt] through Y = (mul*X)/div + bias + [0, 2^resBW - 1].
					y0 := affinePredictF64(pp.LoInt, cm.Mul, cm.Div, cm.Bias)
					y1 := affinePredictF64(pp.HiInt, cm.Mul, cm.Div, cm.Bias)
					predLo, predHi := y0, y1
					if predHi < predLo {
						predLo, predHi = predHi, predLo
					}
					var resSpan float64
					if cm.ResidualBW < 53 {
						resSpan = float64((uint64(1) << cm.ResidualBW) - 1)
					} else {
						resSpan = math.Ldexp(1, int(cm.ResidualBW))
					}
					predHi += resSpan

					// Compute overlap fraction of predicted child interval inside query's [LoInt, HiInt].
					qLo := float64(p.LoInt)
					qHi := float64(p.HiInt)
					predWidth := (predHi - predLo) + 1.0
					ovLo := math.Max(predLo, qLo)
					ovHi := math.Min(predHi, qHi)
					var ovFrac float64
					if ovHi >= ovLo && predWidth > 0 {
						ovFrac = ((ovHi - ovLo) + 1.0) / predWidth
						if ovFrac > 1.0 {
							ovFrac = 1.0
						}
					}
					cond = (1.0-cm.ExcRate)*ovFrac + cm.ExcRate*s
				} else {
					// Residual-tightness interpolation between perfect correlation (1.0) and independence (s).
					tight := 1.0 - float64(cm.ResidualBW)/64.0
					if tight < 0 {
						tight = 0
					}
					alpha := tight * tight * (1.0 - cm.ExcRate)
					cond = alpha + (1.0-alpha)*s
				}
				if cond < 0 {
					cond = 0
				} else if cond > 1 {
					cond = 1
				}
				totalSel *= cond
				continue
			}
		}

		// Independent root or unconstrained parent.
		totalSel *= s
	}
	return clampSel(totalSel)
}
