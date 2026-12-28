package exprjit

import (
	"fmt"
	"math"
	"math/bits"
)

// JSONBPredicateKind selects the JSONB or shredded-column predicate compiled
// by BuildIndexedJSONBProgram (and optionally fused into BuildTINBM25TopKProgram).
type JSONBPredicateKind uint8

const (
	// JSONBPredBitsetAll matches rows present in every listed bitset slot (@> / ?&).
	JSONBPredBitsetAll JSONBPredicateKind = iota
	// JSONBPredBitsetAny matches rows present in at least one listed bitset slot (?|).
	JSONBPredBitsetAny
	// JSONBPredBitsetSlot matches rows present in Slots[0] (?).
	JSONBPredBitsetSlot
	// JSONBPredIntEq matches Col == IntVal.
	JSONBPredIntEq
	// JSONBPredIntRange matches Col BETWEEN IntLo AND IntHi.
	JSONBPredIntRange
	// JSONBPredF64Range matches F64Col BETWEEN F64Lo AND F64Hi.
	JSONBPredF64Range
	// JSONBPredPrefixEq matches 8-byte BE string prefix Col == EncodePrefixBE(PrefixVal).
	JSONBPredPrefixEq
	// JSONBPredPrefixLt matches 8-byte BE string prefix Col < EncodePrefixBE(PrefixVal).
	JSONBPredPrefixLt
)

// JSONBPredicate describes one predicate fused into a verified exprjit Program.
type JSONBPredicate struct {
	Slots     []uint8 // posting bitset slots (0..MaxBitsets-1) for Bitset* kinds
	PrefixVal string
	IntVal    int64
	IntLo     int64
	IntHi     int64
	F64Lo     float64
	F64Hi     float64
	Kind      JSONBPredicateKind
	Col       uint8 // column index (0..MaxCols-1) for shredded/extracted predicates
	Negate    bool  // wrap predicate result in SQL 3VL NOT
}

// IndexedJSONBSpec describes a fused multi-bitset JSONB query and its sink.
type IndexedJSONBSpec struct {
	Predicates []JSONBPredicate
	NumCols    int
	ValueCol   int      // int64 value column for SinkSumI64 / SinkHashGroupSum (-1 if unused)
	GroupCol   int      // int64 group column for SinkHashGroupSum (-1 if unused)
	DocIDCol   uint8    // int64 doc/row ID column probed against EvalInput.Bitsets
	Sink       SinkKind // SinkCount, SinkFilterIndices, SinkFilterBitmask, SinkSumI64, SinkHashGroupSum
}

// BM25TermSpec describes one inverted-index term fused into a BM25 Top-K program.
type BM25TermSpec struct {
	Slot  uint8   // posting bitset slot (0..MaxBitsets-1)
	TFCol uint8   // float64 term-frequency column (0..MaxCols-1)
	IDF   float64 // precomputed inverse document frequency baked as OpF64Const
}

// BM25TopKSpec describes a hybrid TIN/PGFTS BM25 scoring and Top-K program.
type BM25TopKSpec struct {
	NumCols   int
	DocIDCol  uint8            // int64 doc/row ID column probed against term Bitsets
	DocLenCol uint8            // float64 document-length column
	Terms     []BM25TermSpec   // 1..MaxBitsets terms
	K1        float64          // BM25 term-frequency saturation parameter (> 0)
	B         float64          // BM25 length normalization parameter ([0, 1])
	AvgDL     float64          // average document length (> 0)
	Filter    []JSONBPredicate // optional hybrid SQL WHERE / JSONB predicates (ANDed)
}

type dagBuilder struct {
	nodes    []Node
	numCols  int
	docIDIdx int32
}

func newDAGBuilder(numCols int, docIDCol uint8) (*dagBuilder, error) {
	if numCols <= 0 || numCols > MaxCols {
		return nil, fmt.Errorf("%w: NumCols %d out of [1,%d]", ErrInvalidIR, numCols, MaxCols)
	}
	if int(docIDCol) >= numCols {
		return nil, fmt.Errorf("%w: DocIDCol %d >= NumCols %d", ErrInvalidIR, docIDCol, numCols)
	}
	return &dagBuilder{
		nodes:    make([]Node, 0, 32),
		numCols:  numCols,
		docIDIdx: -1,
	}, nil
}

func (b *dagBuilder) add(n Node) (int32, error) {
	if len(b.nodes) >= MaxOps {
		return -1, fmt.Errorf("%w: expression exceeds MaxOps (%d)", ErrInvalidIR, MaxOps)
	}
	idx := int32(len(b.nodes))
	b.nodes = append(b.nodes, n)
	return idx, nil
}

func (b *dagBuilder) docID(col uint8) (int32, error) {
	if b.docIDIdx >= 0 {
		return b.docIDIdx, nil
	}
	idx, err := b.add(ColRef(col))
	if err != nil {
		return -1, err
	}
	b.docIDIdx = idx
	return idx, nil
}

func (b *dagBuilder) emitPredicate(pred JSONBPredicate, docIDCol uint8) (int32, error) {
	var root int32 = -1
	switch pred.Kind {
	case JSONBPredBitsetSlot:
		if len(pred.Slots) != 1 {
			return -1, fmt.Errorf("%w: JSONBPredBitsetSlot requires exactly 1 slot, got %d", ErrInvalidIR, len(pred.Slots))
		}
		if int(pred.Slots[0]) >= MaxBitsets {
			return -1, fmt.Errorf("%w: bitset slot %d out of [0,%d)", ErrInvalidIR, pred.Slots[0], MaxBitsets)
		}
		id, err := b.docID(docIDCol)
		if err != nil {
			return -1, err
		}
		root, err = b.add(BitsetSlot(pred.Slots[0], id))
		if err != nil {
			return -1, err
		}
	case JSONBPredBitsetAll, JSONBPredBitsetAny:
		if len(pred.Slots) == 0 {
			return -1, fmt.Errorf("%w: empty bitset slot list", ErrInvalidIR)
		}
		id, err := b.docID(docIDCol)
		if err != nil {
			return -1, err
		}
		combine := OpAnd
		if pred.Kind == JSONBPredBitsetAny {
			combine = OpOr
		}
		for _, s := range pred.Slots {
			if int(s) >= MaxBitsets {
				return -1, fmt.Errorf("%w: bitset slot %d out of [0,%d)", ErrInvalidIR, s, MaxBitsets)
			}
			probe, err := b.add(BitsetSlot(s, id))
			if err != nil {
				return -1, err
			}
			if root < 0 {
				root = probe
			} else {
				root, err = b.add(Binary(combine, root, probe))
				if err != nil {
					return -1, err
				}
			}
		}
	case JSONBPredIntEq:
		if int(pred.Col) >= b.numCols {
			return -1, fmt.Errorf("%w: Col %d >= NumCols %d", ErrInvalidIR, pred.Col, b.numCols)
		}
		col, err := b.add(ColRef(pred.Col))
		if err != nil {
			return -1, err
		}
		lit, err := b.add(ConstI64(pred.IntVal))
		if err != nil {
			return -1, err
		}
		root, err = b.add(Binary(OpEq, col, lit))
		if err != nil {
			return -1, err
		}
	case JSONBPredIntRange:
		if int(pred.Col) >= b.numCols {
			return -1, fmt.Errorf("%w: Col %d >= NumCols %d", ErrInvalidIR, pred.Col, b.numCols)
		}
		col, err := b.add(ColRef(pred.Col))
		if err != nil {
			return -1, err
		}
		lo, err := b.add(ConstI64(pred.IntLo))
		if err != nil {
			return -1, err
		}
		hi, err := b.add(ConstI64(pred.IntHi))
		if err != nil {
			return -1, err
		}
		root, err = b.add(Ternary(OpBetween, col, lo, hi))
		if err != nil {
			return -1, err
		}
	case JSONBPredF64Range:
		if int(pred.Col) >= b.numCols {
			return -1, fmt.Errorf("%w: Col %d >= NumCols %d", ErrInvalidIR, pred.Col, b.numCols)
		}
		col, err := b.add(F64ColRef(pred.Col))
		if err != nil {
			return -1, err
		}
		lo, err := b.add(F64Const(pred.F64Lo))
		if err != nil {
			return -1, err
		}
		hi, err := b.add(F64Const(pred.F64Hi))
		if err != nil {
			return -1, err
		}
		root, err = b.add(Ternary(OpF64Between, col, lo, hi))
		if err != nil {
			return -1, err
		}
	case JSONBPredPrefixEq, JSONBPredPrefixLt:
		if int(pred.Col) >= b.numCols {
			return -1, fmt.Errorf("%w: Col %d >= NumCols %d", ErrInvalidIR, pred.Col, b.numCols)
		}
		col, err := b.add(ColRef(pred.Col))
		if err != nil {
			return -1, err
		}
		lit, err := b.add(ConstI64(EncodePrefixBE(pred.PrefixVal)))
		if err != nil {
			return -1, err
		}
		op := OpPrefixEq
		if pred.Kind == JSONBPredPrefixLt {
			op = OpPrefixLt
		}
		root, err = b.add(Binary(op, col, lit))
		if err != nil {
			return -1, err
		}
	default:
		return -1, fmt.Errorf("%w: unknown JSONB predicate kind %d", ErrInvalidIR, pred.Kind)
	}

	if pred.Negate {
		var err error
		root, err = b.add(Unary(OpNot, root))
		if err != nil {
			return -1, err
		}
	}
	return root, nil
}

// BuildIndexedJSONBProgram compiles arbitrary multi-bitset JSONB containment/key
// predicates (@>, ?, ?&, ?|), NOT, and fused shredded int64/float64/8-byte
// string prefix filters into one verified Program ready for native ARM64, AMD64,
// RV64, or fallback execution.
func BuildIndexedJSONBProgram(spec IndexedJSONBSpec) (*Program, error) {
	switch spec.Sink {
	case SinkCount, SinkFilterIndices, SinkFilterBitmask, SinkSumI64, SinkHashGroupSum:
	default:
		return nil, fmt.Errorf("%w: unsupported indexed JSONB sink %d", ErrInvalidIR, spec.Sink)
	}
	b, err := newDAGBuilder(spec.NumCols, spec.DocIDCol)
	if err != nil {
		return nil, err
	}
	var filt int32 = -1
	for _, pred := range spec.Predicates {
		node, err := b.emitPredicate(pred, spec.DocIDCol)
		if err != nil {
			return nil, err
		}
		if filt < 0 {
			filt = node
		} else {
			filt, err = b.add(Binary(OpAnd, filt, node))
			if err != nil {
				return nil, err
			}
		}
	}
	valNode := int32(-1)
	if spec.Sink == SinkSumI64 || spec.Sink == SinkHashGroupSum {
		if spec.ValueCol < 0 || spec.ValueCol >= spec.NumCols {
			return nil, fmt.Errorf("%w: ValueCol %d out of [0,%d)", ErrInvalidIR, spec.ValueCol, spec.NumCols)
		}
		valNode, err = b.add(ColRef(uint8(spec.ValueCol)))
		if err != nil {
			return nil, err
		}
	}
	if len(b.nodes) == 0 {
		// Ensure valid non-empty DAG even when zero predicates and SinkCount/Filter*.
		c0, err := b.add(ConstI64(0))
		if err != nil {
			return nil, err
		}
		filt, err = b.add(Binary(OpEq, c0, c0))
		if err != nil {
			return nil, err
		}
	}
	grpCol := -1
	if spec.Sink == SinkHashGroupSum {
		if spec.GroupCol < 0 || spec.GroupCol >= spec.NumCols {
			return nil, fmt.Errorf("%w: GroupCol %d out of [0,%d)", ErrInvalidIR, spec.GroupCol, spec.NumCols)
		}
		grpCol = spec.GroupCol
	}
	p := &Program{
		Nodes:      b.nodes,
		NumCols:    spec.NumCols,
		FilterNode: int(filt),
		ValueNode:  int(valNode),
		GroupCol:   grpCol,
		Sink:       spec.Sink,
	}
	if _, err := VerifyIR(p); err != nil {
		return nil, err
	}
	return p, nil
}

// BuildTINBM25TopKProgram builds a verified BM25 Top-K scoring program that
// bakes per-term idf_i*(k1+1), k1*(1-b), and (k1*b)/avgDL as compile-time
// OpF64Const immediates, probes posting bitsets via OpBitsetSlot, fuses
// optional hybrid SQL/JSONB WHERE filters, and emits Top-K (rowID, score)
// pairs through SinkTopKF64 at 0 B/op, 0 allocs/op warm.
func BuildTINBM25TopKProgram(spec BM25TopKSpec) (*Program, error) {
	if len(spec.Terms) == 0 || len(spec.Terms) > MaxBitsets {
		return nil, fmt.Errorf("%w: BM25 term count %d out of [1,%d]", ErrInvalidIR, len(spec.Terms), MaxBitsets)
	}
	if spec.K1 <= 0 || math.IsNaN(spec.K1) || math.IsInf(spec.K1, 0) {
		return nil, fmt.Errorf("%w: BM25 K1 %g must be positive finite", ErrInvalidIR, spec.K1)
	}
	if spec.B < 0 || spec.B > 1 || math.IsNaN(spec.B) {
		return nil, fmt.Errorf("%w: BM25 B %g out of [0,1]", ErrInvalidIR, spec.B)
	}
	if spec.AvgDL <= 0 || math.IsNaN(spec.AvgDL) || math.IsInf(spec.AvgDL, 0) {
		return nil, fmt.Errorf("%w: BM25 AvgDL %g must be positive finite", ErrInvalidIR, spec.AvgDL)
	}
	b, err := newDAGBuilder(spec.NumCols, spec.DocIDCol)
	if err != nil {
		return nil, err
	}
	if int(spec.DocLenCol) >= spec.NumCols {
		return nil, fmt.Errorf("%w: DocLenCol %d >= NumCols %d", ErrInvalidIR, spec.DocLenCol, spec.NumCols)
	}

	idNode, err := b.docID(spec.DocIDCol)
	if err != nil {
		return nil, err
	}
	dlCol, err := b.add(F64ColRef(spec.DocLenCol))
	if err != nil {
		return nil, err
	}
	cBase, err := b.add(F64Const(spec.K1 * (1.0 - spec.B)))
	if err != nil {
		return nil, err
	}
	cSlope, err := b.add(F64Const((spec.K1 * spec.B) / spec.AvgDL))
	if err != nil {
		return nil, err
	}
	dlScaled, err := b.add(Binary(OpF64Mul, cSlope, dlCol))
	if err != nil {
		return nil, err
	}
	lenNorm, err := b.add(Binary(OpF64Add, cBase, dlScaled))
	if err != nil {
		return nil, err
	}
	zeroF, err := b.add(F64Const(0.0))
	if err != nil {
		return nil, err
	}

	var anyTerm int32 = -1
	var score int32 = -1
	k1Plus1 := spec.K1 + 1.0
	for _, term := range spec.Terms {
		if int(term.Slot) >= MaxBitsets {
			return nil, fmt.Errorf("%w: term bitset slot %d out of [0,%d)", ErrInvalidIR, term.Slot, MaxBitsets)
		}
		if int(term.TFCol) >= spec.NumCols {
			return nil, fmt.Errorf("%w: term TFCol %d >= NumCols %d", ErrInvalidIR, term.TFCol, spec.NumCols)
		}
		if term.IDF < 0 || math.IsNaN(term.IDF) || math.IsInf(term.IDF, 0) {
			return nil, fmt.Errorf("%w: term IDF %g must be non-negative finite", ErrInvalidIR, term.IDF)
		}
		inPost, err := b.add(BitsetSlot(term.Slot, idNode))
		if err != nil {
			return nil, err
		}
		if anyTerm < 0 {
			anyTerm = inPost
		} else {
			anyTerm, err = b.add(Binary(OpOr, anyTerm, inPost))
			if err != nil {
				return nil, err
			}
		}
		tf, err := b.add(F64ColRef(term.TFCol))
		if err != nil {
			return nil, err
		}
		w, err := b.add(F64Const(term.IDF * k1Plus1))
		if err != nil {
			return nil, err
		}
		num, err := b.add(Binary(OpF64Mul, w, tf))
		if err != nil {
			return nil, err
		}
		den, err := b.add(Binary(OpF64Add, tf, lenNorm))
		if err != nil {
			return nil, err
		}
		ratio, err := b.add(Binary(OpF64Div, num, den))
		if err != nil {
			return nil, err
		}
		contrib, err := b.add(Ternary(OpF64Select, inPost, ratio, zeroF))
		if err != nil {
			return nil, err
		}
		if score < 0 {
			score = contrib
		} else {
			score, err = b.add(Binary(OpF64Add, score, contrib))
			if err != nil {
				return nil, err
			}
		}
	}

	filt := anyTerm
	for _, pred := range spec.Filter {
		pn, err := b.emitPredicate(pred, spec.DocIDCol)
		if err != nil {
			return nil, err
		}
		filt, err = b.add(Binary(OpAnd, filt, pn))
		if err != nil {
			return nil, err
		}
	}

	p := &Program{
		Nodes:      b.nodes,
		NumCols:    spec.NumCols,
		FilterNode: int(filt),
		ValueNode:  int(score),
		Sink:       SinkTopKF64,
	}
	if _, err := VerifyIR(p); err != nil {
		return nil, err
	}
	return p, nil
}

// topKF64Insert maintains an inline min-heap of the highest-scoring Top-K rows
// in in.OutTopKIdx/in.OutTopKScore (root 0 = worst retained entry; exact ties
// break deterministically on lowest rowID). NaN scores are ignored. Zero allocs.
func (in *EvalInput) topKF64Insert(res *EvalResult, rowID int32, score float64) {
	k := in.TopK
	if k <= 0 || math.IsNaN(score) {
		return
	}
	idxs := in.OutTopKIdx
	scores := in.OutTopKScore
	n := int(res.Count)
	if n < k {
		idxs[n] = rowID
		scores[n] = score
		// Sift up while child is worse than parent.
		i := n
		for i > 0 {
			parent := (i - 1) >> 1
			ps, pi := scores[parent], idxs[parent]
			if score < ps || (score == ps && rowID > pi) {
				scores[i], idxs[i] = ps, pi
				scores[parent], idxs[parent] = score, rowID
				i = parent
			} else {
				break
			}
		}
		res.Count = uint64(n + 1)
		return
	}
	rootScore := scores[0]
	rootIdx := idxs[0]
	if !(score > rootScore || (score == rootScore && rowID < rootIdx)) {
		return
	}
	idxs[0] = rowID
	scores[0] = score
	// Sift down to keep the worst entry at root 0.
	i := 0
	for {
		left := (i << 1) + 1
		if left >= k {
			break
		}
		worst := left
		ws, wi := scores[left], idxs[left]
		right := left + 1
		if right < k {
			rs, ri := scores[right], idxs[right]
			if rs < ws || (rs == ws && ri > wi) {
				worst = right
				ws, wi = rs, ri
			}
		}
		if ws < score || (ws == score && wi > rowID) {
			scores[i], idxs[i] = ws, wi
			scores[worst], idxs[worst] = score, rowID
			i = worst
		} else {
			break
		}
	}
}

// SortTopKF64Desc sorts parallel Top-K slices in descending score order with
// deterministic tie-breaking on lowest row index. Zero allocations.
func SortTopKF64Desc(idx []int32, scores []float64) {
	n := len(idx)
	if len(scores) < n {
		n = len(scores)
	}
	for i := 1; i < n; i++ {
		ki := idx[i]
		ks := scores[i]
		j := i - 1
		for j >= 0 && (scores[j] < ks || (scores[j] == ks && idx[j] > ki)) {
			idx[j+1] = idx[j]
			scores[j+1] = scores[j]
			j--
		}
		idx[j+1] = ki
		scores[j+1] = ks
	}
}

// evalTopKF64Fast evaluates SinkTopKF64 programs by computing the filter-node
// dependency cone first and skipping all value-scoring work (including BM25
// divisions) for every non-matching row. Zero allocations warm.
func (p *Program) evalTopKF64Fast(in *EvalInput, res *EvalResult) error {
	if err := p.CheckBounds(in); err != nil {
		return err
	}
	if res == nil {
		return ErrBounds
	}
	if in.RowCount == 0 || in.TopK <= 0 {
		return nil
	}
	if p.tryEvalBM25TopKNoNull(in, res) {
		return nil
	}
	nodes := p.Nodes
	filtIdx := p.FilterNode
	valIdx := p.ValueNode
	if filtIdx < 0 {
		return EvalInterpreted(p, in, res)
	}

	// Partition DAG into filter cone (evaluated first) and value-only nodes
	// (skipped completely whenever FilterNode evaluates false or NULL).
	var inFilt [MaxOps]bool
	var filtOrder [MaxOps]int
	var valOrder [MaxOps]int
	inFilt[filtIdx] = true
	for i := filtIdx; i >= 0; i-- {
		if !inFilt[i] {
			continue
		}
		n := &nodes[i]
		if n.A >= 0 {
			inFilt[n.A] = true
		}
		if n.B >= 0 {
			inFilt[n.B] = true
		}
		if n.C >= 0 {
			inFilt[n.C] = true
		}
	}
	nf, nv := 0, 0
	for i := range nodes {
		if inFilt[i] {
			filtOrder[nf] = i
			nf++
		} else {
			valOrder[nv] = i
			nv++
		}
	}

	var slotBits [MaxBitsets]uint64
	for s := range MaxBitsets {
		if in.BitsetSlotsBits[s] > 0 {
			slotBits[s] = in.BitsetSlotsBits[s]
		} else if len(in.Bitsets[s]) > 0 {
			slotBits[s] = uint64(len(in.Bitsets[s])) * 64
		}
	}
	bitsetBits := in.BitsetBits
	if bitsetBits == 0 && len(in.Bitset) > 0 {
		bitsetBits = uint64(len(in.Bitset)) * 64
	}

	var vals [MaxOps]int64
	var nulls [MaxOps]bool
	evalNode := func(i, r, wordIdx int, bitMask uint64) {
		n := &nodes[i]
		switch n.Op {
		case OpColRef:
			c := int(n.Col)
			vals[i] = in.Cols[c][r]
			nulls[i] = len(in.ColNulls[c]) > 0 && (in.ColNulls[c][wordIdx]&bitMask) != 0
		case OpConstI64:
			vals[i] = n.Imm
			nulls[i] = false
		case OpF64ColRef:
			c := int(n.Col)
			vals[i] = int64(math.Float64bits(in.F64Cols[c][r]))
			nulls[i] = len(in.ColNulls[c]) > 0 && (in.ColNulls[c][wordIdx]&bitMask) != 0
		case OpF64Const:
			vals[i] = n.Imm
			nulls[i] = false
		case OpBitsetSlot:
			s := int(n.Imm)
			k := uint64(vals[n.A])
			if k < slotBits[s] && ((in.Bitsets[s][k>>6]>>(k&63))&1) != 0 {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A]
		case OpBitsetLookup:
			k := uint64(vals[n.A])
			if k < bitsetBits && ((in.Bitset[k>>6]>>(k&63))&1) != 0 {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A]
		case OpAnd:
			aF := !nulls[n.A] && vals[n.A] == 0
			bF := !nulls[n.B] && vals[n.B] == 0
			if aF || bF {
				vals[i] = 0
				nulls[i] = false
			} else if nulls[n.A] || nulls[n.B] {
				vals[i] = 0
				nulls[i] = true
			} else {
				vals[i] = vals[n.A] & vals[n.B]
				nulls[i] = false
			}
		case OpOr:
			aT := !nulls[n.A] && vals[n.A] != 0
			bT := !nulls[n.B] && vals[n.B] != 0
			if aT || bT {
				vals[i] = 1
				nulls[i] = false
			} else if nulls[n.A] || nulls[n.B] {
				vals[i] = 0
				nulls[i] = true
			} else {
				vals[i] = 0
				nulls[i] = false
			}
		case OpNot:
			vals[i] = vals[n.A] ^ 1
			nulls[i] = nulls[n.A]
		case OpEq:
			if vals[n.A] == vals[n.B] {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpBetween:
			v := vals[n.A]
			if v >= vals[n.B] && v <= vals[n.C] {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A] || nulls[n.B] || nulls[n.C]
		case OpF64Between:
			a := math.Float64frombits(uint64(vals[n.A]))
			lo := math.Float64frombits(uint64(vals[n.B]))
			hi := math.Float64frombits(uint64(vals[n.C]))
			if a >= lo && a <= hi {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A] || nulls[n.B] || nulls[n.C]
		case OpPrefixEq:
			if uint64(vals[n.A]) == uint64(vals[n.B]) {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpPrefixLt:
			if uint64(vals[n.A]) < uint64(vals[n.B]) {
				vals[i] = 1
			} else {
				vals[i] = 0
			}
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpF64Add:
			vals[i] = int64(math.Float64bits(math.Float64frombits(uint64(vals[n.A])) + math.Float64frombits(uint64(vals[n.B]))))
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpF64Sub:
			vals[i] = int64(math.Float64bits(math.Float64frombits(uint64(vals[n.A])) - math.Float64frombits(uint64(vals[n.B]))))
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpF64Mul:
			vals[i] = int64(math.Float64bits(math.Float64frombits(uint64(vals[n.A])) * math.Float64frombits(uint64(vals[n.B]))))
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpF64Div:
			vals[i] = int64(math.Float64bits(math.Float64frombits(uint64(vals[n.A])) / math.Float64frombits(uint64(vals[n.B]))))
			nulls[i] = nulls[n.A] || nulls[n.B]
		case OpF64Select:
			if !nulls[n.A] && vals[n.A] != 0 {
				vals[i] = vals[n.B]
				nulls[i] = nulls[n.B]
			} else {
				vals[i] = vals[n.C]
				nulls[i] = nulls[n.C]
			}
		case OpF64Sqrt:
			vals[i] = int64(math.Float64bits(math.Sqrt(math.Float64frombits(uint64(vals[n.A])))))
			nulls[i] = nulls[n.A]
		case OpI64ToF64:
			vals[i] = int64(math.Float64bits(float64(vals[n.A])))
			nulls[i] = nulls[n.A]
		default:
			// Signal full interpreter fallback for rare ops inside SinkTopKF64.
			vals[i] = 0
			nulls[i] = true
		}
	}

	// Ensure every node in the DAG is handled by evalNode before entering the tight loop.
	for i := range nodes {
		switch nodes[i].Op {
		case OpColRef, OpConstI64, OpF64ColRef, OpF64Const, OpBitsetSlot, OpBitsetLookup,
			OpAnd, OpOr, OpNot, OpEq, OpBetween, OpF64Between, OpPrefixEq, OpPrefixLt,
			OpF64Add, OpF64Sub, OpF64Mul, OpF64Div, OpF64Select, OpF64Sqrt, OpI64ToF64:
		default:
			return EvalInterpreted(p, in, res)
		}
	}

	nRows := in.RowCount
	rowBase := int32(in.RowBase)
	for r := range nRows {
		wordIdx := r >> 6
		bitMask := uint64(1) << (uint(r) & 63)
		for k := range nf {
			evalNode(filtOrder[k], r, wordIdx, bitMask)
		}
		if nulls[filtIdx] || vals[filtIdx] == 0 {
			continue
		}
		for k := range nv {
			evalNode(valOrder[k], r, wordIdx, bitMask)
		}
		if !nulls[valIdx] {
			in.topKF64Insert(res, rowBase+int32(r), math.Float64frombits(uint64(vals[valIdx])))
		}
	}
	return nil
}

// tryEvalBM25TopKNoNull executes unfiltered, NULL-free DAGs produced by
// BuildTINBM25TopKProgram directly without per-row opcode dispatch, skipping
// docLen/TF loads and BM25 divisions whenever no term posting bitset matches.
// Returns false if p or in falls outside this exact fast-path shape.
func (p *Program) tryEvalBM25TopKNoNull(in *EvalInput, res *EvalResult) bool {
	if p == nil || in == nil || res == nil || p.Sink != SinkTopKF64 {
		return false
	}
	for c := range p.NumCols {
		if len(in.ColNulls[c]) > 0 {
			return false
		}
	}
	nodes := p.Nodes
	// Exact preamble produced by BuildTINBM25TopKProgram:
	//   0: ColRef(docIDCol)
	//   1: F64ColRef(docLenCol)
	//   2: F64Const(cBase)
	//   3: F64Const(cSlope)
	//   4: F64Mul(3, 1)
	//   5: F64Add(2, 4)
	//   6: F64Const(0.0)
	if len(nodes) < 15 ||
		nodes[0].Op != OpColRef ||
		nodes[1].Op != OpF64ColRef ||
		nodes[2].Op != OpF64Const ||
		nodes[3].Op != OpF64Const ||
		nodes[4].Op != OpF64Mul || nodes[4].A != 3 || nodes[4].B != 1 ||
		nodes[5].Op != OpF64Add || nodes[5].A != 2 || nodes[5].B != 4 ||
		nodes[6].Op != OpF64Const || nodes[6].Imm != 0 {
		return false
	}

	docIDs := in.Cols[nodes[0].Col]
	docLens := in.F64Cols[nodes[1].Col]
	cBase := math.Float64frombits(uint64(nodes[2].Imm))
	cSlope := math.Float64frombits(uint64(nodes[3].Imm))

	var (
		nTerms   int
		bms      [MaxBitsets][]uint64
		bmBits   [MaxBitsets]uint64
		tfCols   [MaxBitsets][]float64
		weights  [MaxBitsets]float64
		anyTerm  int32 = -1
		scoreIdx int32 = -1
	)
	pos := 7
	for pos < len(nodes) && nTerms < MaxBitsets {
		if nodes[pos].Op != OpBitsetSlot || nodes[pos].A != 0 {
			return false
		}
		inPost := int32(pos)
		slot := int(nodes[pos].Imm)
		if slot < 0 || slot >= MaxBitsets {
			return false
		}
		bms[nTerms] = in.Bitsets[slot]
		if in.BitsetSlotsBits[slot] > 0 {
			bmBits[nTerms] = in.BitsetSlotsBits[slot]
		} else {
			bmBits[nTerms] = uint64(len(in.Bitsets[slot])) * 64
		}
		pos++
		if anyTerm < 0 {
			anyTerm = inPost
		} else {
			if pos >= len(nodes) || nodes[pos].Op != OpOr || nodes[pos].A != anyTerm || nodes[pos].B != inPost {
				return false
			}
			anyTerm = int32(pos)
			pos++
		}
		if pos+6 >= len(nodes) {
			return false
		}
		tfIdx := int32(pos)
		wIdx := int32(pos + 1)
		numIdx := int32(pos + 2)
		denIdx := int32(pos + 3)
		ratIdx := int32(pos + 4)
		conIdx := int32(pos + 5)
		if nodes[tfIdx].Op != OpF64ColRef ||
			nodes[wIdx].Op != OpF64Const ||
			nodes[numIdx].Op != OpF64Mul || nodes[numIdx].A != wIdx || nodes[numIdx].B != tfIdx ||
			nodes[denIdx].Op != OpF64Add || nodes[denIdx].A != tfIdx || nodes[denIdx].B != 5 ||
			nodes[ratIdx].Op != OpF64Div || nodes[ratIdx].A != numIdx || nodes[ratIdx].B != denIdx ||
			nodes[conIdx].Op != OpF64Select || nodes[conIdx].A != inPost || nodes[conIdx].B != ratIdx || nodes[conIdx].C != 6 {
			return false
		}
		tfCols[nTerms] = in.F64Cols[nodes[tfIdx].Col]
		weights[nTerms] = math.Float64frombits(uint64(nodes[wIdx].Imm))
		pos += 6
		if scoreIdx < 0 {
			scoreIdx = conIdx
		} else {
			if pos >= len(nodes) || nodes[pos].Op != OpF64Add || nodes[pos].A != scoreIdx || nodes[pos].B != conIdx {
				return false
			}
			scoreIdx = int32(pos)
			pos++
		}
		nTerms++
	}
	if nTerms == 0 || pos != len(nodes) || p.FilterNode != int(anyTerm) || p.ValueNode != int(scoreIdx) {
		return false
	}

	nRows := in.RowCount
	rowBase := int32(in.RowBase)
	for r := range nRows {
		id := uint64(docIDs[r])
		wi := id >> 6
		bit := uint64(1) << (id & 63)
		var mask uint8
		for t := range nTerms {
			if id < bmBits[t] && (bms[t][wi]&bit) != 0 {
				mask |= 1 << uint8(t)
			}
		}
		if mask == 0 {
			continue
		}
		ln := cBase + cSlope*docLens[r]
		s := 0.0
		for mask != 0 {
			t := bits.TrailingZeros8(mask)
			mask &= mask - 1
			tf := tfCols[t][r]
			s += (weights[t] * tf) / (tf + ln)
		}
		in.topKF64Insert(res, rowBase+int32(r), s)
	}
	return true
}
