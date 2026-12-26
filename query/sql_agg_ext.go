package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/filterterm"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

type extAggColumnSpec struct {
	header        string
	agg           sqlast.AggKind
	distinct      bool
	separator     string
	inputCol      int // >= 0 for group key or aggregate argument path
	filterCol     int // >= 0 if FILTER (WHERE ...) is attached
	isGroupKey    bool
	groupKeyIdx   int
	hidden        bool // true for HAVING-only aggregate/group-key dependencies
	orderCols     []extAggOrderSpec
	subscript     int // 1-based PostgreSQL array subscript (0 = none)
	wholeRowCols  []int
	wholeRowNames bytemap.OrderedSlab
	argType       sqlast.SQLType // the argument path's static type
}

type extAggOrderSpec struct {
	colIdx     int
	desc       bool
	nullsFirst bool
}

const (
	extKeyTagNull   byte = 0x00
	extKeyTagFalse  byte = 0x01
	extKeyTagTrue   byte = 0x02
	extKeyTagString byte = 0x03
	extKeyTagInt64  byte = 0x04
	extKeyTagNumber byte = 0x05
	extKeyTagJSON   byte = 0x06
)

type extKeySlot struct {
	gid int32
	gen uint32
}

// extKeyTable is a zero-allocation-on-warm-run open-addressed byte-key hash
// table backed by a single contiguous byte arena. Entries reference key slices
// by compact uint32 (offset, length) so arena growth never invalidates stored
// keys and the table retains no Go pointers inside its per-entry arrays.
// Generation-stamped slots reset in O(1), and oversized slabs (> 256 KiB) are
// dropped on reset so idle prepared statements never hoard memory.
type extKeyTable struct {
	slots        []extKeySlot
	gen          uint32
	tableCharged bool
	hashes       []uint64
	keyOff       []uint32
	keyLen       []uint32
	keyArena     []byte
	seed         maphash.Seed
	intSeed      uint64
	seeded       bool
}

func (t *extKeyTable) ensureSeed() {
	if !t.seeded {
		t.seed = maphash.MakeSeed()
		t.intSeed = maphash.Comparable(t.seed, uint64(0x9e3779b97f4a7c15))
		t.seeded = true
	}
}

func (t *extKeyTable) reset() {
	t.tableCharged = false
	if int64(cap(t.slots))*extKeySlotBytes > maxRetainedOperatorSlabBytes {
		t.slots = nil
		t.gen = 0
	} else if len(t.slots) > 0 {
		t.gen++
		if t.gen == 0 {
			clear(t.slots)
			t.gen = 1
		}
	}
	t.hashes = resetOrDropSlice(t.hashes, uint64Bytes)
	t.keyOff = resetOrDropSlice(t.keyOff, uint32Bytes)
	t.keyLen = resetOrDropSlice(t.keyLen, uint32Bytes)
	t.keyArena = resetOrDropSlice(t.keyArena, 1)
}

func (t *extKeyTable) release() {
	t.slots = nil
	t.gen = 0
	t.tableCharged = false
	t.hashes = nil
	t.keyOff = nil
	t.keyLen = nil
	t.keyArena = nil
}

func reserveExtIntermediate(
	budget *intermediateBudget,
	charged *int64,
	resource string,
	bytes int64,
) error {
	if budget == nil || bytes <= 0 {
		return nil
	}
	if err := budget.reserve(resource, bytes); err != nil {
		return err
	}
	if charged != nil {
		*charged = saturatedBytes(*charged, bytes)
	}
	return nil
}

func (t *extKeyTable) ensureTableReady(
	budget *intermediateBudget,
	charged *int64,
	resource string,
) error {
	t.ensureSeed()
	if len(t.slots) == 0 {
		return t.grow(16, budget, charged, resource)
	}
	if !t.tableCharged {
		need := saturatedProduct(int64(len(t.slots)), extKeySlotBytes)
		if budget != nil && budget.limit >= 0 && saturatedBytes(budget.used, need) > budget.limit && len(t.slots) > 16 {
			// A previously warmed table may be larger than a tight per-call
			// budget; shrink its logical view to 16 slots and validate that.
			t.slots = t.slots[:16]
			t.gen++
			if t.gen == 0 {
				clear(t.slots)
				t.gen = 1
			}
			need = saturatedProduct(16, extKeySlotBytes)
		}
		if err := reserveExtIntermediate(budget, charged, resource, need); err != nil {
			return err
		}
		t.tableCharged = true
	}
	return nil
}

func (t *extKeyTable) grow(
	newCap int,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) error {
	prevCharged := int64(0)
	if t.tableCharged {
		prevCharged = saturatedProduct(int64(len(t.slots)), extKeySlotBytes)
	}
	nextBytes := saturatedProduct(int64(newCap), extKeySlotBytes)
	if delta := nextBytes - prevCharged; delta > 0 {
		if err := reserveExtIntermediate(budget, charged, resource, delta); err != nil {
			return err
		}
	}
	if cap(t.slots) >= newCap {
		t.slots = t.slots[:newCap]
		t.gen++
		if t.gen == 0 {
			clear(t.slots)
			t.gen = 1
		}
	} else {
		t.slots = make([]extKeySlot, newCap)
		t.gen = 1
	}
	t.tableCharged = true
	gen := t.gen
	mask := uint64(newCap - 1)
	for i, h := range t.hashes {
		slot := h & mask
		for t.slots[slot].gen == gen {
			slot = (slot + 1) & mask
		}
		t.slots[slot] = extKeySlot{gid: int32(i), gen: gen}
	}
	return nil
}

func (t *extKeyTable) reserveInsertBytes(
	keyBytes int,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) error {
	if len(t.hashes) >= math.MaxInt32 {
		return fmt.Errorf("query: %s exceeds int32 entry limit", resource)
	}
	if keyBytes < 0 || int64(len(t.keyArena))+int64(keyBytes) > math.MaxUint32 {
		return fmt.Errorf("query: %s key arena exceeds uint32 address limit", resource)
	}
	const perEntryFixed = uint64Bytes + 2*uint32Bytes
	need := saturatedBytes(perEntryFixed, int64(keyBytes))
	return reserveExtIntermediate(budget, charged, resource, need)
}

func (t *extKeyTable) findOrInsert(
	key []byte,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) (int32, bool, error) {
	if !t.tableCharged {
		if err := t.ensureTableReady(budget, charged, resource); err != nil {
			return 0, false, err
		}
	}
	h := maphash.Bytes(t.seed, key)
	slots := t.slots
	gen := t.gen
	mask := uint64(len(slots) - 1)
	slot := h & mask
	for {
		s := slots[slot]
		if s.gen != gen {
			break
		}
		idx := s.gid
		if t.hashes[idx] == h {
			ln := int(t.keyLen[idx])
			if ln == len(key) {
				off := int(t.keyOff[idx])
				if bytes.Equal(t.keyArena[off:off+ln], key) {
					return idx, false, nil
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if (len(t.hashes)+1)*2 > len(t.slots) {
		if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
			return 0, false, err
		}
		slots = t.slots
		gen = t.gen
		mask = uint64(len(slots) - 1)
		slot = h & mask
		for slots[slot].gen == gen {
			slot = (slot + 1) & mask
		}
	}
	if err := t.reserveInsertBytes(len(key), budget, charged, resource); err != nil {
		return 0, false, err
	}
	idx := int32(len(t.hashes))
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, key...)
	t.hashes = append(t.hashes, h)
	t.keyOff = append(t.keyOff, off)
	t.keyLen = append(t.keyLen, uint32(len(key)))
	t.slots[slot] = extKeySlot{gid: idx, gen: gen}
	return idx, true, nil
}

func cellExactInt64(c Cell) (int64, bool) {
	if c.kind != TypeNumber {
		return 0, false
	}
	if c.flag&cellInteger != 0 {
		return int64(c.word), true
	}
	if c.flag&cellNumberRaw == 0 {
		f := math.Float64frombits(c.word)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f &&
			f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			return int64(f), true
		}
		return 0, false
	}
	if len(c.raw) == 0 {
		return 0, false
	}
	if iv, ok := parseExactInt64JSON(c.raw); ok {
		return iv, true
	}
	d := filterterm.ParseDecimal(c.raw)
	return decimalToExactInt64(&d)
}

// findOrInsertSingleCell probes or inserts a single Cell key directly without
// formatting strings or int64s into JSON scratch on cache hits.
func (t *extKeyTable) findOrInsertSingleCell(
	c Cell,
	scratch *[]byte,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) (int32, bool, error) {
	if !t.tableCharged {
		if err := t.ensureTableReady(budget, charged, resource); err != nil {
			return 0, false, err
		}
	}
	switch c.kind {
	case TypeString:
		s := c.text
		h := maphash.String(t.seed, s) ^ 0x3c6ef372fe94f82b
		slots := t.slots
		gen := t.gen
		mask := uint64(len(slots) - 1)
		slot := h & mask
		wantLen := uint32(1 + len(s))
		for {
			st := slots[slot]
			if st.gen != gen {
				break
			}
			idx := st.gid
			if t.hashes[idx] == h && t.keyLen[idx] == wantLen {
				off := t.keyOff[idx]
				if t.keyArena[off] == extKeyTagString && byteview.String(t.keyArena[off+1:off+wantLen]) == s {
					return idx, false, nil
				}
			}
			slot = (slot + 1) & mask
		}
		if (len(t.hashes)+1)*2 > len(t.slots) {
			if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
				return 0, false, err
			}
			slots = t.slots
			gen = t.gen
			mask = uint64(len(slots) - 1)
			slot = h & mask
			for slots[slot].gen == gen {
				slot = (slot + 1) & mask
			}
		}
		if err := t.reserveInsertBytes(1+len(s), budget, charged, resource); err != nil {
			return 0, false, err
		}
		idx := int32(len(t.hashes))
		off := uint32(len(t.keyArena))
		t.keyArena = append(t.keyArena, extKeyTagString)
		t.keyArena = append(t.keyArena, s...)
		t.hashes = append(t.hashes, h)
		t.keyOff = append(t.keyOff, off)
		t.keyLen = append(t.keyLen, wantLen)
		t.slots[slot] = extKeySlot{gid: idx, gen: gen}
		return idx, true, nil

	case TypeNumber:
		if iv, ok := cellExactInt64(c); ok {
			h := mixGroupInt64(t.intSeed, iv)
			slots := t.slots
			gen := t.gen
			mask := uint64(len(slots) - 1)
			slot := h & mask
			for {
				st := slots[slot]
				if st.gen != gen {
					break
				}
				idx := st.gid
				if t.hashes[idx] == h && t.keyLen[idx] == 9 {
					off := t.keyOff[idx]
					if t.keyArena[off] == extKeyTagInt64 &&
						binary.LittleEndian.Uint64(t.keyArena[off+1:off+9]) == uint64(iv) {
						return idx, false, nil
					}
				}
				slot = (slot + 1) & mask
			}
			if (len(t.hashes)+1)*2 > len(t.slots) {
				if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
					return 0, false, err
				}
				slots = t.slots
				gen = t.gen
				mask = uint64(len(slots) - 1)
				slot = h & mask
				for slots[slot].gen == gen {
					slot = (slot + 1) & mask
				}
			}
			if err := t.reserveInsertBytes(9, budget, charged, resource); err != nil {
				return 0, false, err
			}
			idx := int32(len(t.hashes))
			off := uint32(len(t.keyArena))
			t.keyArena = append(t.keyArena, extKeyTagInt64)
			t.keyArena = binary.LittleEndian.AppendUint64(t.keyArena, uint64(iv))
			t.hashes = append(t.hashes, h)
			t.keyOff = append(t.keyOff, off)
			t.keyLen = append(t.keyLen, 9)
			t.slots[slot] = extKeySlot{gid: idx, gen: gen}
			return idx, true, nil
		}
		kb := (*scratch)[:0]
		kb = append(kb, extKeyTagNumber)
		kb = appendCellNumberKey(kb, c)
		*scratch = kb
		return t.findOrInsert(kb, budget, charged, resource)

	case TypeNull:
		var k [1]byte
		k[0] = extKeyTagNull
		return t.findOrInsert(k[:], budget, charged, resource)

	case TypeBool:
		var k [1]byte
		if c.flag&cellTrue != 0 {
			k[0] = extKeyTagTrue
		} else {
			k[0] = extKeyTagFalse
		}
		return t.findOrInsert(k[:], budget, charged, resource)

	default:
		kb := (*scratch)[:0]
		kb = append(kb, extKeyTagJSON)
		kb = c.AppendJSON(kb)
		*scratch = kb
		return t.findOrInsert(kb, budget, charged, resource)
	}
}

// findOrInsertDistinctCell deduplicates (gIdx, specIdx, cell) directly without
// JSON-formatting int64s or strings on cache hits.
func (t *extKeyTable) findOrInsertDistinctCell(
	gIdx uint32,
	specIdx uint16,
	c Cell,
	scratch *[]byte,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) (int32, bool, error) {
	if !t.tableCharged {
		if err := t.ensureTableReady(budget, charged, resource); err != nil {
			return 0, false, err
		}
	}
	prefixMix := mixGroupInt64(t.intSeed, int64(uint64(gIdx)|(uint64(specIdx)<<32)))
	switch c.kind {
	case TypeString:
		s := c.text
		h := prefixMix ^ maphash.String(t.seed, s)
		slots := t.slots
		gen := t.gen
		mask := uint64(len(slots) - 1)
		slot := h & mask
		wantLen := uint32(7 + len(s))
		for {
			st := slots[slot]
			if st.gen != gen {
				break
			}
			idx := st.gid
			if t.hashes[idx] == h && t.keyLen[idx] == wantLen {
				off := t.keyOff[idx]
				b := t.keyArena[off : off+wantLen]
				if b[6] == extKeyTagString &&
					binary.LittleEndian.Uint32(b[0:4]) == gIdx &&
					binary.LittleEndian.Uint16(b[4:6]) == specIdx &&
					byteview.String(b[7:]) == s {
					return idx, false, nil
				}
			}
			slot = (slot + 1) & mask
		}
		if (len(t.hashes)+1)*2 > len(t.slots) {
			if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
				return 0, false, err
			}
			slots = t.slots
			gen = t.gen
			mask = uint64(len(slots) - 1)
			slot = h & mask
			for slots[slot].gen == gen {
				slot = (slot + 1) & mask
			}
		}
		if err := t.reserveInsertBytes(7+len(s), budget, charged, resource); err != nil {
			return 0, false, err
		}
		idx := int32(len(t.hashes))
		off := uint32(len(t.keyArena))
		t.keyArena = binary.LittleEndian.AppendUint32(t.keyArena, gIdx)
		t.keyArena = binary.LittleEndian.AppendUint16(t.keyArena, specIdx)
		t.keyArena = append(t.keyArena, extKeyTagString)
		t.keyArena = append(t.keyArena, s...)
		t.hashes = append(t.hashes, h)
		t.keyOff = append(t.keyOff, off)
		t.keyLen = append(t.keyLen, wantLen)
		t.slots[slot] = extKeySlot{gid: idx, gen: gen}
		return idx, true, nil

	case TypeNumber:
		if iv, ok := cellExactInt64(c); ok {
			h := mixGroupInt64(prefixMix^bits.RotateLeft64(uint64(specIdx), 17), iv)
			slots := t.slots
			gen := t.gen
			mask := uint64(len(slots) - 1)
			slot := h & mask
			for {
				st := slots[slot]
				if st.gen != gen {
					break
				}
				idx := st.gid
				if t.hashes[idx] == h && t.keyLen[idx] == 15 {
					off := t.keyOff[idx]
					b := t.keyArena[off : off+15]
					if b[6] == extKeyTagInt64 &&
						binary.LittleEndian.Uint32(b[0:4]) == gIdx &&
						binary.LittleEndian.Uint16(b[4:6]) == specIdx &&
						binary.LittleEndian.Uint64(b[7:15]) == uint64(iv) {
						return idx, false, nil
					}
				}
				slot = (slot + 1) & mask
			}
			if (len(t.hashes)+1)*2 > len(t.slots) {
				if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
					return 0, false, err
				}
				slots = t.slots
				gen = t.gen
				mask = uint64(len(slots) - 1)
				slot = h & mask
				for slots[slot].gen == gen {
					slot = (slot + 1) & mask
				}
			}
			if err := t.reserveInsertBytes(15, budget, charged, resource); err != nil {
				return 0, false, err
			}
			idx := int32(len(t.hashes))
			off := uint32(len(t.keyArena))
			t.keyArena = binary.LittleEndian.AppendUint32(t.keyArena, gIdx)
			t.keyArena = binary.LittleEndian.AppendUint16(t.keyArena, specIdx)
			t.keyArena = append(t.keyArena, extKeyTagInt64)
			t.keyArena = binary.LittleEndian.AppendUint64(t.keyArena, uint64(iv))
			t.hashes = append(t.hashes, h)
			t.keyOff = append(t.keyOff, off)
			t.keyLen = append(t.keyLen, 15)
			t.slots[slot] = extKeySlot{gid: idx, gen: gen}
			return idx, true, nil
		}
		dk := (*scratch)[:0]
		dk = binary.LittleEndian.AppendUint32(dk, gIdx)
		dk = binary.LittleEndian.AppendUint16(dk, specIdx)
		dk = append(dk, extKeyTagNumber)
		dk = appendCellNumberKey(dk, c)
		*scratch = dk
		return t.findOrInsert(dk, budget, charged, resource)

	case TypeBool:
		var dk [7]byte
		binary.LittleEndian.PutUint32(dk[0:4], gIdx)
		binary.LittleEndian.PutUint16(dk[4:6], specIdx)
		if c.flag&cellTrue != 0 {
			dk[6] = extKeyTagTrue
		} else {
			dk[6] = extKeyTagFalse
		}
		return t.findOrInsert(dk[:], budget, charged, resource)

	default:
		dk := (*scratch)[:0]
		dk = binary.LittleEndian.AppendUint32(dk, gIdx)
		dk = binary.LittleEndian.AppendUint16(dk, specIdx)
		dk = append(dk, extKeyTagJSON)
		dk = c.AppendJSON(dk)
		*scratch = dk
		return t.findOrInsert(dk, budget, charged, resource)
	}
}

func appendExtKeyCell(dst []byte, c Cell) []byte {
	if c.IsNull() {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	lenAt := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if c.kind == TypeNumber {
		dst = appendCellNumberKey(dst, c)
	} else {
		dst = c.AppendJSON(dst)
	}
	binary.LittleEndian.PutUint32(dst[lenAt:lenAt+4], uint32(len(dst)-lenAt-4))
	return dst
}

func appendExtSingleKeyCell(dst []byte, c Cell) []byte {
	if c.IsNull() {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	if c.kind == TypeNumber {
		return appendCellNumberKey(dst, c)
	}
	return c.AppendJSON(dst)
}

// appendCellNumberKey appends a number cell's value-canonical key. Numeric
// results keep PostgreSQL's display scale, so one value has many spellings
// (2.5, 2.50, 25e-1); DISTINCT, GROUP BY and DISTINCT ON compare by numeric
// equality as PostgreSQL does, so they key on the value, never the spelling.
func appendCellNumberKey(dst []byte, c Cell) []byte {
	if c.raw != nil {
		return appendNumberKey(dst, c.raw)
	}
	if c.flag&cellInteger != 0 {
		return appendInt64NumberKey(dst, int64(c.word))
	}
	var spelled [32]byte
	return appendNumberKey(dst, strconv.AppendFloat(spelled[:0], math.Float64frombits(c.word), 'g', -1, 64))
}

type extAggStrNode struct {
	off    uint32
	length uint32
	next   uint32 // 1-based index into strNodes; 0 = end
	order  uint32 // the row's first key in orderKeys
}

type extAggElemNode struct {
	cell  Cell
	next  uint32 // 1-based index into elemNodes; 0 = end
	order uint32 // the row's first key in orderKeys
}

// extAggState holds one aggregate accumulator for one group. The zero value is
// a valid empty accumulator so clear(ext.states) resets all groups in bulk.
type extAggState struct {
	count int64
	// num accumulates SUM and AVG exactly, with the inputs' largest display
	// scale, exactly as the ordinary aggregate path does.
	num      aggAcc
	minCell  Cell
	maxCell  Cell
	strHead  uint32 // 1-based index into strNodes; 0 = empty
	strTail  uint32
	elemHead uint32 // 1-based index into elemNodes; 0 = empty
	elemTail uint32
	hasMin   bool
	hasMax   bool
	boolVal  bool
	hasBool  bool
}

type statementExtAgg struct {
	input        *Statement
	grouped      bool
	groupCols    []int
	specs        []extAggColumnSpec
	visibleCount int
	names        []string
	having       *sqlast.Expr
	havingColMap map[*sqlast.Expr]int
	orderBy      []extAggOrderSpec
	limit        *sqlast.Operand
	offset       *sqlast.Operand

	// Reusable per-statement execution workspaces, cleared between runs and
	// released by Statement.Release.
	frame         statementFrame
	inExec        Exec
	groupTable    extKeyTable
	distinctTable extKeyTable
	keyScratch    []byte
	valArena      []byte
	groupKeys     []Cell
	states        []extAggState
	strArena      []byte
	strNodes      []extAggStrNode
	elemNodes     []extAggElemNode
	orderKeys     []Cell // the ORDER BY keys of every collected value
	sortScratch   []uint32
	finalCells    []Cell
	surviving     []int32
	// numeric, numBudget and numLease print SUM and AVG with PostgreSQL's
	// numeric scale under the execution's AggregateBytes.
	numeric   sqlScalarDecimal
	numBudget aggregateBudget
	numLease  aggregateLease
	result    Result
}

func (ext *statementExtAgg) release() {
	if ext == nil {
		return
	}
	if ext.input != nil {
		ext.input.Release()
		ext.input = nil
	}
	ext.inExec.Release()
	ext.groupTable.release()
	ext.distinctTable.release()
	ext.keyScratch = nil
	ext.valArena = nil
	clear(ext.groupKeys)
	ext.groupKeys = nil
	clear(ext.states)
	ext.states = nil
	ext.strArena = nil
	ext.strNodes = nil
	clear(ext.elemNodes)
	ext.elemNodes = nil
	clear(ext.orderKeys)
	ext.orderKeys = nil
	ext.sortScratch = nil
	clear(ext.finalCells)
	ext.finalCells = nil
	ext.surviving = nil
	ext.result.Release()
}

func exprHasExtendedAgg(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.AggDistinct || e.Agg > sqlast.AggMax {
		return true
	}
	for _, kid := range e.Kids {
		if exprHasExtendedAgg(kid) {
			return true
		}
	}
	return false
}

func hasExtendedAggregate(tree *sqlast.SelectStmt) bool {
	if tree == nil {
		return false
	}
	if len(tree.GroupByScalarExprs()) > 0 {
		return true
	}
	if exprHasExtendedAgg(tree.Having) {
		return true
	}
	for i := range tree.Columns {
		c := &tree.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Agg > sqlast.AggMax || len(c.AggOrder) > 0 {
			return true
		}
		if _, _, ok := unwrapScalarExtendedAgg(c.Scalar); ok {
			return true
		}
	}
	return false
}

// unwrapScalarExtendedAgg recognizes a ScalarExpr wrapping an extended or
// ordered aggregate — specifically `agg(...)` or `(agg(... ORDER BY ...))[k]`
// with a constant positive integer subscript k.
func unwrapScalarExtendedAgg(expr *sqlast.ScalarExpr) (aggNode *sqlast.ScalarExpr, subscript int, ok bool) {
	if expr == nil {
		return nil, 0, false
	}
	if expr.Kind == sqlast.ScalarBinary && expr.Op == sqlast.ScalarSubscript &&
		expr.Left != nil && expr.Left.Kind == sqlast.ScalarAggregate &&
		expr.Right != nil && expr.Right.Kind == sqlast.ScalarLiteral &&
		expr.Right.Value.Kind == sqlast.OperandNumber {
		idx, err := strconv.Atoi(expr.Right.Value.Text)
		if err == nil && idx >= 1 {
			return expr.Left, idx, true
		}
	}
	if expr.Kind == sqlast.ScalarAggregate &&
		(expr.Agg > sqlast.AggMax || expr.TypedConstant || len(expr.Whens) > 0) {
		return expr, 0, true
	}
	return nil, 0, false
}

func decodeScalarAggOrderWhens(whens []sqlast.ScalarWhen) []sqlast.WindowOrderTerm {
	if len(whens) == 0 {
		return nil
	}
	out := make([]sqlast.WindowOrderTerm, 0, len(whens))
	for _, w := range whens {
		term := sqlast.WindowOrderTerm{Pos: w.Pos}
		if w.Match != nil {
			if w.Match.Kind == sqlast.ScalarPath && w.Match.Path != nil {
				term.Path = w.Match.Path
			} else {
				term.Scalar = w.Match
			}
		}
		if w.Result != nil && w.Result.Kind == sqlast.ScalarLiteral {
			switch w.Result.Value.Text {
			case "D":
				term.Desc = true
			case "DF":
				term.Desc = true
				term.Nulls = sqlast.WindowNullsFirst
			case "DL":
				term.Desc = true
				term.Nulls = sqlast.WindowNullsLast
			case "AF":
				term.Nulls = sqlast.WindowNullsFirst
			case "AL":
				term.Nulls = sqlast.WindowNullsLast
			}
		}
		out = append(out, term)
	}
	return out
}

func relationOutputNames(ref *sqlast.TableRef) []string {
	if ref == nil || ref.Query == nil {
		return nil
	}
	q := ref.Query
	if q.Set != nil && len(q.Set.Outputs) > 0 {
		names := make([]string, len(q.Set.Outputs))
		for i, o := range q.Set.Outputs {
			names[i] = o.Name
		}
		return names
	}
	if len(q.Columns) == 0 {
		return nil
	}
	names := make([]string, 0, len(q.Columns))
	for i := range q.Columns {
		c := &q.Columns[i]
		if c.Alias != "" {
			names = append(names, c.Alias)
		} else if c.Path != nil && len(c.Path.Segments) > 0 {
			names = append(names, c.Path.Segments[len(c.Path.Segments)-1].Key)
		} else {
			return nil
		}
	}
	return names
}

func prepareExtendedAggregateStatement(
	src string,
	tree *sqlast.SelectStmt,
	subqueryLimit uint8,
	ctes *statementCTEs,
	argBase int,
	correlation *lateralPrepareFrame,
	parameterTypes []ParameterType,
	tableColumns ...map[string][]string,
) (*Statement, error) {
	groupByScalars := tree.GroupByScalarExprs()
	authored, visible := tree, len(tree.Columns)
	tree = withHiddenExtAggOrderColumns(tree)
	inputTree := *tree
	inputTree.GroupBy = nil
	inputTree.Extensions = nil
	inputTree.Having = nil
	inputTree.OrderBy = nil
	inputTree.Limit = nil
	inputTree.Offset = nil
	inputTree.Distinct = false
	inputTree.Columns = nil

	ext := &statementExtAgg{
		grouped: len(tree.GroupBy) > 0 || len(groupByScalars) > 0,
		having:  tree.Having,
		limit:   tree.Limit,
		offset:  tree.Offset,
	}

	// 1. Add all GROUP BY paths and scalar expressions to inputTree.
	for _, gpath := range tree.GroupBy {
		idx := len(inputTree.Columns)
		inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{
			Path: gpath,
			Pos:  gpath.Pos,
		})
		ext.groupCols = append(ext.groupCols, idx)
	}
	scalarGroupBase := len(tree.GroupBy)
	for _, gscalar := range groupByScalars {
		idx := len(inputTree.Columns)
		inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{
			Scalar: gscalar,
			Pos:    gscalar.Pos,
		})
		ext.groupCols = append(ext.groupCols, idx)
	}

	// 2. Build output specs & add aggregate input paths + FILTER boolean columns.
	for i := range tree.Columns {
		col := &tree.Columns[i]
		header := col.Alias
		if header == "" {
			if col.Agg == sqlast.AggNone && col.Path != nil {
				header = string(col.Path.AppendSpec(nil))
			} else if col.Agg == sqlast.AggNone && col.Scalar != nil {
				header = fmt.Sprintf("col_%d", i+1)
			} else if col.Agg == sqlast.AggCount && col.Path == nil {
				header = "count(*)"
			} else if col.Path != nil {
				header = strings.ToLower(col.Agg.String()) + "(" + string(col.Path.AppendSpec(nil)) + ")"
			} else {
				header = strings.ToLower(col.Agg.String())
			}
		}
		ext.names = append(ext.names, header)
		spec := extAggColumnSpec{
			header:    header,
			agg:       col.Agg,
			distinct:  col.AggDistinct,
			separator: col.AggSeparator,
			inputCol:  -1,
			filterCol: -1,
		}
		aggOrder := col.AggOrder
		aggPath := col.Path
		if col.Agg == sqlast.AggNone {
			if aggNode, subIdx, isScalarAgg := unwrapScalarExtendedAgg(col.Scalar); isScalarAgg {
				spec.agg = aggNode.Agg
				spec.distinct = aggNode.TypedConstant
				if aggNode.Value.Kind == sqlast.OperandString {
					spec.separator = aggNode.Value.Text
				}
				spec.subscript = subIdx
				aggPath = aggNode.Path
				aggOrder = decodeScalarAggOrderWhens(aggNode.Whens)
			}
		}
		if spec.agg == sqlast.AggNone {
			spec.isGroupKey = true
			spec.groupKeyIdx = -1
			if col.Scalar != nil {
				for gi, gscalar := range groupByScalars {
					if sqlast.SameScalarExpr(col.Scalar, gscalar) {
						spec.groupKeyIdx = scalarGroupBase + gi
						spec.inputCol = ext.groupCols[scalarGroupBase+gi]
						break
					}
				}
				if spec.inputCol < 0 {
					spec.inputCol = len(inputTree.Columns)
					inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{Scalar: col.Scalar, Pos: col.Pos})
				}
			} else if col.Path != nil {
				for gi, gpath := range tree.GroupBy {
					if gpath != nil && col.Path.Spec() == gpath.Spec() {
						spec.groupKeyIdx = gi
						spec.inputCol = ext.groupCols[gi]
						break
					}
				}
				if spec.inputCol < 0 {
					spec.inputCol = len(inputTree.Columns)
					inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{Path: col.Path, Pos: col.Pos})
				}
			}
		} else {
			wholeRowHandled := false
			if spec.agg == sqlast.AggJsonAgg && aggPath != nil && len(aggPath.Segments) == 1 &&
				aggPath.Source >= 0 && aggPath.Source < len(tree.From) {
				ref := &tree.From[aggPath.Source]
				if ref.Kind != sqlast.RelationTable && strings.EqualFold(aggPath.Segments[0].Key, ref.Alias) {
					if outNames := relationOutputNames(ref); len(outNames) > 0 {
						hasSameCol := false
						for _, nm := range outNames {
							if strings.EqualFold(nm, ref.Alias) {
								hasSameCol = true
								break
							}
						}
						if !hasSameCol {
							wholeRowHandled = true
							spec.wholeRowCols = make([]int, len(outNames))
							spec.wholeRowNames.Reset()
							for k, nm := range outNames {
								spec.wholeRowNames.Append(byteview.Bytes(nm))
								idx := len(inputTree.Columns)
								inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{
									Path: &sqlast.PathExpr{
										Source:   aggPath.Source,
										Segments: []sqlast.Segment{{Key: nm}},
										Pos:      aggPath.Pos,
									},
									Pos: aggPath.Pos,
								})
								spec.wholeRowCols[k] = idx
							}
						}
					}
				}
			}
			if !wholeRowHandled && aggPath != nil {
				spec.argType = aggPath.Type
				spec.inputCol = len(inputTree.Columns)
				inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{Path: aggPath, Pos: col.Pos})
			}
			for _, oterm := range aggOrder {
				oColIdx := len(inputTree.Columns)
				if oterm.Scalar != nil {
					inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{Scalar: oterm.Scalar, Pos: oterm.Pos})
				} else if oterm.Path != nil {
					inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{Path: oterm.Path, Pos: oterm.Pos})
				} else {
					continue
				}
				nullsFirst := oterm.Desc
				if oterm.Nulls == sqlast.WindowNullsFirst {
					nullsFirst = true
				} else if oterm.Nulls == sqlast.WindowNullsLast {
					nullsFirst = false
				}
				spec.orderCols = append(spec.orderCols, extAggOrderSpec{
					colIdx:     oColIdx,
					desc:       oterm.Desc,
					nullsFirst: nullsFirst,
				})
			}
			if col.AggFilter != nil {
				spec.filterCol = len(inputTree.Columns)
				trueLit := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}, Pos: col.Pos}
				falseLit := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: false}, Pos: col.Pos}
				caseExpr := &sqlast.ScalarExpr{
					Kind: sqlast.ScalarCase,
					Whens: []sqlast.ScalarWhen{{
						Predicate: col.AggFilter,
						Result:    trueLit,
						Pos:       col.Pos,
					}},
					Else: falseLit,
					Pos:  col.Pos,
				}
				inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{
					Scalar: caseExpr,
					Pos:    col.Pos,
				})
			}
		}
		ext.specs = append(ext.specs, spec)
	}
	ext.visibleCount = len(ext.specs)

	// 2b. Collect any hidden aggregate or group-key dependencies from HAVING.
	if ext.having != nil {
		ext.havingColMap = make(map[*sqlast.Expr]int)
		var collectHaving func(e *sqlast.Expr)
		collectHaving = func(e *sqlast.Expr) {
			if e == nil {
				return
			}
			switch e.Kind {
			case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
				for _, kid := range e.Kids {
					collectHaving(kid)
				}
				return
			}
			if e.Column >= 0 && e.Column < len(ext.specs) &&
				(!e.AggDistinct || ext.specs[e.Column].distinct) {
				ext.havingColMap[e] = e.Column
				return
			}
			if e.Agg != sqlast.AggNone {
				// Add hidden aggregate spec.
				inputCol := -1
				if e.Path != nil {
					inputCol = len(inputTree.Columns)
					inputTree.Columns = append(inputTree.Columns, sqlast.ResultColumn{
						Path: e.Path,
						Pos:  e.Pos,
					})
				}
				idx := len(ext.specs)
				ext.specs = append(ext.specs, extAggColumnSpec{
					agg:       e.Agg,
					distinct:  e.AggDistinct,
					inputCol:  inputCol,
					filterCol: -1,
					hidden:    true,
				})
				ext.havingColMap[e] = idx
				return
			}
			if e.Path != nil {
				// Match group-by key path.
				spec := e.Path.Spec()
				for gIdx, gpath := range tree.GroupBy {
					if gpath.Spec() == spec {
						idx := len(ext.specs)
						ext.specs = append(ext.specs, extAggColumnSpec{
							isGroupKey:  true,
							groupKeyIdx: gIdx,
							inputCol:    -1,
							filterCol:   -1,
							hidden:      true,
						})
						ext.havingColMap[e] = idx
						return
					}
				}
			}
		}
		collectHaving(ext.having)
	}

	// 3. Resolve ORDER BY terms against output columns (hidden ones included).
	for i := range tree.OrderBy {
		term := &tree.OrderBy[i]
		colIdx := extAggOrderColumn(tree.Columns, term)
		if colIdx < 0 {
			pos := term.Pos
			if term.Scalar != nil {
				pos = term.Scalar.Pos
			} else if term.Path != nil {
				pos = term.Path.Pos
			}
			return nil, sqlast.NewFeatureNotSupportedError(src, pos,
				"ORDER BY in a query grouped by computed expressions must name a SELECT-list output")
		}
		nullsFirst := term.Desc
		if term.Nulls == sqlast.WindowNullsFirst {
			nullsFirst = true
		} else if term.Nulls == sqlast.WindowNullsLast {
			nullsFirst = false
		}
		ext.orderBy = append(ext.orderBy, extAggOrderSpec{
			colIdx:     colIdx,
			desc:       term.Desc,
			nullsFirst: nullsFirst,
		})
	}

	var mode unknownOutputPrepareMode
	if len(tableColumns) != 0 && tableColumns[0] != nil {
		mode = unknownOutputPrepareMode{relationJoin: true, tableColumns: tableColumns[0]}
	}
	inputStmt, err := prepareTreeInCorrelationContext(
		src, &inputTree, subqueryLimit, ctes, argBase, correlation, parameterTypes, mode,
	)
	if err != nil {
		return nil, err
	}
	ext.input = inputStmt

	s := &Statement{
		text:            src,
		tree:            authored,
		params:          tree.Params,
		paramBase:       argBase,
		names:           ext.names,
		outputs:         visible,
		requiresCatalog: inputStmt.RequiresCatalog(),
		correlation:     inputStmt.correlation,
		extAgg:          ext,
	}
	return s, nil
}

func (ext *statementExtAgg) resetWorkingSlabs() {
	ext.groupTable.reset()
	ext.distinctTable.reset()
	ext.keyScratch = resetOrDropSlice(ext.keyScratch, 1)
	ext.groupKeys = clearOrDropSlice(ext.groupKeys, resultCellBytes)
	ext.states = clearOrDropSlice(ext.states, extAggStateBytes)
	ext.strArena = resetOrDropSlice(ext.strArena, 1)
	ext.strNodes = resetOrDropSlice(ext.strNodes, extAggStrNodeBytes)
	ext.elemNodes = clearOrDropSlice(ext.elemNodes, extAggElemNodeBytes)
	ext.orderKeys = clearOrDropSlice(ext.orderKeys, resultCellBytes)
	ext.sortScratch = resetOrDropSlice(ext.sortScratch, 4)
	ext.finalCells = clearOrDropSlice(ext.finalCells, resultCellBytes)
	ext.surviving = resetOrDropSlice(ext.surviving, int32Bytes)
}

func (ext *statementExtAgg) resetExecution() {
	ext.resetWorkingSlabs()
	for i := range ext.result.Columns {
		ext.result.Columns[i].Cells = clearOrDropSlice(ext.result.Columns[i].Cells, resultCellBytes)
	}
	ext.result.RowCount = 0
	ext.result.resultBytesUsed = 0
	ext.valArena = resetOrDropSlice(ext.valArena, 1)
}

func ownCellPayloadBytes(cell Cell) int64 {
	var n int64
	textAliasesRaw := cellTextAliasesRaw(cell)
	if len(cell.raw) != 0 &&
		!staticResultBytes(cell.raw, nullBytes) &&
		!staticResultBytes(cell.raw, trueBytes) &&
		!staticResultBytes(cell.raw, falseBytes) {
		n += int64(len(cell.raw))
	}
	if !textAliasesRaw && len(cell.text) != 0 {
		n += int64(len(cell.text))
	}
	return n
}

func (ext *statementExtAgg) appendZeroStates(
	n int,
	budget *intermediateBudget,
	charged *int64,
) error {
	if err := reserveExtIntermediate(
		budget, charged, "extended aggregate state",
		saturatedProduct(int64(n), extAggStateBytes),
	); err != nil {
		return err
	}
	need := len(ext.states) + n
	if cap(ext.states) >= need {
		prev := len(ext.states)
		ext.states = ext.states[:need]
		clear(ext.states[prev:need])
		return nil
	}
	// Grow geometrically so repeated group insertions stay amortized O(1).
	newCap := cap(ext.states) * 2
	if newCap < need {
		newCap = need
	}
	grown := make([]extAggState, need, newCap)
	copy(grown, ext.states)
	ext.states = grown
	return nil
}

func (s *Statement) runExtAggInto(e *Exec, src Source, args []any) (Cursor, error) {
	ext := s.extAgg
	ext.input.discardRelations()
	if err := ext.frame.begin(e.Options); err != nil {
		ext.resetExecution()
		return Cursor{}, err
	}
	ext.frame.args = args
	defer func() { ext.frame.args = nil }()
	cur, _, err := s.runExtAggIntoFrame(e, src, args, &ext.frame, false, nil, true)
	return cur, err
}

func (s *Statement) runExtAggIntoFrame(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	correlations []scalar,
	bindPlan bool,
) (Cursor, int64, error) {
	ext := s.extAgg
	ext.resetExecution()
	resRows, resBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	cancel := e.Options.Cancel
	if err := cancellationError(cancel); err != nil {
		return Cursor{}, 0, err
	}
	if cur, handled, retained, herr := s.tryRunMultiColumnarTimeBucketInto(e, src, args, frame, rootIntermediate, resRows, resBytes); handled {
		return cur, retained, herr
	}

	budget := &frame.intermediate
	var charged int64
	var inputCharged int64
	releaseAll := func() {
		clearExecBorrowedViews(&ext.inExec)
		ext.input.releaseRelations(frame)
		if inputCharged > 0 {
			budget.release(inputCharged)
			inputCharged = 0
		}
		if charged > 0 {
			budget.release(charged)
			charged = 0
		}
		ext.resetExecution()
	}

	aggregateBytes, err := normalizeAggregateBytes(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}
	ext.numBudget.begin(aggregateBytes)
	ext.numLease = aggregateLease{}
	ext.inExec.Options = e.Options
	ext.inExec.Options.ResultRows = -1
	inByteLimit := budget.remaining()
	if inByteLimit == 0 {
		return Cursor{}, 0, &IntermediateBudgetError{
			Resource: "extended aggregate input",
			Bytes:    saturatedBytes(budget.used, 1),
			Limit:    budget.limit,
		}
	}
	if inByteLimit > 0 {
		ext.inExec.Options.ResultBytes = inByteLimit
	} else {
		ext.inExec.Options.ResultBytes = -1
	}

	cursor, err := ext.input.runIntoFrameMode(
		&ext.inExec, src, args, frame, "extended aggregate input",
		correlations, bindPlan,
	)
	e.Stats = ext.inExec.Stats
	if err != nil {
		var resErr *ResultBudgetError
		if inByteLimit > 0 && errorsAsResultBudget(err, &resErr, inByteLimit) {
			err = &IntermediateBudgetError{
				Resource: "extended aggregate input",
				Bytes:    saturatedBytes(budget.used, resErr.Bytes),
				Limit:    budget.limit,
			}
		}
		releaseAll()
		return Cursor{}, 0, err
	}
	if ext.inExec.Result.resultBytesUsed > 0 {
		if err := budget.reserve("extended aggregate input", ext.inExec.Result.resultBytesUsed); err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		inputCharged = ext.inExec.Result.resultBytesUsed
	}

	numSpecs := len(ext.specs)
	numGroupCols := len(ext.groupCols)
	singleGroupCol := numGroupCols == 1
	numGroups := 0

	for {
		ok, err := cursor.NextWithCancel(cancel)
		if err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		if !ok {
			break
		}
		var gIdx int
		if ext.grouped {
			var (
				idx      int32
				inserted bool
			)
			if singleGroupCol {
				idx, inserted, err = ext.groupTable.findOrInsertSingleCell(
					cursor.Cell(ext.groupCols[0]), &ext.keyScratch,
					budget, &charged, "extended aggregate group table",
				)
			} else {
				kb := ext.keyScratch[:0]
				for _, colIdx := range ext.groupCols {
					kb = appendExtKeyCell(kb, cursor.Cell(colIdx))
				}
				ext.keyScratch = kb
				idx, inserted, err = ext.groupTable.findOrInsert(
					kb, budget, &charged, "extended aggregate group table",
				)
			}
			if err != nil {
				releaseAll()
				return Cursor{}, 0, err
			}
			gIdx = int(idx)
			if inserted {
				keyBytes := saturatedProduct(int64(numGroupCols), resultCellBytes)
				for _, colIdx := range ext.groupCols {
					keyBytes = saturatedBytes(keyBytes, ownCellPayloadBytes(cursor.Cell(colIdx)))
				}
				if err := reserveExtIntermediate(budget, &charged, "extended aggregate group keys", keyBytes); err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
				if err := ext.appendZeroStates(numSpecs, budget, &charged); err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
				for _, colIdx := range ext.groupCols {
					var detached Cell
					detached, ext.valArena = ownResultCellInto(ext.valArena, cursor.Cell(colIdx))
					ext.groupKeys = append(ext.groupKeys, detached)
				}
				numGroups++
			}
		} else {
			gIdx = 0
			if numGroups == 0 {
				if err := ext.appendZeroStates(numSpecs, budget, &charged); err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
				numGroups = 1
			}
		}

		stateBase := gIdx * numSpecs
		for i := range numSpecs {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				continue
			}
			if sp.filterCol >= 0 {
				b, ok := cursor.Cell(sp.filterCol).Bool()
				if !ok || !b {
					continue
				}
			}
			st := &ext.states[stateBase+i]
			if sp.agg == sqlast.AggCount && sp.inputCol < 0 {
				st.count++
				continue
			}
			var cell Cell
			if len(sp.wholeRowCols) > 0 {
				objStart := len(ext.valArena)
				ext.valArena = append(ext.valArena, '{')
				for k, cIdx := range sp.wholeRowCols {
					if k > 0 {
						ext.valArena = append(ext.valArena, ',')
					}
					ext.valArena = append(ext.valArena, '"')
					ext.valArena, _ = appendJSONStringContent(ext.valArena, sp.wholeRowNames.Get(k))
					ext.valArena = append(ext.valArena, '"', ':')
					ext.valArena = cursor.Cell(cIdx).AppendJSON(ext.valArena)
				}
				ext.valArena = append(ext.valArena, '}')
				cell = Cell{kind: TypeJSON, raw: ext.valArena[objStart:len(ext.valArena):len(ext.valArena)]}
			} else {
				cell = cursor.Cell(sp.inputCol)
				// Only the aggregates that collect values see NULL.
				if cell.IsNull() && sp.agg != sqlast.AggArrayAgg && sp.agg != sqlast.AggJsonAgg {
					continue
				}
			}
			if sp.distinct {
				_, inserted, err := ext.distinctTable.findOrInsertDistinctCell(
					uint32(gIdx), uint16(i), cell, &ext.keyScratch,
					budget, &charged, "extended aggregate distinct set",
				)
				if err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
				if !inserted {
					continue
				}
			}
			switch sp.agg {
			case sqlast.AggCount:
				st.count++
			case sqlast.AggSum, sqlast.AggAvg:
				if sp.argType.IsFloat() {
					if f, ok := cell.Float64(); ok {
						err = st.num.addFloat(f, 1)
					}
				} else {
					err = ext.accumulateNumber(st, cell)
				}
				if err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
			case sqlast.AggMin:
				if !st.hasMin || extExtremeReplaces(sqlast.AggMin, ExtremeOrderOf(sp.argType), cell, st.minCell) {
					if err := reserveExtIntermediate(budget, &charged, "extended aggregate extrema", ownCellPayloadBytes(cell)); err != nil {
						releaseAll()
						return Cursor{}, 0, err
					}
					st.minCell, ext.valArena = ownResultCellInto(ext.valArena, cell)
					st.hasMin = true
				}
			case sqlast.AggMax:
				if !st.hasMax || extExtremeReplaces(sqlast.AggMax, ExtremeOrderOf(sp.argType), cell, st.maxCell) {
					if err := reserveExtIntermediate(budget, &charged, "extended aggregate extrema", ownCellPayloadBytes(cell)); err != nil {
						releaseAll()
						return Cursor{}, 0, err
					}
					st.maxCell, ext.valArena = ownResultCellInto(ext.valArena, cell)
					st.hasMax = true
				}
			case sqlast.AggStringAgg:
				var segBytes int64
				if tb, ok := cell.TextBytes(); ok {
					segBytes = int64(len(tb))
				} else {
					segBytes = resultCellPayloadBytes(cell)
				}
				if err := reserveExtIntermediate(
					budget, &charged, "extended aggregate string_agg",
					saturatedBytes(extAggStrNodeBytes, segBytes),
				); err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
				off := uint32(len(ext.strArena))
				if tb, ok := cell.TextBytes(); ok {
					ext.strArena = append(ext.strArena, tb...)
				} else {
					ext.strArena = cell.AppendJSON(ext.strArena)
				}
				ln := uint32(len(ext.strArena)) - off
				nodeID := uint32(len(ext.strNodes)) + 1
				order := uint32(len(ext.orderKeys))
				for o := range sp.orderCols {
					var key Cell
					key, ext.valArena = ownResultCellInto(ext.valArena, cursor.Cell(sp.orderCols[o].colIdx))
					ext.orderKeys = append(ext.orderKeys, key)
				}
				ext.strNodes = append(ext.strNodes, extAggStrNode{off: off, length: ln, order: order})
				if st.strHead == 0 {
					st.strHead = nodeID
				} else {
					ext.strNodes[st.strTail-1].next = nodeID
				}
				st.strTail = nodeID
			case sqlast.AggArrayAgg, sqlast.AggJsonAgg:
				if err := reserveExtIntermediate(
					budget, &charged, "extended aggregate table",
					saturatedBytes(extAggElemNodeBytes, ownCellPayloadBytes(cell)),
				); err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
				var detached Cell
				if len(sp.wholeRowCols) > 0 {
					detached = cell
				} else {
					detached, ext.valArena = ownResultCellInto(ext.valArena, cell)
				}
				nodeID := uint32(len(ext.elemNodes)) + 1
				order := uint32(len(ext.orderKeys))
				for o := range sp.orderCols {
					var key Cell
					key, ext.valArena = ownResultCellInto(ext.valArena, cursor.Cell(sp.orderCols[o].colIdx))
					ext.orderKeys = append(ext.orderKeys, key)
				}
				ext.elemNodes = append(ext.elemNodes, extAggElemNode{cell: detached, order: order})
				if st.elemHead == 0 {
					st.elemHead = nodeID
				} else {
					ext.elemNodes[st.elemTail-1].next = nodeID
				}
				st.elemTail = nodeID
			case sqlast.AggBoolAnd:
				if b, ok := cell.Bool(); ok {
					if !st.hasBool {
						st.boolVal = b
						st.hasBool = true
					} else {
						st.boolVal = st.boolVal && b
					}
				}
			case sqlast.AggBoolOr:
				if b, ok := cell.Bool(); ok {
					if !st.hasBool {
						st.boolVal = b
						st.hasBool = true
					} else {
						st.boolVal = st.boolVal || b
					}
				}
			}
		}
	}

	// Input cursor is fully consumed; release input buffers and intermediate charge
	// before materializing finalized group rows.
	clearExecBorrowedViews(&ext.inExec)
	ext.input.releaseRelations(frame)
	if inputCharged > 0 {
		budget.release(inputCharged)
		inputCharged = 0
	}

	if !ext.grouped && numGroups == 0 {
		if err := ext.appendZeroStates(numSpecs, budget, &charged); err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		numGroups = 1
	}

	// Finalize all groups into a flat matrix so HAVING and ORDER BY operate
	// without per-row slice allocations.
	totalFinal := numGroups * numSpecs
	finalBytes := saturatedBytes(
		saturatedProduct(int64(totalFinal), resultCellBytes),
		saturatedProduct(int64(numGroups), int32Bytes),
	)
	if err := reserveExtIntermediate(budget, &charged, "extended aggregate output staging", finalBytes); err != nil {
		releaseAll()
		return Cursor{}, 0, err
	}
	if cap(ext.finalCells) < totalFinal {
		ext.finalCells = make([]Cell, totalFinal)
	} else {
		ext.finalCells = ext.finalCells[:totalFinal]
	}

	for g := range numGroups {
		if err := cancellationCheckpoint(cancel, g); err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
		base := g * numSpecs
		row := ext.finalCells[base : base+numSpecs]
		keyBase := g * numGroupCols
		for i := range numSpecs {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				if sp.groupKeyIdx >= 0 && sp.groupKeyIdx < numGroupCols {
					row[i] = ext.groupKeys[keyBase+sp.groupKeyIdx]
				} else {
					row[i] = NullCell()
				}
				continue
			}
			st := &ext.states[base+i]
			beforeArena := len(ext.valArena)
			row[i], err = ext.finalizeCell(sp, st)
			if err != nil {
				releaseAll()
				return Cursor{}, 0, err
			}
			if added := int64(len(ext.valArena) - beforeArena); added > 0 {
				if err := reserveExtIntermediate(budget, &charged, "extended aggregate finalized values", added); err != nil {
					releaseAll()
					return Cursor{}, 0, err
				}
			}
		}
		if ext.having != nil && !ext.evalHaving(ext.having, row, args) {
			continue
		}
		ext.surviving = append(ext.surviving, int32(g))
	}

	off := 0
	if ext.offset != nil {
		off, err = resolveExtAggIntOperand(ext.offset, args)
		if err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
	}
	hasLim := ext.limit != nil
	lim := -1
	if hasLim {
		lim, err = resolveExtAggIntOperand(ext.limit, args)
		if err != nil {
			releaseAll()
			return Cursor{}, 0, err
		}
	}

	surviving := ext.surviving
	if len(ext.orderBy) > 0 && len(surviving) > 1 {
		topK := -1
		if hasLim && lim >= 0 {
			offClamped := max(off, 0)
			if lim == 0 {
				topK = 0
			} else if offClamped <= math.MaxInt-lim {
				topK = offClamped + lim
			}
		}
		cmpGroup := func(a, b int32) int {
			rowA := ext.finalCells[int(a)*numSpecs:]
			rowB := ext.finalCells[int(b)*numSpecs:]
			for _, ord := range ext.orderBy {
				ca, cb := rowA[ord.colIdx], rowB[ord.colIdx]
				aNull, bNull := ca.IsNull(), cb.IsNull()
				if aNull && bNull {
					continue
				}
				if aNull {
					if ord.nullsFirst {
						return -1
					}
					return 1
				}
				if bNull {
					if ord.nullsFirst {
						return 1
					}
					return -1
				}
				c := compareExtAggCells(ca, cb)
				if c != 0 {
					if ord.desc {
						return -c
					}
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if topK == 0 {
			surviving = surviving[:0]
		} else if topK > 0 && topK < len(surviving) {
			surviving, err = topNFuncCancelable(surviving, topK, cancel, cmpGroup)
			if err != nil {
				releaseAll()
				return Cursor{}, 0, err
			}
		} else {
			if err := cancellationError(cancel); err != nil {
				releaseAll()
				return Cursor{}, 0, err
			}
			slices.SortStableFunc(surviving, cmpGroup)
			if err := cancellationError(cancel); err != nil {
				releaseAll()
				return Cursor{}, 0, err
			}
		}
	}

	if off > 0 {
		if off >= len(surviving) {
			surviving = nil
		} else {
			surviving = surviving[off:]
		}
	}
	if hasLim && lim >= 0 && lim < len(surviving) {
		surviving = surviving[:lim]
	}

	vis := ext.visibleCount
	if vis == 0 {
		vis = numSpecs
	}
	out := &ext.result
	out.node.bind(e.Options.Memory)
	out.beginResultBudget(resRows, resBytes)
	if rootIntermediate {
		out.beginRootIntermediate(budget, 0)
		defer out.endRootIntermediate()
	}

	var resultPayload int64
	for _, g := range surviving {
		base := int(g) * numSpecs
		for i := range vis {
			resultPayload = saturatedBytes(resultPayload, resultCellPayloadBytes(ext.finalCells[base+i]))
		}
	}
	required, err := out.checkResultBudget(vis, len(surviving), resultPayload)
	if err != nil {
		releaseAll()
		return Cursor{}, 0, err
	}
	out.resultBytesUsed = required

	out.RowCount = len(surviving)
	if len(out.Columns) != vis {
		out.Columns = make([]ResultColumn, vis)
	}
	for i := range vis {
		out.Columns[i].Header = ext.specs[i].header
		cells := out.Columns[i].Cells
		if cap(cells) < len(surviving) {
			cells = make([]Cell, len(surviving))
		} else {
			cells = cells[:len(surviving)]
		}
		for r, g := range surviving {
			cells[r] = ext.finalCells[int(g)*numSpecs+i]
		}
		out.Columns[i].Cells = cells
	}

	// All returned Cells reference only ext.valArena; drop any oversized working
	// hash/staging slabs immediately and release their intermediate charge.
	ext.resetWorkingSlabs()
	if charged > 0 {
		budget.release(charged)
		charged = 0
	}

	cur, err := NewResultCursor(out)
	if err != nil {
		ext.resetExecution()
		return Cursor{}, 0, err
	}
	retained := int64(0)
	if rootIntermediate {
		retained = saturatedBytes(budget.used, out.resultBytesUsed)
	}
	return cur, retained, nil
}

func (ext *statementExtAgg) accumulateNumber(st *extAggState, cell Cell) error {
	if cell.Type() != TypeNumber {
		return nil
	}
	value := scalar{kind: kindNumber}
	if cell.raw != nil {
		value.num, value.raw = cell.raw, cell.raw
		if iv, ok := parseExactInt64JSON(cell.raw); ok {
			value.isInt, value.ival = true, iv
		}
	} else if iv, ok := cell.Int64(); ok {
		value.isInt, value.ival = true, iv
	} else {
		var spelled [32]byte
		value.num = cell.AppendJSON(spelled[:0])
		value.raw = value.num
		return st.num.accumulateNumber(aggSum, value, &ext.numBudget)
	}
	return st.num.accumulateNumber(aggSum, value, &ext.numBudget)
}

// finalizeCell produces one group's aggregate value. SUM and AVG are
// numeric, printed with PostgreSQL's scale like every other aggregate path.
func (ext *statementExtAgg) finalizeCell(sp *extAggColumnSpec, st *extAggState) (Cell, error) {
	if (sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && sp.argType.IsFloat() {
		if st.num.flags&aggFlagFloat8 == 0 || st.num.numN == 0 {
			return NullCell(), nil
		}
		sum := math.Float64frombits(uint64(st.num.smallCoeff))
		if sp.agg == sqlast.AggAvg {
			sum /= float64(st.num.numN)
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(sum)}, nil
	}
	if sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg {
		var cell Cell
		var err error
		ext.valArena, cell, err = numericAggregateCell(
			&ext.numeric, &st.num, sp.agg == sqlast.AggAvg, ext.valArena, &ext.numLease, &ext.numBudget,
		)
		return cell, err
	}
	return ext.finalizeState(sp, st), nil
}

func (ext *statementExtAgg) finalizeState(sp *extAggColumnSpec, st *extAggState) Cell {
	switch sp.agg {
	case sqlast.AggCount:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.count)}
	case sqlast.AggMin:
		if !st.hasMin {
			return NullCell()
		}
		return st.minCell
	case sqlast.AggMax:
		if !st.hasMax {
			return NullCell()
		}
		return st.maxCell
	case sqlast.AggStringAgg:
		if st.strHead == 0 {
			return NullCell()
		}
		var ordered []uint32
		if len(sp.orderCols) > 0 {
			ordered = ext.sortScratch[:0]
			for idx := st.strHead; idx != 0; idx = ext.strNodes[idx-1].next {
				ordered = append(ordered, idx)
			}
			slices.SortStableFunc(ordered, func(a, b uint32) int {
				return ext.compareOrderKeys(sp, ext.strNodes[a-1].order, ext.strNodes[b-1].order)
			})
			ext.sortScratch = ordered
		}
		rawStart := len(ext.valArena)
		ext.valArena = append(ext.valArena, '"')
		escaped := false
		sepBytes := byteview.Bytes(sp.separator)
		first := true
		appendOneStr := func(idx uint32) {
			if !first && len(sepBytes) > 0 {
				var sepEsc bool
				ext.valArena, sepEsc = appendJSONStringContent(ext.valArena, sepBytes)
				escaped = escaped || sepEsc
			}
			first = false
			nd := ext.strNodes[idx-1]
			var segEsc bool
			ext.valArena, segEsc = appendJSONStringContent(ext.valArena, ext.strArena[nd.off:nd.off+nd.length])
			escaped = escaped || segEsc
		}
		if len(sp.orderCols) > 0 {
			for _, idx := range ordered {
				appendOneStr(idx)
			}
		} else {
			for idx := st.strHead; idx != 0; idx = ext.strNodes[idx-1].next {
				appendOneStr(idx)
			}
		}
		ext.valArena = append(ext.valArena, '"')
		raw := ext.valArena[rawStart:len(ext.valArena):len(ext.valArena)]
		var text string
		if !escaped {
			text = byteview.String(raw[1 : len(raw)-1])
		} else {
			textStart := len(ext.valArena)
			first = true
			appendRawStr := func(idx uint32) {
				if !first && len(sepBytes) > 0 {
					ext.valArena = append(ext.valArena, sepBytes...)
				}
				first = false
				nd := ext.strNodes[idx-1]
				ext.valArena = append(ext.valArena, ext.strArena[nd.off:nd.off+nd.length]...)
			}
			if len(sp.orderCols) > 0 {
				for _, idx := range ordered {
					appendRawStr(idx)
				}
			} else {
				for idx := st.strHead; idx != 0; idx = ext.strNodes[idx-1].next {
					appendRawStr(idx)
				}
			}
			text = byteview.String(ext.valArena[textStart:len(ext.valArena):len(ext.valArena)])
		}
		return Cell{kind: TypeString, raw: raw, text: text}
	case sqlast.AggArrayAgg, sqlast.AggJsonAgg:
		if st.elemHead == 0 {
			return NullCell()
		}
		var ordered []uint32
		if len(sp.orderCols) > 0 {
			ordered = ext.sortScratch[:0]
			for idx := st.elemHead; idx != 0; idx = ext.elemNodes[idx-1].next {
				ordered = append(ordered, idx)
			}
			slices.SortStableFunc(ordered, func(a, b uint32) int {
				return ext.compareOrderKeys(sp, ext.elemNodes[a-1].order, ext.elemNodes[b-1].order)
			})
			ext.sortScratch = ordered
		}
		if sp.subscript > 0 {
			target := sp.subscript - 1
			if len(sp.orderCols) > 0 {
				if target >= len(ordered) {
					return NullCell()
				}
				return ext.elemNodes[ordered[target]-1].cell
			}
			cur := 0
			for idx := st.elemHead; idx != 0; idx = ext.elemNodes[idx-1].next {
				if cur == target {
					return ext.elemNodes[idx-1].cell
				}
				cur++
			}
			return NullCell()
		}
		start := len(ext.valArena)
		ext.valArena = append(ext.valArena, '[')
		first := true
		if len(sp.orderCols) > 0 {
			for _, idx := range ordered {
				if !first {
					ext.valArena = append(ext.valArena, ',')
				}
				first = false
				ext.valArena = ext.elemNodes[idx-1].cell.AppendJSON(ext.valArena)
			}
		} else {
			for idx := st.elemHead; idx != 0; idx = ext.elemNodes[idx-1].next {
				if !first {
					ext.valArena = append(ext.valArena, ',')
				}
				first = false
				ext.valArena = ext.elemNodes[idx-1].cell.AppendJSON(ext.valArena)
			}
		}
		ext.valArena = append(ext.valArena, ']')
		return Cell{kind: TypeJSON, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
	case sqlast.AggBoolAnd, sqlast.AggBoolOr:
		if !st.hasBool {
			return NullCell()
		}
		if st.boolVal {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	default:
		return NullCell()
	}
}

func appendJSONStringContent(dst []byte, s []byte) ([]byte, bool) {
	const hex = "0123456789abcdef"
	escaped := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		escaped = true
		if i > start {
			dst = append(dst, s[start:i]...)
		}
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return dst, escaped
}

func (ext *statementExtAgg) evalHaving(e *sqlast.Expr, row []Cell, args []any) bool {
	if e == nil {
		return true
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		for _, kid := range e.Kids {
			if !ext.evalHaving(kid, row, args) {
				return false
			}
		}
		return true
	case sqlast.ExprOr:
		for _, kid := range e.Kids {
			if ext.evalHaving(kid, row, args) {
				return true
			}
		}
		return false
	case sqlast.ExprNot:
		if len(e.Kids) == 1 {
			return !ext.evalHaving(e.Kids[0], row, args)
		}
		return false
	}
	colIdx, ok := ext.havingColMap[e]
	if !ok || colIdx < 0 || colIdx >= len(row) {
		return false
	}
	left := row[colIdx]
	switch e.Kind {
	case sqlast.ExprIsNull:
		if e.Negated {
			return !left.IsNull()
		}
		return left.IsNull()
	case sqlast.ExprCompare:
		if left.IsNull() {
			return false
		}
		right, rok := operandToExtAggCell(e.Value, args)
		if !rok || right.IsNull() {
			return false
		}
		c := compareExtAggCells(left, right)
		switch e.Op {
		case sqlast.OpEq:
			return c == 0
		case sqlast.OpNe:
			return c != 0
		case sqlast.OpLt:
			return c < 0
		case sqlast.OpLe:
			return c <= 0
		case sqlast.OpGt:
			return c > 0
		case sqlast.OpGe:
			return c >= 0
		}
	case sqlast.ExprBetween:
		if left.IsNull() || len(e.List) < 2 {
			return false
		}
		lo, lok := operandToExtAggCell(e.List[0], args)
		hi, hok := operandToExtAggCell(e.List[1], args)
		if !lok || !hok || lo.IsNull() || hi.IsNull() {
			return false
		}
		in := compareExtAggCells(left, lo) >= 0 && compareExtAggCells(left, hi) <= 0
		if e.Negated {
			return !in
		}
		return in
	case sqlast.ExprIn:
		if left.IsNull() {
			return false
		}
		matched := false
		for _, op := range e.List {
			v, vok := operandToExtAggCell(op, args)
			if vok && !v.IsNull() && compareExtAggCells(left, v) == 0 {
				matched = true
				break
			}
		}
		if e.Negated {
			return !matched
		}
		return matched
	}
	return false
}

func operandToExtAggCell(op sqlast.Operand, args []any) (Cell, bool) {
	switch op.Kind {
	case sqlast.OperandNull:
		return NullCell(), true
	case sqlast.OperandNumber:
		if v, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(v)}, true
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(op.Text)}, true
	case sqlast.OperandBool:
		if op.Bool {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
	case sqlast.OperandString:
		return Cell{kind: TypeString, text: op.Text}, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return Cell{}, false
		}
		return paramToExtAggCell(args[op.Ordinal])
	}
	return Cell{}, false
}

func paramToExtAggCell(v any) (Cell, bool) {
	if v == nil {
		return NullCell(), true
	}
	switch x := v.(type) {
	case bool:
		if x {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
	case *bool:
		if x == nil {
			return NullCell(), true
		}
		if *x {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}, true
		}
		return Cell{kind: TypeBool, raw: falseBytes}, true
	case int:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case int64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case *int64:
		if x == nil {
			return NullCell(), true
		}
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(*x)}, true
	case int32:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case int16:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case int8:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(x))}, true
	case uint64:
		if x <= math.MaxInt64 {
			return Cell{kind: TypeNumber, flag: cellInteger, word: x}, true
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: strconv.AppendUint(nil, x, 10)}, true
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: strconv.AppendUint(nil, uint64(x), 10)}, true
	case uint32:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case uint16:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case uint8:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(x)}, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(x)}, true
	case *float64:
		if x == nil {
			return NullCell(), true
		}
		if math.IsNaN(*x) || math.IsInf(*x, 0) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(*x)}, true
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(f)}, true
	case string:
		return Cell{kind: TypeString, text: x}, true
	case *string:
		if x == nil {
			return NullCell(), true
		}
		return Cell{kind: TypeString, text: *x}, true
	case Number:
		if iv, err := strconv.ParseInt(string(x), 10, 64); err == nil {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv)}, true
		}
		if !validJSONNumber(string(x)) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(string(x))}, true
	case *Number:
		if x == nil {
			return NullCell(), true
		}
		if iv, err := strconv.ParseInt(string(*x), 10, 64); err == nil {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv)}, true
		}
		if !validJSONNumber(string(*x)) {
			return Cell{}, false
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: byteview.Bytes(string(*x))}, true
	case []byte:
		c, err := ParseJSONCell(x)
		return c, err == nil
	}
	return Cell{}, false
}

func resolveExtAggIntOperand(op *sqlast.Operand, args []any) (int, error) {
	if op == nil {
		return 0, nil
	}
	if op.Kind == sqlast.OperandNumber {
		v, err := strconv.Atoi(op.Text)
		return v, err
	}
	if op.Kind == sqlast.OperandParam && op.Ordinal >= 0 && op.Ordinal < len(args) {
		switch v := args[op.Ordinal].(type) {
		case int:
			return v, nil
		case int64:
			return int(v), nil
		case *int64:
			if v != nil {
				return int(*v), nil
			}
		case float64:
			return int(v), nil
		case Number:
			return strconv.Atoi(string(v))
		}
	}
	return 0, nil
}

func compareExtAggCells(a, b Cell) int {
	if a.kind == TypeNumber && b.kind == TypeNumber {
		if a.flag&cellInteger != 0 && b.flag&cellInteger != 0 {
			return cmp.Compare(int64(a.word), int64(b.word))
		}
		var scratchA, scratchB [64]byte
		ba := a.raw
		if ba == nil {
			ba = a.AppendJSON(scratchA[:0])
		}
		bb := b.raw
		if bb == nil {
			bb = b.AppendJSON(scratchB[:0])
		}
		return filterterm.CompareValidatedJSONNumbers(ba, bb)
	}
	if a.kind == TypeString && b.kind == TypeString {
		return cmp.Compare(a.text, b.text)
	}
	if a.kind == TypeBool && b.kind == TypeBool {
		ba := a.flag&cellTrue != 0
		bb := b.flag&cellTrue != 0
		if ba == bb {
			return 0
		}
		if !ba {
			return -1
		}
		return 1
	}
	var scratchA, scratchB [64]byte
	ba := a.AppendJSON(scratchA[:0])
	bb := b.AppendJSON(scratchB[:0])
	return bytes.Compare(ba, bb)
}

// extExtremeReplaces reports whether cell replaces the current MIN or MAX
// cur: when it is strictly better under the argument's ordering, or equal
// but spelled differently, since PostgreSQL keeps the later of two equal
// inputs (see foldExtreme).
func extExtremeReplaces(kind sqlast.AggKind, o ExtremeOrder, cell, cur Cell) bool {
	var c int
	if o.Textual() && cell.kind == TypeString && cur.kind == TypeString {
		c = CompareExtremeText(o, cell.text, cur.text)
	} else {
		c = compareExtAggCells(cell, cur)
	}
	if kind == sqlast.AggMin {
		c = -c
	}
	if c != 0 {
		return c > 0
	}
	if cell.kind == TypeString && cur.kind == TypeString {
		return cell.text != cur.text
	}
	if cell.raw != nil && cur.raw != nil {
		return !bytes.Equal(cell.raw, cur.raw)
	}
	if cell.raw == nil && cur.raw == nil && cell.flag&cellInteger != 0 && cur.flag&cellInteger != 0 {
		return false
	}
	var scratchA, scratchB [64]byte
	return !bytes.Equal(cell.AppendJSON(scratchA[:0]), cur.AppendJSON(scratchB[:0]))
}

// compareOrderKeys compares two collected values by the ORDER BY keys that
// start at a and b.
func (ext *statementExtAgg) compareOrderKeys(sp *extAggColumnSpec, a, b uint32) int {
	for i, order := range sp.orderCols {
		if c := compareExtAggOrderCells(ext.orderKeys[int(a)+i], ext.orderKeys[int(b)+i], order.desc, order.nullsFirst); c != 0 {
			return c
		}
	}
	return 0
}

func compareExtAggOrderCells(a, b Cell, desc, nullsFirst bool) int {
	aNull, bNull := a.IsNull(), b.IsNull()
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull {
			if nullsFirst {
				return -1
			}
			return 1
		}
		if nullsFirst {
			return 1
		}
		return -1
	}
	c := compareExtAggCells(a, b)
	if desc {
		return -c
	}
	return c
}

// sameAggregateOutput reports whether a plain aggregate sort key (no FILTER,
// separator, or inner ORDER BY) computes the same value as an aggregate
// output column.
func sameAggregateOutput(col *sqlast.ResultColumn, key *sqlast.ScalarExpr) bool {
	if key.Kind != sqlast.ScalarAggregate || len(key.Whens) != 0 || key.Value.Text != "" ||
		col.Agg != key.Agg || col.Scalar != nil || col.Window != nil ||
		col.AggDistinct != key.TypedConstant || col.AggFilter != nil ||
		col.AggSeparator != "" || len(col.AggOrder) != 0 {
		return false
	}
	if col.Path == nil || key.Path == nil {
		return col.Path == nil && key.Path == nil
	}
	return col.Path.Spec() == key.Path.Spec() && col.Path.Source == key.Path.Source
}

// withHiddenExtAggOrderColumns appends a hidden output column for each ORDER
// BY term that names no SELECT-list output (a GROUP BY key or an aggregate),
// so the grouped rows sort by it; the statement exposes only the authored
// outputs. The authored tree is not modified.
func withHiddenExtAggOrderColumns(tree *sqlast.SelectStmt) *sqlast.SelectStmt {
	var out *sqlast.SelectStmt
	for i := range tree.OrderBy {
		term := &tree.OrderBy[i]
		if term.Output > 0 {
			continue
		}
		columns := tree.Columns
		if out != nil {
			columns = out.Columns
		}
		if extAggOrderColumn(columns, term) >= 0 {
			continue
		}
		var hidden sqlast.ResultColumn
		switch {
		case term.Path != nil:
			hidden = sqlast.ResultColumn{Path: term.Path, Pos: term.Path.Pos}
		case term.Scalar != nil && term.Scalar.Kind == sqlast.ScalarAggregate &&
			len(term.Scalar.Whens) == 0 && term.Scalar.Value.Text == "":
			hidden = sqlast.ResultColumn{
				Agg: term.Scalar.Agg, Path: term.Scalar.Path,
				AggDistinct: term.Scalar.TypedConstant, Pos: term.Scalar.Pos,
			}
		case term.Scalar != nil && term.Scalar.Kind == sqlast.ScalarPath && term.Scalar.Path != nil:
			hidden = sqlast.ResultColumn{Path: term.Scalar.Path, Pos: term.Scalar.Pos}
		case term.Scalar != nil:
			hidden = sqlast.ResultColumn{Scalar: term.Scalar, Pos: term.Scalar.Pos}
		default:
			continue
		}
		if out == nil {
			copied := *tree
			copied.Columns = append([]sqlast.ResultColumn(nil), tree.Columns...)
			out = &copied
		}
		out.Columns = append(out.Columns, hidden)
	}
	if out == nil {
		return tree
	}
	return out
}

// extAggOrderColumn answers the output column an ORDER BY term sorts by, or -1.
func extAggOrderColumn(columns []sqlast.ResultColumn, term *sqlast.OrderTerm) int {
	if term.Output > 0 && term.Output <= len(columns) {
		return term.Output - 1
	}
	if term.Path != nil {
		spec := term.Path.Spec()
		for i, col := range columns {
			if (col.Alias != "" && col.Alias == spec) ||
				(col.Agg == sqlast.AggNone && col.Path != nil && col.Path.Spec() == spec &&
					col.Path.Source == term.Path.Source) {
				return i
			}
		}
		return -1
	}
	if term.Scalar != nil {
		for i := range columns {
			col := &columns[i]
			if col.Scalar != nil && sqlast.SameScalarExpr(col.Scalar, term.Scalar) ||
				sameAggregateOutput(col, term.Scalar) ||
				term.Scalar.Kind == sqlast.ScalarPath && term.Scalar.Path != nil &&
					col.Agg == sqlast.AggNone && col.Scalar == nil && col.Path != nil &&
					col.Path.Spec() == term.Scalar.Path.Spec() && col.Path.Source == term.Scalar.Path.Source {
				return i
			}
		}
	}
	return -1
}
