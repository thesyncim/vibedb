package query

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/colview"
)

// ErrYannakakisUnsupportedColKind reports a colview join key column kind not
// yet bridged directly by YannakakisLiveRunner (currently ColInt64 and
// ColDictText are supported with exact semantics).
var ErrYannakakisUnsupportedColKind = errors.New("query: yannakakis unsupported colview key kind")

// YannakakisColEdge identifies one rooted parent -> child equi-join edge in
// terms of colview.TableView column indices.
type YannakakisColEdge struct {
	Parent    int
	Child     int
	ParentCol int
	ChildCol  int
}

// YannakakisColQuery binds a rooted acyclic join tree directly over
// internal/colview TableView snapshots. Active is an optional per-table
// LSB-first base-filter bitset (nil means all rows start active).
type YannakakisColQuery struct {
	Root   int
	Tables []colview.TableView
	Edges  []YannakakisColEdge
	Active [][]uint64
}

// yannakakisBytesDict interns byte slices from paired ColDictText dictionaries
// into canonical int64 join IDs using a reusable pointer-free open-addressed
// hash table (zero string or map allocations on warm calls).
type yannakakisBytesDict struct {
	entries [][]byte
	slots   []uint32 // 1-based index into entries; 0 = empty
	gen     []uint32
	curGen  uint32
	mask    uint64
}

func (d *yannakakisBytesDict) reset(expected int) {
	d.entries = d.entries[:0]
	need := expected * 2
	if need < 16 {
		need = 16
	}
	capPow2 := 1 << nextPow2Bits(need)
	if len(d.slots) < capPow2 {
		d.slots = make([]uint32, capPow2)
		d.gen = make([]uint32, capPow2)
		d.curGen = 1
	} else {
		d.curGen++
		if d.curGen == 0 {
			clear(d.gen)
			d.curGen = 1
		}
	}
	d.mask = uint64(len(d.slots) - 1)
}

func (d *yannakakisBytesDict) intern(b []byte) int64 {
	h := yannakakisHashBytes(b)
	g := d.curGen
	pos := h & d.mask
	for {
		if d.gen[pos] != g {
			id := uint32(len(d.entries) + 1)
			d.entries = append(d.entries, b)
			d.gen[pos] = g
			d.slots[pos] = id
			return int64(id)
		}
		idx := d.slots[pos] - 1
		if bytes.Equal(d.entries[idx], b) {
			return int64(idx + 1)
		}
		pos = (pos + 1) & d.mask
	}
}

func yannakakisHashBytes(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func nextPow2Bits(n int) uint {
	var p uint
	for (1 << p) < n {
		p++
	}
	return p
}

// YannakakisLiveRunner bridges internal/colview multi-table star, chain, and
// snowflake queries directly into YannakakisScratch with 0 B/op and 0 allocs/op
// on warm calls. Int64 columns alias TableView slices zero-copy; ColDictText
// columns are unified into canonical per-edge integer IDs in reusable scratch.
// A single instance is not safe for concurrent use by multiple goroutines.
type YannakakisLiveRunner struct {
	rowCounts    []int
	edges        []YannakakisJoinEdge
	dict         yannakakisBytesDict
	pMap         [][]int64
	cMap         [][]int64
	pKeys        [][]int64
	cKeys        [][]int64
	plan         YannakakisPlan
	scratch      YannakakisScratch
	lastPrepared bool
}

// prepare validates q and populates r.plan reusing all scratch buffers.
func (r *YannakakisLiveRunner) prepare(q *YannakakisColQuery) error {
	r.lastPrepared = false
	if q == nil || len(q.Tables) == 0 {
		return ErrYannakakisInvalidTree
	}
	n := len(q.Tables)
	m := len(q.Edges)
	if q.Root < 0 || q.Root >= n || m != n-1 {
		return ErrYannakakisInvalidTree
	}
	if q.Active != nil && len(q.Active) != n {
		return ErrYannakakisInvalidTree
	}

	if cap(r.rowCounts) < n {
		r.rowCounts = make([]int, n)
	}
	r.rowCounts = r.rowCounts[:n]
	for i := range n {
		rc := q.Tables[i].Len()
		if rc < 0 {
			return ErrYannakakisInvalidTree
		}
		r.rowCounts[i] = rc
	}

	if cap(r.edges) < m {
		r.edges = make([]YannakakisJoinEdge, m)
		r.pMap = make([][]int64, m)
		r.cMap = make([][]int64, m)
		r.pKeys = make([][]int64, m)
		r.cKeys = make([][]int64, m)
	} else {
		r.edges = r.edges[:m]
		r.pMap = r.pMap[:m]
		r.cMap = r.cMap[:m]
		r.pKeys = r.pKeys[:m]
		r.cKeys = r.cKeys[:m]
	}

	for ei := range m {
		ce := q.Edges[ei]
		if ce.Parent < 0 || ce.Parent >= n || ce.Child < 0 || ce.Child >= n {
			return ErrYannakakisInvalidTree
		}
		pCol, ok := q.Tables[ce.Parent].Col(ce.ParentCol)
		if !ok || pCol.RowCount != r.rowCounts[ce.Parent] {
			return ErrYannakakisBadKeyLen
		}
		cCol, ok := q.Tables[ce.Child].Col(ce.ChildCol)
		if !ok || cCol.RowCount != r.rowCounts[ce.Child] {
			return ErrYannakakisBadKeyLen
		}
		if err := pCol.Validate(); err != nil {
			return err
		}
		if err := cCol.Validate(); err != nil {
			return err
		}
		if pCol.Kind != cCol.Kind {
			return ErrYannakakisUnsupportedColKind
		}

		switch pCol.Kind {
		case colview.ColInt64:
			r.edges[ei] = YannakakisJoinEdge{
				Parent:      ce.Parent,
				Child:       ce.Child,
				ParentKeys:  pCol.Ints[:pCol.RowCount],
				ParentNulls: pCol.Nulls,
				ChildKeys:   cCol.Ints[:cCol.RowCount],
				ChildNulls:  cCol.Nulls,
			}

		case colview.ColDictText:
			// Unify both dictionaries into canonical int64 IDs once per edge.
			r.dict.reset(len(pCol.Dict) + len(cCol.Dict))
			pm := growInt64Slice(r.pMap[ei], len(pCol.Dict))
			for i, b := range pCol.Dict {
				pm[i] = r.dict.intern(b)
			}
			cm := growInt64Slice(r.cMap[ei], len(cCol.Dict))
			for i, b := range cCol.Dict {
				cm[i] = r.dict.intern(b)
			}
			r.pMap[ei] = pm
			r.cMap[ei] = cm

			pk := growInt64Slice(r.pKeys[ei], pCol.RowCount)
			pHasNulls := len(pCol.Nulls) > 0
			for row := range pCol.RowCount {
				if pHasNulls && colview.IsNullBit(pCol.Nulls, row) {
					pk[row] = 0
					continue
				}
				code := pCol.DictCodes[row]
				if uint64(code) >= uint64(len(pm)) {
					return colview.ErrInvalidShape
				}
				pk[row] = pm[code]
			}
			ck := growInt64Slice(r.cKeys[ei], cCol.RowCount)
			cHasNulls := len(cCol.Nulls) > 0
			for row := range cCol.RowCount {
				if cHasNulls && colview.IsNullBit(cCol.Nulls, row) {
					ck[row] = 0
					continue
				}
				code := cCol.DictCodes[row]
				if uint64(code) >= uint64(len(cm)) {
					return colview.ErrInvalidShape
				}
				ck[row] = cm[code]
			}
			r.pKeys[ei] = pk
			r.cKeys[ei] = ck
			r.edges[ei] = YannakakisJoinEdge{
				Parent:      ce.Parent,
				Child:       ce.Child,
				ParentKeys:  pk,
				ParentNulls: pCol.Nulls,
				ChildKeys:   ck,
				ChildNulls:  cCol.Nulls,
			}

		default:
			return ErrYannakakisUnsupportedColKind
		}
	}

	r.plan = YannakakisPlan{
		Root:      q.Root,
		NodeCount: n,
		RowCounts: r.rowCounts,
		Edges:     r.edges,
		Active:    q.Active,
	}
	r.lastPrepared = true
	return nil
}

func growInt64Slice(dst []int64, n int) []int64 {
	if cap(dst) < n {
		return make([]int64, n)
	}
	return dst[:n]
}

// Reduce executes dual-pass Yannakakis semi-join reduction directly over q's
// colview tables. Warm calls with matching or smaller dimensions allocate
// 0 B/op and 0 allocs/op.
func (r *YannakakisLiveRunner) Reduce(q *YannakakisColQuery) (YannakakisStats, error) {
	if err := r.prepare(q); err != nil {
		return YannakakisStats{}, err
	}
	return r.scratch.Reduce(&r.plan)
}

// Enumerate streams every surviving full join tuple via emit(rows), where
// rows[node] is the matched row index inside q.Tables[node]. The rows slice
// is owned by runner scratch and reused across callbacks. Must be called after
// Reduce on the same query.
func (r *YannakakisLiveRunner) Enumerate(emit func(rows []int) bool) (int, error) {
	if !r.lastPrepared {
		return 0, ErrYannakakisInvalidTree
	}
	return r.scratch.Enumerate(&r.plan, emit)
}

// VerifyZeroDangling verifies that 0 dangling rows remain after Reduce.
func (r *YannakakisLiveRunner) VerifyZeroDangling() (int, error) {
	if !r.lastPrepared {
		return 0, ErrYannakakisInvalidTree
	}
	return r.scratch.VerifyZeroDangling(&r.plan)
}

// ActiveCount returns the surviving row count for table node after Reduce.
func (r *YannakakisLiveRunner) ActiveCount(node int) int {
	return r.scratch.ActiveCount(node)
}

// IsActive reports whether row in table node survived dual-pass Reduce.
func (r *YannakakisLiveRunner) IsActive(node, row int) bool {
	return r.scratch.IsActive(node, row)
}

// ActiveBitset returns the surviving LSB-first active-row bitset for table node.
func (r *YannakakisLiveRunner) ActiveBitset(node int) []uint64 {
	return r.scratch.ActiveBitset(node)
}
