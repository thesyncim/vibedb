package query

import (
	"slices"
)

// --- 1. ZSetBatch: Flat Pointer-Free (noscan) Weighted Multiset Delta --------

// ZSetEntry is a flat, pointer-free weighted relational tuple (row * weight).
// Weight is +1 for insert, -1 for delete, and (-1 old, +1 new) for update.
type ZSetEntry struct {
	JoinKey  int64
	GroupKey int64
	Val      int64
	Weight   int64
}

// ZSetBatch stores a reusable flat slice of ZSetEntry deltas with zero GC
// pointers (noscan) and zero-alloc warm Consolidate/Reset.
type ZSetBatch struct {
	Entries []ZSetEntry
}

// Reset clears the batch while preserving backing capacity.
func (b *ZSetBatch) Reset() {
	b.Entries = b.Entries[:0]
}

// Add appends e when e.Weight != 0.
func (b *ZSetBatch) Add(e ZSetEntry) {
	if e.Weight == 0 {
		return
	}
	b.Entries = append(b.Entries, e)
}

// Insert appends a +1 weighted row.
func (b *ZSetBatch) Insert(joinKey, groupKey, val int64) {
	b.Entries = append(b.Entries, ZSetEntry{
		JoinKey:  joinKey,
		GroupKey: groupKey,
		Val:      val,
		Weight:   1,
	})
}

// Delete appends a -1 weighted row.
func (b *ZSetBatch) Delete(joinKey, groupKey, val int64) {
	b.Entries = append(b.Entries, ZSetEntry{
		JoinKey:  joinKey,
		GroupKey: groupKey,
		Val:      val,
		Weight:   -1,
	})
}

// Update appends a (-1 old, +1 new) pair.
func (b *ZSetBatch) Update(oldJoin, oldGrp, oldVal, newJoin, newGrp, newVal int64) {
	if oldJoin == newJoin && oldGrp == newGrp && oldVal == newVal {
		return
	}
	b.Entries = append(b.Entries,
		ZSetEntry{JoinKey: oldJoin, GroupKey: oldGrp, Val: oldVal, Weight: -1},
		ZSetEntry{JoinKey: newJoin, GroupKey: newGrp, Val: newVal, Weight: 1},
	)
}

func compareZSetKey(a, b ZSetEntry) int {
	if a.JoinKey != b.JoinKey {
		if a.JoinKey < b.JoinKey {
			return -1
		}
		return 1
	}
	if a.GroupKey != b.GroupKey {
		if a.GroupKey < b.GroupKey {
			return -1
		}
		return 1
	}
	if a.Val != b.Val {
		if a.Val < b.Val {
			return -1
		}
		return 1
	}
	return 0
}

// Consolidate canonically sorts Entries by (JoinKey, GroupKey, Val), sums
// weights for identical rows, and cancels zero-weight pairs in place (0 allocs warm).
func (b *ZSetBatch) Consolidate() {
	n := len(b.Entries)
	if n == 0 {
		return
	}
	if n == 1 {
		if b.Entries[0].Weight == 0 {
			b.Entries = b.Entries[:0]
		}
		return
	}
	slices.SortFunc(b.Entries, compareZSetKey)
	out := 0
	for i := 0; i < n; {
		cur := b.Entries[i]
		w := cur.Weight
		j := i + 1
		for j < n && compareZSetKey(cur, b.Entries[j]) == 0 {
			w += b.Entries[j].Weight
			j++
		}
		if w != 0 {
			cur.Weight = w
			b.Entries[out] = cur
			out++
		}
		i = j
	}
	b.Entries = b.Entries[:out]
}

// Negate flips the sign of every entry weight in place.
func (b *ZSetBatch) Negate() {
	for i := range b.Entries {
		b.Entries[i].Weight = -b.Entries[i].Weight
	}
}

// --- 2. Linear DBSP Operators (Filter, Project) ------------------------------

// DBSPFilter applies a linear selection operator directly to a Z-set delta:
// delta(sigma(R)) = sigma(delta(R)). Allocates 0 B/op warm.
func DBSPFilter(src, dst *ZSetBatch, pred func(ZSetEntry) bool) {
	dst.Reset()
	if src == nil || pred == nil {
		return
	}
	for _, e := range src.Entries {
		if e.Weight != 0 && pred(e) {
			dst.Entries = append(dst.Entries, e)
		}
	}
}

// DBSPProject applies a linear projection/transform directly to a Z-set delta:
// delta(pi(R)) = pi(delta(R)), preserving weights. Allocates 0 B/op warm.
func DBSPProject(src, dst *ZSetBatch, fn func(ZSetEntry) ZSetEntry) {
	dst.Reset()
	if src == nil || fn == nil {
		return
	}
	for _, e := range src.Entries {
		if e.Weight == 0 {
			continue
		}
		out := fn(e)
		out.Weight = e.Weight
		dst.Entries = append(dst.Entries, out)
	}
}

// --- 3. Pointer-Free Indexed Relation Trace for O(|delta|) Equi-Join ---------

func ivmHashI64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func ivmHashTuple(j, g, v int64) uint64 {
	h := ivmHashI64(j)
	h ^= ivmHashI64(int64(uint64(g) ^ 0x9e3779b97f4a7c15))
	h ^= ivmHashI64(int64(uint64(v) ^ 0x517cc1b727220a95))
	return h
}

type ivmStoredRow struct {
	joinKey   int64
	groupKey  int64
	val       int64
	weight    int64
	prevByKey int32
	nextByKey int32
	live      bool
}

type ivmKeyBucket struct {
	key  int64
	head int32 // -1 empty/unlinked; else first slot in doubly-linked chain
	used uint8 // 0=empty, 1=live, 2=tombstone
}

type ivmRowBucket struct {
	slot int32
	used uint8 // 0=empty, 1=live, 2=tombstone
}

// ivmRelation is a 100% pointer-free (noscan) indexed Z-set trace supporting
// O(1) insert/update/delete and O(multiplicity(key)) equi-join probing with
// zero heap allocations once warmed.
type ivmRelation struct {
	rows       []ivmStoredRow
	freeList   []int32
	keyBuckets []ivmKeyBucket
	keyMask    uint64
	keyUsed    int
	keyLive    int
	rowBuckets []ivmRowBucket
	rowMask    uint64
	rowUsed    int
	rowLive    int
}

func newIVMRelation(capHint int) ivmRelation {
	if capHint < 64 {
		capHint = 64
	}
	sz := 1
	for sz < capHint*2 {
		sz <<= 1
	}
	r := ivmRelation{
		rows:       make([]ivmStoredRow, 0, capHint),
		freeList:   make([]int32, 0, 64),
		keyBuckets: make([]ivmKeyBucket, sz),
		keyMask:    uint64(sz - 1),
		rowBuckets: make([]ivmRowBucket, sz),
		rowMask:    uint64(sz - 1),
	}
	for i := range sz {
		r.keyBuckets[i].head = -1
		r.rowBuckets[i].slot = -1
	}
	return r
}

func (r *ivmRelation) growKeyHT() {
	old := r.keyBuckets
	newSz := len(old) * 2
	if r.keyLive*4 < len(old) {
		newSz = len(old)
	}
	if newSz < 128 {
		newSz = 128
	}
	r.keyBuckets = make([]ivmKeyBucket, newSz)
	r.keyMask = uint64(newSz - 1)
	r.keyUsed = 0
	r.keyLive = 0
	for i := range newSz {
		r.keyBuckets[i].head = -1
	}
	for i := range old {
		if old[i].used == 1 && old[i].head >= 0 {
			idx := ivmHashI64(old[i].key) & r.keyMask
			for r.keyBuckets[idx].used != 0 {
				idx = (idx + 1) & r.keyMask
			}
			r.keyBuckets[idx] = old[i]
			r.keyUsed++
			r.keyLive++
		}
	}
}

func (r *ivmRelation) growRowHT() {
	old := r.rowBuckets
	newSz := len(old) * 2
	if r.rowLive*4 < len(old) {
		newSz = len(old)
	}
	if newSz < 128 {
		newSz = 128
	}
	r.rowBuckets = make([]ivmRowBucket, newSz)
	r.rowMask = uint64(newSz - 1)
	r.rowUsed = 0
	r.rowLive = 0
	for i := range newSz {
		r.rowBuckets[i].slot = -1
	}
	for i := range old {
		if old[i].used == 1 {
			s := old[i].slot
			row := &r.rows[s]
			if !row.live {
				continue
			}
			idx := ivmHashTuple(row.joinKey, row.groupKey, row.val) & r.rowMask
			for r.rowBuckets[idx].used != 0 {
				idx = (idx + 1) & r.rowMask
			}
			r.rowBuckets[idx] = ivmRowBucket{slot: s, used: 1}
			r.rowUsed++
			r.rowLive++
		}
	}
}

func (r *ivmRelation) findKeyBucket(key int64) int {
	idx := ivmHashI64(key) & r.keyMask
	for {
		b := &r.keyBuckets[idx]
		if b.used == 0 {
			return -1
		}
		if b.used == 1 && b.key == key {
			return int(idx)
		}
		idx = (idx + 1) & r.keyMask
	}
}

func (r *ivmRelation) ensureKeyBucket(key int64) int {
	if (r.keyUsed+1)*10 >= len(r.keyBuckets)*7 {
		r.growKeyHT()
	}
	idx := ivmHashI64(key) & r.keyMask
	firstTomb := -1
	for {
		b := &r.keyBuckets[idx]
		if b.used == 0 {
			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
			} else {
				r.keyUsed++
			}
			r.keyBuckets[target] = ivmKeyBucket{key: key, head: -1, used: 1}
			r.keyLive++
			return target
		}
		if b.used == 1 && b.key == key {
			return int(idx)
		}
		if b.used == 2 && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & r.keyMask
	}
}

func (r *ivmRelation) headForKey(key int64) int32 {
	bi := r.findKeyBucket(key)
	if bi < 0 {
		return -1
	}
	return r.keyBuckets[bi].head
}

func (r *ivmRelation) applyEntry(e ZSetEntry) {
	if e.Weight == 0 {
		return
	}
	if (r.rowUsed+1)*10 >= len(r.rowBuckets)*7 {
		r.growRowHT()
	}
	idx := ivmHashTuple(e.JoinKey, e.GroupKey, e.Val) & r.rowMask
	firstTomb := -1
	for {
		rb := &r.rowBuckets[idx]
		if rb.used == 0 {
			// Insert brand-new tuple.
			var slot int32
			if fn := len(r.freeList); fn > 0 {
				slot = r.freeList[fn-1]
				r.freeList = r.freeList[:fn-1]
			} else {
				slot = int32(len(r.rows))
				r.rows = append(r.rows, ivmStoredRow{})
			}
			kbIdx := r.ensureKeyBucket(e.JoinKey)
			oldHead := r.keyBuckets[kbIdx].head
			r.rows[slot] = ivmStoredRow{
				joinKey:   e.JoinKey,
				groupKey:  e.GroupKey,
				val:       e.Val,
				weight:    e.Weight,
				prevByKey: -1,
				nextByKey: oldHead,
				live:      true,
			}
			if oldHead >= 0 {
				r.rows[oldHead].prevByKey = slot
			}
			r.keyBuckets[kbIdx].head = slot

			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
			} else {
				r.rowUsed++
			}
			r.rowBuckets[target] = ivmRowBucket{slot: slot, used: 1}
			r.rowLive++
			return
		}
		if rb.used == 1 {
			row := &r.rows[rb.slot]
			if row.joinKey == e.JoinKey && row.groupKey == e.GroupKey && row.val == e.Val {
				row.weight += e.Weight
				if row.weight == 0 {
					// Cancel & recycle slot in O(1)!
					slot := rb.slot
					if row.prevByKey >= 0 {
						r.rows[row.prevByKey].nextByKey = row.nextByKey
					} else {
						if kbIdx := r.findKeyBucket(row.joinKey); kbIdx >= 0 {
							r.keyBuckets[kbIdx].head = row.nextByKey
							if row.nextByKey < 0 {
								r.keyBuckets[kbIdx].used = 2
								r.keyLive--
							}
						}
					}
					if row.nextByKey >= 0 {
						r.rows[row.nextByKey].prevByKey = row.prevByKey
					}
					row.live = false
					rb.slot = -1
					rb.used = 2
					r.rowLive--
					r.freeList = append(r.freeList, slot)
				}
				return
			}
		} else if rb.used == 2 && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & r.rowMask
	}
}

// --- 4. DBSP Bilinear Equi-Join: d(A ⋈ B) = dA ⋈ B_old + A_new ⋈ dB ----------

// DBSPJoin maintains an exact incremental inner equi-join over two indexed
// Z-set traces A and B in O(|dA| + |dB|) time, 0 B/op, 0 allocs/op warm.
type DBSPJoin struct {
	a       ivmRelation
	b       ivmRelation
	combine func(a, b ZSetEntry) ZSetEntry
}

// NewDBSPJoin creates an incremental equi-join. capHint pre-sizes both traces.
// combine maps a matched (a, b) pair to the emitted output ZSetEntry (Weight is
// automatically set to a.Weight * b.Weight).
func NewDBSPJoin(capHint int, combine func(a, b ZSetEntry) ZSetEntry) *DBSPJoin {
	if combine == nil {
		combine = func(a, b ZSetEntry) ZSetEntry {
			return ZSetEntry{
				JoinKey:  a.JoinKey,
				GroupKey: b.GroupKey,
				Val:      a.Val + b.Val,
			}
		}
	}
	return &DBSPJoin{
		a:       newIVMRelation(capHint),
		b:       newIVMRelation(capHint),
		combine: combine,
	}
}

// Step applies (deltaA, deltaB) and appends the exact join output delta to out.
// Exact DBSP identity: (dA ⋈ B_old) + ((A_old + dA) ⋈ dB).
// Allocates 0 B/op, 0 allocs/op warm.
func (j *DBSPJoin) Step(deltaA, deltaB, out *ZSetBatch) {
	if out != nil {
		out.Reset()
	}
	if deltaA != nil && len(deltaA.Entries) > 0 {
		// 1. dA ⋈ B_old
		if out != nil {
			for _, ea := range deltaA.Entries {
				if ea.Weight == 0 {
					continue
				}
				for s := j.b.headForKey(ea.JoinKey); s >= 0; s = j.b.rows[s].nextByKey {
					rb := &j.b.rows[s]
					eb := ZSetEntry{JoinKey: rb.joinKey, GroupKey: rb.groupKey, Val: rb.val, Weight: rb.weight}
					res := j.combine(ea, eb)
					res.Weight = ea.Weight * eb.Weight
					out.Add(res)
				}
			}
		}
		// 2. Advance A -> A_new = A_old + dA
		for _, ea := range deltaA.Entries {
			j.a.applyEntry(ea)
		}
	}
	if deltaB != nil && len(deltaB.Entries) > 0 {
		// 3. A_new ⋈ dB
		if out != nil {
			for _, eb := range deltaB.Entries {
				if eb.Weight == 0 {
					continue
				}
				for s := j.a.headForKey(eb.JoinKey); s >= 0; s = j.a.rows[s].nextByKey {
					ra := &j.a.rows[s]
					ea := ZSetEntry{JoinKey: ra.joinKey, GroupKey: ra.groupKey, Val: ra.val, Weight: ra.weight}
					res := j.combine(ea, eb)
					res.Weight = ea.Weight * eb.Weight
					out.Add(res)
				}
			}
		}
		// 4. Advance B -> B_new = B_old + dB
		for _, eb := range deltaB.Entries {
			j.b.applyEntry(eb)
		}
	}
}

// --- 5. Pointer-Free Arena Treaps (Exact MIN/MAX & O(log G) Top-K) -----------

func ivmTreapPrio(key int64) uint64 {
	x := uint64(key) + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

type ivmValNode struct {
	val   int64
	mult  int64
	prio  uint64
	left  int32
	right int32
}

// ivmValTreap tracks exact value multiplicities inside one GROUP BY group for
// exact O(log d) MIN/MAX maintenance under arbitrary inserts and deletes.
// 100% pointer-free (noscan) and zero-alloc warm.
type ivmValTreap struct {
	nodes []ivmValNode
	free  []int32
}

func (t *ivmValTreap) alloc(val, mult int64) int32 {
	var id int32
	if n := len(t.free); n > 0 {
		id = t.free[n-1]
		t.free = t.free[:n-1]
	} else {
		id = int32(len(t.nodes))
		t.nodes = append(t.nodes, ivmValNode{})
	}
	t.nodes[id] = ivmValNode{
		val:   val,
		mult:  mult,
		prio:  ivmTreapPrio(val),
		left:  -1,
		right: -1,
	}
	return id
}

func (t *ivmValTreap) merge(a, b int32) int32 {
	if a < 0 {
		return b
	}
	if b < 0 {
		return a
	}
	if t.nodes[a].prio > t.nodes[b].prio {
		t.nodes[a].right = t.merge(t.nodes[a].right, b)
		return a
	}
	t.nodes[b].left = t.merge(a, t.nodes[b].left)
	return b
}

func (t *ivmValTreap) addDelta(root int32, val, delta int64) int32 {
	if delta == 0 {
		return root
	}
	if root < 0 {
		return t.alloc(val, delta)
	}
	n := &t.nodes[root]
	if val == n.val {
		n.mult += delta
		if n.mult == 0 {
			l, r := n.left, n.right
			t.free = append(t.free, root)
			return t.merge(l, r)
		}
		return root
	}
	if val < n.val {
		nl := t.addDelta(n.left, val, delta)
		t.nodes[root].left = nl
		if nl >= 0 && t.nodes[nl].prio > t.nodes[root].prio {
			// Rotate right.
			t.nodes[root].left = t.nodes[nl].right
			t.nodes[nl].right = root
			return nl
		}
		return root
	}
	nr := t.addDelta(n.right, val, delta)
	t.nodes[root].right = nr
	if nr >= 0 && t.nodes[nr].prio > t.nodes[root].prio {
		// Rotate left.
		t.nodes[root].right = t.nodes[nr].left
		t.nodes[nr].left = root
		return nr
	}
	return root
}

// findMinPos returns the smallest value with mult > 0 (exact even if transient
// negative-weight nodes exist in a non-bag Z-set).
func (t *ivmValTreap) findMinPos(root int32) (int64, bool) {
	if root < 0 {
		return 0, false
	}
	n := &t.nodes[root]
	if v, ok := t.findMinPos(n.left); ok {
		return v, true
	}
	if n.mult > 0 {
		return n.val, true
	}
	return t.findMinPos(n.right)
}

func (t *ivmValTreap) findMaxPos(root int32) (int64, bool) {
	if root < 0 {
		return 0, false
	}
	n := &t.nodes[root]
	if v, ok := t.findMaxPos(n.right); ok {
		return v, true
	}
	if n.mult > 0 {
		return n.val, true
	}
	return t.findMaxPos(n.left)
}

func (t *ivmValTreap) freeSubtree(root int32) {
	if root < 0 {
		return
	}
	l, r := t.nodes[root].left, t.nodes[root].right
	t.freeSubtree(l)
	t.freeSubtree(r)
	t.free = append(t.free, root)
}

// Rank treap orders live groups by (Sum DESC, GroupKey ASC) for O(K + log G) Top-K.
type ivmRankNode struct {
	sum   int64
	key   int64
	slot  int32
	prio  uint64
	left  int32
	right int32
}

type ivmRankTreap struct {
	nodes []ivmRankNode
	free  []int32
	root  int32
}

func newIVMRankTreap(capHint int) ivmRankTreap {
	return ivmRankTreap{
		nodes: make([]ivmRankNode, 0, max(capHint, 32)),
		free:  make([]int32, 0, 16),
		root:  -1,
	}
}

func ivmRankLess(sumA, keyA, sumB, keyB int64) bool {
	if sumA != sumB {
		return sumA > sumB // higher sum comes first
	}
	return keyA < keyB // tie-break ascending by GroupKey
}

func (rt *ivmRankTreap) alloc(sum, key int64, slot int32) int32 {
	var id int32
	if n := len(rt.free); n > 0 {
		id = rt.free[n-1]
		rt.free = rt.free[:n-1]
	} else {
		id = int32(len(rt.nodes))
		rt.nodes = append(rt.nodes, ivmRankNode{})
	}
	rt.nodes[id] = ivmRankNode{
		sum:   sum,
		key:   key,
		slot:  slot,
		prio:  ivmTreapPrio(key ^ (sum * 0x9e3779b9)),
		left:  -1,
		right: -1,
	}
	return id
}

func (rt *ivmRankTreap) merge(a, b int32) int32 {
	if a < 0 {
		return b
	}
	if b < 0 {
		return a
	}
	if rt.nodes[a].prio > rt.nodes[b].prio {
		rt.nodes[a].right = rt.merge(rt.nodes[a].right, b)
		return a
	}
	rt.nodes[b].left = rt.merge(a, rt.nodes[b].left)
	return b
}

func (rt *ivmRankTreap) insertNode(root int32, sum, key int64, slot int32) int32 {
	if root < 0 {
		return rt.alloc(sum, key, slot)
	}
	if ivmRankLess(sum, key, rt.nodes[root].sum, rt.nodes[root].key) {
		nl := rt.insertNode(rt.nodes[root].left, sum, key, slot)
		rt.nodes[root].left = nl
		if nl >= 0 && rt.nodes[nl].prio > rt.nodes[root].prio {
			rt.nodes[root].left = rt.nodes[nl].right
			rt.nodes[nl].right = root
			return nl
		}
		return root
	}
	nr := rt.insertNode(rt.nodes[root].right, sum, key, slot)
	rt.nodes[root].right = nr
	if nr >= 0 && rt.nodes[nr].prio > rt.nodes[root].prio {
		rt.nodes[root].right = rt.nodes[nr].left
		rt.nodes[nr].left = root
		return nr
	}
	return root
}

func (rt *ivmRankTreap) deleteNode(root int32, sum, key int64) int32 {
	if root < 0 {
		return -1
	}
	n := &rt.nodes[root]
	if n.sum == sum && n.key == key {
		l, r := n.left, n.right
		rt.free = append(rt.free, root)
		return rt.merge(l, r)
	}
	if ivmRankLess(sum, key, n.sum, n.key) {
		n.left = rt.deleteNode(n.left, sum, key)
	} else {
		n.right = rt.deleteNode(n.right, sum, key)
	}
	return root
}

func (rt *ivmRankTreap) insert(sum, key int64, slot int32) {
	rt.root = rt.insertNode(rt.root, sum, key, slot)
}

func (rt *ivmRankTreap) remove(sum, key int64) {
	rt.root = rt.deleteNode(rt.root, sum, key)
}

// collectTopK appends the first k group slots in exact (Sum DESC, GroupKey ASC) order.
func (rt *ivmRankTreap) collectTopK(root int32, k int, dst *[]int32) {
	if root < 0 || len(*dst) >= k {
		return
	}
	n := &rt.nodes[root]
	rt.collectTopK(n.left, k, dst)
	if len(*dst) >= k {
		return
	}
	*dst = append(*dst, n.slot)
	rt.collectTopK(n.right, k, dst)
}

// --- 6. DBSPGroupAgg & Top-K (COUNT, SUM, AVG, exact MIN/MAX) ----------------

// IVMGroupResult is the materialized output of one live GROUP BY group.
type IVMGroupResult struct {
	GroupKey int64
	Count    int64
	Sum      int64
	Avg      float64
	Min      int64
	Max      int64
}

type ivmGroupState struct {
	key     int64
	count   int64
	sum     int64
	minVal  int64
	maxVal  int64
	valRoot int32
	hasMM   bool
	live    bool
	inRank  bool
	rankSum int64
}

type ivmGroupBucket struct {
	key  int64
	slot int32
	used uint8 // 0=empty, 1=live, 2=tombstone
}

// DBSPGroupAggTopK maintains exact incremental GROUP BY (COUNT, SUM, AVG,
// multiplicity-tracked MIN/MAX) and ordered Top-K (Sum DESC, GroupKey ASC)
// in O(|delta| * (log d + log G)) time with 0 B/op, 0 allocs/op warm.
type DBSPGroupAggTopK struct {
	k       int
	groups  []ivmGroupState
	free    []int32
	buckets []ivmGroupBucket
	mask    uint64
	used    int
	live    int
	vals    ivmValTreap
	rank    ivmRankTreap
	topSlot []int32
	topOut  []IVMGroupResult
}

// NewDBSPGroupAggTopK creates an incremental GROUP BY + Top-K operator.
func NewDBSPGroupAggTopK(k, capGroups int) *DBSPGroupAggTopK {
	if capGroups < 64 {
		capGroups = 64
	}
	sz := 1
	for sz < capGroups*2 {
		sz <<= 1
	}
	g := &DBSPGroupAggTopK{
		k:       k,
		groups:  make([]ivmGroupState, 0, capGroups),
		free:    make([]int32, 0, 16),
		buckets: make([]ivmGroupBucket, sz),
		mask:    uint64(sz - 1),
		vals:    ivmValTreap{nodes: make([]ivmValNode, 0, capGroups*4), free: make([]int32, 0, 32)},
		rank:    newIVMRankTreap(capGroups),
		topSlot: make([]int32, 0, max(k, 8)),
		topOut:  make([]IVMGroupResult, 0, max(k, 8)),
	}
	for i := range sz {
		g.buckets[i].slot = -1
	}
	return g
}

func (g *DBSPGroupAggTopK) grow() {
	old := g.buckets
	newSz := len(old) * 2
	if g.live*4 < len(old) {
		newSz = len(old)
	}
	if newSz < 128 {
		newSz = 128
	}
	g.buckets = make([]ivmGroupBucket, newSz)
	g.mask = uint64(newSz - 1)
	g.used = 0
	g.live = 0
	for i := range newSz {
		g.buckets[i].slot = -1
	}
	for i := range old {
		if old[i].used == 1 {
			idx := ivmHashI64(old[i].key) & g.mask
			for g.buckets[idx].used != 0 {
				idx = (idx + 1) & g.mask
			}
			g.buckets[idx] = old[i]
			g.used++
			g.live++
		}
	}
}

func (g *DBSPGroupAggTopK) ensureGroup(key int64) (int32, int) {
	if (g.used+1)*10 >= len(g.buckets)*7 {
		g.grow()
	}
	idx := ivmHashI64(key) & g.mask
	firstTomb := -1
	for {
		b := &g.buckets[idx]
		if b.used == 0 {
			var slot int32
			if n := len(g.free); n > 0 {
				slot = g.free[n-1]
				g.free = g.free[:n-1]
			} else {
				slot = int32(len(g.groups))
				g.groups = append(g.groups, ivmGroupState{})
			}
			g.groups[slot] = ivmGroupState{
				key:     key,
				valRoot: -1,
				live:    true,
			}
			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
			} else {
				g.used++
			}
			g.buckets[target] = ivmGroupBucket{key: key, slot: slot, used: 1}
			g.live++
			return slot, target
		}
		if b.used == 1 && b.key == key {
			return b.slot, int(idx)
		}
		if b.used == 2 && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & g.mask
	}
}

// Step applies delta entries in O(|delta|) time and refreshes Top-K with
// 0 B/op, 0 allocs/op warm.
func (g *DBSPGroupAggTopK) Step(delta *ZSetBatch) {
	if delta == nil || len(delta.Entries) == 0 {
		return
	}
	touched := false
	for _, e := range delta.Entries {
		if e.Weight == 0 {
			continue
		}
		touched = true
		slot, bIdx := g.ensureGroup(e.GroupKey)
		gs := &g.groups[slot]
		prevCount := gs.count
		if gs.inRank {
			g.rank.remove(gs.rankSum, gs.key)
			gs.inRank = false
		}

		gs.count += e.Weight
		gs.sum += e.Val * e.Weight
		gs.valRoot = g.vals.addDelta(gs.valRoot, e.Val, e.Weight)

		if gs.count <= 0 && gs.valRoot < 0 {
			// Group completely deleted -> recycle slot & free bucket!
			gs.live = false
			g.buckets[bIdx].slot = -1
			g.buckets[bIdx].used = 2
			g.live--
			g.free = append(g.free, slot)
			continue
		}

		// Update cached MIN/MAX in O(1) on positive inserts or O(log d) only
		// when the exact current extreme is deleted!
		if gs.count > 0 {
			if !gs.hasMM || prevCount <= 0 {
				if v, ok := g.vals.findMinPos(gs.valRoot); ok {
					gs.minVal = v
					gs.maxVal, _ = g.vals.findMaxPos(gs.valRoot)
					gs.hasMM = true
				}
			} else if e.Weight > 0 {
				if e.Val < gs.minVal {
					gs.minVal = e.Val
				}
				if e.Val > gs.maxVal {
					gs.maxVal = e.Val
				}
			} else {
				if e.Val == gs.minVal {
					if v, ok := g.vals.findMinPos(gs.valRoot); ok {
						gs.minVal = v
					} else {
						gs.hasMM = false
					}
				}
				if e.Val == gs.maxVal {
					if v, ok := g.vals.findMaxPos(gs.valRoot); ok {
						gs.maxVal = v
					} else {
						gs.hasMM = false
					}
				}
			}
			gs.rankSum = gs.sum
			gs.inRank = true
			g.rank.insert(gs.rankSum, gs.key, slot)
		} else {
			gs.hasMM = false
		}
	}
	if touched && g.k > 0 {
		g.refreshTopK()
	}
}

func (g *DBSPGroupAggTopK) refreshTopK() {
	g.topSlot = g.topSlot[:0]
	g.rank.collectTopK(g.rank.root, g.k, &g.topSlot)
	g.topOut = g.topOut[:0]
	for _, slot := range g.topSlot {
		gs := &g.groups[slot]
		g.topOut = append(g.topOut, IVMGroupResult{
			GroupKey: gs.key,
			Count:    gs.count,
			Sum:      gs.sum,
			Avg:      float64(gs.sum) / float64(gs.count),
			Min:      gs.minVal,
			Max:      gs.maxVal,
		})
	}
}

// TopK returns the live ordered Top-K slice (Sum DESC, GroupKey ASC). Zero allocs.
func (g *DBSPGroupAggTopK) TopK() []IVMGroupResult {
	return g.topOut
}

// LiveGroupCount returns the number of groups with positive Count.
func (g *DBSPGroupAggTopK) LiveGroupCount() int {
	return g.rankLiveCount(g.rank.root)
}

func (g *DBSPGroupAggTopK) rankLiveCount(root int32) int {
	if root < 0 {
		return 0
	}
	n := &g.rank.nodes[root]
	return 1 + g.rankLiveCount(n.left) + g.rankLiveCount(n.right)
}

// Lookup returns the exact materialized aggregate for groupKey, or false if absent.
func (g *DBSPGroupAggTopK) Lookup(groupKey int64) (IVMGroupResult, bool) {
	idx := ivmHashI64(groupKey) & g.mask
	for {
		b := &g.buckets[idx]
		if b.used == 0 {
			return IVMGroupResult{}, false
		}
		if b.used == 1 && b.key == groupKey {
			gs := &g.groups[b.slot]
			if gs.count <= 0 {
				return IVMGroupResult{}, false
			}
			return IVMGroupResult{
				GroupKey: gs.key,
				Count:    gs.count,
				Sum:      gs.sum,
				Avg:      float64(gs.sum) / float64(gs.count),
				Min:      gs.minVal,
				Max:      gs.maxVal,
			}, true
		}
		idx = (idx + 1) & g.mask
	}
}

// AppendAll appends all live groups (Count > 0) sorted ascending by GroupKey.
func (g *DBSPGroupAggTopK) AppendAll(dst []IVMGroupResult) []IVMGroupResult {
	for i := range g.buckets {
		b := &g.buckets[i]
		if b.used != 1 {
			continue
		}
		gs := &g.groups[b.slot]
		if gs.count <= 0 {
			continue
		}
		dst = append(dst, IVMGroupResult{
			GroupKey: gs.key,
			Count:    gs.count,
			Sum:      gs.sum,
			Avg:      float64(gs.sum) / float64(gs.count),
			Min:      gs.minVal,
			Max:      gs.maxVal,
		})
	}
	slices.SortFunc(dst, func(a, b IVMGroupResult) int {
		if a.GroupKey < b.GroupKey {
			return -1
		}
		if a.GroupKey > b.GroupKey {
			return 1
		}
		return 0
	})
	return dst
}

// --- 7. Composable DBSP IVM1 Pipeline (Filter->Project->Join->GroupBy->TopK) -

// DBSPViewPipeline wires Filter -> Project -> Equi-Join -> GroupBy(COUNT, SUM,
// AVG, exact MIN/MAX) -> Top-K with reusable pointer-free scratch buffers so
// steady-state incremental updates run in O(|delta|) with 0 B/op, 0 allocs/op warm.
type DBSPViewPipeline struct {
	filterA func(ZSetEntry) bool
	filterB func(ZSetEntry) bool
	projA   func(ZSetEntry) ZSetEntry
	projB   func(ZSetEntry) ZSetEntry

	join *DBSPJoin
	agg  *DBSPGroupAggTopK

	// Reusable scratch batches (0 allocs warm!).
	fa      ZSetBatch
	fb      ZSetBatch
	pa      ZSetBatch
	pb      ZSetBatch
	joinOut ZSetBatch
}

// NewDBSPViewPipeline constructs a composable DBSP IVM1 pipeline.
func NewDBSPViewPipeline(
	capRows int,
	capGroups int,
	topK int,
	filterA func(ZSetEntry) bool,
	filterB func(ZSetEntry) bool,
	projA func(ZSetEntry) ZSetEntry,
	projB func(ZSetEntry) ZSetEntry,
	combine func(a, b ZSetEntry) ZSetEntry,
) *DBSPViewPipeline {
	return &DBSPViewPipeline{
		filterA: filterA,
		filterB: filterB,
		projA:   projA,
		projB:   projB,
		join:    NewDBSPJoin(capRows, combine),
		agg:     NewDBSPGroupAggTopK(topK, capGroups),
		fa:      ZSetBatch{Entries: make([]ZSetEntry, 0, 64)},
		fb:      ZSetBatch{Entries: make([]ZSetEntry, 0, 64)},
		pa:      ZSetBatch{Entries: make([]ZSetEntry, 0, 64)},
		pb:      ZSetBatch{Entries: make([]ZSetEntry, 0, 64)},
		joinOut: ZSetBatch{Entries: make([]ZSetEntry, 0, 128)},
	}
}

// Step incrementally propagates (deltaA, deltaB) through the full pipeline in
// O(|deltaA| + |deltaB|) time with 0 B/op, 0 allocs/op warm.
func (p *DBSPViewPipeline) Step(deltaA, deltaB *ZSetBatch) {
	inA := deltaA
	if p.filterA != nil && deltaA != nil {
		DBSPFilter(deltaA, &p.fa, p.filterA)
		inA = &p.fa
	}
	if p.projA != nil && inA != nil {
		DBSPProject(inA, &p.pa, p.projA)
		inA = &p.pa
	}
	inB := deltaB
	if p.filterB != nil && deltaB != nil {
		DBSPFilter(deltaB, &p.fb, p.filterB)
		inB = &p.fb
	}
	if p.projB != nil && inB != nil {
		DBSPProject(inB, &p.pb, p.projB)
		inB = &p.pb
	}
	p.join.Step(inA, inB, &p.joinOut)
	p.agg.Step(&p.joinOut)
}

// TopK returns the live materialized Top-K view (Sum DESC, GroupKey ASC).
func (p *DBSPViewPipeline) TopK() []IVMGroupResult {
	return p.agg.TopK()
}

// LookupGroup returns the materialized aggregate for groupKey.
func (p *DBSPViewPipeline) LookupGroup(groupKey int64) (IVMGroupResult, bool) {
	return p.agg.Lookup(groupKey)
}

// AppendAllGroups appends all live materialized groups sorted by GroupKey.
func (p *DBSPViewPipeline) AppendAllGroups(dst []IVMGroupResult) []IVMGroupResult {
	return p.agg.AppendAll(dst)
}

// DBSPThreeWayPipeline extends the composable DBSP stack to 3-way equi-joins:
// Filter -> Project -> ((A ⋈ B) ⋈ C) -> GROUP BY -> Top-K.
type DBSPThreeWayPipeline struct {
	joinAB  *DBSPJoin
	joinABC *DBSPJoin
	agg     *DBSPGroupAggTopK

	outAB  ZSetBatch
	outABC ZSetBatch
}

// NewDBSPThreeWayPipeline creates a 3-way incremental equi-join view pipeline.
func NewDBSPThreeWayPipeline(
	capRows, capGroups, topK int,
	combineAB func(a, b ZSetEntry) ZSetEntry,
	combineABC func(ab, c ZSetEntry) ZSetEntry,
) *DBSPThreeWayPipeline {
	return &DBSPThreeWayPipeline{
		joinAB:  NewDBSPJoin(capRows, combineAB),
		joinABC: NewDBSPJoin(capRows, combineABC),
		agg:     NewDBSPGroupAggTopK(topK, capGroups),
		outAB:   ZSetBatch{Entries: make([]ZSetEntry, 0, 128)},
		outABC:  ZSetBatch{Entries: make([]ZSetEntry, 0, 128)},
	}
}

// Step propagates (deltaA, deltaB, deltaC) incrementally in O(|delta|) time,
// 0 B/op, 0 allocs/op warm.
func (p *DBSPThreeWayPipeline) Step(deltaA, deltaB, deltaC *ZSetBatch) {
	p.joinAB.Step(deltaA, deltaB, &p.outAB)
	p.joinABC.Step(&p.outAB, deltaC, &p.outABC)
	p.agg.Step(&p.outABC)
}

// TopK returns the live materialized Top-K view.
func (p *DBSPThreeWayPipeline) TopK() []IVMGroupResult {
	return p.agg.TopK()
}

// AppendAllGroups appends all live materialized groups sorted by GroupKey.
func (p *DBSPThreeWayPipeline) AppendAllGroups(dst []IVMGroupResult) []IVMGroupResult {
	return p.agg.AppendAll(dst)
}
