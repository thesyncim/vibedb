package histcheck

import (
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// NonSerializable: the committed read-write transactions have a cycle in
// their direct serialization graph (Adya's G2, including predicate
// anti-dependencies), so no serial order explains what they read.
const NonSerializable Check = "non-serializable"

// AbortedRead: a committed transaction read a value only a failed
// transaction wrote (Adya's G1a).
const AbortedRead Check = "aborted-read"

// Scan is a prefix scan inside a read-write transaction: every live key
// with Prefix the transaction saw, with its value.
type Scan struct {
	Prefix   string
	Observed []Observation
}

// TxnOp is one interactive read-write transaction. TS is the commit
// timestamp of an OK transaction that wrote; it orders the versions of
// every key the transaction wrote. ReadTS is the snapshot its reads saw;
// it is needed only to place an absent read of a key that has deletes.
// Reads are point reads; Scans are range reads, whose unseen keys are
// reads of absence.
type TxnOp struct {
	ID      uint64
	Outcome Outcome
	TS      hlc.Timestamp
	ReadTS  hlc.Timestamp
	Reads   []Observation
	Scans   []Scan
	Writes  []Mutation
}

// TxnHistory is a set of read-write transactions over one keyspace.
type TxnHistory struct {
	Txns []TxnOp
}

// CheckSerializable builds the direct serialization graph of the committed
// transactions and reports every strongly connected component with more
// than one transaction as a NonSerializable violation witnessed by one of
// its cycles. Versions of a key are ordered by their writers' commit
// timestamps. Edges are write-write (consecutive versions), write-read
// (the version a read saw) and read-write anti-dependencies (the version
// after the one a read saw). An absent observation, including every key a
// scan did not return, saw the initial state or, when the key has deletes,
// the latest delete committed at or below the reader's ReadTS; a history
// with such a read and no ReadTS is rejected rather than guessed. Every
// edge is implied by what a transaction read, so a reported cycle is real.
// Unknown outcomes are not supported.
// It costs O(observations + keys × scans + transactions) plus the graph.
func CheckSerializable(h *TxnHistory) (Result, error) {
	byID := make(map[uint64]int, len(h.Txns))
	writer := make(map[[2]string]int)
	var versions keyIntLists
	versions.reserve(len(h.Txns))
	for i := range h.Txns {
		tx := &h.Txns[i]
		if _, dup := byID[tx.ID]; dup {
			return Result{}, fmt.Errorf("histcheck: duplicate txn id %d", tx.ID)
		}
		byID[tx.ID] = i
		switch tx.Outcome {
		case OK, Fail, Refused:
		default:
			return Result{}, fmt.Errorf("histcheck: txn %d: outcome %q unsupported", tx.ID, tx.Outcome)
		}
		for _, m := range tx.Writes {
			if !m.Delete {
				pair := [2]string{m.Key, m.Value}
				if _, dup := writer[pair]; dup || m.Value == "" {
					return Result{}, fmt.Errorf("histcheck: txn %d: value %q of %q is empty or not unique", tx.ID, m.Value, m.Key)
				}
				writer[pair] = i
			}
			if tx.Outcome == OK {
				if tx.TS.IsEmpty() {
					return Result{}, fmt.Errorf("histcheck: committed txn %d wrote without a commit timestamp", tx.ID)
				}
				versions.add(m.Key, i)
			}
		}
	}
	keys := make([]string, len(versions.keys))
	copy(keys, versions.keys)
	pos := make(map[[2]int]int)
	for i, k := range versions.keys {
		vs := versions.lists[i]
		slices.SortFunc(vs, func(a, b int) int { return h.Txns[a].TS.Compare(h.Txns[b].TS) })
		for j := 1; j < len(vs); j++ {
			if h.Txns[vs[j-1]].TS.Equal(h.Txns[vs[j]].TS) {
				return Result{}, fmt.Errorf("histcheck: txns %d and %d write %q at one timestamp", h.Txns[vs[j-1]].ID, h.Txns[vs[j]].ID, k)
			}
		}
		for j, w := range vs {
			pos[[2]int{i, w}] = j + 1
		}
	}
	slices.Sort(keys)

	var r Result
	edges := make([][]int, len(h.Txns))
	add := func(from, to int) {
		if from != to {
			edges[from] = append(edges[from], to)
		}
	}
	for _, vs := range versions.lists {
		for j := 1; j < len(vs); j++ {
			add(vs[j-1], vs[j])
		}
	}
	// observe adds the edges of reader seeing key at version p (0 is the
	// initial state).
	observe := func(reader int, key string, p int) {
		vs := versions.get(key)
		if p > 0 {
			add(vs[p-1], reader)
		}
		if p < len(vs) {
			add(reader, vs[p])
		}
	}
	var absentErr error
	absent := func(reader int, key string) {
		p := 0
		rts := h.Txns[reader].ReadTS
		for j, w := range versions.get(key) {
			for _, m := range h.Txns[w].Writes {
				if m.Key != key || !m.Delete {
					continue
				}
				if rts.IsEmpty() {
					absentErr = fmt.Errorf("histcheck: txn %d reads %q absent, which has deletes, without a read timestamp", h.Txns[reader].ID, key)
				} else if h.Txns[w].TS.LessEq(rts) {
					p = j + 1
				}
			}
		}
		observe(reader, key, p)
	}
	see := func(reader int, o Observation) {
		if o.Absent {
			absent(reader, o.Key)
			return
		}
		w, ok := writer[[2]string{o.Key, o.Value}]
		if !ok {
			r.Violations = append(r.Violations, Violation{Check: UnexplainedRead, Key: o.Key,
				Message: fmt.Sprintf("txn %d read %q=%q, which no transaction wrote", h.Txns[reader].ID, o.Key, o.Value),
				Ops:     []uint64{h.Txns[reader].ID}})
			return
		}
		if w == reader {
			return
		}
		if h.Txns[w].Outcome != OK {
			r.Violations = append(r.Violations, Violation{Check: AbortedRead, Key: o.Key,
				Message: fmt.Sprintf("txn %d read %q=%q written by failed txn %d", h.Txns[reader].ID, o.Key, o.Value, h.Txns[w].ID),
				Ops:     []uint64{h.Txns[w].ID, h.Txns[reader].ID}})
			return
		}
		kid, _ := versions.id(o.Key)
		observe(reader, o.Key, pos[[2]int{int(kid), w}])
	}
	var seen bytemap.Set
	for i := range h.Txns {
		tx := &h.Txns[i]
		if tx.Outcome != OK {
			continue
		}
		for _, o := range tx.Reads {
			see(i, o)
		}
		for _, sc := range tx.Scans {
			seen.Reset()
			if len(sc.Observed) > 0 {
				seen.Reserve(len(sc.Observed))
			}
			for _, o := range sc.Observed {
				if o.Absent || !strings.HasPrefix(o.Key, sc.Prefix) {
					return Result{}, fmt.Errorf("histcheck: txn %d scan of %q returned %q", tx.ID, sc.Prefix, o.Key)
				}
				seen.AddString(o.Key)
				see(i, o)
			}
			lo, _ := slices.BinarySearch(keys, sc.Prefix)
			for _, k := range keys[lo:] {
				if !strings.HasPrefix(k, sc.Prefix) {
					break
				}
				if !seen.HasString(k) {
					absent(i, k)
				}
			}
		}
	}
	if absentErr != nil {
		return Result{}, absentErr
	}
	for _, scc := range stronglyConnected(edges) {
		if len(scc) < 2 {
			continue
		}
		cycle := shortestCycle(edges, scc)
		ids := make([]uint64, len(cycle))
		for j, t := range cycle {
			ids[j] = h.Txns[t].ID
		}
		r.Violations = append(r.Violations, Violation{Check: NonSerializable,
			Message: fmt.Sprintf("dependency cycle through txns %v", ids), Ops: ids})
	}
	return r, nil
}

// stronglyConnected returns the components of g (Tarjan, iterative).
func stronglyConnected(g [][]int) [][]int {
	n := len(g)
	index, low := make([]int, n), make([]int, n)
	for i := range index {
		index[i] = -1
	}
	onStack := make([]bool, n)
	var out [][]int
	var comp []int
	next := 0
	type frame struct{ v, e int }
	for root := 0; root < n; root++ {
		if index[root] >= 0 {
			continue
		}
		call := []frame{{root, 0}}
		index[root], low[root] = next, next
		next++
		comp = append(comp, root)
		onStack[root] = true
		for len(call) > 0 {
			f := &call[len(call)-1]
			if f.e < len(g[f.v]) {
				w := g[f.v][f.e]
				f.e++
				if index[w] < 0 {
					index[w], low[w] = next, next
					next++
					comp = append(comp, w)
					onStack[w] = true
					call = append(call, frame{w, 0})
				} else if onStack[w] && index[w] < low[f.v] {
					low[f.v] = index[w]
				}
				continue
			}
			v := f.v
			call = call[:len(call)-1]
			if len(call) > 0 && low[v] < low[call[len(call)-1].v] {
				low[call[len(call)-1].v] = low[v]
			}
			if low[v] == index[v] {
				var c []int
				for {
					w := comp[len(comp)-1]
					comp = comp[:len(comp)-1]
					onStack[w] = false
					c = append(c, w)
					if w == v {
						break
					}
				}
				out = append(out, c)
			}
		}
	}
	return out
}

// shortestCycle returns a shortest cycle inside one component, by BFS
// from its first member restricted to the component.
func shortestCycle(g [][]int, scc []int) []int {
	in := make(map[int]bool, len(scc))
	for _, v := range scc {
		in[v] = true
	}
	start := scc[0]
	prev := map[int]int{start: -1}
	queue := []int{start}
	for len(queue) > 0 {
		v := queue[0]
		queue = queue[1:]
		for _, w := range g[v] {
			if !in[w] {
				continue
			}
			if w == start {
				cycle := []int{v}
				for p := prev[v]; p >= 0; p = prev[p] {
					cycle = append(cycle, p)
				}
				slices.Reverse(cycle)
				return cycle
			}
			if _, seen := prev[w]; !seen {
				prev[w] = v
				queue = append(queue, w)
			}
		}
	}
	return scc
}
