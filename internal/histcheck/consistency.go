package histcheck

import (
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// Snapshot consistency at T as a constraint problem.
//
// A write whose commit timestamp is reported (an OK write with ts) is fixed.
// Every other committable write is a variable: whether it committed (only
// an Unknown write may not have) and, if so, its commit timestamp. Each
// observation of key k by a read at T says: the observed version O (a
// writer, or for absence the initial state or any delete) committed with
// ts(O) <= T, and every other committed write X of k has ts(X) < ts(O) or
// ts(X) > T. Fixed facts are evaluated directly; the rest become
// disjunctions of atoms over variables. A resolution is an assignment that
// satisfies all of them at once, so one resolution explains every read.

var (
	minTS = hlc.Timestamp{WallTime: math.MinInt64}
	maxTS = hlc.Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}
)

type ival struct{ lo, hi hlc.Timestamp }

// tsSet is a sorted union of disjoint closed intervals.
type tsSet []ival

func span(lo, hi hlc.Timestamp) tsSet {
	if hi.Less(lo) {
		return nil
	}
	return tsSet{{lo, hi}}
}

func atMost(t hlc.Timestamp) tsSet { return span(minTS, t) }

func above(t hlc.Timestamp) tsSet {
	if t == maxTS {
		return nil
	}
	return span(t.Next(), maxTS)
}

// outside is (-inf, lo) U (hi, +inf).
func outside(lo, hi hlc.Timestamp) tsSet {
	var s tsSet
	if lo != minTS {
		s = append(s, span(minTS, lo.Prev())...)
	}
	return append(s, above(hi)...)
}

func maxOf(a, b hlc.Timestamp) hlc.Timestamp {
	if a.Less(b) {
		return b
	}
	return a
}

func minOf(a, b hlc.Timestamp) hlc.Timestamp {
	if a.Less(b) {
		return a
	}
	return b
}

func (s tsSet) intersect(o tsSet) tsSet {
	var out tsSet
	i, j := 0, 0
	for i < len(s) && j < len(o) {
		lo, hi := maxOf(s[i].lo, o[j].lo), minOf(s[i].hi, o[j].hi)
		if lo.LessEq(hi) {
			out = append(out, ival{lo, hi})
		}
		if s[i].hi.Less(o[j].hi) {
			i++
		} else {
			j++
		}
	}
	return out
}

// least returns the smallest member of s that is >= lb.
func (s tsSet) least(lb hlc.Timestamp) (hlc.Timestamp, bool) {
	for _, iv := range s {
		if lb.LessEq(iv.hi) {
			return maxOf(lb, iv.lo), true
		}
	}
	return hlc.Timestamp{}, false
}

type dom struct {
	mayAbort bool
	set      tsSet
}

type atomKind uint8

const (
	// atomCommitIn: the variable committed with ts in set.
	atomCommitIn atomKind = iota
	// atomAbortOr: the variable did not commit, or committed with ts in set.
	atomAbortOr
	// atomLess: both committed and ts(v) < ts(w).
	atomLess
)

type atom struct {
	kind atomKind
	v, w int
	set  tsSet
}

// alt is one alternative of a disjunction: atoms that all hold, plus
// disjunctions that apply only when this alternative is chosen.
type alt struct {
	atoms  []atom
	nested []disj
}

type disj struct {
	read int
	alts []alt
}

func (d *disj) vars() []int {
	var out []int
	for _, a := range d.alts {
		for _, at := range a.atoms {
			out = append(out, at.v)
			if at.kind == atomLess {
				out = append(out, at.w)
			}
		}
		for i := range a.nested {
			out = append(out, a.nested[i].vars()...)
		}
	}
	return out
}

type consistency struct {
	ix *index
	// fixed lists, indexed by ix.writesByKey key ID, the committable writes
	// with a reported timestamp, sorted by it.
	fixed [][]int
	// variables lists, indexed by ix.writesByKey key ID, the committable
	// writes without one.
	variables [][]int
}

func (c *consistency) isFixed(w int) bool { return c.ix.h.Ops[w].HasTS }

func (c *consistency) keyVars(key string) []int {
	if id, ok := c.ix.writesByKey.id(key); ok {
		return c.variables[id]
	}
	return nil
}

// latestFixed is the fixed write of key with the largest ts <= t, or -1.
func (c *consistency) latestFixed(key string, t hlc.Timestamp) int {
	id, ok := c.ix.writesByKey.id(key)
	if !ok {
		return -1
	}
	list := c.fixed[id]
	n := sort.Search(len(list), func(i int) bool { return t.Less(c.ix.h.Ops[list[i]].TS) })
	if n == 0 {
		return -1
	}
	return list[n-1]
}

const initialState = -1

// observation translates read r's observation o into fixed verdicts and
// disjunctions. ok is false when no alternative survives the fixed facts.
func (c *consistency) observation(r int, o Observation) (ds []disj, ok bool) {
	h := c.ix.h
	T := h.Ops[r].TS
	f := c.latestFixed(o.Key, T)
	var candidates []int
	if o.Absent {
		candidates = append([]int{initialState}, c.ix.deleters.get(o.Key)...)
	} else {
		w := c.ix.writer[[2]string{o.Key, o.Value}]
		candidates = []int{w}
	}
	vars := c.keyVars(o.Key)
	var options []alt
	for _, cand := range candidates {
		var opt alt
		switch {
		case cand == initialState:
			if f >= 0 {
				continue
			}
			for _, x := range vars {
				opt.atoms = append(opt.atoms, atom{kind: atomAbortOr, v: x, set: above(T)})
			}
		case c.isFixed(cand):
			if cand != f {
				continue
			}
			ts := h.Ops[cand].TS
			for _, x := range vars {
				opt.atoms = append(opt.atoms, atom{kind: atomAbortOr, v: x, set: outside(ts, T)})
			}
		default:
			lo := minTS
			if f >= 0 {
				lo = h.Ops[f].TS.Next()
			}
			opt.atoms = append(opt.atoms, atom{kind: atomCommitIn, v: cand, set: span(lo, T)})
			// Every other untimestamped writer of the key did not commit,
			// committed after T, or committed before the observed version.
			for _, x := range vars {
				if x == cand {
					continue
				}
				opt.nested = append(opt.nested, disj{read: r, alts: []alt{
					{atoms: []atom{{kind: atomAbortOr, v: x, set: above(T)}}},
					{atoms: []atom{{kind: atomLess, v: x, w: cand}}},
				}})
			}
		}
		options = append(options, opt)
	}
	switch len(options) {
	case 0:
		return nil, false
	case 1:
		// Unconditional: split so components can separate.
		ds = append(ds, disj{read: r, alts: []alt{{atoms: options[0].atoms}}})
		return append(ds, options[0].nested...), true
	}
	return []disj{{read: r, alts: options}}, true
}

func checkSnapshotConsistency(ix *index, budget int) ([]Violation, []Inconclusive) {
	h := ix.h
	nKeys := len(ix.writesByKey.lists)
	c := &consistency{
		ix:        ix,
		fixed:     make([][]int, nKeys),
		variables: make([][]int, nKeys),
	}
	for id, writes := range ix.writesByKey.lists {
		for _, w := range writes {
			if h.Ops[w].HasTS {
				c.fixed[id] = append(c.fixed[id], w)
			} else {
				c.variables[id] = append(c.variables[id], w)
			}
		}
		list := c.fixed[id]
		sort.Slice(list, func(a, b int) bool { return h.Ops[list[a]].TS.Less(h.Ops[list[b]].TS) })
	}
	var violations []Violation
	var inconclusive []Inconclusive
	var all []disj
	for r := range h.Ops {
		op := &h.Ops[r]
		if !isMultiRead(op) || op.Outcome != OK || !op.HasTS {
			continue
		}
		for _, o := range op.Reads {
			if !o.Absent {
				w, known := ix.writer[[2]string{o.Key, o.Value}]
				if !known || !committable(&h.Ops[w]) {
					continue // reported as unexplained-read
				}
			}
			ds, ok := c.observation(r, o)
			if !ok {
				violations = append(violations, c.fixedViolation(r, o))
				continue
			}
			all = append(all, ds...)
		}
	}
	// Partition the disjunctions into independent components by variable.
	parent := make(map[int]int)
	var find func(int) int
	find = func(x int) int {
		if p, ok := parent[x]; !ok || p == x {
			parent[x] = x
			return x
		}
		root := find(parent[x])
		parent[x] = root
		return root
	}
	for i := range all {
		vars := all[i].vars()
		if len(vars) == 0 {
			continue
		}
		for _, v := range vars[1:] {
			parent[find(v)] = find(vars[0])
		}
	}
	components := make(map[int][]disj)
	var roots []int
	for _, d := range all {
		vars := d.vars()
		if len(vars) == 0 {
			continue // an alternative with no atoms is trivially satisfied
		}
		root := find(vars[0])
		if _, seen := components[root]; !seen {
			roots = append(roots, root)
		}
		components[root] = append(components[root], d)
	}
	sort.Ints(roots)
	for _, root := range roots {
		ds := components[root]
		sat, err := c.solve(ds, budget)
		if errors.Is(err, errBudget) {
			inconclusive = append(inconclusive, Inconclusive{Check: SnapshotInconsistent,
				Ops:     c.componentOps(ds),
				Message: "resolution search exhausted its budget"})
			continue
		}
		if sat {
			continue
		}
		witness := c.minimize(ds, budget)
		violations = append(violations, Violation{Check: SnapshotInconsistent, Ops: c.componentOps(witness),
			Message: "no resolution of the unknown-outcome or untimestamped writes explains these reads at their T together"})
	}
	return violations, inconclusive
}

func (c *consistency) fixedViolation(r int, o Observation) Violation {
	h := c.ix.h
	op := &h.Ops[r]
	ids := []uint64{op.ID}
	f := c.latestFixed(o.Key, op.TS)
	expected := "the initial state"
	if f >= 0 {
		ids = append(ids, h.Ops[f].ID)
		expected = fmt.Sprintf("write %d (ts %s)", h.Ops[f].ID, h.Ops[f].TS)
	}
	seen := "absent"
	if !o.Absent {
		w := c.ix.writer[[2]string{o.Key, o.Value}]
		ids = append(ids, h.Ops[w].ID)
		seen = fmt.Sprintf("%q from write %d", o.Value, h.Ops[w].ID)
		if h.Ops[w].HasTS {
			seen += fmt.Sprintf(" (ts %s)", h.Ops[w].TS)
		}
	}
	return Violation{Check: SnapshotInconsistent, Key: o.Key, Ops: ids,
		Message: fmt.Sprintf("read %d at T=%s observed %q %s, but the latest committed version <= T is %s",
			op.ID, op.TS, o.Key, seen, expected)}
}

func (c *consistency) componentOps(ds []disj) []uint64 {
	seen := make(map[int]bool)
	var idx []int
	add := func(i int) {
		if i >= 0 && !seen[i] {
			seen[i] = true
			idx = append(idx, i)
		}
	}
	h := c.ix.h
	for _, d := range ds {
		for _, v := range d.vars() {
			add(v)
		}
		add(d.read)
		// The fixed versions each observation was evaluated against.
		read := &h.Ops[d.read]
		for _, o := range read.Reads {
			add(c.latestFixed(o.Key, read.TS))
			if w, ok := c.ix.writer[[2]string{o.Key, o.Value}]; ok && !o.Absent && h.Ops[w].HasTS {
				add(w)
			}
		}
	}
	sort.Ints(idx)
	ids := make([]uint64, len(idx))
	for i, x := range idx {
		ids[i] = c.ix.h.Ops[x].ID
	}
	return ids
}

// minimize drops whole reads from an unsatisfiable component while it stays
// unsatisfiable, leaving a witness from which no read can be removed.
func (c *consistency) minimize(ds []disj, budget int) []disj {
	var reads []int
	seen := make(map[int]bool)
	for _, d := range ds {
		if !seen[d.read] {
			seen[d.read] = true
			reads = append(reads, d.read)
		}
	}
	keep := make(map[int]bool, len(reads))
	for _, r := range reads {
		keep[r] = true
	}
	filter := func() []disj {
		var out []disj
		for _, d := range ds {
			if keep[d.read] {
				out = append(out, d)
			}
		}
		return out
	}
	for _, r := range reads {
		keep[r] = false
		if sat, err := c.solve(filter(), budget); sat || err != nil {
			keep[r] = true
		}
	}
	return filter()
}

type edge struct{ v, w int }

type solver struct {
	budget int
	nodes  int
}

func (c *consistency) solve(ds []disj, budget int) (bool, error) {
	ordered := append([]disj(nil), ds...)
	sort.SliceStable(ordered, func(a, b int) bool { return len(ordered[a].alts) < len(ordered[b].alts) })
	doms := make(map[int]dom)
	for _, d := range ordered {
		for _, v := range d.vars() {
			if _, ok := doms[v]; !ok {
				op := &c.ix.h.Ops[v]
				doms[v] = dom{mayAbort: op.Outcome == Unknown, set: span(minTS, maxTS)}
			}
		}
	}
	s := &solver{budget: budget}
	return s.search(ordered, doms, nil)
}

// search is depth-first over the pending disjunctions. Choosing an
// alternative applies its atoms and pushes its nested disjunctions.
func (s *solver) search(pending []disj, doms map[int]dom, edges []edge) (bool, error) {
	s.nodes++
	if s.nodes > s.budget {
		return false, errBudget
	}
	if len(pending) == 0 {
		return true, nil
	}
	for _, a := range pending[0].alts {
		next := make(map[int]dom, len(doms))
		for k, v := range doms {
			next[k] = v
		}
		nextEdges := edges
		if !apply(a, next, &nextEdges) || !feasible(next, nextEdges) {
			continue
		}
		rest := append(append([]disj(nil), a.nested...), pending[1:]...)
		ok, err := s.search(rest, next, nextEdges)
		if err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

func apply(a alt, doms map[int]dom, edges *[]edge) bool {
	for _, at := range a.atoms {
		switch at.kind {
		case atomCommitIn:
			d := doms[at.v]
			d.mayAbort, d.set = false, d.set.intersect(at.set)
			doms[at.v] = d
		case atomAbortOr:
			d := doms[at.v]
			d.set = d.set.intersect(at.set)
			doms[at.v] = d
		case atomLess:
			for _, v := range []int{at.v, at.w} {
				d := doms[v]
				d.mayAbort = false
				doms[v] = d
			}
			*edges = append(append([]edge(nil), (*edges)...), edge{at.v, at.w})
		}
	}
	for _, d := range doms {
		if !d.mayAbort && len(d.set) == 0 {
			return false
		}
	}
	return true
}

// feasible decides the ordering edges exactly: with only "v < w" edges and
// per-variable sets, assigning each variable the least member of its set
// above all its predecessors, in topological order, succeeds iff any
// assignment does.
func feasible(doms map[int]dom, edges []edge) bool {
	if len(edges) == 0 {
		return true
	}
	succ := make(map[int][]int)
	indeg := make(map[int]int)
	for _, e := range edges {
		succ[e.v] = append(succ[e.v], e.w)
		indeg[e.w]++
		if _, ok := indeg[e.v]; !ok {
			indeg[e.v] = 0
		}
	}
	lower := make(map[int]hlc.Timestamp, len(indeg))
	var queue []int
	for v, d := range indeg {
		lower[v] = minTS
		if d == 0 {
			queue = append(queue, v)
		}
	}
	sort.Ints(queue)
	done := 0
	for len(queue) > 0 {
		v := queue[0]
		queue = queue[1:]
		done++
		val, ok := doms[v].set.least(lower[v])
		if !ok {
			return false
		}
		for _, w := range succ[v] {
			if val == maxTS {
				return false
			}
			lower[w] = maxOf(lower[w], val.Next())
			indeg[w]--
			if indeg[w] == 0 {
				queue = append(queue, w)
			}
		}
	}
	return done == len(indeg)
}
