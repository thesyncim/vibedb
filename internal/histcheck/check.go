package histcheck

import (
	"fmt"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Check names a property. Every violation carries exactly one.
type Check string

const (
	// UnexplainedRead: a read observed a value that no write produced, or
	// that only a definitely failed write produced.
	UnexplainedRead Check = "unexplained-read"
	// FracturedRead: a multi-key read observed one key of a transaction and,
	// on another key that transaction also wrote, a version ordered before it.
	FracturedRead Check = "fractured-read"
	// SnapshotInconsistent: no single resolution of unknown-outcome writes
	// and commit timestamps makes every read at T equal to the state of
	// exactly the committed writes with commit timestamp <= T.
	SnapshotInconsistent Check = "snapshot-inconsistent"
	// TimestampRealTimeOrder: write A completed before write B was invoked
	// but ts(A) >= ts(B), where A and B share a key, a group, a session or a
	// gateway; or, for any other pair, ts(A).WallTime - ts(B).WallTime
	// exceeds 2*MaxSkew.
	TimestampRealTimeOrder Check = "timestamp-realtime-order"
	// CausalReverse is an observation, not a violation: write A completed
	// before write B was invoked, they share no key, group, session or
	// gateway, and ts(A) >= ts(B) by at most 2*MaxSkew.
	CausalReverse Check = "causal-reverse"
	// Nonlinearizable: the per-key projection of writes and leader reads has
	// no linearization.
	Nonlinearizable Check = "nonlinearizable"
	// SessionTimestampRegression: a session's snapshot or stale read reported
	// a T below an earlier read's T in the same session.
	SessionTimestampRegression Check = "session-timestamp-regression"
	// ReadYourWrites: a session's snapshot or stale read reported a T below
	// the commit timestamp of a write the session completed earlier.
	ReadYourWrites Check = "read-your-writes"
	// StalenessBound: a stale read reported T.WallTime < invoke - bound - MaxSkew.
	StalenessBound Check = "staleness-bound"
)

// Violation is one failed property with its minimal witness: the IDs of the
// operations that together cannot be explained.
type Violation struct {
	Check   Check
	Key     string
	Message string
	Ops     []uint64
}

func (v Violation) String() string {
	return fmt.Sprintf("%s: %s (ops %v)", v.Check, v.Message, v.Ops)
}

// Inconclusive is a check that stopped at its search budget. It is never a
// pass and never a violation.
type Inconclusive struct {
	Check   Check
	Message string
	Ops     []uint64
}

// Note is a named, counted occurrence that is allowed. Exposed is the
// ID of a read whose T lies between the two timestamps and that observed B
// on one of B's keys but not A on one of A's, or 0 if no read did.
type Note struct {
	Check   Check
	Message string
	Ops     []uint64
	Exposed uint64
}

// Options parameterizes the checks.
type Options struct {
	// MaxSkew bounds |node physical clock - recorder clock| in nanoseconds,
	// for every node and gateway. Two such clocks differ by at most
	// 2*MaxSkew.
	MaxSkew int64
	// StrictRealTime makes timestamp-realtime-order exact for every pair of
	// writes: a reversal is a violation, never a causal-reverse note.
	StrictRealTime bool
	// SearchBudget bounds the nodes explored by each linearizability or
	// snapshot-consistency search. Zero selects DefaultSearchBudget.
	SearchBudget int
}

// DefaultSearchBudget is the per-search node budget when Options leaves it zero.
const DefaultSearchBudget = 1 << 20

// Result is the outcome of Check.
type Result struct {
	Violations   []Violation
	Inconclusive []Inconclusive
	Notes        []Note
}

// Count returns the number of notes of check.
func (r Result) Count(check Check) int {
	n := 0
	for _, o := range r.Notes {
		if o.Check == check {
			n++
		}
	}
	return n
}

// Has reports whether a violation of check was found.
func (r Result) Has(check Check) bool {
	for _, v := range r.Violations {
		if v.Check == check {
			return true
		}
	}
	return false
}

// First returns the first violation of check.
func (r Result) First(check Check) (Violation, bool) {
	for _, v := range r.Violations {
		if v.Check == check {
			return v, true
		}
	}
	return Violation{}, false
}

// Witness renders a violation with every witness operation as a JSON line.
func (h *History) Witness(v Violation) string {
	byID := make(map[uint64]*Op, len(h.Ops))
	for i := range h.Ops {
		byID[h.Ops[i].ID] = &h.Ops[i]
	}
	var out strings.Builder
	out.WriteString(v.String())
	for _, id := range v.Ops {
		if op := byID[id]; op != nil {
			line, _ := MarshalOp(*op)
			out.WriteString("\n  ")
			out.Write(line)
		}
	}
	return out.String()
}

type keyIntLists struct {
	ids   bytemap.Table[uint32]
	keys  []string
	lists [][]int
}

func (k *keyIntLists) reserve(n int) {
	if n <= 0 {
		return
	}
	k.ids.Reserve(n)
	if len(k.keys) == 0 && cap(k.keys) < n {
		k.keys = make([]string, 0, n)
	}
	if len(k.lists) == 0 && cap(k.lists) < n {
		k.lists = make([][]int, 0, n)
	}
}

func (k *keyIntLists) add(key string, val int) {
	if id, ok := k.ids.GetString(key); ok {
		k.lists[id] = append(k.lists[id], val)
		return
	}
	id := uint32(len(k.lists))
	k.ids.PutString(key, id)
	k.keys = append(k.keys, key)
	k.lists = append(k.lists, []int{val})
}

func (k *keyIntLists) get(key string) []int {
	if id, ok := k.ids.GetString(key); ok {
		return k.lists[id]
	}
	return nil
}

func (k *keyIntLists) id(key string) (uint32, bool) {
	return k.ids.GetString(key)
}

// index holds the per-history lookups shared by the checks.
type index struct {
	h *History
	// writer maps (key, value) to the write op index that put it.
	writer map[[2]string]int
	// writesByKey lists write op indices that mutate a key and may have
	// committed (OK or Unknown).
	writesByKey keyIntLists
	// deleters lists write op indices that delete a key and may have committed.
	deleters keyIntLists
}

func committable(op *Op) bool { return op.Outcome == OK || op.Outcome == Unknown }

func newIndex(h *History) *index {
	ix := &index{h: h, writer: make(map[[2]string]int)}
	ix.writesByKey.reserve(min(len(h.Ops), 64))
	for i := range h.Ops {
		op := &h.Ops[i]
		if op.Kind != KindWrite {
			continue
		}
		for _, m := range op.Writes {
			if !m.Delete {
				ix.writer[[2]string{m.Key, m.Value}] = i
			}
			if !committable(op) {
				continue
			}
			ix.writesByKey.add(m.Key, i)
			if m.Delete {
				ix.deleters.add(m.Key, i)
			}
		}
	}
	return ix
}

func (ix *index) mutation(w int, key string) (Mutation, bool) {
	for _, m := range ix.h.Ops[w].Writes {
		if m.Key == key {
			return m, true
		}
	}
	return Mutation{}, false
}

// CheckHistory validates h and runs every check.
func CheckHistory(h *History, opts Options) (Result, error) {
	if err := h.Validate(); err != nil {
		return Result{}, err
	}
	if opts.SearchBudget <= 0 {
		opts.SearchBudget = DefaultSearchBudget
	}
	ix := newIndex(h)
	var r Result
	r.Violations = append(r.Violations, checkUnexplained(ix)...)
	r.Violations = append(r.Violations, checkFractured(ix)...)
	v, inc := checkSnapshotConsistency(ix, opts.SearchBudget)
	r.Violations = append(r.Violations, v...)
	r.Inconclusive = append(r.Inconclusive, inc...)
	order, reversals := checkTimestampOrder(ix, opts.MaxSkew, opts.StrictRealTime)
	r.Violations = append(r.Violations, order...)
	r.Notes = append(r.Notes, reversals...)
	v, inc = checkLinearizable(ix, opts.SearchBudget)
	r.Violations = append(r.Violations, v...)
	r.Inconclusive = append(r.Inconclusive, inc...)
	r.Violations = append(r.Violations, checkSessions(h)...)
	r.Violations = append(r.Violations, checkStaleness(h, opts.MaxSkew)...)
	return r, nil
}

func isRead(op *Op) bool {
	return op.Kind == KindLeaderRead || isMultiRead(op)
}

// isMultiRead reports the kinds that read a set of keys as one cut.
func isMultiRead(op *Op) bool {
	return op.Kind == KindSnapshotRead || op.Kind == KindStaleRead || op.Kind == KindStrongRead
}

// checkUnexplained is exact: O(observations).
func checkUnexplained(ix *index) []Violation {
	var out []Violation
	for i := range ix.h.Ops {
		op := &ix.h.Ops[i]
		if !isRead(op) || op.Outcome != OK {
			continue
		}
		for _, o := range op.Reads {
			if o.Absent {
				continue
			}
			w, ok := ix.writer[[2]string{o.Key, o.Value}]
			if !ok {
				out = append(out, Violation{Check: UnexplainedRead, Key: o.Key, Ops: []uint64{op.ID},
					Message: fmt.Sprintf("read %d observed %q=%q, which no write put", op.ID, o.Key, o.Value)})
				continue
			}
			if writer := &ix.h.Ops[w]; !committable(writer) {
				out = append(out, Violation{Check: UnexplainedRead, Key: o.Key, Ops: []uint64{writer.ID, op.ID},
					Message: fmt.Sprintf("read %d observed %q=%q from write %d whose outcome is %s",
						op.ID, o.Key, o.Value, writer.ID, writer.Outcome)})
			}
		}
	}
	return out
}

// precedes reports whether write a is known to be ordered before write b in
// a key's version order: by commit timestamps when both report one, else by
// real time (a completed OK before b was invoked).
func (ix *index) precedes(a, b int) bool {
	if a == b {
		return false
	}
	x, y := &ix.h.Ops[a], &ix.h.Ops[b]
	if x.HasTS && y.HasTS {
		return x.TS.Less(y.TS)
	}
	return x.Outcome == OK && x.Complete < y.Invoke
}

// checkFractured flags a multi-key read that observed transaction W on one
// key and, on another key W wrote, a version known to precede W. Absence is
// a version written by the initial state or by any committable delete; it
// is fractured only if every such candidate precedes W. Cost:
// O(reads * keys^2 * deleters).
func checkFractured(ix *index) []Violation {
	var out []Violation
	for i := range ix.h.Ops {
		op := &ix.h.Ops[i]
		if !isMultiRead(op) || op.Outcome != OK || len(op.Reads) < 2 {
			continue
		}
		reported := make(map[int]bool)
		for _, o1 := range op.Reads {
			if o1.Absent {
				continue
			}
			w, ok := ix.writer[[2]string{o1.Key, o1.Value}]
			if !ok || !committable(&ix.h.Ops[w]) || reported[w] {
				continue
			}
			for _, o2 := range op.Reads {
				if o2.Key == o1.Key {
					continue
				}
				m, wrote := ix.mutation(w, o2.Key)
				if !wrote {
					continue
				}
				if m.Delete && o2.Absent || !m.Delete && !o2.Absent && o2.Value == m.Value {
					continue
				}
				var stale []int
				if o2.Absent {
					allPrecede := true
					for _, d := range ix.deleters.get(o2.Key) {
						if !ix.precedes(d, w) {
							allPrecede = false
							break
						}
						stale = append(stale, d)
					}
					if !allPrecede {
						continue
					}
				} else {
					x, ok := ix.writer[[2]string{o2.Key, o2.Value}]
					if !ok || !ix.precedes(x, w) {
						continue
					}
					stale = append(stale, x)
				}
				reported[w] = true
				ids := []uint64{ix.h.Ops[w].ID, op.ID}
				for _, s := range stale {
					ids = append(ids, ix.h.Ops[s].ID)
				}
				seen := "absent"
				if !o2.Absent {
					seen = fmt.Sprintf("%q", o2.Value)
				}
				out = append(out, Violation{Check: FracturedRead, Key: o2.Key, Ops: ids,
					Message: fmt.Sprintf("read %d observed write %d on %q but %s on %q, which write %d also wrote",
						op.ID, ix.h.Ops[w].ID, o1.Key, seen, o2.Key, ix.h.Ops[w].ID)})
				break
			}
		}
	}
	return out
}

// forEachOrderScope invokes fn with each scope key (key, group, session,
// gateway) written into buf without allocating strings.
func forEachOrderScope(op *Op, buf *[]byte, fn func(scope []byte)) {
	for _, m := range op.Writes {
		*buf = append(append((*buf)[:0], "key\x00"...), m.Key...)
		fn(*buf)
	}
	for _, g := range op.Groups {
		*buf = append(append((*buf)[:0], "group\x00"...), g...)
		fn(*buf)
	}
	if op.Session != "" {
		*buf = append(append((*buf)[:0], "session\x00"...), op.Session...)
		fn(*buf)
	}
	if op.Gateway != "" {
		*buf = append(append((*buf)[:0], "gateway\x00"...), op.Gateway...)
		fn(*buf)
	}
}

// checkTimestampOrder sweeps OK timestamped writes by invocation, keeping
// the largest timestamp completed so far overall and per scope. It is exact:
// O(n log n + n x scopes). A write B whose timestamp does not exceed that of
// an earlier-completed write A sharing a scope is a violation. Otherwise,
// ts(A) >= ts(B) is a causal-reverse observation when the wall times differ
// by at most 2*MaxSkew, and a violation beyond.
func checkTimestampOrder(ix *index, maxSkew int64, strict bool) ([]Violation, []Note) {
	h := ix.h
	var writes []*Op
	for i := range h.Ops {
		op := &h.Ops[i]
		if op.Kind == KindWrite && op.Outcome == OK && op.HasTS {
			writes = append(writes, op)
		}
	}
	byComplete := append([]*Op(nil), writes...)
	sort.Slice(byComplete, func(a, b int) bool { return byComplete[a].Complete < byComplete[b].Complete })
	byInvoke := append([]*Op(nil), writes...)
	sort.Slice(byInvoke, func(a, b int) bool { return byInvoke[a].Invoke < byInvoke[b].Invoke })
	var out []Violation
	var observed []Note
	var maxOp *Op
	var scoped bytemap.Table[int]
	scoped.Reserve(len(writes))
	var scopeBuf []byte
	next := 0
	for _, b := range byInvoke {
		for next < len(byComplete) && byComplete[next].Complete < b.Invoke {
			idx := next
			a := byComplete[idx]
			if maxOp == nil || maxOp.TS.Less(a.TS) {
				maxOp = a
			}
			forEachOrderScope(a, &scopeBuf, func(scope []byte) {
				if mIdx, ok := scoped.Get(scope); !ok || byComplete[mIdx].TS.Less(a.TS) {
					scoped.Put(scope, idx)
				}
			})
			next++
		}
		if maxOp == nil || maxOp.TS.Less(b.TS) {
			continue
		}
		var shared *Op
		var sharedScope string
		forEachOrderScope(b, &scopeBuf, func(scope []byte) {
			if aIdx, ok := scoped.Get(scope); ok {
				a := byComplete[aIdx]
				if b.TS.LessEq(a.TS) && (shared == nil || shared.TS.Less(a.TS)) {
					shared, sharedScope = a, string(scope)
				}
			}
		})
		switch {
		case shared != nil:
			kind, name, _ := strings.Cut(sharedScope, "\x00")
			out = append(out, Violation{Check: TimestampRealTimeOrder, Ops: []uint64{shared.ID, b.ID},
				Message: fmt.Sprintf("write %d completed at %d before write %d (same %s %q) was invoked at %d, but ts %s >= %s",
					shared.ID, shared.Complete, b.ID, kind, name, b.Invoke, shared.TS, b.TS)})
		case strict:
			out = append(out, Violation{Check: TimestampRealTimeOrder, Ops: []uint64{maxOp.ID, b.ID},
				Message: fmt.Sprintf("write %d completed at %d before write %d was invoked at %d, but ts %s >= %s (strict real-time order)",
					maxOp.ID, maxOp.Complete, b.ID, b.Invoke, maxOp.TS, b.TS)})
		case maxOp.TS.WallTime-b.TS.WallTime > 2*maxSkew:
			out = append(out, Violation{Check: TimestampRealTimeOrder, Ops: []uint64{maxOp.ID, b.ID},
				Message: fmt.Sprintf("write %d completed at %d before write %d was invoked at %d, and ts %s exceeds %s by more than 2*MaxSkew (%d)",
					maxOp.ID, maxOp.Complete, b.ID, b.Invoke, maxOp.TS, b.TS, 2*maxSkew)})
		default:
			observed = append(observed, Note{Check: CausalReverse, Ops: []uint64{maxOp.ID, b.ID},
				Exposed: ix.exposes(maxOp, b),
				Message: fmt.Sprintf("write %d completed before write %d was invoked on disjoint groups and gateways, but ts %s >= %s",
					maxOp.ID, b.ID, maxOp.TS, b.TS)})
		}
	}
	return out, observed
}

// exposes returns a read at T in [ts(b), ts(a)) that observed b on one of
// b's keys and did not observe a on one of a's, or 0.
func (ix *index) exposes(a, b *Op) uint64 {
	for i := range ix.h.Ops {
		r := &ix.h.Ops[i]
		if !isMultiRead(r) || r.Outcome != OK || !r.HasTS || r.TS.Less(b.TS) || !r.TS.Less(a.TS) {
			continue
		}
		sawB, missedA := false, false
		for _, o := range r.Reads {
			for _, m := range b.Writes {
				if m.Key == o.Key && !m.Delete && !o.Absent && o.Value == m.Value {
					sawB = true
				}
			}
			for _, m := range a.Writes {
				if m.Key == o.Key && !(m.Delete && o.Absent) && !(!m.Delete && o.Value == m.Value) {
					missedA = true
				}
			}
		}
		if sawB && missedA {
			return r.ID
		}
	}
	return 0
}

// checkSessions is exact: O(n log n). Within a session (sequential by
// contract) every OK snapshot or stale read must report T at least the T of
// every earlier OK read and the commit timestamp of every earlier OK write.
func checkSessions(h *History) []Violation {
	type sessionOps struct {
		name string
		ops  []*Op
	}
	var sessIdx bytemap.Table[uint32]
	sessIdx.Reserve(min(len(h.Ops), 16))
	var sessions []sessionOps
	for i := range h.Ops {
		if op := &h.Ops[i]; op.Session != "" {
			if id, ok := sessIdx.GetString(op.Session); ok {
				sessions[id].ops = append(sessions[id].ops, op)
			} else {
				id = uint32(len(sessions))
				sessIdx.PutString(op.Session, id)
				sessions = append(sessions, sessionOps{name: op.Session, ops: []*Op{op}})
			}
		}
	}
	sort.Slice(sessions, func(a, b int) bool { return sessions[a].name < sessions[b].name })
	var out []Violation
	for _, s := range sessions {
		name := s.name
		ops := s.ops
		sort.Slice(ops, func(a, b int) bool { return ops[a].Invoke < ops[b].Invoke })
		var lastRead, lastWrite *Op
		for _, op := range ops {
			if op.Outcome != OK || !op.HasTS {
				continue
			}
			switch op.Kind {
			case KindWrite:
				if lastWrite == nil || lastWrite.TS.Less(op.TS) {
					lastWrite = op
				}
			case KindSnapshotRead, KindStaleRead, KindStrongRead:
				if lastRead != nil && op.TS.Less(lastRead.TS) {
					out = append(out, Violation{Check: SessionTimestampRegression, Ops: []uint64{lastRead.ID, op.ID},
						Message: fmt.Sprintf("session %q read %d at %s after read %d at %s",
							name, op.ID, op.TS, lastRead.ID, lastRead.TS)})
				}
				if lastWrite != nil && op.TS.Less(lastWrite.TS) {
					out = append(out, Violation{Check: ReadYourWrites, Ops: []uint64{lastWrite.ID, op.ID},
						Message: fmt.Sprintf("session %q read %d at %s after its write %d committed at %s",
							name, op.ID, op.TS, lastWrite.ID, lastWrite.TS)})
				}
				if lastRead == nil || lastRead.TS.Less(op.TS) {
					lastRead = op
				}
			}
		}
	}
	return out
}

// checkStaleness is exact given MaxSkew. Real-time instants and HLC wall
// times are both Unix nanoseconds; the node that picks T reads a physical
// clock within MaxSkew of the recorder's, so T.WallTime >= invoke - bound -
// MaxSkew must hold.
func checkStaleness(h *History, maxSkew int64) []Violation {
	var out []Violation
	for i := range h.Ops {
		op := &h.Ops[i]
		if op.Kind != KindStaleRead || op.Outcome != OK {
			continue
		}
		if floor := op.Invoke - op.Staleness - maxSkew; op.TS.WallTime < floor {
			out = append(out, Violation{Check: StalenessBound, Ops: []uint64{op.ID},
				Message: fmt.Sprintf("stale read %d invoked at %d with bound %d reported T=%s, below %d (skew %d)",
					op.ID, op.Invoke, op.Staleness, op.TS, floor, maxSkew)})
		}
	}
	return out
}
