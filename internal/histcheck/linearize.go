package histcheck

import (
	"fmt"
	"sort"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Per-key linearizability of writes, leader reads and strong reads (each
// key a strong read observed), by the Wing-Gong
// search with Lowe's memoization of (linearized set, register state).
//
// Each key is checked independently against a register whose state is a
// value or absence. A multi-key write contributes its mutation of that key.
// A definitely failed or refused write and every non-OK read are dropped.
// An unknown-outcome write is optional: it has no return event, so the
// search may linearize it at any point after its invocation or never.
//
// The reduction is sound (a per-key failure is a real violation: the
// projection of a linearizable history onto one key is linearizable) but
// incomplete for cross-key real-time anomalies of multi-key writes. Worst
// case is exponential in the per-key concurrency; the memo bounds it by
// 2^n * states, and SearchBudget caps it, reporting inconclusive.

type linOp struct {
	id       uint64
	invoke   int64
	complete int64
	write    bool
	present  bool
	value    string
}

type linEvent struct {
	op    int
	call  bool
	at    int64
	prev  *linEvent
	next  *linEvent
	match *linEvent
}

func checkLinearizable(ix *index, budget int) ([]Violation, []Inconclusive) {
	type keyLinOps struct {
		key     string
		ops     []linOp
		hasRead bool
	}
	var perKeyIdx bytemap.Table[uint32]
	var perKey []keyLinOps
	addOp := func(key string, lo linOp) {
		if id, ok := perKeyIdx.GetString(key); ok {
			entry := &perKey[id]
			entry.ops = append(entry.ops, lo)
			if !lo.write {
				entry.hasRead = true
			}
			return
		}
		id := uint32(len(perKey))
		perKeyIdx.PutString(key, id)
		perKey = append(perKey, keyLinOps{key: key, ops: []linOp{lo}, hasRead: !lo.write})
	}
	for i := range ix.h.Ops {
		op := &ix.h.Ops[i]
		switch {
		case op.Kind == KindWrite && committable(op):
			for _, m := range op.Writes {
				addOp(m.Key, linOp{id: op.ID, invoke: op.Invoke,
					complete: op.Complete, write: true, present: !m.Delete, value: m.Value})
			}
		case (op.Kind == KindLeaderRead || op.Kind == KindStrongRead) && op.Outcome == OK:
			for _, o := range op.Reads {
				addOp(o.Key, linOp{id: op.ID, invoke: op.Invoke,
					complete: op.Complete, present: !o.Absent, value: o.Value})
			}
		}
	}
	var active []keyLinOps
	for _, entry := range perKey {
		if entry.hasRead {
			active = append(active, entry)
		}
	}
	sort.Slice(active, func(a, b int) bool { return active[a].key < active[b].key })
	var violations []Violation
	var inconclusive []Inconclusive
	for _, entry := range active {
		key := entry.key
		ops := entry.ops
		ok, explored, witness := linearizeKey(ops, budget)
		switch {
		case explored > budget:
			inconclusive = append(inconclusive, Inconclusive{Check: Nonlinearizable,
				Message: fmt.Sprintf("key %q: search exhausted its budget", key)})
		case !ok:
			witness = minimizeLinearization(ops, witness[0], budget)
			violations = append(violations, Violation{Check: Nonlinearizable, Key: key, Ops: witness,
				Message: fmt.Sprintf("key %q: these writes and leader reads have no linearization", key)})
		}
	}
	return violations, inconclusive
}

type register struct {
	present bool
	value   string
}

// linearizeKey returns whether ops linearize, the nodes explored, and on
// failure the op whose return blocked the deepest partial linearization.
func linearizeKey(ops []linOp, budget int) (bool, int, []uint64) {
	var events []*linEvent
	for i, op := range ops {
		call := &linEvent{op: i, call: true, at: op.invoke}
		events = append(events, call)
		if op.complete != Never {
			ret := &linEvent{op: i, at: op.complete}
			call.match = ret
			events = append(events, ret)
		}
	}
	// Strict precedence: a returns before b only if a.complete < b.invoke,
	// so at equal instants calls sort first.
	sort.SliceStable(events, func(a, b int) bool {
		if events[a].at != events[b].at {
			return events[a].at < events[b].at
		}
		return events[a].call && !events[b].call
	})
	head := &linEvent{}
	tail := head
	for _, e := range events {
		tail.next, e.prev = e, tail
		tail = e
	}
	lift := func(e *linEvent) {
		e.prev.next = e.next
		if e.next != nil {
			e.next.prev = e.prev
		}
		if m := e.match; m != nil {
			m.prev.next = m.next
			if m.next != nil {
				m.next.prev = m.prev
			}
		}
	}
	unlift := func(e *linEvent) {
		if m := e.match; m != nil {
			m.prev.next = m
			if m.next != nil {
				m.next.prev = m
			}
		}
		e.prev.next = e
		if e.next != nil {
			e.next.prev = e
		}
	}
	type frame struct {
		e     *linEvent
		state register
	}
	words := (len(ops) + 63) / 64
	linearized := make([]uint64, words)
	var cache bytemap.Set
	cache.Reserve(max(len(ops)*2, 8))
	keyBuf := make([]byte, 0, words*8+32)
	fillCacheKey := func(state register) []byte {
		b := keyBuf[:0]
		for _, w := range linearized {
			for s := 0; s < 64; s += 8 {
				b = append(b, byte(w>>s))
			}
		}
		if state.present {
			b = append(b, 1)
			b = append(b, state.value...)
		} else {
			b = append(b, 0)
		}
		keyBuf = b
		return b
	}
	var stack []frame
	state := register{}
	entry := head.next
	explored := 0
	deepest := -1
	deepestDepth := -1
	for head.next != nil {
		explored++
		if explored > budget {
			return false, explored, nil
		}
		if entry == nil {
			return true, explored, nil
		}
		if entry.call {
			op := ops[entry.op]
			next, ok := state, true
			if op.write {
				next = register{present: op.present, value: op.value}
			} else {
				ok = state.present == op.present && state.value == op.value
			}
			if ok {
				linearized[entry.op/64] |= 1 << (entry.op % 64)
				if cache.Add(fillCacheKey(next)) {
					stack = append(stack, frame{entry, state})
					state = next
					lift(entry)
					entry = head.next
					continue
				}
				linearized[entry.op/64] &^= 1 << (entry.op % 64)
			}
			entry = entry.next
			continue
		}
		if len(stack) > deepestDepth {
			deepestDepth, deepest = len(stack), entry.op
		}
		if len(stack) == 0 {
			break
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		linearized[top.e.op/64] &^= 1 << (top.e.op % 64)
		unlift(top.e)
		entry = top.e.next
	}
	if head.next == nil {
		return true, explored, nil
	}
	return false, explored, []uint64{ops[deepest].id}
}

// maxMinimizeOps bounds deletion minimization of a per-key witness.
const maxMinimizeOps = 256

// minimizeLinearization shrinks a non-linearizable per-key history to a
// witness from which no single op can be removed without it linearizing.
// It first cuts every op invoked after the blocking op returned: such an op
// cannot be linearized before that return, so the cut usually stays a
// violation (it is verified, and the full history is used otherwise).
func minimizeLinearization(ops []linOp, blocking uint64, budget int) []uint64 {
	cut := Never
	for _, op := range ops {
		if op.id == blocking {
			cut = op.complete
		}
	}
	candidate := make([]linOp, 0, len(ops))
	for _, op := range ops {
		if op.invoke <= cut {
			candidate = append(candidate, op)
		}
	}
	if ok, explored, _ := linearizeKey(candidate, budget); ok || explored > budget {
		candidate = ops
	}
	if len(candidate) <= maxMinimizeOps {
		for i := 0; i < len(candidate); {
			if candidate[i].write && candidate[i].present && observedBy(candidate, candidate[i].value) {
				// Removing the only writer of an observed value would turn
				// the witness into an unexplained read.
				i++
				continue
			}
			trial := append(append([]linOp(nil), candidate[:i]...), candidate[i+1:]...)
			if ok, explored, _ := linearizeKey(trial, budget); !ok && explored <= budget {
				candidate = trial
				continue
			}
			i++
		}
	}
	ids := make([]uint64, len(candidate))
	for i, op := range candidate {
		ids[i] = op.id
	}
	return ids
}

func observedBy(ops []linOp, value string) bool {
	for _, op := range ops {
		if !op.write && op.present && op.value == value {
			return true
		}
	}
	return false
}
