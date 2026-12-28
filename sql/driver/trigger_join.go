package driver

import (
	"bytes"
	"slices"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

type transitionPair struct {
	path, op   string
	key, other vibejson.CompiledPointer
}

func compileTransitionPair(fn *sqlfunc.Trigger, t TriggerInfo) (*transitionPair, *sqlfunc.Trigger, error) {
	if !t.Transition || !t.After || !t.Statement || t.Events != uint8(ast.TriggerUpdate) || !fn.ReturnNull || fn.Transition != "old" || fn.Join.Right != "new" || fn.BindTransition(true) != t.Body {
		return nil, nil, ErrReplicatedShardStoreProfile
	}
	path := "/" + strings.ReplaceAll(strings.ReplaceAll(fn.Join.Key, "~", "~0"), "/", "~1")
	ptr, err := vibejson.CompilePointer(path)
	if err != nil {
		return nil, nil, err
	}
	other := ptr
	if fn.Join.RightKey != fn.Join.Key {
		path = ""
		other, err = vibejson.CompilePointer("/" + strings.ReplaceAll(strings.ReplaceAll(fn.Join.RightKey, "~", "~0"), "/", "~1"))
		if err != nil {
			return nil, nil, err
		}
	}
	lowered, err := sqlfunc.CompileTrigger(fn.TransitionValues(true))
	return &transitionPair{path, fn.Join.Operator, ptr, other}, lowered, err
}

// Unchanged primary keys cannot match another transition row because
// both snapshots are unique. Moved keys join against other moved keys.
func (p *transitionPair) direct(m *tableMeta, old, doc []byte) bool {
	if p.op != "=" || p.path == "" || p.path != m.PrimaryKey || len(m.PrimaryKeys) > 1 {
		return false
	}
	left, found, err := p.key.GetRaw(old)
	if err != nil || !found || left.IsNull() {
		return false
	}
	right, found, err := p.key.GetRaw(doc)
	return err == nil && found && !right.IsNull() && bytes.Equal(left.Bytes(), right.Bytes())
}

func (m *tableMeta) bufferedJoin(i int) bool {
	if !m.Triggers[i].Transition {
		return false
	}
	a := m.compiledConstraintsFor().checks[i].action
	return a != nil && a.pair != nil
}

// Offsets rather than pointers keep the GC work independent of row count.
// Only changed PKs or rows with a non-key join need storage. The statement
// budget includes the document arena, row offsets and hash-index scratch.
type transitionJoinRows struct {
	docs  []byte
	rows  []transitionJoinRow
	heads []uint32
	keys  query.RawJoinKeys
}
type transitionJoinRow struct {
	binding, start, split, end, next uint32
}

func (r *transitionJoinRows) reset() {
	if cap(r.docs)+20*cap(r.rows)+4*cap(r.heads) > 64<<10 {
		*r = transitionJoinRows{}
		return
	}
	r.docs = r.docs[:0]
	r.rows = r.rows[:0]
	r.heads = r.heads[:0]
	r.keys.Reset()
}

func (r *transitionJoinRows) observe(m *tableMeta, i int, doc, old []byte) error {
	pair := m.compiledConstraintsFor().checks[i].action.pair
	if pair.direct(m, old, doc) {
		return nil
	}
	if int64(len(r.docs))+int64(len(doc))+int64(len(old))+int64(len(r.rows)+1)*28 > query.DefaultIntermediateBytes {
		return &wasmFuncError{"54000", "transition join exceeds intermediate memory limit"}
	}
	start := len(r.docs)
	r.docs = append(r.docs, old...)
	split := len(r.docs)
	r.docs = append(r.docs, doc...)
	r.rows = append(r.rows, transitionJoinRow{binding: uint32(i), start: uint32(start), split: uint32(split), end: uint32(len(r.docs))})
	return nil
}

func (r *transitionJoinRows) emit(m *tableMeta, i int, emit triggerEmitter, tx ...TriggerTransaction) error {
	if len(r.rows) == 0 {
		return nil
	}
	check := &m.compiledConstraintsFor().checks[i]
	pair := check.action.pair
	if pair.op != "=" {
		return r.emitOrdered(m, i, pair, check, emit, tx...)
	}
	size := 1
	for size < len(r.rows) {
		size *= 2
	}
	if cap(r.heads) < size {
		r.heads = make([]uint32, size)
	} else {
		r.heads = r.heads[:size]
		clear(r.heads)
	}
	mask := uint64(size - 1)
	// Reverse chaining preserves encounter order among equal keys. Probe
	// directly into the emitter so a many-to-many result is never buffered.
	for j := len(r.rows) - 1; j >= 0; j-- {
		row := &r.rows[j]
		if row.binding != uint32(i) {
			continue
		}
		key, ok, err := pair.other.GetRaw(r.docs[row.split:row.end])
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		hash, valid := r.keys.Hash(key)
		if !valid {
			continue
		}
		row.next = r.heads[hash&mask]
		r.heads[hash&mask] = uint32(j + 1)
	}
	for _, row := range r.rows {
		if row.binding != uint32(i) {
			continue
		}
		old := r.docs[row.start:row.split]
		key, ok, err := pair.key.GetRaw(old)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		hash, valid := r.keys.Hash(key)
		if !valid {
			continue
		}
		for index := r.heads[hash&mask]; index != 0; {
			candidate := r.rows[index-1]
			index = candidate.next
			doc := r.docs[candidate.split:candidate.end]
			other, ok, err := pair.other.GetRaw(doc)
			if err != nil {
				return err
			}
			if !ok || !r.keys.Equal(key, other) {
				continue
			}
			if _, err := runRowTrigger(nil, check, m.Triggers[i], doc, old, 0, emit, tx...); err != nil {
				return err
			}
		}
	}
	return nil
}

// For inequalities, sort an index of non-null NEW operands once. Each OLD
// operand selects one or two intervals without comparing every possible pair.
func (r *transitionJoinRows) emitOrdered(m *tableMeta, i int, pair *transitionPair, check *compiledCheckConstraint, emit triggerEmitter, tx ...TriggerTransaction) error {
	if cap(r.heads) < len(r.rows) {
		r.heads = make([]uint32, 0, len(r.rows))
	} else {
		r.heads = r.heads[:0]
	}
	for j, row := range r.rows {
		if row.binding != uint32(i) {
			continue
		}
		v, ok, err := pair.other.GetRaw(r.docs[row.split:row.end])
		if err != nil {
			return err
		}
		if ok && !v.IsNull() {
			r.heads = append(r.heads, uint32(j))
		}
	}
	keyAt := func(j uint32) vibejson.RawValue {
		row := r.rows[j]
		// Immutable validated documents and the same pointer used above.
		key, _, _ := pair.other.GetRaw(r.docs[row.split:row.end])
		return key
	}
	slices.SortFunc(r.heads, func(a, b uint32) int {
		if cmp := r.keys.Compare(keyAt(a), keyAt(b)); cmp != 0 {
			return cmp
		}
		return int(a) - int(b)
	})
	for _, row := range r.rows {
		if row.binding != uint32(i) {
			continue
		}
		old := r.docs[row.start:row.split]
		key, ok, err := pair.key.GetRaw(old)
		if err != nil {
			return err
		}
		if !ok || key.IsNull() {
			continue
		}
		send := func(indices []uint32) error {
			for _, index := range indices {
				candidate := r.rows[index]
				doc := r.docs[candidate.split:candidate.end]
				if _, err := runRowTrigger(nil, check, m.Triggers[i], doc, old, 0, emit, tx...); err != nil {
					return err
				}
			}
			return nil
		}
		var lo, hi int
		if pair.op == "<=" || pair.op == ">" || pair.op == "<>" {
			lo = sort.Search(len(r.heads), func(j int) bool { return r.keys.Compare(keyAt(r.heads[j]), key) >= 0 })
		}
		if pair.op == "<" || pair.op == ">=" || pair.op == "<>" {
			hi = sort.Search(len(r.heads), func(j int) bool { return r.keys.Compare(keyAt(r.heads[j]), key) > 0 })
		}
		var result []uint32
		switch pair.op {
		case "<":
			result = r.heads[hi:]
		case "<=":
			result = r.heads[lo:]
		case ">":
			result = r.heads[:lo]
		case ">=":
			result = r.heads[:hi]
		case "<>":
			if err := send(r.heads[:lo]); err != nil {
				return err
			}
			result = r.heads[hi:]
		default:
			return errTriggerShape
		}
		if err := send(result); err != nil {
			return err
		}
	}
	return nil
}
