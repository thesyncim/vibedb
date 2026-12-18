package driver

import (
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
)

// Each stage keeps its prefix fixed until all its right pages have
// contributed ON matches. After the last prefix, RIGHT and FULL stages
// replay only their unmatched rows against an empty prefix.
type cursorJoinStage struct {
	width, next, ordinal        int
	right, active, anti, direct bool
	masks                       joinPageMasks
}

// A mask belongs to a stable page ordinal, not to an output row. Spill
// only the tail, using sparse zeroes for pages with no matches.
type joinPageMasks struct {
	words  []uint64
	f      *os.File
	linked bool
}

const joinMaskWords = 4096

func (m *joinPageMasks) close() error {
	clear(m.words)
	m.words = m.words[:0]
	if m.f == nil {
		return nil
	}
	f := m.f
	m.f = nil
	err := f.Close()
	if m.linked {
		err = errors.Join(err, os.Remove(f.Name()))
	}
	return err
}

func (m *joinPageMasks) mask(i int, add uint64) (uint64, error) {
	if i < joinMaskWords {
		if i >= len(m.words) {
			if add == 0 {
				return 0, nil
			}
			if cap(m.words) <= i {
				newWords := make([]uint64, i+1, min(joinMaskWords, max(i+1, 2*cap(m.words))))
				copy(newWords, m.words)
				m.words = newWords
			} else {
				m.words = m.words[:i+1]
			}
		}
		m.words[i] |= add
		return m.words[i], nil
	}
	if m.f == nil {
		if add == 0 {
			return 0, nil
		}
		f, err := os.CreateTemp("", "vibedb-join-mask-*")
		if err != nil {
			return 0, err
		}
		m.f = f
		m.linked = os.Remove(f.Name()) != nil
	}
	off := int64(i-joinMaskWords) * 8
	var raw [8]byte
	n, err := m.f.ReadAt(raw[:], off)
	if err != nil && !(err == io.EOF && n == 0) {
		return 0, err
	}
	v := binary.LittleEndian.Uint64(raw[:])
	if add&^v != 0 {
		v |= add
		binary.LittleEndian.PutUint64(raw[:], v)
		_, err = m.f.WriteAt(raw[:], off)
		return v, err
	}
	return v, nil
}

func (j *localCursorJoin) multi(q *localCursorPages, plan *query.Statement) (err error) {
	n := len(j.inputs)
	e := &q.step.conn.exec
	// Selective joins often fit in one page even when their theoretical
	// product is much larger. The executor checks each intermediate stage.
	complete := true
	for i := range j.inputs {
		if j.inputs[i].count > 64 {
			complete = false
			break
		}
	}
	if complete {
		for i := range j.inputs {
			shared := false
			for k := 0; k < i; k++ {
				if q.step.tree.Select.From[i].Name == q.step.tree.Select.From[k].Name {
					j.names[i].Snapshot = j.names[k].Snapshot
					shared = true
					break
				}
			}
			if shared {
				continue
			}
			end, err := j.inputs[i].load(q, 0, 64)
			if err != nil {
				return err
			}
			if end != j.inputs[i].count {
				complete = false
				break
			}
			j.names[i].Snapshot = j.inputs[i].batch.Snapshot()
		}
		if complete {
			c, ok, err := plan.TryCompleteJoinPage(e, query.FromNamedSnapshots(j.names, plan.Table()), q.args, 4096)
			if err != nil {
				return err
			}
			if ok {
				if err = q.budget.Admit(&e.Result); err != nil {
					return err
				}
				return q.emit(c)
			}
		}
	}
	if cap(j.stages) < n {
		j.stages = make([]cursorJoinStage, n)
		j.pages = make([]query.MultiOuterPage, n)
	}
	j.stages = j.stages[:n]
	j.pages = j.pages[:n]
	defer func() {
		for i := range j.stages {
			if e := j.stages[i].masks.close(); e != nil {
				err = errors.Join(err, e)
			}
		}
	}()
	// Divide 10 bits across inputs, so each Cartesian page contains at
	// most 1024 pairs. Reserve the larger widths for earlier inputs.
	bits := 10
	// Three keyed inputs can use the same pair allowance as a keyed
	// two-way join while the fixed prefix stays below 1024 rows.
	if n == 3 {
		a, b := q.step.tree.Select.From[1].On, q.step.tree.Select.From[2].On
		if a != nil && b != nil && len(a.Keys) > 0 && len(b.Keys) > 0 {
			bits = 12
		}
	}
	for i := n - 1; i >= 0; i-- {
		b := min(5, bits/(i+1))
		bits -= b
		kind := q.step.tree.Select.From[i].Join
		j.stages[i] = cursorJoinStage{width: 1 << b, right: kind == ast.JoinRight || kind == ast.JoinFull, masks: j.stages[i].masks}
	}
	for first := true; ; first = false {
		ok, err := j.advance(q, n-1, first)
		if !ok || err != nil {
			return err
		}
		src := query.FromNamedSnapshots(j.names, plan.Table())
		c, err := plan.RunMultiOuterInto(e, src, q.args, j.pages)
		if err != nil {
			return err
		}
		for i := 1; i < n; i++ {
			st, p := &j.stages[i], &j.pages[i]
			if st.right && !p.Anti && p.RightMatches != 0 {
				if _, err = st.masks.mask(st.ordinal-1, p.RightMatches); err != nil {
					return err
				}
			}
		}
		if err = q.budget.Admit(&e.Result); err != nil {
			return err
		}
		if err = q.emit(c); err != nil {
			return err
		}
	}
}

func (j *localCursorJoin) advance(q *localCursorPages, i int, first bool) (bool, error) {
	st := &j.stages[i]
	p := &j.pages[i]
	if !st.active {
		if i == 0 {
			if !first {
				return false, nil
			}
		} else {
			if st.direct || st.anti {
				return false, nil
			}
			ok, err := j.advance(q, i-1, first)
			if err != nil {
				return false, err
			}
			if !ok {
				if !st.right {
					return false, nil
				}
				for k := 0; k < i; k++ {
					j.inputs[k].batch.Reset()
					j.names[k].Snapshot = j.inputs[k].batch.Snapshot()
				}
				st.anti = true
			}
			prev := &j.stages[i-1]
			st.direct = first && !prev.active && (i == 1 || prev.direct)
		}
		st.next, st.ordinal = 0, 0
		*p = query.MultiOuterPage{Anti: st.anti || st.direct}
	}
	in := &j.inputs[i]
	end, err := in.load(q, st.next, st.width)
	if err != nil {
		return false, err
	}
	if st.anti {
		p.SkipRight, err = st.masks.mask(st.ordinal, 0)
		if err != nil {
			return false, err
		}
	}
	st.ordinal++
	st.next = end
	st.active = end < in.count
	p.Final = !st.active
	p.RightMatches = 0
	j.names[i].Snapshot = in.batch.Snapshot()
	return true, nil
}
