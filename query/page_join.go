package query

import (
	"errors"
	"math/bits"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibemem/memlife"
)

// pageJoin runs a join of any number of tables over page combinations depth first.
type pageJoin struct {
	inputs []pageJoinInput
	names  []NamedSnapshot
	pages  []MultiOuterPage
	pageJoinRun
}

type pageJoinRun struct {
	plan      *Statement
	budget    scratchBudget
	ownsPlan  bool
	open      bool
	started   bool
	swapped   bool
	rights    bool
	empty     bool
	stop      bool
	dropBatch bool
	largest   int
	retain    int64
}

type pageJoinInput struct {
	batch   store.ScanBatch
	sink    PageSink
	reader  pageLogReader
	masks   pageMasks
	log     pageLog
	holder  int
	width   int
	ordinal int
	right   bool
	rewinds bool
	active  bool
	direct  bool
	anti    bool
	large   bool
}

var pageJoinPool = memlife.NewPool(nil, (*pageJoin).resetForPool)

func (j *pageJoin) resetForPool() bool {
	if j.dropBatch || cap(j.inputs) > 8 || cap(j.names) > 8 || cap(j.pages) > 8 {
		return false
	}
	for i := range j.inputs {
		in := &j.inputs[i]
		if in.large || cap(in.reader.window) > pageLogWindow {
			return false
		}
		in.batch.Reset()
		in.masks = pageMasks{words: memlife.ReuseCap(in.masks.words, 2*pageMaskWords)}
		in.reader = pageLogReader{window: memlife.ReuseBytes(in.reader.window, pageLogWindow)}
		in.sink, in.width, in.ordinal, in.holder = PageSink{}, 0, 0, 0
		in.right, in.rewinds, in.active, in.direct, in.anti, in.large = false, false, false, false, false, false
	}
	j.names = memlife.ResetSlice(j.names[:cap(j.names)], 8)
	j.pages = memlife.ResetSlice(j.pages[:cap(j.pages)], 8)
	j.pageJoinRun = pageJoinRun{}
	return true
}

func pageJoinPreserves(kind sqlast.JoinKind) (left, right bool) {
	return kind == sqlast.JoinLeft || kind == sqlast.JoinFull, kind == sqlast.JoinRight || kind == sqlast.JoinFull
}

func (j *pageJoin) start(d *PageDriver, src PageSource) error {
	j.open = true
	from := d.statement.tree.From
	n := len(from)
	opts, err := normalizeFileOptions(d.exec.Options)
	if err != nil {
		return err
	}
	j.budget = scratchBudget{dir: opts.spillDir, limit: opts.spillBytes}
	j.largest, j.retain = d.limits.Input, d.limits.Retain
	if cap(j.inputs) < n {
		j.inputs, j.names = make([]pageJoinInput, n), make([]NamedSnapshot, n)
	}
	j.inputs, j.names = j.inputs[:n], j.names[:n]
	outer, self, budget := false, false, 12
	for i := 1; i < n; i++ {
		l, r := pageJoinPreserves(from[i].Join)
		outer, j.rights = outer || l || r, j.rights || r
		if from[i].On == nil || len(from[i].On.Keys) == 0 {
			budget = 10
		}
	}
	for i := n - 1; i >= 0; i-- {
		in := &j.inputs[i]
		share := min(6, budget/(i+1))
		budget -= share
		in.width, in.holder, in.log.budget, in.rewinds = 1<<share, i, &j.budget, src.Rewind(i)
		_, in.right = pageJoinPreserves(from[i].Join)
	}
	for i := range j.inputs {
		j.names[i].Name = from[i].Name
		for k := range i {
			if from[k].Name != from[i].Name {
				continue
			}
			self = true
			j.names[i].Name = pageJoinName(i)
			j.inputs[i].holder = k
			j.inputs[k].log.keep = true
			break
		}
	}
	if n == 2 && from[1].Join == sqlast.JoinRight {
		j.swapped, j.rights, j.inputs[1].right = true, false, false
	}
	if outer {
		if cap(j.pages) < n {
			j.pages = make([]MultiOuterPage, n)
		}
		j.pages = j.pages[:n]
	}
	j.plan = d.statement
	if full := outer && d.statement.relationJoin() == nil; self || full {
		return j.preparePlan(d.statement, outer && n == 2)
	}
	return nil
}

func (j *pageJoin) preparePlan(s *Statement, full bool) (err error) {
	j.ownsPlan = true
	if full {
		if j.plan = s.pagePlan; j.plan != nil {
			s.pagePlan = nil
			return nil
		}
		j.plan, err = s.preparePagePlan(j.names, true)
		return err
	}
	j.plan, err = s.takePagePlan(j.names)
	return err
}

func (s *Statement) takePagePlan(names []NamedSnapshot) (*Statement, error) {
	if p := s.pagePlan; p != nil {
		s.pagePlan = nil
		return p, nil
	}
	return s.preparePagePlan(names, false)
}

func (s *Statement) keepPagePlan(p *Statement) {
	if s.tree != nil && s.pagePlan == nil && len(s.tree.Columns) <= 16 {
		s.pagePlan = p
	} else {
		p.Release()
	}
}

func (s *Statement) preparePagePlan(names []NamedSnapshot, full bool) (*Statement, error) {
	tree := *s.tree
	tree.From = append([]sqlast.TableRef(nil), s.tree.From...)
	for i := range tree.From {
		tree.From[i].Name = names[i].Name
	}
	if full {
		tree.From[1].Join = sqlast.JoinFull
	}
	hints := make([]ParameterType, tree.Params)
	for i := range hints {
		hints[i] = s.ParameterType(i)
	}
	return PrepareParsedStatementWithParameterTypes(s.text, &tree, hints)
}

func pageJoinName(i int) string {
	const names = "\x00a\x00b\x00c\x00d\x00e\x00f\x00g\x00h"
	if i < len(names)/2 {
		return names[2*i : 2*i+2]
	}
	return "\x00join" + strconv.Itoa(i)
}

func (j *pageJoin) index(depth int) int {
	if j.swapped {
		return 1 - depth
	}
	return depth
}

func (j *pageJoin) at(depth int) *pageJoinInput { return &j.inputs[j.index(depth)] }

func (j *pageJoin) next(d *PageDriver, src PageSource) (Cursor, bool, error) {
	if !j.open {
		if err := j.start(d, src); err != nil {
			return Cursor{}, false, err
		}
		if len(j.inputs) > 2 {
			if c, ok, err := j.complete(d, src); ok || err != nil {
				return c, ok, err
			}
		}
	}
	if j.stop {
		return Cursor{}, false, nil
	}
	ok, err := j.advance(src, d.exec.Options.Cancel, len(j.inputs)-1)
	if !ok || err != nil {
		return Cursor{}, false, err
	}
	j.started = true
	from := FromNamedSnapshots(j.names, j.plan.Table())
	var c Cursor
	if len(j.pages) == 0 {
		c, err = j.plan.RunInto(d.exec, from, d.args)
	} else {
		c, err = j.plan.RunMultiOuterInto(d.exec, from, d.args, j.pages)
	}
	if err != nil {
		return Cursor{}, false, err
	}
	for i := range j.pages {
		if in, p := &j.inputs[i], &j.pages[i]; in.right && !p.Anti && p.RightMatches != 0 {
			if _, err := in.masks.mask(&j.budget, in.ordinal-1, p.RightMatches); err != nil {
				return Cursor{}, false, err
			}
		}
	}
	return c, true, d.budget.Admit(&d.exec.Result)
}

func (j *pageJoin) complete(d *PageDriver, src PageSource) (Cursor, bool, error) {
	fits := true
	for i := range j.inputs {
		in := &j.inputs[i]
		if h := &j.inputs[in.holder]; h != in {
			j.names[i].Snapshot = h.batch.Snapshot()
			continue
		}
		keep := in.log.keep
		in.log.keep = true
		for !in.rewinds && !in.log.ended && in.log.docs <= 64 {
			if err := in.log.fill(src, i, j.largest); err != nil {
				return Cursor{}, false, err
			}
		}
		in.log.keep = keep
		if !in.rewinds && (!in.log.ended || in.log.docs > 64) {
			fits = false
			break
		}
		if err := j.load(src, d.exec.Options.Cancel, i, 64); err != nil {
			return Cursor{}, false, err
		}
		if in.active || (i == 0 && !j.rights && in.batch.Snapshot().Len() == 0) {
			fits = false
			break
		}
		j.names[i].Snapshot = in.batch.Snapshot()
	}
	if fits {
		c, ok, err := j.plan.TryCompleteJoinPage(d.exec, FromNamedSnapshots(j.names, j.plan.Table()), d.args, 4096)
		if err == nil && ok {
			err = d.budget.Admit(&d.exec.Result)
		}
		if ok || err != nil {
			j.stop = true
			return c, ok, err
		}
	}
	for i := range j.inputs {
		j.inputs[i].active = false
	}
	return Cursor{}, false, nil
}

func (j *pageJoin) advance(src PageSource, cancel *CancelFlag, depth int) (bool, error) {
	i := j.index(depth)
	in := &j.inputs[i]
	var page *MultiOuterPage
	if len(j.pages) != 0 {
		page = &j.pages[depth]
	}
	if !in.active {
		if depth == 0 {
			if j.started {
				return false, nil
			}
		} else {
			if in.direct || in.anti {
				return false, nil
			}
			ok, err := j.advance(src, cancel, depth-1)
			if err != nil {
				return false, err
			}
			if !ok {
				if !in.right {
					return false, nil
				}
				for k := range i {
					j.inputs[k].batch.Reset()
					j.names[k].Snapshot = j.inputs[k].batch.Snapshot()
				}
				in.anti = true
			}
			prev := j.at(depth - 1)
			in.direct = !j.started && !prev.active && (depth == 1 || prev.direct)
			if h := &j.inputs[in.holder]; !in.direct {
				h.log.keep = true
			}
		}
		in.ordinal = 0
		if page != nil {
			*page = MultiOuterPage{Anti: in.anti || in.direct && in.right, swapped: j.swapped}
		}
	}
	for {
		if j.empty {
			in.batch.Reset()
			in.active = false
		} else if err := j.load(src, cancel, i, in.width); err != nil {
			return false, err
		}
		in.ordinal++
		if !in.anti {
			break
		}
		matched, err := in.masks.mask(&j.budget, in.ordinal-1, 0)
		if err != nil {
			return false, err
		}
		page.SkipRight = matched
		if in.batch.Snapshot().Len() != bits.OnesCount64(matched) {
			break
		}
		if !in.active {
			return false, nil
		}
	}
	if depth == 0 && !in.active && !j.rights && in.batch.Snapshot().Len() == 0 {
		j.empty = true
	}
	if page != nil {
		page.Final, page.RightMatches = !in.active, 0
	} else if in.ordinal == 1 && !in.active && in.batch.Snapshot().Len() == 0 {
		j.stop = true
	}
	j.names[i].Snapshot = in.batch.Snapshot()
	return true, nil
}

func (j *pageJoin) load(src PageSource, cancel *CancelFlag, i, width int) (err error) {
	if err := cancel.err(); err != nil {
		return err
	}
	in := &j.inputs[i]
	in.batch.Reset()
	in.sink = PageSink{batch: &in.batch}
	sink := &in.sink
	defer func() {
		in.large = in.large || sink.bytes > j.retain
		j.dropBatch = j.dropBatch || err != nil || sink.bytes > pageLogRetain
	}()
	if in.rewinds {
		if !in.active && !src.Rewind(i) {
			return errors.New("query: join input cannot rewind")
		}
		in.active, err = src.ReadPage(i, width, sink)
		return err
	}
	log := &j.inputs[in.holder].log
	if !in.active {
		in.reader.at = 0
	}
	for sink.rows < width && sink.bytes < j.retain {
		if in.reader.at == log.end {
			if log.ended {
				break
			}
			if err := log.fill(src, in.holder, j.largest); err != nil {
				return err
			}
			continue
		}
		doc, err := in.reader.next(log)
		if err != nil {
			return err
		}
		if err := sink.Append(doc); err != nil {
			return err
		}
	}
	in.active = in.reader.at != log.end || !log.ended
	return nil
}

func (j *pageJoin) close(d *PageDriver) error {
	var err error
	for i := range j.inputs {
		in := &j.inputs[i]
		err = errors.Join(err, in.log.close(), in.masks.close())
	}
	if j.ownsPlan && j.plan != nil {
		if err == nil {
			d.statement.keepPagePlan(j.plan)
		} else {
			j.plan.Release()
		}
	}
	if err == nil {
		pageJoinPool.Put(j)
	}
	return err
}
