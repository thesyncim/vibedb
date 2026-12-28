package query

import (
	"errors"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/memlife"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// pageJoin runs a join of any number of tables over page combinations. It
// walks the combinations depth first: each prefix of inputs stays fixed while
// the input after it is read to its end. An outer stage decides an unmatched
// row only after every page on the other side: rows of the prefix on the last
// page of the stage, rows of a RIGHT or FULL stage in a final pass over that
// input, with the rows matched so far kept as one bitmap per page.
//
// Inputs that cannot rewind keep their rows in a log. An input that is known
// to be read once, because the whole prefix fits its first pages, keeps none.
type pageJoin struct {
	inputs []pageJoinInput
	names  []NamedSnapshot
	pages  []MultiOuterPage // one per input; empty without outer stages
	pageJoinRun
}

type pageJoinRun struct {
	plan      *Statement
	budget    scratchBudget
	ownsPlan  bool
	open      bool
	started   bool
	swapped   bool // a two-table RIGHT join holds its right input fixed
	rights    bool // some stage preserves its right input
	empty     bool // the first input is empty and nothing else is preserved
	stop      bool // an inner join met an empty input
	dropBatch bool // limits pool storage independently of the caller's page limit
	largest   int
	retain    int64
}

type pageJoinInput struct {
	batch   store.ScanBatch
	sink    PageSink
	reader  pageLogReader
	masks   pageMasks
	log     pageLog
	holder  int // the input whose log holds this table's rows
	width   int
	ordinal int // pages read in this pass
	right   bool
	rewinds bool // the source repeats this input by itself
	active  bool // this pass has more pages
	direct  bool // read once: no later prefix exists
	anti    bool // final pass, for unmatched rows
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
		in.sink = PageSink{}
		in.width, in.ordinal, in.holder = 0, 0, 0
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
		j.inputs = make([]pageJoinInput, n)
		j.names = make([]NamedSnapshot, n)
	}
	j.inputs, j.names = j.inputs[:n], j.names[:n]
	// Bound the rows of one combination: 1,024 pairs for a nested loop, and
	// 4,096 where every stage has a key to probe with. Earlier inputs get the
	// remainder, so fewer prefixes repeat the inputs after them.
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
		in.width, in.holder = 1<<share, i
		in.log.budget = &j.budget
		in.rewinds = src.Rewind(i)
		_, in.right = pageJoinPreserves(from[i].Join)
	}
	for i := range j.inputs {
		j.names[i].Name = from[i].Name
		for k := range i {
			if from[k].Name != from[i].Name {
				continue
			}
			// The catalog of one run is keyed by table name, so a repeated
			// table gets a private name.
			self = true
			j.names[i].Name = pageJoinName(i)
			j.inputs[i].holder = k
			j.inputs[k].log.keep = true
			break
		}
	}
	if n == 2 && from[1].Join == sqlast.JoinRight {
		j.swapped, j.rights = true, false
		j.inputs[1].right = false
	}
	if outer {
		if cap(j.pages) < n {
			j.pages = make([]MultiOuterPage, n)
		}
		j.pages = j.pages[:n]
	}
	j.plan = d.statement
	// The storage join of two tables has no page hooks; its FULL form always
	// takes the general pipeline, whose extra misses the page state drops.
	if full := outer && d.statement.relationJoin() == nil; self || full {
		return j.preparePlan(d.statement, outer && n == 2)
	}
	return nil
}

func (j *pageJoin) preparePlan(s *Statement, full bool) (err error) {
	j.ownsPlan = true
	if full {
		// Only this shape needs a FULL plan, so the statement's cached plan is one.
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

// takePagePlan returns the statement prepared over private table names. It is
// kept with the statement between executions.
func (s *Statement) takePagePlan(names []NamedSnapshot) (*Statement, error) {
	if p := s.pagePlan; p != nil {
		s.pagePlan = nil
		return p, nil
	}
	return s.preparePagePlan(names, false)
}

// keepPagePlan returns a plan to the statement, which may have been released
// while its cursor was open.
func (s *Statement) keepPagePlan(p *Statement) {
	if s.tree != nil && s.pagePlan == nil && len(s.tree.Columns) <= 16 {
		s.pagePlan = p
	} else {
		p.Release()
	}
}

// preparePagePlan prepares the statement again with its tables under names,
// and its join as FULL if asked: the match state of the pages then drops the
// rows that the authored join does not preserve.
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

// at maps a depth of the walk to its input.
func (j *pageJoin) at(depth int) *pageJoinInput { return &j.inputs[j.index(depth)] }

func (j *pageJoin) index(depth int) int {
	if j.swapped {
		return 1 - depth
	}
	return depth
}

// next evaluates the next page combination.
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
		in, p := &j.inputs[i], &j.pages[i]
		if in.right && !p.Anti && p.RightMatches != 0 {
			if _, err := in.masks.mask(&j.budget, in.ordinal-1, p.RightMatches); err != nil {
				return Cursor{}, false, err
			}
		}
	}
	return c, true, d.budget.Admit(&d.exec.Result)
}

// complete joins small inputs in one run. A selective join often fits even
// when the product of its inputs is large; the executor checks each stage.
func (j *pageJoin) complete(d *PageDriver, src PageSource) (Cursor, bool, error) {
	fits := true
	for i := range j.inputs {
		in := &j.inputs[i]
		if h := &j.inputs[in.holder]; h != in {
			j.names[i].Snapshot = h.batch.Snapshot()
			continue
		}
		// The page of one shard can be short, so read on until the input
		// ends or proves too large. The walk starts over with these rows.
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
		if in.active {
			fits = false
			break
		}
		if i == 0 && !j.rights && in.batch.Snapshot().Len() == 0 {
			// Nothing can follow an empty first input. The walk runs the
			// statement once without reading the others.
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

// advance moves to the next page of the input at depth, and of the inputs
// before it when that one ends. A missing input still yields an empty page,
// so that later RIGHT and FULL stages can preserve their rows.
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
				// Every earlier input is exhausted. Empty them all, so that
				// the final pass cannot repeat a match.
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
		// Every row of this page matched: no need to probe the stages after.
		if !in.active {
			return false, nil
		}
	}
	if depth == 0 && !in.active && !j.rights && in.batch.Snapshot().Len() == 0 {
		j.empty = true
	}
	if page != nil {
		page.Final = !in.active
		page.RightMatches = 0
	} else if in.ordinal == 1 && !in.active && in.batch.Snapshot().Len() == 0 {
		j.stop = true
	}
	j.names[i].Snapshot = in.batch.Snapshot()
	return true, nil
}

// load replaces the batch of input i with its next page of up to width rows,
// starting over when no pass is active. Page boundaries depend only on the
// rows, so a repeated pass sees the same pages.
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
		more, err := src.ReadPage(i, width, sink)
		in.active = more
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
