package query

import (
	"errors"
	"hash/maphash"
	"math"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibemem/spill"
)

// hashJoin runs a two-table equi-join over page sources with bounded memory.
// While the build side fits its share of work_mem it is one batch, and the
// probe side passes it in chunks large enough to amortize each hash build.
// Otherwise both sides are routed by the hash of their key into partitions
// of one scratch file, and every partition pair is joined by itself. Rows
// that can match always share a partition, so each pair is exact.
//
// A partition whose build side does not fit is split again under a new seed.
// No split separates rows with one key, so a partition that stays too large
// is joined in build chunks: every chunk meets every probe row, and an outer
// join decides an unmatched row after its last chunk, from one bit per row.
//
// The statement itself joins each pair of batches. It keeps the residual
// condition, the WHERE clause and the projection, so a spilled join answers
// like one in memory.
type hashJoin struct {
	batches   [2]store.ScanBatch // by FROM position, like every [2] below
	names     [2]NamedSnapshot
	pages     [2]MultiOuterPage
	matches   joinRowMatches
	masks     pageMasks
	arena     []byte // documents of the chunk that is being read
	ends      []int  // end of each document in the arena
	key       []byte
	pending   []hashJoinPair
	routes    []hashJoinRoute
	routeSlab []byte
	keys      [2][]vibejson.CompiledPointer
	keyPaths  [2][]string
	kinds     [2][]uint8 // value domains seen per key
	spillFile spill.File
	spillLog  spill.Log
	spillArr  spill.Array
	hashJoinRun
}

type hashJoinRun struct {
	plan     *Statement // joins two batches
	outer    *Statement // joins two batches with match state; nil until needed
	budget   scratchBudget
	kind     sqlast.JoinKind
	build    int   // FROM position of the build side
	page     int   // rows asked for per read
	memory   int64 // largest chunk of either side
	block    int   // bytes of one spilled block
	bytes    int64 // charged size of the arena
	mark     int64 // node memory
	pairRows int64 // rows one run may join before its probe rows are halved
	ownsPlan bool
	open     bool
	ran      bool // the statement ran at least once
	large    bool

	// The walk: every pair, its build chunks, and for each of those its probe
	// chunks. A run joins some rows of the probe chunk.
	loaded    bool // a build chunk is in its batch
	streaming bool // probe chunks come from the source, not from a chain
	buildLast bool // no build chunk follows in this pair
	probeLast bool // no probe chunk follows for this build chunk
	chunked   bool // the pair has several build chunks
	decide    bool // the build side still owes its unmatched rows
	from, to  int  // rows of the probe chunk not joined yet
	window    int  // largest number of them in the next run
	word      int  // position of the probe chunk's match bits in masks
	pair      hashJoinPair
	at        [2]hashJoinReader

	reading   int // FROM position whose rows append receives
	routing   bool
	overflow  bool // probe rows past the chunk go to one chain
	dropBatch bool // indexed documents exceeded the pool retention bound
	depth     int
	splits    int
	file      *spill.File
	log       *spill.Log
	chain     *spill.Array
	seeds     [hashJoinMaxDepth + 1]maphash.Seed
	rec       [hashJoinChainRecord]byte // reusable chain record buffer (avoids escape in write)
}

// hashJoinPair is one partition of both sides, by newest block.
type hashJoinPair struct {
	heads [2]uint64
	depth int
}

// hashJoinRoute is one partition while a side is routed: its open block, and
// the newest written block of each side.
type hashJoinRoute struct {
	buf   []byte
	heads [2]uint64
}

// hashJoinReader walks the documents of a chain.
type hashJoinReader struct {
	data []byte // rest of the current block
	next uint64 // block after it
}

func (r *hashJoinReader) ended() bool { return len(r.data) == 0 && r.next == hashJoinNoBlock }

const (
	hashJoinFanout      = 32
	hashJoinMaxDepth    = 4
	hashJoinBlockBytes  = 32 << 10
	hashJoinRowBytes    = 64 // charged per row besides its document
	hashJoinCellBytes   = 96 // charged per cell of a joined row
	hashJoinChainRecord = 24 // spill.Ref (4+4+8) and the block before it
	hashJoinNoBlock     = math.MaxUint64
	hashJoinWorkBytes   = 64 << 20 // memory before partitions spill, without a limit
	hashJoinRetainBytes = 1 << 20  // largest arena that a pooled join keeps
)

// hashJoinDisabled lets tests compare with the page join.
var hashJoinDisabled bool

var hashJoinPool = memlife.NewPool(nil, (*hashJoin).resetForPool)

func (h *hashJoin) resetForPool() bool {
	if h.file != nil || h.dropBatch || cap(h.arena) > hashJoinRetainBytes {
		return false
	}
	h.batches[0].Reset()
	h.batches[1].Reset()
	h.arena = memlife.ReuseBytes(h.arena, hashJoinRetainBytes)
	h.key = memlife.ReuseBytes(h.key, hashJoinRetainBytes)
	h.ends = memlife.ReuseCap(h.ends, hashJoinRetainBytes/8)
	h.pending = memlife.ReuseCap(h.pending, hashJoinFanout*hashJoinMaxDepth)
	clear(h.routes)
	h.routes = memlife.ReuseCap(h.routes, hashJoinFanout)
	h.routeSlab = memlife.ReuseBytes(h.routeSlab, hashJoinRetainBytes)
	for side := range h.keys {
		totalPathBytes := 0
		for _, p := range h.keyPaths[side] {
			totalPathBytes += len(p)
		}
		if cap(h.keys[side]) > 64 || cap(h.keyPaths[side]) > 64 || totalPathBytes > 1024 {
			h.keys[side] = nil
			h.keyPaths[side] = nil
		}
		h.kinds[side] = memlife.ReuseCap(h.kinds[side], 64)
	}
	for side := range h.matches.bits {
		h.matches.bits[side] = memlife.ReuseCap(h.matches.bits[side], hashJoinRetainBytes/8)
	}
	h.matches.base, h.matches.emit = [2]int{}, [2]bool{}
	h.masks = pageMasks{words: memlife.ReuseCap(h.masks.words, 2*pageMaskWords)}
	h.names, h.pages = [2]NamedSnapshot{}, [2]MultiOuterPage{}
	h.hashJoinRun = hashJoinRun{}
	return true
}

// hashJoinClosed observes a finished join in tests.
var hashJoinClosed func(spilled bool, splits int)

var errHashJoinCorrupt = errors.New("query: invalid hash join partition")

// joinRowMatches keeps one bit per row of each side for a join whose rows
// meet over several runs.
type joinRowMatches struct {
	bits [2][]uint64
	base [2]int  // row that the first row of this run stands for
	emit [2]bool // this run decides the unmatched rows of the side
}

func (m *joinRowMatches) accept(l, r int) bool {
	if l < 0 {
		return m.emit[1] && !m.has(1, r)
	}
	if r < 0 {
		return m.emit[0] && !m.has(0, l)
	}
	m.set(0, l)
	m.set(1, r)
	return true
}

func (m *joinRowMatches) has(side, row int) bool {
	row += m.base[side]
	return m.bits[side][row>>6]&(1<<uint(row&63)) != 0
}

func (m *joinRowMatches) set(side, row int) {
	row += m.base[side]
	m.bits[side][row>>6] |= 1 << uint(row&63)
}

func (m *joinRowMatches) reset(side, rows int) {
	m.bits[side] = resize(m.bits[side], (rows+63)/64)
	clear(m.bits[side])
	m.base[side] = 0
}

// canHashJoin reports whether the statement joins two tables whose ON clause
// equates stored paths of both.
func (s *Statement) canHashJoin() bool {
	from := s.tree.From
	if len(from) != 2 || from[1].On == nil || len(from[1].On.Keys) == 0 {
		return false
	}
	switch from[1].Join {
	case sqlast.JoinInner, sqlast.JoinLeft, sqlast.JoinRight, sqlast.JoinFull:
	default:
		return false
	}
	for i := range from[1].On.Keys {
		l, r := from[1].On.Keys[i].Left, from[1].On.Keys[i].Right
		if l == nil || r == nil || l.MergedUsing != 0 || r.MergedUsing != 0 ||
			len(l.Segments) == 0 || len(r.Segments) == 0 ||
			l.Source+r.Source != 1 || l.Source*r.Source != 0 {
			return false
		}
	}
	return true
}

func (h *hashJoin) preserves(side int) bool {
	left, right := pageJoinPreserves(h.kind)
	return side == 0 && left || side == 1 && right
}

func (h *hashJoin) start(d *PageDriver) error {
	h.open = true
	s, opts := d.statement, d.exec.Options
	file, err := normalizeFileOptions(opts)
	if err != nil {
		return err
	}
	h.budget = scratchBudget{dir: file.spillDir, limit: file.spillBytes}
	work, err := normalizeIntermediateBytes(opts)
	if err != nil {
		return err
	}
	if work < 0 || opts.IntermediateBytes == 0 {
		work = hashJoinWorkBytes
	}
	h.memory = max(work/2, 1)
	h.block = int(min(max(h.memory/(2*hashJoinFanout), 512), hashJoinBlockBytes))
	h.page, h.window = d.limits.Input, math.MaxInt
	from := s.tree.From
	h.kind, h.build = from[1].Join, 1
	if h.kind == sqlast.JoinRight {
		h.build = 0
	}
	h.names[0].Name, h.names[1].Name = from[0].Name, from[1].Name
	h.plan = s
	if from[0].Name == from[1].Name {
		// The catalog of one run is keyed by table name.
		h.names[1].Name = pageJoinName(1)
		if h.plan, err = s.takePagePlan(h.names[:]); err != nil {
			return err
		}
		h.ownsPlan = true
	}
	if j := h.plan.relationJoin(); j != nil {
		h.pairRows = max(work/int64(16+hashJoinCellBytes*j.stages[0].outputColumns), 1)
	}
	return nil
}

// next runs the statement on the next rows of both sides.
func (h *hashJoin) next(d *PageDriver, src PageSource) (Cursor, bool, error) {
	if !h.open {
		if err := h.start(d); err != nil {
			return Cursor{}, false, err
		}
		if err := h.begin(d, src); err != nil {
			return Cursor{}, false, err
		}
	}
	for {
		if err := d.exec.Options.Cancel.err(); err != nil {
			return Cursor{}, false, err
		}
		var err error
		switch {
		case h.from != h.to || h.decide:
			return h.run(d)
		case h.loaded && !h.probeLast:
			err = h.nextProbe(d, src)
		case h.loaded && !h.buildLast:
			err = h.nextBuild(d)
		case len(h.pending) != 0:
			h.pair = h.pending[len(h.pending)-1]
			h.pending = h.pending[:len(h.pending)-1]
			for side := range h.at {
				h.at[side] = hashJoinReader{next: h.pair.heads[side]}
			}
			h.chunked = false
			err = h.nextBuild(d)
		case !h.ran:
			// An empty join still binds its parameters once.
			h.resetArena()
			h.streaming, h.buildLast = false, true
			if err = h.loadBuild(d); err == nil {
				h.probeLast = true
				h.matches.reset(1-h.build, 0)
				return h.run(d)
			}
		default:
			return Cursor{}, false, nil
		}
		if err != nil {
			return Cursor{}, false, err
		}
	}
}

func (h *hashJoin) drainSide(d *PageDriver, src PageSource, side int) error {
	for more := true; more; {
		var err error
		if more, err = h.read(d, src, side); err != nil {
			return err
		}
	}
	return nil
}

// begin reads the build side. It stays in memory, or both sides go to
// partitions.
func (h *hashJoin) begin(d *PageDriver, src PageSource) error {
	h.resetArena()
	if err := h.drainSide(d, src, h.build); err != nil {
		return err
	}
	if !h.routing {
		if len(h.ends) == 0 && !h.preserves(1-h.build) {
			return nil // no row can follow
		}
		h.streaming, h.buildLast = true, true
		return h.loadBuild(d)
	}
	if err := h.flush(); err != nil {
		return err
	}
	if err := h.drainSide(d, src, 1-h.build); err != nil {
		return err
	}
	if err := h.flush(); err != nil {
		return err
	}
	h.queue()
	return h.checkKeyDomains()
}

// read asks the source for one page of a side, which arrives at append.
func (h *hashJoin) read(d *PageDriver, src PageSource, side int) (bool, error) {
	h.reading = side
	d.sink = PageSink{hash: h}
	more, err := src.ReadPage(side, h.page, &d.sink)
	h.large = h.large || d.sink.bytes > d.limits.Retain
	d.sink = PageSink{}
	return more, err
}

// append receives one document of the side that is being read. rows counts
// it within its page.
func (h *hashJoin) append(doc []byte, rows int) error {
	if h.routing {
		return h.route(h.reading, doc)
	}
	if h.overflow {
		return h.put(0, doc)
	}
	size := int64(len(doc)) + hashJoinRowBytes
	if h.bytes+size > h.memory && len(h.ends) != 0 {
		if h.reading == h.build {
			if err := h.createFile(); err != nil {
				return err
			}
			if err := h.compileKeys(); err != nil {
				return err
			}
			h.routing = true
			if err := h.routeArena(); err != nil {
				return err
			}
			return h.route(h.reading, doc)
		}
		if rows > h.page {
			// This source cannot pause, so its other rows wait in the file.
			if err := h.createFile(); err != nil {
				return err
			}
			h.overflow = true
			return h.put(0, doc)
		}
	}
	h.push(doc)
	return nil
}

func (h *hashJoin) push(doc []byte) {
	h.arena = append(h.arena, doc...)
	h.ends = append(h.ends, len(h.arena))
	h.bytes += int64(len(doc)) + hashJoinRowBytes
}

func (h *hashJoin) resetArena() { h.arena, h.ends, h.bytes = h.arena[:0], h.ends[:0], 0 }

func (h *hashJoin) charge(d *PageDriver) error {
	if m := d.exec.Options.Memory; m != nil && m.Active() {
		return m.RaiseOwned(&h.mark, int64(cap(h.arena))+8*int64(cap(h.ends)))
	}
	return nil
}

// load replaces the batch of a side with rows of the arena.
func (h *hashJoin) load(side, from, to int) error {
	b := &h.batches[side]
	b.Reset()
	start := 0
	if from > 0 {
		start = h.ends[from-1]
	}
	var used int64
	for _, end := range h.ends[from:to] {
		n, err := b.Append(h.arena[start:end])
		if err != nil {
			h.dropBatch = true
			return err
		}
		used += n
		h.dropBatch = h.dropBatch || used > hashJoinRetainBytes
		start = end
	}
	h.names[side].Snapshot = b.Snapshot()
	return nil
}

func (h *hashJoin) loadBuild(d *PageDriver) error {
	if err := h.charge(d); err != nil {
		return err
	}
	if err := h.load(h.build, 0, len(h.ends)); err != nil {
		return err
	}
	h.matches.reset(h.build, len(h.ends))
	h.resetArena()
	h.loaded, h.probeLast = true, false
	h.from, h.to, h.word = 0, 0, 0
	return nil
}

// fill reads a chunk of a chain into the arena.
func (h *hashJoin) fill(side int) error {
	h.resetArena()
	at := &h.at[side]
	for !at.ended() && (h.bytes < h.memory || len(h.ends) == 0) {
		doc, err := h.document(at)
		if err != nil {
			return err
		}
		h.push(doc)
	}
	return nil
}

// nextBuild loads the next build chunk of the current pair, or splits a pair
// whose build side takes more than one.
func (h *hashJoin) nextBuild(d *PageDriver) error {
	first := !h.chunked
	h.loaded = false
	if err := h.fill(h.build); err != nil {
		return err
	}
	h.buildLast = h.at[h.build].ended()
	if !h.buildLast && first && h.pair.depth < hashJoinMaxDepth {
		return h.split()
	}
	if first && !h.buildLast {
		h.chunked = true
		if err := h.masks.close(); err != nil {
			return err
		}
	}
	h.at[1-h.build] = hashJoinReader{next: h.pair.heads[1-h.build]}
	return h.loadBuild(d)
}

// nextProbe loads the next probe chunk for the current build chunk.
func (h *hashJoin) nextProbe(d *PageDriver, src PageSource) error {
	probe := 1 - h.build
	if h.streaming {
		h.resetArena()
		more := true
		for more && h.bytes < h.memory {
			var err error
			if more, err = h.read(d, src, probe); err != nil {
				return err
			}
		}
		h.probeLast = !more
		if !more {
			h.streaming = false
		}
		if h.overflow {
			if err := h.flush(); err != nil {
				return err
			}
			h.overflow, h.probeLast = false, false
			h.at[probe] = hashJoinReader{next: h.routes[0].heads[probe]}
		}
	} else {
		if err := h.fill(probe); err != nil {
			return err
		}
		h.probeLast = h.at[probe].ended()
	}
	if err := h.charge(d); err != nil {
		return err
	}
	h.from, h.to = 0, len(h.ends)
	h.decide = h.probeLast && h.preserves(h.build)
	if !h.tracks() {
		return nil
	}
	h.matches.reset(probe, h.to)
	if h.chunked {
		for i := range h.matches.bits[probe] {
			word, err := h.masks.mask(&h.budget, h.word+i, 0)
			if err != nil {
				return err
			}
			h.matches.bits[probe][i] = word
		}
	}
	return nil
}

// tracks reports that rows meet over several runs, so that only the match
// bits can decide which stay unmatched.
func (h *hashJoin) tracks() bool {
	return h.preserves(h.build) || h.chunked && h.preserves(1-h.build)
}

// run joins the build chunk with the next rows of the probe chunk. When too
// many rows match for one run it takes fewer probe rows.
func (h *hashJoin) run(d *PageDriver) (Cursor, bool, error) {
	probe := 1 - h.build
	plan := h.plan
	if h.tracks() {
		if h.outer == nil {
			h.outer = plan
			if plan.relationJoin() == nil || h.kind != sqlast.JoinFull {
				var err error
				if h.outer, err = d.statement.preparePagePlan(h.names[:], true); err != nil {
					h.outer = nil
					return Cursor{}, false, err
				}
			}
		}
		plan = h.outer
	}
	options := d.exec.Options
	defer func() { d.exec.Options = options }()
	for {
		rows := min(h.window, h.to-h.from)
		if err := h.load(probe, h.from, h.from+rows); err != nil {
			return Cursor{}, false, err
		}
		if plan.relationJoin() != nil {
			// The chunks bound both operands here, and the row count of the
			// join bounds its output.
			d.exec.Options.IntermediateBytes = -1
			limit := 16*h.pairRows + 64*int64(h.batches[h.build].Snapshot().Len()+rows+1)
			if options.JoinPairBytes > 0 {
				limit = min(limit, options.JoinPairBytes)
			}
			d.exec.Options.JoinPairBytes = limit
		}
		if rows <= 1 {
			d.exec.Options.JoinPairBytes = -1
		}
		last := h.from+rows == h.to
		var c Cursor
		var err error
		from := FromNamedSnapshots(h.names[:], plan.Table())
		if h.tracks() {
			h.matches.base[probe] = h.from
			h.matches.emit[h.build] = h.decide && last
			h.matches.emit[probe] = h.buildLast && h.preserves(probe)
			h.pages[1] = MultiOuterPage{rows: &h.matches}
			c, err = plan.RunMultiOuterInto(d.exec, from, d.args, h.pages[:])
		} else {
			c, err = plan.RunInto(d.exec, from, d.args)
		}
		if err != nil {
			if rows > 1 && errors.Is(err, ErrJoinPairBudget) {
				h.window = rows / 2
				continue
			}
			return Cursor{}, false, err
		}
		h.ran = true
		h.from += rows
		if h.window <= math.MaxInt/2 {
			h.window *= 2
		}
		if last {
			h.decide = false
			if h.chunked && h.preserves(probe) {
				for i, word := range h.matches.bits[probe] {
					if _, err := h.masks.mask(&h.budget, h.word+i, word); err != nil {
						return Cursor{}, false, err
					}
				}
				h.word += len(h.matches.bits[probe])
			}
		}
		return c, true, d.budget.Admit(&d.exec.Result)
	}
}

func (h *hashJoin) close(s *Statement) error {
	spilled := h.file != nil
	if hashJoinClosed != nil {
		hashJoinClosed(spilled, h.splits)
	}
	err := h.masks.close()
	if spilled {
		h.spillLog.Reset(nil)
		h.spillArr.Reset(nil, hashJoinChainRecord)
		if cerr := h.file.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		} else {
			h.file, h.log, h.chain = nil, nil, nil
		}
	}
	if h.outer != nil && h.outer != h.plan {
		h.outer.Release()
	}
	if h.ownsPlan {
		s.keepPagePlan(h.plan)
	}
	if err == nil {
		hashJoinPool.Put(h)
	}
	return err
}
