package query

import (
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/spill"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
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
	batches [2]store.ScanBatch // by FROM position, like every [2] below
	names   [2]NamedSnapshot
	pages   [2]MultiOuterPage
	matches joinRowMatches
	masks   pageMasks
	arena   []byte // documents of the chunk that is being read
	ends    []int  // end of each document in the arena
	key     []byte
	pending []hashJoinPair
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

	reading  int // FROM position whose rows append receives
	routing  bool
	overflow bool // probe rows past the chunk go to one chain
	depth    int
	splits   int
	file     *spill.File
	log      *spill.Log
	chain    *spill.Array
	routes   []hashJoinRoute
	keys     [2][]vibejson.CompiledPointer
	kinds    [2][]uint8 // value domains seen per key
	seeds    [hashJoinMaxDepth + 1]maphash.Seed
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

var hashJoinPool = sync.Pool{New: func() any { return new(hashJoin) }}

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
		if err := cancellationError(d.exec.Options.Cancel); err != nil {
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

// begin reads the build side. It stays in memory, or both sides go to
// partitions.
func (h *hashJoin) begin(d *PageDriver, src PageSource) error {
	h.resetArena()
	for more := true; more; {
		var err error
		if more, err = h.read(d, src, h.build); err != nil {
			return err
		}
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
	for more := true; more; {
		var err error
		if more, err = h.read(d, src, 1-h.build); err != nil {
			return err
		}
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
	for _, end := range h.ends[from:to] {
		if _, err := b.Append(h.arena[start:end]); err != nil {
			return err
		}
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

func (h *hashJoin) createFile() error {
	if h.file != nil {
		return nil
	}
	f, err := spill.Create(h.budget.dir)
	if err != nil {
		return err
	}
	h.file, h.log, h.chain = f, spill.NewLog(f), spill.NewArray(f, hashJoinChainRecord)
	h.routes = make([]hashJoinRoute, hashJoinFanout)
	for i := range h.routes {
		h.routes[i].heads = [2]uint64{hashJoinNoBlock, hashJoinNoBlock}
	}
	return nil
}

func (h *hashJoin) compileKeys() error {
	for i := range h.seeds {
		h.seeds[i] = maphash.MakeSeed()
	}
	for _, key := range h.plan.tree.From[1].On.Keys {
		for _, path := range [2]*sqlast.PathExpr{key.Left, key.Right} {
			pointer, err := vibejson.CompilePointer(jsonPointer(path.Segments))
			if err != nil {
				return err
			}
			h.keys[path.Source] = append(h.keys[path.Source], pointer)
			h.kinds[path.Source] = append(h.kinds[path.Source], 0)
		}
	}
	return nil
}

func jsonPointer(segments []sqlast.Segment) string {
	var b strings.Builder
	for _, seg := range segments {
		if seg.IsIndex {
			b.WriteByte('/')
			b.WriteString(strconv.Itoa(seg.Index))
			continue
		}
		b.WriteString(colPointer(seg.Key))
	}
	return b.String()
}

// hash hashes the canonical form of a row's key. Values that compare equal
// hash equal: numbers, and strings that spell one, by their float64 value,
// other strings by their decoded text, and every object or array alike. ok is
// false for a key with a NULL or missing part, which matches nothing.
func (h *hashJoin) hash(side int, doc []byte) (uint64, bool, error) {
	key, known := h.key[:0], true
	for i, pointer := range h.keys[side] {
		raw, found, err := pointer.GetRawTrusted(doc)
		if err != nil {
			return 0, false, err
		}
		v := raw.Bytes()
		if !found || len(v) == 0 || v[0] == 'n' {
			known = false
			continue
		}
		kind := kindContainer
		switch c := v[0]; {
		case c == '"':
			kind = kindString
			// Decode after a reserved tag and length. A number replaces both.
			mark := len(key)
			key = append(key, 's', 0, 0, 0, 0)
			if text, clean := raw.StringBytes(); clean {
				key = append(key, text...)
			} else if key, found, err = raw.AppendText(key); err != nil {
				return 0, false, err
			} else if !found {
				return 0, false, errHashJoinCorrupt
			}
			text := key[mark+5:]
			if looksLikeFloatStart(text) {
				if f, err := strconv.ParseFloat(string(text), 64); err == nil {
					key = appendHashNumber(key[:mark], f)
				} else {
					binary.LittleEndian.PutUint32(key[mark+1:], uint32(len(text)))
				}
			} else {
				binary.LittleEndian.PutUint32(key[mark+1:], uint32(len(text)))
			}
		case c == '-' || c >= '0' && c <= '9':
			kind = kindNumber
			f, ok := parseFastIntFloat64(v)
			if !ok {
				var perr error
				f, perr = strconv.ParseFloat(string(v), 64)
				if perr != nil && !errors.Is(perr, strconv.ErrRange) {
					return 0, false, perr
				}
			}
			key = appendHashNumber(key, f)
		case c == 't' || c == 'f':
			kind = kindBool
			key = append(key, 'b', c)
		default:
			key = append(key, 'o')
		}
		h.kinds[side][i] |= 1 << kind
	}
	h.key = key
	if !known {
		return 0, false, nil
	}
	return maphash.Bytes(h.seeds[h.depth], key), true, nil
}

// looksLikeFloatStart quickly rejects strings that cannot possibly parse with
// strconv.ParseFloat, avoiding unnecessary string conversion and parsing.
func looksLikeFloatStart(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	c := b[0]
	return (c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' ||
		c == 'i' || c == 'I' || c == 'n' || c == 'N' || c == '_'
}

// parseFastIntFloat64 parses plain decimal integers up to 15 digits (exact in
// IEEE-754 float64) without calling strconv.ParseFloat.
func parseFastIntFloat64(b []byte) (float64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
	}
	digits := len(b) - i
	if digits == 0 || digits > 15 {
		return 0, false
	}
	var n uint64
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		n = n*10 + uint64(d)
	}
	f := float64(n)
	if neg {
		f = -f
	}
	return f, true
}

func appendHashNumber(dst []byte, f float64) []byte {
	if f == 0 {
		f = 0 // -0 compares equal to 0
	}
	if math.IsNaN(f) {
		f = math.NaN()
	}
	return binary.LittleEndian.AppendUint64(append(dst, 'n'), math.Float64bits(f))
}

// checkKeyDomains raises the comparison error that one run over both sides
// would raise, although the rows it concerns are in different partitions.
func (h *hashJoin) checkKeyDomains() error {
	j := h.plan.relationJoin()
	if j == nil {
		return nil
	}
	stage := &j.stages[0]
	for i := range stage.keyPositions {
		for kind := kindBool; kind <= kindContainer; kind++ {
			if h.kinds[1][i]&(1<<kind) == 0 {
				continue
			}
			if err := validateRelationJoinKeyDomains(
				stage.keyPositions[i], stage.keyReversed[i], h.kinds[0][i], scalar{kind: kind}, true,
			); err != nil {
				return h.plan.translateSQLPathComparisonError(err)
			}
		}
	}
	return nil
}

// route appends a row to its partition. A row without a complete key matches
// nothing: it is dropped, or lands in the first partition if the join
// preserves its side.
func (h *hashJoin) route(side int, doc []byte) error {
	hash, ok, err := h.hash(side, doc)
	if err != nil {
		return err
	}
	if !ok {
		if !h.preserves(side) {
			return nil
		}
		hash = 0
	}
	return h.put(int(hash&(hashJoinFanout-1)), doc)
}

// hashBatch hashes every document in docs into hashes/oks using caller-owned
// scratch buffers. Zero allocations warm.
func (h *hashJoin) hashBatch(side int, docs [][]byte, hashes []uint64, oks []bool) error {
	for i, doc := range docs {
		hash, ok, err := h.hash(side, doc)
		if err != nil {
			return err
		}
		hashes[i], oks[i] = hash, ok
	}
	return nil
}

func (h *hashJoin) routeArena() error {
	const batchSize = 64
	var docs [batchSize][]byte
	var hashes [batchSize]uint64
	var oks [batchSize]bool
	start, n := 0, 0
	flush := func() error {
		if n == 0 {
			return nil
		}
		if err := h.hashBatch(h.build, docs[:n], hashes[:n], oks[:n]); err != nil {
			return err
		}
		for i := range n {
			hash := hashes[i]
			if !oks[i] {
				if !h.preserves(h.build) {
					continue
				}
				hash = 0
			}
			if err := h.put(int(hash&(hashJoinFanout-1)), docs[i]); err != nil {
				return err
			}
		}
		n = 0
		return nil
	}
	for _, end := range h.ends {
		docs[n] = h.arena[start:end]
		start = end
		n++
		if n == batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	h.resetArena()
	return nil
}

func (h *hashJoin) put(partition int, doc []byte) error {
	r := &h.routes[partition]
	if len(r.buf) != 0 && len(r.buf)+4+len(doc) > h.block {
		if err := h.write(r); err != nil {
			return err
		}
	}
	r.buf = binary.LittleEndian.AppendUint32(r.buf, uint32(len(doc)))
	r.buf = append(r.buf, doc...)
	return nil
}

func (h *hashJoin) write(r *hashJoinRoute) error {
	if err := h.budget.charge(len(r.buf) + hashJoinChainRecord); err != nil {
		return err
	}
	ref, err := h.log.Append(r.buf)
	if err != nil {
		return err
	}
	var rec [hashJoinChainRecord]byte
	binary.LittleEndian.PutUint32(rec[0:], ref.Region)
	binary.LittleEndian.PutUint32(rec[4:], ref.Len)
	binary.LittleEndian.PutUint64(rec[8:], ref.Off)
	binary.LittleEndian.PutUint64(rec[16:], r.heads[h.reading])
	if r.heads[h.reading], err = h.chain.Append(rec[:]); err != nil {
		return err
	}
	if cap(r.buf) > 2*h.block {
		r.buf = nil // one large document must not stay allocated
	}
	r.buf = r.buf[:0]
	return nil
}

// flush writes the open blocks of the side that is being read.
func (h *hashJoin) flush() error {
	for i := range h.routes {
		if len(h.routes[i].buf) != 0 {
			if err := h.write(&h.routes[i]); err != nil {
				return err
			}
		}
	}
	return h.file.Err()
}

// queue moves the routed partitions that can produce a row to pending.
func (h *hashJoin) queue() {
	filled := 0
	for i := range h.routes {
		if h.routes[i].heads[h.build] != hashJoinNoBlock {
			filled++
		}
	}
	depth := h.depth
	if filled <= 1 && depth > 0 {
		// The split separated nothing, so the build rows share one key.
		depth = hashJoinMaxDepth
	}
	for i := len(h.routes) - 1; i >= 0; i-- {
		r := &h.routes[i]
		pair := hashJoinPair{heads: r.heads, depth: depth}
		r.heads = [2]uint64{hashJoinNoBlock, hashJoinNoBlock}
		empty := [2]bool{pair.heads[0] == hashJoinNoBlock, pair.heads[1] == hashJoinNoBlock}
		if empty[0] && !h.preserves(1) || empty[1] && !h.preserves(0) || empty[0] && empty[1] {
			continue
		}
		h.pending = append(h.pending, pair)
	}
}

// split routes the current pair again under the next seed. The arena holds
// the first rows of its build side. The old blocks stay in the file.
func (h *hashJoin) split() error {
	h.splits++
	h.depth = h.pair.depth + 1
	h.reading = h.build
	if err := h.routeArena(); err != nil {
		return err
	}
	for range h.at {
		at := &h.at[h.reading]
		for !at.ended() {
			doc, err := h.document(at)
			if err != nil {
				return err
			}
			if err := h.route(h.reading, doc); err != nil {
				return err
			}
		}
		if err := h.flush(); err != nil {
			return err
		}
		h.reading = 1 - h.reading
	}
	h.queue()
	return nil
}

// document returns the next document of a chain that has not ended, borrowed
// from the scratch file.
func (h *hashJoin) document(r *hashJoinReader) ([]byte, error) {
	if len(r.data) == 0 {
		rec := h.chain.Get(r.next)
		r.data = h.log.Get(spill.Ref{
			Region: binary.LittleEndian.Uint32(rec[0:]),
			Len:    binary.LittleEndian.Uint32(rec[4:]),
			Off:    binary.LittleEndian.Uint64(rec[8:]),
		})
		r.next = binary.LittleEndian.Uint64(rec[16:])
		if err := h.file.Err(); err != nil {
			return nil, err
		}
	}
	if len(r.data) < 4 {
		return nil, errHashJoinCorrupt
	}
	n := int(binary.LittleEndian.Uint32(r.data))
	if n > len(r.data)-4 {
		return nil, errHashJoinCorrupt
	}
	doc := r.data[4 : 4+n]
	r.data = r.data[4+n:]
	return doc, nil
}

func (h *hashJoin) close(s *Statement) error {
	if hashJoinClosed != nil {
		hashJoinClosed(h.file != nil, h.splits)
	}
	err := h.masks.close()
	if h.file != nil {
		err = errors.Join(err, h.file.Close())
	}
	if h.outer != nil && h.outer != h.plan {
		h.outer.Release()
	}
	if h.ownsPlan {
		s.keepPagePlan(h.plan)
	}
	h.batches[0].Reset()
	h.batches[1].Reset()
	if h.file != nil || cap(h.arena) > hashJoinRetainBytes {
		return err
	}
	h.arena, h.ends, h.key, h.pending = h.arena[:0], h.ends[:0], h.key[:0], h.pending[:0]
	h.names, h.pages = [2]NamedSnapshot{}, [2]MultiOuterPage{}
	h.hashJoinRun = hashJoinRun{}
	hashJoinPool.Put(h)
	return err
}
