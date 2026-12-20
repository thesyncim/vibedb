package gateway

import (
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/spill"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// A two-table equi-join streams as a Grace hash join. The side whose rows
// are not preserved is the build side. While it fits the join memory it is
// held as one batch and the other side streams past it in pages large
// enough to amortize each hash build. Otherwise both sides are routed by the
// hash of their join key into partitions of one scratch file, and each
// partition pair is joined on its own; a partition whose build side still
// does not fit is split again with a fresh seed. Every match of a row lies
// in its partition, so inner, left and right joins are exact per pair, and
// a preserved row with a NULL key meets no match wherever it lands.
//
// Memory is the build batch, one probe batch, and one write buffer per
// partition while routing. The scratch file is unlinked at creation and
// closed with the stream, so nothing outlives the statement.

const (
	hashJoinFanout      = 32
	hashJoinMaxDepth    = 4
	hashJoinBlockBytes  = 32 << 10
	hashJoinScanKeys    = 256
	hashJoinChainRecord = 24 // spill.Ref (4+4+8) and the previous block index
	hashJoinNoBlock     = math.MaxUint64
)

// hashJoinMemory is the build-side budget. Tests lower it to force spills.
var hashJoinMemory int64 = 32 << 20

// streamHashJoinDisabled lets tests compare with the page-pair join.
var streamHashJoinDisabled bool

// hashJoinClosed observes a finished join in tests.
var hashJoinClosed func(spilled bool, splits int)

// streamHashJoinKeys returns the JSON pointers of the equi-join keys of a
// two-table join, per side, or false when the join cannot be hashed.
func streamHashJoinKeys(tree *sqlast.SelectStmt) (left, right []string, ok bool) {
	if len(tree.From) != 2 || streamHashJoinDisabled {
		return nil, nil, false
	}
	switch tree.From[1].Join {
	case sqlast.JoinInner, sqlast.JoinLeft, sqlast.JoinRight:
	default:
		return nil, nil, false
	}
	on := tree.From[1].On
	if on == nil || len(on.Keys) == 0 {
		return nil, nil, false
	}
	for _, key := range on.Keys {
		l, r := key.Left, key.Right
		if l == nil || r == nil || l.MergedUsing != 0 || r.MergedUsing != 0 {
			return nil, nil, false
		}
		if l.Source == 1 && r.Source == 0 {
			l, r = r, l
		}
		if l.Source != 0 || r.Source != 1 || len(l.Segments) == 0 || len(r.Segments) == 0 {
			return nil, nil, false
		}
		left = append(left, jsonPointer(l.Segments))
		right = append(right, jsonPointer(r.Segments))
	}
	return left, right, true
}

func jsonPointer(segments []sqlast.Segment) string {
	var b strings.Builder
	for _, seg := range segments {
		b.WriteByte('/')
		if seg.IsIndex {
			b.WriteString(strconv.Itoa(seg.Index))
			continue
		}
		b.WriteString(strings.NewReplacer("~", "~0", "/", "~1").Replace(seg.Key))
	}
	return b.String()
}

// hashJoinSide is one input: its scan, key pointers and routed partitions.
type hashJoinSide struct {
	scan     *distributedRowStream
	keys     []vibejson.CompiledPointer
	preserve bool
	heads    []uint64 // newest block of each partition, or hashJoinNoBlock
	bufs     [][]byte // open write block of each partition
}

type hashJoinPartition struct {
	build, probe uint64 // newest block heads
	depth        int
}

type streamHashJoin struct {
	// ScanBatch owns a segment mutex. Reset each batch in place and only
	// replace the per-statement state when returning the join to its pool.
	batches [2]store.ScanBatch
	streamHashJoinState
}

type streamHashJoinState struct {
	plan        *query.Statement
	names       [2]query.NamedSnapshot
	build       hashJoinSide
	probe       hashJoinSide
	buildIndex  int // From index of the build side
	other       distributedRowStream
	arena       []byte
	offsets     []int
	arenaBytes  int64
	file        *spill.File
	log         *spill.Log
	chain       *spill.Array
	seeds       [hashJoinMaxDepth + 1]maphash.Seed
	key         []byte
	pending     []hashJoinPartition
	current     hashJoinPartition
	probeBlock  uint64 // next probe block of the current partition
	probeOffset int
	buildLoaded bool
	spilled     bool
	probing     bool
	done        bool
	memoryMark  int64
	ownsPlan    bool
	splits      int
}

func (s *distributedRowStream) openHashJoin(leftKeys, rightKeys []string) error {
	from := s.stmt.tree.From
	h := hashJoinPool.Get().(*streamHashJoin)
	h.plan = s.stmt.compiled
	s.hashJoin = h // Close releases whatever this opens
	h.names[0].Name, h.names[1].Name = from[0].Name, from[1].Name
	if from[0].Name == from[1].Name {
		// Catalog lookup is by physical name, so a self-join binds its
		// second scan under a private name and keeps the SQL aliases.
		h.names[1].Name = "\x00inner"
		tree := *s.stmt.tree
		tree.From = append([]sqlast.TableRef(nil), from...)
		tree.From[1].Name = h.names[1].Name
		hints, err := postgresQueryParameterTypes(s.stmt.cacheParameterTypes, tree.Params)
		if err != nil {
			return err
		}
		plan, err := query.PrepareParsedStatementWithParameterTypes(h.plan.SQL(), &tree, hints)
		if err != nil {
			return err
		}
		h.plan, h.ownsPlan = plan, true
	}
	for i := range h.seeds {
		h.seeds[i] = maphash.MakeSeed()
	}
	h.other.ctx, h.other.dtx, h.other.stmt, h.other.snap = s.ctx, s.dtx, s.stmt, s.snap
	h.other.scratch = s.scratch
	if err := h.other.resetScan(from[1].Name); err != nil {
		return err
	}
	sides := [2]*distributedRowStream{s, &h.other}
	keys := [2][]string{leftKeys, rightKeys}
	h.buildIndex = 1
	if from[1].Join == sqlast.JoinRight {
		h.buildIndex = 0
	}
	h.build.scan, h.probe.scan = sides[h.buildIndex], sides[1-h.buildIndex]
	h.probe.preserve = from[1].Join != sqlast.JoinInner
	for i, side := range [2]*hashJoinSide{&h.build, &h.probe} {
		index := h.buildIndex
		if i == 1 {
			index = 1 - h.buildIndex
		}
		for _, pointer := range keys[index] {
			compiled, err := vibejson.CompilePointer(pointer)
			if err != nil {
				return err
			}
			side.keys = append(side.keys, compiled)
		}
	}
	return nil
}

var hashJoinPool = sync.Pool{New: func() any { return new(streamHashJoin) }}

// hashJoinRetainBytes bounds the arena a pooled join keeps, so a warmed
// join of small inputs allocates nothing while a large one returns its
// memory.
const hashJoinRetainBytes = 1 << 20

func (h *streamHashJoin) close() error {
	if hashJoinClosed != nil {
		hashJoinClosed(h.spilled, h.splits)
	}
	if h.ownsPlan {
		h.plan.Release()
	}
	var err error
	if h.file != nil {
		err = h.file.Close()
	}
	h.batches[0].Reset()
	h.batches[1].Reset()
	if cap(h.arena) > hashJoinRetainBytes || h.spilled {
		*h = streamHashJoin{}
		return err
	}
	cursor, targets, prefix := h.other.cursor, h.other.targets[:0], h.other.prefix[:0]
	cursor.Reset()
	keep := streamHashJoinState{
		arena: h.arena[:0], offsets: h.offsets[:0],
		key: h.key[:0], pending: h.pending[:0],
	}
	keep.build.keys, keep.probe.keys = h.build.keys[:0], h.probe.keys[:0]
	h.streamHashJoinState = keep
	h.other.cursor, h.other.targets, h.other.prefix = cursor, targets, prefix
	hashJoinPool.Put(h)
	return err
}

// keyHash hashes the canonical form of the join key. Values the engine can
// compare equal hash equal: numbers (and numeric strings) by their float64
// value, strings by their decoded content, and every object or array alike.
// ok is false for a NULL or missing key, which matches nothing.
func (h *streamHashJoin) keyHash(side *hashJoinSide, doc []byte, depth int) (uint64, bool, error) {
	key := h.key[:0]
	for _, pointer := range side.keys {
		raw, found, err := pointer.GetRawTrusted(doc)
		if err != nil {
			return 0, false, err
		}
		v := raw.Bytes()
		if !found || len(v) == 0 || v[0] == 'n' {
			h.key = key
			return 0, false, nil
		}
		switch c := v[0]; {
		case c == '"':
			// Reserve the tag and length before decoding directly into
			// the reusable key. Numeric strings replace this suffix.
			mark := len(key)
			key = append(key, 's', 0, 0, 0, 0)
			if text, clean := raw.StringBytes(); clean {
				key = append(key, text...)
			} else {
				decoded, ok, err := raw.AppendText(key)
				if err != nil {
					return 0, false, err
				}
				if !ok {
					return 0, false, errors.New("invalid hash join string")
				}
				key = decoded
			}
			text := key[mark+5:]
			if f, err := strconv.ParseFloat(string(text), 64); err == nil {
				key = appendHashNumber(key[:mark], f)
			} else {
				binary.LittleEndian.PutUint32(key[mark+1:], uint32(len(text)))
			}
		case c == '-' || c >= '0' && c <= '9':
			f, err := strconv.ParseFloat(string(v), 64)
			if err != nil && !errors.Is(err, strconv.ErrRange) {
				return 0, false, err
			}
			key = appendHashNumber(key, f)
		case c == 't' || c == 'f':
			key = append(key, 'b', c)
		default:
			key = append(key, 'o')
		}
	}
	h.key = key
	return maphash.Bytes(h.seeds[depth], key), true, nil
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

func (h *streamHashJoin) charge(s *distributedRowStream, bytes int64) error {
	if m := s.exec.Options.Memory; m != nil && m.Active() {
		return m.RaiseOwned(&h.memoryMark, bytes)
	}
	return nil
}

// readArena reads documents of side into the arena until it holds the join
// memory or the side ends. It reports whether the side has more rows.
func (h *streamHashJoin) readArena(s *distributedRowStream, side *hashJoinSide, route func([]byte) error) (bool, error) {
	scan := side.scan
	scan.docSink = func(doc []byte) error {
		if route != nil {
			return route(doc)
		}
		h.arena = append(h.arena, doc...)
		h.offsets = append(h.offsets, len(h.arena))
		h.arenaBytes += int64(len(doc)) + 64
		return nil
	}
	defer func() { scan.docSink = nil }()
	for route != nil || h.arenaBytes < hashJoinMemory {
		ok, err := scan.readPageSize(hashJoinScanKeys)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		if route == nil {
			if err := h.charge(s, int64(cap(h.arena))+8*int64(cap(h.offsets))); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

func (h *streamHashJoin) resetArena() {
	h.arena, h.offsets, h.arenaBytes = h.arena[:0], h.offsets[:0], 0
}

// loadArena moves the arena into the batch of From index.
func (h *streamHashJoin) loadArena(index int) error {
	b := &h.batches[index]
	b.Reset()
	start := 0
	for _, end := range h.offsets {
		if _, err := b.Append(h.arena[start:end]); err != nil {
			return err
		}
		start = end
	}
	h.names[index].Snapshot = b.Snapshot()
	return nil
}

func (h *streamHashJoin) startSpill() error {
	f, err := spill.Create("")
	if err != nil {
		return err
	}
	h.file, h.log, h.chain = f, spill.NewLog(f), spill.NewArray(f, hashJoinChainRecord)
	h.spilled = true
	return nil
}

func (side *hashJoinSide) resetPartitions() {
	side.heads = side.heads[:0]
	for range hashJoinFanout {
		side.heads = append(side.heads, hashJoinNoBlock)
	}
	if len(side.bufs) < hashJoinFanout {
		side.bufs = make([][]byte, hashJoinFanout)
	}
	for i := range side.bufs {
		side.bufs[i] = side.bufs[i][:0]
	}
}

// route appends doc to its partition's block at depth. A row whose key is
// NULL can never match: a build row is dropped and a preserved probe row
// lands in partition 0, where it is null-extended.
func (h *streamHashJoin) route(side *hashJoinSide, doc []byte, depth int) error {
	hash, ok, err := h.keyHash(side, doc, depth)
	if err != nil {
		return err
	}
	if !ok {
		if !side.preserve {
			return nil
		}
		hash = 0
	}
	p := hash % hashJoinFanout
	buf := side.bufs[p]
	if len(buf) > 0 && len(buf)+4+len(doc) > hashJoinBlockBytes {
		if err := h.flush(side, int(p)); err != nil {
			return err
		}
		buf = side.bufs[p]
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(doc)))
	side.bufs[p] = append(buf, doc...)
	return nil
}

func (h *streamHashJoin) flush(side *hashJoinSide, p int) error {
	if len(side.bufs[p]) == 0 {
		return nil
	}
	ref, err := h.log.Append(side.bufs[p])
	if err != nil {
		return err
	}
	var rec [hashJoinChainRecord]byte
	binary.LittleEndian.PutUint32(rec[0:], ref.Region)
	binary.LittleEndian.PutUint32(rec[4:], ref.Len)
	binary.LittleEndian.PutUint64(rec[8:], ref.Off)
	binary.LittleEndian.PutUint64(rec[16:], side.heads[p])
	index, err := h.chain.Append(rec[:])
	if err != nil {
		return err
	}
	side.heads[p] = index
	side.bufs[p] = side.bufs[p][:0]
	return nil
}

func (h *streamHashJoin) flushAll(side *hashJoinSide) error {
	for p := range hashJoinFanout {
		if err := h.flush(side, p); err != nil {
			return err
		}
	}
	return nil
}

// block returns the documents of chain block index and its predecessor.
func (h *streamHashJoin) block(index uint64) ([]byte, uint64) {
	rec := h.chain.Get(index)
	ref := spill.Ref{
		Region: binary.LittleEndian.Uint32(rec[0:]),
		Len:    binary.LittleEndian.Uint32(rec[4:]),
		Off:    binary.LittleEndian.Uint64(rec[8:]),
	}
	return h.log.Get(ref), binary.LittleEndian.Uint64(rec[16:])
}

// eachDoc visits every document of a partition chain.
func (h *streamHashJoin) eachDoc(head uint64, visit func([]byte) error) error {
	for index := head; index != hashJoinNoBlock; {
		data, prev := h.block(index)
		for len(data) >= 4 {
			n := int(binary.LittleEndian.Uint32(data))
			if err := visit(data[4 : 4+n]); err != nil {
				return err
			}
			data = data[4+n:]
		}
		index = prev
	}
	return h.file.Err()
}

// spillSides routes the buffered and remaining build rows and every probe
// row into partitions, then queues the partition pairs.
func (h *streamHashJoin) spillSides(s *distributedRowStream) error {
	if err := h.startSpill(); err != nil {
		return err
	}
	h.build.resetPartitions()
	h.probe.resetPartitions()
	start := 0
	for _, end := range h.offsets {
		if err := h.route(&h.build, h.arena[start:end], 0); err != nil {
			return err
		}
		start = end
	}
	h.resetArena()
	routeBuild := func(doc []byte) error { return h.route(&h.build, doc, 0) }
	if _, err := h.readArena(s, &h.build, routeBuild); err != nil {
		return err
	}
	routeProbe := func(doc []byte) error { return h.route(&h.probe, doc, 0) }
	if _, err := h.readArena(s, &h.probe, routeProbe); err != nil {
		return err
	}
	if err := h.flushAll(&h.build); err != nil {
		return err
	}
	if err := h.flushAll(&h.probe); err != nil {
		return err
	}
	h.queue(0)
	return nil
}

// queue appends the current fan-out's partition pairs that can produce rows.
func (h *streamHashJoin) queue(depth int) {
	for p := hashJoinFanout - 1; p >= 0; p-- {
		pair := hashJoinPartition{build: h.build.heads[p], probe: h.probe.heads[p], depth: depth}
		if pair.probe == hashJoinNoBlock || pair.build == hashJoinNoBlock && !h.probe.preserve {
			continue
		}
		h.pending = append(h.pending, pair)
	}
}

// loadPartition loads the build side of the next pair, splitting it again
// when it does not fit. It reports false when no pair remains.
func (h *streamHashJoin) loadPartition(s *distributedRowStream) (bool, error) {
	for len(h.pending) > 0 {
		pair := h.pending[len(h.pending)-1]
		h.pending = h.pending[:len(h.pending)-1]
		h.resetArena()
		err := h.eachDoc(pair.build, func(doc []byte) error {
			h.arena = append(h.arena, doc...)
			h.offsets = append(h.offsets, len(h.arena))
			h.arenaBytes += int64(len(doc)) + 64
			return nil
		})
		if err != nil {
			return false, err
		}
		if h.arenaBytes > hashJoinMemory && pair.depth < hashJoinMaxDepth {
			if err := h.split(pair); err != nil {
				return false, err
			}
			continue
		}
		if err := h.charge(s, int64(cap(h.arena))+8*int64(cap(h.offsets))); err != nil {
			return false, err
		}
		if err := h.loadArena(h.buildIndex); err != nil {
			return false, err
		}
		h.current = pair
		h.probeBlock, h.probeOffset = pair.probe, 0
		return true, nil
	}
	return false, nil
}

// split re-routes one oversized pair under the next seed. The old blocks
// stay in the file until it closes; a split rewrites only that pair's rows.
func (h *streamHashJoin) split(pair hashJoinPartition) error {
	depth := pair.depth + 1
	h.splits++
	h.build.resetPartitions()
	h.probe.resetPartitions()
	start := 0
	for _, end := range h.offsets {
		if err := h.route(&h.build, h.arena[start:end], depth); err != nil {
			return err
		}
		start = end
	}
	h.resetArena()
	if err := h.eachDoc(pair.probe, func(doc []byte) error { return h.route(&h.probe, doc, depth) }); err != nil {
		return err
	}
	if err := h.flushAll(&h.build); err != nil {
		return err
	}
	if err := h.flushAll(&h.probe); err != nil {
		return err
	}
	h.queue(depth)
	return nil
}

// nextProbeChunk loads up to the join memory of the current partition's
// probe rows into the probe batch. It reports false when the pair is done.
func (h *streamHashJoin) nextProbeChunk() (bool, error) {
	h.resetArena()
	for h.probeBlock != hashJoinNoBlock && h.arenaBytes < hashJoinMemory {
		data, prev := h.block(h.probeBlock)
		data = data[h.probeOffset:]
		consumed := h.probeOffset
		for len(data) >= 4 && h.arenaBytes < hashJoinMemory {
			n := int(binary.LittleEndian.Uint32(data))
			h.arena = append(h.arena, data[4:4+n]...)
			h.offsets = append(h.offsets, len(h.arena))
			h.arenaBytes += int64(n) + 64
			data = data[4+n:]
			consumed += 4 + n
		}
		if len(data) >= 4 {
			h.probeOffset = consumed
			break
		}
		h.probeBlock, h.probeOffset = prev, 0
	}
	if err := h.file.Err(); err != nil {
		return false, err
	}
	if len(h.offsets) == 0 {
		return false, nil
	}
	return true, h.loadArena(1 - h.buildIndex)
}

func (s *distributedRowStream) nextHashJoin() (query.Cursor, bool, error) {
	h := s.hashJoin
	for !h.done {
		if err := s.ctx.Err(); err != nil {
			return query.Cursor{}, false, err
		}
		if !h.buildLoaded {
			more, err := h.readArena(s, &h.build, nil)
			if err != nil {
				return query.Cursor{}, false, err
			}
			h.buildLoaded = true
			if more {
				if err := h.spillSides(s); err != nil {
					return query.Cursor{}, false, err
				}
				continue
			}
			if err := h.loadArena(h.buildIndex); err != nil {
				return query.Cursor{}, false, err
			}
			h.resetArena()
			h.probing = true
		}
		var ok bool
		var err error
		if !h.spilled {
			// The build side is one batch: stream the probe side past it.
			var more bool
			more, err = h.readArena(s, &h.probe, nil)
			if err != nil {
				return query.Cursor{}, false, err
			}
			ok = len(h.offsets) > 0
			if ok {
				err = h.loadArena(1 - h.buildIndex)
				h.resetArena()
			}
			if !more {
				h.done = true
			}
			if !ok && s.evaluated {
				continue
			}
			if !ok {
				// An empty join still binds its parameters once.
				h.batches[1-h.buildIndex].Reset()
				h.names[1-h.buildIndex].Snapshot = h.batches[1-h.buildIndex].Snapshot()
			}
		} else {
			if !h.probing {
				loaded, err := h.loadPartition(s)
				if err != nil {
					return query.Cursor{}, false, err
				}
				if !loaded {
					h.done = true
					if s.evaluated {
						break
					}
					h.batches[0].Reset()
					h.batches[1].Reset()
					h.names[0].Snapshot = h.batches[0].Snapshot()
					h.names[1].Snapshot = h.batches[1].Snapshot()
				} else {
					h.probing = true
					continue
				}
			} else {
				ok, err = h.nextProbeChunk()
				if err != nil {
					return query.Cursor{}, false, err
				}
				if !ok {
					h.probing = false
					continue
				}
			}
		}
		if err != nil {
			return query.Cursor{}, false, err
		}
		s.evaluated = true
		cur, err := h.plan.RunInto(&s.exec, query.FromNamedSnapshots(h.names[:], h.plan.Table()), s.args)
		if err != nil {
			return query.Cursor{}, false, err
		}
		return cur, true, nil
	}
	return query.Cursor{}, false, nil
}
