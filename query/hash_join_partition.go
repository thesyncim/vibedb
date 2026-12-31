package query

import (
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/spill"
)

func (h *hashJoin) createFile() error {
	if h.file != nil {
		return nil
	}
	if err := h.spillFile.Create(h.budget.dir); err != nil {
		return err
	}
	h.spillLog.Reset(&h.spillFile)
	h.spillArr.Reset(&h.spillFile, hashJoinChainRecord)
	h.file, h.log, h.chain = &h.spillFile, &h.spillLog, &h.spillArr
	if cap(h.routes) < hashJoinFanout {
		h.routes = make([]hashJoinRoute, hashJoinFanout)
	} else {
		h.routes = h.routes[:hashJoinFanout]
	}
	if cap(h.pending) < hashJoinFanout {
		h.pending = make([]hashJoinPair, 0, hashJoinFanout)
	}
	needSlab := hashJoinFanout * h.block
	if cap(h.routeSlab) < needSlab {
		h.routeSlab = make([]byte, needSlab)
	}
	routeSlab := h.routeSlab[:needSlab]
	for i := range h.routes {
		off := i * h.block
		h.routes[i].buf = routeSlab[off : off : off+h.block]
		h.routes[i].heads = [2]uint64{hashJoinNoBlock, hashJoinNoBlock}
	}
	return nil
}

func (h *hashJoin) compileKeys() error {
	for i := range h.seeds {
		h.seeds[i] = maphash.MakeSeed()
	}
	onKeys := h.plan.tree.From[1].On.Keys
	var want [2]int
	for _, key := range onKeys {
		want[key.Left.Source]++
		want[key.Right.Source]++
	}
	if len(h.keys[0]) == want[0] && len(h.keys[1]) == want[1] &&
		len(h.keyPaths[0]) == want[0] && len(h.keyPaths[1]) == want[1] {
		matched := true
		var idx [2]int
		for _, key := range onKeys {
			for _, path := range [2]*sqlast.PathExpr{key.Left, key.Right} {
				s := path.Source
				tmp := appendJSONPointer(h.key[:0], path.Segments)
				h.key = tmp
				if string(tmp) != h.keyPaths[s][idx[s]] {
					matched = false
					break
				}
				idx[s]++
			}
			if !matched {
				break
			}
		}
		if matched {
			for side := range h.kinds {
				h.kinds[side] = resize(h.kinds[side], want[side])
				clear(h.kinds[side])
			}
			return nil
		}
	}
	h.resetCompiledKeys()
	for _, key := range onKeys {
		for _, path := range [2]*sqlast.PathExpr{key.Left, key.Right} {
			tmp := appendJSONPointer(h.key[:0], path.Segments)
			h.key = tmp
			ptrStr := string(tmp)
			pointer, err := vibejson.CompilePointer(ptrStr)
			if err != nil {
				h.resetCompiledKeys()
				return err
			}
			s := path.Source
			h.keys[s] = append(h.keys[s], pointer)
			h.keyPaths[s] = append(h.keyPaths[s], ptrStr)
			h.kinds[s] = append(h.kinds[s], 0)
		}
	}
	return nil
}

func (h *hashJoin) resetCompiledKeys() {
	for side := range h.keys {
		h.keys[side] = h.keys[side][:0]
		h.keyPaths[side] = h.keyPaths[side][:0]
		h.kinds[side] = h.kinds[side][:0]
	}
}

func appendJSONPointer(dst []byte, segments []sqlast.Segment) []byte {
	for _, seg := range segments {
		dst = append(dst, '/')
		if seg.IsIndex {
			dst = strconv.AppendInt(dst, int64(seg.Index), 10)
			continue
		}
		key := seg.Key
		for i := range len(key) {
			switch key[i] {
			case '~':
				dst = append(dst, '~', '0')
			case '/':
				dst = append(dst, '~', '1')
			default:
				dst = append(dst, key[i])
			}
		}
	}
	return dst
}

// hash hashes the canonical form of a row's key. Values that compare equal
// hash equal: numbers, and strings that spell one, by their float64 value,
// other strings by their decoded text, and every object or array alike. ok is
// false for a key with a NULL or missing part, which matches nothing.
func appendHashJoinSemanticKey(key []byte, sem semanticOrder, raw vibejson.RawValue) ([]byte, scalarKind) {
	var textStack [64]byte
	textBuf := textStack[:0]
	s := classifyRawInto(raw, &textBuf)
	return appendSemanticGroupKey(key, sem, s), s.kind
}

func (h *hashJoin) hash(side int, doc []byte) (uint64, bool, error) {
	var stage *relationJoinStage
	if j := h.plan.relationJoin(); j != nil && len(j.stages) > 0 {
		stage = &j.stages[0]
	}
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
		if stage != nil {
			if sem := stage.keySemAt(i); sem != semanticDefault {
				var sk scalarKind
				key, sk = appendHashJoinSemanticKey(key, sem, raw)
				h.kinds[side][i] |= 1 << sk
				continue
			}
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
				f, perr = strconv.ParseFloat(byteview.String(v), 64)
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

// parseFastIntFloat64 parses plain decimal integers exact in IEEE-754 float64
// without calling strconv.ParseFloat.
func parseFastIntFloat64(b []byte) (float64, bool) {
	if len(b) == 0 || (b[0] == '-' && (len(b) == 1 || b[1] == '0')) {
		return 0, false
	}
	if iv, ok := int64Spelling(byteview.String(b)); ok && iv >= -(1<<53) && iv <= (1<<53) {
		return float64(iv), true
	}
	return 0, false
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
				stage.keySemAt(i),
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
func (h *hashJoin) routeHashed(side int, doc []byte, hash uint64, ok bool) error {
	if !ok {
		if !h.preserves(side) {
			return nil
		}
		hash = 0
	}
	return h.put(int(hash&(hashJoinFanout-1)), doc)
}

func (h *hashJoin) route(side int, doc []byte) error {
	hash, ok, err := h.hash(side, doc)
	if err != nil {
		return err
	}
	return h.routeHashed(side, doc, hash, ok)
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

func (h *hashJoin) flushRouteBatch(side int, docs [][]byte, hashes []uint64, oks []bool) error {
	if len(docs) == 0 {
		return nil
	}
	if err := h.hashBatch(side, docs, hashes, oks); err != nil {
		return err
	}
	for i, doc := range docs {
		if err := h.routeHashed(side, doc, hashes[i], oks[i]); err != nil {
			return err
		}
	}
	return nil
}

func (h *hashJoin) routeArena() error {
	const batchSize = 64
	var docs [batchSize][]byte
	var hashes [batchSize]uint64
	var oks [batchSize]bool
	start, n := 0, 0
	for _, end := range h.ends {
		docs[n] = h.arena[start:end]
		start = end
		n++
		if n == batchSize {
			if err := h.flushRouteBatch(h.build, docs[:n], hashes[:n], oks[:n]); err != nil {
				return err
			}
			n = 0
		}
	}
	if err := h.flushRouteBatch(h.build, docs[:n], hashes[:n], oks[:n]); err != nil {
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
	binary.LittleEndian.PutUint32(h.rec[0:], ref.Region)
	binary.LittleEndian.PutUint32(h.rec[4:], ref.Len)
	binary.LittleEndian.PutUint64(h.rec[8:], ref.Off)
	binary.LittleEndian.PutUint64(h.rec[16:], r.heads[h.reading])
	if r.heads[h.reading], err = h.chain.Append(h.rec[:]); err != nil {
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
	if err := h.log.Flush(); err != nil {
		return err
	}
	if err := h.chain.Flush(); err != nil {
		return err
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
