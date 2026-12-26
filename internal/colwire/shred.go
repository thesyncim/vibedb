package colwire

import (
	"encoding/binary"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// JSON object and array values are shredded into columns. A node holds the
// objects and arrays found at one place of the documents: the column itself,
// one object key, or the elements of one array. Its objects are split into a
// shape (the key list) and one column per key; its arrays into a length and
// one column of elements. Columns of a node are ordinary columns, so nested
// values pick the same encodings as top level ones, and a value inside a
// document is read as a typed vector without parsing.
//
// Shapes describe keys only. A key whose value changes type or is sometimes
// null does not multiply shapes; its column mixes kinds.
//
// A value is shredded only when rendering reproduces its bytes: the text is
// compact, or spaced exactly as PostgreSQL prints jsonb. Any other object or
// array (duplicate or escaped keys, other spacing, nesting past maxShredDepth)
// keeps its spelling, without affecting the values around it.
//
// Shredding never costs bytes: a batch whose shredded form is not smaller than
// the documents' text, compressed the same way, carries the text.

const (
	styleCompact = 0 // {"a":1,"b":[1,2]}
	styleSpaced  = 1 // {"a": 1, "b": [1, 2]}

	// maxShredDepth is where shredding stops and nested values keep their
	// spelling. It bounds the node tree, not the documents.
	maxShredDepth = 32

	// catalogCredit is the bytes a node's catalog may hold before its
	// entries have saved anything.
	catalogCredit = 4096
)

// jsonNode is the encoder's side of a node. Its keys and shapes outlive a
// batch: the ones the stream's reader keeps too have a wire id.
type jsonNode struct {
	keys     []jsonKey
	keyIndex *bytemap.Table[int32]
	cols     []colBuilder // by key
	shapes   []jsonShape
	index    *bytemap.Table[int32]
	last     int32 // the shape predicted for the next object
	ids      []int64
	lens     []int64
	elem     *colBuilder

	usedShapes []int32 // shapes of this batch in order of first use
	usedKeys   []int32
	sentKeys   int // wire catalog sizes
	sentShapes int
	credit     int
	scratch    []byte
	stamp      int32

	plans []shapePlan // of the stored shapes met, in the column's own node
	moved int32       // counts compactions, which move keys and shapes
}

type jsonKey struct {
	text  []byte // "key" with its quotes
	wire  int32  // id in the reader's catalog, or -1
	batch int32  // id in the batch being written
	uses  int32
	mark  int32
}

type jsonShape struct {
	cols  []int32
	style uint8
	wire  int32
	batch int32
	uses  int32
}

// How a batch carries a node.
const (
	nodeFresh   = 0 // shredded, the reader starts the catalog over
	nodeExtends = 1 // shredded, the reader extends the catalog it holds
	nodeText    = 2 // lengths and JSON text; the catalog stays as it was

	// maxShredSkip bounds how many batches go by as text before a column
	// that did not gain from shredding is tried again.
	maxShredSkip = 63
)

// jsonText is a top level column's JSON text and its record with shredding.
type jsonText struct {
	lens []int64
	data []byte
	// held are values that stay in the caller's result until the batch is
	// written, and so reach it in one copy. They stand in for data.
	held    [][]byte
	skip    int // batches left to send as text without trying
	backoff int
}

// nodeMark is a node's catalog before the batch being written.
type nodeMark struct {
	n                    *jsonNode
	keys, shapes, credit int
}

// addJSON adds the object or array spelled raw to a top level column.
func (e *Encoder) addJSON(b *colBuilder, raw []byte) {
	if b.typed {
		if !e.shred(b, raw) {
			e.addSpelled(b, raw)
		}
		return
	}
	if b.text == nil {
		b.text = &jsonText{}
	}
	t := b.text
	if !e.opts.Shred || t.skip > 0 {
		b.note(kindJSON)
	} else if !e.shred(b, raw) {
		e.addSpelled(b, raw)
		return
	} else if e.shredder.tape[0].kind == tapeSpelled {
		return // already kept as text, among the column's spelled values
	}
	t.lens = append(t.lens, int64(len(raw)))
	if e.holds && len(t.data) == 0 {
		t.held = append(t.held, raw)
	} else {
		t.own()
		t.data = append(t.data, raw...)
	}
	e.bound += len(raw) + 6
}

// appendJSON writes a top level column's objects and arrays, shredded or as
// text. In a stream a shredded batch may exceed the text by the catalog
// entries it leaves with the reader, which later batches omit; what a node
// may invest that way is bounded by its credit.
func (e *Encoder) appendJSON(dst []byte, b *colBuilder) []byte {
	t := b.text
	if !e.opts.Shred {
		return e.appendJSONText(dst, t)
	}
	if t.skip > 0 {
		t.skip--
		return e.appendJSONText(dst, t)
	}
	at := len(dst)
	e.marks, e.invested = e.marks[:0], 0
	dst = e.appendNode(dst, b.node)
	size := len(dst) - at - e.invested
	text := len(t.data) + 2
	if size < text {
		if !e.opts.LZ4 || size*8 < text {
			t.backoff = 0
			return dst
		}
		// Shredded sections are compressed too; compare like with like.
		e.jsonBuf = e.appendJSONText(e.jsonBuf[:0], t)
		if size < len(e.jsonBuf) {
			t.backoff = 0
			return dst
		}
		dst = append(dst[:at], e.jsonBuf...)
	} else {
		dst = e.appendJSONText(dst[:at], t)
	}
	// The reader never sees this batch's entries.
	for i := len(e.marks) - 1; i >= 0; i-- {
		e.marks[i].restore()
	}
	t.backoff = min(2*t.backoff+1, maxShredSkip)
	t.skip = t.backoff
	return dst
}

func (e *Encoder) appendJSONText(dst []byte, t *jsonText) []byte {
	dst = append(dst, nodeText)
	dst = e.appendVec(dst, t.lens)
	if e.opts.LZ4 {
		t.own()
	}
	if len(t.held) == 0 {
		return e.appendSection(dst, t.data)
	}
	dst = append(dst, sectionStored)
	for _, raw := range t.held {
		dst = append(dst, raw...)
	}
	return dst
}

// own copies the held values, for a layout or a caller that needs them so.
func (t *jsonText) own() {
	for _, raw := range t.held {
		t.data = append(t.data, raw...)
	}
	t.release()
}

func (t *jsonText) release() {
	clear(t.held)
	t.held = t.held[:0]
}

func (m *nodeMark) restore() {
	n := m.n
	for _, c := range n.usedKeys {
		if int(n.keys[c].wire) >= m.keys {
			n.keys[c].wire = -1
		}
	}
	for _, id := range n.usedShapes {
		if int(n.shapes[id].wire) >= m.shapes {
			n.shapes[id].wire = -1
		}
	}
	n.sentKeys, n.sentShapes, n.credit = m.keys, m.shapes, m.credit
}

func newJSONNode() *jsonNode {
	return &jsonNode{keyIndex: bytemap.NewTable[int32](0), index: bytemap.NewTable[int32](0), last: -1, credit: catalogCredit}
}

func (n *jsonNode) reset() {
	n.trim()
	for i := range n.cols {
		n.cols[i].reset()
		n.keys[i].uses = 0
	}
	for _, s := range n.usedShapes {
		n.shapes[s].uses = 0
	}
	n.usedShapes = n.usedShapes[:0]
	n.ids = n.ids[:0]
	n.lens = n.lens[:0]
	if n.elem != nil {
		n.elem.reset()
	}
}

// unsend marks the node's entries unknown to the reader, which drops
// everything below a key it does not keep.
func (n *jsonNode) unsend() {
	if n == nil {
		return
	}
	for i := range n.keys {
		n.keys[i].wire = -1
		n.cols[i].node.unsend()
	}
	for i := range n.shapes {
		n.shapes[i].wire = -1
	}
	if n.elem != nil {
		n.elem.node.unsend()
	}
	n.sentKeys, n.sentShapes, n.credit = 0, 0, catalogCredit
}

// admitKey reports whether this batch may add a column for a new key. Maps
// keyed by data (user ids, urls) stop here and keep their spelling.
func (n *jsonNode) admitKey() bool { return len(n.keys) < 256 || len(n.keys) < 2*len(n.ids) }

// --- parsing one value onto the tape ---------------------------------------

const (
	tapeNull = iota
	tapeBool
	tapeNumber
	tapeString
	tapeSpelled
	tapeArray
	tapeObject
)

type tapeEntry struct {
	kind  uint8
	style uint8
	shape int32 // object
	count int32 // array
	start int32
	end   int32
	next  int32 // tape index after this value
}

type shredder struct {
	src   []byte
	tape  []tapeEntry
	stack []int32
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func (s *shredder) space(i int) int {
	for i < len(s.src) && isSpace(s.src[i]) {
		i++
	}
	return i
}

// stringEnd returns the offset after the string opening at i and whether its
// content is plain (no escapes or control bytes); -1 when it does not end.
func stringEnd(src []byte, i int) (int, bool) {
	const ones, highs = 0x0101010101010101, 0x8080808080808080
	i++
	if len(src)-i >= 16 {
		idx := FindJSONEscape(src[i:])
		if idx < 0 {
			return -1, false
		}
		i += idx
		if src[i] == '"' {
			return i + 1, true
		}
		goto escaped
	}
	for i+8 <= len(src) {
		w := binary.LittleEndian.Uint64(src[i:])
		q := w ^ ones*'"'
		b := w ^ ones*'\\'
		m := ((q-ones)&^q | (b-ones)&^b) & highs
		if m != 0 {
			i += bits.TrailingZeros64(m) >> 3
			if src[i] == '"' {
				return i + 1, true
			}
			goto escaped
		}
		i += 8
	}
	for ; i < len(src); i++ {
		c := src[i]
		if c == '"' {
			return i + 1, true
		}
		if c == '\\' || c < 0x20 {
			goto escaped
		}
	}
	return -1, false
escaped:
	for ; i < len(src); i++ {
		switch src[i] {
		case '\\':
			i++
		case '"':
			return i + 1, false
		}
	}
	return -1, false
}

// value reads the value at i for column b, which is nil inside a value that
// already keeps its spelling. It returns the offset after it, or -1.
func (s *shredder) value(i int, b *colBuilder, depth int) int {
	if i >= len(s.src) {
		return -1
	}
	e := tapeEntry{start: int32(i)}
	switch c := s.src[i]; c {
	case '"':
		end, plain := stringEnd(s.src, i)
		if end < 0 {
			return -1
		}
		e.kind = tapeString
		if !plain {
			e.kind = tapeSpelled
		}
		i = end
	case '{', '[':
		if depth >= maxShredDepth {
			b = nil
		}
		// Depth only recurses while a node exists for it; past that point
		// the extent alone matters.
		if b == nil {
			end := skipContainer(s.src, i)
			if end < 0 {
				return -1
			}
			e.kind = tapeSpelled
			i = end
			break
		}
		if b.node == nil {
			b.node = newJSONNode()
		}
		if c == '{' {
			return s.object(i, b.node, depth+1)
		}
		return s.array(i, b.node, depth+1)
	case 'n':
		e.kind = tapeNull
		i += 4
	case 't':
		e.kind = tapeBool
		i += 4
	case 'f':
		e.kind = tapeBool
		i += 5
	default:
		for i < len(s.src) && s.src[i] != ',' && s.src[i] != '}' && s.src[i] != ']' && !isSpace(s.src[i]) {
			i++
		}
		if i == int(e.start) {
			return -1
		}
		e.kind = tapeNumber
	}
	if i > len(s.src) {
		return -1
	}
	e.end = int32(i)
	e.next = int32(len(s.tape) + 1)
	s.tape = append(s.tape, e)
	return i
}

// skipContainer returns the offset after the object or array opening at i.
func skipContainer(src []byte, i int) int {
	depth := 0
	for i < len(src) {
		switch src[i] {
		case '"':
			if i, _ = stringEnd(src, i); i < 0 {
				return -1
			}
			continue
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
		i++
	}
	return -1
}

// gaps tracks the spacing of one container.
type gaps struct {
	spaced, compact, other bool
}

// after notes the spacing at i, right after a colon or comma, and returns
// the offset of what follows.
func (g *gaps) after(s *shredder, i int) int {
	if i < len(s.src) && !isSpace(s.src[i]) {
		g.compact = true
		return i
	}
	j := s.space(i)
	if j == i+1 && s.src[i] == ' ' {
		g.spaced = true
	} else {
		g.other = true
	}
	return j
}

// none requires no spacing at i.
func (g *gaps) none(s *shredder, i int) int {
	if i < len(s.src) && !isSpace(s.src[i]) {
		return i
	}
	g.other = true
	return s.space(i)
}

func (g *gaps) style() (uint8, bool) {
	if g.other || (g.spaced && g.compact) {
		return 0, false
	}
	if g.spaced {
		return styleSpaced, true
	}
	return styleCompact, true
}

// spell turns the container opened at tape index t into one spelled value.
func (s *shredder) spell(t, end int) int {
	s.tape = s.tape[:t+1]
	e := &s.tape[t]
	e.kind, e.end, e.next = tapeSpelled, int32(end), int32(t+1)
	return end
}

func (s *shredder) array(i int, n *jsonNode, depth int) int {
	t := len(s.tape)
	s.tape = append(s.tape, tapeEntry{kind: tapeArray, start: int32(i)})
	if n.elem == nil {
		n.elem = &colBuilder{}
		n.elem.reset()
	}
	var g gaps
	count := int32(0)
	i = g.none(s, i+1)
	if i < len(s.src) && s.src[i] == ']' {
		i++
	} else {
		for {
			if i = s.value(i, n.elem, depth); i < 0 {
				return -1
			}
			count++
			if i = g.none(s, i); i >= len(s.src) {
				return -1
			}
			c := s.src[i]
			i++
			if c == ']' {
				break
			}
			if c != ',' {
				return -1
			}
			i = g.after(s, i)
		}
	}
	style, ok := g.style()
	if !ok {
		return s.spell(t, i)
	}
	e := &s.tape[t]
	e.style, e.count, e.end, e.next = style, count, int32(i), int32(len(s.tape))
	return i
}

func (s *shredder) object(i int, n *jsonNode, depth int) int {
	t := len(s.tape)
	s.tape = append(s.tape, tapeEntry{kind: tapeObject, start: int32(i)})
	base := len(s.stack)
	defer func() { s.stack = s.stack[:base] }()
	var g gaps
	raw := false
	var predicted []int32
	if n.last >= 0 {
		predicted = n.shapes[n.last].cols
	}
	hit := n.last >= 0
	k := 0
	i = g.none(s, i+1)
	if i < len(s.src) && s.src[i] == '}' {
		i++
	} else {
		for {
			if i >= len(s.src) || s.src[i] != '"' {
				return -1
			}
			col := int32(-1)
			if hit && k < len(predicted) {
				key := n.keys[predicted[k]].text
				if len(s.src)-i >= len(key) && string(s.src[i:i+len(key)]) == string(key) {
					col = predicted[k]
					i += len(key)
				}
			}
			if col < 0 {
				hit = false
				end, plain := stringEnd(s.src, i)
				if end < 0 {
					return -1
				}
				key := s.src[i:end]
				i = end
				if !plain {
					raw = true
				} else if c, ok := n.keyIndex.Get(key); ok {
					col = c
				} else if !raw && n.admitKey() {
					col = n.addKey(key)
				} else {
					raw = true
				}
			}
			k++
			s.stack = append(s.stack, col)
			if i = g.none(s, i); i >= len(s.src) || s.src[i] != ':' {
				return -1
			}
			i = g.after(s, i+1)
			var b *colBuilder
			if col >= 0 {
				b = &n.cols[col]
			}
			if i = s.value(i, b, depth); i < 0 {
				return -1
			}
			if i = g.none(s, i); i >= len(s.src) {
				return -1
			}
			c := s.src[i]
			i++
			if c == '}' {
				break
			}
			if c != ',' {
				return -1
			}
			i = g.after(s, i)
		}
	}
	style, ok := g.style()
	if raw || !ok {
		return s.spell(t, i)
	}
	id := n.last
	if !hit || k != len(predicted) || n.shapes[id].style != style {
		if id = n.shape(s.stack[base:], style); id < 0 {
			return s.spell(t, i)
		}
		n.last = id
	}
	e := &s.tape[t]
	e.shape, e.end, e.next = id, int32(i), int32(len(s.tape))
	return i
}

func (n *jsonNode) addKey(quoted []byte) int32 {
	text := append([]byte(nil), quoted...)
	id := int32(len(n.keys))
	n.keys = append(n.keys, jsonKey{text: text, wire: -1})
	n.keyIndex.Put(text, id)
	n.cols = append(n.cols, colBuilder{})
	n.cols[id].reset()
	return id
}

// shape returns the shape of an object with these key columns, or -1 when a
// key repeats.
func (n *jsonNode) shape(cols []int32, style uint8) int32 {
	key := append(n.scratch[:0], style)
	for _, c := range cols {
		key = binary.AppendUvarint(key, uint64(c))
	}
	n.scratch = key
	if id, ok := n.index.Get(key); ok {
		return id
	}
	n.stamp++
	for _, c := range cols {
		if n.keys[c].mark == n.stamp {
			return -1
		}
		n.keys[c].mark = n.stamp
	}
	id := int32(len(n.shapes))
	n.shapes = append(n.shapes, jsonShape{cols: append([]int32(nil), cols...), style: style, wire: -1})
	n.index.Put(key, id)
	return id
}

// --- filling columns --------------------------------------------------------

// shred adds the object or array spelled raw to b. It reports false, leaving
// b as it was, when raw is not one well formed value.
func (e *Encoder) shred(b *colBuilder, raw []byte) bool {
	s := &e.shredder
	s.src, s.tape, s.stack = raw, s.tape[:0], s.stack[:0]
	end := s.value(0, b, 0)
	s.src = nil
	if end != len(raw) || int64(len(raw)) > 1<<31-1 {
		return false
	}
	e.emit(b, raw, 0)
	return true
}

func (e *Encoder) emit(b *colBuilder, raw []byte, t int32) {
	en := &e.shredder.tape[t]
	text := raw[en.start:en.end]
	switch en.kind {
	case tapeNull:
		e.addNull(b)
	case tapeBool:
		e.addBool(b, text[0] == 't')
	case tapeNumber:
		e.addNumber(b, text)
	case tapeString:
		e.addString(b, text)
	case tapeSpelled:
		e.addSpelled(b, text)
	case tapeArray:
		b.note(kindJSON)
		n := b.node
		n.ids = append(n.ids, int64(en.style))
		n.lens = append(n.lens, int64(en.count))
		e.bound += 16
		at := t + 1
		for range en.count {
			next := e.shredder.tape[at].next
			e.emit(n.elem, raw, at)
			at = next
		}
	case tapeObject:
		b.note(kindJSON)
		n := b.node
		sh := &n.shapes[en.shape]
		e.bound += 8
		if sh.uses == 0 {
			n.usedShapes = append(n.usedShapes, en.shape)
			e.bound += 8 + 5*len(sh.cols)
		}
		sh.uses++
		n.ids = append(n.ids, int64(en.shape)+2)
		cols := sh.cols
		at := t + 1
		for _, c := range cols {
			k := &n.keys[c]
			if k.uses == 0 {
				e.bound += len(k.text) + columnOverhead
			}
			k.uses++
			next := e.shredder.tape[at].next
			e.emit(&n.cols[c], raw, at)
			at = next
		}
	}
}

func (e *Encoder) addNumber(b *colBuilder, raw []byte) {
	if len(raw) <= 19 {
		if v, ok := parseInt(raw); ok {
			e.addInt64(b, v)
			return
		}
	}
	if len(raw) == 20 {
		if v, err := strconv.ParseInt(string(raw), 10, 64); err == nil && canonicalInt(raw, v) {
			e.addInt64(b, v)
			return
		}
	}
	if m, scale, ok := parseDecimal(raw); ok {
		e.addDecimal(b, m, scale)
		return
	}
	e.addSpelled(b, raw)
}

// parseInt reads a canonical integer spelling of at most 19 bytes.
func parseInt(raw []byte) (int64, bool) {
	d := raw
	neg := d[0] == '-'
	if neg {
		d = d[1:]
	}
	if len(d) == 0 || (d[0] == '0' && len(raw) > 1) {
		return 0, false
	}
	var u uint64
	for _, c := range d {
		c -= '0'
		if c > 9 {
			return 0, false
		}
		u = u*10 + uint64(c)
	}
	if u > 1<<63-1 {
		return 0, false
	}
	if neg {
		return -int64(u), true
	}
	return int64(u), true
}

// --- writing a node ----------------------------------------------------------

// appendNode writes a node's shapes and columns:
//
//	node   = u8 nodeFresh or nodeExtends,
//	         [uvarint keys held, uvarint shapes held],
//	         uvarint kept keys, uvarint batch keys, key strings,
//	         uvarint kept shapes, uvarint batch shapes, shape*,
//	         vector of shape numbers in use, vector of ids,
//	         column per key in use, vector of array lengths, element column
//	shape  = uvarint keys<<2 | bitset<<1 | style, then a bitset over key
//	         numbers or a zigzag step per key
//	id     = 0 compact array, 1 spaced array, 2+i object of the i-th shape
//	         in use
//
// Kept keys and shapes join the catalog the reader carries to the stream's
// next batch; batch ones are numbered after them and dropped with the batch.
func (e *Encoder) appendNode(dst []byte, n *jsonNode) []byte {
	if !e.opts.Stream {
		n.sentKeys, n.sentShapes = 0, 0
	}
	e.marks = append(e.marks, nodeMark{n, n.sentKeys, n.sentShapes, n.credit})
	if n.sentKeys == 0 && n.sentShapes == 0 {
		dst = append(dst, nodeFresh)
	} else {
		dst = append(dst, nodeExtends)
		dst = binary.AppendUvarint(dst, uint64(n.sentKeys))
		dst = binary.AppendUvarint(dst, uint64(n.sentShapes))
	}
	// Keys in use, unseen ones in catalog order of first use.
	n.usedKeys = n.usedKeys[:0]
	n.stamp++
	for _, id := range n.usedShapes {
		for _, c := range n.shapes[id].cols {
			if k := &n.keys[c]; k.mark != n.stamp {
				k.mark = n.stamp
				n.usedKeys = append(n.usedKeys, c)
			}
		}
	}
	// A repeated entry earns credit; a new one spends it. The catalog never
	// holds more bytes than catalogCredit plus what its entries have saved.
	keepKeys, keepShapes := 0, 0
	keep := func(cost int) bool {
		if !e.opts.Stream || n.credit < cost {
			return false
		}
		n.credit -= cost
		return true
	}
	for _, c := range n.usedKeys {
		k := &n.keys[c]
		if !e.opts.Stream {
			k.wire = -1
		}
		if k.wire >= 0 {
			n.credit += len(k.text)
			k.batch = k.wire
			continue
		}
		k.batch = -1
		if keep(len(k.text) + 16) {
			k.wire = int32(n.sentKeys + keepKeys)
			k.batch = k.wire
			keepKeys++
		}
	}
	batchKeys := 0
	for _, c := range n.usedKeys {
		if k := &n.keys[c]; k.batch < 0 {
			k.batch = int32(n.sentKeys + keepKeys + batchKeys)
			batchKeys++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(keepKeys))
	dst = binary.AppendUvarint(dst, uint64(batchKeys))
	for pass := 0; pass < 2; pass++ {
		for _, c := range n.usedKeys {
			k := &n.keys[c]
			isBatch := k.wire < 0
			if int(k.batch) < n.sentKeys || isBatch != (pass == 1) {
				continue
			}
			dst = binary.AppendUvarint(dst, uint64(len(k.text)-2))
			dst = append(dst, k.text[1:len(k.text)-1]...)
			if !isBatch {
				e.invested += uvarintLen(uint64(len(k.text)-2)) + len(k.text) - 2
			}
		}
	}
	totalKeys := n.sentKeys + keepKeys + batchKeys

	batchShapes := 0
	for _, id := range n.usedShapes {
		s := &n.shapes[id]
		if !e.opts.Stream {
			s.wire = -1
		}
		if s.wire >= 0 {
			n.credit += 2 + len(s.cols)
			s.batch = s.wire
			continue
		}
		s.batch = -1
		known := true
		for _, c := range s.cols {
			known = known && n.keys[c].wire >= 0
		}
		if known && keep(16+5*len(s.cols)) {
			s.wire = int32(n.sentShapes + keepShapes)
			s.batch = s.wire
			keepShapes++
		}
	}
	for _, id := range n.usedShapes {
		if s := &n.shapes[id]; s.batch < 0 {
			s.batch = int32(n.sentShapes + keepShapes + batchShapes)
			batchShapes++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(keepShapes))
	dst = binary.AppendUvarint(dst, uint64(batchShapes))
	for pass := 0; pass < 2; pass++ {
		for _, id := range n.usedShapes {
			s := &n.shapes[id]
			if int(s.batch) < n.sentShapes || (s.wire < 0) != (pass == 1) {
				continue
			}
			at := len(dst)
			dst = n.appendShape(dst, s, totalKeys)
			if s.wire >= 0 {
				e.invested += len(dst) - at
			}
		}
	}
	if len(n.usedShapes) != 0 {
		used := e.ints64(len(n.usedShapes))
		for i, id := range n.usedShapes {
			used[i] = int64(n.shapes[id].batch)
			n.shapes[id].batch = int32(i)
		}
		dst = binary.AppendUvarint(dst, uint64(len(used)))
		dst = e.appendVec(dst, used)
	} else {
		dst = binary.AppendUvarint(dst, 0)
	}
	ids := e.ints64(len(n.ids))
	for i, id := range n.ids {
		if id >= 2 {
			id = int64(n.shapes[id-2].batch) + 2
		}
		ids[i] = id
	}
	dst = e.appendVec(dst, ids)
	for _, c := range n.usedKeys {
		b := &n.cols[c]
		dst = e.appendColumn(dst, b, b.nullCount+b.nonNull)
		if n.keys[c].wire < 0 {
			b.node.unsend()
		}
	}
	if len(n.lens) != 0 {
		dst = e.appendVec(dst, n.lens)
		if rows := n.elem.nullCount + n.elem.nonNull; rows != 0 {
			dst = e.appendColumn(dst, n.elem, rows)
		}
	}
	n.sentKeys += keepKeys
	n.sentShapes += keepShapes
	return dst
}

func (n *jsonNode) appendShape(dst []byte, s *jsonShape, keys int) []byte {
	ascending := true
	prev := int32(-1)
	steps := 0
	for _, c := range s.cols {
		id := n.keys[c].batch
		ascending = ascending && id > prev
		steps += uvarintLen(zigzag(int64(id) - int64(prev) - 1))
		prev = id
	}
	head := uint64(len(s.cols))<<2 | uint64(s.style)
	if width := (keys + 7) / 8; ascending && width < steps {
		dst = binary.AppendUvarint(dst, head|2)
		at := len(dst)
		for range width {
			dst = append(dst, 0)
		}
		for _, c := range s.cols {
			id := n.keys[c].batch
			dst[at+int(id>>3)] |= 1 << (id & 7)
		}
		return dst
	}
	dst = binary.AppendUvarint(dst, head)
	prev = -1
	for _, c := range s.cols {
		id := n.keys[c].batch
		dst = binary.AppendUvarint(dst, zigzag(int64(id)-int64(prev)-1))
		prev = id
	}
	return dst
}

func zigzag(v int64) uint64   { return uint64(v<<1) ^ uint64(v>>63) }
func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

// trim forgets entries only this batch used once they outnumber the ones
// worth predicting, so the encoder's memory follows the reader's catalog.
func (n *jsonNode) trim() {
	if len(n.shapes) > 2*max(len(n.usedShapes), n.sentShapes)+64 || len(n.keys) > 2*max(len(n.usedKeys), n.sentKeys)+256 ||
		(len(n.shapes) > 4096 && len(n.shapes) > 2*n.sentShapes) {
		n.compact()
	}
}

// compact keeps only entries the reader holds. Columns move with their keys
// and stay reusable.
func (n *jsonNode) compact() {
	n.moved++
	remap := make([]int32, len(n.keys))
	kept := 0
	n.keyIndex.Reset()
	for i := range n.keys {
		remap[i] = -1
		if n.keys[i].wire < 0 {
			continue
		}
		remap[i] = int32(kept)
		n.keys[kept] = n.keys[i]
		n.cols[kept], n.cols[i] = n.cols[i], n.cols[kept]
		n.keyIndex.Put(n.keys[kept].text, int32(kept))
		kept++
	}
	clear(n.keys[kept:])
	clear(n.cols[kept:])
	n.keys, n.cols = n.keys[:kept], n.cols[:kept]
	n.usedShapes = n.usedShapes[:0]
	n.index.Reset()
	shapes := 0
	for _, s := range n.shapes {
		if s.wire < 0 {
			continue
		}
		s.uses = 0
		key := append(n.scratch[:0], s.style)
		for j, c := range s.cols {
			s.cols[j] = remap[c]
			key = binary.AppendUvarint(key, uint64(remap[c]))
		}
		n.scratch = key
		n.index.Put(key, int32(shapes))
		n.shapes[shapes] = s
		shapes++
	}
	clear(n.shapes[shapes:])
	n.shapes = n.shapes[:shapes]
	n.last = -1
}
