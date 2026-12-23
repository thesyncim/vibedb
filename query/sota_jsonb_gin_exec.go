package query

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"unicode/utf8"
)

// JSONBGinIndex is a compressed, pointer-free (noscan), zero-unsafe inverted
// bitmap index accelerating PostgreSQL JSONB operators (@>, ?, ?|, ?&, ->>,
// NOT (attrs ? k)) and text-array operators (&&, @> ARRAY[...]).
//
// Postings use roaring-style 65,536-doc chunks:
//   - sparse chunks (<= 4096 docs): sorted uint16 array container (2 B/doc)
//   - dense chunks  (>  4096 docs): 1024 x uint64 bitmap container (8 KiB)
//
// All dictionaries, document bytes, null masks, and posting containers live in
// contiguous flat primitive slices so GC scan cost is O(1).
const (
	ginMagic0          = 'J'
	ginMagic1          = 'G'
	ginMagic2          = 'I'
	ginMagic3          = 'N'
	ginVersion    byte = 1
	ginHdrLen          = 56
	ginHdrCRCOff       = 52
	ginTrailerLen      = 4

	ginContainerArray  uint8 = 1
	ginContainerBitmap uint8 = 2
	ginArrayMaxLen           = 4096
	ginBitmapWords           = 1024 // 65536 / 64

	ginPathSep = byte(0x1f)
	ginValSep  = byte(0x00)

	ginCtrlEmpty = uint64(0x8080808080808080)
	ginSWAROnes  = uint64(0x0101010101010101)
	ginSWARLows  = uint64(0x7f7f7f7f7f7f7f7f)
	ginHashSeed  = uint64(0x9e3779b97f4a7c15)
	ginHashMul   = uint64(0xbf58476d1ce4e5b9)
)

var (
	ginCRCTable = crc32.MakeTable(crc32.Castagnoli)

	ErrJSONBGinCorrupt   = errors.New("query: corrupt JSONB GIN index")
	ErrJSONBGinTruncated = errors.New("query: truncated JSONB GIN index")
	ErrJSONBGinBadCRC    = errors.New("query: JSONB GIN CRC32C mismatch")
	ErrJSONBGinBadJSON   = errors.New("query: invalid JSONB probe document")
)

type ginSpan struct {
	off uint32
	len uint32
}

type ginChunkDesc struct {
	hi    uint16
	kind  uint8
	_     uint8
	count uint32
	off   uint32
	_     uint32
}

type ginDictTable struct {
	ctrls []uint64
	slots []uint32 // 1-based termID
	mask  uint64
	spans []ginSpan
	bytes []byte
}

func (d *ginDictTable) init(terms []string) {
	n := len(terms)
	needSlots := (n*4 + 2) / 3
	groups := 1
	for groups*8 < needSlots {
		groups <<= 1
	}
	d.ctrls = make([]uint64, groups)
	for i := range d.ctrls {
		d.ctrls[i] = ginCtrlEmpty
	}
	d.slots = make([]uint32, groups*8)
	d.mask = uint64(groups - 1)
	d.spans = make([]ginSpan, n)
	total := 0
	for _, s := range terms {
		total += len(s)
	}
	d.bytes = make([]byte, 0, total)
	for i, s := range terms {
		off := uint32(len(d.bytes))
		d.bytes = append(d.bytes, s...)
		d.spans[i] = ginSpan{off: off, len: uint32(len(s))}
		d.insertHash(uint32(i), ginHashBytes(d.bytes[off:]))
	}
}

func (d *ginDictTable) rebuildHash() {
	n := len(d.spans)
	if n == 0 {
		d.ctrls = nil
		d.slots = nil
		d.mask = 0
		return
	}
	needSlots := (n*4 + 2) / 3
	groups := 1
	for groups*8 < needSlots {
		groups <<= 1
	}
	d.ctrls = make([]uint64, groups)
	for i := range d.ctrls {
		d.ctrls[i] = ginCtrlEmpty
	}
	d.slots = make([]uint32, groups*8)
	d.mask = uint64(groups - 1)
	for i, sp := range d.spans {
		if uint64(sp.off)+uint64(sp.len) <= uint64(len(d.bytes)) {
			d.insertHash(uint32(i), ginHashBytes(d.bytes[sp.off:sp.off+sp.len]))
		}
	}
}

func (d *ginDictTable) insertHash(id uint32, h uint64) {
	tag := uint8((h >> 32) & 0x7f)
	g := h & d.mask
	for {
		cw := d.ctrls[g]
		if empty := cw & ginCtrlEmpty; empty != 0 {
			lane := bits.TrailingZeros64(empty) >> 3
			shift := uint(lane << 3)
			d.ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
			d.slots[g*8+uint64(lane)] = id + 1
			return
		}
		g = (g + 1) & d.mask
	}
}

func (d *ginDictTable) lookupBytes(key []byte) (uint32, bool) {
	if len(d.ctrls) == 0 {
		return 0, false
	}
	h := ginHashBytes(key)
	tag := uint8((h >> 32) & 0x7f)
	rep := ginSWAROnes * uint64(tag)
	g := h & d.mask
	mask := d.mask
	for {
		cw := d.ctrls[g]
		x := cw ^ rep
		match := ^(((x & ginSWARLows) + ginSWARLows) | x) & ginCtrlEmpty
		base := g * 8
		for match != 0 {
			lane := bits.TrailingZeros64(match) >> 3
			id := d.slots[base+uint64(lane)] - 1
			sp := d.spans[id]
			if bytes.Equal(d.bytes[sp.off:sp.off+sp.len], key) {
				return id, true
			}
			match &= match - 1
		}
		if cw&ginCtrlEmpty != 0 {
			return 0, false
		}
		g = (g + 1) & mask
	}
}

func ginHashBytes(b []byte) uint64 {
	const offset64 = 14695981039346656037
	const prime64 = 1099511628211
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	hi, lo := bits.Mul64(h^ginHashSeed, ginHashMul)
	return hi ^ lo
}

// JSONBGinIndex holds the immutable compressed inverted index and flat document arena.
type JSONBGinIndex struct {
	docCount uint32
	nullMask []uint64 // bit d set means SQL row d is NULL (excluded from all ops)
	docSpans []ginSpan
	docBytes []byte

	existDict ginDictTable
	pvDict    ginDictTable

	existPost []ginSpan // span into chunks[]
	pvPost    []ginSpan // span into chunks[]

	chunks   []ginChunkDesc
	arrArena []uint16
	bmpArena []uint64
}

// DocCount returns the total number of indexed rows (including SQL NULL rows).
func (idx *JSONBGinIndex) DocCount() uint32 { return idx.docCount }

// JSONBGinScratch holds reusable caller-owned buffers so all query operators
// execute with 0 B/op, 0 allocs/op warm.
type JSONBGinScratch struct {
	cand      []uint64
	tmp       []uint64
	ids       []uint32
	text      []byte
	probeTok  []ginSpan
	probeBuf  []byte
	keyBuf    []byte
	pathStack []ginSpan
	pathBuf   []byte
}

func (sc *JSONBGinScratch) ensureWords(words int) ([]uint64, []uint64) {
	if cap(sc.cand) < words {
		sc.cand = make([]uint64, words)
	}
	if cap(sc.tmp) < words {
		sc.tmp = make([]uint64, words)
	}
	return sc.cand[:words], sc.tmp[:words]
}

// NewJSONBGinScratch allocates a reusable scratch sized for docCount rows.
func NewJSONBGinScratch(docCount uint32) *JSONBGinScratch {
	words := int((uint64(docCount) + 63) >> 6)
	sc := &JSONBGinScratch{
		cand: make([]uint64, words),
		tmp:  make([]uint64, words),
		ids:  make([]uint32, 0, 256),
		text: make([]byte, 0, 256),
	}
	return sc
}

// BuildJSONBGinIndex constructs a compressed roaring-style inverted bitmap index
// over docs. A nil element in docs marks a SQL NULL row (distinct from JSON "null").
func BuildJSONBGinIndex(docs [][]byte) (*JSONBGinIndex, error) {
	n := len(docs)
	if uint64(n) > math.MaxUint32 {
		return nil, ErrJSONBGinCorrupt
	}
	words := (n + 63) >> 6
	idx := &JSONBGinIndex{
		docCount: uint32(n),
		nullMask: make([]uint64, words),
		docSpans: make([]ginSpan, n),
	}

	totalDocBytes := 0
	for _, d := range docs {
		totalDocBytes += len(d)
	}
	idx.docBytes = make([]byte, 0, totalDocBytes)

	existBuilder := make(map[string][]uint32, 64)
	pvBuilder := make(map[string][]uint32, 128)
	var seenExist []string
	var seenPV []string
	var pathBuf []byte
	var tokBuf []byte

	for i, doc := range docs {
		if doc == nil {
			idx.nullMask[i>>6] |= uint64(1) << uint(i&63)
			continue
		}
		if !json.Valid(doc) {
			return nil, ErrJSONBGinBadJSON
		}
		off := uint32(len(idx.docBytes))
		idx.docBytes = append(idx.docBytes, doc...)
		idx.docSpans[i] = ginSpan{off: off, len: uint32(len(doc))}

		seenExist = seenExist[:0]
		seenPV = seenPV[:0]
		pathBuf = pathBuf[:0]
		if err := ginIndexValue(doc, true, pathBuf, &tokBuf, &seenExist, &seenPV); err != nil {
			return nil, err
		}
		docID := uint32(i)
		for _, k := range seenExist {
			lst := existBuilder[k]
			if len(lst) == 0 || lst[len(lst)-1] != docID {
				existBuilder[k] = append(lst, docID)
			}
		}
		for _, tok := range seenPV {
			lst := pvBuilder[tok]
			if len(lst) == 0 || lst[len(lst)-1] != docID {
				pvBuilder[tok] = append(lst, docID)
			}
		}
	}

	// Build sorted dictionaries and compact roaring-style chunked postings.
	existTerms := make([]string, 0, len(existBuilder))
	for k := range existBuilder {
		existTerms = append(existTerms, k)
	}
	slices.Sort(existTerms)
	idx.existDict.init(existTerms)
	idx.existPost = make([]ginSpan, len(existTerms))
	for i, k := range existTerms {
		idx.existPost[i] = idx.appendPosting(existBuilder[k])
	}

	pvTerms := make([]string, 0, len(pvBuilder))
	for k := range pvBuilder {
		pvTerms = append(pvTerms, k)
	}
	slices.Sort(pvTerms)
	idx.pvDict.init(pvTerms)
	idx.pvPost = make([]ginSpan, len(pvTerms))
	for i, k := range pvTerms {
		idx.pvPost[i] = idx.appendPosting(pvBuilder[k])
	}

	return idx, nil
}

func (idx *JSONBGinIndex) appendPosting(docIDs []uint32) ginSpan {
	start := uint32(len(idx.chunks))
	i := 0
	for i < len(docIDs) {
		hi := uint16(docIDs[i] >> 16)
		j := i + 1
		for j < len(docIDs) && uint16(docIDs[j]>>16) == hi {
			j++
		}
		cnt := j - i
		if cnt <= ginArrayMaxLen {
			off := uint32(len(idx.arrArena))
			for k := i; k < j; k++ {
				idx.arrArena = append(idx.arrArena, uint16(docIDs[k]))
			}
			idx.chunks = append(idx.chunks, ginChunkDesc{
				hi: hi, kind: ginContainerArray, count: uint32(cnt), off: off,
			})
		} else {
			off := uint32(len(idx.bmpArena))
			base := len(idx.bmpArena)
			idx.bmpArena = slices.Grow(idx.bmpArena, ginBitmapWords)[:base+ginBitmapWords]
			clear(idx.bmpArena[base : base+ginBitmapWords])
			for k := i; k < j; k++ {
				lo := docIDs[k] & 0xffff
				idx.bmpArena[base+int(lo>>6)] |= uint64(1) << uint(lo&63)
			}
			idx.chunks = append(idx.chunks, ginChunkDesc{
				hi: hi, kind: ginContainerBitmap, count: uint32(cnt), off: off,
			})
		}
		i = j
	}
	return ginSpan{off: start, len: uint32(len(idx.chunks)) - start}
}

// --- JSON lexer / canonicalizer for indexing & zero-alloc extraction --------

func ginSkipWS(b []byte, p int) int {
	for p < len(b) {
		switch b[p] {
		case ' ', '\t', '\r', '\n':
			p++
		default:
			return p
		}
	}
	return p
}

func ginScanStringEnd(b []byte, p int) (int, error) {
	if p >= len(b) || b[p] != '"' {
		return 0, ErrJSONBGinBadJSON
	}
	p++
	for p < len(b) {
		c := b[p]
		if c == '"' {
			return p + 1, nil
		}
		if c == '\\' {
			p += 2
			continue
		}
		p++
	}
	return 0, ErrJSONBGinBadJSON
}

func ginAppendUnescapedString(dst, rawQuoted []byte) []byte {
	if len(rawQuoted) < 2 {
		return dst
	}
	inner := rawQuoted[1 : len(rawQuoted)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return append(dst, inner...)
	}
	var out []byte
	if err := json.Unmarshal(rawQuoted, (*jsonStringBytes)(&out)); err == nil {
		return append(dst, out...)
	}
	// Fallback direct unescape for common escapes.
	for i := 0; i < len(inner); i++ {
		if inner[i] != '\\' || i+1 >= len(inner) {
			dst = append(dst, inner[i])
			continue
		}
		i++
		switch inner[i] {
		case '"', '\\', '/':
			dst = append(dst, inner[i])
		case 'b':
			dst = append(dst, '\b')
		case 'f':
			dst = append(dst, '\f')
		case 'n':
			dst = append(dst, '\n')
		case 'r':
			dst = append(dst, '\r')
		case 't':
			dst = append(dst, '\t')
		case 'u':
			if i+4 < len(inner) {
				if v, err := strconv.ParseUint(string(inner[i+1:i+5]), 16, 32); err == nil {
					dst = utf8.AppendRune(dst, rune(v))
					i += 4
					continue
				}
			}
			dst = append(dst, '\\', 'u')
		default:
			dst = append(dst, inner[i])
		}
	}
	return dst
}

type jsonStringBytes []byte

func (j *jsonStringBytes) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	*j = []byte(s)
	return nil
}

func ginScanValueEnd(b []byte, p int) (int, error) {
	p = ginSkipWS(b, p)
	if p >= len(b) {
		return 0, ErrJSONBGinBadJSON
	}
	switch b[p] {
	case '"':
		return ginScanStringEnd(b, p)
	case '{', '[':
		open := b[p]
		closeB := byte('}')
		if open == '[' {
			closeB = ']'
		}
		depth := 1
		p++
		for p < len(b) && depth > 0 {
			c := b[p]
			if c == '"' {
				next, err := ginScanStringEnd(b, p)
				if err != nil {
					return 0, err
				}
				p = next
				continue
			}
			if c == open {
				depth++
			} else if c == closeB {
				depth--
			}
			p++
		}
		if depth != 0 {
			return 0, ErrJSONBGinBadJSON
		}
		return p, nil
	default:
		for p < len(b) {
			switch b[p] {
			case ',', ']', '}', ' ', '\t', '\r', '\n':
				return p, nil
			default:
				p++
			}
		}
		return p, nil
	}
}

func ginAppendCanonicalNumber(dst, raw []byte) []byte {
	f, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return append(dst, raw...)
	}
	if f == 0 {
		return append(dst, '0')
	}
	return strconv.AppendFloat(dst, f, 'g', -1, 64)
}

func ginIndexValue(raw []byte, isRoot bool, path []byte, scratch *[]byte, existOut, pvOut *[]string) error {
	p := ginSkipWS(raw, 0)
	if p >= len(raw) {
		return ErrJSONBGinBadJSON
	}
	switch raw[p] {
	case '{':
		p = ginSkipWS(raw, p+1)
		if p < len(raw) && raw[p] == '}' {
			if !isRoot {
				*scratch = append((*scratch)[:0], path...)
				*scratch = append(*scratch, ginValSep, 'e')
				*pvOut = append(*pvOut, string(*scratch))
			}
			return nil
		}
		for p < len(raw) {
			ke, err := ginScanStringEnd(raw, p)
			if err != nil {
				return err
			}
			*scratch = ginAppendUnescapedString((*scratch)[:0], raw[p:ke])
			keyStr := string(*scratch)
			if isRoot {
				*existOut = append(*existOut, keyStr)
			}
			p = ginSkipWS(raw, ke)
			if p >= len(raw) || raw[p] != ':' {
				return ErrJSONBGinBadJSON
			}
			vp := ginSkipWS(raw, p+1)
			ve, err := ginScanValueEnd(raw, vp)
			if err != nil {
				return err
			}
			prevLen := len(path)
			if prevLen > 0 {
				path = append(path, ginPathSep)
			}
			path = append(path, keyStr...)
			if err := ginIndexValue(raw[vp:ve], false, path, scratch, existOut, pvOut); err != nil {
				return err
			}
			path = path[:prevLen]
			p = ginSkipWS(raw, ve)
			if p < len(raw) && raw[p] == ',' {
				p = ginSkipWS(raw, p+1)
				continue
			}
			if p < len(raw) && raw[p] == '}' {
				return nil
			}
			return ErrJSONBGinBadJSON
		}
		return ErrJSONBGinBadJSON

	case '[':
		p = ginSkipWS(raw, p+1)
		if p < len(raw) && raw[p] == ']' {
			if !isRoot {
				*scratch = append((*scratch)[:0], path...)
				*scratch = append(*scratch, ginValSep, 'a')
				*pvOut = append(*pvOut, string(*scratch))
			}
			return nil
		}
		for p < len(raw) {
			ve, err := ginScanValueEnd(raw, p)
			if err != nil {
				return err
			}
			elem := raw[p:ve]
			if isRoot && len(elem) > 0 && elem[0] == '"' {
				// Top-level string array supports PG `?` and text-array `&&` / `@>`.
				*scratch = ginAppendUnescapedString((*scratch)[:0], elem)
				*existOut = append(*existOut, string(*scratch))
			}
			if err := ginIndexValue(elem, false, path, scratch, existOut, pvOut); err != nil {
				return err
			}
			p = ginSkipWS(raw, ve)
			if p < len(raw) && raw[p] == ',' {
				p = ginSkipWS(raw, p+1)
				continue
			}
			if p < len(raw) && raw[p] == ']' {
				return nil
			}
			return ErrJSONBGinBadJSON
		}
		return ErrJSONBGinBadJSON

	case '"':
		if !isRoot {
			*scratch = append((*scratch)[:0], path...)
			*scratch = append(*scratch, ginValSep, 's')
			*scratch = ginAppendUnescapedString(*scratch, raw[p:])
			*pvOut = append(*pvOut, string(*scratch))
		}
		return nil

	case 'n':
		if !isRoot {
			*scratch = append((*scratch)[:0], path...)
			*scratch = append(*scratch, ginValSep, 'n')
			*pvOut = append(*pvOut, string(*scratch))
		}
		return nil

	case 't':
		if !isRoot {
			*scratch = append((*scratch)[:0], path...)
			*scratch = append(*scratch, ginValSep, 'b', '1')
			*pvOut = append(*pvOut, string(*scratch))
		}
		return nil

	case 'f':
		if !isRoot {
			*scratch = append((*scratch)[:0], path...)
			*scratch = append(*scratch, ginValSep, 'b', '0')
			*pvOut = append(*pvOut, string(*scratch))
		}
		return nil

	default:
		if !isRoot {
			ve, err := ginScanValueEnd(raw, p)
			if err != nil {
				return err
			}
			*scratch = append((*scratch)[:0], path...)
			*scratch = append(*scratch, ginValSep, 'd')
			*scratch = ginAppendCanonicalNumber(*scratch, raw[p:ve])
			*pvOut = append(*pvOut, string(*scratch))
		}
		return nil
	}
}

// --- Zero-alloc bitmap helpers ----------------------------------------------

func (idx *JSONBGinIndex) loadPostingBitmap(post ginSpan, dst []uint64) {
	clear(dst)
	end := post.off + post.len
	for ci := post.off; ci < end; ci++ {
		ch := idx.chunks[ci]
		wordBase := int(ch.hi) * ginBitmapWords
		if wordBase >= len(dst) {
			break
		}
		if ch.kind == ginContainerArray {
			arr := idx.arrArena[ch.off : ch.off+ch.count]
			for _, lo := range arr {
				w := wordBase + int(lo>>6)
				if w < len(dst) {
					dst[w] |= uint64(1) << uint(lo&63)
				}
			}
		} else {
			src := idx.bmpArena[ch.off : ch.off+ginBitmapWords]
			copyLen := len(dst) - wordBase
			if copyLen > ginBitmapWords {
				copyLen = ginBitmapWords
			}
			for w := 0; w < copyLen; w++ {
				dst[wordBase+w] |= src[w]
			}
		}
	}
}

func (idx *JSONBGinIndex) orPostingBitmap(post ginSpan, dst []uint64) {
	end := post.off + post.len
	for ci := post.off; ci < end; ci++ {
		ch := idx.chunks[ci]
		wordBase := int(ch.hi) * ginBitmapWords
		if wordBase >= len(dst) {
			break
		}
		if ch.kind == ginContainerArray {
			arr := idx.arrArena[ch.off : ch.off+ch.count]
			for _, lo := range arr {
				w := wordBase + int(lo>>6)
				if w < len(dst) {
					dst[w] |= uint64(1) << uint(lo&63)
				}
			}
		} else {
			src := idx.bmpArena[ch.off : ch.off+ginBitmapWords]
			copyLen := len(dst) - wordBase
			if copyLen > ginBitmapWords {
				copyLen = ginBitmapWords
			}
			for w := 0; w < copyLen; w++ {
				dst[wordBase+w] |= src[w]
			}
		}
	}
}

func (idx *JSONBGinIndex) intersectPostingBitmap(post ginSpan, dst, tmp []uint64) {
	idx.loadPostingBitmap(post, tmp)
	for w := range dst {
		dst[w] &= tmp[w]
	}
}

func (idx *JSONBGinIndex) materializeIDs(bm []uint64, dst []uint32) []uint32 {
	out := dst[:0]
	limit := idx.docCount
	for w, word := range bm {
		if word == 0 {
			continue
		}
		base := uint32(w << 6)
		for word != 0 {
			tz := uint32(bits.TrailingZeros64(word))
			id := base + tz
			if id < limit {
				out = append(out, id)
			}
			word &= word - 1
		}
	}
	return out
}

func (idx *JSONBGinIndex) keyBytes(sc *JSONBGinScratch, s string) []byte {
	sc.keyBuf = append(sc.keyBuf[:0], s...)
	return sc.keyBuf
}

// EvalExists evaluates PostgreSQL `attrs ? key` (strict: true even when value
// is JSON null; false when key is absent or row is SQL NULL). 0 B/0 warm.
func (idx *JSONBGinIndex) EvalExists(key string, sc *JSONBGinScratch) []uint32 {
	if sc == nil {
		sc = NewJSONBGinScratch(idx.docCount)
	}
	words := len(idx.nullMask)
	cand, _ := sc.ensureWords(words)
	termID, ok := idx.existDict.lookupBytes(idx.keyBytes(sc, key))
	if !ok {
		sc.ids = sc.ids[:0]
		return sc.ids
	}
	idx.loadPostingBitmap(idx.existPost[termID], cand)
	for w := range words {
		cand[w] &^= idx.nullMask[w]
	}
	sc.ids = idx.materializeIDs(cand, sc.ids)
	return sc.ids
}

// EvalNotExists evaluates PostgreSQL `NOT (attrs ? key)` (excludes SQL NULL rows). 0 B/0 warm.
func (idx *JSONBGinIndex) EvalNotExists(key string, sc *JSONBGinScratch) []uint32 {
	if sc == nil {
		sc = NewJSONBGinScratch(idx.docCount)
	}
	words := len(idx.nullMask)
	cand, tmp := sc.ensureWords(words)
	for w := range words {
		cand[w] = ^idx.nullMask[w]
	}
	if termID, ok := idx.existDict.lookupBytes(idx.keyBytes(sc, key)); ok {
		idx.loadPostingBitmap(idx.existPost[termID], tmp)
		for w := range words {
			cand[w] &^= tmp[w]
		}
	}
	sc.ids = idx.materializeIDs(cand, sc.ids)
	return sc.ids
}

// EvalExistsAny evaluates PostgreSQL `attrs ?| ARRAY[keys...]` and text-array `tags && ARRAY[keys...]`. 0 B/0 warm.
func (idx *JSONBGinIndex) EvalExistsAny(keys []string, sc *JSONBGinScratch) []uint32 {
	if sc == nil {
		sc = NewJSONBGinScratch(idx.docCount)
	}
	if len(keys) == 0 {
		sc.ids = sc.ids[:0]
		return sc.ids
	}
	words := len(idx.nullMask)
	cand, _ := sc.ensureWords(words)
	clear(cand)
	for _, k := range keys {
		if termID, ok := idx.existDict.lookupBytes(idx.keyBytes(sc, k)); ok {
			idx.orPostingBitmap(idx.existPost[termID], cand)
		}
	}
	for w := range words {
		cand[w] &^= idx.nullMask[w]
	}
	sc.ids = idx.materializeIDs(cand, sc.ids)
	return sc.ids
}

// EvalExistsAll evaluates PostgreSQL `attrs ?& ARRAY[keys...]` and text-array `tags @> ARRAY[keys...]`. 0 B/0 warm.
func (idx *JSONBGinIndex) EvalExistsAll(keys []string, sc *JSONBGinScratch) []uint32 {
	if sc == nil {
		sc = NewJSONBGinScratch(idx.docCount)
	}
	words := len(idx.nullMask)
	cand, tmp := sc.ensureWords(words)
	if len(keys) == 0 {
		for w := range words {
			cand[w] = ^idx.nullMask[w]
		}
		sc.ids = idx.materializeIDs(cand, sc.ids)
		return sc.ids
	}
	for i, k := range keys {
		termID, ok := idx.existDict.lookupBytes(idx.keyBytes(sc, k))
		if !ok {
			sc.ids = sc.ids[:0]
			return sc.ids
		}
		if i == 0 {
			idx.loadPostingBitmap(idx.existPost[termID], cand)
		} else {
			idx.intersectPostingBitmap(idx.existPost[termID], cand, tmp)
		}
	}
	for w := range words {
		cand[w] &^= idx.nullMask[w]
	}
	sc.ids = idx.materializeIDs(cand, sc.ids)
	return sc.ids
}

// EvalArrayOverlap evaluates PostgreSQL text-array `tags && ARRAY[elems...]`. 0 B/0 warm.
func (idx *JSONBGinIndex) EvalArrayOverlap(elems []string, sc *JSONBGinScratch) []uint32 {
	return idx.EvalExistsAny(elems, sc)
}

// EvalArrayContains evaluates PostgreSQL text-array `tags @> ARRAY[elems...]`. 0 B/0 warm.
func (idx *JSONBGinIndex) EvalArrayContains(elems []string, sc *JSONBGinScratch) []uint32 {
	return idx.EvalExistsAll(elems, sc)
}

// EvalContains evaluates PostgreSQL JSONB containment `attrs @> probeJSON`.
// Uses inverted path-value bitmap intersection for O(1) candidate narrowing and
// verifies candidates with exact recursive JSONB containment semantics.
// Zero allocations warm when probeJSON fits in sc buffers.
func (idx *JSONBGinIndex) EvalContains(probeJSON []byte, sc *JSONBGinScratch) ([]uint32, error) {
	if sc == nil {
		sc = NewJSONBGinScratch(idx.docCount)
	}
	p := ginSkipWS(probeJSON, 0)
	if p >= len(probeJSON) {
		return nil, ErrJSONBGinBadJSON
	}
	words := len(idx.nullMask)
	cand, tmp := sc.ensureWords(words)

	// Extract probe path-value tokens without allocating.
	sc.probeTok = sc.probeTok[:0]
	sc.probeBuf = sc.probeBuf[:0]
	sc.pathBuf = sc.pathBuf[:0]
	if err := ginCollectProbeTokens(probeJSON, true, sc); err != nil {
		return nil, err
	}

	if len(sc.probeTok) == 0 {
		// Empty object {} / empty array [] is contained in every non-NULL matching container.
		for w := range words {
			cand[w] = ^idx.nullMask[w]
		}
	} else {
		for i, sp := range sc.probeTok {
			tok := sc.probeBuf[sp.off : sp.off+sp.len]
			termID, ok := idx.pvDict.lookupBytes(tok)
			if !ok {
				sc.ids = sc.ids[:0]
				return sc.ids, nil
			}
			if i == 0 {
				idx.loadPostingBitmap(idx.pvPost[termID], cand)
			} else {
				idx.intersectPostingBitmap(idx.pvPost[termID], cand, tmp)
			}
		}
		for w := range words {
			cand[w] &^= idx.nullMask[w]
		}
	}

	// Verify surviving candidates with exact JSONB containment semantics.
	sc.ids = sc.ids[:0]
	limit := idx.docCount
	for w, word := range cand {
		if word == 0 {
			continue
		}
		base := uint32(w << 6)
		for word != 0 {
			tz := uint32(bits.TrailingZeros64(word))
			id := base + tz
			if id < limit {
				sp := idx.docSpans[id]
				if jsonbContainsExact(idx.docBytes[sp.off:sp.off+sp.len], probeJSON) {
					sc.ids = append(sc.ids, id)
				}
			}
			word &= word - 1
		}
	}
	return sc.ids, nil
}

func ginCollectProbeTokens(raw []byte, isRoot bool, sc *JSONBGinScratch) error {
	p := ginSkipWS(raw, 0)
	if p >= len(raw) {
		return ErrJSONBGinBadJSON
	}
	switch raw[p] {
	case '{':
		p = ginSkipWS(raw, p+1)
		if p < len(raw) && raw[p] == '}' {
			if !isRoot {
				start := uint32(len(sc.probeBuf))
				sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
				sc.probeBuf = append(sc.probeBuf, ginValSep, 'e')
				sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
			}
			return nil
		}
		for p < len(raw) {
			ke, err := ginScanStringEnd(raw, p)
			if err != nil {
				return err
			}
			prevPath := len(sc.pathBuf)
			if prevPath > 0 {
				sc.pathBuf = append(sc.pathBuf, ginPathSep)
			}
			sc.pathBuf = ginAppendUnescapedString(sc.pathBuf, raw[p:ke])
			p = ginSkipWS(raw, ke)
			if p >= len(raw) || raw[p] != ':' {
				return ErrJSONBGinBadJSON
			}
			vp := ginSkipWS(raw, p+1)
			ve, err := ginScanValueEnd(raw, vp)
			if err != nil {
				return err
			}
			if err := ginCollectProbeTokens(raw[vp:ve], false, sc); err != nil {
				return err
			}
			sc.pathBuf = sc.pathBuf[:prevPath]
			p = ginSkipWS(raw, ve)
			if p < len(raw) && raw[p] == ',' {
				p = ginSkipWS(raw, p+1)
				continue
			}
			if p < len(raw) && raw[p] == '}' {
				return nil
			}
			return ErrJSONBGinBadJSON
		}
		return ErrJSONBGinBadJSON
	case '[':
		p = ginSkipWS(raw, p+1)
		if p < len(raw) && raw[p] == ']' {
			if !isRoot {
				start := uint32(len(sc.probeBuf))
				sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
				sc.probeBuf = append(sc.probeBuf, ginValSep, 'a')
				sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
			}
			return nil
		}
		for p < len(raw) {
			ve, err := ginScanValueEnd(raw, p)
			if err != nil {
				return err
			}
			if err := ginCollectProbeTokens(raw[p:ve], false, sc); err != nil {
				return err
			}
			p = ginSkipWS(raw, ve)
			if p < len(raw) && raw[p] == ',' {
				p = ginSkipWS(raw, p+1)
				continue
			}
			if p < len(raw) && raw[p] == ']' {
				return nil
			}
			return ErrJSONBGinBadJSON
		}
		return ErrJSONBGinBadJSON
	case '"':
		if !isRoot {
			start := uint32(len(sc.probeBuf))
			sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
			sc.probeBuf = append(sc.probeBuf, ginValSep, 's')
			sc.probeBuf = ginAppendUnescapedString(sc.probeBuf, raw[p:])
			sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
		}
		return nil
	case 'n':
		if !isRoot {
			start := uint32(len(sc.probeBuf))
			sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
			sc.probeBuf = append(sc.probeBuf, ginValSep, 'n')
			sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
		}
		return nil
	case 't':
		if !isRoot {
			start := uint32(len(sc.probeBuf))
			sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
			sc.probeBuf = append(sc.probeBuf, ginValSep, 'b', '1')
			sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
		}
		return nil
	case 'f':
		if !isRoot {
			start := uint32(len(sc.probeBuf))
			sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
			sc.probeBuf = append(sc.probeBuf, ginValSep, 'b', '0')
			sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
		}
		return nil
	default:
		if !isRoot {
			ve, err := ginScanValueEnd(raw, p)
			if err != nil {
				return err
			}
			start := uint32(len(sc.probeBuf))
			sc.probeBuf = append(sc.probeBuf, sc.pathBuf...)
			sc.probeBuf = append(sc.probeBuf, ginValSep, 'd')
			sc.probeBuf = ginAppendCanonicalNumber(sc.probeBuf, raw[p:ve])
			sc.probeTok = append(sc.probeTok, ginSpan{off: start, len: uint32(len(sc.probeBuf)) - start})
		}
		return nil
	}
}

// ExtractTextInto evaluates PostgreSQL `attrs ->> key` without allocating:
// returns (dst, false) when doc is SQL NULL, key is absent, or value is JSON null.
func (idx *JSONBGinIndex) ExtractTextInto(docID uint32, key string, dst []byte) ([]byte, bool) {
	if docID >= idx.docCount || (idx.nullMask[docID>>6]>>(docID&63))&1 != 0 {
		return dst[:0], false
	}
	sp := idx.docSpans[docID]
	raw := idx.docBytes[sp.off : sp.off+sp.len]
	p := ginSkipWS(raw, 0)
	if p >= len(raw) || raw[p] != '{' {
		return dst[:0], false
	}
	p = ginSkipWS(raw, p+1)
	if p >= len(raw) || raw[p] == '}' {
		return dst[:0], false
	}
	out := dst[:0]
	var keyTmp [128]byte
	for p < len(raw) {
		ke, err := ginScanStringEnd(raw, p)
		if err != nil {
			return out, false
		}
		k := ginAppendUnescapedString(keyTmp[:0], raw[p:ke])
		p = ginSkipWS(raw, ke)
		if p >= len(raw) || raw[p] != ':' {
			return out, false
		}
		vp := ginSkipWS(raw, p+1)
		ve, err := ginScanValueEnd(raw, vp)
		if err != nil {
			return out, false
		}
		if len(k) == len(key) && string(k) == key {
			val := raw[vp:ve]
			if len(val) == 0 || val[0] == 'n' {
				return out, false // JSON null -> SQL NULL
			}
			if val[0] == '"' {
				return ginAppendUnescapedString(out, val), true
			}
			return append(out, val...), true
		}
		p = ginSkipWS(raw, ve)
		if p < len(raw) && raw[p] == ',' {
			p = ginSkipWS(raw, p+1)
			continue
		}
		return out, false
	}
	return out, false
}

// jsonbContainsExact implements exact PostgreSQL JSONB `@>` containment over
// raw JSON bytes without allocating maps or interface values on simple cases.
func jsonbContainsExact(docRaw, probeRaw []byte) bool {
	dp := ginSkipWS(docRaw, 0)
	pp := ginSkipWS(probeRaw, 0)
	if dp >= len(docRaw) || pp >= len(probeRaw) {
		return false
	}
	switch probeRaw[pp] {
	case '{':
		if docRaw[dp] != '{' {
			return false
		}
		return jsonbObjectContains(docRaw[dp:], probeRaw[pp:])
	case '[':
		if docRaw[dp] != '[' {
			return false
		}
		return jsonbArrayContains(docRaw[dp:], probeRaw[pp:])
	case '"':
		if docRaw[dp] != '"' {
			return false
		}
		var a, b [128]byte
		da := ginAppendUnescapedString(a[:0], docRaw[dp:])
		pb := ginAppendUnescapedString(b[:0], probeRaw[pp:])
		return bytes.Equal(da, pb)
	case 't', 'f', 'n':
		de, err := ginScanValueEnd(docRaw, dp)
		if err != nil {
			return false
		}
		pe, err := ginScanValueEnd(probeRaw, pp)
		if err != nil {
			return false
		}
		return bytes.Equal(docRaw[dp:de], probeRaw[pp:pe])
	default:
		if docRaw[dp] == '"' || docRaw[dp] == '{' || docRaw[dp] == '[' ||
			docRaw[dp] == 't' || docRaw[dp] == 'f' || docRaw[dp] == 'n' {
			return false
		}
		de, err := ginScanValueEnd(docRaw, dp)
		if err != nil {
			return false
		}
		pe, err := ginScanValueEnd(probeRaw, pp)
		if err != nil {
			return false
		}
		var a, b [64]byte
		da := ginAppendCanonicalNumber(a[:0], docRaw[dp:de])
		pb := ginAppendCanonicalNumber(b[:0], probeRaw[pp:pe])
		return bytes.Equal(da, pb)
	}
}

func jsonbObjectContains(docObj, probeObj []byte) bool {
	p := ginSkipWS(probeObj, 1)
	if p >= len(probeObj) || probeObj[p] == '}' {
		return true // empty object contained in every object
	}
	var pkBuf, dkBuf [128]byte
	for p < len(probeObj) {
		pke, err := ginScanStringEnd(probeObj, p)
		if err != nil {
			return false
		}
		pk := ginAppendUnescapedString(pkBuf[:0], probeObj[p:pke])
		p = ginSkipWS(probeObj, pke)
		if p >= len(probeObj) || probeObj[p] != ':' {
			return false
		}
		pvp := ginSkipWS(probeObj, p+1)
		pve, err := ginScanValueEnd(probeObj, pvp)
		if err != nil {
			return false
		}
		// Find matching key inside docObj.
		found := false
		dp := ginSkipWS(docObj, 1)
		for dp < len(docObj) && docObj[dp] != '}' {
			dke, err := ginScanStringEnd(docObj, dp)
			if err != nil {
				return false
			}
			dk := ginAppendUnescapedString(dkBuf[:0], docObj[dp:dke])
			dp = ginSkipWS(docObj, dke)
			if dp >= len(docObj) || docObj[dp] != ':' {
				return false
			}
			dvp := ginSkipWS(docObj, dp+1)
			dve, err := ginScanValueEnd(docObj, dvp)
			if err != nil {
				return false
			}
			if bytes.Equal(dk, pk) {
				if !jsonbContainsExact(docObj[dvp:dve], probeObj[pvp:pve]) {
					return false
				}
				found = true
				break
			}
			dp = ginSkipWS(docObj, dve)
			if dp < len(docObj) && docObj[dp] == ',' {
				dp = ginSkipWS(docObj, dp+1)
				continue
			}
			break
		}
		if !found {
			return false
		}
		p = ginSkipWS(probeObj, pve)
		if p < len(probeObj) && probeObj[p] == ',' {
			p = ginSkipWS(probeObj, p+1)
			continue
		}
		return p < len(probeObj) && probeObj[p] == '}'
	}
	return false
}

func jsonbArrayContains(docArr, probeArr []byte) bool {
	p := ginSkipWS(probeArr, 1)
	if p >= len(probeArr) || probeArr[p] == ']' {
		return true // empty array contained in every array
	}
	for p < len(probeArr) {
		pve, err := ginScanValueEnd(probeArr, p)
		if err != nil {
			return false
		}
		matched := false
		dp := ginSkipWS(docArr, 1)
		for dp < len(docArr) && docArr[dp] != ']' {
			dve, err := ginScanValueEnd(docArr, dp)
			if err != nil {
				return false
			}
			if jsonbContainsExact(docArr[dp:dve], probeArr[p:pve]) {
				matched = true
				break
			}
			dp = ginSkipWS(docArr, dve)
			if dp < len(docArr) && docArr[dp] == ',' {
				dp = ginSkipWS(docArr, dp+1)
				continue
			}
			break
		}
		if !matched {
			return false
		}
		p = ginSkipWS(probeArr, pve)
		if p < len(probeArr) && probeArr[p] == ',' {
			p = ginSkipWS(probeArr, p+1)
			continue
		}
		return p < len(probeArr) && probeArr[p] == ']'
	}
	return false
}

// --- Serialization with Castagnoli CRC32C & strict fail-closed validation ---

// MarshalAppend serializes idx into a self-contained, CRC32C-verified binary
// image appended to dst (zero unsafe).
func (idx *JSONBGinIndex) MarshalAppend(dst []byte) []byte {
	var body []byte
	appendU64Slice := func(s []uint64) {
		for _, v := range s {
			body = binary.LittleEndian.AppendUint64(body, v)
		}
	}
	appendSpans := func(s []ginSpan) {
		for _, sp := range s {
			body = binary.LittleEndian.AppendUint32(body, sp.off)
			body = binary.LittleEndian.AppendUint32(body, sp.len)
		}
	}
	appendU64Slice(idx.nullMask)
	appendSpans(idx.docSpans)
	body = append(body, idx.docBytes...)
	appendSpans(idx.existDict.spans)
	body = append(body, idx.existDict.bytes...)
	appendSpans(idx.pvDict.spans)
	body = append(body, idx.pvDict.bytes...)
	appendSpans(idx.existPost)
	appendSpans(idx.pvPost)
	for _, ch := range idx.chunks {
		body = binary.LittleEndian.AppendUint16(body, ch.hi)
		body = append(body, ch.kind, 0)
		body = binary.LittleEndian.AppendUint32(body, ch.count)
		body = binary.LittleEndian.AppendUint32(body, ch.off)
		body = binary.LittleEndian.AppendUint32(body, 0)
	}
	for _, v := range idx.arrArena {
		body = binary.LittleEndian.AppendUint16(body, v)
	}
	appendU64Slice(idx.bmpArena)

	start := len(dst)
	total := ginHdrLen + len(body) + ginTrailerLen
	dst = slices.Grow(dst, total)[:start+total]
	hdr := dst[start : start+ginHdrLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = ginMagic0, ginMagic1, ginMagic2, ginMagic3
	hdr[4] = ginVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], 0)
	binary.LittleEndian.PutUint32(hdr[8:12], idx.docCount)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(idx.docBytes)))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(idx.existDict.spans)))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(idx.existDict.bytes)))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(idx.pvDict.spans)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(len(idx.pvDict.bytes)))
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(len(idx.chunks)))
	binary.LittleEndian.PutUint32(hdr[36:40], uint32(len(idx.arrArena)))
	binary.LittleEndian.PutUint32(hdr[40:44], uint32(len(idx.bmpArena)))
	binary.LittleEndian.PutUint32(hdr[44:48], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[48:52], 0)
	binary.LittleEndian.PutUint32(hdr[ginHdrCRCOff:ginHdrLen], crc32.Checksum(hdr[:ginHdrCRCOff], ginCRCTable))
	copy(dst[start+ginHdrLen:], body)
	trailerOff := start + ginHdrLen + len(body)
	binary.LittleEndian.PutUint32(dst[trailerOff:], crc32.Checksum(dst[start:trailerOff], ginCRCTable))
	return dst
}

// OpenJSONBGinIndex validates CRC32C, bounds, and container invariants and
// returns a ready-to-query JSONBGinIndex. Fails closed on any corruption.
func OpenJSONBGinIndex(raw []byte) (*JSONBGinIndex, error) {
	if len(raw) < ginHdrLen+ginTrailerLen {
		return nil, ErrJSONBGinTruncated
	}
	if raw[0] != ginMagic0 || raw[1] != ginMagic1 || raw[2] != ginMagic2 || raw[3] != ginMagic3 || raw[4] != ginVersion || raw[5] != 0 {
		return nil, ErrJSONBGinCorrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(raw[ginHdrCRCOff:ginHdrLen])
	if crc32.Checksum(raw[:ginHdrCRCOff], ginCRCTable) != wantHdrCRC {
		return nil, ErrJSONBGinBadCRC
	}
	docCount := binary.LittleEndian.Uint32(raw[8:12])
	docByteLen := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	existTerms := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	existByteLen := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	pvTerms := uint64(binary.LittleEndian.Uint32(raw[24:28]))
	pvByteLen := uint64(binary.LittleEndian.Uint32(raw[28:32]))
	chunkCount := uint64(binary.LittleEndian.Uint32(raw[32:36]))
	arrCount := uint64(binary.LittleEndian.Uint32(raw[36:40]))
	bmpCount := uint64(binary.LittleEndian.Uint32(raw[40:44]))
	bodyLen := uint64(binary.LittleEndian.Uint32(raw[44:48]))

	totalU64 := uint64(ginHdrLen) + bodyLen + uint64(ginTrailerLen)
	if totalU64 != uint64(len(raw)) {
		return nil, ErrJSONBGinTruncated
	}
	wantFrameCRC := binary.LittleEndian.Uint32(raw[len(raw)-ginTrailerLen:])
	if crc32.Checksum(raw[:len(raw)-ginTrailerLen], ginCRCTable) != wantFrameCRC {
		return nil, ErrJSONBGinBadCRC
	}

	nullWords := (uint64(docCount) + 63) >> 6
	need := nullWords*8 +
		uint64(docCount)*8 + docByteLen +
		existTerms*8 + existByteLen +
		pvTerms*8 + pvByteLen +
		existTerms*8 + pvTerms*8 +
		chunkCount*16 + arrCount*2 + bmpCount*8
	if need != bodyLen {
		return nil, ErrJSONBGinCorrupt
	}

	body := raw[ginHdrLen : ginHdrLen+int(bodyLen)]
	pos := 0
	readU64Slice := func(n uint64) []uint64 {
		out := make([]uint64, n)
		for i := range out {
			out[i] = binary.LittleEndian.Uint64(body[pos : pos+8])
			pos += 8
		}
		return out
	}
	readSpans := func(n uint64) []ginSpan {
		out := make([]ginSpan, n)
		for i := range out {
			out[i] = ginSpan{
				off: binary.LittleEndian.Uint32(body[pos : pos+4]),
				len: binary.LittleEndian.Uint32(body[pos+4 : pos+8]),
			}
			pos += 8
		}
		return out
	}
	idx := &JSONBGinIndex{docCount: docCount}
	idx.nullMask = readU64Slice(nullWords)
	idx.docSpans = readSpans(uint64(docCount))
	idx.docBytes = make([]byte, docByteLen)
	copy(idx.docBytes, body[pos:pos+int(docByteLen)])
	pos += int(docByteLen)
	for _, sp := range idx.docSpans {
		if uint64(sp.off)+uint64(sp.len) > docByteLen {
			return nil, ErrJSONBGinCorrupt
		}
	}

	idx.existDict.spans = readSpans(existTerms)
	idx.existDict.bytes = make([]byte, existByteLen)
	copy(idx.existDict.bytes, body[pos:pos+int(existByteLen)])
	pos += int(existByteLen)
	idx.existDict.rebuildHash()

	idx.pvDict.spans = readSpans(pvTerms)
	idx.pvDict.bytes = make([]byte, pvByteLen)
	copy(idx.pvDict.bytes, body[pos:pos+int(pvByteLen)])
	pos += int(pvByteLen)
	idx.pvDict.rebuildHash()

	idx.existPost = readSpans(existTerms)
	idx.pvPost = readSpans(pvTerms)
	for _, sp := range idx.existPost {
		if uint64(sp.off)+uint64(sp.len) > chunkCount {
			return nil, ErrJSONBGinCorrupt
		}
	}
	for _, sp := range idx.pvPost {
		if uint64(sp.off)+uint64(sp.len) > chunkCount {
			return nil, ErrJSONBGinCorrupt
		}
	}

	idx.chunks = make([]ginChunkDesc, chunkCount)
	for i := range idx.chunks {
		hi := binary.LittleEndian.Uint16(body[pos : pos+2])
		kind := body[pos+2]
		cnt := binary.LittleEndian.Uint32(body[pos+4 : pos+8])
		off := binary.LittleEndian.Uint32(body[pos+8 : pos+12])
		pos += 16
		if kind == ginContainerArray {
			if uint64(off)+uint64(cnt) > arrCount {
				return nil, ErrJSONBGinCorrupt
			}
		} else if kind == ginContainerBitmap {
			if uint64(off)+uint64(ginBitmapWords) > bmpCount {
				return nil, ErrJSONBGinCorrupt
			}
		} else {
			return nil, ErrJSONBGinCorrupt
		}
		idx.chunks[i] = ginChunkDesc{hi: hi, kind: kind, count: cnt, off: off}
	}

	idx.arrArena = make([]uint16, arrCount)
	for i := range idx.arrArena {
		idx.arrArena[i] = binary.LittleEndian.Uint16(body[pos : pos+2])
		pos += 2
	}
	idx.bmpArena = readU64Slice(bmpCount)
	return idx, nil
}
