package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"unsafe"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/scanner"
)

// The stored logical value of every document is its vibejson canonical form:
// object members stably sorted by the UTF-8 bytes of their *decoded* key,
// duplicate members retained in original relative order, arrays in order, no
// interstitial whitespace, string escapes normalized to the one spelling
// vibejson's Value.AppendJSON emits, number spellings preserved verbatim.
//
// Canonicalization lives at the storage boundary, not in the tape builder: the
// tape keeps reflecting the document as given, and the leaf encoder renders
// the canonical spelling from an already-validated tape. These primitives use
// the exported tape surface (Index, IndexEntry, Node) because vibejson is an
// external dependency. The escape normalizer below is a byte-exact mirror of vibejson's
// appendJSONStringBytes, and the differential tests in
// unified_canonical_form_test.go pin the two implementations against each other.
//
// Key collation is total because admission validation already rejects the
// only ambiguous inputs: vibejson's validator refuses unpaired surrogate
// escapes (vibejson/validate.go, validateUnicodeEscape: "missing low
// surrogate" / "unexpected low surrogate") and invalid raw UTF-8 ("invalid
// UTF-8 in string"), so every admitted key decodes to exactly one valid
// UTF-8 byte string and decoded-byte order is a total, stable order.

// CanonicalWorkspace holds the reusable scratch a canonical render or check
// needs so that steady-state calls allocate nothing: member references for
// per-object sorting, an auxiliary buffer for the stable merge, and one byte
// scratch for decoded key/string spellings. Scratch is segmented by
// recursion frame (each frame truncates back to its own base on return), so
// one workspace serves arbitrarily nested documents.
type CanonicalWorkspace struct {
	members []canonicalMember
	aux     []canonicalMember
	scratch []byte
}

// NewCanonicalWorkspace returns a workspace with fixed retained capacities.
// Callers that admit work through a bounded scratch lane can size it once and
// avoid input-dependent growth on the hot path.
func NewCanonicalWorkspace(memberCapacity, scratchCapacity int) CanonicalWorkspace {
	return CanonicalWorkspace{
		members: make([]canonicalMember, 0, memberCapacity),
		aux:     make([]canonicalMember, 0, memberCapacity),
		scratch: make([]byte, 0, scratchCapacity),
	}
}

// CapacityBytes reports the retained backing storage owned by the workspace.
func (w *CanonicalWorkspace) CapacityBytes() uint64 {
	if w == nil {
		return 0
	}
	return uint64(cap(w.members)+cap(w.aux))*uint64(unsafe.Sizeof(canonicalMember{})) +
		uint64(cap(w.scratch))
}

// canonicalMember is one object member reference during a canonical render:
// the key's tape entry index plus the location of its decoded spelling. A
// negative scratchOff means the key was unescaped and its decoded bytes
// alias the source between the key span's quotes; otherwise they live in the
// workspace scratch at [scratchOff, scratchOff+length). Offsets rather than
// slices survive scratch reallocation during nested decodes.
type canonicalMember struct {
	keyEntry   int32
	scratchOff int32
	length     int32
}

// AppendCanonicalIndexed appends the canonical spelling of the
// document behind index to dst and returns the extended slice. index must be
// a tape built by vibejson over validated input; dst's writable capacity
// must not overlap index.Src. The render is a deterministic pure function of
// the tape and allocates nothing once ws has warmed to the document's shape.
func AppendCanonicalIndexed(dst []byte, index vibejson.Index, ws *CanonicalWorkspace) ([]byte, error) {
	if len(index.Entries) == 0 || len(index.Src) == 0 {
		return dst, fmt.Errorf("%w: canonical render of empty tape", ErrInvalidWrite)
	}
	return appendCanonicalEntry(dst, index.Src, index.Entries, 0, ws, nil, true), nil
}

// CanonicalSpanIndex is an opaque, borrowed certificate tying one validated
// canonical document to its ordered scalar-hole spans. The value and span
// storage remain owned by the caller and must not change while the certificate
// is in use.
//
// Keeping the fields private matters: consumers may trust that a non-zero
// certificate came either from a canonical tape check or directly from the
// canonical renderer, rather than accepting independently supplied offsets.
type CanonicalSpanIndex struct {
	canonical []byte
	spans     []UnifiedTokenSpan
	valid     bool
}

// Bytes returns the canonical document certified by c. The returned bytes are
// borrowed from the source tape or render destination.
func (c CanonicalSpanIndex) Bytes() []byte {
	return c.canonical
}

// CanonicalSpanIndexOf returns a scalar-span certificate when index already
// names a canonical document. spanStorage is fixed caller scratch; capacity
// for every tape entry is a conservative allocation-free bound on the number
// of scalar holes. Insufficient scratch or non-canonical input returns false.
func CanonicalSpanIndexOf(
	index vibejson.Index,
	ws *CanonicalWorkspace,
	spanStorage []UnifiedTokenSpan,
) (CanonicalSpanIndex, bool) {
	if len(index.Entries) == 0 || len(index.Src) == 0 || ws == nil ||
		cap(spanStorage) < len(index.Entries) || !indexIsCanonicalValidatedTape(index, ws) {
		return CanonicalSpanIndex{}, false
	}
	spans := appendHoleSpans(spanStorage[:0], index)
	return CanonicalSpanIndex{
		canonical: index.Src,
		spans:     spans,
		valid:     true,
	}, true
}

type canonicalSpanTracker struct {
	base  int
	spans []UnifiedTokenSpan
}

// AppendCanonicalIndexedSpans renders index and simultaneously returns the
// scalar-hole certificate for the appended document. This avoids reparsing
// the canonical output. As with CanonicalSpanIndexOf, spanStorage needs room
// for len(index.Entries) entries; the conservative preflight keeps bounded
// callers allocation-free and fails closed on insufficient scratch.
func AppendCanonicalIndexedSpans(
	dst []byte,
	index vibejson.Index,
	ws *CanonicalWorkspace,
	spanStorage []UnifiedTokenSpan,
) ([]byte, CanonicalSpanIndex, error) {
	if len(index.Entries) == 0 || len(index.Src) == 0 || ws == nil {
		return dst, CanonicalSpanIndex{}, fmt.Errorf(
			"%w: canonical render of empty tape", ErrInvalidWrite,
		)
	}
	if cap(spanStorage) < len(index.Entries) {
		return dst, CanonicalSpanIndex{}, document.ErrIndexFull
	}
	base := len(dst)
	tracker := canonicalSpanTracker{
		base:  base,
		spans: spanStorage[:0],
	}
	dst = appendCanonicalEntry(
		dst, index.Src, index.Entries, 0, ws, &tracker, true,
	)
	return dst, CanonicalSpanIndex{
		canonical: dst[base:],
		spans:     tracker.spans,
		valid:     true,
	}, nil
}

// appendCanonicalEntry renders the value at tape entry i. Navigation follows
// the two tape rules (first child at header+1, next sibling at
// value+value.Next); a key's own Next word is never read because the
// key-hash enrichment may have repurposed it.
func appendCanonicalEntry(
	dst, src []byte,
	entries []vibejson.IndexEntry,
	i int,
	ws *CanonicalWorkspace,
	tracker *canonicalSpanTracker,
	validatedUTF8 bool,
) []byte {
	e := &entries[i]
	start := len(dst)
	switch e.Kind() {
	case document.String:
		dst = appendCanonicalTapeString(dst, src, entries, i, ws, validatedUTF8)
	case document.Number, document.Bool, document.Null:
		// Number spellings are preserved verbatim; true/false/null
		// have exactly one grammatical spelling each, so the source span is
		// the canonical spelling by construction.
		dst = append(dst, src[e.Start:e.End]...)
	case document.Array:
		count := int(e.Count())
		if count == 0 {
			// Empty containers are scalar leaves with pinned spellings; the
			// source span may carry interior whitespace, so emit
			// the literal rather than the span.
			dst = append(dst, '[', ']')
			break
		}
		dst = append(dst, '[')
		child := i + 1
		for m := 0; m < count; m++ {
			if m > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonicalEntry(
				dst, src, entries, child, ws, tracker, validatedUTF8,
			)
			child += int(entries[child].Next)
		}
		dst = append(dst, ']')
	case document.Object:
		dst = appendCanonicalObject(dst, src, entries, i, ws, tracker, validatedUTF8)
	default:
		// Unreachable for a tape built over validated input; render nothing
		// rather than invent bytes.
		return dst
	}
	if tracker != nil && e.Flags()&document.TapeFlagKey == 0 && e.Next == 1 {
		tracker.spans = append(tracker.spans, UnifiedTokenSpan{
			Start: uint32(start - tracker.base),
			End:   uint32(len(dst) - tracker.base),
		})
	}
	return dst
}

// appendCanonicalObject renders one object with members stably sorted by
// decoded key bytes. Member references are collected into the shared
// workspace slice segmented by a frame base, so nested objects reuse one
// backing array; the frame truncates its segment (and its scratch decodes)
// on return.
func appendCanonicalObject(
	dst, src []byte,
	entries []vibejson.IndexEntry,
	i int,
	ws *CanonicalWorkspace,
	tracker *canonicalSpanTracker,
	validatedUTF8 bool,
) []byte {
	e := &entries[i]
	count := int(e.Count())
	if count == 0 {
		return append(dst, '{', '}')
	}
	memberBase := len(ws.members)
	scratchBase := len(ws.scratch)
	key := i + 1
	sorted := true
	for m := 0; m < count; m++ {
		ke := &entries[key]
		ref := canonicalMember{keyEntry: int32(key)}
		if ke.Flags()&document.TapeFlagEscaped == 0 {
			// Unescaped key: the decoded spelling is the raw content between
			// the quotes, aliased from the source without copying.
			ref.scratchOff = -1
			ref.length = int32(ke.End - ke.Start - 2)
		} else {
			// Escaped key: decode once into workspace scratch; the sort and
			// any re-encode both read this one decoded spelling.
			off := len(ws.scratch)
			node := vibejson.Node{Src: &src[0], Entry: ke}
			ws.scratch, _ = node.AppendText(ws.scratch)
			ref.scratchOff = int32(off)
			ref.length = int32(len(ws.scratch) - off)
		}
		if sorted && m > 0 {
			prev := ws.members[len(ws.members)-1]
			if canonicalKeyCompare(src, entries, ws, prev, ref) > 0 {
				sorted = false
			}
		}
		ws.members = append(ws.members, ref)
		key += 1 + int(entries[key+1].Next)
	}
	if !sorted {
		// Stable sort so duplicate keys keep their original relative order:
		// the canonical form is a pure function of the member *sequence*,
		// and {"a":1,"a":2} and {"a":2,"a":1} stay distinct documents.
		// Already-sorted input skips this
		// entirely via the sortedness scan above.
		canonicalStableSortMembers(src, entries, ws, memberBase)
	}
	dst = append(dst, '{')
	for m := 0; m < count; m++ {
		if m > 0 {
			dst = append(dst, ',')
		}
		ref := ws.members[memberBase+m]
		dst = appendCanonicalKeyString(dst, src, entries, ws, ref, validatedUTF8)
		dst = append(dst, ':')
		dst = appendCanonicalEntry(
			dst, src, entries, int(ref.keyEntry)+1, ws, tracker, validatedUTF8,
		)
	}
	dst = append(dst, '}')
	ws.members = ws.members[:memberBase]
	ws.scratch = ws.scratch[:scratchBase]
	return dst
}

// canonicalKeyBytes resolves a member's decoded key spelling, either aliased
// from the source (unescaped keys) or from the workspace scratch (escaped
// keys, decoded at collection time).
func canonicalKeyBytes(src []byte, entries []vibejson.IndexEntry, ws *CanonicalWorkspace, m canonicalMember) []byte {
	if m.scratchOff < 0 {
		start := entries[m.keyEntry].Start + 1
		return src[start : start+uint32(m.length)]
	}
	return ws.scratch[m.scratchOff : m.scratchOff+m.length]
}

// canonicalKeyCompare orders two members by decoded key bytes. Equal keys
// compare 0; the stable sort preserves their insertion order, never this
// function.
func canonicalKeyCompare(src []byte, entries []vibejson.IndexEntry, ws *CanonicalWorkspace, a, b canonicalMember) int {
	return bytes.Compare(
		canonicalKeyBytes(src, entries, ws, a),
		canonicalKeyBytes(src, entries, ws, b),
	)
}

// canonicalStableSortMembers stably sorts ws.members[base:] by decoded key.
// Small segments use binary insertion sort; larger ones a bottom-up merge
// through the workspace aux buffer, so no call allocates at steady state.
// Both are stable because duplicate keys retain their insertion order.
func canonicalStableSortMembers(src []byte, entries []vibejson.IndexEntry, ws *CanonicalWorkspace, base int) {
	seg := ws.members[base:]
	if len(seg) <= 24 {
		insertionSortMembers(src, entries, ws, seg)
		return
	}
	// Bottom-up merge: sort runs of 24 by insertion, then merge doubling run
	// widths through aux. Stability holds because merges take from the left
	// run on ties.
	for lo := 0; lo < len(seg); lo += 24 {
		hi := lo + 24
		if hi > len(seg) {
			hi = len(seg)
		}
		insertionSortMembers(src, entries, ws, seg[lo:hi])
	}
	if cap(ws.aux) < len(seg) {
		ws.aux = make([]canonicalMember, len(seg))
	}
	aux := ws.aux[:len(seg)]
	for width := 24; width < len(seg); width *= 2 {
		for lo := 0; lo < len(seg)-width; lo += 2 * width {
			mid := lo + width
			hi := lo + 2*width
			if hi > len(seg) {
				hi = len(seg)
			}
			mergeMembers(src, entries, ws, seg[lo:hi], mid-lo, aux)
		}
	}
}

func insertionSortMembers(src []byte, entries []vibejson.IndexEntry, ws *CanonicalWorkspace, seg []canonicalMember) {
	for i := 1; i < len(seg); i++ {
		m := seg[i]
		j := i
		for j > 0 && canonicalKeyCompare(src, entries, ws, seg[j-1], m) > 0 {
			seg[j] = seg[j-1]
			j--
		}
		seg[j] = m
	}
}

func mergeMembers(src []byte, entries []vibejson.IndexEntry, ws *CanonicalWorkspace, seg []canonicalMember, mid int, aux []canonicalMember) {
	aux = aux[:copy(aux[:mid], seg[:mid])]
	i, j, k := 0, mid, 0
	for i < len(aux) && j < len(seg) {
		// <= keeps the left run's element on ties: stability.
		if canonicalKeyCompare(src, entries, ws, aux[i], seg[j]) <= 0 {
			seg[k] = aux[i]
			i++
		} else {
			seg[k] = seg[j]
			j++
		}
		k++
	}
	for i < len(aux) {
		seg[k] = aux[i]
		i++
		k++
	}
}

// appendCanonicalKeyString appends the canonical quoted spelling of a member
// key, reusing the decoded bytes the collection pass produced. If the raw
// spelling is already canonical it is copied verbatim;
// otherwise the decoded spelling is re-encoded.
func appendCanonicalKeyString(dst, src []byte, entries []vibejson.IndexEntry, ws *CanonicalWorkspace, m canonicalMember, validatedUTF8 bool) []byte {
	ke := &entries[m.keyEntry]
	raw := src[ke.Start:ke.End]
	// An unescaped string is canonical unless it contains a raw U+2028 or
	// U+2029, which the encoder escapes for JSON/JavaScript compatibility.
	escaped := ke.Flags()&document.TapeFlagEscaped != 0
	if !escaped {
		text := raw[1 : len(raw)-1]
		if validatedUTF8 && !hasRawJSONLineSeparator(text) ||
			!validatedUTF8 && scanner.ValidUTF8NoLineSeparator(text) {
			return append(dst, raw...)
		}
	} else if rawQuotedStringIsCanonical(raw) {
		return append(dst, raw...)
	}
	return appendCanonicalQuoted(dst, canonicalKeyBytes(src, entries, ws, m))
}

// appendCanonicalTapeString appends the canonical quoted spelling of a
// string value entry. Already-canonical raw spellings (the overwhelmingly
// common case in engine-generated input) are copied verbatim; everything
// else is decoded into frame scratch and re-encoded.
func appendCanonicalTapeString(dst, src []byte, entries []vibejson.IndexEntry, i int, ws *CanonicalWorkspace, validatedUTF8 bool) []byte {
	e := &entries[i]
	raw := src[e.Start:e.End]
	// Same fast path as appendCanonicalKeyString: an unescaped string still
	// needs a line-separator check before it can be copied verbatim.
	escaped := e.Flags()&document.TapeFlagEscaped != 0
	if !escaped {
		text := raw[1 : len(raw)-1]
		if validatedUTF8 && !hasRawJSONLineSeparator(text) ||
			!validatedUTF8 && scanner.ValidUTF8NoLineSeparator(text) {
			return append(dst, raw...)
		}
	} else if rawQuotedStringIsCanonical(raw) {
		return append(dst, raw...)
	}
	scratchBase := len(ws.scratch)
	node := vibejson.Node{Src: &src[0], Entry: e}
	ws.scratch, _ = node.AppendText(ws.scratch)
	dst = appendCanonicalQuoted(dst, ws.scratch[scratchBase:])
	ws.scratch = ws.scratch[:scratchBase]
	return dst
}

// appendCanonicalQuoted appends text as a quoted, canonically escaped JSON
// string. This is a byte-exact mirror of vibejson's appendJSONStringBytes:
// short escapes for the named controls, lowercase \u00xx for the rest of C0,
// quote and backslash escaped, solidus raw, and U+2028/U+2029 escaped for
// JSON/JavaScript compatibility. Text is valid UTF-8 by admission, so the
// replacement-rune branch
// of the original is unreachable here and deliberately omitted — the
// differential tests would catch any drift.
const (
	swarLSB = 0x0101010101010101
	swarMSB = 0x8080808080808080
)

func swarLoadUint64(b []byte) uint64 {
	return binary.LittleEndian.Uint64(b)
}

func swarHasByteASCII(w uint64, b byte) bool {
	x := w ^ (uint64(b) * swarLSB)
	return ((x - swarLSB) &^ x & swarMSB) != 0
}

func swarAllPlainQuotedASCII(w uint64) bool {
	return swarFirstNonPlainQuotedASCII(w) == 0
}

// swarFirstNonPlainQuotedASCII returns a non-zero mask whose lowest set MSB
// identifies the exact first byte in little-endian w that is >= 0x80, < 0x20,
// '"', or '\\'. Higher lanes may contain borrow-induced bits from an earlier
// matching lane, so callers must inspect only bits.TrailingZeros64(mask)>>3.
func swarFirstNonPlainQuotedASCII(w uint64) uint64 {
	x := w ^ ('"' * swarLSB)
	y := w ^ ('\\' * swarLSB)
	return (w |
		((w - 0x20*swarLSB) &^ w) |
		((x - swarLSB) &^ x) |
		((y - swarLSB) &^ y)) & swarMSB
}

func appendCanonicalQuoted(dst, text []byte) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(text); {
		for i+8 <= len(text) && swarAllPlainQuotedASCII(swarLoadUint64(text[i:])) {
			i += 8
		}
		if i >= len(text) {
			break
		}
		c := text[i]
		if c >= 0x80 {
			if c == 0xe2 && i+2 < len(text) && text[i+1] == 0x80 &&
				(text[i+2] == 0xa8 || text[i+2] == 0xa9) {
				dst = append(dst, text[start:i]...)
				dst = append(dst, '\\', 'u', '2', '0', '2', hex[text[i+2]&0xf])
				i += 3
				start = i
				continue
			}
			// Every other valid multi-byte UTF-8 sequence passes through raw.
			i++
			continue
		}
		if c >= 0x20 && c != '"' && c != '\\' {
			i++
			continue
		}
		dst = append(dst, text[start:i]...)
		switch c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		}
		i++
		start = i
	}
	dst = append(dst, text[start:]...)
	return append(dst, '"')
}

// rawQuotedStringIsCanonical reports whether a raw quoted source span (open
// quote through close quote) is already the canonical spelling of its
// decoded string, without decoding. It is the string half of the
// already-canonical fast path. raw is trusted validated JSON, so bounds
// inside escapes are guaranteed by the grammar.
func rawQuotedStringIsCanonical(raw []byte) bool {
	i := 1
	end := len(raw) - 1
	for i < end {
		for i+8 <= end {
			w := swarLoadUint64(raw[i:])
			if (w&swarMSB) != 0 || swarHasByteASCII(w, '\\') {
				break
			}
			i += 8
		}
		if i >= end {
			break
		}
		c := raw[i]
		if c != '\\' {
			if c == 0xe2 && i+2 < end && raw[i+1] == 0x80 &&
				(raw[i+2] == 0xa8 || raw[i+2] == 0xa9) {
				return false
			}
			i++
			continue
		}
		switch raw[i+1] {
		case '"', '\\', 'b', 'f', 'n', 'r', 't':
			// Exactly the escapes the canonical encoder emits for these
			// characters.
			i += 2
		case 'u':
			// A \u escape is canonical for U+2028/U+2029 and for C0
			// controls without a short form, always with lowercase digits.
			v, lower := hex4Lower(raw[i+2:])
			if v < 0 || !lower {
				return false
			}
			if v == 0x2028 || v == 0x2029 {
				i += 6
				continue
			}
			if v >= 0x20 {
				return false
			}
			switch v {
			case '\b', '\f', '\n', '\r', '\t':
				// The encoder uses the short escape for these.
				return false
			}
			i += 6
		default:
			// \/ is legal JSON but the canonical encoder writes / raw.
			return false
		}
	}
	return true
}

// hex4LowerTable maps ASCII bytes to: 0..15 for lowercase hex, 16..21 for
// uppercase A..F, and -1 for non-hex.
var hex4LowerTable = func() [256]int8 {
	var t [256]int8
	for i := range t {
		t[i] = -1
	}
	for c := '0'; c <= '9'; c++ {
		t[c] = int8(c - '0')
	}
	for c := 'a'; c <= 'f'; c++ {
		t[c] = int8(c-'a') + 10
	}
	for c := 'A'; c <= 'F'; c++ {
		t[c] = int8(c-'A') + 16
	}
	return t
}()

// hex4Lower parses four hex digits, reporting the value and whether every
// alphabetic digit is lowercase (the canonical encoder emits lowercase hex).
// A short or non-hex input reports -1.
func hex4Lower(b []byte) (v int, lower bool) {
	if len(b) < 4 {
		return -1, false
	}
	d0 := hex4LowerTable[b[0]]
	d1 := hex4LowerTable[b[1]]
	d2 := hex4LowerTable[b[2]]
	d3 := hex4LowerTable[b[3]]
	if (d0 | d1 | d2 | d3) < 0 {
		return -1, false
	}
	lower = true
	if d0 >= 16 {
		d0 -= 6
		lower = false
	}
	if d1 >= 16 {
		d1 -= 6
		lower = false
	}
	if d2 >= 16 {
		d2 -= 6
		lower = false
	}
	if d3 >= 16 {
		d3 -= 6
		lower = false
	}
	return int(d0)<<12 | int(d1)<<8 | int(d2)<<4 | int(d3), lower
}

// IndexIsCanonical reports whether the document behind index is already in
// canonical form: no interstitial whitespace, every object's members
// in nondecreasing decoded-key order, every string canonically escaped. It
// This is the already-canonical fast check: one positional pass over the tape,
// no decoding except for escaped keys (needed for the order comparison), no
// output. A true result guarantees AppendCanonicalIndexed(index) equals
// index.Src byte for byte.
func IndexIsCanonical(index vibejson.Index, ws *CanonicalWorkspace) bool {
	return indexIsCanonical(index, ws, false)
}

// indexIsCanonicalValidatedTape is the builder-only sibling of
// IndexIsCanonical. Its caller must pass a tape returned successfully by
// vibejson.BuildIndex over the same unchanged source. BuildIndex validates
// raw UTF-8 on every accepted engine; this check therefore only needs to
// reject raw U+2028/U+2029 in unescaped strings. Escaped strings still use the
// full canonical spelling check below.
func indexIsCanonicalValidatedTape(index vibejson.Index, ws *CanonicalWorkspace) bool {
	return indexIsCanonical(index, ws, true)
}

func indexIsCanonical(index vibejson.Index, ws *CanonicalWorkspace, validatedUTF8 bool) bool {
	if len(index.Entries) == 0 || len(index.Src) == 0 {
		return false
	}
	root := &index.Entries[0]
	// Leading or trailing whitespace around the root value is
	// non-canonical.
	if root.Start != 0 || root.End != uint32(len(index.Src)) {
		return false
	}
	_, ok := canonicalCheckEntry(index.Src, index.Entries, 0, root.Start, ws, validatedUTF8)
	return ok
}

// canonicalCheckEntry verifies the value at entry i begins exactly at pos
// (whitespace-freedom) and is canonically spelled, returning one past its
// last byte. The walk mirrors appendCanonicalEntry position for position.
func canonicalCheckEntry(src []byte, entries []vibejson.IndexEntry, i int, pos uint32, ws *CanonicalWorkspace, validatedUTF8 bool) (uint32, bool) {
	e := &entries[i]
	if e.Start != pos {
		return 0, false
	}
	switch e.Kind() {
	case document.String:
		raw := src[e.Start:e.End]
		if e.Flags()&document.TapeFlagEscaped == 0 {
			text := raw[1 : len(raw)-1]
			if validatedUTF8 {
				if hasRawJSONLineSeparator(text) {
					return 0, false
				}
			} else if !scanner.ValidUTF8NoLineSeparator(text) {
				return 0, false
			}
		} else if !rawQuotedStringIsCanonical(raw) {
			return 0, false
		}
		return e.End, true
	case document.Number, document.Bool, document.Null:
		// Verbatim-preserved spellings are canonical by definition.
		return e.End, true
	case document.Array:
		count := int(e.Count())
		if count == 0 {
			// "[]" with no interior whitespace.
			return e.End, e.End == e.Start+2
		}
		child := i + 1
		p := e.Start + 1
		for m := 0; m < count; m++ {
			if m > 0 {
				p++ // ','
			}
			var ok bool
			p, ok = canonicalCheckEntry(src, entries, child, p, ws, validatedUTF8)
			if !ok {
				return 0, false
			}
			child += int(entries[child].Next)
		}
		// The close bracket must follow the last element immediately.
		return e.End, e.End == p+1
	case document.Object:
		return canonicalCheckObject(src, entries, i, ws, validatedUTF8)
	default:
		return 0, false
	}
}

// canonicalCheckObject verifies member spacing, canonical key spellings, and
// nondecreasing decoded-key order. Duplicate keys are equal and retain their
// sequence order. Escaped keys decode into frame scratch
// for the comparison; unescaped keys compare as source aliases.
func canonicalCheckObject(src []byte, entries []vibejson.IndexEntry, i int, ws *CanonicalWorkspace, validatedUTF8 bool) (uint32, bool) {
	e := &entries[i]
	count := int(e.Count())
	if count == 0 {
		return e.End, e.End == e.Start+2
	}
	scratchBase := len(ws.scratch)
	var prev canonicalMember
	key := i + 1
	p := e.Start + 1
	for m := 0; m < count; m++ {
		if m > 0 {
			p++ // ','
		}
		ke := &entries[key]
		if ke.Start != p {
			ws.scratch = ws.scratch[:scratchBase]
			return 0, false
		}
		if ke.Flags()&document.TapeFlagEscaped == 0 {
			text := src[ke.Start+1 : ke.End-1]
			if validatedUTF8 {
				if hasRawJSONLineSeparator(text) {
					ws.scratch = ws.scratch[:scratchBase]
					return 0, false
				}
			} else if !scanner.ValidUTF8NoLineSeparator(text) {
				ws.scratch = ws.scratch[:scratchBase]
				return 0, false
			}
		} else if !rawQuotedStringIsCanonical(src[ke.Start:ke.End]) {
			ws.scratch = ws.scratch[:scratchBase]
			return 0, false
		}
		cur := canonicalMember{keyEntry: int32(key)}
		if ke.Flags()&document.TapeFlagEscaped == 0 {
			cur.scratchOff = -1
			cur.length = int32(ke.End - ke.Start - 2)
		} else {
			// Frame scratch holds at most the previous and current decoded
			// keys; older decodes are dropped by rebasing below.
			off := len(ws.scratch)
			node := vibejson.Node{Src: &src[0], Entry: ke}
			ws.scratch, _ = node.AppendText(ws.scratch)
			cur.scratchOff = int32(off)
			cur.length = int32(len(ws.scratch) - off)
		}
		if m > 0 && canonicalKeyCompare(src, entries, ws, prev, cur) > 0 {
			ws.scratch = ws.scratch[:scratchBase]
			return 0, false
		}
		// Only prev needs to survive to the next iteration. Keeping every
		// decoded key for the frame would also be correct; the scratch is
		// simply truncated to at most the surviving prev so a pathological
		// all-escaped-keys object cannot grow it past two keys per frame.
		if cur.scratchOff >= 0 && cur.scratchOff != int32(scratchBase) {
			n := copy(ws.scratch[scratchBase:], ws.scratch[cur.scratchOff:cur.scratchOff+cur.length])
			ws.scratch = ws.scratch[:scratchBase+n]
			cur.scratchOff = int32(scratchBase)
		}
		prev = cur
		p = ke.End + 1 // ':'
		value := key + 1
		var ok bool
		p, ok = canonicalCheckEntry(src, entries, value, p, ws, validatedUTF8)
		if !ok {
			ws.scratch = ws.scratch[:scratchBase]
			return 0, false
		}
		key = value + int(entries[value].Next)
	}
	ws.scratch = ws.scratch[:scratchBase]
	return e.End, e.End == p+1
}

// hasRawJSONLineSeparator reports whether valid UTF-8 text contains the raw
// UTF-8 spelling of U+2028 or U+2029. The validated-tape checker uses it only
// after BuildIndex has proved UTF-8 validity, so a byte scan for E2 80 A8/A9 is
// sufficient and does not repeat full UTF-8 validation for every string.
func hasRawJSONLineSeparator(text []byte) bool {
	i := 0
	for i+8 <= len(text) {
		if (swarLoadUint64(text[i:]) & swarMSB) != 0 {
			break
		}
		i += 8
	}
	for i < len(text) && text[i] < 0x80 {
		i++
	}
	if i >= len(text) {
		return false
	}
	for start := i; start < len(text); {
		rel := bytes.IndexByte(text[start:], 0xe2)
		if rel < 0 {
			return false
		}
		start += rel
		if len(text)-start < 3 {
			return false
		}
		if text[start+1] == 0x80 && (text[start+2] == 0xa8 || text[start+2] == 0xa9) {
			return true
		}
		start++
	}
	return false
}

type fastCanonMember struct {
	keyStart uint32
	keyEnd   uint32
	valStart uint32
	valEnd   uint32
}

const (
	fastCanonMaxDepth       = 8
	fastCanonMaxMembers     = 64
	fastCanonSWARMaxBytes   = 65535
	fastCanonSWARMaxObjMem  = 16
	fastCanonSWARMaxMembers = 32
	fastCanonSWARMaxObjs    = 8
	fastCanonSWARMaxArrElem = 32

	fastCanonStatusOK = iota
	fastCanonStatusFallback
	fastCanonStatusReject
)

type fastCanonSWARMember struct {
	keyStart uint16
	keyEnd   uint16
	valStart uint16
	valEnd   uint16
	childIdx int16 // kind==1: objs[] idx; kind==2: arrs[] idx; kind==0: -1
	kind     uint8 // 0: scalar/empty-{} /empty-[], 1: nested object, 2: flat array
}

type fastCanonSWARNode struct {
	first uint8
	count uint8
}

type fastCanonSWARSpan16 struct {
	start uint16
	end   uint16
}

type fastCanonSWARState struct {
	members   [fastCanonSWARMaxMembers]fastCanonSWARMember
	objs      [fastCanonSWARMaxObjs]fastCanonSWARNode
	arrs      [fastCanonSWARMaxObjs]fastCanonSWARNode
	arrElems  [fastCanonSWARMaxArrElem]fastCanonSWARSpan16
	nMem      int
	nObj      int
	nArr      int
	nElem     int
	nSpans    int
	allSorted bool
}

const (
	fastCanonLitTrueLE = uint32('t') | uint32('r')<<8 | uint32('u')<<16 | uint32('e')<<24
	fastCanonLitFalsLE = uint32('f') | uint32('a')<<8 | uint32('l')<<16 | uint32('s')<<24
	fastCanonLitNullLE = uint32('n') | uint32('u')<<8 | uint32('l')<<16 | uint32('l')<<24
)

// AppendFastCanonicalASCIISpans strictly validates and canonicalizes a simple,
// whitespace-free printable-ASCII JSON object in a single zero-allocation pass,
// bypassing vibejson tape construction when the input fits the fast grammar.
// It fails closed (returns ok=false with dst unchanged) on any escape,
// non-ASCII byte, control byte, whitespace, duplicate key, non-object root,
// depth exceeding maxDepth (capped at 8), insufficient dst/span capacity, or
// member pool exhaustion, so callers fall back seamlessly to
// vibejson.BuildIndexOptions + AppendCanonicalIndexedSpans.
//
// dst's writable capacity must not overlap src.
func AppendFastCanonicalASCIISpans(
	dst, src []byte,
	spanStorage []UnifiedTokenSpan,
	maxDepth int,
) ([]byte, CanonicalSpanIndex, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' ||
		cap(dst)-len(dst) < len(src) || cap(spanStorage) == 0 {
		return dst, CanonicalSpanIndex{}, false
	}
	depthLimit := fastCanonMaxDepth
	if maxDepth > 0 && maxDepth-1 < depthLimit {
		depthLimit = maxDepth - 1
	}
	base := len(dst)
	if len(src) <= fastCanonSWARMaxBytes {
		out, spans, status := fastCanonSinglePassSWAR(
			dst, src, spanStorage[:0], base, depthLimit,
		)
		if status == fastCanonStatusOK {
			return out, CanonicalSpanIndex{
				canonical: out[base:],
				spans:     spans,
				valid:     true,
			}, true
		}
		if status == fastCanonStatusReject {
			return dst[:base], CanonicalSpanIndex{}, false
		}
	}
	var members [fastCanonMaxMembers]fastCanonMember
	out, spans, end, ok := fastCanonEmitObjectAt(
		dst, src, 0, base, spanStorage[:0], members[:], 0, 0, depthLimit,
	)
	if !ok || end != len(src) {
		return dst[:base], CanonicalSpanIndex{}, false
	}
	return out, CanonicalSpanIndex{
		canonical: out[base:],
		spans:     spans,
		valid:     true,
	}, true
}

func fastCanonSinglePassSWAR(
	dst, src []byte,
	spans []UnifiedTokenSpan,
	base, depthLimit int,
) ([]byte, []UnifiedTokenSpan, int) {
	if depthLimit <= 0 {
		return dst, spans, fastCanonStatusReject
	}
	if len(src) == 2 {
		dst = append(dst, '{', '}')
		spans = append(spans, UnifiedTokenSpan{Start: 0, End: 2})
		return dst, spans, fastCanonStatusOK
	}
	var st fastCanonSWARState
	st.allSorted = true
	rootIdx, end, status := st.parseObject(src, 0, 0, depthLimit)
	if status != fastCanonStatusOK {
		return dst, spans, status
	}
	if end != len(src) || st.nSpans > cap(spans) {
		return dst, spans, fastCanonStatusReject
	}
	out := dst[base : base+len(src)]
	if st.allSorted {
		// Every object is strictly ascending with zero whitespace or escapes,
		// so canonical bytes are identical to src.
		copy(out, src)
		spans = st.emitSpansOnly(spans[:0], rootIdx)
		return dst[:base+len(src)], spans, fastCanonStatusOK
	}
	var off int
	off, spans = st.emitObjectInto(out, 0, src, spans[:0], rootIdx)
	return dst[:base+off], spans, fastCanonStatusOK
}

func (st *fastCanonSWARState) parseObject(src []byte, pos, depth, depthLimit int) (objIdx int, end int, status int) {
	if pos >= len(src) || src[pos] != '{' || depth >= depthLimit {
		return 0, 0, fastCanonStatusReject
	}
	if st.nObj >= len(st.objs) {
		return 0, 0, fastCanonStatusFallback
	}
	objIdx = st.nObj
	st.nObj++
	i := pos + 1
	if i >= len(src) {
		return 0, 0, fastCanonStatusReject
	}
	if src[i] == '}' {
		st.objs[objIdx] = fastCanonSWARNode{first: uint8(st.nMem), count: 0}
		st.nSpans++
		return objIdx, i + 1, fastCanonStatusOK
	}
	var local [fastCanonSWARMaxObjMem]fastCanonSWARMember
	count := 0
	sorted := true
	var prevKey []byte
	for {
		if i >= len(src) || src[i] != '"' {
			return 0, 0, fastCanonStatusReject
		}
		if count >= fastCanonSWARMaxObjMem {
			return 0, 0, fastCanonStatusFallback
		}
		kStart := i + 1
		kEnd, strOK := fastCanonScanPlainASCIIString(src, i)
		if !strOK || kEnd >= len(src) || src[kEnd] != ':' {
			return 0, 0, fastCanonStatusReject
		}
		curKey := src[kStart : kEnd-1]
		if count > 0 {
			if len(prevKey) > 0 && len(curKey) > 0 && prevKey[0] != curKey[0] {
				if prevKey[0] > curKey[0] {
					sorted = false
				}
			} else {
				cmp := bytes.Compare(prevKey, curKey)
				if cmp == 0 {
					return 0, 0, fastCanonStatusReject
				}
				if cmp > 0 {
					sorted = false
				}
			}
		}
		prevKey = curKey
		vStart := kEnd + 1
		if vStart >= len(src) {
			return 0, 0, fastCanonStatusReject
		}
		var vEnd int
		var childIdx int16 = -1
		var kind uint8
		var vOK bool
		switch src[vStart] {
		case '"':
			vEnd, vOK = fastCanonScanPlainASCIIString(src, vStart)
			st.nSpans++
		case '{':
			if vStart+1 < len(src) && src[vStart+1] == '}' {
				vEnd, vOK = vStart+2, true
				st.nSpans++
			} else {
				var ci int
				var vStatus int
				ci, vEnd, vStatus = st.parseObject(src, vStart, depth+1, depthLimit)
				if vStatus != fastCanonStatusOK {
					return 0, 0, vStatus
				}
				childIdx = int16(ci)
				kind = 1
				vOK = true
			}
		case '[':
			if vStart+1 < len(src) && src[vStart+1] == ']' {
				vEnd, vOK = vStart+2, true
				st.nSpans++
			} else {
				var ai int
				var vStatus int
				ai, vEnd, vStatus = st.parseFlatArray(src, vStart, depth+1, depthLimit)
				if vStatus != fastCanonStatusOK {
					return 0, 0, vStatus
				}
				childIdx = int16(ai)
				kind = 2
				vOK = true
			}
		case 't':
			if vStart+4 <= len(src) && binary.LittleEndian.Uint32(src[vStart:]) == fastCanonLitTrueLE {
				vEnd, vOK = vStart+4, true
				st.nSpans++
			}
		case 'f':
			if vStart+5 <= len(src) && binary.LittleEndian.Uint32(src[vStart:]) == fastCanonLitFalsLE && src[vStart+4] == 'e' {
				vEnd, vOK = vStart+5, true
				st.nSpans++
			}
		case 'n':
			if vStart+4 <= len(src) && binary.LittleEndian.Uint32(src[vStart:]) == fastCanonLitNullLE {
				vEnd, vOK = vStart+4, true
				st.nSpans++
			}
		default:
			vEnd, vOK = fastCanonScanNumber(src, vStart)
			st.nSpans++
		}
		if !vOK || vEnd >= len(src) {
			return 0, 0, fastCanonStatusReject
		}
		local[count] = fastCanonSWARMember{
			keyStart: uint16(kStart),
			keyEnd:   uint16(kEnd - 1),
			valStart: uint16(vStart),
			valEnd:   uint16(vEnd),
			childIdx: childIdx,
			kind:     kind,
		}
		count++
		i = vEnd
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == '}' {
			i++
			break
		}
		return 0, 0, fastCanonStatusReject
	}
	if !sorted {
		st.allSorted = false
		for a := 1; a < count; a++ {
			cur := local[a]
			curKey := src[cur.keyStart:cur.keyEnd]
			b := a - 1
			for b >= 0 {
				pk := src[local[b].keyStart:local[b].keyEnd]
				if len(pk) > 0 && len(curKey) > 0 && pk[0] != curKey[0] {
					if pk[0] < curKey[0] {
						break
					}
				} else {
					cmp := bytes.Compare(pk, curKey)
					if cmp == 0 {
						return 0, 0, fastCanonStatusReject
					}
					if cmp < 0 {
						break
					}
				}
				local[b+1] = local[b]
				b--
			}
			local[b+1] = cur
		}
	}
	if st.nMem+count > len(st.members) {
		return 0, 0, fastCanonStatusFallback
	}
	base := st.nMem
	st.nMem += count
	copy(st.members[base:base+count], local[:count])
	st.objs[objIdx] = fastCanonSWARNode{first: uint8(base), count: uint8(count)}
	return objIdx, i, fastCanonStatusOK
}

func (st *fastCanonSWARState) parseFlatArray(src []byte, pos, depth, depthLimit int) (arrIdx int, end int, status int) {
	if depth >= depthLimit {
		return 0, 0, fastCanonStatusReject
	}
	if st.nArr >= len(st.arrs) {
		return 0, 0, fastCanonStatusFallback
	}
	arrIdx = st.nArr
	st.nArr++
	first := st.nElem
	i := pos + 1
	for {
		if i >= len(src) {
			return 0, 0, fastCanonStatusReject
		}
		if st.nElem >= len(st.arrElems) {
			return 0, 0, fastCanonStatusFallback
		}
		eStart := i
		var eEnd int
		var ok bool
		switch src[i] {
		case '"':
			eEnd, ok = fastCanonScanPlainASCIIString(src, i)
		case '{', '[':
			// Preserve acceptance of nested arrays/objects via the recursive fallback.
			return 0, 0, fastCanonStatusFallback
		case 't':
			if i+4 <= len(src) && binary.LittleEndian.Uint32(src[i:]) == fastCanonLitTrueLE {
				eEnd, ok = i+4, true
			}
		case 'f':
			if i+5 <= len(src) && binary.LittleEndian.Uint32(src[i:]) == fastCanonLitFalsLE && src[i+4] == 'e' {
				eEnd, ok = i+5, true
			}
		case 'n':
			if i+4 <= len(src) && binary.LittleEndian.Uint32(src[i:]) == fastCanonLitNullLE {
				eEnd, ok = i+4, true
			}
		default:
			eEnd, ok = fastCanonScanNumber(src, i)
		}
		if !ok || eEnd >= len(src) {
			return 0, 0, fastCanonStatusReject
		}
		st.arrElems[st.nElem] = fastCanonSWARSpan16{start: uint16(eStart), end: uint16(eEnd)}
		st.nElem++
		st.nSpans++
		i = eEnd
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == ']' {
			st.arrs[arrIdx] = fastCanonSWARNode{first: uint8(first), count: uint8(st.nElem - first)}
			return arrIdx, i + 1, fastCanonStatusOK
		}
		return 0, 0, fastCanonStatusReject
	}
}

func (st *fastCanonSWARState) emitSpansOnly(spans []UnifiedTokenSpan, objIdx int) []UnifiedTokenSpan {
	node := st.objs[objIdx]
	count := int(node.count)
	if count == 0 {
		return spans
	}
	members := st.members[int(node.first) : int(node.first)+count]
	for m := range count {
		mem := members[m]
		switch mem.kind {
		case 1:
			spans = st.emitSpansOnly(spans, int(mem.childIdx))
		case 2:
			an := st.arrs[int(mem.childIdx)]
			elems := st.arrElems[int(an.first) : int(an.first)+int(an.count)]
			for e := range elems {
				el := elems[e]
				spans = append(spans, UnifiedTokenSpan{Start: uint32(el.start), End: uint32(el.end)})
			}
		default:
			spans = append(spans, UnifiedTokenSpan{Start: uint32(mem.valStart), End: uint32(mem.valEnd)})
		}
	}
	return spans
}

func (st *fastCanonSWARState) emitObjectInto(
	out []byte,
	off int,
	src []byte,
	spans []UnifiedTokenSpan,
	objIdx int,
) (int, []UnifiedTokenSpan) {
	node := st.objs[objIdx]
	count := int(node.count)
	if count == 0 {
		out[off] = '{'
		out[off+1] = '}'
		spans = append(spans, UnifiedTokenSpan{Start: uint32(off), End: uint32(off + 2)})
		return off + 2, spans
	}
	members := st.members[int(node.first) : int(node.first)+count]
	out[off] = '{'
	off++
	for m := range count {
		if m > 0 {
			out[off] = ','
			off++
		}
		mem := members[m]
		kStart := int(mem.keyStart) - 1
		kEnd := int(mem.keyEnd) + 1
		off = fastCanonCopyToken(out, off, src[kStart:kEnd])
		out[off] = ':'
		off++
		switch mem.kind {
		case 1:
			off, spans = st.emitObjectInto(out, off, src, spans, int(mem.childIdx))
		case 2:
			an := st.arrs[int(mem.childIdx)]
			elems := st.arrElems[int(an.first) : int(an.first)+int(an.count)]
			out[off] = '['
			off++
			for e := range elems {
				if e > 0 {
					out[off] = ','
					off++
				}
				el := elems[e]
				s := off
				off = fastCanonCopyToken(out, off, src[el.start:el.end])
				spans = append(spans, UnifiedTokenSpan{Start: uint32(s), End: uint32(off)})
			}
			out[off] = ']'
			off++
		default:
			s := off
			off = fastCanonCopyToken(out, off, src[mem.valStart:mem.valEnd])
			spans = append(spans, UnifiedTokenSpan{Start: uint32(s), End: uint32(off)})
		}
	}
	out[off] = '}'
	return off + 1, spans
}

func fastCanonCopyToken(out []byte, off int, tok []byte) int {
	n := len(tok)
	if n <= 8 {
		for k := range n {
			out[off+k] = tok[k]
		}
		return off + n
	}
	copy(out[off:], tok)
	return off + n
}

func fastCanonCompareKeys(src []byte, aStart, aEnd, bStart, bEnd uint32) int {
	a := src[aStart:aEnd]
	b := src[bStart:bEnd]
	if len(a) > 0 && len(b) > 0 && a[0] != b[0] {
		if a[0] < b[0] {
			return -1
		}
		return 1
	}
	return bytes.Compare(a, b)
}

func fastCanonScanPlainASCIIString(src []byte, pos int) (int, bool) {
	n := len(src)
	if pos >= n || src[pos] != '"' {
		return 0, false
	}
	i := pos + 1
	for i+8 <= n {
		if m := swarFirstNonPlainQuotedASCII(binary.LittleEndian.Uint64(src[i:])); m != 0 {
			at := i + (bits.TrailingZeros64(m) >> 3)
			if src[at] == '"' {
				return at + 1, true
			}
			return 0, false
		}
		i += 8
	}
	for i < n {
		b := src[i]
		if b == '"' {
			return i + 1, true
		}
		if b < 0x20 || b >= 0x80 || b == '\\' {
			return 0, false
		}
		i++
	}
	return 0, false
}

func fastCanonScanNumber(src []byte, pos int) (int, bool) {
	i := pos
	if i >= len(src) {
		return 0, false
	}
	if src[i] == '-' {
		i++
		if i >= len(src) {
			return 0, false
		}
	}
	if src[i] == '0' {
		i++
	} else if src[i] >= '1' && src[i] <= '9' {
		i++
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	} else {
		return 0, false
	}
	if i < len(src) && src[i] == '.' {
		i++
		if i >= len(src) || src[i] < '0' || src[i] > '9' {
			return 0, false
		}
		i++
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	if i < len(src) && (src[i] == 'e' || src[i] == 'E') {
		i++
		if i < len(src) && (src[i] == '+' || src[i] == '-') {
			i++
		}
		if i >= len(src) || src[i] < '0' || src[i] > '9' {
			return 0, false
		}
		i++
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	return i, true
}

func fastCanonSkipValue(src []byte, pos, depth, depthLimit int) (int, bool) {
	if pos >= len(src) {
		return 0, false
	}
	switch src[pos] {
	case '"':
		return fastCanonScanPlainASCIIString(src, pos)
	case 't':
		if pos+4 <= len(src) && string(src[pos:pos+4]) == "true" {
			return pos + 4, true
		}
		return 0, false
	case 'f':
		if pos+5 <= len(src) && string(src[pos:pos+5]) == "false" {
			return pos + 5, true
		}
		return 0, false
	case 'n':
		if pos+4 <= len(src) && string(src[pos:pos+4]) == "null" {
			return pos + 4, true
		}
		return 0, false
	case '{':
		if depth >= depthLimit {
			return 0, false
		}
		i := pos + 1
		if i < len(src) && src[i] == '}' {
			return i + 1, true
		}
		for {
			kEnd, ok := fastCanonScanPlainASCIIString(src, i)
			if !ok || kEnd >= len(src) || src[kEnd] != ':' {
				return 0, false
			}
			vEnd, ok := fastCanonSkipValue(src, kEnd+1, depth+1, depthLimit)
			if !ok || vEnd >= len(src) {
				return 0, false
			}
			if src[vEnd] == '}' {
				return vEnd + 1, true
			}
			if src[vEnd] != ',' {
				return 0, false
			}
			i = vEnd + 1
		}
	case '[':
		if depth >= depthLimit {
			return 0, false
		}
		i := pos + 1
		if i < len(src) && src[i] == ']' {
			return i + 1, true
		}
		for {
			vEnd, ok := fastCanonSkipValue(src, i, depth+1, depthLimit)
			if !ok || vEnd >= len(src) {
				return 0, false
			}
			if src[vEnd] == ']' {
				return vEnd + 1, true
			}
			if src[vEnd] != ',' {
				return 0, false
			}
			i = vEnd + 1
		}
	default:
		return fastCanonScanNumber(src, pos)
	}
}

func fastCanonEmitValue(
	dst, src []byte,
	vStart, vEnd, rootBase int,
	spans []UnifiedTokenSpan,
	members []fastCanonMember,
	memberBase, depth, depthLimit int,
) ([]byte, []UnifiedTokenSpan, bool) {
	c := src[vStart]
	switch c {
	case '{':
		if vEnd-vStart == 2 {
			if len(spans) == cap(spans) {
				return dst, spans, false
			}
			s := len(dst) - rootBase
			dst = append(dst, '{', '}')
			spans = append(spans, UnifiedTokenSpan{Start: uint32(s), End: uint32(s + 2)})
			return dst, spans, true
		}
		var ok bool
		dst, spans, _, ok = fastCanonEmitObjectAt(
			dst, src, vStart, rootBase, spans, members, memberBase, depth, depthLimit,
		)
		return dst, spans, ok
	case '[':
		if vEnd-vStart == 2 {
			if len(spans) == cap(spans) {
				return dst, spans, false
			}
			s := len(dst) - rootBase
			dst = append(dst, '[', ']')
			spans = append(spans, UnifiedTokenSpan{Start: uint32(s), End: uint32(s + 2)})
			return dst, spans, true
		}
		dst = append(dst, '[')
		i := vStart + 1
		first := true
		for {
			if !first {
				dst = append(dst, ',')
			}
			first = false
			elemEnd, ok := fastCanonSkipValue(src, i, depth, depthLimit)
			if !ok {
				return dst, spans, false
			}
			dst, spans, ok = fastCanonEmitValue(
				dst, src, i, elemEnd, rootBase, spans, members, memberBase, depth+1, depthLimit,
			)
			if !ok {
				return dst, spans, false
			}
			if src[elemEnd] == ']' {
				dst = append(dst, ']')
				return dst, spans, true
			}
			if src[elemEnd] != ',' {
				return dst, spans, false
			}
			i = elemEnd + 1
		}
	default:
		if len(spans) == cap(spans) {
			return dst, spans, false
		}
		s := len(dst) - rootBase
		dst = append(dst, src[vStart:vEnd]...)
		spans = append(spans, UnifiedTokenSpan{Start: uint32(s), End: uint32(len(dst) - rootBase)})
		return dst, spans, true
	}
}

func fastCanonEmitObjectAt(
	dst, src []byte,
	pos, rootBase int,
	spans []UnifiedTokenSpan,
	members []fastCanonMember,
	memberBase, depth, depthLimit int,
) ([]byte, []UnifiedTokenSpan, int, bool) {
	if pos >= len(src) || src[pos] != '{' || depth >= depthLimit {
		return dst, spans, 0, false
	}
	i := pos + 1
	if i < len(src) && src[i] == '}' {
		if len(spans) == cap(spans) {
			return dst, spans, 0, false
		}
		s := len(dst) - rootBase
		dst = append(dst, '{', '}')
		spans = append(spans, UnifiedTokenSpan{Start: uint32(s), End: uint32(s + 2)})
		return dst, spans, i + 1, true
	}
	count := 0
	sorted := true
	for {
		if memberBase+count >= len(members) {
			return dst, spans, 0, false
		}
		kEnd, ok := fastCanonScanPlainASCIIString(src, i)
		if !ok || kEnd >= len(src) || src[kEnd] != ':' {
			return dst, spans, 0, false
		}
		vStart := kEnd + 1
		vEnd, ok := fastCanonSkipValue(src, vStart, depth+1, depthLimit)
		if !ok || vEnd >= len(src) {
			return dst, spans, 0, false
		}
		m := fastCanonMember{
			keyStart: uint32(i + 1),
			keyEnd:   uint32(kEnd - 1),
			valStart: uint32(vStart),
			valEnd:   uint32(vEnd),
		}
		if count > 0 {
			prev := members[memberBase+count-1]
			cmp := fastCanonCompareKeys(src, prev.keyStart, prev.keyEnd, m.keyStart, m.keyEnd)
			if cmp == 0 {
				return dst, spans, 0, false
			}
			if cmp > 0 {
				sorted = false
			}
		}
		members[memberBase+count] = m
		count++
		if src[vEnd] == '}' {
			i = vEnd + 1
			break
		}
		if src[vEnd] != ',' {
			return dst, spans, 0, false
		}
		i = vEnd + 1
	}
	seg := members[memberBase : memberBase+count]
	if !sorted {
		for a := 1; a < len(seg); a++ {
			cur := seg[a]
			b := a
			for b > 0 {
				cmp := fastCanonCompareKeys(src, seg[b-1].keyStart, seg[b-1].keyEnd, cur.keyStart, cur.keyEnd)
				if cmp == 0 {
					return dst, spans, 0, false
				}
				if cmp < 0 {
					break
				}
				seg[b] = seg[b-1]
				b--
			}
			seg[b] = cur
		}
	}
	dst = append(dst, '{')
	for idx, m := range seg {
		if idx > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, src[m.keyStart-1:m.keyEnd+1]...)
		dst = append(dst, ':')
		var ok bool
		dst, spans, ok = fastCanonEmitValue(
			dst, src, int(m.valStart), int(m.valEnd), rootBase, spans, members, memberBase+count, depth+1, depthLimit,
		)
		if !ok {
			return dst, spans, 0, false
		}
	}
	dst = append(dst, '}')
	return dst, spans, i, true
}
