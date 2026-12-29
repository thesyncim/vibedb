package store

import (
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Fused single-field corpus extraction over a Segment and ShapeCache using a
// two-slot inline shape hint cache verified by key bytes and suffix scan.
// Shape-taped and templated documents bypass routing via proven ordinals.

func (s *Segment) templateRawValue(i int, template *DocumentTemplate, ord int) vibejson.RawValue {
	src, span := s.templateRowSpanRaw(i, template, ord)
	raw := vibejson.RawValue{Src: src[span&0xffff : span>>16]}
	if s.ValueDict {
		raw = s.valueRaw(i, span&0xffff, raw)
	}
	return raw
}

func (s *Segment) shapeTapeRawValue(i int, r ShapeTapeRef, doc vibejson.Index, ord int) vibejson.RawValue {
	var start, end uint32
	if r.Narrow {
		nv := s.NarrowAt(i, r, ord)
		start, end = nv.Span&0xFFFF, nv.Span>>16
	} else {
		v := &doc.Entries[ord]
		start, end = v.Start, v.End
	}
	raw := vibejson.RawValue{Src: doc.Src[start:end]}
	if s.ValueDict {
		raw = s.valueRaw(i, start, raw)
	}
	return raw
}

// AppendField resolves name against every document in s, appending the value
// of the last root member named name (matching Node.Get) or the zero RawValue
// when absent. Appended values borrow s's arenas; one ShapeCache per worker.
func (c *ShapeCache) AppendField(dst []vibejson.RawValue, s *Segment, name string) []vibejson.RawValue {
	return c.appendField(dst, s, nil, s.Len(), name)
}

// AppendFieldRows is the sparse-gather form of [ShapeCache.AppendField]. It
// resolves name only for the document ordinals in rows, in the order supplied,
// and appends one value per ordinal to dst. Duplicate ordinals produce
// duplicate values; an out-of-range ordinal panics like [Segment.Doc]. The
// value and lifetime semantics are otherwise exactly AppendField's, including
// last-duplicate-key wins and a zero RawValue for an absent field.
//
// This is the selection-pushdown primitive for engines that already have a
// selective posting list: work is O(len(rows)), not O(s.Len()). In particular,
// shape-taped documents are read directly from their narrow or wide value
// arrays and are never widened into classic tapes. Classic documents retain
// AppendField's two-shape routing cache, so sorted or shape-clustered row lists
// amortize lookup in the same way as a dense scan.
//
// AppendFieldRows grows c and follows its concurrency rule: one cache per
// worker.
func (c *ShapeCache) AppendFieldRows(dst []vibejson.RawValue, s *Segment, rows []int, name string) []vibejson.RawValue {
	return c.appendField(dst, s, rows, len(rows), name)
}

func (c *ShapeCache) appendField(dst []vibejson.RawValue, s *Segment, rows []int, n int, name string) []vibejson.RawValue {
	fs := newFieldScan(name)
	if s.mappedDocs == nil && len(s.tapeRefs) == 0 && !s.ValueDict {
		docs := s.docs
		for pos := range n {
			i := pos
			if rows != nil {
				i = rows[pos]
			}
			root := docs[i].Root()
			if root.Entry == nil {
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			if value := fs.next(c, root); value != nil {
				dst = append(dst, vibejson.RawValue{Src: byteview.SliceRange(root.Src, value.Start, value.End)})
				continue
			}
			dst = appendFieldGet(dst, root, fs.key)
		}
		return dst
	}
	var th shapeTapeHint
	var templateHint storeTemplateFieldHint
	hasDict := s.ValueDict
	for pos := range n {
		i := pos
		if rows != nil {
			i = rows[pos]
		}
		if template, templateOK := s.TemplateAt(i); templateOK {
			if ord := templateHint.lookup(template, fs.key); ord >= 0 {
				dst = append(dst, s.templateRawValue(i, template, ord))
			} else {
				dst = append(dst, vibejson.RawValue{})
			}
			continue
		}
		if r := s.ShapeTapeRefAt(i); r.Rec != nil {
			doc := s.DocAt(i)
			if ord := th.lookup(r.Rec, fs.key); ord >= 0 {
				dst = append(dst, s.shapeTapeRawValue(i, r, doc, int(ord)))
			} else {
				dst = append(dst, vibejson.RawValue{})
			}
			continue
		}
		root := s.DocAt(i).Root()
		if root.Entry == nil {
			dst = append(dst, vibejson.RawValue{})
			continue
		}
		var raw vibejson.RawValue
		if value := fs.next(c, root); value != nil {
			raw = vibejson.RawValue{Src: byteview.SliceRange(root.Src, value.Start, value.End)}
			if hasDict {
				raw = s.valueRaw(i, value.Start, raw)
			}
		} else if value, ok := root.GetCompiled(fs.key); ok {
			raw = value.Raw()
			if hasDict {
				raw = s.valueRaw(i, value.Entry.Start, raw)
			}
		}
		dst = append(dst, raw)
	}
	return dst
}

// A fieldScan routes one query across a document batch: the state machine
// behind [ShapeCache.AppendField] and the typed drivers of
// shape_column_typed.go, holding the compiled query and the two hint slots
// across documents. Each driver owns one fieldScan for one pass and feeds it
// every document in ordinal order through next. The zero fieldScan is not
// ready; use newFieldScan.
type fieldScan struct {
	key     vibejson.CompiledKey
	rawLen  uint32
	h0, h1  fieldHint
	streak  int
	backoff int
	skip    int
}

// newFieldScan returns a scan state for one extraction pass over name.
func newFieldScan(name string) fieldScan {
	return fieldScan{key: vibejson.CompileKey(name), rawLen: uint32(len(name)) + 2}
}

// next routes one document, root, which must be a valid Node: it returns the
// value entry of the member Node.Get(fs.key) resolves when a verified
// positional read proves it, and nil when only the exact per-document lookup
// can answer — an absent-field shape, a possible later duplicate, a
// backed-off hunt, or an unresolved layout. next returns a route, never a
// verdict: nil demands the fallback lookup, and a non-nil entry is exactly
// the lookup's answer, so no routing accident can misread a field or turn a
// present member absent.
//
// Two hint slots, most recent first: run-extending documents pay only h0,
// and a corpus alternating two layouts ping-pongs between the slots instead
// of re-resolving every document. A hit on h1 promotes it. A document
// rejecting both hints resolves through c under [ShapeCache.Resolve]'s
// sighting rules and is extracted through the fresh hint, so a rare run
// boundary pays one resolution plus one positional read, never a full
// lookup. A corpus that keeps missing both hints — every layout distinct,
// every root non-flat, or many layouts alternating with the field's
// position — hunts under shapeHuntSkip's backoff and degrades to the exact
// lookup plus a vanishing resolution tax.
func (fs *fieldScan) verifyHint(root vibejson.Node, h *fieldHint, resetStreak bool) (*vibejson.IndexEntry, bool) {
	ke := entryAt(root.Entry, uintptr(2*h.ord)+1)
	if !bytesEqualString(byteview.SliceRange(root.Src, ke.Start+1, ke.End-1), h.raw) {
		return nil, false
	}
	if resetStreak {
		fs.streak, fs.backoff, fs.skip = 0, 0, 0
	}
	if tapeSuffixClaimsKey(root.Src, root.Entry, h.ord, h.count, fs.key.Key, fs.key.Hash, fs.rawLen) {
		return nil, true
	}
	return entryAt(ke, 1), true
}

// next routes root via the two-slot inline hint cache; nil requires exact
// per-document GetCompiled fallback.
func (fs *fieldScan) next(c *ShapeCache, root vibejson.Node) *vibejson.IndexEntry {
	e := root.Entry
	hdrInfo := e.Info & (document.InfoCountMask | document.InfoKindMask)
	h0Match := fs.h0.rec != nil && hdrInfo == fs.h0.info && e.Next == fs.h0.next
	if h0Match {
		if !fs.h0.has {
			return nil
		}
		if val, ok := fs.verifyHint(root, &fs.h0, true); ok {
			return val
		}
	}
	if fs.h1.rec != nil && hdrInfo == fs.h1.info && e.Next == fs.h1.next {
		if fs.h1.has {
			if val, ok := fs.verifyHint(root, &fs.h1, true); ok {
				fs.h0, fs.h1 = fs.h1, fs.h0
				return val
			}
		} else if !h0Match {
			fs.h0, fs.h1 = fs.h1, fs.h0
			return nil
		}
	}
	if fs.skip > 0 {
		fs.skip--
		return nil
	}
	if fs.streak >= shapeHuntStreak {
		fs.backoff = shapeHuntSkip(fs.backoff)
		fs.skip = fs.backoff
	}
	fs.streak++
	if shape, ok := c.Resolve(root); ok {
		rec := shape.rec
		fs.h1 = fs.h0
		fs.h0 = fieldHint{rec: rec, info: rec.info, next: rec.next, count: len(rec.Fields)}
		var ref FieldRef
		ref, fs.h0.has = shape.Field(fs.key.Key)
		if fs.h0.has {
			fs.h0.ord = int(ref.ord)
			fs.h0.raw = rec.Fields[ref.ord].raw
			val, _ := fs.verifyHint(root, &fs.h0, false)
			return val
		}
	}
	return nil
}

// A fieldHint is one slot of fieldScan's inline cache: a compiled shape,
// the queried field's position and raw spelling in it, and the shape's
// expected header words hoisted out of the per-document compares. The
// ShapeRecord is immutable and arena-pinned, so a hint held across Resolve
// calls stays valid. The zero fieldHint matches nothing.
type fieldHint struct {
	rec   *ShapeRecord
	raw   string
	ord   int
	count int
	info  uint32
	next  uint32
	has   bool
}

// shapeHuntStreak is the fast-path miss streak that starts the hunt backoff:
// misses at ordinary run boundaries are amortized by the runs they open, so
// only sustained missing backs off. One fast-path hit resets the streak, the
// backoff, and any pending skip.
const shapeHuntStreak = 8

// shapeHuntSkip advances the hunt backoff: after each streak crossing the
// next 2n+1 documents skip shape resolution and take the exact lookup,
// capped so the steady hunt rate on a corpus the fast path never serves —
// all-distinct layouts under the sighting gate, non-flat roots, or many
// layouts alternating with the field's position — is one declined resolution
// per 64 documents, while a corpus that resumes clustering is re-served
// within the cap.
func shapeHuntSkip(backoff int) int {
	return min(2*backoff+1, 63)
}

// tapeSuffixClaimsKey reports whether any member past ord of the flat object
// at header could decode to the queried key spelling — the sole condition
// under which the member at ord is not Node.Get's last-duplicate answer. A
// later member is a claimant when its key is escaped (its decoded spelling
// cannot be judged from the stored words, exactly as the lookup scans treat
// escaped keys) or, on a key-hash-enriched tape, when its stored hash equals
// the query hash; a plain tape substitutes the raw span length as the
// pre-filter and byte-compares the rare length matches, so same-length
// neighbours cost one comparison, not a false claim. False claims are safe —
// the caller falls back to the exact lookup — so the hash and length tests
// stay pure pre-filters, and claims are rare enough that the enriched scan
// tests four members per iteration, tapeScanFlatHash's stride.
//
// Bounds: callers established header as a flat object of count members
// spanning 2*count+1 entries, with 0 <= ord < count; the scan touches key
// entries 2m+1 for m in (ord, count), all inside that span.
func tapeSuffixClaimsKey(src *byte, header *vibejson.IndexEntry, ord, count int, name string, queryHash uint32, rawLen uint32) bool {
	const escapedInfo = uint32(document.TapeFlagEscaped) << document.InfoFlagsShift
	m := ord + 1
	if header.KeysHashed() {
		for ; m+3 < count; m += 4 {
			k0 := entryAt(header, uintptr(2*m)+1)
			k1 := entryAt(header, uintptr(2*m)+3)
			k2 := entryAt(header, uintptr(2*m)+5)
			k3 := entryAt(header, uintptr(2*m)+7)
			if k0.Next == queryHash || k1.Next == queryHash ||
				k2.Next == queryHash || k3.Next == queryHash ||
				(k0.Info|k1.Info|k2.Info|k3.Info)&escapedInfo != 0 {
				return true
			}
		}
		for ; m < count; m++ {
			k := entryAt(header, uintptr(2*m)+1)
			if k.Next == queryHash || k.Info&escapedInfo != 0 {
				return true
			}
		}
		return false
	}
	for ; m < count; m++ {
		k := entryAt(header, uintptr(2*m)+1)
		if k.Info&escapedInfo != 0 {
			return true
		}
		if k.End-k.Start == rawLen && bytesEqualString(byteview.SliceRange(src, k.Start+1, k.End-1), name) {
			return true
		}
	}
	return false
}

// appendFieldGet appends one document's exact extraction: the compiled-key
// lookup on the document root, with absence and non-object roots appending
// the zero RawValue. It is the fallback all fused-loop misses share, and its
// semantics — root.Get with the query hashed once for the batch — are the
// contract the fast paths must match.
func appendFieldGet(dst []vibejson.RawValue, root vibejson.Node, key vibejson.CompiledKey) []vibejson.RawValue {
	if v, ok := root.GetCompiled(key); ok {
		return append(dst, v.Raw())
	}
	return append(dst, vibejson.RawValue{})
}

// AppendFields is [ShapeCache.AppendField] over several names in one pass,
// appending column-wise: for each names[j], one RawValue per document of s
// is appended to dst[j] in ordinal order under AppendField's exact
// per-document semantics, so every column grows by s.Len() values and row i
// of every column describes document i. Missing columns are appended to dst
// first (a nil dst works); columns beyond len(names) are untouched. It
// returns the extended dst.
//
// The columnar result is the engine layout: each field's values stay
// contiguous for filtering or aggregation, and callers reuse the columns'
// capacity across batches. Where AppendField proves each document
// positionally, the projection amortizes one shape resolution per document
// across all names — a fingerprint fold plus one verified fixed-offset read
// per name — which overtakes per-name suffix proofs as names grow; a
// document failing any per-name verification, or resolving to a shape
// lacking a name, takes the exact lookup for that name, under
// [FieldRef.In]'s contract and its documented residual deviation. Beyond
// dst's growth, the call allocates only its per-name state, independent of
// s.Len(). Shape-taped documents (Segment.ShapeTapes) bypass the fold: their
// proven shape resolves every name to a memoized ordinal and each column
// reads its value entry directly, under AppendField's exactness argument.
//
// AppendFields grows c and follows its concurrency rule: one cache per
// worker.
const shapeColumnStackFields = 16

func allocShapeOrds(cur []int32, buf *[shapeColumnStackFields]int32, n int) []int32 {
	if cur != nil {
		return cur
	}
	if n <= shapeColumnStackFields {
		return buf[:n]
	}
	return make([]int32, n)
}

func (c *ShapeCache) AppendFields(dst [][]vibejson.RawValue, s *Segment, names ...string) [][]vibejson.RawValue {
	for len(dst) < len(names) {
		dst = append(dst, nil)
	}
	if len(names) == 0 {
		return dst
	}
	var (
		keysBuf     [shapeColumnStackFields]vibejson.CompiledKey
		slotsBuf    [shapeColumnStackFields]fieldColumn
		tapeOrdsBuf [shapeColumnStackFields]int32
		keys        []vibejson.CompiledKey
		slots       []fieldColumn
	)
	if len(names) <= shapeColumnStackFields {
		keys = keysBuf[:len(names)]
		slots = slotsBuf[:len(names)]
	} else {
		keys = make([]vibejson.CompiledKey, len(names))
		slots = make([]fieldColumn, len(names))
	}
	for j, name := range names {
		keys[j] = vibejson.CompileKey(name)
	}
	// A single-slot inline cache with each name's position and raw spelling
	// in the inline shape — the fold amortizes across all names, so a second
	// slot buys the projection little. Ordinal -1 marks a name the shape
	// lacks, and anyPresent gates the resolution-free run for shapes with
	// none.
	var (
		rec        *ShapeRecord
		anyPresent bool
		hdrInfo    uint32
		hdrNext    uint32
		hdrCount   int
		streak     int
		backoff    int
		skip       int
		// The shape-taped inline cache: one proven ordinal per name for the
		// value-array documents, backed by stack storage up to 16 fields.
		tapeRec      *ShapeRecord
		tapeOrds     []int32
		templateRec  *DocumentTemplate
		templateOrds []int32
		templateBuf  [shapeColumnStackFields]int32
	)
	pureClassic := s.mappedDocs == nil && len(s.tapeRefs) == 0
	n := s.Len()
	for i := 0; i < n; i++ {
		if !pureClassic {
			if template, templateOK := s.TemplateAt(i); templateOK {
				if template != templateRec {
					templateRec = template
					templateOrds = allocShapeOrds(templateOrds, &templateBuf, len(names))
					for j := range keys {
						var hint storeTemplateFieldHint
						templateOrds[j] = int32(hint.lookup(templateRec, keys[j]))
					}
				}
				for j, ord := range templateOrds {
					if ord >= 0 {
						dst[j] = append(dst[j], s.templateRawValue(i, template, int(ord)))
					} else {
						dst[j] = append(dst[j], vibejson.RawValue{})
					}
				}
				continue
			}
			if r := s.ShapeTapeRefAt(i); r.Rec != nil {
				doc := s.DocAt(i)
				if r.Rec != tapeRec {
					tapeRec = r.Rec
					tapeOrds = allocShapeOrds(tapeOrds, &tapeOrdsBuf, len(names))
					for j := range keys {
						tapeOrds[j] = -1
						if o, ok := tapeRec.fieldOrd(keys[j].Key, keys[j].Hash); ok {
							tapeOrds[j] = int32(o)
						}
					}
				}
				for j, ord := range tapeOrds {
					if ord >= 0 {
						dst[j] = append(dst[j], s.shapeTapeRawValue(i, r, doc, int(ord)))
					} else {
						dst[j] = append(dst[j], vibejson.RawValue{})
					}
				}
				continue
			}
		}
		var root vibejson.Node
		if pureClassic {
			root = s.docs[i].Root()
		} else {
			root = s.DocAt(i).Root()
		}
		var shape Shape
		var ok bool
		switch e := root.Entry; {
		case e == nil:
			for j := range keys {
				dst[j] = append(dst[j], vibejson.RawValue{})
			}
			continue
		case skip > 0:
			// Hunting is backed off. Unlike AppendField's always-cheap
			// positional probe, the projection's fast path opens with the
			// fold, so a backed-off run skips even that and re-proves every
			// document exactly.
			skip--
			dst = appendFieldsGet(dst, s, i, root, keys)
			continue
		case rec == nil || e.Info&(document.InfoCountMask|document.InfoKindMask) != hdrInfo || e.Next != hdrNext:
			// Header foreign to the inline shape: a new layout, a non-flat
			// or non-object root, or the first document. Resolve gates and
			// folds from scratch.
			if streak >= shapeHuntStreak {
				backoff = shapeHuntSkip(backoff)
				skip = backoff
			}
			streak++
			shape, ok = c.Resolve(root)
		case !anyPresent:
			// The run's shape contains none of the names: the exact lookups
			// are the answer, with no resolution until the header changes.
			dst = appendFieldsGet(dst, s, i, root, keys)
			continue
		default:
			fp := c.fingerprint(root, hdrCount)
			if fp == rec.fingerprint {
				// Inline hit: one fold routed the document for every name.
				streak, backoff = 0, 0
				dst = appendFieldsResolved(dst, s, i, root, slots, keys)
				continue
			}
			// Same header words, foreign key sequence: re-route through the
			// table on the fingerprint already folded.
			if streak >= shapeHuntStreak {
				backoff = shapeHuntSkip(backoff)
				skip = backoff
			}
			streak++
			shape, ok = c.resolveFingerprint(root, hdrCount, fp)
		}
		if !ok {
			// Unresolved: not flat, too wide, or sighting-gated.
			dst = appendFieldsGet(dst, s, i, root, keys)
			continue
		}
		// Retarget the inline cache at the newly resolved shape and extract
		// this document through it.
		rec = shape.rec
		hdrInfo = rec.info
		hdrNext = rec.next
		hdrCount = len(rec.Fields)
		anyPresent = false
		for j := range keys {
			if ord, found := rec.fieldOrd(keys[j].Key, keys[j].Hash); found {
				slots[j] = fieldColumn{ord: int32(ord), raw: rec.Fields[ord].raw}
				anyPresent = true
			} else {
				slots[j] = fieldColumn{ord: -1}
			}
		}
		dst = appendFieldsResolved(dst, s, i, root, slots, keys)
	}
	return dst
}

// A fieldColumn is one name's slot in the projection's inline cache: the
// member ordinal in the inline shape, or -1 when the shape lacks the name,
// and the compiled raw spelling verified before every positional read.
type fieldColumn struct {
	raw string
	ord int32
}

// appendFieldsGet appends one document's exact extraction to every column,
// the projection loop's shared fallback.
func appendFieldsGet(dst [][]vibejson.RawValue, s *Segment, doc int, root vibejson.Node, keys []vibejson.CompiledKey) [][]vibejson.RawValue {
	for j := range keys {
		if value, ok := root.GetCompiled(keys[j]); ok {
			raw := value.Raw()
			if s.ValueDict {
				raw = s.valueRaw(doc, value.Entry.Start, raw)
			}
			dst[j] = append(dst[j], raw)
		} else {
			dst[j] = append(dst[j], vibejson.RawValue{})
		}
	}
	return dst
}

// appendFieldsResolved appends one shape-routed document to every column:
// each present name reads at its compiled offset after the same key-byte
// verification FieldRef.In performs — the caller's header gate and
// fingerprint route stand in for In's header compares — and each name the
// shape lacks, or whose verification fails, takes the exact lookup.
// Bounds: the caller established root as a flat object of the routed
// shape's exact width, and every present ordinal is below it.
func appendFieldsResolved(dst [][]vibejson.RawValue, s *Segment, doc int, root vibejson.Node, slots []fieldColumn, keys []vibejson.CompiledKey) [][]vibejson.RawValue {
	hasDict := s.ValueDict
	for j := range slots {
		if ord := slots[j].ord; ord >= 0 {
			ke := entryAt(root.Entry, uintptr(2*ord)+1)
			if bytesEqualString(byteview.SliceRange(root.Src, ke.Start+1, ke.End-1), slots[j].raw) {
				value := entryAt(ke, 1)
				raw := vibejson.RawValue{Src: byteview.SliceRange(root.Src, value.Start, value.End)}
				if hasDict {
					raw = s.valueRaw(doc, value.Start, raw)
				}
				dst[j] = append(dst[j], raw)
				continue
			}
		}
		dst[j] = appendFieldGet(dst[j], root, keys[j])
	}
	return dst
}
