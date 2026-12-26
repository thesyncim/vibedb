package storeio

import "encoding/binary"

const (
	// A unified leaf may name up to 255 templates, but ordered workloads usually
	// alternate among a very small shape set. Eight compact direct-mapped
	// entries cover that set without a search loop or an allocation. A collision
	// merely replaces an unproven candidate; rendering remains complete.
	unifiedRendererPlanCache = 8

	// Templates through sixteen scalar holes use predecoded static spans. The
	// bound keeps every renderer stack-resident and small; wider documents retain
	// the complete admitted generic renderer below.
	unifiedRendererPlannedHoles = 16
)

type unifiedPrimaryRenderPlan struct {
	template unifiedTemplateView
	// staticEnds retains one native cumulative end per skeleton segment. Both
	// planned executors consume segments in order and carry the prior end in a
	// register, so this needs one load per span without packed start/end pairs.
	staticEnds [unifiedRendererPlannedHoles + 1]uint32
	epoch      uint32
	id         uint8
	plannable  bool
	fast       bool
	// scanShape is learned from the first row that reaches the broad ordered
	// document specialization. Zero is untried, one is admitted, and two keeps
	// a mismatching template on the generic planned executor for the rest of the
	// leaf. It is a performance hint only; every attempted row rechecks tags.
	scanShape uint8
}

func (p *unifiedPrimaryRenderPlan) appendStatic(
	dst []byte,
	previous uint32,
	segment int,
) ([]byte, uint32) {
	end := p.staticEnds[segment]
	return append(dst, p.template.static[previous:end]...), end
}

// unifiedPrimaryRowRenderer is the sequential-scan resolver for one admitted
// unified leaf. Reset resolves the dictionary directory once per leaf. Append
// retains eight compact admitted template plans because lexical rows can
// alternate among a handful of shapes (for example, array arities) rather
// than repeat one template. Common bounded templates also decode their static
// segment table once per leaf instead of once per row. All storage is fixed
// and caller-owned.
type unifiedPrimaryRowRenderer struct {
	view             CommonPrimaryUnifiedLeafView
	dictionaryData   []byte
	dictionaryBounds [unifiedTokenDictLimit + 1]uint32
	plans            [unifiedRendererPlanCache]unifiedPrimaryRenderPlan
	threeStatic      [4][]byte
	epoch            uint32
	threeTemplateID  uint8
	threeTemplateSet bool
}

func (r *unifiedPrimaryRowRenderer) Reset(
	view CommonPrimaryUnifiedLeafView,
) {
	r.view = view
	r.epoch++
	r.threeTemplateSet = false
	if r.epoch == 0 {
		// Preserve the epoch-zero empty marker after uint32 wrap. This is not a
		// practical scan cadence, but keeping the cache proof total is cheap.
		r.plans = [unifiedRendererPlanCache]unifiedPrimaryRenderPlan{}
		r.epoch = 1
	}
	r.dictionaryData =
		view.env.payload[view.dictionaryData:view.heapStart:view.heapStart]
	r.dictionaryBounds[0] = 0
	for id := 0; id < view.dictionaryCount; id++ {
		end := binary.LittleEndian.Uint32(
			view.env.payload[view.dictionaryDir+id*4:],
		)
		r.dictionaryBounds[id+1] = end
	}
}

// resetRenderPlan keeps template admission off Append's common path. It runs
// only on a direct-map miss.
func (r *unifiedPrimaryRowRenderer) resetRenderPlan(
	plan *unifiedPrimaryRenderPlan,
	templateID uint8,
) *unifiedPrimaryRenderPlan {
	entry := r.view.admittedTemplateEntry(int(templateID))
	plan.template = entry
	plan.epoch = r.epoch
	plan.id = templateID
	plan.plannable = entry.holes <= unifiedRendererPlannedHoles
	plan.fast = false
	plan.scanShape = 0
	return plan
}

func (r *unifiedPrimaryRowRenderer) prepareThreeStatic(
	entry unifiedTemplateView,
	templateID uint8,
) {
	var previous uint32
	for segment := range r.threeStatic {
		end := binary.LittleEndian.Uint32(entry.ends[segment*4:])
		r.threeStatic[segment] = entry.static[previous:end:end]
		previous = end
	}
	r.threeTemplateID = templateID
	r.threeTemplateSet = true
}

// prepareRenderPlan decodes a bounded template's static boundaries after a
// direct-map hit proves reuse. A one-row or collision-heavy stream therefore
// pays only the old generic renderer, while recurring shapes specialize on
// their second occurrence.
func (r *unifiedPrimaryRowRenderer) prepareRenderPlan(
	plan *unifiedPrimaryRenderPlan,
) {
	entry := plan.template
	for segment := 0; segment <= entry.holes; segment++ {
		plan.staticEnds[segment] = binary.LittleEndian.Uint32(
			entry.ends[segment*4:],
		)
	}
	plan.fast = true
}

// appendUnifiedStringToken emits one admitted dictionary or literal token.
// Returns ok=false for non-string tags so specialized executors can bail out.
func appendUnifiedStringToken(
	dst, body []byte,
	cursor int,
	dictData []byte,
	dictBounds *[unifiedTokenDictLimit + 1]uint32,
) ([]byte, int, bool) {
	tag := body[cursor]
	cursor++
	switch {
	case tag < unifiedTokenDictLimit:
		start := dictBounds[tag]
		end := dictBounds[int(tag)+1]
		return append(dst, dictData[start:end]...), cursor, true
	case tag >= unifiedTokenShortBase && tag < unifiedTokenShortBase+unifiedTokenShortMax:
		length := int(tag-unifiedTokenShortBase) + 1
		return append(dst, body[cursor:cursor+length]...), cursor + length, true
	case tag == unifiedTokenLongLiteral:
		length, n, _ := readUnifiedTokenUvarint(body[cursor:])
		cursor += n
		return append(dst, body[cursor:cursor+int(length)]...), cursor + int(length), true
	default:
		return dst, cursor, false
	}
}

// appendUnifiedToken emits one admitted token of any supported class.
func appendUnifiedToken(
	dst, body []byte,
	cursor int,
	dictData []byte,
	dictBounds *[unifiedTokenDictLimit + 1]uint32,
) ([]byte, int) {
	tag := body[cursor]
	cursor++
	switch {
	case tag < unifiedTokenDictLimit:
		start := dictBounds[tag]
		end := dictBounds[int(tag)+1]
		return append(dst, dictData[start:end]...), cursor
	case tag >= unifiedTokenShortBase && tag < unifiedTokenShortBase+unifiedTokenShortMax:
		length := int(tag-unifiedTokenShortBase) + 1
		return append(dst, body[cursor:cursor+length]...), cursor + length
	case tag == unifiedTokenLongLiteral:
		length, n, _ := readUnifiedTokenUvarint(body[cursor:])
		cursor += n
		return append(dst, body[cursor:cursor+int(length)]...), cursor + int(length)
	case tag == unifiedTokenTrue:
		return append(dst, "true"...), cursor
	case tag == unifiedTokenFalse:
		return append(dst, "false"...), cursor
	case tag == unifiedTokenNull:
		return append(dst, "null"...), cursor
	case tag == unifiedTokenInt:
		value, n := DecodeZigzagVarint(body[cursor:])
		return AppendCanonicalInt(dst, value), cursor + n
	default:
		return dst, cursor
	}
}

// Append reconstructs one admitted inline row using Reset's leaf-local
// resolver state. Page admission has already proved every body and directory
// bound, so this is intentionally branch-light and fail-free.
func (r *unifiedPrimaryRowRenderer) Append(dst, body []byte) []byte {
	if body[0] == unifiedRowTrivial {
		return append(dst, body[1:]...)
	}
	templateID := body[0]
	slot := templateID & (unifiedRendererPlanCache - 1)
	plan := &r.plans[slot]
	if plan.epoch != r.epoch || plan.id != templateID {
		plan = r.resetRenderPlan(plan, templateID)
	} else if plan.plannable && !plan.fast {
		r.prepareRenderPlan(plan)
	}
	// Three scalar holes are the dominant document shape in ordered scans.
	// Its overwhelmingly common token signature is two canonical integers
	// followed by a short string. Recognize the admitted signature before
	// touching dst, then render it without the generic per-hole loop and
	// switch. Other signatures retain the complete generic path below.
	if plan.template.holes == 3 {
		if !r.threeTemplateSet || r.threeTemplateID != templateID {
			r.prepareThreeStatic(plan.template, templateID)
		}
	}
	if plan.template.holes == 3 && body[1] == unifiedTokenInt {
		value0, n0 := DecodeZigzagVarint(body[2:])
		token1 := 2 + n0
		if body[token1] == unifiedTokenInt {
			value1, n1 := DecodeZigzagVarint(body[token1+1:])
			token2 := token1 + 1 + n1
			tag2 := body[token2]
			if tag2 >= unifiedTokenShortBase &&
				tag2 < unifiedTokenShortBase+unifiedTokenShortMax {
				length2 := int(tag2-unifiedTokenShortBase) + 1
				literal2 := token2 + 1
				if literal2+length2 == len(body) {
					dst = append(dst, r.threeStatic[0]...)
					dst = AppendCanonicalInt(dst, value0)
					dst = append(dst, r.threeStatic[1]...)
					dst = AppendCanonicalInt(dst, value1)
					dst = append(dst, r.threeStatic[2]...)
					dst = append(dst, body[literal2:]...)
					return append(dst, r.threeStatic[3]...)
				}
			}
		}
	}
	if plan.fast && plan.template.holes >= 11 &&
		plan.template.holes <= 13 && plan.scanShape != 2 {
		base := len(dst)
		if rendered, ok := r.appendOrderedDocumentShape(dst, body, plan); ok {
			plan.scanShape = 1
			return rendered
		}
		plan.scanShape = 2
		dst = dst[:base]
	}
	if plan.fast {
		return r.appendPlanned(dst, body, plan)
	}
	entry := plan.template
	cursor := 1
	segPrevious := 0
	for hole := 0; hole < entry.holes; hole++ {
		segEnd := int(binary.LittleEndian.Uint32(entry.ends[hole*4:]))
		dst = append(dst, entry.static[segPrevious:segEnd]...)
		segPrevious = segEnd
		dst, cursor = appendUnifiedToken(dst, body, cursor, r.dictionaryData, &r.dictionaryBounds)
	}
	return append(dst, entry.static[segPrevious:]...)
}

// appendOrderedDocumentShape is a schema-neutral specialization for a common
// scalar signature: boolean, string, integer, five strings, integer, then two
// to four strings. Object key names and static spellings remain entirely in
// the admitted template; only the row's token classes select this executor.
// A mismatch returns false and the caller immediately re-renders through the
// complete planned path, then disables this hint for that template/leaf.
func (r *unifiedPrimaryRowRenderer) appendOrderedDocumentShape(
	dst, body []byte,
	plan *unifiedPrimaryRenderPlan,
) ([]byte, bool) {
	var staticPrevious uint32
	var ok bool
	dst, staticPrevious = plan.appendStatic(dst, staticPrevious, 0)
	cursor := 1
	switch body[cursor] {
	case unifiedTokenTrue:
		dst = append(dst, "true"...)
	case unifiedTokenFalse:
		dst = append(dst, "false"...)
	default:
		return dst, false
	}
	cursor++

	dst, staticPrevious = plan.appendStatic(dst, staticPrevious, 1)
	dst, cursor, ok = appendUnifiedStringToken(dst, body, cursor, r.dictionaryData, &r.dictionaryBounds)
	if !ok {
		return dst, false
	}
	dst, staticPrevious = plan.appendStatic(dst, staticPrevious, 2)
	if body[cursor] != unifiedTokenInt {
		return dst, false
	}
	value, n := DecodeZigzagVarint(body[cursor+1:])
	cursor += n + 1
	dst = AppendCanonicalInt(dst, value)

	for hole := 3; hole < 8; hole++ {
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole)
		dst, cursor, ok = appendUnifiedStringToken(dst, body, cursor, r.dictionaryData, &r.dictionaryBounds)
		if !ok {
			return dst, false
		}
	}
	dst, staticPrevious = plan.appendStatic(dst, staticPrevious, 8)
	if body[cursor] != unifiedTokenInt {
		return dst, false
	}
	value, n = DecodeZigzagVarint(body[cursor+1:])
	cursor += n + 1
	dst = AppendCanonicalInt(dst, value)

	for hole := 9; hole < plan.template.holes; hole++ {
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole)
		dst, cursor, ok = appendUnifiedStringToken(dst, body, cursor, r.dictionaryData, &r.dictionaryBounds)
		if !ok {
			return dst, false
		}
	}
	if cursor != len(body) {
		return dst, false
	}
	dst, _ = plan.appendStatic(dst, staticPrevious, plan.template.holes)
	return dst, true
}

// appendPlanned renders a common bounded template from predecoded static
// spans. The token tags remain the signature: every row may independently use
// a dictionary, literal, typed constant, or integer spelling at each scalar
// position. Admission proved the stream, so this executor needs no speculative
// schema assumptions and the arbitrary-shape path stays available below.
func (r *unifiedPrimaryRowRenderer) appendPlanned(
	dst, body []byte,
	plan *unifiedPrimaryRenderPlan,
) []byte {
	cursor := 1
	holes := plan.template.holes
	dictionaryData := r.dictionaryData
	dictionaryBounds := &r.dictionaryBounds
	hole := 0
	var staticPrevious uint32
	for ; hole+4 <= holes; hole += 4 {
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole)
		dst, cursor = appendUnifiedToken(dst, body, cursor, dictionaryData, dictionaryBounds)
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole+1)
		dst, cursor = appendUnifiedToken(dst, body, cursor, dictionaryData, dictionaryBounds)
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole+2)
		dst, cursor = appendUnifiedToken(dst, body, cursor, dictionaryData, dictionaryBounds)
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole+3)
		dst, cursor = appendUnifiedToken(dst, body, cursor, dictionaryData, dictionaryBounds)
	}
	for ; hole < holes; hole++ {
		dst, staticPrevious = plan.appendStatic(dst, staticPrevious, hole)
		dst, cursor = appendUnifiedToken(dst, body, cursor, dictionaryData, dictionaryBounds)
	}
	dst, _ = plan.appendStatic(dst, staticPrevious, holes)
	return dst
}
