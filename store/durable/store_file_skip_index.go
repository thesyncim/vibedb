package durable

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// DataSkippingOp is one scalar comparison eligible for compact stripe
// min/max pruning. It is intentionally independent of SQL/query packages.
type DataSkippingOp uint8

const (
	DataSkippingEqual DataSkippingOp = iota
	DataSkippingLess
	DataSkippingLessEqual
	DataSkippingGreater
	DataSkippingGreaterEqual
	DataSkippingLike
	DataSkippingILike
	DataSkippingTokenContains
)

// DataSkippingTextMaxPatternBytes bounds one stored LIKE/ILIKE/token pattern
// inside DataSkippingFilter's reusable text probe arena.
const DataSkippingTextMaxPatternBytes = storeio.CompactPrimarySummaryMaxKeyBytes

// DataSkippingFilterMemoryBytes is the complete retained byte high-water for
// eight lower/upper extrema plus one fixed ordered-key probe. The probe has
// four extrema capacities so bounded source spellings cannot trigger a
// transient growth allocation before an oversized term is declined.
const DataSkippingFilterMemoryBytes int64 = (2*storeio.PageCatalogMaxSkipIndexes + 4) * storeio.CompactPrimarySummaryMaxKeyBytes

// DataSkippingPredicate is one planning-time path/literal comparison. Path is
// used only while matching the immutable catalog; the scan filter
// stores a byte-sized summary ordinal and canonical ordered scalar bytes.
// For DataSkippingLike, DataSkippingILike, and DataSkippingTokenContains,
// Pattern holds the unescaped SQL pattern or space-separated token query.
type DataSkippingPredicate struct {
	Path    string
	Op      DataSkippingOp
	Value   vibejson.Index
	Pattern string
}

type dataSkippingConstraint struct {
	ordinal        uint8
	hasLower       bool
	hasUpper       bool
	lowerInclusive bool
	upperInclusive bool
	lower          []byte
	upper          []byte
}

type dataSkippingTextConstraint struct {
	ordinal         uint8
	op              DataSkippingOp
	caseInsensitive bool
	pattern         []byte
	tokens          [][]byte
}

// DataSkippingFilter is a reusable, single-scan compact-stripe filter. Its
// zero value is ready for CompileDataSkippingFilter. All scan-time decisions
// use ordinals and bytewise canonical terms; strings never enter the hot path.
type DataSkippingFilter struct {
	constraints     [storeio.PageCatalogMaxSkipIndexes]dataSkippingConstraint
	count           int
	textConstraints [storeio.PageCatalogMaxSkipIndexes]dataSkippingTextConstraint
	textCount       int
	summaryCount    int
	arena           []byte
	probe           []byte
	textArena       []byte
	tokenBuf        [][]byte
	vsk1            *storeio.VSK1View
	vsk1LeafID      int
	vsk1HasColMap   bool
	vsk1ColMap      [storeio.PageCatalogMaxSkipIndexes]int
	skippedRows     uint64
	skippedStripes  uint64
	alwaysFalse     bool
}

// hasDataSkippingPath reports whether path is one of the table's
// persisted skip-index paths. The catalog is normalized and sorted when the
// table opens, so this is a bounded, allocation-free admission check
// used before a native integer scan. A nil or closed snapshot simply has no
// matching path.
func (s *Snapshot) hasDataSkippingPath(path string) bool {
	if s == nil || s.collection == nil || s.state == nil || path == "" {
		return false
	}
	_, found := slices.BinarySearch(s.collection.options.SkipIndexes, path)
	return found
}

// DataSkippingMetrics is the detached physical work avoided by one completed
// scan.
type DataSkippingMetrics struct {
	Rows    uint64
	Stripes uint64
}

// Metrics returns the last scan's detached skip counters.
func (f *DataSkippingFilter) Metrics() DataSkippingMetrics {
	if f == nil {
		return DataSkippingMetrics{}
	}
	return DataSkippingMetrics{Rows: f.skippedRows, Stripes: f.skippedStripes}
}

// CompileDataSkippingFilter matches planning predicates to the persisted skip
// catalog and canonicalizes their scalar bounds. false is a cost-free decline:
// no declared path was usable. dst retains its small extrema buffers for warm
// executions.
func (s *Snapshot) CompileDataSkippingFilter(
	dst *DataSkippingFilter,
	predicates []DataSkippingPredicate,
) (bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return false, ErrClosed
	}
	if s.live != nil {
		return false, nil
	}
	if dst == nil || len(s.collection.options.SkipIndexes) == 0 {
		return false, nil
	}
	for i := 0; i < dst.count; i++ {
		dst.constraints[i].hasLower = false
		dst.constraints[i].hasUpper = false
	}
	dst.count = 0
	for i := 0; i < dst.textCount; i++ {
		dst.textConstraints[i].pattern = nil
		dst.textConstraints[i].tokens = nil
	}
	dst.textCount = 0
	dst.tokenBuf = dst.tokenBuf[:0]
	dst.vsk1 = nil
	dst.vsk1LeafID = -1
	dst.vsk1HasColMap = false
	dst.summaryCount = len(s.collection.options.SkipIndexes)
	dst.skippedRows = 0
	dst.skippedStripes = 0
	dst.alwaysFalse = false

	for _, predicate := range predicates {
		if predicate.Op > DataSkippingTokenContains {
			continue
		}
		ordinal, found := slices.BinarySearch(
			s.collection.options.SkipIndexes, predicate.Path,
		)
		if !found || ordinal > int(^uint8(0)) {
			continue
		}
		if predicate.Op >= DataSkippingLike {
			dst.appendTextConstraint(uint8(ordinal), predicate)
			continue
		}
		component, scalar := primaryExactComponent(predicate.Value.Root().Raw())
		if !scalar || len(component.JSON) >
			2*storeio.CompactPrimarySummaryMaxKeyBytes {
			continue
		}
		var components [1]storeio.IndexTermComponent
		components[0] = component
		termBytes, sized := storeio.IndexTermKeyEncodedSize(components[:])
		if !sized || termBytes > storeio.CompactPrimarySummaryMaxKeyBytes {
			continue
		}
		dst.ensureArena()
		term, ok := storeio.AppendIndexTermKey(dst.probe[:0], components[:])
		if !ok || len(term) != termBytes {
			continue
		}
		dst.probe = term
		constraint := dst.constraint(uint8(ordinal))
		if constraint == nil {
			continue
		}
		switch predicate.Op {
		case DataSkippingEqual:
			mergeDataSkippingLower(constraint, term, true)
			mergeDataSkippingUpper(constraint, term, true)
		case DataSkippingLess:
			mergeDataSkippingUpper(constraint, term, false)
		case DataSkippingLessEqual:
			mergeDataSkippingUpper(constraint, term, true)
		case DataSkippingGreater:
			mergeDataSkippingLower(constraint, term, false)
		case DataSkippingGreaterEqual:
			mergeDataSkippingLower(constraint, term, true)
		default:
			continue
		}
	}
	for i := 0; i < dst.count; i++ {
		constraint := &dst.constraints[i]
		if !constraint.hasLower || !constraint.hasUpper {
			continue
		}
		order := bytes.Compare(constraint.lower, constraint.upper)
		if order > 0 || order == 0 &&
			(!constraint.lowerInclusive || !constraint.upperInclusive) {
			dst.alwaysFalse = true
			break
		}
	}
	return dst.count != 0, nil
}

// TextConstraintCount returns the number of compiled LIKE, ILIKE, or token
// predicates ready for an attached VSK1View.
func (f *DataSkippingFilter) TextConstraintCount() int {
	if f == nil {
		return 0
	}
	return f.textCount
}

// AttachVSK1 binds a validated VSK1 smart skip index and target leafID to f
// using identity ordinal-to-column mapping. When f has compiled text
// constraints and no min/max range constraints, AttachVSK1 activates a sentinel
// constraint so leafSkipper invokes mayContain without allocating.
func (f *DataSkippingFilter) AttachVSK1(view *storeio.VSK1View, leafID int) bool {
	return f.AttachVSK1WithColMap(view, leafID, nil)
}

// AttachVSK1WithColMap binds a validated VSK1 smart skip index and target
// leafID to f using colMap[ordinal] = vsk1ColID (nil means identity).
func (f *DataSkippingFilter) AttachVSK1WithColMap(
	view *storeio.VSK1View,
	leafID int,
	colMap []int,
) bool {
	if f == nil {
		return false
	}
	f.vsk1 = view
	f.vsk1LeafID = leafID
	f.vsk1HasColMap = false
	if view == nil {
		return f.count != 0
	}
	if len(colMap) > 0 {
		f.vsk1HasColMap = true
		for i := range f.vsk1ColMap {
			if i < len(colMap) {
				f.vsk1ColMap[i] = colMap[i]
			} else {
				f.vsk1ColMap[i] = -1
			}
		}
	}
	if f.textCount > 0 && f.count == 0 {
		f.constraints[0].hasLower = false
		f.constraints[0].hasUpper = false
		f.count = 1
	}
	return f.count != 0 || f.textCount > 0
}

// CompileVSK1Filter compiles LIKE, ILIKE, and token predicates against
// colPaths and attaches view for leaf pruning via MayContainLeaf.
func (f *DataSkippingFilter) CompileVSK1Filter(
	view *storeio.VSK1View,
	colPaths []string,
	predicates []DataSkippingPredicate,
) bool {
	if f == nil {
		return false
	}
	for i := 0; i < f.count; i++ {
		f.constraints[i].hasLower = false
		f.constraints[i].hasUpper = false
	}
	f.count = 0
	for i := 0; i < f.textCount; i++ {
		f.textConstraints[i].pattern = nil
		f.textConstraints[i].tokens = nil
	}
	f.textCount = 0
	f.tokenBuf = f.tokenBuf[:0]
	f.summaryCount = 0
	f.skippedRows = 0
	f.skippedStripes = 0
	f.alwaysFalse = false
	f.vsk1 = view
	f.vsk1LeafID = -1
	f.vsk1HasColMap = false

	for _, predicate := range predicates {
		if predicate.Op < DataSkippingLike || predicate.Op > DataSkippingTokenContains {
			continue
		}
		ordinal := slices.Index(colPaths, predicate.Path)
		if ordinal < 0 || ordinal > int(^uint8(0)) {
			continue
		}
		f.appendTextConstraint(uint8(ordinal), predicate)
	}
	return f.textCount > 0 && view != nil
}

func (f *DataSkippingFilter) ensureTextArena() {
	const wantArena = storeio.PageCatalogMaxSkipIndexes * DataSkippingTextMaxPatternBytes
	if cap(f.textArena) < wantArena {
		f.textArena = make([]byte, wantArena)
	}
	if cap(f.tokenBuf) < storeio.PageCatalogMaxSkipIndexes*16 {
		f.tokenBuf = make([][]byte, 0, storeio.PageCatalogMaxSkipIndexes*16)
	}
}

func (f *DataSkippingFilter) appendTextConstraint(ordinal uint8, predicate DataSkippingPredicate) {
	if f.textCount >= len(f.textConstraints) {
		return
	}
	var patBytes []byte
	if predicate.Pattern != "" {
		if len(predicate.Pattern) > DataSkippingTextMaxPatternBytes {
			return
		}
		f.ensureTextArena()
		slot := f.textCount
		start := slot * DataSkippingTextMaxPatternBytes
		end := start + len(predicate.Pattern)
		patBytes = f.textArena[start:end]
		copy(patBytes, predicate.Pattern)
	} else {
		raw := predicate.Value.Root().Raw().Bytes()
		if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
			return
		}
		inner := raw[1 : len(raw)-1]
		if len(inner) == 0 || len(inner) > DataSkippingTextMaxPatternBytes || bytes.IndexByte(inner, '\\') >= 0 {
			return
		}
		f.ensureTextArena()
		slot := f.textCount
		start := slot * DataSkippingTextMaxPatternBytes
		end := start + len(inner)
		patBytes = f.textArena[start:end]
		copy(patBytes, inner)
	}
	slot := f.textCount
	buf := patBytes

	tc := &f.textConstraints[slot]
	tc.ordinal = ordinal
	tc.op = predicate.Op
	tc.caseInsensitive = predicate.Op == DataSkippingILike
	tc.pattern = buf
	tc.tokens = nil

	if predicate.Op == DataSkippingTokenContains {
		tokStart := len(f.tokenBuf)
		i := 0
		for i < len(buf) {
			b := buf[i]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
				buf[i] = b
			}
			if !((b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_') {
				i++
				continue
			}
			s := i
			for i < len(buf) {
				c := buf[i]
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
					buf[i] = c
				}
				if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
					break
				}
				i++
			}
			if i-s >= storeio.VSK1TokenMinLen {
				f.tokenBuf = append(f.tokenBuf, buf[s:i])
			}
		}
		if len(f.tokenBuf) == tokStart {
			return
		}
		tc.tokens = f.tokenBuf[tokStart:]
	}
	f.textCount++
}

func (f *DataSkippingFilter) ensureArena() {
	if f == nil || cap(f.arena) == int(DataSkippingFilterMemoryBytes) &&
		cap(f.probe) == 4*storeio.CompactPrimarySummaryMaxKeyBytes {
		return
	}
	f.arena = make([]byte, int(DataSkippingFilterMemoryBytes))
	for i := range f.constraints {
		start := 2 * i * storeio.CompactPrimarySummaryMaxKeyBytes
		middle := start + storeio.CompactPrimarySummaryMaxKeyBytes
		end := middle + storeio.CompactPrimarySummaryMaxKeyBytes
		f.constraints[i].lower = f.arena[start:start:middle]
		f.constraints[i].upper = f.arena[middle:middle:end]
	}
	probe := 2 * storeio.PageCatalogMaxSkipIndexes *
		storeio.CompactPrimarySummaryMaxKeyBytes
	f.probe = f.arena[probe:probe:cap(f.arena)]
}

func (f *DataSkippingFilter) constraint(ordinal uint8) *dataSkippingConstraint {
	for i := 0; i < f.count; i++ {
		if f.constraints[i].ordinal == ordinal {
			return &f.constraints[i]
		}
	}
	if f.count == len(f.constraints) {
		return nil
	}
	constraint := &f.constraints[f.count]
	if cap(constraint.lower) != storeio.CompactPrimarySummaryMaxKeyBytes ||
		cap(constraint.upper) != storeio.CompactPrimarySummaryMaxKeyBytes {
		return nil
	}
	constraint.ordinal = ordinal
	constraint.hasLower = false
	constraint.hasUpper = false
	f.count++
	return constraint
}

func mergeDataSkippingLower(
	constraint *dataSkippingConstraint,
	term []byte,
	inclusive bool,
) {
	if !constraint.hasLower {
		constraint.lower = append(constraint.lower[:0], term...)
		constraint.hasLower = true
		constraint.lowerInclusive = inclusive
		return
	}
	order := bytes.Compare(term, constraint.lower)
	if order > 0 {
		constraint.lower = append(constraint.lower[:0], term...)
		constraint.lowerInclusive = inclusive
	} else if order == 0 {
		constraint.lowerInclusive = constraint.lowerInclusive && inclusive
	}
}

func mergeDataSkippingUpper(
	constraint *dataSkippingConstraint,
	term []byte,
	inclusive bool,
) {
	if !constraint.hasUpper {
		constraint.upper = append(constraint.upper[:0], term...)
		constraint.hasUpper = true
		constraint.upperInclusive = inclusive
		return
	}
	order := bytes.Compare(term, constraint.upper)
	if order < 0 {
		constraint.upper = append(constraint.upper[:0], term...)
		constraint.upperInclusive = inclusive
	} else if order == 0 {
		constraint.upperInclusive = constraint.upperInclusive && inclusive
	}
}

func (f *DataSkippingFilter) checkVSK1Leaf(leafID int) bool {
	if f == nil || f.vsk1 == nil || leafID < 0 || leafID >= f.vsk1.NumLeaves() {
		return true
	}
	for i := 0; i < f.textCount; i++ {
		tc := &f.textConstraints[i]
		colID := int(tc.ordinal)
		if f.vsk1HasColMap {
			colID = f.vsk1ColMap[tc.ordinal]
		}
		if colID < 0 || colID >= f.vsk1.NumCols() {
			continue
		}
		switch tc.op {
		case DataSkippingLike, DataSkippingILike:
			if !f.vsk1.MayContainLikePattern(leafID, colID, tc.pattern, tc.caseInsensitive) {
				return false
			}
		case DataSkippingTokenContains:
			if !f.vsk1.MayContainAllTokens(leafID, colID, tc.tokens) {
				return false
			}
		}
	}
	return true
}

// MayContainLeaf checks both compact stripe min/max bounds (when stripe is
// non-nil) and any attached VSK1 token/trigram/LIKE constraints for leafID.
// Safe for concurrent callers and 0 allocs warm.
func (f *DataSkippingFilter) MayContainLeaf(
	leafID int,
	stripe *storeio.CompactPrimaryStripeView,
) (bool, error) {
	if f == nil {
		return true, nil
	}
	if f.alwaysFalse {
		return false, nil
	}
	if stripe != nil {
		if f.summaryCount > 0 && stripe.SummaryCount() != f.summaryCount {
			return false, fmt.Errorf(
				"%w: compact summary catalog count=%d want=%d",
				storeio.ErrCommonPrimaryLeafCorrupt,
				stripe.SummaryCount(), f.summaryCount,
			)
		}
		for i := 0; i < f.count; i++ {
			constraint := &f.constraints[i]
			if !constraint.hasLower && !constraint.hasUpper {
				continue
			}
			minimum, maximum, valid := stripe.Summary(int(constraint.ordinal))
			if !valid {
				continue
			}
			if constraint.hasLower {
				order := bytes.Compare(maximum, constraint.lower)
				if order < 0 || order == 0 && !constraint.lowerInclusive {
					return false, nil
				}
			}
			if constraint.hasUpper {
				order := bytes.Compare(minimum, constraint.upper)
				if order > 0 || order == 0 && !constraint.upperInclusive {
					return false, nil
				}
			}
		}
	}
	if !f.checkVSK1Leaf(leafID) {
		return false, nil
	}
	return true, nil
}

func (f *DataSkippingFilter) mayContain(
	stripe *storeio.CompactPrimaryStripeView,
) (bool, error) {
	if f == nil {
		return true, nil
	}
	return f.MayContainLeaf(f.vsk1LeafID, stripe)
}
