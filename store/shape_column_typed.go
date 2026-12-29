package store

import (
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Typed corpus extraction: dense typed cells routed through fieldScan with
// exact Node.Int64/Float64/Bool semantics and zeroed invalid cells.

// A plain-integer number entry announces itself in one masked info-word
// compare: Number kind with the integer flag. Count bits are masked off —
// scalars leave them zero, but the mask keeps the test independent of that
// convention — and the escaped and key flags are zero on every number.
const (
	infoIntNumberMask = document.InfoKindMask | uint32(document.TapeFlagInt)<<document.InfoFlagsShift
	infoIntNumberBits = uint32(document.Number)<<document.InfoKindShift | uint32(document.TapeFlagInt)<<document.InfoFlagsShift
	infoBoolKindBits  = uint32(document.Bool) << document.InfoKindShift
)

func (c *ShapeCache) templateEntry(s *Segment, i int, template *DocumentTemplate, ord int) (*byte, *vibejson.IndexEntry) {
	src, span := s.templateRowSpanRaw(i, template, ord)
	c.wide = template.Index.Entries[ord]
	c.wide.Start, c.wide.End = span&0xffff, span>>16
	return &src[0], &c.wide
}

func (c *ShapeCache) shapeTapeEntry(s *Segment, i int, r ShapeTapeRef, ord int) (*byte, *vibejson.IndexEntry) {
	doc := s.DocAt(i)
	if r.Narrow {
		c.wide = s.NarrowAt(i, r, ord).widen()
		return &doc.Src[0], &c.wide
	}
	return &doc.Src[0], &doc.Entries[ord]
}

func (c *ShapeCache) evalFieldClassic(fs *fieldScan, root vibejson.Node, mode typedFieldMode) (int64, float64, bool, bool) {
	if root.Entry == nil {
		return 0, 0, false, false
	}
	if e := fs.next(c, root); e != nil {
		return evalTypedEntry(root.Src, e, mode)
	}
	if v, present := root.GetCompiled(fs.key); present {
		switch mode {
		case typedFieldInt64:
			n, ok := v.Int64()
			return n, 0, false, ok
		case typedFieldFloat64:
			f, ok := v.Float64()
			return 0, f, false, ok
		default:
			b, ok := v.Bool()
			return 0, 0, b, ok
		}
	}
	return 0, 0, false, false
}

type typedFieldMode uint8

const (
	typedFieldInt64 typedFieldMode = iota
	typedFieldFloat64
	typedFieldBool
)

func evalTypedEntry(src *byte, e *vibejson.IndexEntry, mode typedFieldMode) (int64, float64, bool, bool) {
	switch mode {
	case typedFieldInt64:
		if e.Info&infoIntNumberMask == infoIntNumberBits {
			n, ok := tapeInt64(src, e.Start, e.End)
			return n, 0, false, ok
		}
		n, ok := (vibejson.Node{Src: src, Entry: e}).Int64()
		return n, 0, false, ok
	case typedFieldFloat64:
		f, ok := (vibejson.Node{Src: src, Entry: e}).Float64()
		return 0, f, false, ok
	default:
		if e.Info&document.InfoKindMask == infoBoolKindBits {
			return 0, 0, byteview.SliceRange(src, e.Start, e.Start+1)[0] == 't', true
		}
		return 0, 0, false, false
	}
}

func (c *ShapeCache) evalFieldCompact(fs *fieldScan, s *Segment, i int, th *shapeTapeHint, templateHint *storeTemplateFieldHint, mode typedFieldMode) (int64, float64, bool, bool) {
	if template, templateOK := s.TemplateAt(i); templateOK {
		if ord := templateHint.lookup(template, fs.key); ord >= 0 {
			src, e := c.templateEntry(s, i, template, ord)
			return evalTypedEntry(src, e, mode)
		}
		return 0, 0, false, false
	}
	if r := s.ShapeTapeRefAt(i); r.Rec != nil {
		if ord := th.lookup(r.Rec, fs.key); ord >= 0 {
			src, e := c.shapeTapeEntry(s, i, r, int(ord))
			return evalTypedEntry(src, e, mode)
		}
		return 0, 0, false, false
	}
	return c.evalFieldClassic(fs, s.DocAt(i).Root(), mode)
}

func (c *ShapeCache) forEachTypedField(s *Segment, name string, mode typedFieldMode, emit func(i int64, f float64, b bool, ok bool)) {
	fs := newFieldScan(name)
	if s.mappedDocs == nil && len(s.tapeRefs) == 0 {
		for i := range s.docs {
			emit(c.evalFieldClassic(&fs, s.docs[i].Root(), mode))
		}
		return
	}
	var th shapeTapeHint
	var templateHint storeTemplateFieldHint
	docCount := s.Len()
	for i := range docCount {
		emit(c.evalFieldCompact(&fs, s, i, &th, &templateHint, mode))
	}
}

// AppendFieldInt64 resolves name against every document in s, appending one
// int64 cell and validity flag per document under [Node.Int64] semantics.
// Invalid cells are zero. One ShapeCache per worker.
func (c *ShapeCache) AppendFieldInt64(dst []int64, valid []bool, s *Segment, name string) ([]int64, []bool) {
	c.forEachTypedField(s, name, typedFieldInt64, func(n int64, _ float64, _ bool, ok bool) {
		if !ok {
			n = 0
		}
		dst = append(dst, n)
		valid = append(valid, ok)
	})
	return dst, valid
}

// AppendFieldFloat64 is [ShapeCache.AppendFieldInt64] with [Node.Float64]
// as the accessor: cells round through the same kernels a per-document read
// would — the integer fast path, the exact-multiply envelope, Eisel-Lemire,
// and strconv only for the spellings those defer on — bit-for-bit,
// negative zero included. A magnitude Float64 rejects yields (0, false),
// never the overflowed infinity.
//
// AppendFieldFloat64 grows c and follows its concurrency rule: one cache
// per worker.
func (c *ShapeCache) AppendFieldFloat64(dst []float64, valid []bool, s *Segment, name string) ([]float64, []bool) {
	c.forEachTypedField(s, name, typedFieldFloat64, func(_ int64, f float64, _ bool, ok bool) {
		if !ok {
			f = 0
		}
		dst = append(dst, f)
		valid = append(valid, ok)
	})
	return dst, valid
}

// Float64Aggregate is the result of one fused numeric field reduction.
// Count includes only cells for which Node.Float64 succeeds. Min and Max are
// meaningful when Count is non-zero.
type Float64Aggregate struct {
	Count int
	Sum   float64
	Min   float64
	Max   float64
}

// Add folds one value into the running count, sum, and min/max. The first Add
// seeds Min and Max from the value itself, so a zero Float64Aggregate is the
// correct empty accumulator and needs no separate initialization.
func (a *Float64Aggregate) Add(value float64) {
	a.merge(Float64Aggregate{Count: 1, Sum: value, Min: value, Max: value})
}

func (a *Float64Aggregate) merge(part Float64Aggregate) {
	if part.Count == 0 {
		return
	}
	if a.Count == 0 {
		a.Min, a.Max = part.Min, part.Max
	} else {
		if part.Min < a.Min {
			a.Min = part.Min
		}
		if part.Max > a.Max {
			a.Max = part.Max
		}
	}
	a.Sum += part.Sum
	a.Count += part.Count
}

// ReduceFieldFloat64 fuses top-level field routing, numeric conversion, and
// SUM/AVG/MIN/MAX state into one pass with no intermediate column. The result
// has exactly the same Float64 acceptance semantics as AppendFieldFloat64.
// c follows the ordinary one-cache-per-worker rule.
func (c *ShapeCache) ReduceFieldFloat64(s *Segment, name string) Float64Aggregate {
	var aggregate Float64Aggregate
	c.forEachTypedField(s, name, typedFieldFloat64, func(_ int64, f float64, _ bool, ok bool) {
		if ok {
			aggregate.Add(f)
		}
	})
	return aggregate
}

// AppendFieldBool is [ShapeCache.AppendFieldInt64] with [Node.Bool] as the
// accessor: a cell is true or false exactly for a JSON boolean value, and
// every other cell is (false, false).
//
// AppendFieldBool grows c and follows its concurrency rule: one cache per
// worker.
func (c *ShapeCache) AppendFieldBool(dst []bool, valid []bool, s *Segment, name string) ([]bool, []bool) {
	c.forEachTypedField(s, name, typedFieldBool, func(_ int64, _ float64, b bool, ok bool) {
		dst = append(dst, b)
		valid = append(valid, ok)
	})
	return dst, valid
}
