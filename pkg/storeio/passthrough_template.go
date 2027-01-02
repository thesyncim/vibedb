package storeio

import (
	"bytes"
	"math/bits"
	"net/netip"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/templatepage"
	"github.com/thesyncim/vibemem/memlife"
)

type tplFilterScratch struct {
	sc      templatepage.FilterScratch
	first   [40]byte
	second  [36]byte
	maxRows int
}

var tplFilterScratchPool = memlife.NewPool[tplFilterScratch](nil, func(s *tplFilterScratch) bool {
	return s.maxRows <= CompactPrimaryStripeMaxRows
})

func (r *RawStreamView) templateUUIDBytes(row int) ([16]byte, bool) {
	var out [16]byte
	p, ok := r.st.TemplatePage()
	if !ok {
		return out, false
	}
	n, isNull, err := p.RowLen(row)
	if err != nil || isNull || n != 36 {
		return out, false
	}
	var buf [36]byte
	text, isNull, err := p.AppendRow(row, buf[:0])
	if err != nil || isNull {
		return out, false
	}
	_, ok = structural.ParseUUIDStrict(out[:], text)
	return out, ok
}

func (r *RawStreamView) templateIPv4Bytes(row int) ([4]byte, bool) {
	var out [4]byte
	p, ok := r.st.TemplatePage()
	if !ok {
		return out, false
	}
	n, isNull, err := p.RowLen(row)
	if err != nil || isNull || n < 7 || n > 15 {
		return out, false
	}
	var buf [15]byte
	text, isNull, err := p.AppendRow(row, buf[:0])
	if err != nil || isNull {
		return out, false
	}
	return structural.ParseIPv4Strict(text)
}

func (r *RawStreamView) evalTemplateIPEq(dst []uint32, addr [16]byte, size uint8, collect bool) ([]uint32, int, error) {
	dst = dst[:0]
	p, ok := r.st.TemplatePage()
	if !ok || p.RowCount() != r.rows {
		return dst, 0, ErrRawStreamInvalid
	}
	if r.rows == 0 {
		return dst, 0, nil
	}
	sc := tplFilterScratchPool.Get()
	var canon []byte
	if size == 4 {
		var a4 [4]byte
		copy(a4[:], addr[:4])
		canon = netip.AddrFrom4(a4).AppendTo(sc.first[:0])
	} else {
		canon = netip.AddrFrom16(addr).AppendTo(sc.first[:0])
	}
	out, matched, err := evalTemplateEq(dst, p, sc, canon, nil, collect)
	tplFilterScratchPool.Put(sc)
	return out, matched, err
}

func (r *RawStreamView) evalTemplateUUIDEq(dst []uint32, uuid [16]byte, collect bool) ([]uint32, int, error) {
	dst = dst[:0]
	p, ok := r.st.TemplatePage()
	if !ok || p.RowCount() != r.rows {
		return dst, 0, ErrRawStreamInvalid
	}
	if r.rows == 0 {
		return dst, 0, nil
	}
	sc := tplFilterScratchPool.Get()
	lower := structural.FormatUUID(sc.first[:0], uuid[:], false)
	upper := structural.FormatUUID(sc.second[:0], uuid[:], true)
	if bytes.Equal(lower, upper) {
		upper = nil
	}
	out, matched, err := evalTemplateEq(dst, p, sc, lower, upper, collect)
	tplFilterScratchPool.Put(sc)
	return out, matched, err
}

func evalTemplateEq(dst []uint32, p *templatepage.Page, sc *tplFilterScratch, first, second []byte, collect bool) ([]uint32, int, error) {
	rows := p.RowCount()
	words := templatepage.BitsetWords(rows)
	var stackBits, stackAlt [64]uint64
	bitsBuf := stackBits[:0]
	if words <= len(stackBits) {
		bitsBuf = stackBits[:words]
	} else {
		bitsBuf = make([]uint64, words)
	}

	if rows > sc.maxRows {
		sc.maxRows = rows
	}
	exact, err := p.EvalPredicate(templatepage.Eq(first), bitsBuf, &sc.sc)
	if err == nil && second != nil {
		altBuf := stackAlt[:0]
		if words <= len(stackAlt) {
			altBuf = stackAlt[:words]
		} else {
			altBuf = make([]uint64, words)
		}
		var ex2 bool
		ex2, err = p.EvalPredicate(templatepage.Eq(second), altBuf, &sc.sc)
		exact = exact && ex2
		if err == nil {
			for i := range words {
				bitsBuf[i] |= altBuf[i]
			}
		}
	}
	if err != nil {
		return dst[:0], 0, ErrRawStreamInvalid
	}

	if exact {
		if !collect {
			matched := 0
			for _, w := range bitsBuf {
				matched += bits.OnesCount64(w)
			}
			return dst, matched, nil
		}
		for wi, w := range bitsBuf {
			base := wi << 6
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				dst = append(dst, uint32(base+tz))
				w &= w - 1
			}
		}
		return dst, len(dst), nil
	}

	// Conservative fallback if EvalPredicate reports exact == false.
	matched := 0
	var rowBuf [40]byte
	for wi, w := range bitsBuf {
		base := wi << 6
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			row := base + tz
			w &= w - 1
			n, isNull, rerr := p.RowLen(row)
			if rerr != nil || isNull {
				return dst[:0], 0, ErrRawStreamInvalid
			}
			if n != len(first) {
				continue
			}
			text, isNull, rerr := p.AppendRow(row, rowBuf[:0])
			if rerr != nil || isNull {
				return dst[:0], 0, ErrRawStreamInvalid
			}
			if bytes.Equal(text, first) || (second != nil && bytes.Equal(text, second)) {
				if collect {
					dst = append(dst, uint32(row))
				} else {
					matched++
				}
			}
		}
	}
	return dst, matched, nil
}
