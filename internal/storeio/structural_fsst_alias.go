package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/structuralfsst"
)

const (
	fsstEscapeCode = structuralfsst.EscapeCode
	fsstMaxSymbols = structuralfsst.MaxSymbols
	fsstMaxSymLen  = structuralfsst.MaxSymLen
)

type fsstSymbol struct {
	val uint64
	len uint8
}

type fsstCachedDecoder struct {
	symCnt uint16
	syms   [256]uint64
	lens   [256]uint8
}

type fsstDecoder struct {
	syms    [256]uint64
	lens    [256]uint8
	symCnt  int
	offsets rawOffsetIndex
	data    []byte
}

type fsstTable struct {
	inner structuralfsst.Table
	vals  [fsstMaxSymbols]uint64
	lens  [fsstMaxSymbols]uint8
	count int
}

type fsstScratch struct {
	inner    structuralfsst.Scratch
	table    fsstTable
	sample   [][]byte
	compBuf  []byte
	compLens []int
	hintBody []byte
}

func mapStructuralFSSTErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, structuralfsst.ErrStructuralCorrupt):
		return ErrStructuralCorrupt
	case errors.Is(err, structuralfsst.ErrStructuralRowOutOfRange):
		return ErrStructuralRowOutOfRange
	case errors.Is(err, structuralfsst.ErrStructuralWrongKind):
		return ErrStructuralWrongKind
	default:
		return err
	}
}

func fromFSSTOffsets(idx structuralfsst.OffsetIndex) rawOffsetIndex {
	return rawOffsetIndex{
		lenWidth: idx.LenWidth(),
		rows:     idx.Rows(),
		bases:    idx.Bases(),
		lens:     idx.Lens(),
	}
}

func fsstMask(l uint8) uint64 {
	return structuralfsst.Mask(l)
}

func loadUpTo8(src []byte) uint64 {
	return structuralfsst.LoadUpTo8(src)
}

func fsstSymbolHeaderSize(body []byte) int {
	return structuralfsst.SymbolHeaderSize(body)
}

func fsstSerializedHeader(src []byte) ([]byte, bool) {
	return structuralfsst.SerializedHeader(src)
}

func fsstDecodeWithTables(dst, src []byte, syms *[256]uint64, lens *[256]uint8) []byte {
	return structuralfsst.DecodeWithTables(dst, src, syms, lens)
}

func buildFSSTSampleInto(dst, rows [][]byte) [][]byte {
	return structuralfsst.BuildSampleInto(dst, rows)
}

func (t *fsstTable) reset() {
	t.inner.Reset()
	t.count = 0
}

func (t *fsstTable) add(sym fsstSymbol) bool {
	if !t.inner.Add(sym.val, sym.len) {
		return false
	}
	t.vals[t.count] = sym.val
	t.lens[t.count] = sym.len
	t.count++
	return true
}

func (t *fsstTable) syncFromInner() {
	t.count = t.inner.Count()
	for i := range t.count {
		t.vals[i] = t.inner.Val(i)
		t.lens[i] = t.inner.Len(i)
	}
}

func (t *fsstTable) parseFromBody(src []byte) bool {
	if !t.inner.ParseFromBody(src) {
		return false
	}
	t.syncFromInner()
	return true
}

func (t *fsstTable) encodeRow(dst, src []byte) []byte {
	return t.inner.EncodeRow(dst, src)
}

func trainFSSTInto(sample [][]byte, sc *fsstScratch) *fsstTable {
	trained := sc.inner.TrainTable(sample)
	sc.table.reset()
	for i := range trained.Count() {
		sc.table.add(fsstSymbol{val: trained.Val(i), len: trained.Len(i)})
	}
	return &sc.table
}

func tryEncodeFSST(dst []byte, rows [][]byte, sc *fsstScratch) ([]byte, bool) {
	if sc == nil {
		return structuralfsst.TryEncodeInto(dst, rows, nil)
	}
	sc.inner.SetHintBody(sc.hintBody)
	out, ok := structuralfsst.TryEncodeInto(dst, rows, &sc.inner)
	sc.inner.SetHintBody(nil)
	return out, ok
}

func tryEncodeFSSTBounded(dst []byte, rows [][]byte, maxBytes int, sc *fsstScratch) ([]byte, bool) {
	if sc == nil {
		return structuralfsst.EncodeBoundedInto(dst, rows, maxBytes, nil)
	}
	sc.inner.SetHintBody(sc.hintBody)
	out, ok := structuralfsst.EncodeBoundedInto(dst, rows, maxBytes, &sc.inner)
	sc.inner.SetHintBody(nil)
	return out, ok
}

func (c *StructuralColumn) parseFSSTMode(body []byte, validate bool) error {
	var dec structuralfsst.Decoder
	if err := dec.ParseMode(body, c.rows, validate); err != nil {
		return mapStructuralFSSTErr(err)
	}
	c.fsst.symCnt = dec.SymCount()
	c.fsst.syms = *dec.Syms()
	c.fsst.lens = *dec.Lens()
	c.fsst.offsets = fromFSSTOffsets(dec.Offsets())
	c.fsst.data = dec.Data()
	return nil
}

// validateFSST checks the offset directory and verifies that every code and
// escape is valid within its own row.
func (idx rawOffsetIndex) validateFSST(data []byte, symCnt int) error {
	if err := idx.validate(len(data)); err != nil {
		return err
	}
	if symCnt == fsstMaxSymbols {
		for row := range idx.rows {
			s, e, err := idx.rowSpan(row, len(data))
			if err != nil {
				return err
			}
			for p := s; p < e; {
				esc := p + fsstNextEscapeImpl(data[p:e])
				if esc >= e {
					break
				}
				if esc+1 >= e {
					return ErrStructuralCorrupt
				}
				p = esc + 2
			}
		}
		return nil
	}
	for row := range idx.rows {
		s, e, err := idx.rowSpan(row, len(data))
		if err != nil {
			return err
		}
		for p := s; p < e; {
			code := data[p]
			if code == fsstEscapeCode {
				if p+1 >= e {
					return ErrStructuralCorrupt
				}
				p += 2
				continue
			}
			if int(code) >= symCnt {
				return ErrStructuralCorrupt
			}
			p++
		}
	}
	return nil
}

func (d *fsstDecoder) decodedLen(src []byte) int {
	n := 0
	for p := 0; p < len(src); {
		code := src[p]
		if code == fsstEscapeCode {
			n++
			p += 2
			continue
		}
		n += int(d.lens[code])
		p++
	}
	return n
}

func (d *fsstDecoder) decode(dst, src []byte) []byte {
	return structuralfsst.DecodeWithTables(dst, src, &d.syms, &d.lens)
}

func parseFSSTDecoderHeader(body []byte, rowCount int) (symHdr, lens []byte, symCnt int, offsets rawOffsetIndex, data []byte, handled bool, err error) {
	symHdr, lens, symCnt, off, data, handled, err := structuralfsst.ParseDecoderHeader(body, rowCount)
	return symHdr, lens, symCnt, fromFSSTOffsets(off), data, handled, mapStructuralFSSTErr(err)
}

func lookupOrCacheFSSTDecoderInto(body []byte, rowCount int, dst *fsstCachedDecoder) (*fsstCachedDecoder, rawOffsetIndex, []byte, bool, error) {
	var tmp structuralfsst.CachedDecoder
	dec, off, data, handled, err := structuralfsst.LookupOrCacheDecoderInto(body, rowCount, &tmp)
	if err != nil || !handled {
		return nil, rawOffsetIndex{}, nil, handled, mapStructuralFSSTErr(err)
	}
	dst.symCnt = uint16(dec.SymCount())
	dst.syms = *dec.Syms()
	dst.lens = *dec.Lens()
	return dst, fromFSSTOffsets(off), data, true, nil
}

func appendStructuralFSSTQuotedAdmitted(dst, src []byte, row int) (out []byte, handled bool, ok bool) {
	return structuralfsst.AppendQuotedAdmitted(dst, src, row)
}
