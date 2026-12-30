package storeio

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibecodec/tabledict"
)

const (
	MaxTableDictEntries            = tabledict.MaxTableDictEntries
	TableDictNoneID                = tabledict.TableDictNoneID
	tableDictFSSTColMagic          = "VFD1"
	tableDictFSSTColCanonicalMagic = "VFC1"
	tableDictFSSTColHeaderBytes    = 4 + 2 + 4
)

var (
	ErrTableDictCorrupt = tabledict.ErrTableDictCorrupt
	ErrTableDictFull    = tabledict.ErrTableDictFull
	ErrTableDictID      = tabledict.ErrTableDictID
)

// mapTableDictErr converts sentinel errors directly (type aliases/vars already match).
func mapTableDictErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, tabledict.ErrTableDictCorrupt):
		return ErrTableDictCorrupt
	case errors.Is(err, tabledict.ErrTableDictFull):
		return ErrTableDictFull
	case errors.Is(err, tabledict.ErrTableDictID):
		return ErrTableDictID
	default:
		return err
	}
}

// TableDict wraps github.com/thesyncim/vibecodec/tabledict.TableDict with a
// mirrored fsstDecs table so existing zero-alloc callers (including
// column_block_text.go) remain unchanged.
type TableDict struct {
	inner    tabledict.TableDict
	fsstDecs []fsstDecoder
}

func (d *TableDict) syncDecs() {
	n := d.inner.FSSTCount()
	if n == 0 {
		d.fsstDecs = nil
		return
	}
	if cap(d.fsstDecs) < n {
		d.fsstDecs = make([]fsstDecoder, n)
	} else {
		d.fsstDecs = d.fsstDecs[:n]
	}
	for i := range n {
		if dec, ok := d.inner.FSSTDecoder(uint16(i)); ok {
			d.fsstDecs[i] = fsstDecoder{
				syms:   *dec.Syms(),
				lens:   *dec.Lens(),
				symCnt: dec.SymCount(),
			}
		}
	}
}

func (d *TableDict) Generation() uint64 {
	if d == nil {
		return 0
	}
	return d.inner.Generation()
}

func (d *TableDict) TemplateCount() int {
	if d == nil {
		return 0
	}
	return d.inner.TemplateCount()
}

func (d *TableDict) FSSTCount() int {
	if d == nil {
		return 0
	}
	return d.inner.FSSTCount()
}

func (d *TableDict) Template(id uint16) ([]byte, bool) {
	if d == nil {
		return nil, false
	}
	return d.inner.Template(id)
}

func (d *TableDict) FSSTDecoder(id uint16) (*fsstDecoder, bool) {
	if d == nil || int(id) >= len(d.fsstDecs) {
		return nil, false
	}
	return &d.fsstDecs[id], true
}

func (d *TableDict) LookupTemplate(raw []byte) (uint16, bool) {
	if d == nil {
		return 0, false
	}
	return d.inner.LookupTemplate(raw)
}

func (d *TableDict) TemplateMayHaveKey(tplID uint16, key []byte) bool {
	if d == nil {
		return true
	}
	return d.inner.TemplateMayHaveKey(tplID, key)
}

func (d *TableDict) TemplateHasKey(tplID uint16, key []byte) (present, exact bool) {
	if d == nil {
		return true, false
	}
	return d.inner.TemplateHasKey(tplID, key)
}

func (d *TableDict) PickFSSTID(rows [][]byte, scratch []byte) ([]byte, uint16, bool) {
	if d == nil {
		return scratch, TableDictNoneID, false
	}
	return d.inner.PickFSSTID(rows, scratch)
}

func (d *TableDict) EncodeFSSTColumnInto(dst []byte, id uint16, rows [][]byte, sc *TableDictScratch) ([]byte, error) {
	if d == nil {
		return dst, ErrTableDictID
	}
	var tsc *tabledict.TableDictScratch
	if sc != nil {
		tsc = &sc.inner
	}
	out, err := d.inner.EncodeFSSTColumnInto(dst, id, rows, tsc)
	return out, mapTableDictErr(err)
}

func (d *TableDict) AppendEncoded(dst []byte) []byte {
	if d == nil {
		return dst
	}
	return d.inner.AppendEncoded(dst)
}

func (d *TableDict) Decode(encoded []byte, buildEncoders bool) error {
	if d == nil {
		return ErrTableDictCorrupt
	}
	if err := d.inner.Decode(encoded, buildEncoders); err != nil {
		return mapTableDictErr(err)
	}
	d.syncDecs()
	return nil
}

func DecodeTableDict(encoded []byte, buildEncoders bool) (*TableDict, error) {
	d := new(TableDict)
	if err := d.Decode(encoded, buildEncoders); err != nil {
		return nil, err
	}
	return d, nil
}

// TableDictScratch wraps tabledict.TableDictScratch.
type TableDictScratch struct {
	inner tabledict.TableDictScratch
}

// FSSTFilterScratch aliases tabledict.FSSTFilterScratch directly.
type FSSTFilterScratch = tabledict.FSSTFilterScratch

// TableDictFSSTColumn preserves the fields read by column_block_text.go while
// delegating compressed-domain filtering to vibecodec/tabledict.
type TableDictFSSTColumn struct {
	dictID    uint16
	rows      int
	canonical bool
	dec       *fsstDecoder
	idx       rawOffsetIndex
	data      []byte

	dict    *TableDict
	raw     []byte
	innerOK bool
	inner   tabledict.TableDictFSSTColumn
}

func (c *TableDictFSSTColumn) Canonical() bool { return c != nil && c.canonical }
func (c *TableDictFSSTColumn) DictID() uint16  { return c.dictID }
func (c *TableDictFSSTColumn) Rows() int       { return c.rows }

func (c *TableDictFSSTColumn) ensureInner(dict *TableDict) error {
	if c == nil || c.dec == nil {
		return ErrTableDictCorrupt
	}
	if c.innerOK {
		return nil
	}
	if dict == nil {
		dict = c.dict
	}
	if dict == nil {
		return ErrTableDictCorrupt
	}
	if err := dict.inner.OpenFSSTColumn(c.raw, &c.inner); err != nil {
		return mapTableDictErr(err)
	}
	c.innerOK = true
	return nil
}

func (c *TableDictFSSTColumn) decodedLen(row int) (int, bool) {
	if c == nil || c.dec == nil || row < 0 || row >= c.rows {
		return 0, false
	}
	s, e, err := c.idx.rowSpan(row, len(c.data))
	if err != nil {
		return 0, false
	}
	return c.dec.decodedLen(c.data[s:e]), true
}

func (c *TableDictFSSTColumn) DecodeRowInto(dst []byte, row int) ([]byte, error) {
	if c == nil || c.dec == nil || row < 0 || row >= c.rows {
		return dst, ErrTableDictCorrupt
	}
	s, e, err := c.idx.rowSpan(row, len(c.data))
	if err != nil {
		return dst, ErrTableDictCorrupt
	}
	return c.dec.decode(dst, c.data[s:e]), nil
}

func (c *TableDictFSSTColumn) FilterEqualInto(dst []uint32, needle []byte, dict *TableDict, sc *FSSTFilterScratch) ([]uint32, error) {
	if err := c.ensureInner(dict); err != nil {
		return dst, err
	}
	var td *tabledict.TableDict
	if dict != nil {
		td = &dict.inner
	} else if c.dict != nil {
		td = &c.dict.inner
	}
	out, err := c.inner.FilterEqualInto(dst, needle, td, sc)
	return out, mapTableDictErr(err)
}

func (c *TableDictFSSTColumn) CountEqual(needle []byte, dict *TableDict, sc *FSSTFilterScratch) (int, error) {
	if err := c.ensureInner(dict); err != nil {
		return 0, err
	}
	var td *tabledict.TableDict
	if dict != nil {
		td = &dict.inner
	} else if c.dict != nil {
		td = &c.dict.inner
	}
	n, err := c.inner.CountEqual(needle, td, sc)
	return n, mapTableDictErr(err)
}

func (c *TableDictFSSTColumn) FilterPrefixInto(dst []uint32, prefix []byte, sc *FSSTFilterScratch) ([]uint32, error) {
	if err := c.ensureInner(nil); err != nil {
		return dst, err
	}
	out, err := c.inner.FilterPrefixInto(dst, prefix, sc)
	return out, mapTableDictErr(err)
}

func (c *TableDictFSSTColumn) FilterInInto(dst []uint32, needles [][]byte, dict *TableDict, sc *FSSTFilterScratch) ([]uint32, error) {
	if err := c.ensureInner(dict); err != nil {
		return dst, err
	}
	var td *tabledict.TableDict
	if dict != nil {
		td = &dict.inner
	} else if c.dict != nil {
		td = &c.dict.inner
	}
	out, err := c.inner.FilterInInto(dst, needles, td, sc)
	return out, mapTableDictErr(err)
}

func (d *TableDict) OpenFSSTColumn(encoded []byte, out *TableDictFSSTColumn) error {
	if d == nil || out == nil {
		return ErrTableDictCorrupt
	}
	if err := d.inner.OpenFSSTColumn(encoded, &out.inner); err != nil {
		return mapTableDictErr(err)
	}
	if err := d.openFSSTColumnFast(encoded, out); err != nil {
		return err
	}
	out.innerOK = true
	return nil
}

func (d *TableDict) openFSSTColumnAdmitted(encoded []byte, out *TableDictFSSTColumn) bool {
	if d == nil || out == nil {
		return false
	}
	if d.openFSSTColumnFast(encoded, out) != nil {
		return false
	}
	out.innerOK = false
	return true
}

func (d *TableDict) openFSSTColumnFast(encoded []byte, out *TableDictFSSTColumn) error {
	if len(encoded) < tableDictFSSTColHeaderBytes {
		return ErrTableDictCorrupt
	}
	magic := string(encoded[:4])
	canonical := magic == tableDictFSSTColCanonicalMagic
	if !canonical && magic != tableDictFSSTColMagic {
		return ErrTableDictCorrupt
	}
	dictID := binary.LittleEndian.Uint16(encoded[4:6])
	rows := int(binary.LittleEndian.Uint32(encoded[6:10]))
	if rows < 0 || int(dictID) >= len(d.fsstDecs) {
		return ErrTableDictID
	}
	idx, data, err := parseRawOffsets(encoded[tableDictFSSTColHeaderBytes:], rows)
	if err != nil {
		return ErrTableDictCorrupt
	}
	out.dictID = dictID
	out.rows = rows
	out.canonical = canonical
	out.dec = &d.fsstDecs[dictID]
	out.idx = idx
	out.data = data
	out.dict = d
	out.raw = encoded
	return nil
}

// TableDictBuilder wraps tabledict.TableDictBuilder.
type TableDictBuilder struct {
	inner tabledict.TableDictBuilder
}

func (b *TableDictBuilder) Reset(generation uint64) {
	b.inner.Reset(generation)
}

func (b *TableDictBuilder) ExtendFrom(parent *TableDict, nextGeneration uint64) {
	if parent == nil {
		b.inner.ExtendFrom(nil, nextGeneration)
		return
	}
	b.inner.ExtendFrom(&parent.inner, nextGeneration)
}

func (b *TableDictBuilder) AddTemplate(raw []byte) (uint16, error) {
	id, err := b.inner.AddTemplate(raw)
	return id, mapTableDictErr(err)
}

func (b *TableDictBuilder) TrainAndAddFSST(rows [][]byte, sc *TableDictScratch) (uint16, error) {
	var tsc *tabledict.TableDictScratch
	if sc != nil {
		tsc = &sc.inner
	}
	id, err := b.inner.TrainAndAddFSST(rows, tsc)
	return id, mapTableDictErr(err)
}

func (b *TableDictBuilder) AddFSSTTable(tbl *fsstTable, sc *TableDictScratch) (uint16, error) {
	var tsc *tabledict.TableDictScratch
	if sc != nil {
		tsc = &sc.inner
	}
	id, err := b.inner.AddFSSTTable(&tbl.inner, tsc)
	return id, mapTableDictErr(err)
}

func (b *TableDictBuilder) AppendEncoded(dst []byte) []byte {
	return b.inner.AppendEncoded(dst)
}

func (b *TableDictBuilder) Build() *TableDict {
	inner := b.inner.Build()
	if inner == nil {
		return nil
	}
	d := &TableDict{inner: *inner}
	d.syncDecs()
	return d
}

// LeafMayHaveKey reports whether any shape in v may contain JSON field key.
// Delegates directly to github.com/thesyncim/vibecodec/compactleaf.
func (v *CompactPrimaryStripeView) LeafMayHaveKey(key []byte) bool {
	if v == nil || !v.hasTableDict || v.dict == nil || v.shapeCount == 0 {
		return true
	}
	cv := v.toCompactLeafView()
	return cv.LeafMayHaveKey(key)
}
