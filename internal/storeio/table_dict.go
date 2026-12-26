package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
)

const (
	// tableDictMagic identifies a serialized immutable TableDict ("VTD1").
	tableDictMagic = "VTD1"
	// tableDictVersion is the only supported wire format version.
	tableDictVersion = 1
	// tableDictHeaderBytes is magic(4)+ver(2)+flags(2)+gen(8)+tplCount(2)+fsstCount(2)+tplSecLen(4)+fsstSecLen(4).
	tableDictHeaderBytes = 28
	// tableDictTrailerBytes is the trailing CRC32C (PageChecksum) length.
	tableDictTrailerBytes = 4
	// MaxTableDictEntries caps each entry table so every ID fits in uint16.
	// ID 0xFFFF is reserved as the sentinel for "no dictionary entry".
	MaxTableDictEntries = 0xFFFF
	// TableDictNoneID is the reserved uint16 sentinel indicating no entry.
	TableDictNoneID = uint16(0xFFFF)

	// maxTableDictTemplateBytes bounds one template entry on decode.
	maxTableDictTemplateBytes = 1 << 20
	// maxTableDictFSSTEntryBytes is symCnt(1) + 255*len(1) + 255*8(2040).
	maxTableDictFSSTEntryBytes = 1 + fsstMaxSymbols + fsstMaxSymbols*fsstMaxSymLen

	// tableDictFSSTColMagic identifies an FSST column encoded with a shared
	// TableDict ID instead of an inline symbol table ("VFD1").
	tableDictFSSTColMagic = "VFD1"
	// tableDictFSSTColCanonicalMagic identifies a VFD1-layout FSST column
	// produced exclusively by deterministic greedy fsstTable.encodeRow ("VFC1"),
	// enabling exact compressed-domain EQ/IN comparison without decoding.
	tableDictFSSTColCanonicalMagic = "VFC1"
	tableDictFSSTColHeaderBytes    = 4 + 2 + 4 // magic(4) + dictID(2) + rows(4)
)

var (
	// ErrTableDictCorrupt indicates a malformed, truncated, or checksum-invalid dictionary or column.
	ErrTableDictCorrupt = errors.New("storeio: corrupt table dictionary")
	// ErrTableDictFull indicates a dictionary reached MaxTableDictEntries for a kind.
	ErrTableDictFull = errors.New("storeio: table dictionary full")
	// ErrTableDictID indicates a uint16 dictionary ID is out of range for the dictionary.
	ErrTableDictID = errors.New("storeio: invalid table dictionary id")
)

// TableDict is an immutable, append-only, content-addressed dictionary shared
// across the leaves of a table (or a generation of that table).
//
// Snapshot and split invariant: existing uint16 IDs are never reassigned,
// overwritten, or removed. A newer generation strictly appends entries after
// the prior prefix, keeping every ID encoded in earlier leaves valid. When a
// leaf or Raft range splits, the child inherits the same immutable TableDict
// snapshot (or a strictly extended generation) with zero leaf rewrites.
//
// Once built or decoded, TableDict is safe for concurrent read-only use from
// any number of goroutines.
type TableDict struct {
	generation uint64

	tplData []byte
	tplEnds []uint32
	tplHash []int32 // 0 = empty, id+1 = occupied; populated on Build or buildEncoders
	keys    tableDictKeyIndex

	fsstData []byte
	fsstEnds []uint32
	fsstDecs []fsstDecoder
	fsstEncs []fsstTable
}

// Generation returns the dictionary generation recorded at build or decode time.
func (d *TableDict) Generation() uint64 {
	if d == nil {
		return 0
	}
	return d.generation
}

// TemplateCount returns the number of template entries in d.
func (d *TableDict) TemplateCount() int {
	if d == nil {
		return 0
	}
	return len(d.tplEnds)
}

// FSSTCount returns the number of FSST symbol-table entries in d.
func (d *TableDict) FSSTCount() int {
	if d == nil {
		return 0
	}
	return len(d.fsstEnds)
}

// Template returns the immutable bytes of template id in O(1) with zero
// allocations.
func (d *TableDict) Template(id uint16) ([]byte, bool) {
	if d == nil || int(id) >= len(d.tplEnds) {
		return nil, false
	}
	start := uint32(0)
	if id > 0 {
		start = d.tplEnds[id-1]
	}
	end := d.tplEnds[id]
	return d.tplData[start:end:end], true
}

// FSSTDecoder returns the compact pre-parsed decoder for FSST dictionary id
// in O(1) with zero allocations.
func (d *TableDict) FSSTDecoder(id uint16) (*fsstDecoder, bool) {
	if d == nil || int(id) >= len(d.fsstDecs) {
		return nil, false
	}
	return &d.fsstDecs[id], true
}

// TableDictFSSTColumn is a parsed zero-copy view of a string column encoded
// with EncodeFSSTColumnInto against a shared TableDict entry.
type TableDictFSSTColumn struct {
	dictID    uint16
	rows      int
	canonical bool
	dec       *fsstDecoder
	idx       rawOffsetIndex
	data      []byte
}

// Canonical reports whether the column guarantees canonical greedy encoding
// ("VFC1") enabling exact compressed-domain EQ/IN matching.
func (c *TableDictFSSTColumn) Canonical() bool { return c != nil && c.canonical }

// DictID returns the referenced TableDict FSST entry ID.
func (c *TableDictFSSTColumn) DictID() uint16 { return c.dictID }

// Rows returns the number of rows in the encoded column.
func (c *TableDictFSSTColumn) Rows() int { return c.rows }

// LookupTemplate finds raw in d's template table in O(1) with zero
// allocations. Requires d to have been built by TableDictBuilder.Build or
// decoded with buildEncoders=true.
func (d *TableDict) LookupTemplate(raw []byte) (uint16, bool) {
	if d == nil || len(d.tplHash) == 0 || len(d.tplEnds) == 0 {
		return 0, false
	}
	mask := uint64(len(d.tplHash) - 1)
	slot := tableDictFNV64(raw) & mask
	for {
		v := d.tplHash[slot]
		if v == 0 {
			return 0, false
		}
		id := uint16(v - 1)
		if tpl, ok := d.Template(id); ok && bytes.Equal(tpl, raw) {
			return id, true
		}
		slot = (slot + 1) & mask
	}
}

// PickFSSTID selects the pre-trained FSST entry in d that compresses a sample
// of rows (up to 8 evenly spaced rows) best using scratch with zero heap
// allocations warm. Returns the possibly grown scratch, winning ID, and false
// if no entry beats raw length.
func (d *TableDict) PickFSSTID(rows [][]byte, scratch []byte) ([]byte, uint16, bool) {
	if d == nil || len(d.fsstEncs) == 0 || len(rows) == 0 {
		return scratch, 0, false
	}
	const maxSample = 8
	step := max(1, len(rows)/maxSample)
	if step > 1 && step&1 == 0 {
		step--
	}
	rawTotal := 0
	for i, cnt := 0, 0; i < len(rows) && cnt < maxSample; i, cnt = i+step, cnt+1 {
		rawTotal += len(rows[i])
	}
	if rawTotal < 32 {
		return scratch, 0, false
	}
	bestID := uint16(0)
	bestLen := rawTotal
	found := false
	for id := range d.fsstEncs {
		enc := &d.fsstEncs[id]
		buf := scratch[:0]
		for i, cnt := 0, 0; i < len(rows) && cnt < maxSample; i, cnt = i+step, cnt+1 {
			buf = enc.encodeRow(buf, rows[i])
			if len(buf) >= bestLen {
				break
			}
		}
		scratch = buf
		if len(buf) < bestLen {
			bestLen = len(buf)
			bestID = uint16(id)
			found = true
		}
	}
	return scratch, bestID, found
}

// decodedLen returns the exact decoded byte length of row without allocating.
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

// openFSSTColumnAdmitted opens an already-validated VFD1/VFC1 column without
// re-walking every code byte.
func (d *TableDict) openFSSTColumnAdmitted(encoded []byte, out *TableDictFSSTColumn) bool {
	if d == nil || out == nil || len(encoded) < tableDictFSSTColHeaderBytes {
		return false
	}
	magic := string(encoded[:4])
	canonical := magic == tableDictFSSTColCanonicalMagic
	if !canonical && magic != tableDictFSSTColMagic {
		return false
	}
	dictID := binary.LittleEndian.Uint16(encoded[4:6])
	rows := int(binary.LittleEndian.Uint32(encoded[6:10]))
	if rows < 0 || int(dictID) >= len(d.fsstDecs) {
		return false
	}
	idx, data, err := parseRawOffsets(encoded[tableDictFSSTColHeaderBytes:], rows)
	if err != nil {
		return false
	}
	*out = TableDictFSSTColumn{
		dictID:    dictID,
		rows:      rows,
		canonical: canonical,
		dec:       &d.fsstDecs[dictID],
		idx:       idx,
		data:      data,
	}
	return true
}

// DecodeRowInto appends row's exact original bytes to dst using the shared
// TableDict FSST decoder (SIMD escape scanning on >=32 B runs) with zero
// allocations when dst has sufficient capacity.
func (c *TableDictFSSTColumn) DecodeRowInto(dst []byte, row int) ([]byte, error) {
	if c == nil || c.dec == nil || row < 0 || row >= c.rows {
		return dst, ErrTableDictCorrupt
	}
	s, e, err := c.idx.rowSpan(row, len(c.data))
	if err != nil {
		return dst, ErrTableDictCorrupt
	}
	return decodeFSSTBytesInto(dst, c.dec, c.data[s:e]), nil
}

// TableDictScratch holds caller-owned reusable scratch buffers for zero-alloc
// TableDict encoding, decoding, and deduplication.
type TableDictScratch struct {
	fsst     fsstScratch
	fsstBuf  []byte
	compBuf  []byte
	compLens []int
}

// EncodeFSSTColumnInto compresses rows using the pre-trained shared FSST table
// identified by id (zero per-leaf training) and appends the self-describing
// column bytes ("VFD1" + dictID(2) + rows(4) + offsets + compressed data) to dst.
func (d *TableDict) EncodeFSSTColumnInto(dst []byte, id uint16, rows [][]byte, sc *TableDictScratch) ([]byte, error) {
	if d == nil || int(id) >= len(d.fsstEncs) {
		return dst, ErrTableDictID
	}
	if sc == nil {
		sc = &TableDictScratch{}
	}
	enc := &d.fsstEncs[id]
	if cap(sc.compLens) < len(rows) {
		sc.compLens = make([]int, len(rows))
	}
	compLens := sc.compLens[:len(rows)]
	compBuf := sc.compBuf[:0]
	for i, r := range rows {
		start := len(compBuf)
		compBuf = enc.encodeRow(compBuf, r)
		compLens[i] = len(compBuf) - start
	}
	sc.compBuf = compBuf

	var hdr [tableDictFSSTColHeaderBytes]byte
	copy(hdr[:4], tableDictFSSTColCanonicalMagic)
	binary.LittleEndian.PutUint16(hdr[4:6], id)
	binary.LittleEndian.PutUint32(hdr[6:10], uint32(len(rows)))
	dst = append(dst, hdr[:]...)
	dst = encodeRawOffsetsFromLens(dst, compLens)
	dst = append(dst, compBuf...)
	return dst, nil
}

// OpenFSSTColumn validates and opens a column previously encoded by
// EncodeFSSTColumnInto against d, filling out with zero allocations.
func (d *TableDict) OpenFSSTColumn(encoded []byte, out *TableDictFSSTColumn) error {
	if d == nil || out == nil {
		return ErrTableDictCorrupt
	}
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
	dec := &d.fsstDecs[dictID]
	body := encoded[tableDictFSSTColHeaderBytes:]
	idx, data, err := parseRawOffsets(body, rows)
	if err != nil {
		return ErrTableDictCorrupt
	}
	if err := idx.validate(len(data)); err != nil {
		return ErrTableDictCorrupt
	}
	symCnt := dec.symCnt
	for row := range rows {
		s, e, err := idx.rowSpan(row, len(data))
		if err != nil {
			return ErrTableDictCorrupt
		}
		p := s
		for p < e {
			code := data[p]
			if code == fsstEscapeCode {
				if p+1 >= e {
					return ErrTableDictCorrupt
				}
				p += 2
				continue
			}
			if int(code) >= symCnt {
				return ErrTableDictCorrupt
			}
			p++
		}
	}
	*out = TableDictFSSTColumn{
		dictID:    dictID,
		rows:      rows,
		canonical: canonical,
		dec:       dec,
		idx:       idx,
		data:      data,
	}
	return nil
}

// decodeFSSTBytesInto appends the decoded bytes of src under dec to dst.
// When dst has spare capacity, zero heap allocations occur.
func decodeFSSTBytesInto(dst []byte, dec *fsstDecoder, src []byte) []byte {
	return dec.decode(dst, src)
}

// TableDictBuilder incrementally builds an append-only, content-deduplicated
// TableDict. Existing uint16 IDs are never reassigned.
type TableDictBuilder struct {
	generation uint64

	tplData []byte
	tplEnds []uint32
	tplHash []int32 // 0 = empty, id+1 = occupied

	fsstData []byte
	fsstEnds []uint32
	fsstDecs []fsstDecoder
	fsstEncs []fsstTable
	fsstHash []int32 // 0 = empty, id+1 = occupied
}

// Reset clears b to an empty generation while retaining allocated backing arrays.
func (b *TableDictBuilder) Reset(generation uint64) {
	b.generation = generation
	b.tplData = b.tplData[:0]
	b.tplEnds = b.tplEnds[:0]
	clear(b.tplHash)
	b.fsstData = b.fsstData[:0]
	b.fsstEnds = b.fsstEnds[:0]
	clear(b.fsstDecs)
	b.fsstDecs = b.fsstDecs[:0]
	b.fsstEncs = b.fsstEncs[:0]
	clear(b.fsstHash)
}

// ExtendFrom copies parent into b as an immutable append-only prefix so all
// existing uint16 IDs remain identical when new entries are appended.
func (b *TableDictBuilder) ExtendFrom(parent *TableDict, nextGeneration uint64) {
	b.Reset(nextGeneration)
	if parent == nil {
		return
	}
	b.tplData = append(b.tplData, parent.tplData...)
	b.tplEnds = append(b.tplEnds, parent.tplEnds...)
	b.rehashTemplates(len(b.tplEnds))
	b.fsstData = append(b.fsstData, parent.fsstData...)
	b.fsstEnds = append(b.fsstEnds, parent.fsstEnds...)
	b.fsstDecs = append(b.fsstDecs, parent.fsstDecs...)
	if len(parent.fsstEncs) == len(parent.fsstEnds) {
		b.fsstEncs = append(b.fsstEncs, parent.fsstEncs...)
	} else {
		// Rebuild encoders if extending a decoder-only TableDict so IDs stay aligned.
		if cap(b.fsstEncs) < len(b.fsstEnds) {
			b.fsstEncs = make([]fsstTable, len(b.fsstEnds))
		} else {
			b.fsstEncs = b.fsstEncs[:len(b.fsstEnds)]
		}
		prev := uint32(0)
		for i, end := range b.fsstEnds {
			_, _ = parseFSSTTableBytes(b.fsstData[prev:end], &b.fsstEncs[i])
			prev = end
		}
	}
	b.rehashFSST(len(b.fsstEnds))
}

// AddTemplate inserts raw if not already present (exact byte deduplication via
// open-addressed FNV-1a table) and returns its immutable uint16 ID.
func (b *TableDictBuilder) AddTemplate(raw []byte) (uint16, error) {
	if len(raw) > maxTableDictTemplateBytes {
		return 0, ErrTableDictCorrupt
	}
	if len(b.tplEnds) > 0 {
		if id, ok := b.lookupTemplate(raw); ok {
			return id, nil
		}
	}
	if len(b.tplEnds) >= MaxTableDictEntries {
		return 0, ErrTableDictFull
	}
	id := uint16(len(b.tplEnds))
	b.tplData = append(b.tplData, raw...)
	b.tplEnds = append(b.tplEnds, uint32(len(b.tplData)))
	if !b.ensureTemplateHash(len(b.tplEnds)) {
		b.insertTemplateHash(raw, id)
	}
	return id, nil
}

// TrainAndAddFSST trains a 255-symbol FSST table on rows using sc, serializes
// it canonically into sc.fsstBuf, deduplicates it against existing entries, and
// returns its immutable uint16 ID.
func (b *TableDictBuilder) TrainAndAddFSST(rows [][]byte, sc *TableDictScratch) (uint16, error) {
	if len(rows) == 0 {
		return 0, ErrTableDictCorrupt
	}
	if sc == nil {
		sc = &TableDictScratch{}
	}
	sample := buildFSSTSampleInto(sc.fsst.sample[:0], rows)
	sc.fsst.sample = sample
	tbl := trainFSSTInto(sample, &sc.fsst)
	if tbl.count == 0 {
		return 0, ErrTableDictCorrupt
	}
	return b.AddFSSTTable(tbl, sc)
}

// AddFSSTTable inserts an already-trained fsstTable (deduplicated by canonical
// serialized symbol bytes) and returns its immutable uint16 ID.
func (b *TableDictBuilder) AddFSSTTable(tbl *fsstTable, sc *TableDictScratch) (uint16, error) {
	if tbl == nil || tbl.count <= 0 || tbl.count > fsstMaxSymbols {
		return 0, ErrTableDictCorrupt
	}
	if sc == nil {
		sc = &TableDictScratch{}
	}
	raw := encodeFSSTTableCanonicalInto(sc.fsstBuf[:0], tbl)
	sc.fsstBuf = raw
	if len(b.fsstEnds) > 0 {
		if id, ok := b.lookupFSST(raw); ok {
			return id, nil
		}
	}
	if len(b.fsstEnds) >= MaxTableDictEntries {
		return 0, ErrTableDictFull
	}
	dec, err := parseFSSTTableBytes(raw, nil)
	if err != nil {
		return 0, err
	}
	id := uint16(len(b.fsstEnds))
	b.fsstData = append(b.fsstData, raw...)
	b.fsstEnds = append(b.fsstEnds, uint32(len(b.fsstData)))
	b.fsstDecs = append(b.fsstDecs, dec)
	b.fsstEncs = append(b.fsstEncs, *tbl)
	if !b.ensureFSSTHash(len(b.fsstEnds)) {
		b.insertFSSTHash(raw, id)
	}
	return id, nil
}

// Build returns an immutable TableDict snapshot owning its own backing slices.
func (b *TableDictBuilder) Build() *TableDict {
	d := &TableDict{
		generation: b.generation,
		tplData:    bytes.Clone(b.tplData),
		tplEnds:    cloneSlice(b.tplEnds),
		tplHash:    cloneSlice(b.tplHash),
		fsstData:   bytes.Clone(b.fsstData),
		fsstEnds:   cloneSlice(b.fsstEnds),
		fsstDecs:   cloneSlice(b.fsstDecs),
		fsstEncs:   cloneSlice(b.fsstEncs),
	}
	d.keys.build(d.tplData, d.tplEnds)
	return d
}

// AppendEncoded appends the checksummed VTD1 wire representation of b to dst.
// Zero allocations occur when dst has sufficient capacity.
func (b *TableDictBuilder) AppendEncoded(dst []byte) []byte {
	return appendTableDictEncoded(dst, b.generation, b.tplData, b.tplEnds, b.fsstData, b.fsstEnds)
}

// AppendEncoded appends the checksummed VTD1 wire representation of d to dst.
// Zero allocations occur when dst has sufficient capacity.
func (d *TableDict) AppendEncoded(dst []byte) []byte {
	if d == nil {
		return appendTableDictEncoded(dst, 0, nil, nil, nil, nil)
	}
	return appendTableDictEncoded(dst, d.generation, d.tplData, d.tplEnds, d.fsstData, d.fsstEnds)
}

func appendTableDictEncoded(
	dst []byte,
	generation uint64,
	tplData []byte,
	tplEnds []uint32,
	fsstData []byte,
	fsstEnds []uint32,
) []byte {
	tplSecLen := uint32(len(tplEnds)*4 + len(tplData))
	fsstSecLen := uint32(len(fsstEnds)*4 + len(fsstData))
	start := len(dst)
	var hdr [tableDictHeaderBytes]byte
	copy(hdr[:4], tableDictMagic)
	binary.LittleEndian.PutUint16(hdr[4:6], tableDictVersion)
	binary.LittleEndian.PutUint16(hdr[6:8], 0)
	binary.LittleEndian.PutUint64(hdr[8:16], generation)
	binary.LittleEndian.PutUint16(hdr[16:18], uint16(len(tplEnds)))
	binary.LittleEndian.PutUint16(hdr[18:20], uint16(len(fsstEnds)))
	binary.LittleEndian.PutUint32(hdr[20:24], tplSecLen)
	binary.LittleEndian.PutUint32(hdr[24:28], fsstSecLen)
	dst = append(dst, hdr[:]...)
	var u32 [4]byte
	for _, end := range tplEnds {
		binary.LittleEndian.PutUint32(u32[:], end)
		dst = append(dst, u32[:]...)
	}
	dst = append(dst, tplData...)
	for _, end := range fsstEnds {
		binary.LittleEndian.PutUint32(u32[:], end)
		dst = append(dst, u32[:]...)
	}
	dst = append(dst, fsstData...)
	crc := PageChecksum(dst[start:])
	binary.LittleEndian.PutUint32(u32[:], crc)
	return append(dst, u32[:]...)
}

// DecodeTableDictInto validates and decodes a VTD1 dictionary into dst,
// reusing dst's backing slices (zero heap allocations when warm and
// buildEncoders is false or dst.fsstEncs is already sized).
// Template and FSST raw data slices alias encoded directly.
func DecodeTableDictInto(dst *TableDict, encoded []byte, buildEncoders bool) (retErr error) {
	if dst == nil {
		return ErrTableDictCorrupt
	}
	defer func() {
		if retErr != nil {
			dst.generation = 0
			dst.tplData = nil
			dst.tplEnds = dst.tplEnds[:0]
			clear(dst.tplHash)
			dst.fsstData = nil
			dst.fsstEnds = dst.fsstEnds[:0]
			clear(dst.fsstDecs)
			dst.fsstDecs = dst.fsstDecs[:0]
			dst.fsstEncs = dst.fsstEncs[:0]
		}
	}()
	if len(encoded) < tableDictHeaderBytes+tableDictTrailerBytes {
		return ErrTableDictCorrupt
	}
	payloadLen := len(encoded) - tableDictTrailerBytes
	wantCRC := binary.LittleEndian.Uint32(encoded[payloadLen:])
	if PageChecksum(encoded[:payloadLen]) != wantCRC {
		return ErrTableDictCorrupt
	}
	if string(encoded[:4]) != tableDictMagic {
		return ErrTableDictCorrupt
	}
	if binary.LittleEndian.Uint16(encoded[4:6]) != tableDictVersion {
		return ErrTableDictCorrupt
	}
	if binary.LittleEndian.Uint16(encoded[6:8]) != 0 {
		return ErrTableDictCorrupt
	}
	generation := binary.LittleEndian.Uint64(encoded[8:16])
	tplCount := int(binary.LittleEndian.Uint16(encoded[16:18]))
	fsstCount := int(binary.LittleEndian.Uint16(encoded[18:20]))
	if tplCount > MaxTableDictEntries || fsstCount > MaxTableDictEntries {
		return ErrTableDictCorrupt
	}
	tplSecLen := uint64(binary.LittleEndian.Uint32(encoded[20:24]))
	fsstSecLen := uint64(binary.LittleEndian.Uint32(encoded[24:28]))
	body := encoded[tableDictHeaderBytes:payloadLen]
	if tplSecLen+fsstSecLen != uint64(len(body)) {
		return ErrTableDictCorrupt
	}
	tplSec := body[:tplSecLen]
	fsstSec := body[tplSecLen:]

	tplOffBytes := uint64(tplCount) * 4
	if tplOffBytes > uint64(len(tplSec)) {
		return ErrTableDictCorrupt
	}
	tplData := tplSec[tplOffBytes:]
	if cap(dst.tplEnds) < tplCount {
		dst.tplEnds = make([]uint32, tplCount)
	} else {
		dst.tplEnds = dst.tplEnds[:tplCount]
	}
	prev := uint32(0)
	for i := range tplCount {
		end := binary.LittleEndian.Uint32(tplSec[i*4 : i*4+4])
		if end < prev || uint64(end) > uint64(len(tplData)) || uint64(end-prev) > maxTableDictTemplateBytes {
			return ErrTableDictCorrupt
		}
		dst.tplEnds[i] = end
		prev = end
	}
	if tplCount > 0 && uint64(prev) != uint64(len(tplData)) {
		return ErrTableDictCorrupt
	}
	if tplCount == 0 && len(tplData) != 0 {
		return ErrTableDictCorrupt
	}

	fsstOffBytes := uint64(fsstCount) * 4
	if fsstOffBytes > uint64(len(fsstSec)) {
		return ErrTableDictCorrupt
	}
	fsstData := fsstSec[fsstOffBytes:]
	if cap(dst.fsstEnds) < fsstCount {
		dst.fsstEnds = make([]uint32, fsstCount)
	} else {
		dst.fsstEnds = dst.fsstEnds[:fsstCount]
	}
	if cap(dst.fsstDecs) < fsstCount {
		dst.fsstDecs = make([]fsstDecoder, fsstCount)
	} else {
		dst.fsstDecs = dst.fsstDecs[:fsstCount]
	}
	if buildEncoders {
		if cap(dst.fsstEncs) < fsstCount {
			dst.fsstEncs = make([]fsstTable, fsstCount)
		} else {
			dst.fsstEncs = dst.fsstEncs[:fsstCount]
		}
	} else {
		dst.fsstEncs = dst.fsstEncs[:0]
	}
	prev = 0
	for i := range fsstCount {
		end := binary.LittleEndian.Uint32(fsstSec[i*4 : i*4+4])
		if end < prev || uint64(end) > uint64(len(fsstData)) || uint64(end-prev) > maxTableDictFSSTEntryBytes {
			return ErrTableDictCorrupt
		}
		var encPtr *fsstTable
		if buildEncoders {
			encPtr = &dst.fsstEncs[i]
		}
		dec, err := parseFSSTTableBytes(fsstData[prev:end], encPtr)
		if err != nil {
			return err
		}
		dst.fsstEnds[i] = end
		dst.fsstDecs[i] = dec
		prev = end
	}
	if fsstCount > 0 && uint64(prev) != uint64(len(fsstData)) {
		return ErrTableDictCorrupt
	}
	if fsstCount == 0 && len(fsstData) != 0 {
		return ErrTableDictCorrupt
	}
	dst.generation = generation
	dst.tplData = tplData
	dst.fsstData = fsstData
	if buildEncoders && tplCount > 0 {
		size := nextPow2(max(tplCount*2, 16))
		if cap(dst.tplHash) < size {
			dst.tplHash = make([]int32, size)
		} else {
			dst.tplHash = dst.tplHash[:size]
			clear(dst.tplHash)
		}
		mask := uint64(size - 1)
		for i := range tplCount {
			tpl, _ := dst.Template(uint16(i))
			slot := tableDictFNV64(tpl) & mask
			for dst.tplHash[slot] != 0 {
				slot = (slot + 1) & mask
			}
			dst.tplHash[slot] = int32(i) + 1
		}
		dst.keys.build(dst.tplData, dst.tplEnds)
	} else {
		dst.tplHash = dst.tplHash[:0]
		dst.keys.reset()
	}
	return nil
}

// DecodeTableDict validates and decodes encoded into a freshly allocated
// immutable TableDict with owned backing data.
func DecodeTableDict(encoded []byte, buildEncoders bool) (*TableDict, error) {
	owned := bytes.Clone(encoded)
	var d TableDict
	if err := DecodeTableDictInto(&d, owned, buildEncoders); err != nil {
		return nil, err
	}
	return &d, nil
}

func encodeFSSTTableCanonicalInto(dst []byte, tbl *fsstTable) []byte {
	dst = append(dst, uint8(tbl.count))
	for i := range tbl.count {
		dst = append(dst, tbl.lens[i])
	}
	for i := range tbl.count {
		v := tbl.vals[i]
		l := int(tbl.lens[i])
		for b := range l {
			dst = append(dst, byte(v>>(uint(b)*8)))
		}
	}
	return dst
}

func parseFSSTTableBytes(raw []byte, enc *fsstTable) (fsstDecoder, error) {
	if len(raw) < 1 {
		return fsstDecoder{}, ErrTableDictCorrupt
	}
	symCnt := int(raw[0])
	if symCnt == 0 || symCnt > fsstMaxSymbols {
		return fsstDecoder{}, ErrTableDictCorrupt
	}
	body := raw[1:]
	if len(body) < symCnt {
		return fsstDecoder{}, ErrTableDictCorrupt
	}
	lens := body[:symCnt]
	body = body[symCnt:]
	var dec fsstDecoder
	dec.symCnt = symCnt
	total := 0
	for i, l := range lens {
		if l == 0 || l > fsstMaxSymLen {
			return fsstDecoder{}, ErrTableDictCorrupt
		}
		dec.lens[i] = l
		total += int(l)
	}
	if len(body) != total {
		return fsstDecoder{}, ErrTableDictCorrupt
	}
	if enc != nil {
		enc.reset()
	}
	for i := range symCnt {
		l := int(dec.lens[i])
		var v uint64
		for b := range l {
			v |= uint64(body[b]) << (uint(b) * 8)
		}
		dec.syms[i] = v
		if enc != nil {
			if !enc.add(fsstSymbol{val: v, len: uint8(l)}) {
				return fsstDecoder{}, ErrTableDictCorrupt
			}
		}
		body = body[l:]
	}
	return dec, nil
}

// --- Open-addressed FNV-1a dedup tables (zero allocs warm) ---

func tableDictFNV64(data []byte) uint64 {
	const (
		offset = 14695981039346656037
		prime  = 1099511628211
	)
	h := uint64(offset)
	for _, b := range data {
		h ^= uint64(b)
		h *= prime
	}
	return h
}

func nextPow2(n int) int {
	if n < 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

func (b *TableDictBuilder) templateBytes(id uint16) []byte {
	start := uint32(0)
	if id > 0 {
		start = b.tplEnds[id-1]
	}
	return b.tplData[start:b.tplEnds[id]]
}

func (b *TableDictBuilder) fsstBytes(id uint16) []byte {
	start := uint32(0)
	if id > 0 {
		start = b.fsstEnds[id-1]
	}
	return b.fsstData[start:b.fsstEnds[id]]
}

func (b *TableDictBuilder) ensureTemplateHash(need int) bool {
	if len(b.tplHash) == 0 || need*2 > len(b.tplHash) {
		b.rehashTemplates(need)
		return true
	}
	return false
}

func (b *TableDictBuilder) rehashTemplates(need int) {
	size := nextPow2(max(need*2, 16))
	if cap(b.tplHash) < size {
		b.tplHash = make([]int32, size)
	} else {
		b.tplHash = b.tplHash[:size]
		clear(b.tplHash)
	}
	for i := range b.tplEnds {
		id := uint16(i)
		b.insertTemplateHash(b.templateBytes(id), id)
	}
}

func (b *TableDictBuilder) insertTemplateHash(raw []byte, id uint16) {
	mask := uint64(len(b.tplHash) - 1)
	slot := tableDictFNV64(raw) & mask
	for {
		if b.tplHash[slot] == 0 {
			b.tplHash[slot] = int32(id) + 1
			return
		}
		slot = (slot + 1) & mask
	}
}

func (b *TableDictBuilder) lookupTemplate(raw []byte) (uint16, bool) {
	if len(b.tplHash) == 0 {
		return 0, false
	}
	mask := uint64(len(b.tplHash) - 1)
	slot := tableDictFNV64(raw) & mask
	for {
		v := b.tplHash[slot]
		if v == 0 {
			return 0, false
		}
		id := uint16(v - 1)
		if bytes.Equal(b.templateBytes(id), raw) {
			return id, true
		}
		slot = (slot + 1) & mask
	}
}

func (b *TableDictBuilder) ensureFSSTHash(need int) bool {
	if len(b.fsstHash) == 0 || need*2 > len(b.fsstHash) {
		b.rehashFSST(need)
		return true
	}
	return false
}

func (b *TableDictBuilder) rehashFSST(need int) {
	size := nextPow2(max(need*2, 16))
	if cap(b.fsstHash) < size {
		b.fsstHash = make([]int32, size)
	} else {
		b.fsstHash = b.fsstHash[:size]
		clear(b.fsstHash)
	}
	for i := range b.fsstEnds {
		id := uint16(i)
		b.insertFSSTHash(b.fsstBytes(id), id)
	}
}

func (b *TableDictBuilder) insertFSSTHash(raw []byte, id uint16) {
	mask := uint64(len(b.fsstHash) - 1)
	slot := tableDictFNV64(raw) & mask
	for {
		if b.fsstHash[slot] == 0 {
			b.fsstHash[slot] = int32(id) + 1
			return
		}
		slot = (slot + 1) & mask
	}
}

func (b *TableDictBuilder) lookupFSST(raw []byte) (uint16, bool) {
	if len(b.fsstHash) == 0 {
		return 0, false
	}
	mask := uint64(len(b.fsstHash) - 1)
	slot := tableDictFNV64(raw) & mask
	for {
		v := b.fsstHash[slot]
		if v == 0 {
			return 0, false
		}
		id := uint16(v - 1)
		if bytes.Equal(b.fsstBytes(id), raw) {
			return id, true
		}
		slot = (slot + 1) & mask
	}
}

func cloneSlice[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	out := make([]T, len(s))
	copy(out, s)
	return out
}
