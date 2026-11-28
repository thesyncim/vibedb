package tin

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
)

// Snapshot wire format for persisting a complete tin.Index across process
// restarts. Every section is length-prefixed and bounds-checked before
// allocation, and the entire payload is protected by a trailing CRC32C
// (Castagnoli) checksum so any truncation, corruption, or version mismatch
// fails closed.
//
// Layout (little-endian):
//
//	magic "tinI" (4) | version u8 (=2)
//	nDocs u32 | tokens u64 | minDocLen u32
//	dict: nDict u32 | [ prefixLen uvarint | suffixLen uvarint | suffix bytes ]...
//	  (sorted in spellIdx order; FNV-1a/64 term hashes are recomputed on decode)
//	docs: nDocs u32 | [ docID u64 | length u32 | nTerms u32 | terms[nTerms] u64 ]...
//	post: nPost u32 | [ hash u64 | kind u8 (1=sealed, 0=open) | payload ]...
//	  sealed payload: byteLen u32 | MarshalSealed bytes
//	  open payload:   n u32 | ids[n] u64 | off[n+1] u32 | nPos u32 | pos[nPos] u32
//	crc32c (4 bytes LE over all preceding bytes)
const (
	snapshotWireMagic   = "tinI"
	snapshotWireVersion = 2
)

var snapshotCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

func fnv64aBytes(b []byte) uint64 {
	var h uint64 = fnvOffset
	for _, c := range b {
		h = mix(h, c)
	}
	return h
}

func commonPrefixLen(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// MarshalSnapshot encodes ix into a self-contained, CRC32C-checksummed byte
// slice that UnmarshalSnapshot restores directly without re-tokenizing or
// re-scanning documents. The sorted vocabulary is front-coded (prefixLen +
// suffixLen uvarints + suffix bytes) and sealed posting lists are written in
// their compact bit-packed form via MarshalSealed.
func (ix *Index) MarshalSnapshot() ([]byte, error) {
	if ix == nil {
		return nil, fmt.Errorf("tin snapshot wire: nil index")
	}
	ix.rlockSorted()
	defer ix.mu.RUnlock()

	out := make([]byte, 0, 256+len(ix.docs)*32+len(ix.post)*64)
	out = append(out, snapshotWireMagic...)
	out = append(out, snapshotWireVersion)
	out = binary.LittleEndian.AppendUint32(out, uint32(ix.nDocs))
	out = binary.LittleEndian.AppendUint64(out, ix.tokens)
	out = binary.LittleEndian.AppendUint32(out, ix.minDocLen)

	// Front-coded dictionary in deterministic sorted spellIdx order.
	out = binary.LittleEndian.AppendUint32(out, uint32(len(ix.spellIdx)))
	prevSpell := ""
	for _, entry := range ix.spellIdx {
		pfx := commonPrefixLen(prevSpell, entry.spell)
		sfx := entry.spell[pfx:]
		out = binary.AppendUvarint(out, uint64(pfx))
		out = binary.AppendUvarint(out, uint64(len(sfx)))
		out = append(out, sfx...)
		prevSpell = entry.spell
	}

	// Documents in deterministic DocID order.
	docIDs := make([]DocID, 0, len(ix.docs))
	for id := range ix.docs {
		docIDs = append(docIDs, id)
	}
	sort.Slice(docIDs, func(i, j int) bool { return docIDs[i] < docIDs[j] })
	out = binary.LittleEndian.AppendUint32(out, uint32(len(docIDs)))
	for _, id := range docIDs {
		meta := ix.docs[id]
		out = binary.LittleEndian.AppendUint64(out, uint64(id))
		out = binary.LittleEndian.AppendUint32(out, meta.length)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(meta.terms)))
		for _, h := range meta.terms {
			out = binary.LittleEndian.AppendUint64(out, h)
		}
	}

	// Postings in deterministic hash order.
	hashes := make([]uint64, 0, len(ix.post))
	for h := range ix.post {
		hashes = append(hashes, h)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })
	out = binary.LittleEndian.AppendUint32(out, uint32(len(hashes)))
	for _, h := range hashes {
		p := ix.post[h]
		out = binary.LittleEndian.AppendUint64(out, h)
		if p.sealed != nil {
			sealedBytes, err := MarshalSealed(p.sealed)
			if err != nil {
				return nil, fmt.Errorf("tin snapshot wire: marshal sealed term %x: %w", h, err)
			}
			out = append(out, 1)
			out = binary.LittleEndian.AppendUint32(out, uint32(len(sealedBytes)))
			out = append(out, sealedBytes...)
			continue
		}
		out = append(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(p.ids)))
		for _, id := range p.ids {
			out = binary.LittleEndian.AppendUint64(out, uint64(id))
		}
		for _, off := range p.off {
			out = binary.LittleEndian.AppendUint32(out, off)
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(len(p.pos)))
		for _, pos := range p.pos {
			out = binary.LittleEndian.AppendUint32(out, pos)
		}
	}

	sum := crc32.Checksum(out, snapshotCRC32CTable)
	out = binary.LittleEndian.AppendUint32(out, sum)
	return out, nil
}

// UnmarshalSnapshot decodes a byte slice produced by MarshalSnapshot,
// verifying the trailing CRC32C checksum and every structural bound before
// allocating. Any mismatch, truncation, or corruption fails closed.
func UnmarshalSnapshot(b []byte) (*Index, error) {
	if len(b) < 4+1+4 {
		return nil, fmt.Errorf("tin snapshot wire: truncated")
	}
	payload := b[:len(b)-4]
	wantSum := binary.LittleEndian.Uint32(b[len(b)-4:])
	if gotSum := crc32.Checksum(payload, snapshotCRC32CTable); gotSum != wantSum {
		return nil, fmt.Errorf("tin snapshot wire: checksum mismatch")
	}
	r := &sealReader{b: payload}
	if string(r.bytes(4)) != snapshotWireMagic {
		return nil, fmt.Errorf("tin snapshot wire: bad magic")
	}
	if ver := r.byte(); ver != snapshotWireVersion {
		return nil, fmt.Errorf("tin snapshot wire: unsupported version %d", ver)
	}
	nDocs := int(r.u32())
	tokens := r.u64()
	minDocLen := r.u32()

	nDict := int(r.u32())
	if r.err != nil {
		return nil, r.err
	}
	if nDict < 0 || nDict > len(r.b)/2 {
		return nil, fmt.Errorf("tin snapshot wire: bad dict count %d", nDict)
	}
	ix := NewIndex()
	ix.dict = make(map[uint64]string, nDict)
	ix.spellIdx = make([]spellEntry, nDict)
	prev := make([]byte, 0, 64)
	for i := 0; i < nDict; i++ {
		pfx, n1 := binary.Uvarint(r.b)
		if n1 <= 0 {
			return nil, fmt.Errorf("tin snapshot wire: bad dict prefix varint")
		}
		r.b = r.b[n1:]
		sfxLen, n2 := binary.Uvarint(r.b)
		if n2 <= 0 {
			return nil, fmt.Errorf("tin snapshot wire: bad dict suffix varint")
		}
		r.b = r.b[n2:]
		if pfx > uint64(len(prev)) || sfxLen > uint64(len(r.b)) {
			return nil, fmt.Errorf("tin snapshot wire: bad dict entry (%d, %d)", pfx, sfxLen)
		}
		sfx := r.bytes(int(sfxLen))
		if r.err != nil {
			return nil, r.err
		}
		prev = append(prev[:pfx], sfx...)
		spell := string(prev)
		if i > 0 && spell <= ix.spellIdx[i-1].spell {
			return nil, fmt.Errorf("tin snapshot wire: unsorted dict entry %d", i)
		}
		h := fnv64aBytes(prev)
		ix.dict[h] = spell
		ix.spellIdx[i] = spellEntry{spell: spell, hash: h}
		if len(spell) > ix.maxSpell {
			ix.maxSpell = len(spell)
		}
	}

	docCount := int(r.u32())
	if r.err != nil {
		return nil, r.err
	}
	if docCount < 0 || docCount != nDocs || docCount > len(r.b)/16 {
		return nil, fmt.Errorf("tin snapshot wire: bad doc count %d (header %d)", docCount, nDocs)
	}
	ix.docs = make(map[DocID]docMeta, docCount)
	for i := 0; i < docCount; i++ {
		id := DocID(r.u64())
		length := r.u32()
		nTerms := int(r.u32())
		if r.err != nil {
			return nil, r.err
		}
		if nTerms < 0 || nTerms > len(r.b)/8 {
			return nil, fmt.Errorf("tin snapshot wire: bad doc terms count %d", nTerms)
		}
		var terms []uint64
		if nTerms > 0 {
			terms = make([]uint64, nTerms)
			for j := 0; j < nTerms; j++ {
				terms[j] = r.u64()
			}
		}
		if r.err != nil {
			return nil, r.err
		}
		ix.noteDocLength(id, length)
		ix.docs[id] = docMeta{length: length, terms: terms}
	}
	ix.nDocs = nDocs
	ix.tokens = tokens
	ix.minDocLen = minDocLen

	nPost := int(r.u32())
	if r.err != nil {
		return nil, r.err
	}
	if nPost < 0 || nPost > len(r.b)/9 {
		return nil, fmt.Errorf("tin snapshot wire: bad postings count %d", nPost)
	}
	ix.post = make(map[uint64]*postings, nPost)
	for i := 0; i < nPost; i++ {
		h := r.u64()
		kind := r.byte()
		if r.err != nil {
			return nil, r.err
		}
		switch kind {
		case 1:
			blen := int(r.u32())
			if r.err != nil || blen < 0 || blen > len(r.b) {
				return nil, fmt.Errorf("tin snapshot wire: bad sealed length %d", blen)
			}
			sb := r.bytes(blen)
			s, err := UnmarshalSealed(sb)
			if err != nil {
				return nil, fmt.Errorf("tin snapshot wire: unmarshal sealed term %x: %w", h, err)
			}
			ix.post[h] = &postings{sealed: s}
		case 0:
			n := int(r.u32())
			if r.err != nil {
				return nil, r.err
			}
			// Need n*8 bytes for ids + (n+1)*4 bytes for off + 4 bytes for nPos.
			if n < 0 || n > len(r.b)/12 || len(r.b) < n*8+(n+1)*4+4 {
				return nil, fmt.Errorf("tin snapshot wire: bad open list count %d", n)
			}
			ids := make([]DocID, n)
			for j := 0; j < n; j++ {
				ids[j] = DocID(r.u64())
			}
			off := make([]uint32, n+1)
			for j := 0; j <= n; j++ {
				off[j] = r.u32()
			}
			nPos := int(r.u32())
			if r.err != nil || nPos < 0 || nPos > len(r.b)/4 {
				return nil, fmt.Errorf("tin snapshot wire: bad open pos count %d", nPos)
			}
			pos := make([]uint32, nPos)
			for j := 0; j < nPos; j++ {
				pos[j] = r.u32()
			}
			if r.err != nil {
				return nil, r.err
			}
			if off[0] != 0 || int(off[n]) != nPos {
				return nil, fmt.Errorf("tin snapshot wire: open offset accounting mismatch")
			}
			ix.post[h] = &postings{ids: ids, off: off, pos: pos}
		default:
			return nil, fmt.Errorf("tin snapshot wire: unknown posting kind %d", kind)
		}
	}
	if len(r.b) != 0 {
		return nil, fmt.Errorf("tin snapshot wire: %d trailing bytes", len(r.b))
	}
	ix.sorted = true
	return ix, nil
}
