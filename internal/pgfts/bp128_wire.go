package pgfts

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
)

// MarshalSize returns the exact byte length produced by MarshalAppend.
func (idx *BP128Index) MarshalSize() int {
	numTerms := len(idx.termDF)
	numBlocks := len(idx.blockMeta)
	return bp128HdrLen +
		idx.numDocs*4 +
		(numTerms+1)*4 +
		len(idx.termData) +
		(numTerms+1)*4 +
		numTerms*4 +
		numBlocks*16 +
		len(idx.postings)
}

// MarshalAppend serializes idx into a fail-closed, CRC32C-checked PGB1 buffer.
func (idx *BP128Index) MarshalAppend(dst []byte) []byte {
	numTerms := len(idx.termDF)
	numBlocks := len(idx.blockMeta)
	size := idx.MarshalSize()
	start := len(dst)
	dst = slices.Grow(dst, size)[:start+size]
	hdr := dst[start : start+bp128HdrLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = bp128Magic0, bp128Magic1, bp128Magic2, bp128Magic3
	hdr[4] = bp128Version
	hdr[5] = byte(idx.cfg)
	hdr[6], hdr[7] = 0, 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(idx.numDocs))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(numTerms))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(numBlocks))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(idx.termData)))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(idx.postings)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(idx.totalDocLen))
	pos := start + bp128HdrLen
	for _, v := range idx.docLens {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	for _, v := range idx.termOffs {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	pos += copy(dst[pos:], idx.termData)
	for _, v := range idx.termBlockOffs {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	for _, v := range idx.termDF {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	for _, blk := range idx.blockMeta {
		binary.LittleEndian.PutUint32(dst[pos:], blk.lastDocID)
		binary.LittleEndian.PutUint32(dst[pos+4:], blk.dataOff)
		binary.LittleEndian.PutUint16(dst[pos+8:], blk.maxTF)
		binary.LittleEndian.PutUint16(dst[pos+10:], blk.minDocLen)
		dst[pos+12] = blk.count
		dst[pos+13] = blk.docBits
		dst[pos+14] = blk.tfBits
		dst[pos+15] = 0
		pos += 16
	}
	pos += copy(dst[pos:], idx.postings)
	binary.LittleEndian.PutUint32(hdr[32:36], crc32.Checksum(dst[start+bp128HdrLen:pos], bp128Castagnoli))
	return dst
}

// UnmarshalBP128Index strictly validates and decodes a PGB1 binary buffer.
func UnmarshalBP128Index(src []byte) (*BP128Index, error) {
	if len(src) < bp128HdrLen ||
		src[0] != bp128Magic0 || src[1] != bp128Magic1 || src[2] != bp128Magic2 || src[3] != bp128Magic3 ||
		src[4] != bp128Version || src[6] != 0 || src[7] != 0 {
		return nil, ErrBP128Corrupt
	}
	cfg := Config(src[5])
	if cfg > ConfigPortuguese {
		return nil, ErrBP128Corrupt
	}
	numDocs := int(binary.LittleEndian.Uint32(src[8:12]))
	numTerms := int(binary.LittleEndian.Uint32(src[12:16]))
	numBlocks := int(binary.LittleEndian.Uint32(src[16:20]))
	termDataLen := int(binary.LittleEndian.Uint32(src[20:24]))
	postingsLen := int(binary.LittleEndian.Uint32(src[24:28]))
	totalDocLen := uint64(binary.LittleEndian.Uint32(src[28:32]))
	wantCRC := binary.LittleEndian.Uint32(src[32:36])
	if numDocs < 0 || numTerms < 0 || numBlocks < 0 || termDataLen < 0 || postingsLen < 0 ||
		uint64(numTerms) >= math.MaxUint32 {
		return nil, ErrBP128Corrupt
	}
	payloadLen := uint64(numDocs)*4 +
		uint64(numTerms+1)*4 +
		uint64(termDataLen) +
		uint64(numTerms+1)*4 +
		uint64(numTerms)*4 +
		uint64(numBlocks)*16 +
		uint64(postingsLen)
	if uint64(len(src)-bp128HdrLen) != payloadLen {
		return nil, ErrBP128Corrupt
	}
	if crc32.Checksum(src[bp128HdrLen:], bp128Castagnoli) != wantCRC {
		return nil, ErrBP128Corrupt
	}
	pos := bp128HdrLen
	docLens := make([]uint32, numDocs)
	for i := range numDocs {
		docLens[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
	}
	termOffs := make([]uint32, numTerms+1)
	for i := range termOffs {
		termOffs[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && termOffs[i] < termOffs[i-1] {
			return nil, ErrBP128Corrupt
		}
	}
	if termOffs[0] != 0 || int(termOffs[numTerms]) != termDataLen {
		return nil, ErrBP128Corrupt
	}
	termData := make([]byte, termDataLen)
	pos += copy(termData, src[pos:pos+termDataLen])
	for ti := 1; ti < numTerms; ti++ {
		prev := termData[termOffs[ti-1]:termOffs[ti]]
		cur := termData[termOffs[ti]:termOffs[ti+1]]
		if bytes.Compare(prev, cur) >= 0 {
			return nil, ErrBP128Corrupt
		}
	}
	termBlockOffs := make([]uint32, numTerms+1)
	for i := range termBlockOffs {
		termBlockOffs[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && termBlockOffs[i] < termBlockOffs[i-1] {
			return nil, ErrBP128Corrupt
		}
	}
	if termBlockOffs[0] != 0 || int(termBlockOffs[numTerms]) != numBlocks {
		return nil, ErrBP128Corrupt
	}
	termDF := make([]uint32, numTerms)
	for i := range numTerms {
		termDF[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
	}
	blockMeta := make([]bp128Block, numBlocks)
	for i := range numBlocks {
		if src[pos+15] != 0 {
			return nil, ErrBP128Corrupt
		}
		blk := bp128Block{
			lastDocID: binary.LittleEndian.Uint32(src[pos:]),
			dataOff:   binary.LittleEndian.Uint32(src[pos+4:]),
			maxTF:     binary.LittleEndian.Uint16(src[pos+8:]),
			minDocLen: binary.LittleEndian.Uint16(src[pos+10:]),
			count:     src[pos+12],
			docBits:   src[pos+13],
			tfBits:    src[pos+14],
		}
		pos += 16
		if blk.count == 0 || blk.count > bp128BlockDocs || blk.docBits > 32 || blk.tfBits > 32 || int(blk.lastDocID) >= numDocs {
			return nil, ErrBP128Corrupt
		}
		need := uint64(blk.dataOff) + uint64(bp128BlockByteSize(blk))
		if need > uint64(postingsLen) {
			return nil, ErrBP128Corrupt
		}
		blockMeta[i] = blk
	}
	postings := make([]byte, postingsLen)
	copy(postings, src[pos:pos+postingsLen])
	for ti := range numTerms {
		bs, be := int(termBlockOffs[ti]), int(termBlockOffs[ti+1])
		var dfSum uint32
		for bi := bs; bi < be; bi++ {
			dfSum += uint32(blockMeta[bi].count)
			if bi > bs && blockMeta[bi].lastDocID <= blockMeta[bi-1].lastDocID {
				return nil, ErrBP128Corrupt
			}
		}
		if dfSum != termDF[ti] {
			return nil, ErrBP128Corrupt
		}
	}
	avgLen := 0.0
	if numDocs > 0 {
		avgLen = float64(totalDocLen) / float64(numDocs)
	}
	return &BP128Index{
		cfg:           cfg,
		numDocs:       numDocs,
		totalDocLen:   totalDocLen,
		avgDocLen:     avgLen,
		docLens:       docLens,
		termOffs:      termOffs,
		termData:      termData,
		termBlockOffs: termBlockOffs,
		termDF:        termDF,
		blockMeta:     blockMeta,
		postings:      postings,
	}, nil
}
