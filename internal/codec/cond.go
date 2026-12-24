package codec

import (
	"encoding/binary"
	"hash/crc32"
	"sort"
)

// CNCD stores one dictionary-coded column encoded in a parent-conditioned rank
// domain from CondModel:
//   - b*-bit LSB-first packed ranks (0 bytes when b* == 0, e.g. strict FDs)
//   - 1-bit hasPatch bitmap (0 bytes when PatchCount == 0)
//   - sorted (rowIdx, trueCode) patch list for rare ranks >= 2^b*
//
// Invariants:
//   - DecodeCodeAt performs at most 3 dependent lookups (context -> rank arena
//     -> code) for non-patched rows, with 0 B/op and 0 allocs/op warm.
//   - Every serialized CNCD frame ends with a Castagnoli CRC32C trailer and
//     validates exact lengths and bounds on open (fail-closed).
const (
	cncdMagic0 = 'C'
	cncdMagic1 = 'N'
	cncdMagic2 = 'C'
	cncdMagic3 = 'D'

	cncdVersion    uint8 = 1
	cncdHeaderLen        = 28
	cncdTrailerLen       = 4
)

// CondPatch records one exact exception row whose context-sorted rank did not
// fit in b* bits.
type CondPatch struct {
	Row  uint32
	Code uint32
}

// CondColumn is an encoded conditioned column view. Immutable once created by
// EncodeCondColumnInto or OpenCondColumn; safe for concurrent read-only use.
type CondColumn struct {
	Rows        uint32
	CardY       uint32
	BitWidth    uint8
	ParentCount uint8
	Parent0     uint32
	Parent1     uint32
	Parent1Card uint32
	RankOff     []uint32
	Arena       []uint32
	PackedRanks []byte
	HasPatchBM  []byte
	Patches     []CondPatch
}

func condPackedBytes(rows int, bw uint8) int {
	if rows <= 0 || bw == 0 {
		return 0
	}
	return int((uint64(rows)*uint64(bw) + 7) >> 3)
}

func condMask(bw uint8) uint64 {
	if bw >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << bw) - 1
}

// EncodeCondColumn encodes childCodes under edge into a compact CondColumn.
// When edge.ParentCount == 0, childCodes are stored directly as flat BitWidth
// codes with zero patches.
func EncodeCondColumn(edge *CondEdge, childCodes, p0Codes, p1Codes []uint32) (*CondColumn, error) {
	if edge == nil {
		return nil, ErrCondInvalid
	}
	n := len(childCodes)
	if edge.ParentCount >= 1 && len(p0Codes) != n {
		return nil, ErrCondInvalid
	}
	if edge.ParentCount == 2 && len(p1Codes) != n {
		return nil, ErrCondInvalid
	}
	bw := edge.BitWidth
	if bw > 32 {
		return nil, ErrCondInvalid
	}
	cardY := edge.ChildCard
	limit := uint32(1) << bw
	if bw == 32 {
		limit = ^uint32(0)
	}

	// Fast marginal path when unconditioned.
	if edge.ParentCount == 0 {
		packed := make([]byte, condPackedBytes(n, bw))
		packCodesInto(packed, childCodes, bw)
		return &CondColumn{
			Rows:        uint32(n),
			CardY:       cardY,
			BitWidth:    bw,
			ParentCount: 0,
			Parent0:     cmdlNoParent,
			Parent1:     cmdlNoParent,
			PackedRanks: packed,
		}, nil
	}

	// Build inverse rank lookup table [ctx * cardY + code] -> rank.
	nCtx := int(edge.NumContexts)
	inv := make([]uint32, nCtx*int(cardY))
	for ctx := range nCtx {
		off := edge.RankOff[ctx]
		list := edge.Arena[off : off+cardY]
		base := ctx * int(cardY)
		for rk, code := range list {
			inv[base+int(code)] = uint32(rk)
		}
	}

	ranks := make([]uint32, n)
	var patches []CondPatch
	var patchBM []byte
	for r := range n {
		y := childCodes[r]
		if y >= cardY {
			return nil, ErrCondInvalid
		}
		ctx := int(p0Codes[r])
		if edge.ParentCount == 2 {
			ctx = ctx*int(edge.Parent1Card) + int(p1Codes[r])
		}
		if ctx < 0 || ctx >= nCtx {
			return nil, ErrCondInvalid
		}
		rk := inv[ctx*int(cardY)+int(y)]
		if rk >= limit {
			if patchBM == nil {
				patchBM = make([]byte, (n+7)>>3)
			}
			patchBM[r>>3] |= 1 << (uint(r) & 7)
			patches = append(patches, CondPatch{Row: uint32(r), Code: y})
			ranks[r] = 0
		} else {
			ranks[r] = rk
		}
	}

	packed := make([]byte, condPackedBytes(n, bw))
	if bw > 0 {
		packCodesInto(packed, ranks, bw)
	}
	return &CondColumn{
		Rows:        uint32(n),
		CardY:       cardY,
		BitWidth:    bw,
		ParentCount: edge.ParentCount,
		Parent0:     edge.Parent0,
		Parent1:     edge.Parent1,
		Parent1Card: edge.Parent1Card,
		RankOff:     edge.RankOff,
		Arena:       edge.Arena,
		PackedRanks: packed,
		HasPatchBM:  patchBM,
		Patches:     patches,
	}, nil
}

// PayloadBits returns the total encoded bits/row excluding the shared model arena.
func (c *CondColumn) PayloadBitsPerRow() float64 {
	if c.Rows == 0 {
		return 0
	}
	bytesTotal := len(c.PackedRanks) + len(c.HasPatchBM) + len(c.Patches)*8
	return float64(bytesTotal*8) / float64(c.Rows)
}

// DecodeCodeAt performs O(1) point decoding for row (at most 3 dependent lookups
// on non-patched rows: context -> rank arena -> code). Zero allocations.
func (c *CondColumn) DecodeCodeAt(row uint32, p0Code, p1Code uint32) uint32 {
	if c.ParentCount == 0 {
		return readPackedAt(c.PackedRanks, int(row), c.BitWidth)
	}
	if len(c.HasPatchBM) != 0 && c.HasPatchBM[row>>3]&(1<<(row&7)) != 0 {
		return c.lookupPatch(row)
	}
	ctx := p0Code
	if c.ParentCount == 2 {
		ctx = ctx*c.Parent1Card + p1Code
	}
	var rk uint32
	if c.BitWidth > 0 {
		rk = readPackedAt(c.PackedRanks, int(row), c.BitWidth)
	}
	return c.Arena[c.RankOff[ctx]+rk]
}

// DecodeBatchInto decodes all rows into dst at 0 B/op, 0 allocs/op warm.
func (c *CondColumn) DecodeBatchInto(dst, p0Codes, p1Codes []uint32) []uint32 {
	n := int(c.Rows)
	if cap(dst) < n {
		dst = make([]uint32, n)
	}
	dst = dst[:n]
	if n == 0 {
		return dst
	}
	bw := int(c.BitWidth)
	mask := condMask(c.BitWidth)
	hasPatches := len(c.HasPatchBM) != 0

	if c.ParentCount == 0 {
		unpackCodesInto(dst, c.PackedRanks, n, bw, mask)
		return dst
	}
	if bw == 0 {
		// Strict FD fast path: rank is always 0.
		if c.ParentCount == 1 {
			for i := range n {
				dst[i] = c.Arena[c.RankOff[p0Codes[i]]]
			}
		} else {
			p1Card := c.Parent1Card
			for i := range n {
				ctx := p0Codes[i]*p1Card + p1Codes[i]
				dst[i] = c.Arena[c.RankOff[ctx]]
			}
		}
		if hasPatches {
			for _, p := range c.Patches {
				dst[p.Row] = p.Code
			}
		}
		return dst
	}

	var acc uint64
	accBits := 0
	pos := 0
	packed := c.PackedRanks
	p1Card := c.Parent1Card
	for i := range n {
		if accBits < bw && pos < len(packed) {
			if pos+8 <= len(packed) && accBits == 0 {
				acc = binary.LittleEndian.Uint64(packed[pos:])
				pos += 8
				accBits = 64
			} else {
				for accBits <= 56 && pos < len(packed) {
					acc |= uint64(packed[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
		}
		var rk uint32
		if accBits >= bw {
			rk = uint32(acc & mask)
			acc >>= uint(bw)
			accBits -= bw
		} else {
			rk = readPackedAt(packed, i, c.BitWidth)
		}
		ctx := p0Codes[i]
		if c.ParentCount == 2 {
			ctx = ctx*p1Card + p1Codes[i]
		}
		dst[i] = c.Arena[c.RankOff[ctx]+rk]
	}
	if hasPatches {
		for _, p := range c.Patches {
			dst[p.Row] = p.Code
		}
	}
	return dst
}

// FilterEqInto pushes `Y == targetCode` directly into the rank domain by
// mapping each context x to its expected rank T[x, targetCode] once using
// caller-owned targetRankBuf, then scanning packed b*-bit ranks at 0 B/op warm.
func (c *CondColumn) FilterEqInto(
	dst []uint32,
	targetCode uint32,
	p0Codes, p1Codes []uint32,
	targetRankBuf []int32,
) ([]uint32, []int32) {
	n := int(c.Rows)
	if n == 0 || targetCode >= c.CardY {
		return dst, targetRankBuf
	}
	bw := int(c.BitWidth)
	mask := condMask(c.BitWidth)
	if c.ParentCount == 0 {
		var acc uint64
		accBits := 0
		pos := 0
		packed := c.PackedRanks
		for i := range n {
			if accBits < bw && pos < len(packed) {
				if pos+8 <= len(packed) && accBits == 0 {
					acc = binary.LittleEndian.Uint64(packed[pos:])
					pos += 8
					accBits = 64
				} else {
					for accBits <= 56 && pos < len(packed) {
						acc |= uint64(packed[pos]) << uint(accBits)
						pos++
						accBits += 8
					}
				}
			}
			var v uint32
			if accBits >= bw {
				v = uint32(acc & mask)
				acc >>= uint(bw)
				accBits -= bw
			} else {
				v = readPackedAt(packed, i, c.BitWidth)
			}
			if v == targetCode {
				dst = append(dst, uint32(i))
			}
		}
		return dst, targetRankBuf
	}

	nCtx := len(c.RankOff)
	if cap(targetRankBuf) < nCtx {
		targetRankBuf = make([]int32, nCtx)
	}
	tRank := targetRankBuf[:nCtx]
	limit := uint32(1) << bw
	if bw == 32 {
		limit = ^uint32(0)
	}
	for ctx := range nCtx {
		off := c.RankOff[ctx]
		tRank[ctx] = -1
		lim := min(limit, c.CardY)
		for rk := range lim {
			if c.Arena[off+rk] == targetCode {
				tRank[ctx] = int32(rk)
				break
			}
		}
	}

	hasPatches := len(c.HasPatchBM) != 0
	p1Card := c.Parent1Card
	if bw == 0 {
		for i := range n {
			ctx := p0Codes[i]
			if c.ParentCount == 2 {
				ctx = ctx*p1Card + p1Codes[i]
			}
			if hasPatches && c.HasPatchBM[i>>3]&(1<<(uint(i)&7)) != 0 {
				if c.lookupPatch(uint32(i)) == targetCode {
					dst = append(dst, uint32(i))
				}
				continue
			}
			if tRank[ctx] == 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, tRank
	}

	var acc uint64
	accBits := 0
	pos := 0
	packed := c.PackedRanks
	for i := range n {
		if accBits < bw && pos < len(packed) {
			if pos+8 <= len(packed) && accBits == 0 {
				acc = binary.LittleEndian.Uint64(packed[pos:])
				pos += 8
				accBits = 64
			} else {
				for accBits <= 56 && pos < len(packed) {
					acc |= uint64(packed[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
		}
		var rk uint32
		if accBits >= bw {
			rk = uint32(acc & mask)
			acc >>= uint(bw)
			accBits -= bw
		} else {
			rk = readPackedAt(packed, i, c.BitWidth)
		}
		if hasPatches && c.HasPatchBM[i>>3]&(1<<(uint(i)&7)) != 0 {
			if c.lookupPatch(uint32(i)) == targetCode {
				dst = append(dst, uint32(i))
			}
			continue
		}
		ctx := p0Codes[i]
		if c.ParentCount == 2 {
			ctx = ctx*p1Card + p1Codes[i]
		}
		if int32(rk) == tRank[ctx] {
			dst = append(dst, uint32(i))
		}
	}
	return dst, tRank
}

func (c *CondColumn) lookupPatch(row uint32) uint32 {
	idx := sort.Search(len(c.Patches), func(i int) bool {
		return c.Patches[i].Row >= row
	})
	if idx < len(c.Patches) && c.Patches[idx].Row == row {
		return c.Patches[idx].Code
	}
	return 0
}

// MarshalInto serializes c into a self-describing CNCD frame with trailing
// Castagnoli CRC32C appended to dst.
func (c *CondColumn) MarshalInto(dst []byte) ([]byte, error) {
	if c == nil || c.BitWidth > 32 {
		return nil, ErrCondInvalid
	}
	start := len(dst)
	dst = append(dst, cncdMagic0, cncdMagic1, cncdMagic2, cncdMagic3, cncdVersion, c.BitWidth, c.ParentCount, 0)
	dst = binary.LittleEndian.AppendUint32(dst, c.Rows)
	dst = binary.LittleEndian.AppendUint32(dst, c.CardY)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(c.PackedRanks)))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(c.HasPatchBM)))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(c.Patches)))
	dst = append(dst, c.PackedRanks...)
	dst = append(dst, c.HasPatchBM...)
	for _, p := range c.Patches {
		dst = binary.LittleEndian.AppendUint32(dst, p.Row)
		dst = binary.LittleEndian.AppendUint32(dst, p.Code)
	}
	crc := crc32.Checksum(dst[start:], condCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, nil
}

// OpenCondColumn validates a CNCD frame (magic, version, CRC32C, exact lengths,
// sorted patch rows, bounds) and binds it to edge.
func OpenCondColumn(src []byte, edge *CondEdge) (*CondColumn, error) {
	cc := &CondColumn{}
	if err := OpenCondColumnInto(cc, src, edge); err != nil {
		return nil, err
	}
	return cc, nil
}

// OpenCondColumnInto validates a CNCD frame and populates dst, reusing
// dst.Patches for 0 B/op, 0 allocs/op warm opens.
func OpenCondColumnInto(dst *CondColumn, src []byte, edge *CondEdge) error {
	if dst == nil || edge == nil || len(src) < cncdHeaderLen+cncdTrailerLen {
		return ErrCondCorrupt
	}
	if src[0] != cncdMagic0 || src[1] != cncdMagic1 || src[2] != cncdMagic2 || src[3] != cncdMagic3 {
		return ErrCondCorrupt
	}
	if src[4] != cncdVersion || src[7] != 0 {
		return ErrCondCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-cncdTrailerLen:])
	if crc32.Checksum(src[:len(src)-cncdTrailerLen], condCRCTable) != wantCRC {
		return ErrCondCorrupt
	}
	bw := src[5]
	pCount := src[6]
	rows := binary.LittleEndian.Uint32(src[8:])
	cardY := binary.LittleEndian.Uint32(src[12:])
	packedLen := binary.LittleEndian.Uint32(src[16:])
	bmLen := binary.LittleEndian.Uint32(src[20:])
	patchCount := binary.LittleEndian.Uint32(src[24:])
	if bw != edge.BitWidth || pCount != edge.ParentCount || cardY != edge.ChildCard {
		return ErrCondCorrupt
	}
	if int(packedLen) != condPackedBytes(int(rows), bw) {
		return ErrCondCorrupt
	}
	if patchCount == 0 && bmLen != 0 {
		return ErrCondCorrupt
	}
	if patchCount > 0 && int(bmLen) != (int(rows)+7)>>3 {
		return ErrCondCorrupt
	}
	bodyLen := uint64(packedLen) + uint64(bmLen) + uint64(patchCount)*8
	if uint64(cncdHeaderLen)+bodyLen+uint64(cncdTrailerLen) != uint64(len(src)) {
		return ErrCondCorrupt
	}
	off := cncdHeaderLen
	packed := src[off : off+int(packedLen)]
	off += int(packedLen)
	var bm []byte
	if bmLen > 0 {
		bm = src[off : off+int(bmLen)]
		off += int(bmLen)
	}
	patches := dst.Patches[:0]
	if patchCount > 0 {
		if cap(patches) < int(patchCount) {
			patches = make([]CondPatch, patchCount)
		} else {
			patches = patches[:patchCount]
		}
		var prevRow uint32
		for i := range int(patchCount) {
			r := binary.LittleEndian.Uint32(src[off:])
			code := binary.LittleEndian.Uint32(src[off+4:])
			off += 8
			if r >= rows || code >= cardY || (i > 0 && r <= prevRow) {
				return ErrCondCorrupt
			}
			prevRow = r
			patches[i] = CondPatch{Row: r, Code: code}
		}
	}
	*dst = CondColumn{
		Rows:        rows,
		CardY:       cardY,
		BitWidth:    bw,
		ParentCount: pCount,
		Parent0:     edge.Parent0,
		Parent1:     edge.Parent1,
		Parent1Card: edge.Parent1Card,
		RankOff:     edge.RankOff,
		Arena:       edge.Arena,
		PackedRanks: packed,
		HasPatchBM:  bm,
		Patches:     patches,
	}
	return nil
}

func packCodesInto(dst []byte, vals []uint32, bw uint8) {
	if bw == 0 || len(vals) == 0 {
		return
	}
	clear(dst)
	mask := condMask(bw)
	w := int(bw)
	var acc uint64
	accBits := 0
	pos := 0
	for _, v := range vals {
		val := uint64(v) & mask
		rem := 64 - accBits
		acc |= val << uint(accBits)
		if w > rem {
			binary.LittleEndian.PutUint64(dst[pos:], acc)
			pos += 8
			acc = val >> uint(rem)
			accBits = w - rem
		} else {
			accBits += w
			for accBits >= 8 {
				dst[pos] = byte(acc)
				pos++
				acc >>= 8
				accBits -= 8
			}
		}
	}
	for accBits > 0 {
		dst[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
}

func readPackedAt(src []byte, row int, bw uint8) uint32 {
	if bw == 0 {
		return 0
	}
	bitPos := row * int(bw)
	byteAt := bitPos >> 3
	shift := uint(bitPos & 7)
	var val uint64
	if byteAt+8 <= len(src) {
		val = binary.LittleEndian.Uint64(src[byteAt:]) >> shift
		if int(shift)+int(bw) > 64 {
			val |= uint64(src[byteAt+8]) << uint(64-int(shift))
		}
	} else {
		bitsRead := 0
		cur := byteAt
		cs := shift
		for bitsRead < int(bw) && cur < len(src) {
			val |= (uint64(src[cur]) >> cs) << uint(bitsRead)
			bitsRead += 8 - int(cs)
			cur++
			cs = 0
		}
	}
	return uint32(val & condMask(bw))
}

func unpackCodesInto(dst []uint32, src []byte, n, bw int, mask uint64) {
	if bw == 0 {
		clear(dst)
		return
	}
	var acc uint64
	accBits := 0
	pos := 0
	for i := range n {
		if accBits < bw && pos < len(src) {
			if pos+8 <= len(src) && accBits == 0 {
				acc = binary.LittleEndian.Uint64(src[pos:])
				pos += 8
				accBits = 64
			} else {
				for accBits <= 56 && pos < len(src) {
					acc |= uint64(src[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
		}
		if accBits >= bw {
			dst[i] = uint32(acc & mask)
			acc >>= uint(bw)
			accBits -= bw
		} else {
			dst[i] = readPackedAt(src, i, uint8(bw))
		}
	}
}
