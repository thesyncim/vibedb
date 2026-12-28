package codec

import (
	"encoding/binary"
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
	cncdMagic           = "CNCD"
	cncdVersion   uint8 = 1
	cncdHeaderLen       = 28
)

// CondPatch records one exact exception row whose context-sorted rank did not
// fit in b* bits.
type CondPatch struct {
	Row  uint32
	Code uint32
}

// CondColumn is an encoded conditioned column view. Immutable once created by
// CondEdge.EncodeColumn or OpenCondColumn; safe for concurrent read-only use.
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

func (c *CondColumn) ctxAt(row int, p0Codes, p1Codes []uint32) uint32 {
	if c.ParentCount == 2 {
		return p0Codes[row]*c.Parent1Card + p1Codes[row]
	}
	return p0Codes[row]
}

func (c *CondColumn) isPatched(row int) bool {
	return len(c.HasPatchBM) != 0 && c.HasPatchBM[row>>3]&(1<<(uint(row)&7)) != 0
}

// EncodeColumn encodes childCodes under edge into a compact CondColumn.
// When edge.ParentCount == 0, childCodes are stored directly as flat BitWidth
// codes with zero patches.
func (edge *CondEdge) EncodeColumn(childCodes, p0Codes, p1Codes []uint32) (*CondColumn, error) {
	if edge == nil || edge.BitWidth > 32 {
		return nil, ErrCondInvalid
	}
	n := len(childCodes)
	if (edge.ParentCount >= 1 && len(p0Codes) != n) || (edge.ParentCount == 2 && len(p1Codes) != n) {
		return nil, ErrCondInvalid
	}
	bw := edge.BitWidth
	cardY := edge.ChildCard
	limit := uint32(1) << bw
	if bw == 32 {
		limit = ^uint32(0)
	}
	if edge.ParentCount == 0 {
		return &CondColumn{
			Rows: uint32(n), CardY: cardY, BitWidth: bw,
			Parent0: cmdlNoParent, Parent1: cmdlNoParent,
			PackedRanks: packBitsInto(nil, childCodes, 0, bw),
		}, nil
	}

	nCtx := int(edge.NumContexts)
	inv := make([]uint32, nCtx*int(cardY))
	for ctx := range nCtx {
		off := edge.RankOff[ctx]
		base := ctx * int(cardY)
		for rk, code := range edge.Arena[off : off+cardY] {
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
		if rk := inv[ctx*int(cardY)+int(y)]; rk >= limit {
			if patchBM == nil {
				patchBM = make([]byte, (n+7)>>3)
			}
			patchBM[r>>3] |= 1 << (uint(r) & 7)
			patches = append(patches, CondPatch{Row: uint32(r), Code: y})
		} else {
			ranks[r] = rk
		}
	}
	var packed []byte
	if bw > 0 {
		packed = packBitsInto(nil, ranks, 0, bw)
	}
	return &CondColumn{
		Rows: uint32(n), CardY: cardY, BitWidth: bw,
		ParentCount: edge.ParentCount, Parent0: edge.Parent0, Parent1: edge.Parent1,
		Parent1Card: edge.Parent1Card, RankOff: edge.RankOff, Arena: edge.Arena,
		PackedRanks: packed, HasPatchBM: patchBM, Patches: patches,
	}, nil
}

// PayloadBitsPerRow returns the total encoded bits/row excluding the shared model arena.
func (c *CondColumn) PayloadBitsPerRow() float64 {
	if c.Rows == 0 {
		return 0
	}
	return float64((len(c.PackedRanks)+len(c.HasPatchBM)+len(c.Patches)*8)*8) / float64(c.Rows)
}

// DecodeCodeAt performs O(1) point decoding for row (at most 3 dependent lookups
// on non-patched rows: context -> rank arena -> code). Zero allocations.
func (c *CondColumn) DecodeCodeAt(row uint32, p0Code, p1Code uint32) uint32 {
	if c.ParentCount == 0 {
		return uint32(readPackedU64(c.PackedRanks, uint64(row), c.BitWidth))
	}
	if c.isPatched(int(row)) {
		return c.lookupPatch(row)
	}
	ctx := p0Code
	if c.ParentCount == 2 {
		ctx = ctx*c.Parent1Card + p1Code
	}
	var rk uint32
	if c.BitWidth > 0 {
		rk = uint32(readPackedU64(c.PackedRanks, uint64(row), c.BitWidth))
	}
	return c.Arena[c.RankOff[ctx]+rk]
}

// DecodeBatchInto decodes all rows into dst at 0 B/op, 0 allocs/op warm.
func (c *CondColumn) DecodeBatchInto(dst, p0Codes, p1Codes []uint32) []uint32 {
	n := int(c.Rows)
	dst = resizeScratch(dst, n)
	if n == 0 {
		return dst
	}
	if c.ParentCount == 0 {
		if c.BitWidth == 0 {
			clear(dst)
			return dst
		}
		br := newBitReader(c.PackedRanks, c.BitWidth)
		for i := range n {
			dst[i] = br.next(i)
		}
		return dst
	}
	if c.BitWidth == 0 {
		for i := range n {
			dst[i] = c.Arena[c.RankOff[c.ctxAt(i, p0Codes, p1Codes)]]
		}
	} else {
		br := newBitReader(c.PackedRanks, c.BitWidth)
		for i := range n {
			dst[i] = c.Arena[c.RankOff[c.ctxAt(i, p0Codes, p1Codes)]+br.next(i)]
		}
	}
	if len(c.HasPatchBM) != 0 {
		for _, p := range c.Patches {
			dst[p.Row] = p.Code
		}
	}
	return dst
}

// FilterEqInto pushes `Y == targetCode` directly into the rank domain by
// mapping each context x to its expected rank T[x, targetCode] once using
// caller-owned targetRankBuf, then scanning packed b*-bit ranks at 0 B/op warm.
func (c *CondColumn) FilterEqInto(dst []uint32, targetCode uint32, p0Codes, p1Codes []uint32, targetRankBuf []int32) ([]uint32, []int32) {
	n := int(c.Rows)
	if n == 0 || targetCode >= c.CardY {
		return dst, targetRankBuf
	}
	if c.ParentCount == 0 {
		br := newBitReader(c.PackedRanks, c.BitWidth)
		for i := range n {
			var v uint32
			if c.BitWidth > 0 {
				v = br.next(i)
			}
			if v == targetCode {
				dst = append(dst, uint32(i))
			}
		}
		return dst, targetRankBuf
	}

	nCtx := len(c.RankOff)
	tRank := resizeScratch(targetRankBuf, nCtx)
	limit := uint32(1) << c.BitWidth
	if c.BitWidth == 32 {
		limit = ^uint32(0)
	}
	for ctx := range nCtx {
		off := c.RankOff[ctx]
		tRank[ctx] = -1
		for rk := range min(limit, c.CardY) {
			if c.Arena[off+rk] == targetCode {
				tRank[ctx] = int32(rk)
				break
			}
		}
	}
	br := newBitReader(c.PackedRanks, c.BitWidth)
	for i := range n {
		var rk uint32
		if c.BitWidth > 0 {
			rk = br.next(i)
		}
		if c.isPatched(i) {
			if c.lookupPatch(uint32(i)) == targetCode {
				dst = append(dst, uint32(i))
			}
			continue
		}
		if int32(rk) == tRank[c.ctxAt(i, p0Codes, p1Codes)] {
			dst = append(dst, uint32(i))
		}
	}
	return dst, tRank
}

func (c *CondColumn) lookupPatch(row uint32) uint32 {
	idx := sort.Search(len(c.Patches), func(i int) bool { return c.Patches[i].Row >= row })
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
	dst = append(dst, cncdMagic[0], cncdMagic[1], cncdMagic[2], cncdMagic[3], cncdVersion, c.BitWidth, c.ParentCount, 0)
	dst = appendU32LE(dst, c.Rows)
	dst = appendU32LE(dst, c.CardY)
	dst = appendU32LE(dst, uint32(len(c.PackedRanks)))
	dst = appendU32LE(dst, uint32(len(c.HasPatchBM)))
	dst = appendU32LE(dst, uint32(len(c.Patches)))
	dst = append(dst, c.PackedRanks...)
	dst = append(dst, c.HasPatchBM...)
	for _, p := range c.Patches {
		dst = appendU32LE(appendU32LE(dst, p.Row), p.Code)
	}
	return appendFrameCRC(dst, start), nil
}

// OpenCondColumn validates a CNCD frame (magic, version, CRC32C, exact lengths,
// sorted patch rows, bounds) and binds it to edge.
func OpenCondColumn(src []byte, edge *CondEdge) (*CondColumn, error) {
	cc := &CondColumn{}
	if err := cc.Open(src, edge); err != nil {
		return nil, err
	}
	return cc, nil
}

// Open validates a CNCD frame and populates dst, reusing
// dst.Patches for 0 B/op, 0 allocs/op warm opens.
func (dst *CondColumn) Open(src []byte, edge *CondEdge) error {
	if dst == nil || edge == nil || len(src) < cncdHeaderLen+frameCRCLen ||
		string(src[:4]) != cncdMagic || src[4] != cncdVersion || src[7] != 0 || !validCRC(src) {
		return ErrCondCorrupt
	}
	bw, pCount := src[5], src[6]
	rows := binary.LittleEndian.Uint32(src[8:])
	cardY := binary.LittleEndian.Uint32(src[12:])
	packedLen := binary.LittleEndian.Uint32(src[16:])
	bmLen := binary.LittleEndian.Uint32(src[20:])
	patchCount := binary.LittleEndian.Uint32(src[24:])
	if bw != edge.BitWidth || pCount != edge.ParentCount || cardY != edge.ChildCard ||
		uint64(packedLen) != packedByteLen(uint64(rows), bw) ||
		(patchCount == 0 && bmLen != 0) ||
		(patchCount > 0 && int(bmLen) != (int(rows)+7)>>3) ||
		uint64(cncdHeaderLen)+uint64(packedLen)+uint64(bmLen)+uint64(patchCount)*8+uint64(frameCRCLen) != uint64(len(src)) {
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
		patches = resizeScratch(patches, int(patchCount))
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
		Rows: rows, CardY: cardY, BitWidth: bw,
		ParentCount: pCount, Parent0: edge.Parent0, Parent1: edge.Parent1,
		Parent1Card: edge.Parent1Card, RankOff: edge.RankOff, Arena: edge.Arena,
		PackedRanks: packed, HasPatchBM: bm, Patches: patches,
	}
	return nil
}
