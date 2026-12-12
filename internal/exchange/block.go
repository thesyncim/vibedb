package exchange

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"

	"github.com/pierrec/lz4/v4"
)

const (
	blockMagic         uint32 = 0x56425842 // "VBXB" (columnar + optional LZ4 v1)
	blockVersion       uint8  = 1
	blockHeader               = 16
	blockFlagLZ4       uint8  = 1 << 0
	minLZ4CompressSize        = 64
	inlineBlockColumns        = 16

	MaxBlockColumns uint32 = 1 << 16
	MaxBlockCells   uint64 = 1 << 20
)

var (
	ErrBlockShape = errors.New("exchange: row block has an invalid shape")
	ErrBlockLimit = errors.New("exchange: row block exceeds its row, cell, or byte bound")
	ErrBlockData  = errors.New("exchange: row block data is malformed")
)

type lz4CompState struct {
	comp    lz4.Compressor
	rawBuf  []byte
	compBuf []byte
}

var lz4CompPool = sync.Pool{
	New: func() any {
		return &lz4CompState{}
	},
}

// PartitionedBlocks owns one reusable block builder per output partition. It
// reserves a worst-case memory promise at construction, grows each column
// arena lazily, and recycles a single output buffer across flushes so active
// partitions do not retain both column streams and full output buffers.
type PartitionedBlocks struct {
	builders []BlockBuilder
	active   []bool
	freeOut  []byte
	columns  uint32
	maxRows  uint32
	maxBytes uint32
}

func NewPartitionedBlocks(
	partitions, columns, maxRows, maxBytes uint32,
	maxMemory uint64,
) (*PartitionedBlocks, error) {
	if partitions == 0 || partitions > MaxPartitions || maxMemory == 0 ||
		uint64(partitions)*uint64(maxBytes) > maxMemory {
		return nil, ErrBlockLimit
	}
	if !validBlockLimits(columns, maxRows, maxBytes) {
		return nil, ErrBlockLimit
	}
	return &PartitionedBlocks{
		builders: make([]BlockBuilder, partitions), active: make([]bool, partitions),
		columns: columns, maxRows: maxRows, maxBytes: maxBytes,
	}, nil
}

// Append appends row to partition. flush is true only when an existing
// non-empty block must be synchronously sent and reset before retrying the same
// row. An individually impossible row returns ErrBlockLimit directly.
func (p *PartitionedBlocks) Append(partition uint32, row []Cell) (flush bool, err error) {
	if p == nil || int(partition) >= len(p.builders) {
		return false, ErrPartitions
	}
	if !p.active[partition] {
		if err := p.builders[partition].Reset(nil, p.columns, p.maxRows, p.maxBytes); err != nil {
			return false, err
		}
		p.active[partition] = true
	}
	err = p.builders[partition].AppendRow(row)
	if !errors.Is(err, ErrBlockLimit) {
		return false, err
	}
	if p.builders[partition].rows == 0 {
		return false, err
	}
	return true, nil
}

// Block returns the current borrowed block. A zero row count means this
// partition has nothing to flush.
func (p *PartitionedBlocks) Block(partition uint32) ([]byte, uint32, error) {
	if p == nil || int(partition) >= len(p.builders) {
		return nil, 0, ErrPartitions
	}
	if !p.active[partition] {
		return nil, 0, nil
	}
	b := &p.builders[partition]
	if !b.finalized && b.out == nil && cap(p.freeOut) > 0 {
		b.out = p.freeOut[:0]
		p.freeOut = nil
	}
	data, rows := b.Bytes()
	return data, rows, nil
}

// ResetPartition releases the logical contents after a synchronous push while
// retaining its column arena capacity and recycling the output buffer across
// partitions.
func (p *PartitionedBlocks) ResetPartition(partition uint32) error {
	if p == nil || int(partition) >= len(p.builders) {
		return ErrPartitions
	}
	if !p.active[partition] {
		return nil
	}
	b := &p.builders[partition]
	if out := b.out; cap(out) > cap(p.freeOut) && cap(out) <= int(p.maxBytes) {
		p.freeOut = out[:0]
	}
	return b.Reset(nil, p.columns, p.maxRows, p.maxBytes)
}

func (p *PartitionedBlocks) retainedBytes() int {
	if p == nil {
		return 0
	}
	total := cap(p.freeOut)
	for i := range p.builders {
		total += p.builders[i].retainedBytes()
	}
	return total
}

func (p *PartitionedBlocks) Partitions() uint32 {
	if p == nil {
		return 0
	}
	return uint32(len(p.builders))
}

func (p *PartitionedBlocks) ReservedBytes() uint64 {
	if p == nil {
		return 0
	}
	return uint64(len(p.builders)) * uint64(p.maxBytes)
}

// Cell is one opaque canonical value. Null cells carry no bytes; every other
// cell borrows already-encoded value bytes. The block codec deliberately does
// not interpret JSON, allocate strings, or retain per-cell objects.
type Cell struct {
	Null  bool
	Bytes []byte
}

type colBuilder struct {
	bitset  []byte
	lengths []byte
	data    []byte
}

// BlockBuilder appends rows into reusable column-major streams and emits
// compact "VBXB" blocks (packed null bitsets, uvarint lengths, contiguous
// column data, and optional LZ4 block compression). Reset retains caller
// output storage and bounded internal column buffers so warm-path encoding
// performs zero allocations without retaining oversized scratch buffers.
type BlockBuilder struct {
	out             []byte
	cols            []colBuilder
	columns         uint32
	rows            uint32
	maxRows         uint32
	maxBytes        uint32
	rawPayloadBytes int
	colCapBytes     int
	finalized       bool
}

func (b *BlockBuilder) retainedBytes() int {
	if b == nil {
		return 0
	}
	total := cap(b.out)
	for i := range b.cols {
		total += cap(b.cols[i].bitset) + cap(b.cols[i].lengths) + cap(b.cols[i].data)
	}
	return total
}

//go:noinline
func (b *BlockBuilder) trimColBuffers(maxBitset, maxPayload, colCapBudget int) {
	maxBitsetKeep := max(maxBitset, 16)
	maxPayloadKeep := max(maxPayload, 16)
	var totalColCap int
	for i := range b.cols {
		cb := &b.cols[i]
		if cap(cb.bitset) > maxBitsetKeep {
			cb.bitset = nil
		} else {
			cb.bitset = cb.bitset[:0]
		}
		if cap(cb.lengths) > maxPayloadKeep {
			cb.lengths = nil
		} else {
			cb.lengths = cb.lengths[:0]
		}
		if cap(cb.data) > maxPayloadKeep {
			cb.data = nil
		} else {
			cb.data = cb.data[:0]
		}
		totalColCap += cap(cb.bitset) + cap(cb.lengths) + cap(cb.data)
	}
	// If cross-column skew across resets caused aggregate column capacity to
	// outgrow the block's payload budget, release column buffers so retained
	// memory stays bounded near maxBytes instead of growing to columns*maxBytes.
	if totalColCap > colCapBudget {
		for i := range b.cols {
			b.cols[i].bitset = nil
			b.cols[i].lengths = nil
			b.cols[i].data = nil
		}
		totalColCap = 0
	}
	b.colCapBytes = totalColCap
}

// Reset starts one block. storage may be the result of a previous Bytes call;
// its capacity is reused. Passing nil defers output allocation until Bytes so
// accumulating builders do not retain idle maxBytes output buffers. Limits
// cannot exceed the exchange wire bounds.
func (b *BlockBuilder) Reset(storage []byte, columns, maxRows, maxBytes uint32) error {
	if b == nil || !validBlockLimits(columns, maxRows, maxBytes) {
		return ErrBlockLimit
	}
	b.out = storage[:0]
	colsShrank := false
	if cap(b.cols) < int(columns) {
		b.cols = make([]colBuilder, columns)
		b.colCapBytes = 0
	} else {
		if oldLen := len(b.cols); oldLen > int(columns) {
			clear(b.cols[columns:oldLen])
			colsShrank = true
		}
		if cap(b.cols) > int(columns)*2 && cap(b.cols) > 64 {
			b.cols = make([]colBuilder, columns)
			b.colCapBytes = 0
			colsShrank = false
		} else {
			b.cols = b.cols[:columns]
		}
	}
	maxPayload := int(maxBytes) - blockHeader
	colCapBudget := max(maxPayload+maxPayload/4, int(columns)*64)
	if colsShrank || maxBytes < b.maxBytes || maxRows < b.maxRows || b.colCapBytes > colCapBudget {
		maxBitset := min((int(maxRows)+7)>>3, maxPayload)
		b.trimColBuffers(maxBitset, maxPayload, colCapBudget)
	} else {
		for i := range b.cols {
			b.cols[i].bitset = b.cols[i].bitset[:0]
			b.cols[i].lengths = b.cols[i].lengths[:0]
			b.cols[i].data = b.cols[i].data[:0]
		}
	}
	b.columns, b.rows, b.maxRows, b.maxBytes = columns, 0, maxRows, maxBytes
	b.rawPayloadBytes = 0
	b.finalized = false
	return nil
}

func validBlockLimits(columns, maxRows, maxBytes uint32) bool {
	return columns != 0 && columns <= MaxBlockColumns &&
		maxRows != 0 && maxRows <= MaxBatchRows && maxBytes >= blockHeader &&
		maxBytes <= MaxBatchBytes && uint64(columns)*uint64(maxRows) <= MaxBlockCells
}

// ValidBlockLimits reports whether one negotiated intermediate block shape is
// within the hard exchange bounds.
func ValidBlockLimits(columns, maxRows, maxBytes uint32) bool {
	return validBlockLimits(columns, maxRows, maxBytes)
}

func uvarintLen(v uint64) int {
	switch {
	case v < 1<<7:
		return 1
	case v < 1<<14:
		return 2
	case v < 1<<21:
		return 3
	case v < 1<<28:
		return 4
	default:
		var buf [binary.MaxVarintLen64]byte
		return binary.PutUvarint(buf[:], v)
	}
}

func growBoundedCap(curCap, need, maxCap int) int {
	var next int
	if curCap < 4<<10 {
		next = curCap * 2
	} else {
		next = curCap + curCap/4
	}
	if next < need {
		next = need
	}
	if next > maxCap {
		next = maxCap
	}
	if next < need {
		next = need
	}
	return next
}

func growOutCap(curCap, need, maxCap int) int {
	if curCap == 0 {
		return need
	}
	return growBoundedCap(curCap, need, maxCap)
}

//go:noinline
func (b *BlockBuilder) growColBitset(cb *colBuilder, maxCap int) {
	oldCap := cap(cb.bitset)
	need := len(cb.bitset) + 1
	next := make([]byte, need, growBoundedCap(oldCap, need, maxCap))
	copy(next, cb.bitset)
	cb.bitset = next
	b.colCapBytes += cap(next) - oldCap
}

//go:noinline
func (b *BlockBuilder) growColLengthByte(cb *colBuilder, v byte, maxCap int) {
	oldCap := cap(cb.lengths)
	need := len(cb.lengths) + 1
	next := make([]byte, len(cb.lengths), growBoundedCap(oldCap, need, maxCap))
	copy(next, cb.lengths)
	cb.lengths = append(next, v)
	b.colCapBytes += cap(cb.lengths) - oldCap
}

//go:noinline
func (b *BlockBuilder) appendColLengthUvarint(cb *colBuilder, v uint64, maxCap int) {
	need := len(cb.lengths) + uvarintLen(v)
	if need > cap(cb.lengths) {
		oldCap := cap(cb.lengths)
		next := make([]byte, len(cb.lengths), growBoundedCap(oldCap, need, maxCap))
		copy(next, cb.lengths)
		cb.lengths = next
		b.colCapBytes += cap(next) - oldCap
	}
	cb.lengths = binary.AppendUvarint(cb.lengths, v)
}

//go:noinline
func (b *BlockBuilder) growColData(cb *colBuilder, src []byte, maxCap int) {
	oldCap := cap(cb.data)
	need := len(cb.data) + len(src)
	next := make([]byte, need, growBoundedCap(oldCap, need, maxCap))
	copy(next, cb.data)
	copy(next[len(cb.data):], src)
	cb.data = next
	b.colCapBytes += cap(next) - oldCap
}

// AppendRow appends one exact-width row. It is atomic with respect to a limit
// refusal: the builder remains unchanged when the row cannot fit.
func (b *BlockBuilder) AppendRow(row []Cell) error {
	if b == nil || b.columns == 0 || len(row) != int(b.columns) {
		return ErrBlockShape
	}
	if b.rows == b.maxRows {
		return ErrBlockLimit
	}
	needNewBitsetByte := (b.rows & 7) == 0
	var rowDelta uint64
	if needNewBitsetByte {
		rowDelta = uint64(b.columns)
	}
	limitBudget := uint64(b.maxBytes) - uint64(blockHeader) - uint64(b.rawPayloadBytes)
	limitExceeded := rowDelta > limitBudget
	for i := range row {
		cell := &row[i]
		if cell.Null {
			if len(cell.Bytes) != 0 {
				return ErrBlockShape
			}
			continue
		}
		if limitExceeded {
			continue
		}
		vlen := uint64(len(cell.Bytes))
		if vlen > limitBudget {
			limitExceeded = true
			continue
		}
		var ulen uint64
		if vlen < 0x80 {
			ulen = 1
		} else {
			ulen = uint64(uvarintLen(vlen))
		}
		cellBytes := ulen + vlen
		if cellBytes > limitBudget-rowDelta {
			limitExceeded = true
			continue
		}
		rowDelta += cellBytes
	}
	if limitExceeded {
		return ErrBlockLimit
	}

	maxPayload := int(b.maxBytes) - blockHeader
	byteIdx := int(b.rows >> 3)
	bitMask := byte(1 << (b.rows & 7))
	cols := b.cols[:len(row)]
	if needNewBitsetByte {
		maxBitset := min((int(b.maxRows)+7)>>3, maxPayload)
		for i := range cols {
			cb := &cols[i]
			if len(cb.bitset) < cap(cb.bitset) {
				cb.bitset = cb.bitset[:len(cb.bitset)+1]
				cb.bitset[byteIdx] = 0
			} else {
				b.growColBitset(cb, maxBitset)
			}
		}
	}
	for i := range row {
		cell := &row[i]
		if cell.Null {
			continue
		}
		cb := &cols[i]
		cb.bitset[byteIdx] |= bitMask
		vlen := len(cell.Bytes)
		if vlen < 0x80 {
			if n := len(cb.lengths); n < cap(cb.lengths) {
				cb.lengths = cb.lengths[:n+1]
				cb.lengths[n] = byte(vlen)
			} else {
				b.growColLengthByte(cb, byte(vlen), maxPayload)
			}
		} else {
			b.appendColLengthUvarint(cb, uint64(vlen), maxPayload)
		}
		if n := len(cb.data); n+vlen <= cap(cb.data) {
			cb.data = cb.data[:n+vlen]
			copy(cb.data[n:], cell.Bytes)
		} else {
			b.growColData(cb, cell.Bytes, maxPayload)
		}
	}
	b.rows++
	b.rawPayloadBytes += int(rowDelta)
	b.finalized = false
	return nil
}

func (b *BlockBuilder) writeHeader(flags uint8) {
	binary.BigEndian.PutUint32(b.out[0:4], blockMagic)
	binary.BigEndian.PutUint32(b.out[4:8], b.columns)
	binary.BigEndian.PutUint32(b.out[8:12], b.rows)
	b.out[12] = flags
	b.out[13] = blockVersion
	b.out[14] = 0
	b.out[15] = 0
}

func (b *BlockBuilder) copyPayloadTo(dst []byte) {
	off := 0
	for i := range b.cols {
		cb := &b.cols[i]
		off += copy(dst[off:], cb.bitset)
		off += copy(dst[off:], cb.lengths)
		off += copy(dst[off:], cb.data)
	}
}

// Bytes returns the complete "VBXB" block and its row count. The bytes remain
// owned by the builder and may be reused by the next Reset only after the
// transport has synchronously consumed them.
func (b *BlockBuilder) Bytes() ([]byte, uint32) {
	if b == nil || b.columns == 0 {
		return nil, 0
	}
	if b.finalized {
		return b.out, b.rows
	}
	if b.rows == 0 || b.rawPayloadBytes == 0 {
		if cap(b.out) < blockHeader {
			b.out = make([]byte, blockHeader)
		} else {
			b.out = b.out[:blockHeader]
		}
		b.writeHeader(0)
		b.finalized = true
		return b.out, b.rows
	}

	totalUncompressed := blockHeader + b.rawPayloadBytes
	if b.rawPayloadBytes < minLZ4CompressSize {
		if cap(b.out) < totalUncompressed {
			b.out = make([]byte, totalUncompressed, growOutCap(cap(b.out), totalUncompressed, int(b.maxBytes)))
		} else {
			b.out = b.out[:totalUncompressed]
		}
		b.writeHeader(0)
		b.copyPayloadTo(b.out[blockHeader:totalUncompressed])
		b.finalized = true
		return b.out, b.rows
	}

	// LZ4-eligible path.
	// Only accept LZ4 when 4 (uncompressedLen) + compressedLen < rawPayloadBytes.
	// Note blockHeader + 4 + maxComp == totalUncompressed.
	state := lz4CompPool.Get().(*lz4CompState)
	maxComp := b.rawPayloadBytes - 4
	if cap(state.compBuf) < maxComp {
		state.compBuf = make([]byte, maxComp, growBoundedCap(cap(state.compBuf), maxComp, int(MaxBatchBytes)))
	}
	dst := state.compBuf[:maxComp]

	if cap(b.out) >= totalUncompressed {
		// Stage directly into b.out[blockHeader:] so incompressible blocks
		// finish with zero extra copy and never allocate state.rawBuf.
		b.out = b.out[:totalUncompressed]
		raw := b.out[blockHeader:totalUncompressed]
		b.copyPayloadTo(raw)
		n, err := state.comp.CompressBlock(raw, dst)
		if err == nil && n > 0 && n < maxComp {
			b.writeHeader(blockFlagLZ4)
			binary.BigEndian.PutUint32(b.out[blockHeader:blockHeader+4], uint32(len(raw)))
			copy(b.out[blockHeader+4:blockHeader+4+n], dst[:n])
			b.out = b.out[:blockHeader+4+n]
		} else {
			b.writeHeader(0)
		}
	} else {
		if cap(state.rawBuf) < b.rawPayloadBytes {
			state.rawBuf = make([]byte, b.rawPayloadBytes, growBoundedCap(cap(state.rawBuf), b.rawPayloadBytes, int(MaxBatchBytes)))
		}
		raw := state.rawBuf[:b.rawPayloadBytes]
		b.copyPayloadTo(raw)
		n, err := state.comp.CompressBlock(raw, dst)
		if err == nil && n > 0 && n < maxComp {
			wireLen := blockHeader + 4 + n
			if cap(b.out) < wireLen {
				b.out = make([]byte, wireLen, growOutCap(cap(b.out), wireLen, int(b.maxBytes)))
			} else {
				b.out = b.out[:wireLen]
			}
			b.writeHeader(blockFlagLZ4)
			binary.BigEndian.PutUint32(b.out[blockHeader:blockHeader+4], uint32(len(raw)))
			copy(b.out[blockHeader+4:wireLen], dst[:n])
		} else {
			b.out = make([]byte, totalUncompressed, growOutCap(cap(b.out), totalUncompressed, int(b.maxBytes)))
			b.writeHeader(0)
			copy(b.out[blockHeader:totalUncompressed], raw)
		}
	}

	if cap(state.rawBuf) > int(MaxBatchBytes) {
		state.rawBuf = nil
	}
	if cap(state.compBuf) > int(MaxBatchBytes) {
		state.compBuf = nil
	}
	lz4CompPool.Put(state)

	b.finalized = true
	return b.out, b.rows
}

const (
	colFlagAllPresent uint8 = 1 << 0
	colFlagAllNull    uint8 = 1 << 1
	colFlagSmallLens  uint8 = 1 << 2
)

type colCursor struct {
	bitsetOff uint32
	lenOff    uint32
	dataOff   uint32
	flags     uint8
}

// BlockDecoder is a reusable, zero-allocation decoder for exchange blocks.
// It retains its LZ4 decompression buffer and column cursor storage across
// Open calls. Cell bytes decoded from a compressed block borrow the decoder's
// internal buffer and remain valid until the next Open call on the same
// BlockDecoder.
type BlockDecoder struct {
	decompressBuf []byte
	cols          []colCursor
}

// Open validates data and returns a Block decoded using d's reusable buffers.
func (d *BlockDecoder) Open(data []byte) (Block, error) {
	return openBlock(data, d)
}

// Block is one validated, borrowed row block. OpenBlock performs a full bounded
// validation once; NextInto can then decode rows without error branches or
// allocation. A Block value is single-consumer.
type Block struct {
	data             []byte
	columns          uint32
	rows             uint32
	row              uint32
	compressed       bool
	allDenseSmallLen bool
	inlineCols       [inlineBlockColumns]colCursor
	extraCols        []colCursor
}

// OpenBlock validates data and returns a borrowed decoder. Uncompressed blocks
// borrow data directly with zero payload copies; LZ4-compressed blocks allocate
// an owned decompressed buffer (use BlockDecoder.Open to reuse buffers across
// blocks with zero allocations).
func OpenBlock(data []byte) (Block, error) {
	return openBlock(data, nil)
}

func openBlock(data []byte, dec *BlockDecoder) (Block, error) {
	if len(data) < blockHeader || len(data) > int(MaxBatchBytes) {
		return Block{}, ErrBlockData
	}
	if binary.BigEndian.Uint32(data[0:4]) != blockMagic {
		return Block{}, ErrBlockData
	}
	columns := binary.BigEndian.Uint32(data[4:8])
	rows := binary.BigEndian.Uint32(data[8:12])
	if columns == 0 || columns > MaxBlockColumns || rows > MaxBatchRows ||
		uint64(columns)*uint64(rows) > MaxBlockCells {
		return Block{}, ErrBlockLimit
	}
	flags := data[12]
	if flags&^blockFlagLZ4 != 0 || data[13] != blockVersion || data[14] != 0 || data[15] != 0 {
		return Block{}, ErrBlockData
	}

	var (
		bitsetBytes int
		minPayload  uint64
	)
	if rows > 0 {
		bitsetBytes = int((uint64(rows) + 7) >> 3)
		minPayload = uint64(columns) * uint64(bitsetBytes)
	}

	var payload []byte
	compressed := flags&blockFlagLZ4 != 0
	if compressed {
		if rows == 0 || len(data) <= blockHeader+4 {
			return Block{}, ErrBlockData
		}
		uncompressedLen := binary.BigEndian.Uint32(data[16:20])
		if uncompressedLen == 0 || uncompressedLen > MaxBatchBytes-blockHeader ||
			uint64(uncompressedLen) < minPayload {
			return Block{}, ErrBlockData
		}
		if dec != nil {
			if cap(dec.decompressBuf) < int(uncompressedLen) {
				dec.decompressBuf = make([]byte, uncompressedLen)
			} else {
				dec.decompressBuf = dec.decompressBuf[:uncompressedLen]
			}
			payload = dec.decompressBuf
		} else {
			payload = make([]byte, uncompressedLen)
		}
		n, err := lz4.UncompressBlock(data[blockHeader+4:], payload)
		if err != nil || n != int(uncompressedLen) {
			return Block{}, ErrBlockData
		}
	} else {
		payload = data[blockHeader:]
	}

	b := Block{
		data:       payload,
		columns:    columns,
		rows:       rows,
		compressed: compressed,
	}
	if rows == 0 {
		if len(payload) != 0 {
			return Block{}, ErrBlockData
		}
		return b, nil
	}
	if uint64(len(payload)) < minPayload {
		return Block{}, ErrBlockData
	}

	var cols []colCursor
	if columns <= inlineBlockColumns {
		cols = b.inlineCols[:columns]
	} else if dec != nil {
		if cap(dec.cols) < int(columns) {
			dec.cols = make([]colCursor, columns)
		} else {
			dec.cols = dec.cols[:columns]
		}
		b.extraCols = dec.cols
		cols = b.extraCols
	} else {
		b.extraCols = make([]colCursor, columns)
		cols = b.extraCols
	}

	var trailingMask byte
	if rem := rows & 7; rem != 0 {
		trailingMask = ^byte((1 << rem) - 1)
	}

	pos := 0
	payloadLen := len(payload)
	allDenseSmall := true
	for c := range cols {
		if payloadLen-pos < bitsetBytes {
			return Block{}, ErrBlockData
		}
		bitsetOff := pos
		bitset := payload[pos : pos+bitsetBytes]
		if trailingMask != 0 && bitset[bitsetBytes-1]&trailingMask != 0 {
			return Block{}, ErrBlockData
		}
		present := 0
		bi := 0
		for ; bi+8 <= bitsetBytes; bi += 8 {
			present += bits.OnesCount64(binary.LittleEndian.Uint64(bitset[bi : bi+8]))
		}
		for ; bi < bitsetBytes; bi++ {
			present += bits.OnesCount8(bitset[bi])
		}
		pos += bitsetBytes

		lenOff := pos
		var colDataBytes uint64
		allSmall := true
		remCells := present
		for remCells > 0 {
			// SWAR 8-byte fast path: validate and sum 8 single-byte (<128) uvarint lengths at once.
			if remCells >= 8 && pos+8 <= payloadLen {
				for remCells >= 8 && pos+8 <= payloadLen {
					w := binary.LittleEndian.Uint64(payload[pos : pos+8])
					if w&0x8080808080808080 != 0 {
						break
					}
					s := (w & 0x00FF00FF00FF00FF) + ((w >> 8) & 0x00FF00FF00FF00FF)
					s = (s + (s >> 16)) & 0x0000FFFF0000FFFF
					colDataBytes += (s + (s >> 32)) & 0xFFFF
					pos += 8
					remCells -= 8
				}
				if colDataBytes > uint64(payloadLen-pos) {
					return Block{}, ErrBlockData
				}
				if remCells == 0 {
					break
				}
			}
			if pos >= payloadLen {
				return Block{}, ErrBlockData
			}
			var v uint64
			if first := payload[pos]; first < 0x80 {
				v = uint64(first)
				pos++
			} else {
				allSmall = false
				var n int
				v, n = binary.Uvarint(payload[pos:])
				if n <= 0 || (n > 1 && payload[pos+n-1] == 0) {
					return Block{}, ErrBlockData
				}
				pos += n
			}
			rem := uint64(payloadLen - pos)
			if v > rem || colDataBytes > rem-v {
				return Block{}, ErrBlockData
			}
			colDataBytes += v
			remCells--
		}

		dataOff := pos
		pos += int(colDataBytes)
		var cflags uint8
		if present == int(rows) {
			cflags |= colFlagAllPresent
		} else if present == 0 {
			cflags |= colFlagAllNull
		}
		if allSmall {
			cflags |= colFlagSmallLens
		}
		if cflags != colFlagAllPresent|colFlagSmallLens {
			allDenseSmall = false
		}
		cols[c] = colCursor{
			bitsetOff: uint32(bitsetOff),
			lenOff:    uint32(lenOff),
			dataOff:   uint32(dataOff),
			flags:     cflags,
		}
	}

	if pos != payloadLen {
		return Block{}, ErrBlockData
	}
	b.allDenseSmallLen = allDenseSmall
	return b, nil
}

func (b *Block) Columns() uint32 {
	if b == nil {
		return 0
	}
	return b.columns
}

func (b *Block) Rows() uint32 {
	if b == nil {
		return 0
	}
	return b.rows
}

// Compressed reports whether the block payload was LZ4-compressed on the wire.
func (b *Block) Compressed() bool {
	if b == nil {
		return false
	}
	return b.compressed
}

// NextInto decodes the next row into exactly Columns cells. Cell bytes borrow
// the block backing and remain valid for the block lifetime.
func (b *Block) NextInto(row []Cell) bool {
	if b == nil || b.row == b.rows || len(row) != int(b.columns) {
		return false
	}

	var cols []colCursor
	if len(b.extraCols) != 0 {
		cols = b.extraCols
	} else {
		cols = b.inlineCols[:b.columns]
	}
	payload := b.data
	if b.allDenseSmallLen {
		for i := range cols {
			cur := &cols[i]
			size := uint32(payload[cur.lenOff])
			cur.lenOff++
			end := cur.dataOff + size
			row[i] = Cell{Bytes: payload[cur.dataOff:end:end]}
			cur.dataOff = end
		}
		b.row++
		return true
	}

	byteIdx := b.row >> 3
	bitMask := byte(1 << (b.row & 7))
	for i := range cols {
		cur := &cols[i]
		flags := cur.flags
		if flags&colFlagAllNull != 0 {
			row[i] = Cell{Null: true}
			continue
		}
		if flags&colFlagAllPresent == 0 && payload[cur.bitsetOff+byteIdx]&bitMask == 0 {
			row[i] = Cell{Null: true}
			continue
		}
		var size uint32
		if flags&colFlagSmallLens != 0 {
			size = uint32(payload[cur.lenOff])
			cur.lenOff++
		} else if first := payload[cur.lenOff]; first < 0x80 {
			size = uint32(first)
			cur.lenOff++
		} else {
			v, n := binary.Uvarint(payload[cur.lenOff:])
			size = uint32(v)
			cur.lenOff += uint32(n)
		}
		end := cur.dataOff + size
		row[i] = Cell{Bytes: payload[cur.dataOff:end:end]}
		cur.dataOff = end
	}
	b.row++
	return true
}
