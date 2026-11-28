package exchange

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"sync"

	"github.com/pierrec/lz4/v4"
)

const (
	blockMagicLegacy   uint32 = 0x56425842 // "VBXB" (legacy row-major v1)
	blockHeaderLegacy         = 12
	blockMagicV2       uint32 = 0x56425832 // "VBX2" (columnar + optional LZ4 v2)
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
	comp lz4.Compressor
	buf  []byte
}

var lz4CompPool = sync.Pool{
	New: func() any {
		return &lz4CompState{}
	},
}

// PartitionedBlocks owns one reusable block builder per output partition. It
// reserves a worst-case memory promise at construction but grows each arena
// lazily, so sparse repartition stages do not immediately allocate degree times
// block size.
type PartitionedBlocks struct {
	builders []BlockBuilder
	active   []bool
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
	data, rows := p.builders[partition].Bytes()
	return data, rows, nil
}

// ResetPartition releases the logical contents after a synchronous push while
// retaining its arena capacity for the next block.
func (p *PartitionedBlocks) ResetPartition(partition uint32) error {
	if p == nil || int(partition) >= len(p.builders) {
		return ErrPartitions
	}
	if !p.active[partition] {
		return nil
	}
	storage := p.builders[partition].out
	return p.builders[partition].Reset(storage, p.columns, p.maxRows, p.maxBytes)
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
// compact "VBX2" blocks (packed null bitsets, uvarint lengths, contiguous
// column data, and optional LZ4 block compression). Reset retains caller
// output storage and internal column buffers so warm-path encoding performs
// zero allocations.
type BlockBuilder struct {
	out             []byte
	cols            []colBuilder
	columns         uint32
	rows            uint32
	maxRows         uint32
	maxBytes        uint32
	rawPayloadBytes int
	finalized       bool
}

// Reset starts one block. storage may be the result of a previous Bytes call;
// its capacity is reused. Limits cannot exceed the exchange wire bounds.
func (b *BlockBuilder) Reset(storage []byte, columns, maxRows, maxBytes uint32) error {
	if b == nil || !validBlockLimits(columns, maxRows, maxBytes) {
		return ErrBlockLimit
	}
	b.out = storage[:0]
	if cap(b.out) < blockHeader {
		b.out = make([]byte, 0, min(int(maxBytes), 4<<10))
	}
	if cap(b.cols) < int(columns) {
		b.cols = make([]colBuilder, columns)
	} else {
		b.cols = b.cols[:columns]
	}
	for i := range b.cols {
		b.cols[i].bitset = b.cols[i].bitset[:0]
		b.cols[i].lengths = b.cols[i].lengths[:0]
		b.cols[i].data = b.cols[i].data[:0]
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
		if row[i].Null {
			if len(row[i].Bytes) != 0 {
				return ErrBlockShape
			}
			continue
		}
		if limitExceeded {
			continue
		}
		vlen := uint64(len(row[i].Bytes))
		if vlen > limitBudget {
			limitExceeded = true
			continue
		}
		cellBytes := uint64(uvarintLen(vlen)) + vlen
		if cellBytes > limitBudget-rowDelta {
			limitExceeded = true
			continue
		}
		rowDelta += cellBytes
	}
	if limitExceeded {
		return ErrBlockLimit
	}

	byteIdx := int(b.rows >> 3)
	bitMask := byte(1 << (b.rows & 7))
	for i := range row {
		cb := &b.cols[i]
		if needNewBitsetByte {
			cb.bitset = append(cb.bitset, 0)
		}
		if row[i].Null {
			continue
		}
		cb.bitset[byteIdx] |= bitMask
		vlen := len(row[i].Bytes)
		if vlen < 0x80 {
			cb.lengths = append(cb.lengths, byte(vlen))
		} else {
			cb.lengths = binary.AppendUvarint(cb.lengths, uint64(vlen))
		}
		cb.data = append(cb.data, row[i].Bytes...)
	}
	b.rows++
	b.rawPayloadBytes += int(rowDelta)
	b.finalized = false
	return nil
}

// Bytes returns the complete "VBX2" block and its row count. The bytes remain
// owned by the builder and may be reused by the next Reset only after the
// transport has synchronously consumed them.
func (b *BlockBuilder) Bytes() ([]byte, uint32) {
	if b == nil || b.columns == 0 {
		return nil, 0
	}
	if b.finalized {
		return b.out, b.rows
	}
	totalUncompressed := blockHeader + b.rawPayloadBytes
	if cap(b.out) < totalUncompressed {
		// Grow once to the admitted ceiling instead of relying on append's
		// geometric policy, whose spare capacity could exceed the reservation.
		b.out = make([]byte, totalUncompressed, b.maxBytes)
	} else {
		b.out = b.out[:totalUncompressed]
	}

	binary.BigEndian.PutUint32(b.out[0:4], blockMagicV2)
	binary.BigEndian.PutUint32(b.out[4:8], b.columns)
	binary.BigEndian.PutUint32(b.out[8:12], b.rows)
	b.out[12] = 0
	b.out[13] = 0
	b.out[14] = 0
	b.out[15] = 0

	if b.rows == 0 || b.rawPayloadBytes == 0 {
		b.finalized = true
		return b.out[:blockHeader], b.rows
	}

	payload := b.out[blockHeader:totalUncompressed]
	off := 0
	for i := range b.cols {
		cb := &b.cols[i]
		off += copy(payload[off:], cb.bitset)
		off += copy(payload[off:], cb.lengths)
		off += copy(payload[off:], cb.data)
	}

	if len(payload) >= minLZ4CompressSize {
		state := lz4CompPool.Get().(*lz4CompState)
		// Only accept LZ4 when 4 (uncompressedLen) + compressedLen < len(payload).
		maxComp := len(payload) - 4
		if cap(state.buf) < maxComp {
			state.buf = make([]byte, maxComp)
		}
		dst := state.buf[:maxComp]
		n, err := state.comp.CompressBlock(payload, dst)
		if err == nil && n > 0 && n < maxComp {
			b.out[12] = blockFlagLZ4
			binary.BigEndian.PutUint32(b.out[16:20], uint32(len(payload)))
			copy(b.out[20:20+n], dst[:n])
			b.out = b.out[:20+n]
		}
		if cap(state.buf) > int(MaxBatchBytes) {
			state.buf = nil
		}
		lz4CompPool.Put(state)
	}

	b.finalized = true
	return b.out, b.rows
}

type colCursor struct {
	bitsetOff uint32
	lenOff    uint32
	dataOff   uint32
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
	data       []byte
	columns    uint32
	rows       uint32
	row        uint32
	offset     int
	compressed bool
	legacy     bool
	inlineCols [inlineBlockColumns]colCursor
	extraCols  []colCursor
}

// OpenBlock validates data and returns a borrowed decoder. Uncompressed blocks
// borrow data directly with zero payload copies; LZ4-compressed blocks allocate
// an owned decompressed buffer (use BlockDecoder.Open to reuse buffers across
// blocks with zero allocations).
func OpenBlock(data []byte) (Block, error) {
	return openBlock(data, nil)
}

func openBlock(data []byte, dec *BlockDecoder) (Block, error) {
	if len(data) < blockHeaderLegacy || len(data) > int(MaxBatchBytes) {
		return Block{}, ErrBlockData
	}
	magic := binary.BigEndian.Uint32(data[0:4])
	switch magic {
	case blockMagicV2:
		return openBlockV2(data, dec)
	case blockMagicLegacy:
		return openBlockLegacy(data)
	default:
		return Block{}, ErrBlockData
	}
}

func openBlockV2(data []byte, dec *BlockDecoder) (Block, error) {
	if len(data) < blockHeader {
		return Block{}, ErrBlockData
	}
	columns := binary.BigEndian.Uint32(data[4:8])
	rows := binary.BigEndian.Uint32(data[8:12])
	if columns == 0 || columns > MaxBlockColumns || rows > MaxBatchRows ||
		uint64(columns)*uint64(rows) > MaxBlockCells {
		return Block{}, ErrBlockLimit
	}
	flags := data[12]
	if flags&^blockFlagLZ4 != 0 || data[13] != 0 || data[14] != 0 || data[15] != 0 {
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
	for c := range cols {
		if len(payload)-pos < bitsetBytes {
			return Block{}, ErrBlockData
		}
		bitsetOff := pos
		bitset := payload[pos : pos+bitsetBytes]
		if trailingMask != 0 && bitset[bitsetBytes-1]&trailingMask != 0 {
			return Block{}, ErrBlockData
		}
		present := 0
		for _, bb := range bitset {
			present += bits.OnesCount8(bb)
		}
		pos += bitsetBytes

		lenOff := pos
		var colDataBytes uint64
		for range present {
			if pos >= len(payload) {
				return Block{}, ErrBlockData
			}
			var v uint64
			if first := payload[pos]; first < 0x80 {
				v = uint64(first)
				pos++
			} else {
				var n int
				v, n = binary.Uvarint(payload[pos:])
				if n <= 0 || (n > 1 && payload[pos+n-1] == 0) {
					return Block{}, ErrBlockData
				}
				pos += n
			}
			rem := uint64(len(payload) - pos)
			if v > rem || colDataBytes > rem-v {
				return Block{}, ErrBlockData
			}
			colDataBytes += v
		}

		dataOff := pos
		pos += int(colDataBytes)
		cols[c] = colCursor{
			bitsetOff: uint32(bitsetOff),
			lenOff:    uint32(lenOff),
			dataOff:   uint32(dataOff),
		}
	}

	if pos != len(payload) {
		return Block{}, ErrBlockData
	}
	return b, nil
}

func openBlockLegacy(data []byte) (Block, error) {
	columns := binary.BigEndian.Uint32(data[4:8])
	rows := binary.BigEndian.Uint32(data[8:12])
	if columns == 0 || columns > MaxBlockColumns || rows > MaxBatchRows ||
		uint64(columns)*uint64(rows) > MaxBlockCells {
		return Block{}, ErrBlockLimit
	}
	offset := blockHeaderLegacy
	for range uint64(columns) * uint64(rows) {
		if offset >= len(data) {
			return Block{}, ErrBlockData
		}
		kind := data[offset]
		offset++
		switch kind {
		case 0:
		case 1:
			if len(data)-offset < 4 {
				return Block{}, ErrBlockData
			}
			size := binary.BigEndian.Uint32(data[offset:])
			offset += 4
			if uint64(size) > uint64(len(data)-offset) {
				return Block{}, ErrBlockData
			}
			offset += int(size)
		default:
			return Block{}, ErrBlockData
		}
	}
	if offset != len(data) {
		return Block{}, ErrBlockData
	}
	return Block{
		data:    data,
		columns: columns,
		rows:    rows,
		offset:  blockHeaderLegacy,
		legacy:  true,
	}, nil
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
	if b.legacy {
		for i := range row {
			kind := b.data[b.offset]
			b.offset++
			if kind == 0 {
				row[i] = Cell{Null: true}
				continue
			}
			size := int(binary.BigEndian.Uint32(b.data[b.offset:]))
			b.offset += 4
			row[i] = Cell{Bytes: b.data[b.offset : b.offset+size : b.offset+size]}
			b.offset += size
		}
		b.row++
		return true
	}

	var cols []colCursor
	if len(b.extraCols) != 0 {
		cols = b.extraCols
	} else {
		cols = b.inlineCols[:b.columns]
	}
	payload := b.data
	byteIdx := b.row >> 3
	bitMask := byte(1 << (b.row & 7))
	for i := range row {
		cur := &cols[i]
		if payload[cur.bitsetOff+byteIdx]&bitMask == 0 {
			row[i] = Cell{Null: true}
			continue
		}
		var size uint32
		if first := payload[cur.lenOff]; first < 0x80 {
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
