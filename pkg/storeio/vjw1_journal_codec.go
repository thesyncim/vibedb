package storeio

import (
	"bytes"
	"encoding/binary"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibecodec/vjw1"
)

const (
	// recoveryRecordKindCompressedBatch stores an atomic batch record (same
	// logical semantics as recoveryRecordKindBatch) using a VJW front-coded
	// LZ4 body inside the standard VRED sector-padded CRC32C envelope.
	recoveryRecordKindCompressedBatch = uint16(7)
	// recoveryRecordKindCompressedDeltaBatch stores a consecutive-generation
	// delta batch record (same logical semantics as recoveryRecordKindDeltaBatch)
	// using a VJW front-coded LZ4 body inside the standard VRED envelope.
	recoveryRecordKindCompressedDeltaBatch = uint16(8)

	vjwBatchHeaderSize         = vjw1.BatchHeaderSize
	vjwBatchMinCompressEntries = 1
	vjwBatchMinCompressBytes   = vjw1.MinCompressBytes
)

// vjwDecodeScratch owns reusable decompression and front-code key reconstruction
// buffers for RecoveryJournal replay and OpenRecoveryJournal tail scans.
type vjwDecodeScratch struct {
	raw   []byte
	arena []byte
}

// vjwWireKindFor returns the compressed wire kind for a batch record kind.
func vjwWireKindFor(logicalKind uint16) (uint16, bool) {
	switch logicalKind {
	case recoveryRecordKindBatch:
		return recoveryRecordKindCompressedBatch, true
	case recoveryRecordKindDeltaBatch:
		return recoveryRecordKindCompressedDeltaBatch, true
	default:
		return 0, false
	}
}

// vjwLogicalKindFor maps a compressed wire kind back to its logical batch kind.
func vjwLogicalKindFor(wireKind uint16) (uint16, bool) {
	switch wireKind {
	case recoveryRecordKindCompressedBatch:
		return recoveryRecordKindBatch, true
	case recoveryRecordKindCompressedDeltaBatch:
		return recoveryRecordKindDeltaBatch, true
	default:
		return 0, false
	}
}

// encodeVJWBatchRecordInto validates, front-codes, LZ4-compresses, frames, and
// CRC32C-seals a VJW1 batch or delta-batch record directly into dst with zero
// intermediate compressed-body buffer or copy. It returns ok=false (leaving dst
// safe to overwrite) when the batch is smaller than vjwBatchMinCompressBytes,
// when any entry fails validation, or when compression does not strictly reduce
// the padded size below uncompressedPadded.
func encodeVJWBatchRecordInto(
	dst []byte,
	sectorSize uint32,
	wireKind uint16,
	sequence uint64,
	generation uint64,
	entries []RecoveryBatchEntry,
	uncompressedPadded int,
	rawScratch []byte,
	compressor *lz4.Compressor,
) (outRaw []byte, outCompressor *lz4.Compressor, compressedPadded int, ok bool) {
	logicalKind, kindOK := vjwLogicalKindFor(wireKind)
	if !kindOK ||
		len(entries) < vjwBatchMinCompressEntries ||
		uncompressedPadded <= int(sectorSize) ||
		uncompressedPadded < vjwBatchMinCompressBytes ||
		len(dst) < uncompressedPadded {
		return rawScratch, compressor, 0, false
	}
	maxUsefulPadded := uncompressedPadded - int(sectorSize)
	maxUsefulComp := maxUsefulPadded - RecoveryJournalRecordPrefixSize - RecoveryJournalRecordTrailerSize - vjwBatchHeaderSize
	if maxUsefulComp <= 0 {
		return rawScratch, compressor, 0, false
	}
	if cap(rawScratch) < uncompressedPadded {
		rawScratch = make([]byte, 0, uncompressedPadded)
	}
	raw := rawScratch[:0]
	var prevKey []byte
	var arenaLen uint64

	for i := range entries {
		e := entries[i]
		if len(e.Key) == 0 || e.Kind > 255 ||
			!recoveryBatchEntryKindAllowed(logicalKind, e.Kind) ||
			!recoveryBatchEntryWellFormed(e.Kind, e.Value) {
			return raw, compressor, 0, false
		}
		if logicalKind != recoveryRecordKindDeltaBatch && i > 0 && bytes.Compare(prevKey, e.Key) >= 0 {
			return raw, compressor, 0, false
		}
		shared := 0
		if i > 0 {
			shared = vjw1.CommonPrefix(prevKey, e.Key)
		}
		suffix := e.Key[shared:]
		if shared > 0 {
			nextArena, addOK := checkedSizeAdd(arenaLen, uint64(len(e.Key)), RecoveryJournalMaxCapacityBytes)
			if !addOK {
				return raw, compressor, 0, false
			}
			arenaLen = nextArena
		}
		raw = append(raw, byte(e.Kind))
		raw = vjw1.AppendVarint(raw, uint64(shared))
		raw = vjw1.AppendVarint(raw, uint64(len(suffix)))
		raw = vjw1.AppendVarint(raw, uint64(len(e.Value)))
		raw = append(raw, suffix...)
		raw = append(raw, e.Value...)
		if uint64(len(raw)) > RecoveryJournalMaxCapacityBytes {
			return raw, compressor, 0, false
		}
		prevKey = e.Key
	}
	rawLen := len(raw)
	if rawLen == 0 || rawLen <= vjwBatchHeaderSize {
		return raw, compressor, 0, false
	}
	if compressor == nil {
		compressor = new(lz4.Compressor)
	}
	compStart := RecoveryJournalRecordPrefixSize + vjwBatchHeaderSize
	n, err := compressor.CompressBlock(raw, dst[compStart:compStart+maxUsefulComp])
	if err != nil || n <= 0 || n >= rawLen || n > maxUsefulComp {
		return raw, compressor, 0, false
	}
	bodyLen := vjwBatchHeaderSize + n
	bodyEnd := RecoveryJournalRecordPrefixSize + bodyLen
	padded, padOK := checkedRecoveryPadRaw(
		sectorSize,
		uint64(bodyEnd)+uint64(RecoveryJournalRecordTrailerSize),
	)
	if !padOK || padded >= uncompressedPadded {
		return raw, compressor, 0, false
	}
	buf := dst[:padded]
	writeRecoveryRecordPrefix(buf, wireKind, sequence, generation, uint32(len(entries)), uint32(bodyLen))
	vh := buf[RecoveryJournalRecordPrefixSize : RecoveryJournalRecordPrefixSize+vjwBatchHeaderSize]
	_ = vh[15]
	binary.LittleEndian.PutUint32(vh[0:4], vjw1.BatchMagic)
	binary.LittleEndian.PutUint32(vh[4:8], uint32(rawLen))
	binary.LittleEndian.PutUint32(vh[8:12], uint32(arenaLen))
	binary.LittleEndian.PutUint32(vh[12:16], 0)
	checksum := vjw1.Checksum(buf[:bodyEnd])
	writeRecoveryRecordTrailer(buf, bodyEnd, generation, checksum)
	return raw, compressor, padded, true
}

// decodeRecoveryCompressedBatchRecord validates and decodes one VJW compressed
// batch or delta-batch record at the start of src via vibecodec/vjw1.
func decodeRecoveryCompressedBatchRecord(
	src []byte,
	sectorSize uint32,
	expectedSequence uint64,
	wireKind uint16,
	scratch []RecoveryBatchEntry,
	vjwSc *vjwDecodeScratch,
	discard bool,
) (RecoveryRecord, int, error) {
	var sc *vjw1.Scratch
	var local vjw1.Scratch
	if vjwSc != nil {
		local = vjw1.Scratch{Raw: vjwSc.raw, Arena: vjwSc.arena}
		sc = &local
	}
	rec, n, err := vjw1.DecodeCompressedBatchRecord(
		src, sectorSize, expectedSequence, wireKind, scratch, sc, discard,
	)
	if vjwSc != nil {
		vjwSc.raw = local.Raw
		vjwSc.arena = local.Arena
	}
	return rec, n, mapVJW1Err(err)
}
