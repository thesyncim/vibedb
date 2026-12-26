package storeio

import (
	"bytes"
	"encoding/binary"
	"sync/atomic"

	"github.com/pierrec/lz4/v4"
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

	// RecoveryRecordKindCompressedBatch and RecoveryRecordKindCompressedDeltaBatch
	// are the wire kinds used for VJW-compressed batch records. Decode surfaces
	// them as RecoveryRecordKindBatch / RecoveryRecordKindDeltaBatch so replay
	// callers keep identical logical semantics.
	RecoveryRecordKindCompressedBatch      = recoveryRecordKindCompressedBatch
	RecoveryRecordKindCompressedDeltaBatch = recoveryRecordKindCompressedDeltaBatch

	vjwBatchHeaderSize = 16
	// vjwBatchMinCompressEntries skips compression on empty batches.
	vjwBatchMinCompressEntries = 1
	// vjwBatchMinCompressBytes skips front-coding and LZ4 probing on small
	// OLTP batches (under 2 KiB), including packed journals whose sectorSize
	// is 8 bytes, so tiny commits pay zero compression-probe overhead.
	vjwBatchMinCompressBytes = 2048
)

// vjwCompressorCacheCap bounds retained *lz4.Compressor instances (~139 KiB
// each) across GC cycles so low GOGC does not wipe a sync.Pool and churn
// multi-MiB allocations while keeping retained memory strictly bounded.
const vjwCompressorCacheCap = 4

var vjwCompressorSlots [vjwCompressorCacheCap]atomic.Pointer[lz4.Compressor]

func getVJWCompressor() *lz4.Compressor {
	for i := range vjwCompressorSlots {
		if c := vjwCompressorSlots[i].Swap(nil); c != nil {
			return c
		}
	}
	return new(lz4.Compressor)
}

func putVJWCompressor(c *lz4.Compressor) {
	if c == nil {
		return
	}
	for i := range vjwCompressorSlots {
		if vjwCompressorSlots[i].CompareAndSwap(nil, c) {
			return
		}
	}
}

// DrainVJWCompressorCache drops all cached *lz4.Compressor instances so callers
// or tests can reclaim retained memory explicitly.
func DrainVJWCompressorCache() {
	for i := range vjwCompressorSlots {
		vjwCompressorSlots[i].Store(nil)
	}
}

// vjwDecodeScratch owns reusable decompression and front-code key reconstruction
// buffers for RecoveryJournal replay and OpenRecoveryJournal tail scans.
type vjwDecodeScratch struct {
	raw   []byte
	arena []byte
}

func (s *vjwDecodeScratch) reset() {
	s.raw = s.raw[:0]
	s.arena = s.arena[:0]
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

// encodeVJWBatchBody front-codes entries into rawScratch, compresses them with
// a pooled *lz4.Compressor into compScratch, and returns the VJW batch payload.
// ok is false when compression does not strictly reduce the padded record size
// below uncompressedPadded (or when rawScratch exceeds the journal ceiling).
func encodeVJWBatchBody(
	entries []RecoveryBatchEntry,
	sectorSize uint32,
	uncompressedPadded int,
	rawScratch []byte,
	compScratch []byte,
) (payload []byte, outRaw []byte, outComp []byte, compressedPadded int, ok bool) {
	if len(entries) < vjwBatchMinCompressEntries ||
		uncompressedPadded <= int(sectorSize) ||
		uncompressedPadded < vjwBatchMinCompressBytes {
		return nil, rawScratch, compScratch, 0, false
	}
	if cap(rawScratch) < uncompressedPadded {
		rawScratch = make([]byte, 0, uncompressedPadded)
	}
	raw := rawScratch[:0]
	var prevKey []byte
	var arenaLen uint64

	for i := range entries {
		e := entries[i]
		if len(e.Key) == 0 || e.Kind > 255 {
			return nil, raw, compScratch, 0, false
		}
		shared := 0
		if i > 0 {
			shared = vjwCommonPrefix(prevKey, e.Key)
		}
		suffix := e.Key[shared:]
		if shared > 0 {
			nextArena, addOK := checkedSizeAdd(arenaLen, uint64(len(e.Key)), RecoveryJournalMaxCapacityBytes)
			if !addOK {
				return nil, raw, compScratch, 0, false
			}
			arenaLen = nextArena
		}
		raw = append(raw, byte(e.Kind))
		raw = appendVJWVarint(raw, uint64(shared))
		raw = appendVJWVarint(raw, uint64(len(suffix)))
		raw = appendVJWVarint(raw, uint64(len(e.Value)))
		raw = append(raw, suffix...)
		raw = append(raw, e.Value...)
		if uint64(len(raw)) > RecoveryJournalMaxCapacityBytes {
			return nil, raw, compScratch, 0, false
		}
		prevKey = e.Key
	}
	rawLen := len(raw)
	if rawLen == 0 || rawLen <= vjwBatchHeaderSize {
		return nil, raw, compScratch, 0, false
	}
	bound := lz4.CompressBlockBound(rawLen)
	if bound <= 0 {
		return nil, raw, compScratch, 0, false
	}
	needComp := vjwBatchHeaderSize + bound
	if cap(compScratch) < needComp {
		compScratch = make([]byte, needComp)
	}
	comp := compScratch[:needComp]

	compressor := getVJWCompressor()
	n, err := compressor.CompressBlock(raw, comp[vjwBatchHeaderSize:])
	putVJWCompressor(compressor)
	if err != nil || n <= 0 || n >= rawLen {
		return nil, raw, compScratch, 0, false
	}
	bodyLen := vjwBatchHeaderSize + n
	padded, padOK := checkedRecoveryPadRaw(
		sectorSize,
		uint64(RecoveryJournalRecordPrefixSize)+uint64(bodyLen)+uint64(RecoveryJournalRecordTrailerSize),
	)
	if !padOK || padded >= uncompressedPadded {
		return nil, raw, compScratch, 0, false
	}
	binary.LittleEndian.PutUint32(comp[0:4], vjwBatchMagic)
	binary.LittleEndian.PutUint32(comp[4:8], uint32(rawLen))
	binary.LittleEndian.PutUint32(comp[8:12], uint32(arenaLen))
	binary.LittleEndian.PutUint32(comp[12:16], 0)
	return comp[:bodyLen], raw, compScratch, padded, true
}

// encodeRecoveryCompressedBatchRecord writes a complete VRED-framed VJW
// compressed batch or delta-batch record into dst and returns its padded size.
func encodeRecoveryCompressedBatchRecord(
	dst []byte,
	sectorSize uint32,
	wireKind uint16,
	sequence uint64,
	generation uint64,
	entryCount uint32,
	vjwBody []byte,
	padded int,
) (int, error) {
	if len(dst) < padded {
		return 0, ErrInvalidWrite
	}
	buf := dst[:padded]
	binary.LittleEndian.PutUint32(buf[0:4], recoveryRecordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], wireKind)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], sequence)
	binary.LittleEndian.PutUint64(buf[16:24], generation)
	binary.LittleEndian.PutUint32(buf[24:28], entryCount)
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(vjwBody)))
	bodyEnd := RecoveryJournalRecordPrefixSize + len(vjwBody)
	copy(buf[RecoveryJournalRecordPrefixSize:bodyEnd], vjwBody)
	checksum := vjwChecksum(buf[:bodyEnd])
	binary.LittleEndian.PutUint32(buf[bodyEnd:bodyEnd+4], checksum)
	binary.LittleEndian.PutUint32(buf[bodyEnd+4:bodyEnd+8], ^checksum)
	sealRecoveryRecordTail(buf, bodyEnd, generation, checksum)
	return padded, nil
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
			shared = vjwCommonPrefix(prevKey, e.Key)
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
		raw = appendVJWVarint(raw, uint64(shared))
		raw = appendVJWVarint(raw, uint64(len(suffix)))
		raw = appendVJWVarint(raw, uint64(len(e.Value)))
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
	binary.LittleEndian.PutUint32(buf[0:4], recoveryRecordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], wireKind)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], sequence)
	binary.LittleEndian.PutUint64(buf[16:24], generation)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(entries)))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(bodyLen))
	binary.LittleEndian.PutUint32(buf[RecoveryJournalRecordPrefixSize:RecoveryJournalRecordPrefixSize+4], vjwBatchMagic)
	binary.LittleEndian.PutUint32(buf[RecoveryJournalRecordPrefixSize+4:RecoveryJournalRecordPrefixSize+8], uint32(rawLen))
	binary.LittleEndian.PutUint32(buf[RecoveryJournalRecordPrefixSize+8:RecoveryJournalRecordPrefixSize+12], uint32(arenaLen))
	binary.LittleEndian.PutUint32(buf[RecoveryJournalRecordPrefixSize+12:RecoveryJournalRecordPrefixSize+16], 0)
	checksum := vjwChecksum(buf[:bodyEnd])
	binary.LittleEndian.PutUint32(buf[bodyEnd:bodyEnd+4], checksum)
	binary.LittleEndian.PutUint32(buf[bodyEnd+4:bodyEnd+8], ^checksum)
	sealRecoveryRecordTail(buf, bodyEnd, generation, checksum)
	return raw, compressor, padded, true
}

// decodeRecoveryCompressedBatchRecord validates and decodes one VJW compressed
// batch or delta-batch record at the start of src. On success it returns a
// RecoveryRecord whose Kind is the logical kind (Batch or DeltaBatch).
func decodeRecoveryCompressedBatchRecord(
	src []byte,
	sectorSize uint32,
	expectedSequence uint64,
	wireKind uint16,
	scratch []RecoveryBatchEntry,
	vjwSc *vjwDecodeScratch,
	discard bool,
) (RecoveryRecord, int, error) {
	logicalKind, kindOK := vjwLogicalKindFor(wireKind)
	if !kindOK {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("unsupported compressed batch record kind")
	}
	sequence := binary.LittleEndian.Uint64(src[8:16])
	generation := binary.LittleEndian.Uint64(src[16:24])
	entryCount := binary.LittleEndian.Uint32(src[24:28])
	bodyLen := binary.LittleEndian.Uint32(src[28:32])
	if sequence != expectedSequence && sequence != 0 {
		return RecoveryRecord{}, 0, recoveryJournalTailError("compressed batch sequence")
	}
	bodyEnd := uint64(RecoveryJournalRecordPrefixSize) + uint64(bodyLen)
	if bodyEnd+RecoveryJournalRecordTrailerSize > uint64(len(src)) {
		return RecoveryRecord{}, 0, recoveryJournalTailError("compressed batch length overruns region")
	}
	checksum := vjwChecksum(src[:bodyEnd])
	stored := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	if stored != checksum ||
		binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) != ^checksum {
		if recoveryStandaloneLayoutAuthenticated(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				"compressed batch kind authenticates standalone layout",
			)
		}
		return RecoveryRecord{}, 0, recoveryJournalTailError("compressed batch checksum")
	}
	if sequence == 0 || generation == 0 || entryCount == 0 ||
		binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid compressed batch framing")
	}
	if uint64(entryCount) > uint64(maxIntValue) || !recoveryBatchEntryArenaFits(uint64(entryCount)) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid compressed batch entry count")
	}
	if logicalKind == recoveryRecordKindDeltaBatch && generation < uint64(entryCount) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid compressed delta batch generation range")
	}
	if bodyLen <= vjwBatchHeaderSize {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch header truncated")
	}
	body := src[RecoveryJournalRecordPrefixSize:bodyEnd]
	if binary.LittleEndian.Uint32(body[0:4]) != vjwBatchMagic ||
		binary.LittleEndian.Uint32(body[12:16]) != 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch header magic or flags")
	}
	rawLen := uint64(binary.LittleEndian.Uint32(body[4:8]))
	arenaLen := uint64(binary.LittleEndian.Uint32(body[8:12]))
	compData := body[vjwBatchHeaderSize:]
	if rawLen == 0 || rawLen > RecoveryJournalMaxCapacityBytes ||
		arenaLen > RecoveryJournalMaxCapacityBytes ||
		uint64(len(compData)) >= rawLen {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch length bounds")
	}
	// Every encoded entry needs at least 1 byte kind + 3 varint bytes + 1 byte key.
	if uint64(entryCount) > rawLen/5 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch entry count overruns raw stream")
	}
	padded, ok := checkedRecoveryPadRaw(
		sectorSize, bodyEnd+RecoveryJournalRecordTrailerSize,
	)
	if !ok {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid padded compressed batch length")
	}

	var rawBuf, arenaBuf []byte
	if vjwSc != nil {
		if uint64(cap(vjwSc.raw)) < rawLen {
			vjwSc.raw = make([]byte, int(rawLen))
		}
		rawBuf = vjwSc.raw[:int(rawLen)]
		if arenaLen > 0 {
			if uint64(cap(vjwSc.arena)) < arenaLen {
				vjwSc.arena = make([]byte, int(arenaLen))
			}
			arenaBuf = vjwSc.arena[:0]
		}
	} else {
		rawBuf = make([]byte, int(rawLen))
		if arenaLen > 0 {
			arenaBuf = make([]byte, 0, int(arenaLen))
		}
	}
	decompressed, err := lz4.UncompressBlock(compData, rawBuf)
	if err != nil || uint64(decompressed) != rawLen {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch LZ4 decompress failed")
	}

	entries := scratch[:0]
	if !discard && uint64(cap(entries)) < uint64(entryCount) {
		entries = make([]RecoveryBatchEntry, 0, entryCount)
	}
	cursor := 0
	var prevKey []byte
	for i := uint32(0); i < entryCount; i++ {
		if cursor >= len(rawBuf) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch entry kind overruns")
		}
		entryKind := uint16(rawBuf[cursor])
		cursor++
		if !recoveryBatchEntryKindAllowed(logicalKind, entryKind) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch entry kind")
		}
		sharedU, n := readVJWVarint(rawBuf[cursor:])
		if n <= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch shared prefix length")
		}
		cursor += n
		suffixU, n := readVJWVarint(rawBuf[cursor:])
		if n <= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch key suffix length")
		}
		cursor += n
		valU, n := readVJWVarint(rawBuf[cursor:])
		if n <= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch value length")
		}
		cursor += n
		if (i == 0 && sharedU != 0) || sharedU > uint64(len(prevKey)) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch shared prefix exceeds previous key")
		}
		keyLenU := sharedU + suffixU
		if keyLenU == 0 || keyLenU < sharedU || keyLenU > uint64(^uint32(0)) || valU > uint64(^uint32(0)) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch key or value length")
		}
		rem := uint64(len(rawBuf) - cursor)
		if suffixU > rem || valU > rem-suffixU {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch payload overruns raw stream")
		}
		suffix := rawBuf[cursor : cursor+int(suffixU)]
		cursor += int(suffixU)
		val := rawBuf[cursor : cursor+int(valU)]
		cursor += int(valU)

		if !recoveryBatchEntryWellFormed(entryKind, val) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch stamped entry value")
		}

		var key []byte
		if sharedU == 0 {
			key = suffix
		} else {
			if uint64(len(arenaBuf))+keyLenU > arenaLen {
				return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch key arena overrun")
			}
			start := len(arenaBuf)
			arenaBuf = append(arenaBuf, prevKey[:int(sharedU)]...)
			arenaBuf = append(arenaBuf, suffix...)
			key = arenaBuf[start:]
		}
		if logicalKind != recoveryRecordKindDeltaBatch && i > 0 && bytes.Compare(prevKey, key) >= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("compressed batch entries are not in canonical unique-key order")
		}
		prevKey = key
		if !discard {
			entries = append(entries, RecoveryBatchEntry{Kind: entryKind, Key: key, Value: val})
		}
	}
	if cursor != len(rawBuf) || uint64(len(arenaBuf)) != arenaLen {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW batch trailing bytes or arena length mismatch")
	}
	return RecoveryRecord{
		Sequence:   sequence,
		Generation: generation,
		Kind:       logicalKind,
		Entries:    entries,
	}, padded, nil
}
