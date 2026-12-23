package storeio

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/pierrec/lz4/v4"
)

const (
	// recoveryRecordKindCompressedBatch stores an atomic batch record (same
	// logical semantics as recoveryRecordKindBatch) using a VJW1 front-coded
	// LZ4 body inside the standard VRED sector-padded CRC32C envelope.
	recoveryRecordKindCompressedBatch = uint16(7)
	// recoveryRecordKindCompressedDeltaBatch stores a consecutive-generation
	// delta batch record (same logical semantics as recoveryRecordKindDeltaBatch)
	// using a VJW1 front-coded LZ4 body inside the standard VRED envelope.
	recoveryRecordKindCompressedDeltaBatch = uint16(8)

	// RecoveryRecordKindCompressedBatch and RecoveryRecordKindCompressedDeltaBatch
	// are the wire kinds used for VJW1-compressed batch records. Decode surfaces
	// them as RecoveryRecordKindBatch / RecoveryRecordKindDeltaBatch so replay
	// callers keep identical logical semantics.
	RecoveryRecordKindCompressedBatch      = recoveryRecordKindCompressedBatch
	RecoveryRecordKindCompressedDeltaBatch = recoveryRecordKindCompressedDeltaBatch

	vjw1Magic      = uint32(0x31574a56) // "VJW1", little-endian.
	vjw1HeaderSize = 16
	// vjw1MinCompressEntries skips compression on single-row records unless the
	// record already spans more than one sector (enforced by plan.padded > sectorSize).
	vjw1MinCompressEntries = 1
)

// vjw1CompressorPool lazily pools *lz4.Compressor instances so RecoveryJournal
// carries zero unconditional 139 KiB embedded compressor state while steady-state
// compressed appends run with 0 allocs/op.
var vjw1CompressorPool = sync.Pool{
	New: func() any { return new(lz4.Compressor) },
}

// vjw1DecodeScratch owns reusable decompression and front-code key reconstruction
// buffers for RecoveryJournal replay and OpenRecoveryJournal tail scans.
type vjw1DecodeScratch struct {
	raw   []byte
	arena []byte
}

func (s *vjw1DecodeScratch) reset() {
	s.raw = s.raw[:0]
	s.arena = s.arena[:0]
}

// vjw1WireKindFor returns the compressed wire kind for a batch record kind.
func vjw1WireKindFor(logicalKind uint16) (uint16, bool) {
	switch logicalKind {
	case recoveryRecordKindBatch:
		return recoveryRecordKindCompressedBatch, true
	case recoveryRecordKindDeltaBatch:
		return recoveryRecordKindCompressedDeltaBatch, true
	default:
		return 0, false
	}
}

// vjw1LogicalKindFor maps a compressed wire kind back to its logical batch kind.
func vjw1LogicalKindFor(wireKind uint16) (uint16, bool) {
	switch wireKind {
	case recoveryRecordKindCompressedBatch:
		return recoveryRecordKindBatch, true
	case recoveryRecordKindCompressedDeltaBatch:
		return recoveryRecordKindDeltaBatch, true
	default:
		return 0, false
	}
}

func appendVJW1Uvarint(dst []byte, v uint64) []byte {
	if v < 0x80 {
		return append(dst, byte(v))
	}
	var uvar [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(uvar[:], v)
	return append(dst, uvar[:n]...)
}

// encodeVJW1BatchBody front-codes entries into rawScratch, compresses them with
// a pooled *lz4.Compressor into compScratch, and returns the VJW1 payload.
// ok is false when compression does not strictly reduce the padded record size
// below uncompressedPadded (or when rawScratch exceeds the journal ceiling).
func encodeVJW1BatchBody(
	entries []RecoveryBatchEntry,
	sectorSize uint32,
	uncompressedPadded int,
	rawScratch []byte,
	compScratch []byte,
) (payload []byte, outRaw []byte, outComp []byte, compressedPadded int, ok bool) {
	if len(entries) < vjw1MinCompressEntries || uncompressedPadded <= int(sectorSize) {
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
			shared = vjw1CommonPrefix(prevKey, e.Key)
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
		raw = appendVJW1Uvarint(raw, uint64(shared))
		raw = appendVJW1Uvarint(raw, uint64(len(suffix)))
		raw = appendVJW1Uvarint(raw, uint64(len(e.Value)))
		raw = append(raw, suffix...)
		raw = append(raw, e.Value...)
		if uint64(len(raw)) > RecoveryJournalMaxCapacityBytes {
			return nil, raw, compScratch, 0, false
		}
		prevKey = e.Key
	}
	rawLen := len(raw)
	if rawLen == 0 || rawLen <= vjw1HeaderSize {
		return nil, raw, compScratch, 0, false
	}
	bound := lz4.CompressBlockBound(rawLen)
	if bound <= 0 {
		return nil, raw, compScratch, 0, false
	}
	needComp := vjw1HeaderSize + bound
	if cap(compScratch) < needComp {
		compScratch = make([]byte, needComp)
	}
	comp := compScratch[:needComp]

	compressor := vjw1CompressorPool.Get().(*lz4.Compressor)
	n, err := compressor.CompressBlock(raw, comp[vjw1HeaderSize:])
	vjw1CompressorPool.Put(compressor)
	if err != nil || n <= 0 || n >= rawLen {
		return nil, raw, compScratch, 0, false
	}
	bodyLen := vjw1HeaderSize + n
	padded, padOK := checkedRecoveryPadRaw(
		sectorSize,
		uint64(RecoveryJournalRecordPrefixSize)+uint64(bodyLen)+uint64(RecoveryJournalRecordTrailerSize),
	)
	if !padOK || padded >= uncompressedPadded {
		return nil, raw, compScratch, 0, false
	}
	binary.LittleEndian.PutUint32(comp[0:4], vjw1Magic)
	binary.LittleEndian.PutUint32(comp[4:8], uint32(rawLen))
	binary.LittleEndian.PutUint32(comp[8:12], uint32(arenaLen))
	binary.LittleEndian.PutUint32(comp[12:16], 0)
	return comp[:bodyLen], raw, compScratch, padded, true
}

// encodeRecoveryCompressedBatchRecord writes a complete VRED-framed VJW1
// compressed batch or delta-batch record into dst and returns its padded size.
func encodeRecoveryCompressedBatchRecord(
	dst []byte,
	sectorSize uint32,
	wireKind uint16,
	sequence uint64,
	generation uint64,
	entryCount uint32,
	vjw1Body []byte,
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
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(vjw1Body)))
	bodyEnd := RecoveryJournalRecordPrefixSize + len(vjw1Body)
	copy(buf[RecoveryJournalRecordPrefixSize:bodyEnd], vjw1Body)
	checksum := PageChecksum(buf[:bodyEnd])
	binary.LittleEndian.PutUint32(buf[bodyEnd:bodyEnd+4], checksum)
	binary.LittleEndian.PutUint32(buf[bodyEnd+4:bodyEnd+8], ^checksum)
	if bodyEnd+8 < padded {
		clear(buf[bodyEnd+8:])
	}
	return padded, nil
}

func readVJW1Uvarint(buf []byte) (uint64, int) {
	if len(buf) > 0 && buf[0] < 0x80 {
		return uint64(buf[0]), 1
	}
	return binary.Uvarint(buf)
}

// decodeRecoveryCompressedBatchRecord validates and decodes one VJW1 compressed
// batch or delta-batch record at the start of src. On success it returns a
// RecoveryRecord whose Kind is the logical kind (Batch or DeltaBatch).
func decodeRecoveryCompressedBatchRecord(
	src []byte,
	sectorSize uint32,
	expectedSequence uint64,
	wireKind uint16,
	scratch []RecoveryBatchEntry,
	vjw1Sc *vjw1DecodeScratch,
	discard bool,
) (RecoveryRecord, int, error) {
	logicalKind, kindOK := vjw1LogicalKindFor(wireKind)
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
	checksum := PageChecksum(src[:bodyEnd])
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
	if bodyLen <= vjw1HeaderSize {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 header truncated")
	}
	body := src[RecoveryJournalRecordPrefixSize:bodyEnd]
	if binary.LittleEndian.Uint32(body[0:4]) != vjw1Magic ||
		binary.LittleEndian.Uint32(body[12:16]) != 0 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 header magic or flags")
	}
	rawLen := uint64(binary.LittleEndian.Uint32(body[4:8]))
	arenaLen := uint64(binary.LittleEndian.Uint32(body[8:12]))
	compData := body[vjw1HeaderSize:]
	if rawLen == 0 || rawLen > RecoveryJournalMaxCapacityBytes ||
		arenaLen > RecoveryJournalMaxCapacityBytes ||
		uint64(len(compData)) >= rawLen {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 length bounds")
	}
	// Every encoded entry needs at least 1 byte kind + 3 varint bytes + 1 byte key.
	if uint64(entryCount) > rawLen/5 {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 entry count overruns raw stream")
	}
	padded, ok := checkedRecoveryPadRaw(
		sectorSize, bodyEnd+RecoveryJournalRecordTrailerSize,
	)
	if !ok {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid padded compressed batch length")
	}

	var rawBuf, arenaBuf []byte
	if vjw1Sc != nil {
		if uint64(cap(vjw1Sc.raw)) < rawLen {
			vjw1Sc.raw = make([]byte, int(rawLen))
		}
		rawBuf = vjw1Sc.raw[:int(rawLen)]
		if arenaLen > 0 {
			if uint64(cap(vjw1Sc.arena)) < arenaLen {
				vjw1Sc.arena = make([]byte, int(arenaLen))
			}
			arenaBuf = vjw1Sc.arena[:0]
		}
	} else {
		rawBuf = make([]byte, int(rawLen))
		if arenaLen > 0 {
			arenaBuf = make([]byte, 0, int(arenaLen))
		}
	}
	decompressed, err := lz4.UncompressBlock(compData, rawBuf)
	if err != nil || uint64(decompressed) != rawLen {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 LZ4 decompress failed")
	}

	entries := scratch[:0]
	if !discard && uint64(cap(entries)) < uint64(entryCount) {
		entries = make([]RecoveryBatchEntry, 0, entryCount)
	}
	cursor := 0
	var prevKey []byte
	for i := uint32(0); i < entryCount; i++ {
		if cursor >= len(rawBuf) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 entry kind overruns")
		}
		entryKind := uint16(rawBuf[cursor])
		cursor++
		if !recoveryBatchEntryKindAllowed(logicalKind, entryKind) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 entry kind")
		}
		sharedU, n := readVJW1Uvarint(rawBuf[cursor:])
		if n <= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 shared prefix length")
		}
		cursor += n
		suffixU, n := readVJW1Uvarint(rawBuf[cursor:])
		if n <= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 key suffix length")
		}
		cursor += n
		valU, n := readVJW1Uvarint(rawBuf[cursor:])
		if n <= 0 {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 value length")
		}
		cursor += n
		if (i == 0 && sharedU != 0) || sharedU > uint64(len(prevKey)) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 shared prefix exceeds previous key")
		}
		keyLenU := sharedU + suffixU
		if keyLenU == 0 || keyLenU < sharedU || keyLenU > uint64(^uint32(0)) || valU > uint64(^uint32(0)) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 key or value length")
		}
		rem := uint64(len(rawBuf) - cursor)
		if suffixU > rem || valU > rem-suffixU {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 payload overruns raw stream")
		}
		suffix := rawBuf[cursor : cursor+int(suffixU)]
		cursor += int(suffixU)
		val := rawBuf[cursor : cursor+int(valU)]
		cursor += int(valU)

		if !recoveryBatchEntryWellFormed(entryKind, val) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 stamped entry value")
		}

		var key []byte
		if sharedU == 0 {
			key = suffix
		} else {
			if uint64(len(arenaBuf))+keyLenU > arenaLen {
				return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 key arena overrun")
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
		return RecoveryRecord{}, 0, recoveryJournalSemanticError("checksum-valid VJW1 trailing bytes or arena length mismatch")
	}
	return RecoveryRecord{
		Sequence:   sequence,
		Generation: generation,
		Kind:       logicalKind,
		Entries:    entries,
	}, padded, nil
}

func vjw1CommonPrefix(a, b []byte) int {
	limit := min(len(a), len(b))
	i := 0
	for i+8 <= limit {
		if binary.LittleEndian.Uint64(a[i:]) != binary.LittleEndian.Uint64(b[i:]) {
			break
		}
		i += 8
	}
	for i < limit && a[i] == b[i] {
		i++
	}
	return i
}
