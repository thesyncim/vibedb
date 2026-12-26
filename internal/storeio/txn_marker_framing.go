package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
)

func validateTxnMarkerHeader(h TxnMarkerHeader) error {
	if h.PortableCapacity && !h.SealedCapacity {
		return fmt.Errorf("%w: portable capacity requires sealed geometry", ErrTxnMarkerCorrupt)
	}
	if h.Format != TxnMarkerFormat {
		return fmt.Errorf("%w: format", ErrTxnMarkerCorrupt)
	}
	if h.MarkerID == ([16]byte{}) {
		return fmt.Errorf("%w: zero marker identity", ErrTxnMarkerCorrupt)
	}
	if h.Epoch == 0 {
		return fmt.Errorf("%w: zero epoch", ErrTxnMarkerCorrupt)
	}
	if h.Capacity == 0 ||
		h.Capacity > TxnMarkerMaxCapacityBytes ||
		h.Capacity%uint64(TxnMarkerMinSectorSize) != 0 {
		return fmt.Errorf("%w: capacity", ErrTxnMarkerCorrupt)
	}
	if h.RecycleCount == 0 {
		return fmt.Errorf("%w: recycle count", ErrTxnMarkerCorrupt)
	}
	return nil
}

func checkedTxnMarkerPadRaw(raw uint64) (int, bool) {
	return checkedRecoveryPadRaw(TxnMarkerMinSectorSize, raw)
}

func checkedTxnDecisionPaddedSize(targetCount int) (int, bool) {
	if targetCount <= 0 || targetCount > TxnMarkerMaxTables {
		return 0, false
	}
	body, ok := checkedSizeMul(
		uint64(targetCount), TxnTableRefSize, uint64(maxIntValue),
	)
	if !ok {
		return 0, false
	}
	raw := uint64(TxnMarkerRecordPrefixSize + TxnMarkerRecordTrailerSize)
	raw, ok = checkedSizeAdd(raw, body, uint64(maxIntValue))
	if !ok {
		return 0, false
	}
	return checkedTxnMarkerPadRaw(raw)
}

// TxnDecisionRecordPaddedSize returns the exact current record-region charge
// for one transaction decision. A false result means the target count is
// outside the current grammar.
func TxnDecisionRecordPaddedSize(targetCount int) (int, bool) {
	return checkedTxnDecisionPaddedSize(targetCount)
}

func checkedTxnRetirementPaddedSize() (int, bool) {
	raw := uint64(TxnMarkerRecordPrefixSize + TxnMarkerRecordTrailerSize)
	return checkedTxnMarkerPadRaw(raw)
}

// EncodeTxnMarkerHeader writes one sealed header sector into dst.
func EncodeTxnMarkerHeader(dst []byte, h TxnMarkerHeader) ([]byte, error) {
	if len(dst) < TxnMarkerHeaderSize {
		return nil, fmt.Errorf("%w: header buffer has %d bytes", ErrInvalidWrite, len(dst))
	}
	if err := validateTxnMarkerHeader(h); err != nil {
		return nil, err
	}
	sector := dst[:TxnMarkerHeaderSize]
	clear(sector)
	copy(sector[0:8], txnMarkerMagic)
	binary.LittleEndian.PutUint32(sector[8:12], h.Format)
	binary.LittleEndian.PutUint32(sector[12:16], TxnMarkerHeaderSize)
	copy(sector[16:32], h.MarkerID[:])
	binary.LittleEndian.PutUint64(sector[32:40], h.Epoch)
	binary.LittleEndian.PutUint64(sector[40:48], h.BaseSequence)
	binary.LittleEndian.PutUint64(sector[48:56], h.Capacity)
	binary.LittleEndian.PutUint64(sector[56:64], h.RecycleCount)
	var flags uint32
	if h.SealedCapacity {
		flags |= txnMarkerFlagSealedCapacity
	}
	if h.PortableCapacity {
		flags |= txnMarkerFlagPortableCapacity
	}
	binary.LittleEndian.PutUint32(sector[64:68], flags)
	checksum := PageChecksum(sector[:TxnMarkerHeaderSize-8])
	binary.LittleEndian.PutUint32(sector[TxnMarkerHeaderSize-8:TxnMarkerHeaderSize-4], checksum)
	binary.LittleEndian.PutUint32(sector[TxnMarkerHeaderSize-4:], ^checksum)
	return sector, nil
}

// DecodeTxnMarkerHeader validates one header sector.
func DecodeTxnMarkerHeader(src []byte) (TxnMarkerHeader, error) {
	if len(src) < TxnMarkerHeaderSize {
		return TxnMarkerHeader{}, fmt.Errorf("%w: short header", ErrTxnMarkerCorrupt)
	}
	src = src[:TxnMarkerHeaderSize]
	if string(src[0:8]) != txnMarkerMagic {
		return TxnMarkerHeader{}, fmt.Errorf("%w: magic", ErrTxnMarkerCorrupt)
	}
	checksum := binary.LittleEndian.Uint32(src[TxnMarkerHeaderSize-8 : TxnMarkerHeaderSize-4])
	if binary.LittleEndian.Uint32(src[TxnMarkerHeaderSize-4:]) != ^checksum ||
		PageChecksum(src[:TxnMarkerHeaderSize-8]) != checksum {
		return TxnMarkerHeader{}, fmt.Errorf("%w: checksum", ErrTxnMarkerCorrupt)
	}
	if binary.LittleEndian.Uint32(src[8:12]) != TxnMarkerFormat ||
		binary.LittleEndian.Uint32(src[12:16]) != TxnMarkerHeaderSize {
		return TxnMarkerHeader{}, fmt.Errorf("%w: format or header size", ErrTxnMarkerCorrupt)
	}
	h := TxnMarkerHeader{Format: TxnMarkerFormat}
	copy(h.MarkerID[:], src[16:32])
	h.Epoch = binary.LittleEndian.Uint64(src[32:40])
	h.BaseSequence = binary.LittleEndian.Uint64(src[40:48])
	h.Capacity = binary.LittleEndian.Uint64(src[48:56])
	h.RecycleCount = binary.LittleEndian.Uint64(src[56:64])
	flags := binary.LittleEndian.Uint32(src[64:68])
	if flags&^(txnMarkerFlagSealedCapacity|txnMarkerFlagPortableCapacity) != 0 {
		return TxnMarkerHeader{}, fmt.Errorf("%w: header flags", ErrTxnMarkerCorrupt)
	}
	if !allZero(src[68 : TxnMarkerHeaderSize-8]) {
		return TxnMarkerHeader{}, fmt.Errorf("%w: header reserved bytes", ErrTxnMarkerCorrupt)
	}
	h.SealedCapacity = flags&txnMarkerFlagSealedCapacity != 0
	h.PortableCapacity = flags&txnMarkerFlagPortableCapacity != 0
	if err := validateTxnMarkerHeader(h); err != nil {
		return TxnMarkerHeader{}, err
	}
	return h, nil
}

// txnMarkerHeaderAuthenticated is the marker counterpart to
// recoveryJournalHeaderAuthenticated. A checksum-valid slot is an
// authoritative semantic statement even when its fields are invalid, so
// selection must fail closed instead of resurrecting an older epoch.
func txnMarkerHeaderAuthenticated(src []byte) bool {
	if len(src) < TxnMarkerHeaderSize {
		return false
	}
	src = src[:TxnMarkerHeaderSize]
	checksum := binary.LittleEndian.Uint32(
		src[TxnMarkerHeaderSize-8 : TxnMarkerHeaderSize-4],
	)
	return binary.LittleEndian.Uint32(src[TxnMarkerHeaderSize-4:]) == ^checksum &&
		PageChecksum(src[:TxnMarkerHeaderSize-8]) == checksum
}

func validateTxnTableRefs(targets []TxnTableRef) error {
	if len(targets) == 0 || len(targets) > TxnMarkerMaxTables {
		return fmt.Errorf("%w: participant count", ErrInvalidWrite)
	}
	for i := range targets {
		if targets[i].StoreID == ([16]byte{}) ||
			targets[i].JournalID == ([16]byte{}) ||
			targets[i].PreparedGeneration == 0 {
			return fmt.Errorf("%w: participant identity or generation", ErrInvalidWrite)
		}
		for previous := 0; previous < i; previous++ {
			if targets[previous].StoreID == targets[i].StoreID ||
				targets[previous].JournalID == targets[i].JournalID {
				return fmt.Errorf("%w: duplicate participant identity", ErrInvalidWrite)
			}
		}
	}
	return nil
}

func encodeTxnDecisionRecord(
	dst []byte, sequence, txnID uint64, targets []TxnTableRef) (int, error) {
	if sequence == 0 || txnID == 0 {
		return 0, fmt.Errorf("%w: zero sequence or txn id", ErrInvalidWrite)
	}
	if err := validateTxnTableRefs(targets); err != nil {
		return 0, err
	}
	padded, ok := checkedTxnDecisionPaddedSize(len(targets))
	if !ok {
		return 0, fmt.Errorf("%w: decision record length", ErrInvalidWrite)
	}
	if len(dst) < padded {
		return 0, fmt.Errorf(
			"%w: decision buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), padded,
		)
	}
	buf := dst[:padded]
	binary.LittleEndian.PutUint32(buf[0:4], txnMarkerRecordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], TxnMarkerRecordKindDecision)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], sequence)
	binary.LittleEndian.PutUint64(buf[16:24], txnID)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(targets)))
	buf[28], buf[29], buf[30], buf[31] = 0, 0, 0, 0
	cursor := TxnMarkerRecordPrefixSize
	for i := range targets {
		copy(buf[cursor:cursor+16], targets[i].StoreID[:])
		copy(buf[cursor+16:cursor+32], targets[i].JournalID[:])
		binary.LittleEndian.PutUint64(
			buf[cursor+32:cursor+40], targets[i].PreparedGeneration,
		)
		cursor += TxnTableRefSize
	}
	checksum := PageChecksum(buf[:cursor])
	binary.LittleEndian.PutUint32(buf[cursor:cursor+4], checksum)
	binary.LittleEndian.PutUint32(buf[cursor+4:cursor+8], ^checksum)
	if cursor+8 < len(buf) {
		clear(buf[cursor+8:])
	}
	return padded, nil
}

func encodeTxnRetirementRecord(
	dst []byte, sequence uint64, storeID [16]byte,
) (int, error) {
	if sequence == 0 {
		return 0, fmt.Errorf("%w: zero sequence", ErrInvalidWrite)
	}
	if storeID == ([16]byte{}) {
		return 0, fmt.Errorf("%w: zero store identity", ErrInvalidWrite)
	}
	padded, ok := checkedTxnRetirementPaddedSize()
	if !ok {
		return 0, fmt.Errorf("%w: retirement record length", ErrInvalidWrite)
	}
	if len(dst) < padded {
		return 0, fmt.Errorf(
			"%w: retirement buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), padded,
		)
	}
	buf := dst[:padded]
	binary.LittleEndian.PutUint32(buf[0:4], txnMarkerRecordMagic)
	binary.LittleEndian.PutUint16(buf[4:6], TxnMarkerRecordKindRetirement)
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], sequence)
	copy(buf[16:32], storeID[:])
	checksum := PageChecksum(buf[:TxnMarkerRecordPrefixSize])
	binary.LittleEndian.PutUint32(
		buf[TxnMarkerRecordPrefixSize:TxnMarkerRecordPrefixSize+4], checksum,
	)
	binary.LittleEndian.PutUint32(
		buf[TxnMarkerRecordPrefixSize+4:TxnMarkerRecordPrefixSize+8], ^checksum,
	)
	if TxnMarkerRecordPrefixSize+8 < len(buf) {
		clear(buf[TxnMarkerRecordPrefixSize+8:])
	}
	return padded, nil
}

// txnMarkerRecord is one decoded decision-log record used while scanning.
type txnMarkerRecord struct {
	Sequence uint64
	Kind     uint16
	TxnID    uint64
	Targets  []TxnTableRef
	StoreID  [16]byte
}

func decodeTxnMarkerRecord(
	src []byte, expectedSequence uint64,
) (txnMarkerRecord, int, error) {
	return decodeTxnMarkerInto(src, expectedSequence, nil)
}

func decodeTxnMarkerInto(src []byte, expectedSequence uint64, scratch []TxnTableRef) (txnMarkerRecord, int, error) {
	if expectedSequence == 0 {
		return txnMarkerRecord{}, 0, txnMarkerSemanticError(
			"record sequence space exhausted",
		)
	}
	if len(src) < TxnMarkerRecordPrefixSize+TxnMarkerRecordTrailerSize {
		return txnMarkerRecord{}, 0, txnMarkerTailError("short record")
	}
	magic := binary.LittleEndian.Uint32(src[0:4])
	if magic != txnMarkerRecordMagic {
		if txnMarkerRecordHasAuthenticatedKnownLayout(src) {
			return txnMarkerRecord{}, 0, txnMarkerSemanticError(
				"checksum-valid non-current record domain",
			)
		}
		return txnMarkerRecord{}, 0, txnMarkerTailError("magic")
	}
	kind := binary.LittleEndian.Uint16(src[4:6])
	sequence := binary.LittleEndian.Uint64(src[8:16])
	if sequence != expectedSequence && sequence != 0 {
		return txnMarkerRecord{}, 0, txnMarkerTailError("sequence")
	}
	switch kind {
	case TxnMarkerRecordKindDecision:
		rec, padded, err := decodeTxnDecisionRecord(src, sequence, scratch)
		if err == nil {
			return rec, padded, nil
		}
		if errors.Is(err, errTxnMarkerTruncatableTail) &&
			txnMarkerRecordHasAuthenticatedRetirementLayout(src) {
			return txnMarkerRecord{}, 0, txnMarkerSemanticError(
				"decision kind authenticates retirement layout",
			)
		}
		return txnMarkerRecord{}, 0, err
	case TxnMarkerRecordKindRetirement:
		rec, padded, err := decodeTxnRetirementRecord(src, sequence)
		if err == nil {
			return rec, padded, nil
		}
		if errors.Is(err, errTxnMarkerTruncatableTail) &&
			txnMarkerRecordHasAuthenticatedDecisionLayout(src) {
			return txnMarkerRecord{}, 0, txnMarkerSemanticError(
				"retirement kind authenticates decision layout",
			)
		}
		return txnMarkerRecord{}, 0, err
	default:
		if txnMarkerRecordHasAuthenticatedKnownLayout(src) {
			return txnMarkerRecord{}, 0, txnMarkerSemanticError(
				"checksum-valid unknown record kind",
			)
		}
		return txnMarkerRecord{}, 0, txnMarkerTailError("kind")
	}
}

// txnMarkerRecordHasAuthenticatedKnownLayout distinguishes a torn/stale tail
// with an arbitrary kind word from a complete checksummed current record whose
// kind was corrupted or forged. The latter is semantic corruption: silently
// truncating it could omit a durable commit decision. Both admitted record
// layouts are bounded and share the current prefix/trailer checksum grammar.
func txnMarkerRecordHasAuthenticatedKnownLayout(src []byte) bool {
	if len(src) < TxnMarkerRecordPrefixSize+TxnMarkerRecordTrailerSize {
		return false
	}
	return txnMarkerRecordHasAuthenticatedRetirementLayout(src) ||
		txnMarkerRecordHasAuthenticatedDecisionLayout(src)
}

func txnMarkerChecksumValidAt(src []byte, bodyEnd uint64) bool {
	if bodyEnd+TxnMarkerRecordTrailerSize > uint64(len(src)) {
		return false
	}
	checksum := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	return binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) == ^checksum &&
		PageChecksum(src[:bodyEnd]) == checksum
}

func txnMarkerRecordHasAuthenticatedRetirementLayout(src []byte) bool {
	return len(src) >= TxnMarkerRecordPrefixSize+TxnMarkerRecordTrailerSize &&
		txnMarkerChecksumValidAt(src, TxnMarkerRecordPrefixSize)
}

func txnMarkerRecordHasAuthenticatedDecisionLayout(src []byte) bool {
	if len(src) < TxnMarkerRecordPrefixSize+TxnMarkerRecordTrailerSize {
		return false
	}
	targetCount := binary.LittleEndian.Uint32(src[24:28])
	if targetCount == 0 {
		return false
	}
	body, ok := checkedSizeMul(
		uint64(targetCount), TxnTableRefSize, uint64(maxIntValue),
	)
	if !ok {
		return false
	}
	bodyEnd, ok := checkedSizeAdd(
		TxnMarkerRecordPrefixSize, body, uint64(maxIntValue),
	)
	return ok && txnMarkerChecksumValidAt(src, bodyEnd)
}

func decodeTxnDecisionRecord(
	src []byte, sequence uint64, scratch []TxnTableRef,
) (txnMarkerRecord, int, error) {
	txnID := binary.LittleEndian.Uint64(src[16:24])
	targetCount := binary.LittleEndian.Uint32(src[24:28])
	body, ok := checkedSizeMul(
		uint64(targetCount), TxnTableRefSize, uint64(maxIntValue),
	)
	if !ok {
		return txnMarkerRecord{}, 0, txnMarkerTailError("decision body")
	}
	crcEnd, ok := checkedSizeAdd(
		uint64(TxnMarkerRecordPrefixSize),
		body+TxnMarkerRecordTrailerSize,
		uint64(maxIntValue),
	)
	if !ok || uint64(len(src)) < crcEnd {
		return txnMarkerRecord{}, 0, txnMarkerTailError("short decision")
	}
	bodyEnd := TxnMarkerRecordPrefixSize + int(body)
	checksum := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	if binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) != ^checksum ||
		PageChecksum(src[:bodyEnd]) != checksum {
		return txnMarkerRecord{}, 0, txnMarkerTailError("checksum")
	}
	if sequence == 0 || txnID == 0 || targetCount == 0 ||
		targetCount > TxnMarkerMaxTables ||
		binary.LittleEndian.Uint16(src[6:8]) != 0 ||
		binary.LittleEndian.Uint32(src[28:32]) != 0 {
		return txnMarkerRecord{}, 0, txnMarkerSemanticError(
			"checksum-valid decision framing",
		)
	}
	padded, ok := checkedTxnMarkerPadRaw(crcEnd)
	if !ok || len(src) < padded {
		return txnMarkerRecord{}, 0, txnMarkerTailError("padded length")
	}
	if uint32(cap(scratch)) < targetCount {
		scratch = make([]TxnTableRef, targetCount)
	}
	targets := scratch[:targetCount]
	cursor := TxnMarkerRecordPrefixSize
	for i := range targets {
		copy(targets[i].StoreID[:], src[cursor:cursor+16])
		copy(targets[i].JournalID[:], src[cursor+16:cursor+32])
		targets[i].PreparedGeneration = binary.LittleEndian.Uint64(
			src[cursor+32 : cursor+40],
		)
		if targets[i].StoreID == ([16]byte{}) ||
			targets[i].JournalID == ([16]byte{}) ||
			targets[i].PreparedGeneration == 0 {
			return txnMarkerRecord{}, 0, txnMarkerSemanticError(
				"checksum-valid participant identity or generation",
			)
		}
		cursor += TxnTableRefSize
	}
	if err := validateTxnTableRefs(targets); err != nil {
		return txnMarkerRecord{}, 0, txnMarkerSemanticError(
			"checksum-valid duplicate participant identity",
		)
	}
	return txnMarkerRecord{
		Sequence: sequence,
		Kind:     TxnMarkerRecordKindDecision,
		TxnID:    txnID,
		Targets:  targets,
	}, padded, nil
}

func decodeTxnRetirementRecord(
	src []byte, sequence uint64,
) (txnMarkerRecord, int, error) {
	var storeID [16]byte
	copy(storeID[:], src[16:32])
	checksum := binary.LittleEndian.Uint32(
		src[TxnMarkerRecordPrefixSize : TxnMarkerRecordPrefixSize+4],
	)
	if binary.LittleEndian.Uint32(
		src[TxnMarkerRecordPrefixSize+4:TxnMarkerRecordPrefixSize+8],
	) != ^checksum ||
		PageChecksum(src[:TxnMarkerRecordPrefixSize]) != checksum {
		return txnMarkerRecord{}, 0, txnMarkerTailError("checksum")
	}
	if sequence == 0 || binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return txnMarkerRecord{}, 0, txnMarkerSemanticError(
			"checksum-valid retirement framing",
		)
	}
	padded, ok := checkedTxnRetirementPaddedSize()
	if !ok || len(src) < padded {
		return txnMarkerRecord{}, 0, txnMarkerTailError("padded length")
	}
	if storeID == ([16]byte{}) {
		return txnMarkerRecord{}, 0, txnMarkerSemanticError(
			"checksum-valid zero store identity",
		)
	}
	return txnMarkerRecord{
		Sequence: sequence,
		Kind:     TxnMarkerRecordKindRetirement,
		StoreID:  storeID,
	}, padded, nil
}
