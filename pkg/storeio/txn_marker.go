package storeio

import (
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibekit/txnmarker"
)

const (
	TxnMarkerHeaderSize           = txnmarker.TxnMarkerHeaderSize
	txnMarkerHeaderSlots          = txnmarker.TxnMarkerHeaderSlots
	txnMarkerRegionStart          = txnmarker.TxnMarkerRegionStart
	TxnMarkerMinSectorSize        = txnmarker.TxnMarkerMinSectorSize
	TxnMarkerMaxCapacityBytes     = txnmarker.TxnMarkerMaxCapacityBytes
	TxnMarkerFormat               = txnmarker.TxnMarkerFormat
	txnMarkerFlagSealedCapacity   = txnmarker.TxnMarkerFlagSealedCapacity
	txnMarkerFlagPortableCapacity = txnmarker.TxnMarkerFlagPortableCapacity
	TxnMarkerRecordKindDecision   = txnmarker.TxnMarkerRecordKindDecision
	TxnMarkerRecordKindRetirement = txnmarker.TxnMarkerRecordKindRetirement
	TxnMarkerRecordPrefixSize     = txnmarker.TxnMarkerRecordPrefixSize
	TxnMarkerRecordTrailerSize    = txnmarker.TxnMarkerRecordTrailerSize
	TxnTableRefSize               = txnmarker.TxnTableRefSize
	TxnMarkerMaxTables            = txnmarker.TxnMarkerMaxTables
)

var (
	ErrTxnMarkerCorrupt         = txnmarker.ErrTxnMarkerCorrupt
	ErrTxnMarkerNoValidHeader   = txnmarker.ErrTxnMarkerNoValidHeader
	ErrTxnMarkerFull            = txnmarker.ErrTxnMarkerFull
	ErrTxnMarkerRecord          = txnmarker.ErrTxnMarkerRecord
	errTxnMarkerTruncatableTail = txnmarker.ErrTxnMarkerTruncatableTail
)

type (
	TxnMarkerHeader         = txnmarker.TxnMarkerHeader
	TxnTableRef             = txnmarker.TxnTableRef
	TxnMarkerOptions        = txnmarker.TxnMarkerOptions
	TxnMarkerRecoveryAnchor = txnmarker.TxnMarkerRecoveryAnchor
	TxnMarkerInspection     = txnmarker.TxnMarkerInspection
	TxnDecisions            = txnmarker.TxnDecisions
	TxnMarkerFaultPhase     = txnmarker.TxnMarkerFaultPhase
	TxnMarkerFaultPlan      = txnmarker.TxnMarkerFaultPlan
	FaultTxnMarker          = txnmarker.FaultTxnMarker
	txnMarkerRecord         = txnmarker.Record
)

const (
	TxnMarkerFaultNone                    = txnmarker.TxnMarkerFaultNone
	TxnMarkerFaultTornAppend              = txnmarker.TxnMarkerFaultTornAppend
	TxnMarkerFaultAppendError             = txnmarker.TxnMarkerFaultAppendError
	TxnMarkerFaultENOSPCAppend            = txnmarker.TxnMarkerFaultENOSPCAppend
	TxnMarkerFaultTornRecycle             = txnmarker.TxnMarkerFaultTornRecycle
	TxnMarkerFaultENOSPCRecycle           = txnmarker.TxnMarkerFaultENOSPCRecycle
	TxnMarkerFaultSyncError               = txnmarker.TxnMarkerFaultSyncError
	TxnMarkerFaultRecoveryInvalidateError = txnmarker.TxnMarkerFaultRecoveryInvalidateError
	TxnMarkerFaultTornRecoveryInvalidate  = txnmarker.TxnMarkerFaultTornRecoveryInvalidate
	TxnMarkerFaultCreateHeaderWrite       = txnmarker.TxnMarkerFaultCreateHeaderWrite
	TxnMarkerFaultCreateFileSync          = txnmarker.TxnMarkerFaultCreateFileSync
	TxnMarkerFaultCreateParentDirSync     = txnmarker.TxnMarkerFaultCreateParentDirSync
)

// TxnMarker wraps vibekit/txnmarker.TxnMarker so storeio can attach image
// delta helpers and preserve storeio sentinel error identity.
type TxnMarker struct {
	*txnmarker.TxnMarker
}

func mapTxnMarkerErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, txnmarker.ErrSealedCapacityMismatch):
		return fmt.Errorf("%w: %w", ErrSealedCapacityMismatch, err)
	case errors.Is(err, txnmarker.ErrStrictAllocationUnsupported):
		return fmt.Errorf("%w: %w", ErrStrictAllocationUnsupported, err)
	case errors.Is(err, txnmarker.ErrFaultInjected):
		return fmt.Errorf("%w: %w", ErrFaultInjected, err)
	case errors.Is(err, txnmarker.ErrInvalidWrite):
		return fmt.Errorf("%w: %w", ErrInvalidWrite, err)
	default:
		return err
	}
}

func wrapTxnMarker(m *txnmarker.TxnMarker, err error) (*TxnMarker, error) {
	if err != nil {
		return nil, mapTxnMarkerErr(err)
	}
	if m == nil {
		return nil, nil
	}
	return &TxnMarker{TxnMarker: m}, nil
}

func CreateTxnMarker(path string, opts TxnMarkerOptions) (*TxnMarker, error) {
	return wrapTxnMarker(txnmarker.CreateTxnMarker(path, opts))
}

func CreateTxnMarkerAt(root *os.Root, name string, opts TxnMarkerOptions) (*TxnMarker, error) {
	return wrapTxnMarker(txnmarker.CreateTxnMarkerAt(root, name, opts))
}

func CreateTxnMarkerAtRecoveryAnchor(
	root *os.Root, name string, opts TxnMarkerOptions, anchor TxnMarkerRecoveryAnchor,
) (*TxnMarker, error) {
	return wrapTxnMarker(txnmarker.CreateTxnMarkerAtRecoveryAnchor(root, name, opts, anchor))
}

func OpenTxnMarker(path string, opts TxnMarkerOptions) (*TxnMarker, *TxnDecisions, error) {
	m, d, err := txnmarker.OpenTxnMarker(path, opts)
	wm, werr := wrapTxnMarker(m, err)
	return wm, d, werr
}

func OpenTxnMarkerAt(root *os.Root, name string, opts TxnMarkerOptions) (*TxnMarker, *TxnDecisions, error) {
	m, d, err := txnmarker.OpenTxnMarkerAt(root, name, opts)
	wm, werr := wrapTxnMarker(m, err)
	return wm, d, werr
}

func InspectTxnMarker(path string) (*TxnMarkerInspection, *TxnDecisions, error) {
	insp, d, err := txnmarker.InspectTxnMarker(path)
	return insp, d, mapTxnMarkerErr(err)
}

func NewFaultTxnMarker(m *TxnMarker) *FaultTxnMarker {
	if m == nil {
		return txnmarker.NewFaultTxnMarker(nil)
	}
	return txnmarker.NewFaultTxnMarker(m.TxnMarker)
}

func ProgramTxnMarkerCreateFault(plan TxnMarkerFaultPlan) {
	txnmarker.ProgramTxnMarkerCreateFault(plan)
}

func TxnMarkerCreateFaulted() bool {
	return txnmarker.TxnMarkerCreateFaulted()
}

func EncodeTxnMarkerHeader(dst []byte, h TxnMarkerHeader) ([]byte, error) {
	out, err := txnmarker.EncodeTxnMarkerHeader(dst, h)
	return out, mapTxnMarkerErr(err)
}

func DecodeTxnMarkerHeader(src []byte) (TxnMarkerHeader, error) {
	h, err := txnmarker.DecodeTxnMarkerHeader(src)
	return h, mapTxnMarkerErr(err)
}

func TxnDecisionRecordPaddedSize(targetCount int) (int, bool) {
	return txnmarker.TxnDecisionRecordPaddedSize(targetCount)
}

func checkedTxnDecisionPaddedSize(targetCount int) (int, bool) {
	return txnmarker.CheckedDecisionPaddedSize(targetCount)
}

func encodeTxnDecisionRecord(dst []byte, sequence, txnID uint64, targets []TxnTableRef) (int, error) {
	n, err := txnmarker.EncodeDecisionRecord(dst, sequence, txnID, targets)
	return n, mapTxnMarkerErr(err)
}

func encodeTxnRetirementRecord(dst []byte, sequence uint64, storeID [16]byte) (int, error) {
	n, err := txnmarker.EncodeRetirementRecord(dst, sequence, storeID)
	return n, mapTxnMarkerErr(err)
}

func decodeTxnMarkerRecord(src []byte, expectedSequence uint64) (txnMarkerRecord, int, error) {
	r, n, err := txnmarker.DecodeRecord(src, expectedSequence)
	return r, n, mapTxnMarkerErr(err)
}

func decodeTxnMarkerInto(src []byte, expectedSequence uint64, scratch []TxnTableRef) (txnMarkerRecord, int, error) {
	r, n, err := txnmarker.DecodeRecordInto(src, expectedSequence, scratch)
	return r, n, mapTxnMarkerErr(err)
}

func FileMatchesDirectory(directory os.FileInfo, file *os.File) (bool, error) {
	return txnmarker.FileMatchesDirectory(directory, file)
}

func RegularEntryIdentity(path string) (dev, ino uint64, ok bool) {
	return txnmarker.RegularEntryIdentity(path)
}

func (m *TxnMarker) AppendDecision(txnID uint64, targets []TxnTableRef) (uint64, error) {
	if m == nil {
		return 0, mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	seq, err := m.TxnMarker.AppendDecision(txnID, targets)
	return seq, mapTxnMarkerErr(err)
}

func (m *TxnMarker) AppendRetirement(storeID [16]byte) (uint64, error) {
	if m == nil {
		return 0, mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	seq, err := m.TxnMarker.AppendRetirement(storeID)
	return seq, mapTxnMarkerErr(err)
}

func (m *TxnMarker) EntryCurrent() (bool, error) {
	if m == nil {
		return false, mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	ok, err := m.TxnMarker.EntryCurrent()
	return ok, mapTxnMarkerErr(err)
}

func (m *TxnMarker) Recycle(newEpoch uint64) error {
	if m == nil {
		return mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	return mapTxnMarkerErr(m.TxnMarker.Recycle(newEpoch))
}

func (m *TxnMarker) RecycleAtRecoveryAnchor(anchor TxnMarkerRecoveryAnchor) error {
	if m == nil {
		return mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	return mapTxnMarkerErr(m.TxnMarker.RecycleAtRecoveryAnchor(anchor))
}

func (m *TxnMarker) SameFile(other *TxnMarker) (bool, error) {
	if m == nil || other == nil {
		return false, nil
	}
	return m.TxnMarker.SameFile(other.TxnMarker)
}

func (m *TxnMarker) SetBufferedWrites(enabled bool) error {
	if m == nil {
		return mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	return mapTxnMarkerErr(m.TxnMarker.SetBufferedWrites(enabled))
}

func (m *TxnMarker) Flush() error {
	if m == nil {
		return mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	return mapTxnMarkerErr(m.TxnMarker.Flush())
}

func (m *TxnMarker) Sync() error {
	if m == nil {
		return mapTxnMarkerErr(txnmarker.ErrInvalidWrite)
	}
	return mapTxnMarkerErr(m.TxnMarker.Sync())
}

func (m *TxnMarker) Close() error {
	if m == nil {
		return nil
	}
	return m.TxnMarker.Close()
}

func (m *TxnMarker) Remove() error {
	if m == nil {
		return nil
	}
	return m.TxnMarker.Remove()
}
