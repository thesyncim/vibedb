package requestledger

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/systemkey"
)

// The open-request index names every request head that is not yet
// Terminal: one row per head in PhasePlanning, PhaseExpired, PhaseSealed or
// PhasePrepared. Every such head still holds ledger reservation. Replicated
// apply writes the row in the Create batch and deletes it in the Complete
// batch, the sole transition into PhaseTerminal; ExpirePlanning and
// RestartPlanning stay inside the open set and leave the row alone. The row
// carries no head state; a scan reads the head itself.
const (
	OpenRequestStoragePrefix byte = systemkey.RequestLedgerFirst + 6
	// OpenRequestKeyBytes is prefix, LedgerHome, then the canonical RequestKey.
	// Home first keeps one ledger range contiguous, as for sibling indexes.
	OpenRequestKeyBytes = 1 + 32 + RequestKeyBytes
	// OpenRequestValueBytes is one constant marker byte: the store rejects
	// empty values, and the row must not change while the head advances.
	OpenRequestValueBytes         = 1
	OpenRequestValueMarker   byte = 1
	OpenRequestResidentBytes      = OpenRequestKeyBytes + OpenRequestValueBytes
	// OpenRequestBytes is the fixed-width scan entry encoding.
	OpenRequestBytes = RequestKeyBytes + 32 + 1 + 8 + 8 + 8 + 32
)

// PhaseOpen reports whether a head in phase holds an open-request index row:
// every valid phase before PhaseTerminal.
func PhaseOpen(phase Phase) bool {
	return phase == PhasePlanning || phase == PhaseExpired || phase == PhaseSealed || phase == PhasePrepared
}

// AppendOpenRequestKey appends the index key for a valid request key.
func AppendOpenRequestKey(dst []byte, key RequestKey) ([]byte, error) {
	home, err := Home(key)
	if err != nil {
		return dst, err
	}
	dst = append(dst, OpenRequestStoragePrefix)
	dst = append(dst, home[:]...)
	return AppendRequestKeyFields(dst, key), nil
}

// OpenOpenRequestKey decodes one index key and checks that its home is the
// home of its request key.
func OpenOpenRequestKey(raw []byte) (LedgerHome, RequestKey, error) {
	if len(raw) != OpenRequestKeyBytes || raw[0] != OpenRequestStoragePrefix {
		return LedgerHome{}, RequestKey{}, ErrCorrupt
	}
	key, err := OpenRequestKey(raw[33:])
	if err != nil {
		return LedgerHome{}, RequestKey{}, ErrCorrupt
	}
	home, err := Home(key)
	if err != nil || !bytes.Equal(home[:], raw[1:33]) {
		return LedgerHome{}, RequestKey{}, ErrCorrupt
	}
	return home, key, nil
}

// ValidOpenRequestValue reports whether raw is the constant index value.
func ValidOpenRequestValue(raw []byte) bool {
	return len(raw) == OpenRequestValueBytes && raw[0] == OpenRequestValueMarker
}

// CompareOpenRequestKeys orders request keys as the index stores them: by
// LedgerHome, then by canonical RequestKey bytes. Both keys must be valid.
func CompareOpenRequestKeys(left, right RequestKey) (int, error) {
	var leftRaw, rightRaw [OpenRequestKeyBytes]byte
	if _, err := AppendOpenRequestKey(leftRaw[:0], left); err != nil {
		return 0, err
	}
	if _, err := AppendOpenRequestKey(rightRaw[:0], right); err != nil {
		return 0, err
	}
	return bytes.Compare(leftRaw[:], rightRaw[:]), nil
}

// OpenRequest is one scan entry: the identity a caller needs to replay the
// request and the head fields that tell whether it has moved between scans.
type OpenRequest struct {
	Key                      RequestKey
	RequestDigest            Digest
	Phase                    Phase
	Revision                 uint64
	NextStepOrdinal          uint64
	PlanningLeaseExpiryIndex uint64
	// PinDigest is the execution-pin binding digest the request's recipe
	// seals; the pin identity derives from it, so a reader can point-read the
	// request's execution pin without reading the head.
	PinDigest Digest
}

// NewOpenRequest projects an open head.
func NewOpenRequest(head HeadRecord) (OpenRequest, error) {
	if err := validateHead(head); err != nil || !PhaseOpen(head.Phase) {
		return OpenRequest{}, ErrInvalidState
	}
	return OpenRequest{
		Key: head.Key, RequestDigest: head.RequestDigest, Phase: head.Phase,
		Revision: head.Revision, NextStepOrdinal: head.NextStepOrdinal,
		PlanningLeaseExpiryIndex: head.PlanningLeaseExpiryIndex, PinDigest: head.PinDigest,
	}, nil
}

// Valid checks the entry's standalone shape.
func (r OpenRequest) Valid() bool {
	return r.Key.Valid() && nonzeroDigest(r.RequestDigest) && PhaseOpen(r.Phase) && r.Revision != 0 &&
		nonzeroDigest(r.PinDigest)
}

// AppendOpenRequest appends the fixed-width entry: canonical RequestKey,
// RequestDigest, Phase, then Revision, NextStepOrdinal and
// PlanningLeaseExpiryIndex as big-endian uint64, then PinDigest.
func AppendOpenRequest(dst []byte, r OpenRequest) ([]byte, error) {
	if !r.Valid() {
		return dst, ErrCorrupt
	}
	dst = AppendRequestKeyFields(dst, r.Key)
	dst = append(dst, r.RequestDigest[:]...)
	dst = append(dst, byte(r.Phase))
	dst = binary.BigEndian.AppendUint64(dst, r.Revision)
	dst = binary.BigEndian.AppendUint64(dst, r.NextStepOrdinal)
	dst = binary.BigEndian.AppendUint64(dst, r.PlanningLeaseExpiryIndex)
	return append(dst, r.PinDigest[:]...), nil
}

// OpenOpenRequest decodes and validates one fixed-width entry.
func OpenOpenRequest(raw []byte) (OpenRequest, error) {
	if len(raw) != OpenRequestBytes {
		return OpenRequest{}, ErrCorrupt
	}
	key, ok := OpenRequestKeyFields(raw[:RequestKeyBytes])
	if !ok {
		return OpenRequest{}, ErrCorrupt
	}
	at := RequestKeyBytes
	r := OpenRequest{Key: key}
	copy(r.RequestDigest[:], raw[at:at+32])
	at += 32
	r.Phase = Phase(raw[at])
	at++
	r.Revision = binary.BigEndian.Uint64(raw[at : at+8])
	r.NextStepOrdinal = binary.BigEndian.Uint64(raw[at+8 : at+16])
	r.PlanningLeaseExpiryIndex = binary.BigEndian.Uint64(raw[at+16 : at+24])
	copy(r.PinDigest[:], raw[at+24:at+56])
	if !r.Valid() {
		return OpenRequest{}, ErrCorrupt
	}
	return r, nil
}
