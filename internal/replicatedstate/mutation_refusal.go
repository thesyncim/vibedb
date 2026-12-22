package replicatedstate

import (
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// MaxMutationRefusalDetailBytes bounds the column or constraint name carried
	// inline by a MutationRefusal.
	MaxMutationRefusalDetailBytes = 128
	mutationRefusalHeaderBytes    = 16
	// MaxMutationRefusalBytes is the largest encoded MutationRefusal frame.
	MaxMutationRefusalBytes = mutationRefusalHeaderBytes + MaxMutationRefusalDetailBytes
)

var (
	SQLStateUniqueViolation  = [5]byte{'2', '3', '5', '0', '5'}
	SQLStateNotNullViolation = [5]byte{'2', '3', '5', '0', '2'}
	SQLStateCheckViolation   = [5]byte{'2', '3', '5', '1', '4'}
	SQLStateInvalidTextRep   = [5]byte{'2', '2', 'P', '0', '2'}
	SQLStateSerialization    = [5]byte{'4', '0', '0', '0', '1'}
	SQLStateProgramLimit     = [5]byte{'5', '4', '0', '0', '0'}
	SQLStateDataException    = [5]byte{'2', '2', '0', '0', '0'}
	SQLStateInternalError    = [5]byte{'X', 'X', '0', '0', '0'}
)

// DefaultSQLState maps a deterministic mutation refusal code to its canonical
// five-byte PostgreSQL SQLSTATE.
func DefaultSQLState(code uint32) [5]byte {
	switch code {
	case ResultKeyExists, ResultUniqueIndexViolation:
		return SQLStateUniqueViolation
	case ResultNotNullViolation:
		return SQLStateNotNullViolation
	case ResultTypeViolation, ResultInvalidDocument:
		return SQLStateInvalidTextRep
	case ResultTargetBound:
		return SQLStateProgramLimit
	case ResultIndexConflict, ResultIntentBusy:
		return SQLStateSerialization
	default:
		return SQLStateInternalError
	}
}

// MutationRefusal describes the exact PostgreSQL error of a refused mutation
// row. It is a fixed-size value struct so recording, copying, and returning it
// allocate nothing.
type MutationRefusal struct {
	Relation  uint16
	RowIndex  uint32
	Code      uint32
	SQLState  [5]byte
	detailLen uint8
	detail    [MaxMutationRefusalDetailBytes]byte
}

// Reset clears r in place for reuse without allocating.
func (r *MutationRefusal) Reset() {
	r.Relation = 0
	r.RowIndex = 0
	r.Code = 0
	r.SQLState = [5]byte{}
	r.detailLen = 0
}

// SetDetail copies up to MaxMutationRefusalDetailBytes bytes into r's inline
// detail buffer without allocating.
func (r *MutationRefusal) SetDetail(b []byte) {
	n := min(len(b), MaxMutationRefusalDetailBytes)
	copy(r.detail[:n], b[:n])
	r.detailLen = uint8(n)
}

// SetDetailString copies up to MaxMutationRefusalDetailBytes bytes of s into
// r's inline detail buffer without allocating.
func (r *MutationRefusal) SetDetailString(s string) {
	n := min(len(s), MaxMutationRefusalDetailBytes)
	copy(r.detail[:n], s[:n])
	r.detailLen = uint8(n)
}

// Detail returns the borrowed column or constraint name bytes.
func (r *MutationRefusal) Detail() []byte {
	return r.detail[:r.detailLen:r.detailLen]
}

// DetailString returns the detail bytes as a string without allocating.
func (r *MutationRefusal) DetailString() string {
	return byteview.String(r.detail[:r.detailLen])
}

// AppendMutationRefusal encodes r into dst using the fixed 16-byte header plus
// detailLen bytes. With sufficient capacity it allocates zero.
func AppendMutationRefusal(dst []byte, r MutationRefusal) ([]byte, error) {
	if r.Code == 0 || r.detailLen > MaxMutationRefusalDetailBytes {
		return dst, fmt.Errorf("%w: invalid mutation refusal", ErrCompletionCorrupt)
	}
	total := mutationRefusalHeaderBytes + int(r.detailLen)
	start := len(dst)
	if cap(dst)-start >= total {
		dst = dst[:start+total]
	} else {
		grown := make([]byte, start+total)
		copy(grown, dst)
		dst = grown
	}
	frame := dst[start:]
	binary.LittleEndian.PutUint16(frame[0:2], r.Relation)
	binary.LittleEndian.PutUint32(frame[2:6], r.RowIndex)
	binary.LittleEndian.PutUint32(frame[6:10], r.Code)
	copy(frame[10:15], r.SQLState[:])
	frame[15] = r.detailLen
	copy(frame[16:], r.detail[:r.detailLen])
	return dst, nil
}

// OpenMutationRefusal decodes and validates one encoded MutationRefusal frame
// with zero allocations.
func OpenMutationRefusal(src []byte) (MutationRefusal, error) {
	if len(src) < mutationRefusalHeaderBytes {
		return MutationRefusal{}, fmt.Errorf("%w: short mutation refusal", ErrCompletionCorrupt)
	}
	detailLen := src[15]
	if detailLen > MaxMutationRefusalDetailBytes || len(src) != mutationRefusalHeaderBytes+int(detailLen) {
		return MutationRefusal{}, fmt.Errorf("%w: mutation refusal length", ErrCompletionCorrupt)
	}
	code := binary.LittleEndian.Uint32(src[6:10])
	if code == 0 {
		return MutationRefusal{}, fmt.Errorf("%w: zero mutation refusal code", ErrCompletionCorrupt)
	}
	var r MutationRefusal
	r.Relation = binary.LittleEndian.Uint16(src[0:2])
	r.RowIndex = binary.LittleEndian.Uint32(src[2:6])
	r.Code = code
	copy(r.SQLState[:], src[10:15])
	r.detailLen = detailLen
	copy(r.detail[:detailLen], src[16:])
	return r, nil
}

// DetailedMutationValidator is an optional MutationValidator extension that
// populates a caller-owned MutationRefusal (exact SQLSTATE and column or
// constraint name) on non-accept outcomes without allocating.
type DetailedMutationValidator interface {
	ValidatePutDetailed(key, value []byte, times *hlc.StatementTimes, refusal *MutationRefusal) MutationValidation
}

// ReturnedRow carries the bytes produced for one applied mutation whose
// ReturnDoc flag was set. Doc is borrowed only for the duration of the
// ReturnedRowObserver callback.
type ReturnedRow struct {
	Relation uint16
	RowIndex uint32
	Doc      []byte
}

// ReturnedRowObserver is invoked synchronously at apply time for each applied
// mutation with ReturnDoc set. Implementations must not retain Doc.
type ReturnedRowObserver func(ReturnedRow)
