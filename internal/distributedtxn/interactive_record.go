package distributedtxn

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"math"
)

// VTCI is the canonical replicated record of one interactive (BEGIN..COMMIT)
// transaction coordinator. It lives in the transaction's anchor group and
// carries the lease a live owner renews and the participant groups a
// recovering gateway must finish:
//
//	magic(4) "VTCI" | version(1) | reserved(3) zero | ID(16) |
//	LeaseNanos u64 | ExpiryWall i64 | participant count u32 |
//	count x participant catalog group ID u64 (strictly increasing) |
//	CRC-32C (Castagnoli) over every preceding byte
//
// All integers are little-endian. A begin command carries ExpiryWall zero;
// the state machine stamps the lease expiry from its entry clock.
const (
	interactiveCoordinatorHeaderBytes = 44
	interactiveCoordinatorExpiryAt    = 32
	interactiveParticipantBytes       = 8

	// MinInteractiveCoordinatorRecordBytes is one participant's record.
	MinInteractiveCoordinatorRecordBytes = interactiveCoordinatorHeaderBytes +
		interactiveParticipantBytes + 4
	// MaxInteractiveCoordinatorRecordBytes is the largest VTCI a begin command
	// can carry: the whole control body bound less the fixed command header
	// and checksum. It bounds the participant list by bytes alone; there is no
	// separate participant cap.
	MaxInteractiveCoordinatorRecordBytes = MaxReplicatedCommandBytes -
		replicatedCommandHeaderBytes - replicatedCommandChecksumBytes
)

var (
	interactiveCoordinatorMagic        = [4]byte{'V', 'T', 'C', 'I'}
	interactiveCoordinatorDigestDomain = []byte("vibedb/txn/interactive-coordinator\x00")
)

// InteractiveCoordinatorRecord is the construction form of one VTCI record.
type InteractiveCoordinatorRecord struct {
	ID         ID
	LeaseNanos uint64
	ExpiryWall int64
	// Participants are catalog group IDs in strictly increasing order.
	Participants []uint64
}

// InteractiveCoordinatorView is a validated VTCI that aliases its input.
type InteractiveCoordinatorView struct {
	raw []byte
}

// InteractiveCoordinatorRecordBytes is the exact VTCI length for
// participants participant groups.
func InteractiveCoordinatorRecordBytes(participants int) int {
	return interactiveCoordinatorHeaderBytes + participants*interactiveParticipantBytes + 4
}

// AppendInteractiveCoordinator appends one canonical VTCI record.
func AppendInteractiveCoordinator(dst []byte, record InteractiveCoordinatorRecord) ([]byte, error) {
	count := len(record.Participants)
	if record.ID.IsZero() || record.LeaseNanos == 0 || record.ExpiryWall < 0 || count == 0 {
		return dst, ErrCorrupt
	}
	if count > (MaxInteractiveCoordinatorRecordBytes-interactiveCoordinatorHeaderBytes-4)/
		interactiveParticipantBytes {
		return dst, ErrTooLarge
	}
	for i := 1; i < count; i++ {
		if record.Participants[i-1] >= record.Participants[i] {
			return dst, ErrCorrupt
		}
	}
	total := InteractiveCoordinatorRecordBytes(count)
	start := len(dst)
	if total <= cap(dst)-start {
		dst = dst[:start+total]
		clear(dst[start:])
	} else {
		dst = append(dst, make([]byte, total)...)
	}
	out := dst[start:]
	copy(out[0:4], interactiveCoordinatorMagic[:])
	out[4] = FormatVersion
	copy(out[8:24], record.ID[:])
	binary.LittleEndian.PutUint64(out[24:32], record.LeaseNanos)
	binary.LittleEndian.PutUint64(out[32:40], uint64(record.ExpiryWall))
	binary.LittleEndian.PutUint32(out[40:44], uint32(count))
	cursor := interactiveCoordinatorHeaderBytes
	for _, group := range record.Participants {
		binary.LittleEndian.PutUint64(out[cursor:cursor+8], group)
		cursor += 8
	}
	binary.LittleEndian.PutUint32(out[total-4:], crc32.Checksum(out[:total-4], castagnoli))
	return dst, nil
}

// OpenInteractiveCoordinator validates one canonical VTCI record without
// allocating. The view aliases raw.
func OpenInteractiveCoordinator(raw []byte) (InteractiveCoordinatorView, error) {
	if len(raw) > MaxInteractiveCoordinatorRecordBytes {
		return InteractiveCoordinatorView{}, ErrTooLarge
	}
	if len(raw) < MinInteractiveCoordinatorRecordBytes ||
		!equal4(raw[:4], interactiveCoordinatorMagic) {
		return InteractiveCoordinatorView{}, ErrCorrupt
	}
	if raw[4] != FormatVersion {
		return InteractiveCoordinatorView{}, ErrUnsupported
	}
	count := uint64(binary.LittleEndian.Uint32(raw[40:44]))
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 || count == 0 ||
		uint64(interactiveCoordinatorHeaderBytes+4)+count*interactiveParticipantBytes != uint64(len(raw)) ||
		!checksumOK(raw) {
		return InteractiveCoordinatorView{}, ErrCorrupt
	}
	view := InteractiveCoordinatorView{raw: raw[:len(raw):len(raw)]}
	if view.ID().IsZero() || view.LeaseNanos() == 0 || view.ExpiryWall() < 0 {
		return InteractiveCoordinatorView{}, ErrCorrupt
	}
	prior := view.Participant(0)
	for i := 1; i < int(count); i++ {
		next := view.Participant(i)
		if prior >= next {
			return InteractiveCoordinatorView{}, ErrCorrupt
		}
		prior = next
	}
	return view, nil
}

// Bytes returns the exact capacity-clamped record.
func (v InteractiveCoordinatorView) Bytes() []byte { return v.raw[:len(v.raw):len(v.raw)] }

// ID is the transaction identity.
func (v InteractiveCoordinatorView) ID() ID {
	var id ID
	copy(id[:], v.raw[8:24])
	return id
}

// LeaseNanos is the lease each heartbeat extends the expiry by.
func (v InteractiveCoordinatorView) LeaseNanos() uint64 {
	return binary.LittleEndian.Uint64(v.raw[24:32])
}

// ExpiryWall is the HLC wall time after which the record may be push-aborted.
func (v InteractiveCoordinatorView) ExpiryWall() int64 {
	return int64(binary.LittleEndian.Uint64(v.raw[32:40]))
}

// ParticipantCount is the number of participant groups, at least one.
func (v InteractiveCoordinatorView) ParticipantCount() int {
	return int(binary.LittleEndian.Uint32(v.raw[40:44]))
}

// Participant returns participant group i, 0 <= i < ParticipantCount.
func (v InteractiveCoordinatorView) Participant(i int) uint64 {
	at := interactiveCoordinatorHeaderBytes + i*interactiveParticipantBytes
	return binary.LittleEndian.Uint64(v.raw[at : at+8])
}

// Digest is the record's creation identity: SHA-256 over the record without
// its ExpiryWall and checksum. A lease renewal rewrites only those fields,
// so the digest is stable for the record's whole life and equals the digest
// of the begin command's payload.
func (v InteractiveCoordinatorView) Digest() Digest {
	return interactiveCoordinatorDigest(v.raw)
}

func interactiveCoordinatorDigest(raw []byte) Digest {
	h := sha256.New()
	_, _ = h.Write(interactiveCoordinatorDigestDomain)
	_, _ = h.Write(raw[:interactiveCoordinatorExpiryAt])
	_, _ = h.Write(raw[interactiveCoordinatorExpiryAt+8 : len(raw)-4])
	var digest Digest
	h.Sum(digest[:0])
	return digest
}

// SetInteractiveCoordinatorExpiry rewrites a canonical record's ExpiryWall in
// place and reseals its checksum, without materializing participants.
func SetInteractiveCoordinatorExpiry(raw []byte, expiry int64) error {
	if expiry < 0 {
		return ErrCorrupt
	}
	if _, err := OpenInteractiveCoordinator(raw); err != nil {
		return err
	}
	binary.LittleEndian.PutUint64(
		raw[interactiveCoordinatorExpiryAt:interactiveCoordinatorExpiryAt+8], uint64(expiry),
	)
	binary.LittleEndian.PutUint32(raw[len(raw)-4:], crc32.Checksum(raw[:len(raw)-4], castagnoli))
	return nil
}

// InteractiveCoordinatorExpiry is wall+lease, saturated at the largest wall
// time instead of wrapping.
func InteractiveCoordinatorExpiry(wall int64, lease uint64) int64 {
	if wall < 0 {
		wall = 0
	}
	if lease > uint64(math.MaxInt64-wall) {
		return math.MaxInt64
	}
	return wall + int64(lease)
}
