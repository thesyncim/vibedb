package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	// Session records are still part of the single unreleased format-0 image.
	// This is a corruption sentinel, not a compatibility-version ladder.
	sessionRecordCodecSentinel  = uint16(1)
	sessionLeaseMarker          = uint8(1)
	sessionRecordHeaderBytes    = 128
	sessionSlotHeaderBytes      = 192
	authorityBindingHeaderBytes = 32

	MaxSessionRecordBytes = sessionRecordHeaderBytes +
		replication.MaxIdentityBytes + recordChecksumLen
	// Session slots are fixed width: all variable identities live once in the
	// immutable machine binding or compact session header. The retained result
	// is reconstructed canonically at lookup time.
	MaxSessionSlotRecordBytes = sessionSlotHeaderBytes + recordChecksumLen
	MaxAuthorityBindingBytes  = authorityBindingHeaderBytes +
		replication.MaxIdentityBytes + recordChecksumLen
)

var (
	ErrSessionCorrupt = errors.New("replicatedstate: corrupt session record")

	sessionRecordMagic    = [8]byte{'V', 'D', 'B', 'S', 'E', 'S', 0, 0}
	sessionSlotMagic      = [8]byte{'V', 'D', 'B', 'S', 'L', 'T', 0, 0}
	authorityBindingMagic = [8]byte{'V', 'D', 'B', 'A', 'U', 'T', 0, 0}

	sessionKeyDomain            = []byte("vibedb/replicated-state/session-key\x00")
	sessionRecordChecksumDomain = []byte(
		"vibedb/replicated-state/session-record-checksum\x00",
	)
	sessionSlotChecksumDomain = []byte(
		"vibedb/replicated-state/session-slot-checksum\x00",
	)
	authorityIdentityKeyDomain = []byte(
		"vibedb/replicated-state/session-authority-identity\x00",
	)
	authorityBindingChecksumDomain = []byte(
		"vibedb/replicated-state/session-authority-binding-checksum\x00",
	)
)

// AuthorityIdentityKey is the class-independent stable identity retained after
// a bounded session image is released. The corresponding durable binding row
// prevents the same tenant/client identity from crossing authority classes.
func AuthorityIdentityKey(tenant []byte, clientID replication.ID128) [sha256.Size]byte {
	const stackCap = 512
	total := len(authorityIdentityKeyDomain) + 8 + len(tenant) + len(clientID)
	if total <= stackCap {
		var buf [stackCap]byte
		n := copy(buf[:], authorityIdentityKeyDomain)
		binary.LittleEndian.PutUint64(buf[n:n+8], uint64(len(tenant)))
		n += 8
		n += copy(buf[n:], tenant)
		copy(buf[n:], clientID[:])
		return sha256.Sum256(buf[:total])
	}
	h := sha256.New()
	_, _ = h.Write(authorityIdentityKeyDomain)
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(tenant)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(tenant)
	_, _ = h.Write(clientID[:])
	var digest [sha256.Size]byte
	_ = h.Sum(digest[:0])
	return digest
}

// Ordinary clients share one identity namespace across their classes, so
// while an identity is bound to one class it cannot open another. Internal
// coordination sessions occupy a separate, class-bound namespace; no scoped
// identity can authorize a data mutation or topology command.
func sessionAuthorityIdentityKey(class replication.CommandAuthorityClass, tenant []byte, clientID replication.ID128) [sha256.Size]byte {
	digest := AuthorityIdentityKey(tenant, clientID)
	if !replication.IsScopedSessionAuthority(class) {
		return digest
	}
	var raw [33]byte
	raw[0] = byte(class)
	copy(raw[1:], digest[:])
	return sha256.Sum256(raw[:])
}

// AuthorityBindingStorageKey returns {3} || stable identity digest.
func AuthorityBindingStorageKey(digest [sha256.Size]byte) [1 + sha256.Size]byte {
	var key [1 + sha256.Size]byte
	key[0] = 3
	copy(key[1:], digest[:])
	return key
}

// AppendAuthorityBinding appends the compact bounded durable authority tombstone.
func AppendAuthorityBinding(dst []byte, tenant []byte, clientID replication.ID128,
	authorityClass replication.CommandAuthorityClass) ([]byte, error) {
	if len(tenant) == 0 || len(tenant) > replication.MaxIdentityBytes ||
		clientID == (replication.ID128{}) || !validSessionAuthorityClass(authorityClass) {
		return dst, fmt.Errorf("%w: authority binding", ErrSessionCorrupt)
	}
	start := len(dst)
	total := authorityBindingHeaderBytes + len(tenant) + recordChecksumLen
	if byteSlicesOverlap(writableAppendRegion(dst, total), tenant) {
		return dst, ErrCodecAlias
	}
	dst = appendZeroBytes(dst, total)
	frame := dst[start:]
	copy(frame[0:8], authorityBindingMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], sessionRecordCodecSentinel)
	frame[10] = byte(authorityClass)
	frame[12] = byte(len(tenant))
	copy(frame[16:32], clientID[:])
	copy(frame[32:32+len(tenant)], tenant)
	sealRecord(frame, authorityBindingChecksumDomain)
	return dst, nil
}

// OpenAuthorityBinding validates one exact bounded authority tombstone.
type AuthorityBindingView struct {
	Digest         [sha256.Size]byte
	Tenant         []byte
	ClientID       replication.ID128
	AuthorityClass replication.CommandAuthorityClass
}

func OpenAuthorityBinding(src []byte) (AuthorityBindingView, error) {
	if len(src) < authorityBindingHeaderBytes+1+recordChecksumLen ||
		len(src) > MaxAuthorityBindingBytes || !bytes.Equal(src[0:8], authorityBindingMagic[:]) ||
		binary.LittleEndian.Uint16(src[8:10]) != sessionRecordCodecSentinel ||
		src[11] != 0 || src[13] != 0 || binary.LittleEndian.Uint16(src[14:16]) != 0 ||
		!verifyRecord(src, authorityBindingChecksumDomain) {
		return AuthorityBindingView{}, fmt.Errorf("%w: authority binding", ErrSessionCorrupt)
	}
	class := replication.CommandAuthorityClass(src[10])
	if !validSessionAuthorityClass(class) {
		return AuthorityBindingView{}, fmt.Errorf("%w: authority class", ErrSessionCorrupt)
	}
	tenantLen := int(src[12])
	var clientID replication.ID128
	copy(clientID[:], src[16:32])
	if tenantLen == 0 || len(src) != authorityBindingHeaderBytes+tenantLen+recordChecksumLen ||
		clientID == (replication.ID128{}) {
		return AuthorityBindingView{}, fmt.Errorf("%w: authority identity", ErrSessionCorrupt)
	}
	tenant := src[32 : 32+tenantLen : 32+tenantLen]
	return AuthorityBindingView{
		Digest: sessionAuthorityIdentityKey(class, tenant, clientID), Tenant: tenant,
		ClientID: clientID, AuthorityClass: class,
	}, nil
}

// SessionStatus records whether the current client epoch may accept another
// sequence. Zero and unknown values are invalid on disk.
type SessionStatus uint8

const (
	SessionActive SessionStatus = iota + 1
	SessionRetired
)

// SessionRecord is the compact control record for one stable
// (tenant, client ID) identity. ClientEpoch is deliberately a value rather than
// part of the storage key: retaining its high-water prevents an old epoch from
// becoming new again after release. PhysicalSlotCount counts populated ring
// keys in this exact epoch and never exceeds RetryWindow. A new epoch is opened
// only after release has removed the prior header and every slot.
type SessionRecord struct {
	Tenant                []byte
	ClientID              replication.ID128
	AuthorityClass        replication.CommandAuthorityClass
	ClientEpoch           uint64
	RetryHome             replication.RetryHome
	AckThrough            uint64
	HighSequence          uint64
	LeaseDeadlineUnixNano int64
	Status                SessionStatus
	RetryWindow           uint16
	PhysicalSlotCount     uint16
}

// SessionView is a strictly validated borrowed session record. Tenant and
// Bytes alias the OpenSessionRecord input, are capacity-clamped, and remain
// valid only while that input remains immutable.
type SessionView struct {
	Digest [sha256.Size]byte
	SessionRecord
	raw []byte
}

// Bytes returns the exact validated envelope as a capacity-clamped borrowed
// view.
func (v SessionView) Bytes() []byte { return v.raw[:len(v.raw):len(v.raw)] }

// SessionKey derives the sole session digest from its collision-verifiable
// authority namespace and client identity. AuthorityClass is deliberately
// part of the live key as defense in depth; the separate class-independent
// AuthorityBinding row is the durable authority across release. Epoch, retry
// home, acknowledgements, and results remain verified values and do not create
// alternate session keys.
func SessionKey(authorityClass replication.CommandAuthorityClass, tenant []byte,
	clientID replication.ID128) [sha256.Size]byte {
	const stackCap = 512
	total := len(sessionKeyDomain) + 1 + 8 + len(tenant) + 8 + len(clientID)
	if total <= stackCap {
		var buf [stackCap]byte
		n := copy(buf[:], sessionKeyDomain)
		buf[n] = byte(authorityClass)
		n++
		binary.LittleEndian.PutUint64(buf[n:n+8], uint64(len(tenant)))
		n += 8
		n += copy(buf[n:], tenant)
		binary.LittleEndian.PutUint64(buf[n:n+8], uint64(len(clientID)))
		n += 8
		copy(buf[n:], clientID[:])
		return sha256.Sum256(buf[:total])
	}
	h := sha256.New()
	_, _ = h.Write(sessionKeyDomain)
	var authority [1]byte
	authority[0] = byte(authorityClass)
	_, _ = h.Write(authority[:])
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(tenant)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(tenant)
	binary.LittleEndian.PutUint64(length[:], uint64(len(clientID)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(clientID[:])
	var digest [sha256.Size]byte
	_ = h.Sum(digest[:0])
	return digest
}

// SessionStorageKey returns {1} || digest.
func SessionStorageKey(digest [sha256.Size]byte) [1 + sha256.Size]byte {
	var key [1 + sha256.Size]byte
	key[0] = 1
	copy(key[1:], digest[:])
	return key
}

// SessionSlotStorageKey returns {2} || digest || uint16(slot). The slot is
// encoded big-endian so a session's physical slots retain ordinal key order.
func SessionSlotStorageKey(
	digest [sha256.Size]byte,
	slot uint16,
) ([1 + sha256.Size + 2]byte, error) {
	if digest == ([sha256.Size]byte{}) || slot >= MaxSessionRetryWindow {
		return [1 + sha256.Size + 2]byte{}, fmt.Errorf(
			"%w: invalid session slot key", ErrSessionCorrupt,
		)
	}
	var key [1 + sha256.Size + 2]byte
	key[0] = 2
	copy(key[1:1+sha256.Size], digest[:])
	binary.BigEndian.PutUint16(key[1+sha256.Size:], slot)
	return key, nil
}

// AppendSessionRecord appends one strict raw binary session record. On error
// dst is unchanged. Tenant must not overlap the writable append region in
// dst's current backing array; aliases into an old backing array are safe when
// append relocates.
func AppendSessionRecord(dst []byte, record SessionRecord) ([]byte, error) {
	digest, err := validateSessionRecord(record)
	if err != nil {
		return dst, err
	}
	total := sessionRecordHeaderBytes + len(record.Tenant) + recordChecksumLen
	region := writableAppendRegion(dst, total)
	if byteSlicesOverlap(region, record.Tenant) {
		return dst, ErrCodecAlias
	}
	var frame []byte
	dst, frame = initRecordFrame(dst, total, sessionRecordMagic, sessionRecordCodecSentinel, sessionRecordHeaderBytes)
	binary.LittleEndian.PutUint32(frame[16:20], uint32(len(record.Tenant)))
	frame[20] = byte(record.Status)
	frame[21] = byte(record.AuthorityClass)
	binary.LittleEndian.PutUint16(frame[22:24], record.RetryWindow)
	binary.LittleEndian.PutUint16(frame[24:26], record.PhysicalSlotCount)
	binary.LittleEndian.PutUint16(frame[26:28], uint16(len(record.Tenant)))
	copy(frame[32:48], record.ClientID[:])
	copy(frame[48:80], digest[:])
	binary.LittleEndian.PutUint64(frame[80:88], record.ClientEpoch)
	binary.LittleEndian.PutUint64(frame[88:96], record.AckThrough)
	binary.LittleEndian.PutUint64(frame[96:104], record.HighSequence)
	copy(frame[104:112], record.RetryHome[:])
	binary.LittleEndian.PutUint64(frame[112:120], uint64(record.LeaseDeadlineUnixNano))
	frame[120] = sessionLeaseMarker
	copy(frame[sessionRecordHeaderBytes:], record.Tenant)
	sealRecord(frame, sessionRecordChecksumDomain)
	return dst, nil
}

// OpenSessionRecord validates and borrows one complete raw session record. It
// allocates nothing for valid input.
func OpenSessionRecord(src []byte) (SessionView, error) {
	if !validRecordEnvelope(src, sessionRecordHeaderBytes+1+recordChecksumLen, MaxSessionRecordBytes,
		sessionRecordMagic, sessionRecordCodecSentinel, sessionRecordHeaderBytes, sessionRecordChecksumDomain) ||
		!allZero(src[28:32]) || src[120] != sessionLeaseMarker ||
		!allZero(src[121:sessionRecordHeaderBytes]) {
		return SessionView{}, fmt.Errorf("%w: session envelope", ErrSessionCorrupt)
	}
	tenantBytes := int(binary.LittleEndian.Uint16(src[26:28]))
	bodyBytes := int(binary.LittleEndian.Uint32(src[16:20]))
	if tenantBytes == 0 || tenantBytes > replication.MaxIdentityBytes ||
		bodyBytes != tenantBytes ||
		sessionRecordHeaderBytes+tenantBytes+recordChecksumLen != len(src) {
		return SessionView{}, fmt.Errorf("%w: session body lengths", ErrSessionCorrupt)
	}

	view := SessionView{
		SessionRecord: SessionRecord{
			Tenant:                src[sessionRecordHeaderBytes : sessionRecordHeaderBytes+tenantBytes : sessionRecordHeaderBytes+tenantBytes],
			ClientEpoch:           binary.LittleEndian.Uint64(src[80:88]),
			AckThrough:            binary.LittleEndian.Uint64(src[88:96]),
			HighSequence:          binary.LittleEndian.Uint64(src[96:104]),
			LeaseDeadlineUnixNano: int64(binary.LittleEndian.Uint64(src[112:120])),
			Status:                SessionStatus(src[20]),
			AuthorityClass:        replication.CommandAuthorityClass(src[21]),
			RetryWindow:           binary.LittleEndian.Uint16(src[22:24]),
			PhysicalSlotCount:     binary.LittleEndian.Uint16(src[24:26]),
		},
		raw: src[:len(src):len(src)],
	}
	copy(view.ClientID[:], src[32:48])
	copy(view.Digest[:], src[48:80])
	copy(view.RetryHome[:], src[104:112])
	if err := validateSessionRecordFields(view.SessionRecord, view.Digest, true); err != nil {
		return SessionView{}, err
	}
	return view, nil
}

func validateSessionRecord(record SessionRecord) ([sha256.Size]byte, error) {
	digest := SessionKey(record.AuthorityClass, record.Tenant, record.ClientID)
	if err := validateSessionRecordFields(record, digest, false); err != nil {
		return [sha256.Size]byte{}, err
	}
	return digest, nil
}

func validateSessionRecordFields(record SessionRecord, digest [sha256.Size]byte, verifyDigest bool) error {
	minimumSlots := min(record.HighSequence, uint64(record.RetryWindow))
	if len(record.Tenant) == 0 || len(record.Tenant) > replication.MaxIdentityBytes ||
		record.ClientID == (replication.ID128{}) || record.ClientEpoch == 0 ||
		digest == ([sha256.Size]byte{}) ||
		record.HighSequence == 0 || record.AckThrough >= record.HighSequence ||
		record.RetryWindow == 0 ||
		record.RetryWindow > MaxSessionRetryWindow ||
		record.PhysicalSlotCount == 0 || record.PhysicalSlotCount > record.RetryWindow ||
		uint64(record.PhysicalSlotCount) != minimumSlots ||
		(record.Status != SessionActive && record.Status != SessionRetired) ||
		!validSessionAuthorityClass(record.AuthorityClass) {
		return fmt.Errorf("%w: invalid session semantics", ErrSessionCorrupt)
	}
	if record.LeaseDeadlineUnixNano < 0 ||
		record.Status == SessionActive && record.LeaseDeadlineUnixNano == 0 {
		return fmt.Errorf("%w: invalid session lease deadline", ErrSessionCorrupt)
	}
	if record.Status == SessionRetired && record.AckThrough != record.HighSequence-1 {
		return fmt.Errorf("%w: invalid session retirement seal", ErrSessionCorrupt)
	}
	if record.Status == SessionActive && record.HighSequence == math.MaxUint64 {
		return fmt.Errorf("%w: active session exhausted sequence space", ErrSessionCorrupt)
	}
	if verifyDigest && digest != SessionKey(record.AuthorityClass, record.Tenant, record.ClientID) {
		return fmt.Errorf("%w: session identity digest", ErrSessionCorrupt)
	}
	return nil
}

// SessionSlot is one exact retained result in a session's fixed physical ring.
// LogicalCommandDigest must be stable across non-semantic transport metadata;
// it is the authoritative exact-request discriminator paired with Fingerprint.
type SessionSlot struct {
	Slot                   uint16
	AuthorityClass         replication.CommandAuthorityClass
	SessionDigest          [sha256.Size]byte
	ClientEpoch            uint64
	ClientSequence         uint64
	AppliedSequence        uint64
	Fingerprint            replication.Digest
	LogicalCommandDigest   [sha256.Size]byte
	ResultCode             uint32
	AffectedRows           int64
	ReplicaSetVersion      uint64
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	RoutingVersion         uint64
	RouteGeneration        uint64
}

// SessionSlotView is a strictly validated fixed-width slot. Bytes aliases the
// decoder input and is capacity-clamped.
type SessionSlotView struct {
	SessionSlot
	raw []byte
}

// Bytes returns the exact validated slot envelope as a borrowed view.
func (v SessionSlotView) Bytes() []byte { return v.raw[:len(v.raw):len(v.raw)] }

// AppendSessionSlot appends one strict fixed-width raw binary ring slot. On
// error dst is unchanged. With sufficient capacity it allocates zero.
func AppendSessionSlot(dst []byte, slot SessionSlot) ([]byte, error) {
	if err := validateSessionSlot(slot); err != nil {
		return dst, err
	}
	var frame []byte
	dst, frame = initRecordFrame(dst, MaxSessionSlotRecordBytes, sessionSlotMagic, sessionRecordCodecSentinel, sessionSlotHeaderBytes)
	binary.LittleEndian.PutUint16(frame[16:18], slot.Slot)
	frame[18] = byte(slot.AuthorityClass)
	copy(frame[20:52], slot.SessionDigest[:])
	binary.LittleEndian.PutUint64(frame[52:60], slot.ClientEpoch)
	binary.LittleEndian.PutUint64(frame[60:68], slot.ClientSequence)
	binary.LittleEndian.PutUint64(frame[68:76], slot.AppliedSequence)
	copy(frame[76:108], slot.Fingerprint[:])
	copy(frame[108:140], slot.LogicalCommandDigest[:])
	binary.LittleEndian.PutUint32(frame[140:144], slot.ResultCode)
	binary.LittleEndian.PutUint64(frame[144:152], slot.ReplicaSetVersion)
	binary.LittleEndian.PutUint64(frame[152:160], slot.ActivePolicyGeneration)
	binary.LittleEndian.PutUint64(frame[160:168], slot.ProtectionEpoch)
	binary.LittleEndian.PutUint64(frame[168:176], slot.RoutingVersion)
	binary.LittleEndian.PutUint64(frame[176:184], slot.RouteGeneration)
	binary.LittleEndian.PutUint64(frame[184:192], uint64(slot.AffectedRows))
	sealRecord(frame, sessionSlotChecksumDomain)
	return dst, nil
}

// OpenSessionSlot validates and borrows one complete raw session slot. It
// allocates nothing for valid input.
func OpenSessionSlot(src []byte) (SessionSlotView, error) {
	if !validRecordEnvelope(src, MaxSessionSlotRecordBytes, MaxSessionSlotRecordBytes,
		sessionSlotMagic, sessionRecordCodecSentinel, sessionSlotHeaderBytes, sessionSlotChecksumDomain) ||
		src[19] != 0 {
		return SessionSlotView{}, fmt.Errorf("%w: session slot envelope", ErrSessionCorrupt)
	}

	view := SessionSlotView{
		SessionSlot: SessionSlot{
			Slot:                   binary.LittleEndian.Uint16(src[16:18]),
			AuthorityClass:         replication.CommandAuthorityClass(src[18]),
			ClientEpoch:            binary.LittleEndian.Uint64(src[52:60]),
			ClientSequence:         binary.LittleEndian.Uint64(src[60:68]),
			AppliedSequence:        binary.LittleEndian.Uint64(src[68:76]),
			ResultCode:             binary.LittleEndian.Uint32(src[140:144]),
			ReplicaSetVersion:      binary.LittleEndian.Uint64(src[144:152]),
			ActivePolicyGeneration: binary.LittleEndian.Uint64(src[152:160]),
			ProtectionEpoch:        binary.LittleEndian.Uint64(src[160:168]),
			RoutingVersion:         binary.LittleEndian.Uint64(src[168:176]),
			RouteGeneration:        binary.LittleEndian.Uint64(src[176:184]),
			AffectedRows:           int64(binary.LittleEndian.Uint64(src[184:192])),
		},
		raw: src[:len(src):len(src)],
	}
	copy(view.SessionDigest[:], src[20:52])
	copy(view.Fingerprint[:], src[76:108])
	copy(view.LogicalCommandDigest[:], src[108:140])
	if err := validateSessionSlot(view.SessionSlot); err != nil {
		return SessionSlotView{}, err
	}
	return view, nil
}

func validateSessionSlot(slot SessionSlot) error {
	if slot.Slot >= MaxSessionRetryWindow ||
		slot.SessionDigest == ([sha256.Size]byte{}) || slot.ClientEpoch == 0 ||
		slot.ClientSequence == 0 || slot.AppliedSequence < 2 ||
		slot.Fingerprint == (replication.Digest{}) ||
		slot.LogicalCommandDigest == ([sha256.Size]byte{}) ||
		!isSessionResultCode(slot.ResultCode) ||
		slot.ReplicaSetVersion == 0 || slot.ActivePolicyGeneration == 0 ||
		slot.ProtectionEpoch == 0 || slot.RoutingVersion == 0 ||
		slot.RouteGeneration == 0 ||
		slot.AffectedRows < 0 || slot.AffectedRows > MaxMutationAffectedRows ||
		slot.ResultCode != ResultApplied && slot.AffectedRows != 0 ||
		!validSessionAuthorityClass(slot.AuthorityClass) ||
		(slot.ClientSequence == 1) != (slot.ResultCode == ResultSessionOpened) ||
		slot.ResultCode == ResultSessionOpened && slot.AppliedSequence != slot.ClientEpoch ||
		slot.ResultCode != ResultSessionOpened && slot.AppliedSequence <= slot.ClientEpoch {
		return fmt.Errorf("%w: invalid session slot semantics", ErrSessionCorrupt)
	}
	return nil
}

func validSessionAuthorityClass(class replication.CommandAuthorityClass) bool {
	return replication.IsDataAuthority(class) ||
		class == replication.CommandAuthorityTopology ||
		replication.IsScopedSessionAuthority(class)
}
