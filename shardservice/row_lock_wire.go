package shardservice

import (
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
)

// RowLockOwnerID uniquely identifies one transaction holding distributed row
// locks on a shard leader. It uses the same 16-byte canonical identity as
// distributedtxn.ID and replication.ID128. The all-zero value represents a
// non-transactional autocommit writer on the proposal write gate.
type RowLockOwnerID [16]byte

// RowLockAction selects the row-lock RPC operation.
type RowLockAction uint8

const (
	RowLockActionInvalid RowLockAction = iota
	RowLockActionAcquire
	RowLockActionRelease
	RowLockActionRenew
	RowLockActionVerify
)

func (a RowLockAction) valid() bool {
	return a >= RowLockActionAcquire && a <= RowLockActionVerify
}

// RowLockStrength identifies PostgreSQL row-level locking strength.
type RowLockStrength uint8

const (
	RowLockStrengthNone RowLockStrength = iota
	RowLockStrengthKeyShare
	RowLockStrengthShare
	RowLockStrengthNoKeyUpdate
	RowLockStrengthUpdate
)

func (s RowLockStrength) valid() bool {
	return s >= RowLockStrengthKeyShare && s <= RowLockStrengthUpdate
}

func (s RowLockStrength) isExclusive() bool {
	return s == RowLockStrengthUpdate || s == RowLockStrengthNoKeyUpdate
}

// conflictsWith reports whether a lock of strength s held by one owner
// blocks another owner from taking requested, per PostgreSQL's
// "Conflicting Row-Level Locks" table.
func (s RowLockStrength) conflictsWith(requested RowLockStrength) bool {
	return rowLockConflictTable[s&7]&(1<<(requested&7)) != 0
}

// rowLockConflictTable[held] has bit m set when held conflicts with strength m.
var rowLockConflictTable = [8]uint8{
	RowLockStrengthKeyShare:    1 << RowLockStrengthUpdate,
	RowLockStrengthShare:       1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
	RowLockStrengthNoKeyUpdate: 1<<RowLockStrengthShare | 1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
	RowLockStrengthUpdate:      1<<RowLockStrengthKeyShare | 1<<RowLockStrengthShare | 1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
}

// RowLockWaitMode controls conflict behavior during RowLockActionAcquire.
type RowLockWaitMode uint8

const (
	RowLockWaitBlock RowLockWaitMode = iota
	RowLockWaitNoWait
	RowLockWaitSkipLocked
)

func (w RowLockWaitMode) valid() bool {
	return w <= RowLockWaitSkipLocked
}

const (
	// MaxReplicatedRowLockKeys bounds the number of keys in a single Op-18 RPC.
	MaxReplicatedRowLockKeys = 1024

	// replicatedRowLockWireVersion is the single canonical payload version byte.
	replicatedRowLockWireVersion = uint8(1)
	rowLockFlagHasPriorLocks     = uint8(1 << 0)
	rowLockResultFlagOwnerActive = uint8(1 << 0)

	rowLockRequestHeaderBytes = 1 + 1 + 1 + 1 + 1 + 16 + 8 + 8 + 4 + 4 + 2 // 47 bytes
	rowLockResultHeaderBytes  = 1 + 8 + 2 + 2 + 2                          // 15 bytes

	// MaxReplicatedRowLockRequestBytes is the exact maximum wire size of an
	// encoded ReplicatedRowLockRequest payload.
	MaxReplicatedRowLockRequestBytes = rowLockRequestHeaderBytes +
		MaxReplicatedRowLockKeys*(2+2+replication.MaxMutationKeyBytes)

	// MaxReplicatedRowLockResultBytes is the exact maximum wire size of an
	// encoded ReplicatedRowLockResultValue payload.
	MaxReplicatedRowLockResultBytes = rowLockResultHeaderBytes + (MaxReplicatedRowLockKeys+7)/8
)

// ReplicatedRowLockKey identifies one physical row in a replicated shard group.
type ReplicatedRowLockKey struct {
	Relation replication.RelationID
	Key      []byte
}

// ReplicatedRowLockRequest is the canonical wire payload for ReplicatedRowLock (Op-18).
type ReplicatedRowLockRequest struct {
	Action  RowLockAction
	OwnerID RowLockOwnerID
	OwnerTS uint64
	// OwnerTag is an opaque 8-byte tag the owner's gateway attaches to its
	// locks. A refusal names the blocking holder with its tag, so the
	// holder's own gateway can recognize a transaction of its own and settle
	// it inline (an idle-expired holder) without any reverse lookup.
	OwnerTag      uint64
	Strength      RowLockStrength
	WaitMode      RowLockWaitMode
	HasPriorLocks bool
	LeaseTTLMs    uint32
	WaitTimeoutMs uint32
	Keys          []ReplicatedRowLockKey
}

// ReplicatedRowLockResultValue is the canonical wire payload for ReplicatedRowLockResult (Kind-19).
type ReplicatedRowLockResultValue struct {
	OwnerActive    bool
	Term           uint64
	KeyCount       uint16
	AcquiredCount  uint16
	AcquiredBitmap []byte
}

// Acquired reports whether request key index i was acquired (Acquire/SKIP LOCKED)
// or verified held (Verify).
func (v ReplicatedRowLockResultValue) Acquired(i int) bool {
	if i < 0 || i >= int(v.KeyCount) {
		return false
	}
	byteIdx := i >> 3
	if byteIdx >= len(v.AcquiredBitmap) {
		return false
	}
	return (v.AcquiredBitmap[byteIdx] & (1 << uint(i&7))) != 0
}

// ValidateReplicatedRowLockRequest validates req against the closed Op-18 grammar.
func ValidateReplicatedRowLockRequest(req ReplicatedRowLockRequest) error {
	if !req.Action.valid() || req.OwnerID == (RowLockOwnerID{}) {
		return ErrRowLockInvalid
	}
	if len(req.Keys) > MaxReplicatedRowLockKeys {
		return ErrRowLockInvalid
	}
	switch req.Action {
	case RowLockActionAcquire:
		if !req.Strength.valid() || !req.WaitMode.valid() || len(req.Keys) == 0 {
			return ErrRowLockInvalid
		}
	case RowLockActionRelease, RowLockActionRenew, RowLockActionVerify:
		if req.Strength != RowLockStrengthNone || req.WaitMode != RowLockWaitBlock || req.WaitTimeoutMs != 0 {
			return ErrRowLockInvalid
		}
		if req.Action == RowLockActionRenew && len(req.Keys) != 0 {
			return ErrRowLockInvalid
		}
	}
	for i := range req.Keys {
		k := req.Keys[i]
		if k.Relation == 0 || k.Relation > replication.MaxRelationID ||
			len(k.Key) == 0 || len(k.Key) > replication.MaxMutationKeyBytes {
			return ErrRowLockInvalid
		}
	}
	return nil
}

// AppendReplicatedRowLockRequest encodes req into dst in canonical binary form.
func AppendReplicatedRowLockRequest(dst []byte, req ReplicatedRowLockRequest) ([]byte, error) {
	if err := ValidateReplicatedRowLockRequest(req); err != nil {
		return nil, err
	}
	size := rowLockRequestHeaderBytes
	for i := range req.Keys {
		size += 4 + len(req.Keys[i].Key)
	}
	if size > MaxReplicatedRowLockRequestBytes {
		return nil, ErrRowLockInvalid
	}
	dst = slices.Grow(dst, size)
	flags := uint8(0)
	if req.HasPriorLocks {
		flags |= rowLockFlagHasPriorLocks
	}
	dst = append(dst,
		replicatedRowLockWireVersion,
		uint8(req.Action),
		flags,
		uint8(req.Strength),
		uint8(req.WaitMode),
	)
	dst = append(dst, req.OwnerID[:]...)
	dst = binary.BigEndian.AppendUint64(dst, req.OwnerTS)
	dst = binary.BigEndian.AppendUint64(dst, req.OwnerTag)
	dst = binary.BigEndian.AppendUint32(dst, req.LeaseTTLMs)
	dst = binary.BigEndian.AppendUint32(dst, req.WaitTimeoutMs)
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(req.Keys)))
	for i := range req.Keys {
		dst = binary.BigEndian.AppendUint16(dst, uint16(req.Keys[i].Relation))
		dst = binary.BigEndian.AppendUint16(dst, uint16(len(req.Keys[i].Key)))
		dst = append(dst, req.Keys[i].Key...)
	}
	return dst, nil
}

// OpenReplicatedRowLockRequest decodes and validates one canonical Op-18 payload.
// Key byte slices alias src and are capacity-clamped.
func OpenReplicatedRowLockRequest(src []byte) (ReplicatedRowLockRequest, error) {
	return OpenReplicatedRowLockRequestInto(src, nil)
}

// OpenReplicatedRowLockRequestInto decodes src using keyBuf as optional backing
// storage for Keys to avoid slice allocations on hot paths.
func OpenReplicatedRowLockRequestInto(src []byte, keyBuf []ReplicatedRowLockKey) (ReplicatedRowLockRequest, error) {
	if len(src) < rowLockRequestHeaderBytes || len(src) > MaxReplicatedRowLockRequestBytes {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	if src[0] != replicatedRowLockWireVersion {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	flags := src[2]
	if flags&^rowLockFlagHasPriorLocks != 0 {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	var req ReplicatedRowLockRequest
	req.Action = RowLockAction(src[1])
	req.HasPriorLocks = flags&rowLockFlagHasPriorLocks != 0
	req.Strength = RowLockStrength(src[3])
	req.WaitMode = RowLockWaitMode(src[4])
	copy(req.OwnerID[:], src[5:21])
	req.OwnerTS = binary.BigEndian.Uint64(src[21:29])
	req.OwnerTag = binary.BigEndian.Uint64(src[29:37])
	req.LeaseTTLMs = binary.BigEndian.Uint32(src[37:41])
	req.WaitTimeoutMs = binary.BigEndian.Uint32(src[41:45])
	keyCount := int(binary.BigEndian.Uint16(src[45:47]))
	if keyCount > MaxReplicatedRowLockKeys {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	off := rowLockRequestHeaderBytes
	if keyCount > 0 {
		if cap(keyBuf) >= keyCount {
			req.Keys = keyBuf[:keyCount]
		} else {
			req.Keys = make([]ReplicatedRowLockKey, keyCount)
		}
		for i := 0; i < keyCount; i++ {
			if len(src)-off < 4 {
				return ReplicatedRowLockRequest{}, ErrRowLockInvalid
			}
			rel := replication.RelationID(binary.BigEndian.Uint16(src[off : off+2]))
			klen := int(binary.BigEndian.Uint16(src[off+2 : off+4]))
			off += 4
			if klen == 0 || klen > replication.MaxMutationKeyBytes || len(src)-off < klen {
				return ReplicatedRowLockRequest{}, ErrRowLockInvalid
			}
			req.Keys[i] = ReplicatedRowLockKey{
				Relation: rel,
				Key:      src[off : off+klen : off+klen],
			}
			off += klen
		}
	}
	if off != len(src) {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	if err := ValidateReplicatedRowLockRequest(req); err != nil {
		return ReplicatedRowLockRequest{}, err
	}
	return req, nil
}

// AppendReplicatedRowLockResultValue encodes v into dst.
func AppendReplicatedRowLockResultValue(dst []byte, v ReplicatedRowLockResultValue) ([]byte, error) {
	if v.KeyCount > MaxReplicatedRowLockKeys || v.AcquiredCount > v.KeyCount {
		return nil, ErrRowLockInvalid
	}
	wantBitmapLen := (int(v.KeyCount) + 7) / 8
	if len(v.AcquiredBitmap) != 0 && len(v.AcquiredBitmap) != wantBitmapLen {
		return nil, ErrRowLockInvalid
	}
	bitmapLen := len(v.AcquiredBitmap)
	dst = slices.Grow(dst, rowLockResultHeaderBytes+bitmapLen)
	flags := uint8(0)
	if v.OwnerActive {
		flags |= rowLockResultFlagOwnerActive
	}
	dst = append(dst, flags)
	dst = binary.BigEndian.AppendUint64(dst, v.Term)
	dst = binary.BigEndian.AppendUint16(dst, v.KeyCount)
	dst = binary.BigEndian.AppendUint16(dst, v.AcquiredCount)
	dst = binary.BigEndian.AppendUint16(dst, uint16(bitmapLen))
	dst = append(dst, v.AcquiredBitmap...)
	return dst, nil
}

// OpenReplicatedRowLockResultValue decodes and validates one Kind-19 payload.
func OpenReplicatedRowLockResultValue(src []byte) (ReplicatedRowLockResultValue, error) {
	if len(src) < rowLockResultHeaderBytes || len(src) > MaxReplicatedRowLockResultBytes {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	flags := src[0]
	if flags&^rowLockResultFlagOwnerActive != 0 {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	term := binary.BigEndian.Uint64(src[1:9])
	keyCount := binary.BigEndian.Uint16(src[9:11])
	acquiredCount := binary.BigEndian.Uint16(src[11:13])
	bitmapLen := int(binary.BigEndian.Uint16(src[13:15]))
	if term == 0 || keyCount > MaxReplicatedRowLockKeys || acquiredCount > keyCount {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	wantBitmapLen := (int(keyCount) + 7) / 8
	if bitmapLen != 0 && bitmapLen != wantBitmapLen {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if len(src) != rowLockResultHeaderBytes+bitmapLen {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	var bitmap []byte
	if bitmapLen > 0 {
		bitmap = src[rowLockResultHeaderBytes : rowLockResultHeaderBytes+bitmapLen : rowLockResultHeaderBytes+bitmapLen]
	}
	return ReplicatedRowLockResultValue{
		OwnerActive:    flags&rowLockResultFlagOwnerActive != 0,
		Term:           term,
		KeyCount:       keyCount,
		AcquiredCount:  acquiredCount,
		AcquiredBitmap: bitmap,
	}, nil
}

func validReplicatedRowLockResultValue(src []byte) bool {
	_, err := OpenReplicatedRowLockResultValue(src)
	return err == nil
}
