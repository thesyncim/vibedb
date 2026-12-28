package shardservice

import (
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rowlock"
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

// RowLockStrength and RowLockWaitMode are the shared lock modes exposed to gateways.
type RowLockStrength = rowlock.Strength
type RowLockWaitMode = rowlock.WaitMode

const (
	RowLockStrengthKeyShare    = rowlock.KeyShare
	RowLockStrengthShare       = rowlock.Share
	RowLockStrengthNoKeyUpdate = rowlock.NoKeyUpdate
	RowLockStrengthUpdate      = rowlock.Update

	RowLockWaitBlock      = rowlock.Block
	RowLockWaitNoWait     = rowlock.NoWait
	RowLockWaitSkipLocked = rowlock.SkipLocked
)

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
	return rowlock.Acquired(v.AcquiredBitmap, int(v.KeyCount), i)
}

func (req *ReplicatedRowLockRequest) validHeader(keys int) bool {
	if req.OwnerID == (RowLockOwnerID{}) || keys > MaxReplicatedRowLockKeys {
		return false
	}
	switch req.Action {
	case RowLockActionAcquire:
		return req.Strength.Valid() && req.WaitMode.Valid() && keys != 0
	case RowLockActionRelease, RowLockActionRenew, RowLockActionVerify:
		return req.Strength == rowlock.None && req.WaitMode == RowLockWaitBlock &&
			req.WaitTimeoutMs == 0 && (req.Action != RowLockActionRenew || keys == 0)
	default:
		return false
	}
}

func validRowLockKey(rel replication.RelationID, size int) bool {
	return rel != 0 && rel <= replication.MaxRelationID && size > 0 && size <= replication.MaxMutationKeyBytes
}

// validatedSize checks the Op-18 grammar and counts the bytes in one pass.
// The key count and per-key limits bound the sum by MaxReplicatedRowLockRequestBytes.
func (req *ReplicatedRowLockRequest) validatedSize() (int, error) {
	if !req.validHeader(len(req.Keys)) {
		return 0, ErrRowLockInvalid
	}
	size := rowLockRequestHeaderBytes
	for i := range req.Keys {
		k := &req.Keys[i]
		if !validRowLockKey(k.Relation, len(k.Key)) {
			return 0, ErrRowLockInvalid
		}
		size += 4 + len(k.Key)
	}
	return size, nil
}

// AppendReplicatedRowLockRequest encodes req into dst in canonical binary form.
func AppendReplicatedRowLockRequest(dst []byte, req ReplicatedRowLockRequest) ([]byte, error) {
	size, err := req.validatedSize()
	if err != nil {
		return nil, err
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
	return openRowLockRequest(src, nil, true)
}

// OpenReplicatedRowLockRequestInto decodes src using keyBuf as optional backing
// storage for Keys to avoid slice allocations on hot paths.
func OpenReplicatedRowLockRequestInto(src []byte, keyBuf []ReplicatedRowLockKey) (ReplicatedRowLockRequest, error) {
	return openRowLockRequest(src, keyBuf, true)
}

// Admission checks every key without allocating a slice of key descriptors.
// Execution retains capacity-clamped views of the same bytes.
func openRowLockRequest(src []byte, keyBuf []ReplicatedRowLockKey, keepKeys bool) (ReplicatedRowLockRequest, error) {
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
	off := rowLockRequestHeaderBytes
	if !req.validHeader(keyCount) || keyCount > (len(src)-off)/5 {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	if keepKeys && keyCount > 0 {
		if cap(keyBuf) >= keyCount {
			req.Keys = keyBuf[:keyCount]
		} else {
			req.Keys = make([]ReplicatedRowLockKey, keyCount)
		}
	}
	for i := range keyCount {
		if len(src)-off < 4 {
			return ReplicatedRowLockRequest{}, ErrRowLockInvalid
		}
		rel := replication.RelationID(binary.BigEndian.Uint16(src[off : off+2]))
		klen := int(binary.BigEndian.Uint16(src[off+2 : off+4]))
		off += 4
		if !validRowLockKey(rel, klen) || len(src)-off < klen {
			return ReplicatedRowLockRequest{}, ErrRowLockInvalid
		}
		if keepKeys {
			req.Keys[i] = ReplicatedRowLockKey{
				Relation: rel,
				Key:      src[off : off+klen : off+klen],
			}
		}
		off += klen
	}
	if off != len(src) {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	return req, nil
}

func validRowLockCounts(keys, acquired uint16, bitmapLen int) bool {
	return keys <= MaxReplicatedRowLockKeys && acquired <= keys &&
		(bitmapLen == 0 || bitmapLen == rowlock.BitmapBytes(int(keys)))
}

// AppendReplicatedRowLockResultValue encodes v into dst.
func AppendReplicatedRowLockResultValue(dst []byte, v ReplicatedRowLockResultValue) ([]byte, error) {
	bitmapLen := len(v.AcquiredBitmap)
	if !validRowLockCounts(v.KeyCount, v.AcquiredCount, bitmapLen) {
		return nil, ErrRowLockInvalid
	}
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
	if term == 0 || !validRowLockCounts(keyCount, acquiredCount, bitmapLen) {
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
