package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// TransactionCoordinatorPayloadView is one borrowed inline VTC1 or segmented
// VTCM coordinator creation payload.
type TransactionCoordinatorPayloadView struct {
	ID      distributedtxn.ID
	Kind    distributedtxn.ReplicatedPayloadKind
	Digest  distributedtxn.Digest
	Payload []byte
	raw     []byte
}

func (view TransactionCoordinatorPayloadView) Bytes() []byte {
	return view.raw[:len(view.raw):len(view.raw)]
}

func (view TransactionCoordinatorPayloadView) StorageKey() ([transactionPayloadStorageKeyBytes]byte, error) {
	return TransactionCoordinatorPayloadStorageKey(view.ID)
}

func AppendTransactionCoordinatorPayload(
	dst []byte,
	id distributedtxn.ID,
	kind distributedtxn.ReplicatedPayloadKind,
	payload []byte,
) ([]byte, error) {
	if !transactionCoordinatorPayloadValid(id, kind, payload) {
		return dst, ErrTransactionStateCorrupt
	}
	total := transactionPayloadHeaderBytes + len(payload) + recordChecksumLen
	if byteSlicesOverlap(writableAppendRegion(dst, total), payload) {
		return dst, ErrCodecAlias
	}
	start := len(dst)
	dst = appendZeroBytes(dst, total)
	frame := dst[start:]
	copy(frame[0:8], transactionPayloadMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], transactionCodecSentinel)
	frame[10] = byte(kind)
	binary.LittleEndian.PutUint16(frame[12:14], transactionPayloadHeaderBytes)
	binary.LittleEndian.PutUint32(frame[16:20], uint32(total))
	binary.LittleEndian.PutUint32(frame[20:24], uint32(len(payload)))
	copy(frame[24:40], id[:])
	digest := sha256.Sum256(payload)
	copy(frame[40:72], digest[:])
	copy(frame[transactionPayloadHeaderBytes:], payload)
	sealRecord(frame, transactionPayloadChecksumDomain)
	return dst, nil
}

func OpenTransactionCoordinatorPayload(src []byte) (TransactionCoordinatorPayloadView, error) {
	if len(src) < transactionPayloadHeaderBytes+1+recordChecksumLen ||
		len(src) > MaxTransactionCoordinatorPayloadRecordBytes ||
		!bytes.Equal(src[0:8], transactionPayloadMagic[:]) ||
		binary.LittleEndian.Uint16(src[8:10]) != transactionCodecSentinel || src[11] != 0 ||
		binary.LittleEndian.Uint16(src[12:14]) != transactionPayloadHeaderBytes ||
		binary.LittleEndian.Uint16(src[14:16]) != 0 ||
		binary.LittleEndian.Uint32(src[16:20]) != uint32(len(src)) ||
		!allZero(src[72:transactionPayloadHeaderBytes]) ||
		!verifyRecord(src, transactionPayloadChecksumDomain) {
		return TransactionCoordinatorPayloadView{}, ErrTransactionStateCorrupt
	}
	payloadBytes64 := uint64(binary.LittleEndian.Uint32(src[20:24]))
	if payloadBytes64 > maxTransactionCoordinatorPayloadBytes ||
		uint64(transactionPayloadHeaderBytes+recordChecksumLen)+payloadBytes64 != uint64(len(src)) {
		return TransactionCoordinatorPayloadView{}, ErrTransactionStateCorrupt
	}
	payloadBytes := int(payloadBytes64)
	view := TransactionCoordinatorPayloadView{raw: src[:len(src):len(src)]}
	view.Kind = distributedtxn.ReplicatedPayloadKind(src[10])
	copy(view.ID[:], src[24:40])
	copy(view.Digest[:], src[40:72])
	end := transactionPayloadHeaderBytes + payloadBytes
	view.Payload = src[transactionPayloadHeaderBytes:end:end]
	if distributedtxn.Digest(sha256.Sum256(view.Payload)) != view.Digest ||
		!transactionCoordinatorPayloadValid(view.ID, view.Kind, view.Payload) {
		return TransactionCoordinatorPayloadView{}, ErrTransactionStateCorrupt
	}
	return view, nil
}

type TransactionManifestPageView struct {
	ID          distributedtxn.ID
	Index       uint32
	FirstTarget uint64
	TargetCount uint32
	Digest      distributedtxn.Digest
	Raw         []byte
	raw         []byte
}

func (view TransactionManifestPageView) Bytes() []byte {
	return view.raw[:len(view.raw):len(view.raw)]
}

func (view TransactionManifestPageView) StorageKey() ([transactionManifestKeyBytes]byte, error) {
	return TransactionManifestPageStorageKey(view.ID, view.Index)
}

func AppendTransactionManifestPage(
	dst []byte,
	id distributedtxn.ID,
	segment distributedtxn.ManifestSegment,
) ([]byte, error) {
	if id.IsZero() || segment.TargetCount == 0 || len(segment.Raw) == 0 ||
		len(segment.Raw) > distributedtxn.ManifestSegmentBytes {
		return dst, ErrTransactionStateCorrupt
	}
	meta, ok := openTransactionManifestSegmentMeta(segment.Raw)
	if !ok || meta.Index != segment.Index || meta.FirstTarget != segment.FirstTarget ||
		meta.TargetCount != segment.TargetCount || meta.Digest != segment.Digest {
		return dst, ErrTransactionStateCorrupt
	}
	total := transactionManifestHeaderBytes + len(segment.Raw) + recordChecksumLen
	if byteSlicesOverlap(writableAppendRegion(dst, total), segment.Raw) {
		return dst, ErrCodecAlias
	}
	var frame []byte
	dst, frame = initRecordFrame(dst, total, transactionManifestMagic, transactionCodecSentinel, transactionManifestHeaderBytes)
	binary.LittleEndian.PutUint32(frame[16:20], uint32(len(segment.Raw)))
	binary.LittleEndian.PutUint32(frame[20:24], segment.Index)
	binary.LittleEndian.PutUint64(frame[24:32], segment.FirstTarget)
	binary.LittleEndian.PutUint32(frame[32:36], segment.TargetCount)
	copy(frame[40:56], id[:])
	copy(frame[56:88], segment.Digest[:])
	copy(frame[transactionManifestHeaderBytes:], segment.Raw)
	sealRecord(frame, transactionManifestChecksumDomain)
	return dst, nil
}

// Reopen and artifact verification each own one page of reusable decode
// storage. Allocate it only if the image contains a manifest page.
type transactionManifestScratch struct {
	targets    []distributedtxn.TransactionTargetRef
	identities []byte
}

func (s *transactionManifestScratch) prepare() {
	if s.targets == nil {
		s.targets = make([]distributedtxn.TransactionTargetRef, distributedtxn.MaxManifestPageTargets)
		s.identities = make([]byte, distributedtxn.MaxManifestPageTargets*distributedtxn.MaxShardIdentityBytes*2)
	}
}

// OpenTransactionManifestPageInto validates both the storage row and the
// nested canonical VTM1 page using caller-owned decode arenas.
func OpenTransactionManifestPageInto(
	src []byte,
	targetScratch []distributedtxn.TransactionTargetRef, identityScratch []byte,
) (TransactionManifestPageView, error) {
	if !validRecordEnvelope(src, transactionManifestHeaderBytes+1+recordChecksumLen, MaxTransactionManifestPageRecordBytes,
		transactionManifestMagic, transactionCodecSentinel, transactionManifestHeaderBytes, transactionManifestChecksumDomain) ||
		binary.LittleEndian.Uint32(src[36:40]) != 0 ||
		!allZero(src[88:transactionManifestHeaderBytes]) {
		return TransactionManifestPageView{}, ErrTransactionStateCorrupt
	}
	rawBytes64 := uint64(binary.LittleEndian.Uint32(src[16:20]))
	if rawBytes64 > distributedtxn.ManifestSegmentBytes ||
		uint64(transactionManifestHeaderBytes+recordChecksumLen)+rawBytes64 != uint64(len(src)) {
		return TransactionManifestPageView{}, ErrTransactionStateCorrupt
	}
	rawBytes := int(rawBytes64)
	view := TransactionManifestPageView{raw: src[:len(src):len(src)]}
	view.Index = binary.LittleEndian.Uint32(src[20:24])
	view.FirstTarget = binary.LittleEndian.Uint64(src[24:32])
	view.TargetCount = binary.LittleEndian.Uint32(src[32:36])
	copy(view.ID[:], src[40:56])
	copy(view.Digest[:], src[56:88])
	end := transactionManifestHeaderBytes + rawBytes
	view.Raw = src[transactionManifestHeaderBytes:end:end]
	page, err := distributedtxn.OpenManifestSegment(view.Raw, targetScratch, identityScratch)
	if err != nil || view.ID.IsZero() || page.Segment.Index != view.Index ||
		page.Segment.FirstTarget != view.FirstTarget ||
		page.Segment.TargetCount != view.TargetCount ||
		page.Segment.Digest != view.Digest {
		return TransactionManifestPageView{}, ErrTransactionStateCorrupt
	}
	return view, nil
}

type TransactionIntentView struct {
	ID       distributedtxn.ID
	Relation replication.RelationID
	KeyHash  [sha256.Size]byte
	RawKey   []byte
	raw      []byte
}

func (view TransactionIntentView) Bytes() []byte {
	return view.raw[:len(view.raw):len(view.raw)]
}

func (view TransactionIntentView) StorageKey() ([]byte, error) {
	return TransactionIntentStorageKey(view.Relation, view.RawKey)
}

func (view TransactionIntentView) MatchesKey(
	relation replication.RelationID,
	rawKey []byte,
) bool {
	return view.Relation == relation && len(rawKey) == len(view.RawKey) &&
		sha256.Sum256(rawKey) == view.KeyHash && bytes.Equal(rawKey, view.RawKey)
}

func AppendTransactionIntent(
	dst []byte,
	id distributedtxn.ID,
	relation replication.RelationID,
	rawKey []byte,
) ([]byte, error) {
	if id.IsZero() || !transactionRelationValid(relation) || len(rawKey) == 0 ||
		len(rawKey) > replication.MaxMutationKeyBytes {
		return dst, ErrTransactionStateCorrupt
	}
	total := transactionIntentHeaderBytes + len(rawKey) + recordChecksumLen
	if byteSlicesOverlap(writableAppendRegion(dst, total), rawKey) {
		return dst, ErrCodecAlias
	}
	var frame []byte
	dst, frame = initRecordFrame(dst, total, transactionIntentMagic, transactionCodecSentinel, transactionIntentHeaderBytes)
	binary.LittleEndian.PutUint16(frame[16:18], uint16(relation))
	binary.LittleEndian.PutUint16(frame[18:20], uint16(len(rawKey)))
	copy(frame[24:40], id[:])
	digest := sha256.Sum256(rawKey)
	copy(frame[40:72], digest[:])
	copy(frame[transactionIntentHeaderBytes:], rawKey)
	sealRecord(frame, transactionIntentChecksumDomain)
	return dst, nil
}

func OpenTransactionIntent(src []byte) (TransactionIntentView, error) {
	if !validRecordEnvelope(src, transactionIntentHeaderBytes+1+recordChecksumLen, MaxTransactionIntentRecordBytes,
		transactionIntentMagic, transactionCodecSentinel, transactionIntentHeaderBytes, transactionIntentChecksumDomain) ||
		binary.LittleEndian.Uint32(src[20:24]) != 0 ||
		!allZero(src[72:transactionIntentHeaderBytes]) {
		return TransactionIntentView{}, ErrTransactionStateCorrupt
	}
	keyBytes := int(binary.LittleEndian.Uint16(src[18:20]))
	if transactionIntentHeaderBytes+keyBytes+recordChecksumLen != len(src) {
		return TransactionIntentView{}, ErrTransactionStateCorrupt
	}
	view := TransactionIntentView{raw: src[:len(src):len(src)]}
	view.Relation = replication.RelationID(binary.LittleEndian.Uint16(src[16:18]))
	copy(view.ID[:], src[24:40])
	copy(view.KeyHash[:], src[40:72])
	end := transactionIntentHeaderBytes + keyBytes
	view.RawKey = src[transactionIntentHeaderBytes:end:end]
	if view.ID.IsZero() || !transactionRelationValid(view.Relation) ||
		keyBytes == 0 || keyBytes > replication.MaxMutationKeyBytes ||
		sha256.Sum256(view.RawKey) != view.KeyHash {
		return TransactionIntentView{}, ErrTransactionStateCorrupt
	}
	return view, nil
}

// OpenTransactionIntentForKey turns the collision check into one mandatory
// operation for lookup callers: both SHA-256 and the retained raw key must
// match the requested relation/key pair.
func OpenTransactionIntentForKey(
	src []byte,
	relation replication.RelationID,
	rawKey []byte,
) (TransactionIntentView, error) {
	view, err := OpenTransactionIntent(src)
	if err != nil || !view.MatchesKey(relation, rawKey) {
		return TransactionIntentView{}, ErrTransactionStateCorrupt
	}
	return view, nil
}
