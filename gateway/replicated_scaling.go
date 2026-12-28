package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	vibejson "github.com/thesyncim/vibejson"
)

func allZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

const (
	maxScalingNodeRecordBytes      = 32 << 10
	maxScalingNodeDirectoryBytes   = 256 << 10
	maxScalingIntentRecordBytes    = 128 << 10
	maxScalingIntentDirectoryBytes = 64 << 10
	maxEnrollmentRecordBytes       = 128 << 10
	maxEnrollmentDirectoryBytes    = 256 << 10
	maxScalingTerminalHistoryBytes = 128 << 10
	maxEnrollmentHistoryBytes      = replication.MaxMutationValueBytes
	maxScalingTerminalHistory      = MaxScalingIntents
	maxEnrollmentHistory           = 1024
	scalingNodeIdentifierBytes     = len("node/") + 32 + 1 + 16
	scalingIntentIdentifierBytes   = len("scale/") + 64
	enrollmentIdentifierBytes      = len("enroll/") + 64
)

var (
	scalingNodeDirectoryDocumentID   = [...]byte{'n', 'o', 'd', 'e', '/', 'd', 'i', 'r', 'e', 'c', 't', 'o', 'r', 'y'}
	scalingIntentDirectoryDocumentID = [...]byte{'s', 'c', 'a', 'l', 'e', '/', 'd', 'i', 'r', 'e', 'c', 't', 'o', 'r', 'y'}
	enrollmentDirectoryDocumentID    = [...]byte{'e', 'n', 'r', 'o', 'l', 'l', '/', 'd', 'i', 'r', 'e', 'c', 't', 'o', 'r', 'y'}
	scalingHistoryDocumentID         = [...]byte{'s', 'c', 'a', 'l', 'e', '/', 'h', 'i', 's', 't', 'o', 'r', 'y'}
	enrollmentHistoryDocumentID      = [...]byte{'e', 'n', 'r', 'o', 'l', 'l', '/', 'h', 'i', 's', 't', 'o', 'r', 'y'}
	scalingNodeDirectoryKey          = fixedControlPlaneKey(scalingNodeDirectoryDocumentID[:])
	scalingIntentDirectoryKey        = fixedControlPlaneKey(scalingIntentDirectoryDocumentID[:])
	enrollmentDirectoryKey           = fixedControlPlaneKey(enrollmentDirectoryDocumentID[:])
	scalingHistoryKey                = fixedControlPlaneKey(scalingHistoryDocumentID[:])
	enrollmentHistoryKey             = fixedControlPlaneKey(enrollmentHistoryDocumentID[:])
)

var (
	ErrScalingNodeMissing      = errors.New("gateway: scaling node record is missing")
	ErrScalingIntentMissing    = errors.New("gateway: scaling intent is missing")
	ErrEnrollmentIntentMissing = errors.New("gateway: enrollment intent is missing")
)

type scalingNodeDirectoryEntry struct {
	NodeID      []byte `json:"node_id"`
	Incarnation uint64 `json:"incarnation"`
	Revision    uint64 `json:"revision"`
	Digest      []byte `json:"digest"`
}

type scalingNodeDirectory struct {
	Revision uint64                      `json:"revision"`
	Nodes    []scalingNodeDirectoryEntry `json:"nodes"`
}

type scalingIDDirectoryEntry struct {
	ID       []byte `json:"id"`
	Revision uint64 `json:"revision"`
	Digest   []byte `json:"digest"`
}

type scalingIDDirectory struct {
	Entries []scalingIDDirectoryEntry `json:"entries"`
}

func appendScalingNodeIdentifier(dst []byte, record NodeRecord) []byte {
	start := len(dst)
	dst = append(dst, "node/"...)
	for _, value := range record.NodeID {
		dst = append(dst, lowerHex[value>>4], lowerHex[value&0xf])
	}
	dst = append(dst, '/')
	// A node incarnation is rendered as fixed-width hexadecimal so the
	// ordered key has one spelling and preserves numeric order.
	for shift := uint(60); ; shift -= 4 {
		nibble := byte(record.Incarnation >> shift)
		dst = append(dst, lowerHex[nibble&0xf])
		if shift == 0 {
			break
		}
	}
	if len(dst)-start != scalingNodeIdentifierBytes {
		panic("gateway: invalid scaling node identifier")
	}
	return dst
}

func scalingNodeKey(node rafttransport.NodeID, incarnation uint64) []byte {
	var identifier [scalingNodeIdentifierBytes]byte
	record := NodeRecord{NodeID: node, Incarnation: incarnation}
	return fixedControlPlaneKey(appendScalingNodeIdentifier(identifier[:0], record))
}

func appendScalingIDIdentifier(dst []byte, prefix []byte, id [32]byte) []byte {
	dst = append(dst, prefix...)
	for _, value := range id {
		dst = append(dst, lowerHex[value>>4], lowerHex[value&0xf])
	}
	return dst
}

func scalingIntentKey(id [32]byte) []byte {
	var identifier [scalingIntentIdentifierBytes]byte
	return fixedControlPlaneKey(appendScalingIDIdentifier(identifier[:0], []byte("scale/"), id))
}

func enrollmentIntentKey(id [32]byte) []byte {
	var identifier [enrollmentIdentifierBytes]byte
	return fixedControlPlaneKey(appendScalingIDIdentifier(identifier[:0], []byte("enroll/"), id))
}

func appendScalingNodeRecord(dst []byte, record NodeRecord) ([]byte, error) {
	if !record.Valid() {
		return dst, ErrInvalidScalingMetadata
	}
	payload, err := vibejson.Marshal(&record)
	if err != nil {
		return dst, errors.Join(err, ErrInvalidScalingMetadata)
	}
	var identifier [scalingNodeIdentifierBytes]byte
	return appendControlPlaneDocument(dst, appendScalingNodeIdentifier(identifier[:0], record), payload, maxScalingNodeRecordBytes)
}

// CertifiedNodeReplacementDigest binds the immutable predecessor row, its
// completed decommission intent, and the successor's physical identity.  The
// successor replacement marker itself is excluded from the final row bytes so
// callers can calculate this digest before filling ProofDigest.
func CertifiedNodeReplacementDigest(
	predecessor NodeRecord, intent ScalingIntent, successor NodeRecord,
) (replication.Digest, error) {
	if !predecessor.Valid() || !intent.Valid() || intent.State != ScalingComplete ||
		successor.Replacement == nil {
		return replication.Digest{}, ErrScalingIdentity
	}
	withoutMarker := successor
	withoutMarker.Replacement = nil
	if !withoutMarker.Valid() {
		return replication.Digest{}, ErrScalingIdentity
	}
	predecessorBytes, err := appendScalingNodeRecord(nil, predecessor)
	if err != nil {
		return replication.Digest{}, err
	}
	intentBytes, err := appendScalingIntentRecord(nil, intent)
	if err != nil {
		return replication.Digest{}, err
	}
	successorBytes, err := appendScalingNodeRecord(nil, withoutMarker)
	if err != nil {
		return replication.Digest{}, err
	}
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/gateway/node-replacement/v1\x00"))
	var length [8]byte
	for _, raw := range [3][]byte{predecessorBytes, intentBytes, successorBytes} {
		binary.LittleEndian.PutUint64(length[:], uint64(len(raw)))
		_, _ = hash.Write(length[:])
		_, _ = hash.Write(raw)
	}
	var sumBuf [sha256.Size]byte
	hash.Sum(sumBuf[:0])
	return replication.Digest(sha256.Sum256(sumBuf[:])), nil
}

func openScalingNodeRecord(raw []byte, node rafttransport.NodeID, incarnation uint64) (NodeRecord, error) {
	if len(raw) == 0 || len(raw) > maxScalingNodeRecordBytes {
		return NodeRecord{}, ErrInvalidScalingMetadata
	}
	var expected [scalingNodeIdentifierBytes]byte
	identifier := appendScalingNodeIdentifier(expected[:0], NodeRecord{NodeID: node, Incarnation: incarnation})
	payload, err := openTypedControlPlaneDocument(raw, identifier, maxScalingNodeRecordBytes)
	if err != nil {
		return NodeRecord{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	var record NodeRecord
	if err = vibejson.Unmarshal(payload, &record); err != nil || record.NodeID != node ||
		record.Incarnation != incarnation || !record.Valid() {
		return NodeRecord{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	canonical, err := appendScalingNodeRecord(nil, record)
	if err != nil || !bytes.Equal(canonical, raw) {
		return NodeRecord{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	return record, nil
}

func appendScalingNodeDirectoryAt(dst []byte, entries []scalingNodeDirectoryEntry, revision uint64) ([]byte, error) {
	if len(entries) > MaxScalingNodes {
		return dst, ErrScalingMetadataBound
	}
	if revision == 0 {
		return dst, ErrInvalidScalingMetadata
	}
	for index, entry := range entries {
		if len(entry.NodeID) != len(rafttransport.NodeID{}) || entry.Incarnation == 0 ||
			allZeroBytes(entry.NodeID) || entry.Revision == 0 ||
			len(entry.Digest) != sha256.Size || allZeroBytes(entry.Digest) ||
			index != 0 && compareNodeDirectoryEntry(entries[index-1], entry) >= 0 {
			return dst, ErrInvalidScalingMetadata
		}
	}
	directory := scalingNodeDirectory{Revision: revision, Nodes: entries}
	payload, err := vibejson.Marshal(&directory)
	if err != nil {
		return dst, err
	}
	return appendControlPlaneDocument(dst, scalingNodeDirectoryDocumentID[:], payload, maxScalingNodeDirectoryBytes)
}

func compareNodeDirectoryEntry(left, right scalingNodeDirectoryEntry) int {
	if result := bytes.Compare(left.NodeID, right.NodeID); result != 0 {
		return result
	}
	if left.Incarnation < right.Incarnation {
		return -1
	}
	if left.Incarnation > right.Incarnation {
		return 1
	}
	return 0
}

func openScalingNodeDirectory(raw []byte) ([]scalingNodeDirectoryEntry, error) {
	if len(raw) == 0 || len(raw) > maxScalingNodeDirectoryBytes {
		return nil, ErrInvalidScalingMetadata
	}
	payload, err := openTypedControlPlaneDocument(raw, scalingNodeDirectoryDocumentID[:], maxScalingNodeDirectoryBytes)
	if err != nil {
		return nil, err
	}
	var directory scalingNodeDirectory
	if err = vibejson.Unmarshal(payload, &directory); err != nil || directory.Revision == 0 || len(directory.Nodes) > MaxScalingNodes {
		return nil, errors.Join(err, ErrInvalidScalingMetadata)
	}
	for index, entry := range directory.Nodes {
		if len(entry.NodeID) != len(rafttransport.NodeID{}) || entry.Incarnation == 0 || entry.Revision == 0 ||
			len(entry.Digest) != sha256.Size || allZeroBytes(entry.Digest) ||
			index != 0 && compareNodeDirectoryEntry(directory.Nodes[index-1], entry) >= 0 {
			return nil, ErrInvalidScalingMetadata
		}
	}
	canonical, err := appendScalingNodeDirectoryAt(nil, directory.Nodes, directory.Revision)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, errors.Join(err, ErrInvalidScalingMetadata)
	}
	return directory.Nodes, nil
}

func appendScalingIDDirectory(dst []byte, documentID []byte, entries []scalingIDDirectoryEntry, maximum int) ([]byte, error) {
	if len(entries) > MaxScalingIntents && bytes.Equal(documentID, scalingIntentDirectoryDocumentID[:]) ||
		len(entries) > MaxEnrollmentIntents && bytes.Equal(documentID, enrollmentDirectoryDocumentID[:]) {
		return dst, ErrScalingMetadataBound
	}
	for index, entry := range entries {
		if len(entry.ID) != sha256.Size || entry.Revision == 0 || len(entry.Digest) != sha256.Size ||
			allZeroBytes(entry.ID) || allZeroBytes(entry.Digest) ||
			index != 0 && bytes.Compare(entries[index-1].ID, entry.ID) >= 0 {
			return dst, ErrInvalidScalingMetadata
		}
	}
	directory := scalingIDDirectory{Entries: entries}
	payload, err := vibejson.Marshal(&directory)
	if err != nil {
		return dst, err
	}
	return appendControlPlaneDocument(dst, documentID, payload, maximum)
}

func openScalingIDDirectory(raw []byte, documentID []byte, maximum, maximumEntries int) ([]scalingIDDirectoryEntry, error) {
	if len(raw) == 0 || len(raw) > maximum {
		return nil, ErrInvalidScalingMetadata
	}
	payload, err := openTypedControlPlaneDocument(raw, documentID, maximum)
	if err != nil {
		return nil, err
	}
	var directory scalingIDDirectory
	if err = vibejson.Unmarshal(payload, &directory); err != nil || len(directory.Entries) > maximumEntries {
		return nil, errors.Join(err, ErrInvalidScalingMetadata)
	}
	for index, entry := range directory.Entries {
		if len(entry.ID) != sha256.Size || entry.Revision == 0 || len(entry.Digest) != sha256.Size ||
			allZeroBytes(entry.ID) || allZeroBytes(entry.Digest) ||
			index != 0 && bytes.Compare(directory.Entries[index-1].ID, entry.ID) >= 0 {
			return nil, ErrInvalidScalingMetadata
		}
	}
	canonical, err := appendScalingIDDirectory(nil, documentID, directory.Entries, maximum)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, errors.Join(err, ErrInvalidScalingMetadata)
	}
	return directory.Entries, nil
}

func appendScalingIntentRecord(dst []byte, intent ScalingIntent) ([]byte, error) {
	if !intent.Valid() {
		return dst, ErrInvalidScalingMetadata
	}
	payload, err := vibejson.Marshal(&intent)
	if err != nil {
		return dst, errors.Join(err, ErrInvalidScalingMetadata)
	}
	var identifier [scalingIntentIdentifierBytes]byte
	return appendControlPlaneDocument(dst, appendScalingIDIdentifier(identifier[:0], []byte("scale/"), intent.ID), payload, maxScalingIntentRecordBytes)
}

func openScalingIntentRecord(raw []byte, id [32]byte) (ScalingIntent, error) {
	if len(raw) == 0 || len(raw) > maxScalingIntentRecordBytes {
		return ScalingIntent{}, ErrInvalidScalingMetadata
	}
	var idBuf [scalingIntentIdentifierBytes]byte
	identifier := appendScalingIDIdentifier(idBuf[:0], []byte("scale/"), id)
	payload, err := openTypedControlPlaneDocument(raw, identifier, maxScalingIntentRecordBytes)
	if err != nil {
		return ScalingIntent{}, err
	}
	var intent ScalingIntent
	if err = vibejson.Unmarshal(payload, &intent); err != nil || intent.ID != id || !intent.Valid() {
		return ScalingIntent{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	canonical, err := appendScalingIntentRecord(nil, intent)
	if err != nil || !bytes.Equal(canonical, raw) {
		return ScalingIntent{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	return intent, nil
}

func appendEnrollmentIntentRecord(dst []byte, intent GroupEnrollmentIntent) ([]byte, error) {
	if !intent.Valid() {
		return dst, ErrInvalidScalingMetadata
	}
	payload, err := vibejson.Marshal(&intent)
	if err != nil {
		return dst, errors.Join(err, ErrInvalidScalingMetadata)
	}
	var identifier [enrollmentIdentifierBytes]byte
	return appendControlPlaneDocument(dst, appendScalingIDIdentifier(identifier[:0], []byte("enroll/"), intent.IntentID), payload, maxEnrollmentRecordBytes)
}

func openEnrollmentIntentRecord(raw []byte, id [32]byte) (GroupEnrollmentIntent, error) {
	if len(raw) == 0 || len(raw) > maxEnrollmentRecordBytes {
		return GroupEnrollmentIntent{}, ErrInvalidScalingMetadata
	}
	var idBuf [enrollmentIdentifierBytes]byte
	identifier := appendScalingIDIdentifier(idBuf[:0], []byte("enroll/"), id)
	payload, err := openTypedControlPlaneDocument(raw, identifier, maxEnrollmentRecordBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	var intent GroupEnrollmentIntent
	if err = vibejson.Unmarshal(payload, &intent); err != nil || intent.IntentID != id || !intent.Valid() {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	canonical, err := appendEnrollmentIntentRecord(nil, intent)
	if err != nil || !bytes.Equal(canonical, raw) {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrInvalidScalingMetadata)
	}
	return intent, nil
}

func scalingDigest(raw []byte) replication.Digest { return replication.Digest(sha256.Sum256(raw)) }

func scalingMutationError(result NativeResult, err error, session *NativeSession) error {
	return scalingMutationErrorWith(result, err, session, ErrReplicatedCatalog)
}

func scalingMutationErrorWith(result NativeResult, err error, session *NativeSession, otherErr error) error {
	if err != nil {
		if session != nil && session.Status().Pending {
			return errors.Join(ErrReplicatedCatalogPending, err)
		}
		return err
	}
	return catalogResultError(result, otherErr)
}

func catalogResultError(result NativeResult, otherErr error) error {
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return otherErr
	}
	return nil
}

func scalingDeleteMutation(current ReplicatedPointResult, key []byte) NativeMutation {
	return NativeMutation{Kind: replication.MutationDeleteDigestEqual, Key: key,
		ExpectedValueLength: uint64(len(current.Value)), ExpectedValueDigest: scalingDigest(current.Value)}
}

type presenceFence struct {
	key      []byte
	maximum  uint32
	expected replication.Digest
	empty    []byte
}

func (authority *ReplicatedCatalogAuthority) verifyPresenceFences(ctx context.Context, fences []presenceFence, requireEmpty bool) ([]NativeMutation, error) {
	mutations := make([]NativeMutation, 0, len(fences))
	for _, fence := range fences {
		result, err := authority.readRaw(ctx, fence.key, fence.maximum)
		if err != nil {
			return nil, err
		}
		if (result.Found && fence.expected == (replication.Digest{})) ||
			(!result.Found && fence.expected != (replication.Digest{})) ||
			(result.Found && scalingDigest(result.Value) != fence.expected) ||
			(requireEmpty && !result.Found && len(fence.empty) == 0) {
			return nil, ErrScalingRevision
		}
		mutations = append(mutations, scalingPresenceFenceMutation(result, fence.key, fence.empty))
	}
	return mutations, nil
}

func scalingDirectoryMutation(current ReplicatedPointResult, key, value []byte) NativeMutation {
	mutation := NativeMutation{Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: value}
	if current.Found {
		mutation.Kind = replication.MutationPutDigestEqual
		mutation.ExpectedValueLength = uint64(len(current.Value))
		mutation.ExpectedValueDigest = scalingDigest(current.Value)
	}
	return mutation
}

// scalingPresenceFenceMutation keeps an absent directory absent-or-empty in
// the same terminal batch. Inserting the canonical empty directory is safe
// and, unlike a local absence check, makes a concurrent first writer conflict
// instead of letting a stale retirement proof pass.
func scalingPresenceFenceMutation(current ReplicatedPointResult, key, empty []byte) NativeMutation {
	if current.Found {
		return NativeMutation{Kind: replication.MutationPutDigestEqual, Key: key, Value: current.Value,
			ExpectedValueLength: uint64(len(current.Value)), ExpectedValueDigest: scalingDigest(current.Value)}
	}
	return NativeMutation{Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: empty}
}

func scalingRecordMutation(current ReplicatedPointResult, key, value []byte) NativeMutation {
	return scalingDirectoryMutation(current, key, value)
}
