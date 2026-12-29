package pitr

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// ErrArchiveGap is returned when an export or recovery target lies after a
// point where the archive does not hold every Raft log index of a group, and no
// base backup newer than that point exists.
var ErrArchiveGap = errors.New("pitr: archive is not continuous")

// ErrArchiveOwnedByOther is returned when an archiver identity tries to write
// into an archive prefix already claimed by a different identity.
var ErrArchiveOwnedByOther = errors.New("pitr: archive prefix is owned by another archiver identity")

const (
	entryKeyPrefix = "wal/"
	gapKeyPrefix   = "gap/"
	prefixOwner    = "meta/owner/"
)

// EntryKey is the record key of Raft log index of group.
func EntryKey(group string, index uint64) []byte {
	return []byte(fmt.Sprintf("%s%s/%020d", entryKeyPrefix, group, index))
}

// ParseEntryKey parses a key produced by EntryKey.
func ParseEntryKey(key []byte) (group string, index uint64, ok bool) {
	g, idx, ok := parseEntryKeyBytes(key)
	if !ok {
		return "", 0, false
	}
	return string(g), idx, true
}

func parseEntryKeyBytes(key []byte) (group []byte, index uint64, ok bool) {
	if !bytes.HasPrefix(key, []byte(entryKeyPrefix)) {
		return nil, 0, false
	}
	rest := key[len(entryKeyPrefix):]
	slash := bytes.LastIndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return nil, 0, false
	}
	digits := rest[slash+1:]
	if len(digits) > 20 {
		return nil, 0, false
	}
	var idx uint64
	for _, ch := range digits {
		if ch < '0' || ch > '9' {
			return nil, 0, false
		}
		d := uint64(ch - '0')
		if idx > (^uint64(0)-d)/10 {
			return nil, 0, false
		}
		idx = idx*10 + d
	}
	if idx == 0 {
		return nil, 0, false
	}
	return rest[:slash], idx, true
}

// GapKey is the record key of a RecordGap for group.
func GapKey(group string) []byte { return []byte(gapKeyPrefix + group) }

// EncodeGap encodes the inclusive missing Raft index range of a RecordGap.
func EncodeGap(from, to uint64) []byte {
	out := binary.AppendUvarint(nil, from)
	return binary.AppendUvarint(out, to)
}

// DecodeGapRecord validates a RecordGap and returns its group and range.
func DecodeGapRecord(rec WALRecord) (group string, from, to uint64, err error) {
	g, from, to, err := decodeGapRecordBytes(rec)
	if err != nil {
		return "", 0, 0, err
	}
	return string(g), from, to, nil
}

func decodeGapRecordBytes(rec WALRecord) (group []byte, from, to uint64, err error) {
	if rec.Kind != RecordGap || !bytes.HasPrefix(rec.Key, []byte(gapKeyPrefix)) || len(rec.Key) == len(gapKeyPrefix) {
		return nil, 0, 0, fmt.Errorf("%w: malformed gap record at LSN %d", ErrCorrupted, rec.LSN)
	}
	from, n := binary.Uvarint(rec.Value)
	if n <= 0 {
		return nil, 0, 0, fmt.Errorf("%w: malformed gap range at LSN %d", ErrCorrupted, rec.LSN)
	}
	to, m := binary.Uvarint(rec.Value[n:])
	if m <= 0 || n+m != len(rec.Value) || from == 0 || to < from {
		return nil, 0, 0, fmt.Errorf("%w: malformed gap range at LSN %d", ErrCorrupted, rec.LSN)
	}
	return rec.Key[len(gapKeyPrefix):], from, to, nil
}

// GroupRange is the Raft index range of one group observed in an archive.
// FirstIndex is the first index the archive holds for the group (the range
// start); LastIndex is the last index it holds or has recorded as missing.
type GroupRange struct {
	Group      string `json:"group"`
	FirstIndex uint64 `json:"first_index"`
	LastIndex  uint64 `json:"last_index"`
	Entries    uint64 `json:"entries"`
}

// ArchiveGap is a contiguous run of Raft indexes of one group that the
// archive does not hold. Recorded is true for an explicit RecordGap written
// by the archiver and false for a discontinuity found between entry records.
type ArchiveGap struct {
	Group             string `json:"group"`
	FromIndex         uint64 `json:"from_index"`
	ToIndex           uint64 `json:"to_index"`
	LSN               uint64 `json:"lsn"`
	TimestampUnixNano int64  `json:"timestamp_unix_nano"`
	Recorded          bool   `json:"recorded"`
}

type groupRangeEntry struct {
	firstIndex uint64
	lastIndex  uint64
	entries    uint64
}

// continuityTracker checks per-group Raft index continuity over records in
// LSN order. Records whose keys are not entry or gap keys are ignored.
// Backed by a strictly pointer-free bytemap.Table so warm observation incurs
// zero heap allocations and zero GC pointer scanning.
type continuityTracker struct {
	groups bytemap.Table[groupRangeEntry]
}

func newContinuityTracker() *continuityTracker {
	return &continuityTracker{}
}

func (t *continuityTracker) lastIndex(group []byte) (uint64, bool) {
	r, ok := t.groups.Get(group)
	if !ok {
		return 0, false
	}
	return r.lastIndex, true
}

// observe returns a non-nil gap when rec reveals missing indexes.
func (t *continuityTracker) observe(rec WALRecord) (*ArchiveGap, error) {
	switch rec.Kind {
	case RecordGap:
		group, from, to, err := decodeGapRecordBytes(rec)
		if err != nil {
			return nil, err
		}
		if r, ok := t.groups.GetPtr(group); !ok {
			t.groups.Put(group, groupRangeEntry{firstIndex: to + 1, lastIndex: to})
		} else {
			if from != r.lastIndex+1 {
				return nil, fmt.Errorf("%w: gap record for %q at LSN %d starts at index %d, expected %d", ErrCorrupted, string(group), rec.LSN, from, r.lastIndex+1)
			}
			r.lastIndex = to
		}
		return &ArchiveGap{Group: string(group), FromIndex: from, ToIndex: to, LSN: rec.LSN, TimestampUnixNano: rec.TimestampUnixNano, Recorded: true}, nil
	case RecordPut:
		group, index, ok := parseEntryKeyBytes(rec.Key)
		if !ok {
			return nil, nil
		}
		r, found := t.groups.GetPtr(group)
		if !found {
			t.groups.Put(group, groupRangeEntry{firstIndex: index, lastIndex: index, entries: 1})
			return nil, nil
		}
		if index <= r.lastIndex {
			return nil, fmt.Errorf("%w: group %q index %d archived again at LSN %d (last %d)", ErrCorrupted, string(group), index, rec.LSN, r.lastIndex)
		}
		var gap *ArchiveGap
		if index != r.lastIndex+1 {
			gap = &ArchiveGap{Group: string(group), FromIndex: r.lastIndex + 1, ToIndex: index - 1, LSN: rec.LSN, TimestampUnixNano: rec.TimestampUnixNano}
		}
		r.lastIndex = index
		r.entries++
		return gap, nil
	}
	return nil, nil
}

func (t *continuityTracker) ranges() []GroupRange {
	out := make([]GroupRange, 0, t.groups.Len())
	t.groups.Iterate(func(key []byte, r groupRangeEntry) bool {
		out = append(out, GroupRange{
			Group:      string(key),
			FirstIndex: r.firstIndex,
			LastIndex:  r.lastIndex,
			Entries:    r.entries,
		})
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Group < out[j].Group })
	return out
}

func gapError(gap *ArchiveGap, baseLSN uint64) error {
	kind := "recorded gap"
	if !gap.Recorded {
		kind = "unrecorded discontinuity"
	}
	return fmt.Errorf("%w: %s in group %q: Raft indexes %d..%d are missing at LSN %d and no base backup is newer than it (selected base LSN %d); choose a target before LSN %d",
		ErrArchiveGap, kind, gap.Group, gap.FromIndex, gap.ToIndex, gap.LSN, baseLSN, gap.LSN)
}

type walChainValidator struct {
	prevHdr     SegmentHeader
	prevSHA     [32]byte
	hasPrev     bool
	bridgedBase bool
}

func verifySegmentKeyMeta(key string, hdr SegmentHeader, keyFirst, keyLast, keySegID uint64, keyOK bool) error {
	if keyOK && (hdr.FirstLSN != keyFirst || hdr.LastLSN != keyLast || hdr.SegmentID != keySegID) {
		return fmt.Errorf("%w: segment %q key metadata (%d,%d,%d) != header (%d,%d,%d)",
			ErrCorrupted, key, keyFirst, keyLast, keySegID, hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)
	}
	return nil
}

func (v *walChainValidator) verifyLink(key string, hdr SegmentHeader, emit func(kind string, err error)) {
	if hdr.FirstLSN != v.prevHdr.LastLSN+1 {
		emit("wal_lsn_gap", fmt.Errorf("%w: segment %q FirstLSN=%d != prev LastLSN+1=%d",
			ErrLSNGap, key, hdr.FirstLSN, v.prevHdr.LastLSN+1))
	}
	if hdr.PrevSegmentSHA256 != v.prevSHA {
		emit("wal_chain_broken", fmt.Errorf("%w: segment %q PrevSegmentSHA256 mismatch", ErrChainBroken, key))
	}
}

func (v *walChainValidator) verifyChain(key string, hdr SegmentHeader, checkFirst, hasBase bool, baseLSN uint64, emit func(kind string, err error)) {
	if v.hasPrev {
		v.verifyLink(key, hdr, emit)
		return
	}
	if !checkFirst {
		return
	}
	if hdr.FirstLSN > 1 {
		if !hasBase || baseLSN < hdr.FirstLSN-1 {
			emit("wal_lsn_gap", fmt.Errorf("%w: first segment %q starts at LSN %d with no covering base backup",
				ErrLSNGap, key, hdr.FirstLSN))
		}
		return
	}
	if hdr.PrevSegmentSHA256 != ([32]byte{}) {
		emit("wal_chain_broken", fmt.Errorf("%w: genesis segment %q must have zero PrevSegmentSHA256",
			ErrChainBroken, key))
	}
}

func (v *walChainValidator) verifyKeyAndHeader(key string, hdr SegmentHeader, keyFirst, keyLast, keySegID uint64, keyOK, checkFirst, hasBase bool, baseLSN uint64) error {
	if err := verifySegmentKeyMeta(key, hdr, keyFirst, keyLast, keySegID, keyOK); err != nil {
		return err
	}
	var firstErr error
	v.verifyChain(key, hdr, checkFirst, hasBase, baseLSN, func(_ string, err error) {
		if firstErr == nil {
			firstErr = err
		}
	})
	return firstErr
}

func (v *walChainValidator) checkBaseBridge(key string, firstLSN, baseLSN uint64) error {
	if v.bridgedBase {
		return nil
	}
	if firstLSN > baseLSN+1 {
		return fmt.Errorf("%w: missing LSNs between base backup LSN %d and segment %q FirstLSN %d",
			ErrLSNGap, baseLSN, key, firstLSN)
	}
	v.bridgedBase = true
	return nil
}

func (v *walChainValidator) advance(hdr SegmentHeader, sum [32]byte) {
	v.prevHdr = hdr
	v.prevSHA = sum
	v.hasPrev = true
}

func ownerMarkerKey(identity string) string {
	return prefixOwner + hex.EncodeToString([]byte(identity))
}

// ClaimArchiveOwner records identity as the only writer of store. It fails
// with ErrArchiveOwnedByOther when a different identity already claimed it,
// including when two identities claim it concurrently.
func ClaimArchiveOwner(ctx context.Context, store ObjectStore, identity string) error {
	if strings.TrimSpace(identity) == "" {
		return fmt.Errorf("%w: empty archiver identity", ErrInvalidKey)
	}
	mine := ownerMarkerKey(identity)
	check := func() (bool, error) {
		objs, err := store.List(ctx, prefixOwner)
		if err != nil {
			return false, fmt.Errorf("pitr: list archive owners: %w", err)
		}
		found := false
		for _, obj := range objs {
			if obj.Key == mine {
				found = true
				continue
			}
			other, decErr := hex.DecodeString(strings.TrimPrefix(obj.Key, prefixOwner))
			if decErr != nil {
				other = []byte(obj.Key)
			}
			return false, fmt.Errorf("%w: prefix claimed by %q, refusing to archive as %q", ErrArchiveOwnedByOther, string(other), identity)
		}
		return found, nil
	}
	found, err := check()
	if err != nil || found {
		return err
	}
	if err := store.Put(ctx, mine, []byte(identity)); err != nil {
		return fmt.Errorf("pitr: write archive owner marker: %w", err)
	}
	_, err = check()
	return err
}

// ArchiveOwners returns the identities that claimed store.
func ArchiveOwners(ctx context.Context, store ObjectStore) ([]string, error) {
	objs, err := store.List(ctx, prefixOwner)
	if err != nil {
		return nil, fmt.Errorf("pitr: list archive owners: %w", err)
	}
	owners := make([]string, 0, len(objs))
	for _, obj := range objs {
		raw, decErr := hex.DecodeString(strings.TrimPrefix(obj.Key, prefixOwner))
		if decErr != nil {
			return nil, fmt.Errorf("%w: malformed owner marker %q", ErrCorrupted, obj.Key)
		}
		owners = append(owners, string(raw))
	}
	return owners, nil
}
