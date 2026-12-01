package pitr

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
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
	s := string(key)
	if !strings.HasPrefix(s, entryKeyPrefix) {
		return "", 0, false
	}
	rest := s[len(entryKeyPrefix):]
	slash := strings.LastIndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return "", 0, false
	}
	idx, err := strconv.ParseUint(rest[slash+1:], 10, 64)
	if err != nil || idx == 0 {
		return "", 0, false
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
	s := string(rec.Key)
	if rec.Kind != RecordGap || !strings.HasPrefix(s, gapKeyPrefix) || len(s) == len(gapKeyPrefix) {
		return "", 0, 0, fmt.Errorf("%w: malformed gap record at LSN %d", ErrCorrupted, rec.LSN)
	}
	from, n := binary.Uvarint(rec.Value)
	if n <= 0 {
		return "", 0, 0, fmt.Errorf("%w: malformed gap range at LSN %d", ErrCorrupted, rec.LSN)
	}
	to, m := binary.Uvarint(rec.Value[n:])
	if m <= 0 || n+m != len(rec.Value) || from == 0 || to < from {
		return "", 0, 0, fmt.Errorf("%w: malformed gap range at LSN %d", ErrCorrupted, rec.LSN)
	}
	return s[len(gapKeyPrefix):], from, to, nil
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

// continuityTracker checks per-group Raft index continuity over records in
// LSN order. Records whose keys are not entry or gap keys are ignored.
type continuityTracker struct {
	groups map[string]*GroupRange
}

func newContinuityTracker() *continuityTracker {
	return &continuityTracker{groups: make(map[string]*GroupRange)}
}

// observe returns a non-nil gap when rec reveals missing indexes.
func (t *continuityTracker) observe(rec WALRecord) (*ArchiveGap, error) {
	switch rec.Kind {
	case RecordGap:
		group, from, to, err := DecodeGapRecord(rec)
		if err != nil {
			return nil, err
		}
		r := t.groups[group]
		if r == nil {
			r = &GroupRange{Group: group, FirstIndex: to + 1, LastIndex: to}
			t.groups[group] = r
		} else {
			if from != r.LastIndex+1 {
				return nil, fmt.Errorf("%w: gap record for %q at LSN %d starts at index %d, expected %d", ErrCorrupted, group, rec.LSN, from, r.LastIndex+1)
			}
			r.LastIndex = to
		}
		return &ArchiveGap{Group: group, FromIndex: from, ToIndex: to, LSN: rec.LSN, TimestampUnixNano: rec.TimestampUnixNano, Recorded: true}, nil
	case RecordPut:
		group, index, ok := ParseEntryKey(rec.Key)
		if !ok {
			return nil, nil
		}
		r := t.groups[group]
		if r == nil {
			t.groups[group] = &GroupRange{Group: group, FirstIndex: index, LastIndex: index, Entries: 1}
			return nil, nil
		}
		if index <= r.LastIndex {
			return nil, fmt.Errorf("%w: group %q index %d archived again at LSN %d (last %d)", ErrCorrupted, group, index, rec.LSN, r.LastIndex)
		}
		var gap *ArchiveGap
		if index != r.LastIndex+1 {
			gap = &ArchiveGap{Group: group, FromIndex: r.LastIndex + 1, ToIndex: index - 1, LSN: rec.LSN, TimestampUnixNano: rec.TimestampUnixNano}
		}
		r.LastIndex = index
		r.Entries++
		return gap, nil
	}
	return nil, nil
}

func (t *continuityTracker) ranges() []GroupRange {
	out := make([]GroupRange, 0, len(t.groups))
	for _, r := range t.groups {
		out = append(out, *r)
	}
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
