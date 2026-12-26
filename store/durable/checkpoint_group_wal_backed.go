package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	defaultWALBackedCheckpointEvery uint64 = 4096
	// defaultWALBackedCheckpointBytes is the default per-member budget of
	// superseded copy-on-write bytes a WAL-backed group lets accumulate
	// between durable roots. It bounds both the space those pages hold and the
	// work (and so the latency) of the checkpoint that releases them.
	defaultWALBackedCheckpointBytes uint64 = 4 << 20
	// walBackedLogicalBudgetFactor scales CheckpointBytes into the group's
	// logical-bytes budget, which bounds the WAL suffix a crash replays even
	// when updates supersede few pages (for example in-place overlay edits).
	walBackedLogicalBudgetFactor = 8
)

var (
	walBackedCutDomain = []byte("vibedb/checkpoint-group/wal-backed-cut/v1\x00")
	// walBackedCheckpointAfterMemberFlushHook is a test-only fault hook invoked
	// after each member finishes flushing during checkpointWALBackedLocked,
	// before checkpoint.roots is published.
	walBackedCheckpointAfterMemberFlushHook func(memberName string) error
)

// IsWALBacked reports whether the checkpoint group operates in exact-root-vector
// WAL-backed mode (no per-member .rjournal sidecars, no txn.vtm marker, and
// checkpoint.roots as the atomic multi-table durability authority).
func (g *CheckpointGroup) IsWALBacked() bool {
	return g != nil && g.walBacked
}

// HasWALBackedCheckpointGroup reports whether this table is exclusively
// owned by a WAL-backed CheckpointGroup.
func (c *Table) HasWALBackedCheckpointGroup() bool {
	if c == nil {
		return false
	}
	group := c.checkpointGroup.Load()
	return group != nil && group.walBacked
}

func (c *Table) walBackedCheckpointGroup() bool {
	if c == nil {
		return false
	}
	group := c.checkpointGroup.Load()
	return group != nil && group.walBacked
}

func walBackedCheckpointLaneSupported(c *Table) bool {
	return walBackedCheckpointLaneSupportedMode(c, false)
}

func walBackedCheckpointLaneSupportedMode(c *Table, adoptExisting bool) bool {
	if c == nil || !c.buffered() || c.options.RecoveryJournal || c.journalEnabled() {
		return false
	}
	if !adoptExisting && (c.journalID != ([16]byte{}) || c.options.SealedRecoveryJournalBytes != 0) {
		return false
	}
	return true
}

func walBackedAdoptableMember(c *Table) bool {
	if c == nil || c.closed || c.file == nil {
		return false
	}
	return c.buffered() || databaseTxnLaneSupported(c)
}

func adoptTableForWALBackedLocked(c *Table) error {
	if c.journal != nil {
		if err := c.journal.Close(); err != nil {
			return err
		}
		c.journal = nil
	}
	if c.file != nil {
		journalPath := RecoveryJournalPath(c.file.Name())
		// Truncate to zero bytes to reclaim all preallocated .rjournal disk
		// blocks while keeping the sidecar path present for callers that manage
		// sidecar paths alongside primary .vjc files.
		if err := os.Truncate(journalPath, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	c.options.Durability = DurabilityBufferedVisible
	c.options.RecoveryJournal = false
	return nil
}

func walBackedCut(groupID, lineage [sha256.Size]byte, applied uint64) RootVectorCut {
	if applied == 0 {
		return RootVectorCut{
			Lineage: lineage,
			GroupID: groupID,
		}
	}
	var buf [128]byte
	n := copy(buf[:], walBackedCutDomain)
	n += copy(buf[n:], groupID[:])
	n += copy(buf[n:], lineage[:])
	binary.LittleEndian.PutUint64(buf[n:], applied)
	n += 8
	digest := sha256.Sum256(buf[:n])
	return RootVectorCut{
		Applied:     applied,
		Term:        1,
		EntryDigest: digest,
		Lineage:     lineage,
		GroupID:     groupID,
	}
}

func compareWALBackedVectorMembers(left, right RootVectorMember) int {
	if cmp := bytes.Compare(left.NameDigest[:], right.NameDigest[:]); cmp != 0 {
		return cmp
	}
	if cmp := bytes.Compare(left.StoreID[:], right.StoreID[:]); cmp != 0 {
		return cmp
	}
	return bytes.Compare(left.JournalID[:], right.JournalID[:])
}

func buildWALBackedRootVectorLocked(
	members []checkpointGroupMember,
	sequence uint64,
	cut RootVectorCut,
) (RootVector, error) {
	return appendWALBackedRootsLocked(nil, members, sequence, cut)
}

func appendWALBackedRootsLocked(dst []RootVectorMember, members []checkpointGroupMember, sequence uint64, cut RootVectorCut) (RootVector, error) {
	vectorMembers := slices.Grow(dst[:0], len(members))[:len(members)]
	for i, member := range members {
		image, err := exactRootImageLocked(member.collection)
		if err != nil {
			return RootVector{}, err
		}
		vectorMembers[i] = RootVectorMember{
			NameDigest: member.nameDigest,
			StoreID:    member.storeID,
			JournalID:  member.journalID,
			Root:       image,
		}
	}
	slices.SortFunc(vectorMembers, compareWALBackedVectorMembers)
	return RootVector{
		Sequence: sequence,
		Cut:      cut,
		Members:  vectorMembers,
	}, nil
}

func installWALBackedMemberFloors(
	members []checkpointGroupMember,
	floors []RootVectorMemberFloor,
) error {
	if len(floors) != len(members) {
		return fmt.Errorf("%w: floor count mismatch", storeio.ErrRootVectorMember)
	}
	for _, member := range members {
		matched := false
		for _, floor := range floors {
			if floor.NameDigest == member.nameDigest && floor.StoreID == member.storeID {
				var err error
				if floor.MaxFileEnd != 0 {
					err = member.collection.installExactRootRecoveryFloorAndFileEnd(floor.Generation, floor.MaxFileEnd)
				} else {
					err = member.collection.installExactRootRecoveryFloor(floor.Generation)
				}
				if err != nil {
					return err
				}
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%w: missing floor for member %q", storeio.ErrRootVectorMember, member.name)
		}
	}
	return nil
}

func checkpointGroupMemberLimit(walBacked bool) int {
	if walBacked {
		return storeio.RootVectorMaxMembers
	}
	return checkpointGroupMaxMembers
}

func checkpointGroupMembersForWALBackedAdopt(
	members []NamedTable,
) ([]checkpointGroupMember, error) {
	if len(members) == 0 || len(members) > storeio.RootVectorMaxMembers {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(members))
	}
	validated, err := validateTxnMembers(members)
	if err != nil {
		return nil, err
	}
	if len(validated) == 0 || len(validated) > storeio.RootVectorMaxMembers {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(validated))
	}
	slices.SortFunc(validated, func(a, b NamedTable) int {
		return strings.Compare(a.Name, b.Name)
	})
	result := make([]checkpointGroupMember, len(validated))
	for i := range validated {
		c := validated[i].Table
		if !walBackedAdoptableMember(c) {
			return nil, fmt.Errorf("%w: member %q is not adoptable into WAL-backed checkpoint group", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
		}
		result[i] = checkpointGroupMember{
			name: strings.Clone(validated[i].Name), nameDigest: sha256.Sum256([]byte(validated[i].Name)),
			collection: c, storeID: c.storeID, journalID: c.journalID,
		}
	}
	return result, nil
}

var walBackedRetentionDomain = []byte("vibedb/checkpoint-group/wal-backed-retention/v1\x00")

func walBackedRetentionCommitment(groupID, lineage [sha256.Size]byte, applied uint64) [24]byte {
	var buf [128]byte
	n := copy(buf[:], walBackedRetentionDomain)
	n += copy(buf[n:], groupID[:])
	n += copy(buf[n:], lineage[:])
	binary.LittleEndian.PutUint64(buf[n:], applied)
	n += 8
	sum := sha256.Sum256(buf[:n])
	var commitment [24]byte
	copy(commitment[:], sum[:24])
	if commitment == ([24]byte{}) {
		commitment[0] = 1
	}
	return commitment
}

const walBackedMembershipTempFilename = ExactRootVectorFilename + ".membership.tmp"

func walBackedMarkerID(groupID, lineage [sha256.Size]byte) [16]byte {
	var buf [128]byte
	n := copy(buf[:], walBackedRetentionDomain)
	n += copy(buf[n:], groupID[:])
	n += copy(buf[n:], lineage[:])
	sum := sha256.Sum256(buf[:n])
	var id [16]byte
	copy(id[:], sum[:16])
	return id
}

func (g *CheckpointGroup) walBackedCertificateLocked() checkpointGroupCertificate {
	members := make([]checkpointGroupMember, len(g.members))
	copy(members, g.members)
	slices.SortFunc(members, func(a, b checkpointGroupMember) int {
		return bytes.Compare(a.nameDigest[:], b.nameDigest[:])
	})
	return checkpointGroupCertificate{
		sequence:     g.rootVectorSequence,
		applied:      g.applied,
		txnHighWater: g.applied,
		markerEpoch:  1,
		markerID:     walBackedMarkerID(g.walGroupID, g.walLineage),
		members:      members,
	}
}

func walBackedCertFromRootVector(vector RootVector) checkpointGroupCertificate {
	members := make([]checkpointGroupMember, len(vector.Members))
	for i, m := range vector.Members {
		members[i] = checkpointGroupMember{
			nameDigest: m.NameDigest,
			storeID:    m.StoreID,
			journalID:  m.JournalID,
		}
	}
	slices.SortFunc(members, func(a, b checkpointGroupMember) int {
		return bytes.Compare(a.nameDigest[:], b.nameDigest[:])
	})
	return checkpointGroupCertificate{
		sequence:     vector.Sequence,
		applied:      vector.Cut.Applied,
		txnHighWater: vector.Cut.Applied,
		markerEpoch:  1,
		markerID:     walBackedMarkerID(vector.Cut.GroupID, vector.Cut.Lineage),
		members:      members,
	}
}

func checkpointGroupMembersForMode(
	members []NamedTable,
	walBacked bool,
) ([]checkpointGroupMember, error) {
	limit := checkpointGroupMemberLimit(walBacked)
	if len(members) == 0 || len(members) > limit {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(members))
	}
	validated, err := validateTxnMembers(members)
	if err != nil {
		return nil, err
	}
	if len(validated) == 0 || len(validated) > limit {
		return nil, fmt.Errorf("%w: fixed membership size %d", ErrTxnTable, len(validated))
	}
	slices.SortFunc(validated, func(a, b NamedTable) int {
		return strings.Compare(a.Name, b.Name)
	})
	result := make([]checkpointGroupMember, len(validated))
	for i := range validated {
		c := validated[i].Table
		if walBacked {
			if !walBackedCheckpointLaneSupported(c) {
				return nil, fmt.Errorf("%w: member %q is not a journal-less buffered table", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
			}
		} else {
			if !databaseTxnLaneSupported(c) || !c.journalEnabled() {
				return nil, fmt.Errorf("%w: member %q has no conditional journal", ErrDatabaseTransactionUnsupportedLane, validated[i].Name)
			}
		}
		result[i] = checkpointGroupMember{
			name: strings.Clone(validated[i].Name), nameDigest: sha256.Sum256([]byte(validated[i].Name)),
			collection: c, storeID: c.storeID, journalID: c.journalID,
		}
	}
	return result, nil
}
