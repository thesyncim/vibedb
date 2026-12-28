package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterrestore"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// ErrRestoreGlobalIndex reports a restore whose certified artifacts carry a
// global-index relation that disagrees with its base relation, or whose target
// catalog cannot describe every global-index relation the artifacts carry.
// Restore copies index rows verbatim, so nothing after activation would repair
// such a disagreement; activation is refused instead.
var ErrRestoreGlobalIndex = errors.New("gateway: restored global index disagrees with its base relation")

const (
	// restoreIndexAuditBuckets partitions each index's multiset digest so a
	// mismatch can be localized by a second bounded pass.
	restoreIndexAuditBuckets = 1024
	// restoreIndexAuditCandidates caps the rows retained per index side while
	// localizing a mismatch.
	restoreIndexAuditCandidates = 4096
	// restoreIndexAuditReportKeys caps the keys named in a refusal.
	restoreIndexAuditReportKeys = 16
	// restoreIndexMarkerKey is the SQL runtime's reserved per-relation fence
	// row (sql/driver globalIndexMarkerKey); canonical tuples never start with
	// a zero byte, so it never collides with an entry.
	restoreIndexMarkerKey = "\x00"
)

// RestoreIndexAudit is the proof that one restore operation's certified
// artifacts passed the global-index audit against one target catalog. Only
// AuditRestoreGlobalIndexes constructs a valid value.
type RestoreIndexAudit struct {
	operation [sha256.Size]byte
	catalog   *Snapshot
}

func (audit RestoreIndexAudit) covers(operation clusterrestore.Operation) bool {
	return audit.catalog != nil && audit.operation == operation.Digest &&
		operation.Digest != ([sha256.Size]byte{})
}

// AuditRestoreGlobalIndexes streams every certified artifact of operation and
// proves, for every global index the target catalog declares, that the stored
// index relation rows equal exactly the entries derived from the base relation
// rows across all groups: every base row has its entry, every entry names a
// base row, and the relation fence marker names the declared incarnation.
//
// Memory is bounded by a fixed per-index bucket vector. When buckets disagree,
// a second pass retains at most a capped number of rows from the disagreeing
// buckets to name the offending keys.
func AuditRestoreGlobalIndexes(ctx context.Context, catalog *Snapshot,
	staging *clusterbackup.RestoreStagingRoot, operation clusterrestore.Operation,
) (RestoreIndexAudit, error) {
	if ctx == nil || catalog == nil || staging == nil || staging.Repository == nil ||
		staging.Permit != operation.Permit || len(operation.Targets) != len(operation.Certificate.Groups) {
		return RestoreIndexAudit{}, ErrRestoreActivation
	}
	groups := make([]raftmember.GroupKey, len(operation.Targets))
	for i := range operation.Targets {
		groups[i] = operation.Targets[i].Group
	}
	audit, err := catalog.newRestoreIndexAuditor(groups)
	if err != nil {
		return RestoreIndexAudit{}, err
	}
	source := func(ctx context.Context, ordinal int, visit restoreIndexVisit) ([]replicatedstate.SnapshotArtifactRelation, error) {
		reader, err := staging.Repository.OpenArtifact(operation.Certificate.Digest, ordinal)
		if err != nil {
			return nil, err
		}
		manifest, verifyErr := replicatedstate.VerifySnapshotArtifact(reader, replicatedstate.SnapshotArtifactCallbacks{
			Rows: func(_ replicatedstate.SnapshotArtifactCheckpoint, rows replicatedstate.SnapshotArtifactRows) error {
				if rows.Table() != replicatedstate.SnapshotArtifactUser {
					return nil
				}
				if cause := context.Cause(ctx); cause != nil {
					return cause
				}
				iterator := rows.Iterator()
				for {
					key, value, ok := iterator.Next()
					if !ok {
						return nil
					}
					visit(rows.Relation(), key, value)
				}
			},
		})
		if err = errors.Join(verifyErr, reader.Close()); err != nil {
			return nil, err
		}
		if manifest.Digest != operation.Certificate.Groups[ordinal].ArtifactManifestDigest {
			return nil, fmt.Errorf("%w: group %d artifact is not the certified artifact", ErrRestoreGlobalIndex, ordinal)
		}
		return manifest.Relations, nil
	}
	if err := audit.run(ctx, source); err != nil {
		return RestoreIndexAudit{}, err
	}
	return RestoreIndexAudit{operation: operation.Digest, catalog: catalog}, nil
}

type restoreIndexDigest struct {
	sum   [4]uint64
	count uint64
}

func (d *restoreIndexDigest) add(h [sha256.Size]byte) {
	var carry uint64
	for i := 3; i >= 0; i-- {
		d.sum[i], carry = bits.Add64(d.sum[i], binary.BigEndian.Uint64(h[i*8:]), carry)
	}
	d.count++
}

type restoreIndexCandidate struct {
	hash  [sha256.Size]byte
	label string
}

type restoreIndexState struct {
	program GlobalIndexProgram
	name    string
	derived [restoreIndexAuditBuckets]restoreIndexDigest
	stored  [restoreIndexAuditBuckets]restoreIndexDigest
	// mismatched is populated after the first pass; the second pass retains
	// rows only from these buckets.
	mismatched     []bool
	derivedRows    []restoreIndexCandidate
	storedRows     []restoreIndexCandidate
	truncated      bool
	issues         []string
	issueCount     uint64
	workspace      GlobalIndexWorkspace
	expectedMarker []byte
}

func (s *restoreIndexState) issue(format string, arguments ...any) {
	s.issueCount++
	if len(s.issues) < restoreIndexAuditReportKeys {
		s.issues = append(s.issues, fmt.Sprintf(format, arguments...))
	}
}

// restoreRelationSlot routes one artifact relation to the indexes it feeds.
type restoreRelationSlot struct {
	table string
	// bases lists the indexes whose base relation this is.
	bases []int
	// index is the index stored in this relation, or -1.
	index int
}

type restoreRelationEntry struct {
	relation replication.RelationID
	slot     restoreRelationSlot
}

type restoreIndexAuditor struct {
	indexes []*restoreIndexState
	// groups[g] holds dense relation IDs of target group g sorted by relation ID.
	groups [][]restoreRelationEntry
	pass   int
}

func lookupRestoreRelation(slots []restoreRelationEntry, rel replication.RelationID) *restoreRelationSlot {
	pos, ok := slices.BinarySearchFunc(slots, rel, func(e restoreRelationEntry, r replication.RelationID) int {
		if e.relation < r {
			return -1
		}
		if e.relation > r {
			return 1
		}
		return 0
	})
	if !ok {
		return nil
	}
	return &slots[pos].slot
}

func (catalog *Snapshot) newRestoreIndexAuditor(groups []raftmember.GroupKey) (*restoreIndexAuditor, error) {
	audit := &restoreIndexAuditor{groups: make([][]restoreRelationEntry, len(groups))}
	var indexByRelation bytemap.Table[uint32]
	for _, placement := range catalog.config.Placements {
		set := catalog.Indexes(placement.Table)
		for ordinal := 0; ordinal < set.Len(); ordinal++ {
			metadata, ok := set.At(ordinal)
			if !ok || !metadata.Global() {
				continue
			}
			name := metadata.Table + "." + metadata.Name
			if !metadata.Ready() {
				return nil, fmt.Errorf("%w: index %q is not ready; a restore target catalog may declare only ready global indexes", ErrRestoreGlobalIndex, name)
			}
			program, err := catalog.compileGlobalIndex(metadata.Table, metadata.Name, false)
			if err != nil {
				return nil, fmt.Errorf("%w: index %q: %v", ErrRestoreGlobalIndex, name, err)
			}
			if indexByRelation.HasString(metadata.Relation) {
				return nil, fmt.Errorf("%w: relation %q stores more than one index", ErrRestoreGlobalIndex, metadata.Relation)
			}
			state := &restoreIndexState{program: program, name: name,
				expectedMarker: appendRestoreIndexMarker(nil, metadata.IndexID, metadata.Incarnation)}
			indexByRelation.PutString(metadata.Relation, uint32(len(audit.indexes)))
			audit.indexes = append(audit.indexes, state)
		}
	}
	for ordinal, group := range groups {
		shard, found := catalog.replicatedShardByGroup(group)
		if !found {
			return nil, fmt.Errorf("%w: target group %d has no catalog shard", ErrRestoreGlobalIndex, ordinal)
		}
		name := catalog.config.Manifests[shard.manifest].Distribution()
		var slots []restoreRelationEntry
		for _, table := range catalog.replicatedTables {
			placement := catalog.config.Placements[catalog.planner[table.planner].placement]
			if placement.Distribution != name {
				continue
			}
			slot := restoreRelationSlot{table: placement.Table, index: -1}
			if index, ok := indexByRelation.GetString(placement.Table); ok {
				slot.index = int(index)
			}
			for i, state := range audit.indexes {
				if state.program.metadata.Table == placement.Table {
					slot.bases = append(slot.bases, i)
				}
			}
			slots = append(slots, restoreRelationEntry{relation: table.relation, slot: slot})
		}
		slices.SortFunc(slots, func(a, b restoreRelationEntry) int {
			if a.relation < b.relation {
				return -1
			}
			if a.relation > b.relation {
				return 1
			}
			return 0
		})
		audit.groups[ordinal] = slots
	}
	return audit, nil
}

func (catalog *Snapshot) replicatedShardByGroup(group raftmember.GroupKey) (replicatedCatalogShard, bool) {
	for _, shard := range catalog.replicatedShards {
		if shard.group == group {
			return shard, true
		}
	}
	return replicatedCatalogShard{}, false
}

func appendRestoreIndexMarker(dst []byte, indexID, incarnation uint64) []byte {
	return fmt.Appendf(dst, "[%d,%d]", indexID, incarnation)
}

// restoreIndexVisit receives one user row of a group's artifact. Relation zero
// is the single relation of a non-bundle artifact.
type restoreIndexVisit func(relation replication.RelationID, key, value []byte)

// restoreIndexSource streams every user row of group ordinal and returns the
// artifact's verified relation certificates.
type restoreIndexSource func(ctx context.Context, ordinal int, visit restoreIndexVisit) ([]replicatedstate.SnapshotArtifactRelation, error)

func (audit *restoreIndexAuditor) run(ctx context.Context, source restoreIndexSource) error {
	// Scan even without declared indexes: an artifact carrying an undeclared
	// global-index relation must still be refused.
	if err := audit.scan(ctx, source); err != nil {
		return err
	}
	mismatch := false
	for _, state := range audit.indexes {
		state.mismatched = make([]bool, restoreIndexAuditBuckets)
		for bucket := range state.derived {
			if state.derived[bucket] != state.stored[bucket] {
				state.mismatched[bucket] = true
				mismatch = true
			}
		}
	}
	if mismatch {
		audit.pass = 1
		if err := audit.scan(ctx, source); err != nil {
			return err
		}
		for _, state := range audit.indexes {
			state.localize()
		}
	}
	var refusals []string
	for _, state := range audit.indexes {
		if state.issueCount == 0 {
			continue
		}
		detail := strings.Join(state.issues, "; ")
		if state.truncated || state.issueCount > uint64(len(state.issues)) {
			detail += "; (list capped)"
		}
		refusals = append(refusals, fmt.Sprintf("index %q relation %q against base %q: %d disagreement(s): %s",
			state.name, state.program.metadata.Relation, state.program.metadata.Table, state.issueCount, detail))
	}
	if len(refusals) != 0 {
		return fmt.Errorf("%w: %s", ErrRestoreGlobalIndex, strings.Join(refusals, " | "))
	}
	return nil
}

func (audit *restoreIndexAuditor) scan(ctx context.Context, source restoreIndexSource) error {
	for ordinal := range audit.groups {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		slots := audit.groups[ordinal]
		relations, err := source(ctx, ordinal, func(relation replication.RelationID, key, value []byte) {
			if relation == 0 {
				relation = 1
			}
			slot := lookupRestoreRelation(slots, relation)
			if slot == nil {
				return
			}
			if slot.index >= 0 {
				audit.storedRow(ordinal, audit.indexes[slot.index], key, value)
			}
			for _, index := range slot.bases {
				audit.baseRow(audit.indexes[index], key, value)
			}
		})
		if err != nil {
			return err
		}
		if err = audit.checkRelations(ordinal, relations); err != nil {
			return err
		}
	}
	return nil
}

// checkRelations proves every global-index relation the artifact carries is a
// catalog-declared index relation at the same dense slot.
func (audit *restoreIndexAuditor) checkRelations(ordinal int, relations []replicatedstate.SnapshotArtifactRelation) error {
	if audit.pass != 0 {
		return nil
	}
	slots := audit.groups[ordinal]
	for _, relation := range relations {
		slot := lookupRestoreRelation(slots, relation.Relation)
		if relation.Kind != replicatedstate.RelationGlobalIndex {
			if slot != nil && slot.index >= 0 {
				return fmt.Errorf("%w: group %d relation %d (%q) is not a global-index relation but the catalog declares index %q there",
					ErrRestoreGlobalIndex, ordinal, relation.Relation, relation.Table, audit.indexes[slot.index].name)
			}
			continue
		}
		if slot == nil || slot.index < 0 || slot.table != string(relation.Table) {
			return fmt.Errorf("%w: group %d carries global-index relation %d (%q) that no ready catalog index describes",
				ErrRestoreGlobalIndex, ordinal, relation.Relation, relation.Table)
		}
	}
	return nil
}

func restoreIndexHash(metadata IndexMetadata, entryKey, locatorTuple []byte) [sha256.Size]byte {
	h := sha256.New()
	var fixed [24]byte
	binary.BigEndian.PutUint64(fixed[0:], metadata.IndexID)
	binary.BigEndian.PutUint64(fixed[8:], metadata.Incarnation)
	binary.BigEndian.PutUint64(fixed[16:], uint64(len(entryKey)))
	h.Write([]byte("vibedb/restore/global-index-audit/format-1\x00"))
	h.Write(fixed[:])
	h.Write(entryKey)
	h.Write(locatorTuple)
	var result [sha256.Size]byte
	h.Sum(result[:0])
	return result
}

func restoreIndexBucket(h [sha256.Size]byte) int {
	return int(binary.BigEndian.Uint16(h[:2])) % restoreIndexAuditBuckets
}

func (audit *restoreIndexAuditor) baseRow(state *restoreIndexState, key, document []byte) {
	route, err := state.program.RouteDocument(document, &state.workspace)
	if err != nil {
		if audit.pass == 0 {
			state.issue("base row %q has no index entry: %v", key, err)
		}
		return
	}
	h := restoreIndexHash(state.program.metadata, route.EntryKey, route.LocatorTuple)
	bucket := restoreIndexBucket(h)
	if audit.pass == 0 {
		state.derived[bucket].add(h)
		return
	}
	if state.mismatched[bucket] {
		state.retain(&state.derivedRows, h, fmt.Sprintf("base row %q expects index entry %q", key, route.EntryKey))
	}
}

func (audit *restoreIndexAuditor) storedRow(group int, state *restoreIndexState, key, value []byte) {
	if string(key) == restoreIndexMarkerKey {
		if audit.pass == 0 && !bytes.Equal(value, state.expectedMarker) {
			state.issue("group %d index fence marker %q names another index incarnation", group, value)
		}
		return
	}
	route, err := state.program.RouteLocatorValue(value, &state.workspace)
	if err != nil {
		if audit.pass == 0 {
			state.issue("index entry %q has an invalid locator: %v", key, err)
		}
		return
	}
	h := restoreIndexHash(state.program.metadata, key, route.LocatorTuple)
	bucket := restoreIndexBucket(h)
	if audit.pass == 0 {
		state.stored[bucket].add(h)
		return
	}
	if state.mismatched[bucket] {
		state.retain(&state.storedRows, h, fmt.Sprintf("index entry %q", key))
	}
}

func (s *restoreIndexState) retain(rows *[]restoreIndexCandidate, h [sha256.Size]byte, label string) {
	if len(*rows) >= restoreIndexAuditCandidates {
		s.truncated = true
		return
	}
	*rows = append(*rows, restoreIndexCandidate{hash: h, label: label})
}

// localize diffs the retained multisets of disagreeing buckets.
func (s *restoreIndexState) localize() {
	compare := func(a, b restoreIndexCandidate) int { return bytes.Compare(a.hash[:], b.hash[:]) }
	slices.SortFunc(s.derivedRows, compare)
	slices.SortFunc(s.storedRows, compare)
	i, j := 0, 0
	found := false
	for i < len(s.derivedRows) || j < len(s.storedRows) {
		switch {
		case j == len(s.storedRows) || i < len(s.derivedRows) && compare(s.derivedRows[i], s.storedRows[j]) < 0:
			s.issue("missing: %s", s.derivedRows[i].label)
			found = true
			i++
		case i == len(s.derivedRows) || compare(s.derivedRows[i], s.storedRows[j]) > 0:
			s.issue("orphan: %s", s.storedRows[j].label)
			found = true
			j++
		default:
			i++
			j++
		}
	}
	if !found {
		for bucket, mismatched := range s.mismatched {
			if mismatched {
				s.issue("digest bucket %d disagrees", bucket)
				break
			}
		}
	}
}
