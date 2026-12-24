//go:build !norepl

package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// The relation directory is the replica-local record of the relations that
// metadata-only manifest steps added to a replicated bundle. The replicated
// state (the manifest overlay row) is the authority for which relations exist
// at a cut; the directory only lets the opener find their storage and rebuild
// their targets before the machine opens. It lives beside the group's members
// and outside the SQL catalog, so a relation step never changes the catalog
// image a schema transition's compare-and-swap names.
const replicatedRelationDirectoryName = "replicated-relations.vrd"

// maxReplicatedRelationDirectoryBytes bounds an untrusted directory read. An
// entry is a few hundred bytes and the bundle holds at most
// replication.MaxRelationsPerBundle relations.
const maxReplicatedRelationDirectoryBytes = 1 << 20

var (
	replicatedRelationDirectoryMagic  = [integrityEnvelopeMagicBytes]byte{'V', 'D', 'B', 'R', 'E', 'L', 0, 1}
	replicatedRelationDirectoryDomain = []byte("vibedb/sql/replicated-relations/1\x00")
)

// replicatedAddedRelation is one directory entry. Every descriptor field is
// copied verbatim from the manifest record that added the relation and is
// never recomputed: the machine compares them exactly with the overlay.
type replicatedAddedRelation struct {
	Name             string                     `json:"name"`
	Storage          string                     `json:"storage"`
	IndexID          uint64                     `json:"index_id"`
	Incarnation      uint64                     `json:"incarnation"`
	LocatorCount     uint8                      `json:"locator_count"`
	Unique           bool                       `json:"unique,omitempty"`
	KeyEncoding      uint8                      `json:"key_encoding"`
	KeyArity         uint8                      `json:"key_arity"`
	TupleVersion     distribution.TupleVersion  `json:"tuple_version"`
	MapperVersion    distribution.MapperVersion `json:"mapper_version"`
	BucketBits       uint8                      `json:"bucket_bits"`
	ValidationDigest [sha256.Size]byte          `json:"validation_digest"`
	Limits           ReplicatedShardStoreLimits `json:"limits"`
}

// replicatedOpenRelation is an added relation whose storage is open.
type replicatedOpenRelation struct {
	entry replicatedAddedRelation
	file  *os.File
	table *durable.Table
}

func newReplicatedAddedRelation(storage string, relation replicatedstate.ManifestRelation) (replicatedAddedRelation, error) {
	if relation.Kind != replicatedstate.RelationGlobalIndex || relation.Name == "" ||
		relation.ValidationDigest == ([sha256.Size]byte{}) {
		return replicatedAddedRelation{}, fmt.Errorf("%w: added relation %q", ErrReplicatedApplyMismatch, relation.Name)
	}
	if err := validateReplicatedBundleRelationName(relation.Name); err != nil {
		return replicatedAddedRelation{}, err
	}
	profile := relation.GlobalIndex
	return replicatedAddedRelation{
		Name: relation.Name, Storage: storage,
		IndexID: profile.IndexID, Incarnation: profile.Incarnation, LocatorCount: profile.LocatorCount,
		Unique: profile.Unique, KeyEncoding: uint8(profile.KeyEncoding), KeyArity: profile.KeyArity,
		TupleVersion: profile.TupleVersion, MapperVersion: profile.MapperVersion, BucketBits: profile.BucketBits,
		ValidationDigest: relation.ValidationDigest,
		Limits: ReplicatedShardStoreLimits{
			MaxKeyBytes: relation.Limits.MaxKeyBytes, MaxDocumentBytes: relation.Limits.MaxDocumentBytes,
			MaxBatchDocuments: relation.Limits.MaxDistinctMutations, MaxBatchBytes: relation.Limits.MaxBatchBytes,
		},
	}, nil
}

func (e replicatedAddedRelation) profile() replicatedstate.GlobalIndexProfile {
	return replicatedstate.GlobalIndexProfile{
		IndexID: e.IndexID, Incarnation: e.Incarnation, LocatorCount: e.LocatorCount, Unique: e.Unique,
		KeyEncoding: replicatedstate.GlobalIndexKeyEncoding(e.KeyEncoding), KeyArity: e.KeyArity,
		TupleVersion: e.TupleVersion, MapperVersion: e.MapperVersion, BucketBits: e.BucketBits,
	}
}

// identity is the relation identity the global-index validator reads; only
// the stored-key contract matters to it.
func (e replicatedAddedRelation) identity() ReplicatedShardRelationIdentity {
	return ReplicatedShardRelationIdentity{
		Kind: ReplicatedShardRelationGlobalIndex, Table: e.Name, Storage: e.Storage, Limits: e.Limits,
		IndexID: e.IndexID, Incarnation: e.Incarnation, LocatorCount: e.LocatorCount, Unique: e.Unique,
		KeyEncoding: ReplicatedRelationKeyEncoding(e.KeyEncoding), KeyArity: e.KeyArity,
		TupleVersion: e.TupleVersion, MapperVersion: e.MapperVersion, BucketBits: e.BucketBits,
	}
}

// durableOptions are the storage options of an added relation: a
// journal-less buffered member of the WAL-backed group whose limits are the
// declared ones.
func (e replicatedAddedRelation) durableOptions() durable.Options {
	return durable.Options{
		Durability:        durable.DurabilityBufferedVisible,
		MaxKeyBytes:       e.Limits.MaxKeyBytes,
		MaxDocumentBytes:  e.Limits.MaxDocumentBytes,
		MaxBatchDocuments: e.Limits.MaxBatchDocuments,
		MaxBatchBytes:     e.Limits.MaxBatchBytes,
	}
}

// relationTable is the machine binding of an opened added relation at slot.
func (r *replicatedOpenRelation) relationTable(
	slot uint16, placement distribution.KeyRange,
) replicatedstate.RelationTable {
	return replicatedstate.RelationTable{
		Relation: replication.RelationID(slot), Kind: replicatedstate.RelationGlobalIndex,
		Name: r.entry.Name, GlobalIndex: r.entry.profile(),
		Target: r.target(placement),
	}
}

func (r *replicatedOpenRelation) target(placement distribution.KeyRange) replicatedstate.TableTarget {
	return replicatedstate.TableTarget{
		Table:            r.table,
		Validation:       replicatedstate.ValidationDeterministicMutation,
		ValidationDigest: r.entry.ValidationDigest,
		Validator: replicatedGlobalIndexMutationValidator{
			relation: r.entry.identity(), placement: placement,
		},
		Limits: replicatedStateTableLimits(r.entry.Limits),
	}
}

// replicatedRelationStorageName is the replica-local file stem of an added
// relation. It derives from the replica's private apply storage identity and
// the relation name, so re-applying the step after a crash names the same
// file whether or not the directory entry survived.
func replicatedRelationStorageName(applyStorage, relation string) string {
	digest := sha256.Sum256([]byte(relation))
	return applyStorage + "-r" + hex.EncodeToString(digest[:16])
}

func (d *database) replicatedRelationPath(storage string) string {
	return filepath.Join(d.dataDir, storage+".vjc")
}

func readReplicatedRelationDirectory(dataDir string) ([]replicatedAddedRelation, error) {
	root, err := os.OpenRoot(dataDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open(replicatedRelationDirectoryName)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxReplicatedRelationDirectoryBytes+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	if len(raw) > maxReplicatedRelationDirectoryBytes {
		return nil, fmt.Errorf("%w: relation directory exceeds %d bytes", ErrReplicatedApplyMismatch, maxReplicatedRelationDirectoryBytes)
	}
	payload, err := unwrapIntegrityEnvelope(raw, replicatedRelationDirectoryDomain,
		replicatedRelationDirectoryMagic, ErrReplicatedApplyMismatch)
	if err != nil {
		return nil, err
	}
	var entries []replicatedAddedRelation
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entries); err != nil {
		return nil, fmt.Errorf("%w: relation directory: %w", ErrReplicatedApplyMismatch, err)
	}
	for i := range entries {
		if entries[i].Name == "" || entries[i].Storage == "" ||
			slices.ContainsFunc(entries[:i], func(e replicatedAddedRelation) bool {
				return e.Name == entries[i].Name || e.Storage == entries[i].Storage
			}) {
			return nil, fmt.Errorf("%w: relation directory entry %d", ErrReplicatedApplyMismatch, i)
		}
	}
	return entries, nil
}

// writeReplicatedRelationDirectoryLocked durably replaces the directory with
// entries: temporary file, file sync, rename, directory sync.
func (d *database) writeReplicatedRelationDirectoryLocked(entries []replicatedAddedRelation) error {
	payload, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	raw := wrapIntegrityEnvelope(replicatedRelationDirectoryDomain, replicatedRelationDirectoryMagic, payload)
	if len(raw) > maxReplicatedRelationDirectoryBytes {
		return fmt.Errorf("%w: relation directory exceeds %d bytes", ErrReplicatedApplyMismatch, maxReplicatedRelationDirectoryBytes)
	}
	root, err := os.OpenRoot(d.dataDir)
	if err != nil {
		return err
	}
	defer root.Close()
	temp := "." + replicatedRelationDirectoryName + ".tmp"
	file, err := root.OpenFile(temp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		_ = root.Remove(temp)
		return err
	}
	if err := root.Rename(temp, replicatedRelationDirectoryName); err != nil {
		_ = root.Remove(temp)
		return err
	}
	return d.directorySync(d.dataDir)
}

// CreateRelation implements replicatedstate.RelationStorage. The machine calls
// it while applying the step at applied, with the database lock held by the
// apply call. The directory entry is durable before the group member exists,
// so a crash at any point either reopens without the member (the step
// re-applies and finds the entry) or with it.
func (a *ReplicatedApply) CreateRelation(
	applied uint64, relation replicatedstate.ManifestRelation,
) (replicatedstate.TableTarget, error) {
	d := a.database
	meta := d.catalog.ReplicatedApply
	if meta == nil || d.checkpointGroup == nil {
		return replicatedstate.TableTarget{}, ErrReplicatedApplyMismatch
	}
	if !d.checkpointGroup.IsWALBacked() {
		return replicatedstate.TableTarget{}, fmt.Errorf(
			"%w: relation steps require a WAL-backed checkpoint group", ErrReplicatedApplyMismatch)
	}
	for _, base := range a.baseRelations() {
		if base.Table == relation.Name {
			return replicatedstate.TableTarget{}, fmt.Errorf(
				"%w: added relation %q names a base relation", ErrReplicatedApplyMismatch, relation.Name)
		}
	}
	entry, err := newReplicatedAddedRelation(replicatedRelationStorageName(meta.Storage, relation.Name), relation)
	if err != nil {
		return replicatedstate.TableTarget{}, err
	}
	if at := slices.IndexFunc(d.replicatedRelations, func(r replicatedOpenRelation) bool {
		return r.entry.Name == relation.Name
	}); at >= 0 {
		// The machine retries a step only on replay; the opened storage is the
		// one the step created.
		if d.replicatedRelations[at].entry != entry {
			return replicatedstate.TableTarget{}, fmt.Errorf(
				"%w: added relation %q descriptor", ErrReplicatedApplyMismatch, relation.Name)
		}
		return d.replicatedRelations[at].target(a.identity.Placement.Range), nil
	}
	if at := slices.IndexFunc(d.replicatedRelationDirectory, func(e replicatedAddedRelation) bool {
		return e.Name == relation.Name
	}); at >= 0 {
		if d.replicatedRelationDirectory[at] != entry {
			return replicatedstate.TableTarget{}, fmt.Errorf(
				"%w: added relation %q descriptor", ErrReplicatedApplyMismatch, relation.Name)
		}
	} else {
		next := append(slices.Clone(d.replicatedRelationDirectory), entry)
		if err := d.writeReplicatedRelationDirectoryLocked(next); err != nil {
			return replicatedstate.TableTarget{}, err
		}
		d.replicatedRelationDirectory = next
	}
	file, table, err := d.checkpointGroup.AddMemberAt(
		applied, relation.Name, d.replicatedRelationPath(entry.Storage), entry.durableOptions(),
	)
	if err != nil {
		return replicatedstate.TableTarget{}, fmt.Errorf("vibedb: create added relation %q: %w", relation.Name, err)
	}
	d.replicatedRelations = append(d.replicatedRelations, replicatedOpenRelation{entry: entry, file: file, table: table})
	return d.replicatedRelations[len(d.replicatedRelations)-1].target(a.identity.Placement.Range), nil
}

// replicatedBundleIdentityLocked is base with the opened added relations in
// their bundle slots, so a split recipe must route every relation the bundle
// holds, not only the ones the SQL catalog declares.
func (d *database) replicatedBundleIdentityLocked(base ReplicatedShardStoreIdentity) ReplicatedShardStoreIdentity {
	if len(d.replicatedRelations) == 0 {
		return base
	}
	base = base.Clone()
	for i := range d.replicatedRelations {
		relation := d.replicatedRelations[i].entry.identity()
		relation.Relation = uint16(len(base.Relations) + 1)
		base.Relations = append(base.Relations, relation)
	}
	base.RelationCount = uint16(len(base.Relations))
	return base
}

func (a *ReplicatedApply) baseRelations() []ReplicatedShardRelationIdentity {
	if store := a.database.catalog.ReplicatedShardStore; store != nil {
		return store.Relations
	}
	return nil
}

var _ replicatedstate.RelationStorage = (*ReplicatedApply)(nil)
