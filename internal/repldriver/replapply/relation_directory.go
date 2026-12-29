package replapply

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

// AddedRelation is one replica-local relation directory entry.
type AddedRelation struct {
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
	Limits           Limits                     `json:"limits"`
}

// OpenRelation is an added relation whose storage is open.
type OpenRelation struct {
	Entry AddedRelation
	File  *os.File
	Table *durable.Table
}

// NewAddedRelation constructs a validated AddedRelation entry from relation.
func NewAddedRelation(
	storage string,
	relation replicatedstate.ManifestRelation,
	validateName func(string) error,
	errMismatch error,
) (AddedRelation, error) {
	if relation.Kind != replicatedstate.RelationGlobalIndex || relation.Name == "" ||
		relation.ValidationDigest == ([sha256.Size]byte{}) {
		return AddedRelation{}, fmt.Errorf("%w: added relation %q", errMismatch, relation.Name)
	}
	if err := validateName(relation.Name); err != nil {
		return AddedRelation{}, err
	}
	profile := relation.GlobalIndex
	return AddedRelation{
		Name: relation.Name, Storage: storage,
		IndexID: profile.IndexID, Incarnation: profile.Incarnation, LocatorCount: profile.LocatorCount,
		Unique: profile.Unique, KeyEncoding: uint8(profile.KeyEncoding), KeyArity: profile.KeyArity,
		TupleVersion: profile.TupleVersion, MapperVersion: profile.MapperVersion, BucketBits: profile.BucketBits,
		ValidationDigest: relation.ValidationDigest,
		Limits: Limits{
			MaxKeyBytes: relation.Limits.MaxKeyBytes, MaxDocumentBytes: relation.Limits.MaxDocumentBytes,
			MaxBatchDocuments: relation.Limits.MaxDistinctMutations, MaxBatchBytes: relation.Limits.MaxBatchBytes,
		},
	}, nil
}

// Profile returns the GlobalIndexProfile for e.
func (e AddedRelation) Profile() replicatedstate.GlobalIndexProfile {
	return replicatedstate.GlobalIndexProfile{
		IndexID: e.IndexID, Incarnation: e.Incarnation, LocatorCount: e.LocatorCount, Unique: e.Unique,
		KeyEncoding: replicatedstate.GlobalIndexKeyEncoding(e.KeyEncoding), KeyArity: e.KeyArity,
		TupleVersion: e.TupleVersion, MapperVersion: e.MapperVersion, BucketBits: e.BucketBits,
	}
}

// Identity returns the RelationIdentity read by the global-index validator.
func (e AddedRelation) Identity() RelationIdentity {
	return RelationIdentity{
		Kind: RelationGlobalIndex, Table: e.Name, Storage: e.Storage, Limits: e.Limits,
		IndexID: e.IndexID, Incarnation: e.Incarnation, LocatorCount: e.LocatorCount, Unique: e.Unique,
		KeyEncoding: RelationKeyEncoding(e.KeyEncoding), KeyArity: e.KeyArity,
		TupleVersion: e.TupleVersion, MapperVersion: e.MapperVersion, BucketBits: e.BucketBits,
	}
}

// DurableOptions returns the storage options for an added journal-less relation.
func (e AddedRelation) DurableOptions() durable.Options {
	return durable.Options{
		Durability:        durable.DurabilityBufferedVisible,
		MaxKeyBytes:       e.Limits.MaxKeyBytes,
		MaxDocumentBytes:  e.Limits.MaxDocumentBytes,
		MaxBatchDocuments: e.Limits.MaxBatchDocuments,
		MaxBatchBytes:     e.Limits.MaxBatchBytes,
	}
}

// RelationTable returns the machine binding of an opened added relation at slot.
func (r OpenRelation) RelationTable(slot uint16, placement distribution.KeyRange) replicatedstate.RelationTable {
	return replicatedstate.RelationTable{
		Relation:    replication.RelationID(slot),
		Kind:        replicatedstate.RelationGlobalIndex,
		Name:        r.Entry.Name,
		GlobalIndex: r.Entry.Profile(),
		Target:      r.Target(placement),
	}
}

// Target returns the replicatedstate.TableTarget for an opened added relation.
func (r OpenRelation) Target(placement distribution.KeyRange) replicatedstate.TableTarget {
	return replicatedstate.TableTarget{
		Table:            r.Table,
		Validation:       replicatedstate.ValidationDeterministicMutation,
		ValidationDigest: r.Entry.ValidationDigest,
		Validator: GlobalIndexMutationValidator{
			Relation: r.Entry.Identity(), Placement: placement,
		},
		Limits: StateTableLimits(r.Entry.Limits),
	}
}

// RelationStorageName derives the deterministic replica-local file stem for an
// added relation.
func RelationStorageName(applyStorage, relation string) string {
	digest := sha256.Sum256([]byte(relation))
	return applyStorage + "-r" + hex.EncodeToString(digest[:16])
}

// ReadRelationDirectory loads and validates replicated-relations.vrd from dataDir.
func ReadRelationDirectory(dataDir string, errMismatch error) ([]AddedRelation, error) {
	root, err := os.OpenRoot(dataDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open(RelationDirectoryName)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, MaxRelationDirectoryBytes+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	if len(raw) > MaxRelationDirectoryBytes {
		return nil, fmt.Errorf("%w: relation directory exceeds %d bytes", errMismatch, MaxRelationDirectoryBytes)
	}
	payload, err := UnwrapIntegrityEnvelope(raw, RelationDirectoryDomain, RelationDirectoryMagic, errMismatch)
	if err != nil {
		return nil, err
	}
	var entries []AddedRelation
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entries); err != nil {
		return nil, fmt.Errorf("%w: relation directory: %w", errMismatch, err)
	}
	for i := range entries {
		if entries[i].Name == "" || entries[i].Storage == "" ||
			slices.ContainsFunc(entries[:i], func(e AddedRelation) bool {
				return e.Name == entries[i].Name || e.Storage == entries[i].Storage
			}) {
			return nil, fmt.Errorf("%w: relation directory entry %d", errMismatch, i)
		}
	}
	return entries, nil
}

// WriteRelationDirectory durably replaces replicated-relations.vrd with entries.
func WriteRelationDirectory(
	dataDir string,
	entries []AddedRelation,
	dirSync func(string) error,
	errMismatch error,
) error {
	payload, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	raw := WrapIntegrityEnvelope(RelationDirectoryDomain, RelationDirectoryMagic, payload)
	if len(raw) > MaxRelationDirectoryBytes {
		return fmt.Errorf("%w: relation directory exceeds %d bytes", errMismatch, MaxRelationDirectoryBytes)
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer root.Close()
	temp := "." + RelationDirectoryName + ".tmp"
	file, err := root.OpenFile(temp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		_ = root.Remove(temp)
		return err
	}
	if err := root.Rename(temp, RelationDirectoryName); err != nil {
		_ = root.Remove(temp)
		return err
	}
	return dirSync(dataDir)
}

// CreateRelation implements the replica-local dynamic relation creation flow.
func CreateRelation(
	host RelationDirHost,
	applied uint64,
	relation replicatedstate.ManifestRelation,
) (replicatedstate.TableTarget, error) {
	errs := host.Errors()
	meta, ok := host.ApplyMeta()
	group := host.CheckpointGroup()
	if !ok || meta == nil || group == nil {
		return replicatedstate.TableTarget{}, errs.Mismatch
	}
	if !group.IsWALBacked() {
		return replicatedstate.TableTarget{}, fmt.Errorf(
			"%w: relation steps require a WAL-backed checkpoint group", errs.Mismatch)
	}
	for _, base := range host.BaseRelations() {
		if base.Table == relation.Name {
			return replicatedstate.TableTarget{}, fmt.Errorf(
				"%w: added relation %q names a base relation", errs.Mismatch, relation.Name)
		}
	}
	entry, err := NewAddedRelation(
		RelationStorageName(meta.Storage, relation.Name),
		relation,
		host.ValidateBundleRelationName,
		errs.Mismatch,
	)
	if err != nil {
		return replicatedstate.TableTarget{}, err
	}
	relations := host.OpenRelations()
	if at := slices.IndexFunc(relations, func(r OpenRelation) bool {
		return r.Entry.Name == relation.Name
	}); at >= 0 {
		if relations[at].Entry != entry {
			return replicatedstate.TableTarget{}, fmt.Errorf(
				"%w: added relation %q descriptor", errs.Mismatch, relation.Name)
		}
		return relations[at].Target(host.PlacementRange()), nil
	}
	dir := host.RelationDirectory()
	if at := slices.IndexFunc(dir, func(e AddedRelation) bool {
		return e.Name == relation.Name
	}); at >= 0 {
		if dir[at] != entry {
			return replicatedstate.TableTarget{}, fmt.Errorf(
				"%w: added relation %q descriptor", errs.Mismatch, relation.Name)
		}
	} else {
		next := append(slices.Clone(dir), entry)
		if err := WriteRelationDirectory(host.DataDir(), next, host.DirectorySync, errs.Mismatch); err != nil {
			return replicatedstate.TableTarget{}, err
		}
		host.SetRelationDirectory(next)
	}
	file, table, err := group.AddMemberAt(
		applied, relation.Name, filepath.Join(host.DataDir(), entry.Storage+".vjc"), entry.DurableOptions(),
	)
	if err != nil {
		return replicatedstate.TableTarget{}, fmt.Errorf("vibedb: create added relation %q: %w", relation.Name, err)
	}
	openRel := OpenRelation{Entry: entry, File: file, Table: table}
	host.AppendOpenRelation(openRel)
	return openRel.Target(host.PlacementRange()), nil
}

// BundleIdentity returns base extended with any opened dynamic relations.
func BundleIdentity(base StoreIdentity, relations []OpenRelation) StoreIdentity {
	if len(relations) == 0 {
		return base
	}
	base = base.Clone()
	for i := range relations {
		relation := relations[i].Entry.Identity()
		relation.Relation = uint16(len(base.Relations) + 1)
		base.Relations = append(base.Relations, relation)
	}
	base.RelationCount = uint16(len(base.Relations))
	return base
}
