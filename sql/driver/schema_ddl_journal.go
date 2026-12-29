//go:build !norepl

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

var ErrReplicatedSchemaDDLConflict = errors.New("vibedb: another schema DDL build is retained or its identity differs")

const schemaDDLJournalName = ".schema-ddl-build"
const schemaDDLJournalMaxBytes = 32 << 20

var schemaDDLJournalDomain = []byte("vibedb/schema-ddl-build/1\x00")

// ReplicatedSchemaDDLSourceApplied returns the exact source cut of a retained
// build, if this catalog was produced by it. Installers must not substitute
// their current applied index: that would certify stale target rows after a
// concurrent source write. The caller serializes this read with build/prepare.
func (a *ReplicatedApply) ReplicatedSchemaDDLSourceApplied(raw []byte) (uint64, bool, error) {
	directory, err := a.checkAndReadDataDir()
	if err != nil {
		return 0, false, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return 0, false, err
	}
	defer root.Close()
	record, found, err := readSchemaDDLBuildRecord(root)
	if err != nil || !found {
		return 0, false, err
	}
	if !bytes.Equal(record.Target.Catalog, raw) {
		return 0, false, nil
	}
	if !record.Ready || record.Target.NoOp {
		return 0, false, ErrReplicatedSchemaDDLConflict
	}
	return record.Applied, true, nil
}

type schemaDDLBuildRecord struct {
	Version          uint32
	Operation        [32]byte
	Applied          uint64
	SourceGeneration uint64
	SourceDigest     [32]byte
	SQL              string
	Ready            bool
	Target           ReplicatedSchemaDDLTarget
}

// ReplicatedSchemaDDLBuildRecord is the detached, authenticated recovery view
// of the one retained build slot. It lets a replacement coordinator recover
// the exact source cut and SQL without guessing an applied index.
type ReplicatedSchemaDDLBuildRecord struct {
	Operation                    [32]byte
	SourceApplied                uint64
	SourceSchemaGeneration       uint64
	SourceRelationManifestDigest [32]byte
	SQL                          string
	Target                       ReplicatedSchemaDDLTarget
}

// ObserveRetainedReplicatedSchemaDDLBuild returns the journal's immutable
// receipt without requiring the predecessor catalog image to remain in the
// local lineage cache. The caller must bind SourceSchemaGeneration to its
// current authenticated group state and supply the current relation manifest.
// This is the recovery primitive for a target that outlives source-image
// reclamation; it never grants prepare or serving authority.
func (a *ReplicatedApply) checkAndReadDataDir() (string, error) {
	if a == nil || a.database == nil {
		return "", ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	err := a.checkLocked()
	directory := a.database.dataDir
	a.database.mu.RUnlock()
	return directory, err
}

func readReadySchemaDDLBuild(directory string, operation [32]byte) (schemaDDLBuildRecord, bool, error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return schemaDDLBuildRecord{}, false, err
	}
	defer root.Close()
	record, found, err := readSchemaDDLBuildRecord(root)
	if err != nil || !found || record.Operation != operation {
		return schemaDDLBuildRecord{}, false, err
	}
	if !record.Ready || record.Target.NoOp {
		return schemaDDLBuildRecord{}, false, ErrReplicatedSchemaDDLConflict
	}
	return record, true, nil
}

func (a *ReplicatedApply) ObserveRetainedReplicatedSchemaDDLBuild(
	operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	if operation == ([32]byte{}) {
		return ReplicatedSchemaDDLBuildRecord{}, false, ErrReplicatedApplyClosed
	}
	directory, err := a.checkAndReadDataDir()
	if err != nil {
		return ReplicatedSchemaDDLBuildRecord{}, false, err
	}
	return observeRetainedSchemaDDLBuild(directory, operation)
}

// ObserveStoppedReplicatedSchemaDDLBuild is
// ObserveRetainedReplicatedSchemaDDLBuild for a store at path whose source
// generation has stopped for its published successor.
func ObserveStoppedReplicatedSchemaDDLBuild(
	path string, operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	absolute, err := canonicalCatalogPath(path)
	if err != nil || operation == ([32]byte{}) {
		return ReplicatedSchemaDDLBuildRecord{}, false, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	return observeRetainedSchemaDDLBuild(absolute+".tables", operation)
}

func observeRetainedSchemaDDLBuild(
	directory string, operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	record, found, err := readReadySchemaDDLBuild(directory, operation)
	if err != nil || !found {
		return ReplicatedSchemaDDLBuildRecord{}, false, err
	}
	return ReplicatedSchemaDDLBuildRecord{
		Operation: operation, SourceApplied: record.Applied,
		SourceSchemaGeneration: record.SourceGeneration,
		SQL:                    record.SQL, Target: record.Target,
	}, true, nil
}

// ObserveJournaledReplicatedSchemaDDLBuild returns an exact ready build for an
// operation. It is read-only and bounded by the existing one-slot journal.
func (a *ReplicatedApply) ObserveJournaledReplicatedSchemaDDLBuild(
	operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	var result ReplicatedSchemaDDLBuildRecord
	if a == nil || a.database == nil || operation == ([32]byte{}) {
		return result, false, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	err := a.checkLocked()
	directory := a.database.dataDir
	var current []byte
	if err == nil {
		current, err = appendCatalogJSON(nil, a.database.catalog)
	}
	a.database.mu.RUnlock()
	if err != nil {
		return result, false, err
	}
	record, found, err := readReadySchemaDDLBuild(directory, operation)
	if err != nil || !found {
		return result, false, err
	}
	var candidates [][]byte
	if origin, selected, readErr := readSchemaLineageFile(directory, replicatedSchemaOriginName, maxCatalogBytes); readErr != nil {
		return result, false, readErr
	} else if selected {
		candidates = append(candidates, origin)
	}
	if lineage, selected, readErr := readReplicatedSchemaLineage(directory); readErr != nil {
		return result, false, readErr
	} else if selected {
		candidates = append(candidates, lineage.catalog)
	}
	if len(current) != 0 {
		candidates = append(candidates, current)
	}
	var sourceImage ReplicatedSchemaCatalogImage
	matched := false
	for _, candidate := range candidates {
		if sha256.Sum256(candidate) != record.SourceDigest {
			continue
		}
		_, image, openErr := openReplicatedSchemaCatalogImage(candidate)
		if openErr == nil && image.SchemaGeneration == record.SourceGeneration {
			sourceImage, matched = image, true
			break
		}
	}
	if !matched {
		return result, false, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	return ReplicatedSchemaDDLBuildRecord{
		Operation: operation, SourceApplied: record.Applied,
		SourceSchemaGeneration:       record.SourceGeneration,
		SourceRelationManifestDigest: sourceImage.RelationManifestDigest,
		SQL:                          record.SQL, Target: record.Target,
	}, true, nil
}

// BuildJournaledReplicatedSchemaDDLTarget reserves image identities before
// materialization and persists the exact certified result before returning.
// One bounded slot per shard survives process replacement. Retries cannot
// change SQL, source cut, operation identity or immutable target names.
//
// The schema coordinator must hold its exclusive route gate, serialize this
// builder with schema prepare/activation, and retain the returned result in
// its own operation record. This method grants no schema serving authority.
func (a *ReplicatedApply) BuildJournaledReplicatedSchemaDDLTarget(
	ctx context.Context, operation [32]byte, expectedApplied uint64, text string,
) (ReplicatedSchemaDDLTarget, error) {
	if a == nil || a.database == nil || ctx == nil || operation == ([32]byte{}) ||
		expectedApplied == 0 || len(text) == 0 || len(text) > ReplicatedChildSchemaMaxBytes {
		return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaDDLConflict
	}
	if err := ctx.Err(); err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	core := a.database
	core.mu.RLock()
	err := a.checkLocked()
	var source []byte
	var generation uint64
	var unchanged bool
	if err == nil {
		source, err = appendCatalogJSON(nil, core.catalog)
		generation = core.catalog.getReplicatedShardStore().RelationSchemaGeneration
		unchanged = a.machine.ContentUnchangedSince(expectedApplied)
	}
	directory := core.dataDir
	core.mu.RUnlock()
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	if !unchanged {
		return ReplicatedSchemaDDLTarget{}, ErrTransactionConflict
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	defer root.Close()
	lock, err := openSchemaDDLRegular(root, schemaDDLJournalName+".lock", os.O_RDWR|os.O_CREATE)
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	defer lock.Close()
	if err = storeio.LockWriter(lock); err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	defer storeio.UnlockWriter(lock)
	if err := rejectMutableSchemaShadow(directory); err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	previous, found, err := readSchemaDDLBuildRecord(root)
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	sourceDigest := sha256.Sum256(source)
	if found && previous.Operation == operation {
		if expectedApplied < previous.Applied || previous.SQL != text {
			return ReplicatedSchemaDDLTarget{}, fmt.Errorf("%w: retained cut=%d requested=%d sql-match=%t",
				ErrReplicatedSchemaDDLConflict, previous.Applied, expectedApplied, previous.SQL == text)
		}
		if previous.Applied == expectedApplied && previous.Ready {
			// This durable certificate is a build receipt, not a serving fence.
			// It remains replayable after the installer has moved the images.
			return previous.Target, nil
		}
		if previous.SourceGeneration != generation || previous.SourceDigest != sourceDigest {
			return ReplicatedSchemaDDLTarget{}, fmt.Errorf("rebase source changed generation-match=%t digest-match=%t: %w",
				previous.SourceGeneration == generation, previous.SourceDigest == sourceDigest, ErrTransactionConflict)
		}
		if previous.Ready {
			// A coordinator may disappear after receiving a ready build but before
			// any installer certifies it. Under the recovered exclusive route gate,
			// rebase that same operation to a later source cut instead of either
			// accepting a stale image or abandoning its durable identity.
			_, retainedImage, imageErr := openReplicatedSchemaCatalogImage(previous.Target.Catalog)
			marker, staged, markerErr := readReplicatedSchemaStageMarker(directory)
			if imageErr != nil || markerErr != nil || staged && marker.schemaGeneration >= retainedImage.SchemaGeneration {
				return ReplicatedSchemaDDLTarget{}, fmt.Errorf("%w: target already staged=%t: %v",
					ErrReplicatedSchemaDDLConflict,
					staged && marker.schemaGeneration >= retainedImage.SchemaGeneration,
					errors.Join(imageErr, markerErr))
			}
		}
	} else if found && (!previous.Ready || !previous.Target.NoOp &&
		(generation < previous.Target.Proof.Catalog.SchemaGeneration ||
			generation == previous.Target.Proof.Catalog.SchemaGeneration && sourceDigest != previous.Target.Proof.Catalog.Digest)) {
		return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaDDLConflict
	}
	record := schemaDDLBuildRecord{Version: 1, Operation: operation, Applied: expectedApplied,
		SourceGeneration: generation, SourceDigest: sourceDigest, SQL: text}
	reserve := func(target *catalogFile) error {
		if found && previous.Operation == operation {
			if err := reuseReservedSchemaDDLTarget(directory, target, previous.Target.Catalog); err != nil {
				return err
			}
		}
		raw, err := appendCatalogJSON(nil, *target)
		if err != nil {
			return err
		}
		record.Target.Catalog = raw
		return writeSchemaDDLBuildRecord(root, record)
	}
	target, err := a.buildReplicatedSchemaDDLTarget(ctx, expectedApplied, text, reserve)
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	record.Ready, record.Target = true, target
	if err := writeSchemaDDLBuildRecord(root, record); err != nil {
		// Preserve reserved files: either the pending intent or the exact ready
		// receipt can be the durable winner after an unknown publication.
		return ReplicatedSchemaDDLTarget{}, err
	}
	return target, nil
}

func removeReservedSchemaDDLImages(directory string, catalog catalogFile) error {
	root, err := os.OpenRoot(filepath.Join(directory, replicatedSchemaTargetsDirectory))
	if err != nil {
		return err
	}
	defer root.Close()
	for _, relation := range catalog.getReplicatedShardStore().Relations {
		if validateStorageIdentity(relation.Storage) != nil {
			return ErrReplicatedSchemaDDLConflict
		}
		for _, name := range []string{relation.Storage + ".vjc.rjournal", relation.Storage + ".vjc"} {
			info, err := root.Lstat(name)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil || !info.Mode().IsRegular() {
				return errors.Join(err, ErrReplicatedSchemaDDLConflict)
			}
			if err := root.Remove(name); err != nil {
				return err
			}
		}
	}
	return syncSchemaNamespaceDirectory(root, ".")
}

func openSchemaDDLRegular(root *os.Root, name string, flags int) (*os.File, error) {
	info, err := root.Lstat(name)
	if err == nil && !info.Mode().IsRegular() {
		return nil, ErrReplicatedSchemaDDLConflict
	}
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	return root.OpenFile(name, flags, 0600)
}

func validateSchemaDDLBuildRecord(record schemaDDLBuildRecord) error {
	if record.Version != 1 || record.Operation == ([32]byte{}) || record.Applied == 0 ||
		record.SourceGeneration == 0 || record.SourceGeneration == ^uint64(0) || record.SourceDigest == ([32]byte{}) ||
		len(record.SQL) == 0 || len(record.SQL) > ReplicatedChildSchemaMaxBytes {
		return ErrReplicatedSchemaDDLConflict
	}
	if record.Target.NoOp {
		if !record.Ready || len(record.Target.Catalog) != 0 || record.Target.Proof != (ReplicatedSchemaTargetProof{}) {
			return ErrReplicatedSchemaDDLConflict
		}
		return nil
	}
	image, err := ValidateReplicatedSchemaCatalogImage(record.Target.Catalog)
	if err != nil || image.SchemaGeneration != record.SourceGeneration+1 {
		return errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	if !record.Ready {
		if record.Target.Proof != (ReplicatedSchemaTargetProof{}) {
			return ErrReplicatedSchemaDDLConflict
		}
		return nil
	}
	return ValidateReplicatedSchemaDDLTarget(record.Target, record.Applied, record.SourceGeneration)
}

func reuseReservedSchemaDDLTarget(directory string, target *catalogFile, previousCatalog []byte) error {
	retained, image, err := openReplicatedSchemaCatalogImage(previousCatalog)
	retainedRS := retained.getReplicatedShardStore()
	targetRS := target.getReplicatedShardStore()
	if err != nil || len(retainedRS.Relations) != len(targetRS.Relations) {
		return fmt.Errorf("%w: retained target shape differs: %v", ErrReplicatedSchemaDDLConflict, err)
	}
	for i := range targetRS.Relations {
		relation := &targetRS.Relations[i]
		old := retainedRS.Relations[i]
		if old.Table != relation.Table || validateStorageIdentity(old.Storage) != nil {
			return fmt.Errorf("%w: retained relation %d identity differs", ErrReplicatedSchemaDDLConflict, i)
		}
		relation.Storage, target.Tables.get(relation.Table).Storage = old.Storage, old.Storage
	}
	target.refreshSchemaDDLTargetIdentity(targetRS)
	raw, err := appendCatalogJSON(nil, *target)
	if err != nil || !bytes.Equal(raw, previousCatalog) {
		return fmt.Errorf("%w: rebuilt target catalog identity differs: %v", ErrReplicatedSchemaDDLConflict, err)
	}
	// A pending build has never returned a receipt. Nevertheless refuse
	// deletion if any installer has already certified these exact files.
	marker, staged, err := readReplicatedSchemaStageMarker(directory)
	if err != nil || staged && marker.schemaGeneration >= image.SchemaGeneration {
		return fmt.Errorf("%w: installer certification exists=%t: %v",
			ErrReplicatedSchemaDDLConflict, staged && marker.schemaGeneration >= image.SchemaGeneration, err)
	}
	return removeReservedSchemaDDLImages(directory, retained)
}

func readSchemaDDLRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	validate func(T) error,
) (T, bool, error) {
	var record T
	file, err := openSchemaDDLRegular(root, name, os.O_RDONLY)
	if os.IsNotExist(err) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	raw, err := io.ReadAll(io.LimitReader(file, schemaDDLJournalMaxBytes+1))
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return record, false, err
	}
	if len(raw) <= sha256.Size || len(raw) > schemaDDLJournalMaxBytes {
		return record, false, ErrReplicatedSchemaDDLConflict
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(raw[sha256.Size:])
	if !bytes.Equal(raw[:sha256.Size], h.Sum(nil)) {
		return record, false, ErrReplicatedSchemaDDLConflict
	}
	if err := vibejson.Unmarshal(raw[sha256.Size:], &record); err != nil {
		return record, false, err
	}
	if err := validate(record); err != nil {
		return record, false, err
	}
	canonical, err := vibejson.Marshal(&record)
	if err != nil || !bytes.Equal(canonical, raw[sha256.Size:]) {
		return record, false, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	if err := syncSchemaNamespaceDirectory(root, "."); err != nil {
		return record, false, err
	}
	return record, true, nil
}

func writeSchemaDDLRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	record T,
	validate func(T) error,
) error {
	if err := validate(record); err != nil {
		return err
	}
	body, err := vibejson.Marshal(&record)
	if err != nil {
		return err
	}
	if len(body)+sha256.Size > schemaDDLJournalMaxBytes {
		return ErrReplicatedSchemaDDLConflict
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(body)
	raw := append(h.Sum(nil), body...)
	pending := name + ".tmp"
	if err := root.Remove(pending); err != nil && !os.IsNotExist(err) {
		return err
	}
	file, err := openSchemaDDLRegular(root, pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err == nil {
		var written int
		written, err = file.Write(raw)
		if err == nil && written != len(raw) {
			err = io.ErrShortWrite
		}
	}
	if err == nil {
		err = file.Sync()
	}
	if file != nil {
		err = errors.Join(err, file.Close())
	}
	if err == nil {
		err = root.Rename(pending, name)
	}
	if err == nil {
		err = syncSchemaNamespaceDirectory(root, ".")
	}
	if err != nil {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	return nil
}

func readSchemaDDLBuildRecord(root *os.Root) (schemaDDLBuildRecord, bool, error) {
	return readSchemaDDLRecord(root, schemaDDLJournalName, schemaDDLJournalDomain, validateSchemaDDLBuildRecord)
}

func writeSchemaDDLBuildRecord(root *os.Root, record schemaDDLBuildRecord) error {
	return writeSchemaDDLRecord(root, schemaDDLJournalName, schemaDDLJournalDomain, record, validateSchemaDDLBuildRecord)
}
