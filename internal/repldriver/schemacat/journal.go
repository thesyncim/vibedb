package schemacat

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

var journalDomain = []byte("vibedb/schema-ddl-build/1\x00")

// OpenRegular opens name under root only if it does not exist or is a regular file.
func OpenRegular(root *os.Root, name string, flags int, conflictErr error) (*os.File, error) {
	info, err := root.Lstat(name)
	if err == nil && !info.Mode().IsRegular() {
		return nil, conflictErr
	}
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	return root.OpenFile(name, flags, 0600)
}

// ReadRecord reads, verifies, unmarshals, validates, and checks canonical
// re-encoding for a domain-authenticated vibejson journal record.
func ReadRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	conflictErr error,
	validate func(T) error,
) (T, bool, error) {
	var record T
	file, err := OpenRegular(root, name, os.O_RDONLY, conflictErr)
	if os.IsNotExist(err) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	raw, err := io.ReadAll(io.LimitReader(file, JournalMaxBytes+1))
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return record, false, err
	}
	if len(raw) <= sha256.Size || len(raw) > JournalMaxBytes {
		return record, false, conflictErr
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(raw[sha256.Size:])
	if !bytes.Equal(raw[:sha256.Size], h.Sum(nil)) {
		return record, false, conflictErr
	}
	if err := vibejson.Unmarshal(raw[sha256.Size:], &record); err != nil {
		return record, false, err
	}
	if err := validate(record); err != nil {
		return record, false, err
	}
	canonical, err := vibejson.Marshal(&record)
	if err != nil || !bytes.Equal(canonical, raw[sha256.Size:]) {
		return record, false, errors.Join(err, conflictErr)
	}
	if err := SyncNamespaceDirectory(root, "."); err != nil {
		return record, false, err
	}
	return record, true, nil
}

// WriteRecord validates, marshals, domain-hashes, and atomically writes record.
func WriteRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	record T,
	conflictErr error,
	validate func(T) error,
) error {
	if err := validate(record); err != nil {
		return err
	}
	body, err := vibejson.Marshal(&record)
	if err != nil {
		return err
	}
	if len(body)+sha256.Size > JournalMaxBytes {
		return conflictErr
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(body)
	raw := append(h.Sum(nil), body...)
	pending := name + ".tmp"
	if err := root.Remove(pending); err != nil && !os.IsNotExist(err) {
		return err
	}
	file, err := OpenRegular(root, pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL, conflictErr)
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
		err = SyncNamespaceDirectory(root, ".")
	}
	if err != nil {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	return nil
}

// ValidateDDLTarget checks a detached build receipt without opening relation files.
func ValidateDDLTarget(
	target DDLTarget,
	applied, sourceSchema uint64,
	validateImage func([]byte) (CatalogImage, error),
	catalogImageErr error,
) error {
	if applied == 0 || sourceSchema == 0 || sourceSchema == ^uint64(0) {
		return catalogImageErr
	}
	if target.NoOp {
		if len(target.Catalog) != 0 || target.Proof != (TargetProof{}) {
			return catalogImageErr
		}
		return nil
	}
	image, err := validateImage(target.Catalog)
	proof := target.Proof
	if err != nil || image.SchemaGeneration != sourceSchema+1 || proof.Catalog != image ||
		proof.SourceApplied != applied || proof.Membership != (durable.CheckpointMembershipWitness{}) ||
		proof.ApplyContract == ([32]byte{}) || proof.Relations.Witness == ([32]byte{}) ||
		proof.Witness != TargetProofDigest(proof) {
		return errors.Join(err, catalogImageErr)
	}
	return nil
}

// ValidateBuildRecord checks all invariants on a persisted DDLBuildRecord.
func ValidateBuildRecord(
	record DDLBuildRecord,
	maxSQLBytes int,
	validateImage func([]byte) (CatalogImage, error),
	conflictErr, catalogImageErr error,
) error {
	if record.Version != 1 || record.Operation == ([32]byte{}) || record.Applied == 0 ||
		record.SourceGeneration == 0 || record.SourceGeneration == ^uint64(0) || record.SourceDigest == ([32]byte{}) ||
		len(record.SQL) == 0 || len(record.SQL) > maxSQLBytes {
		return conflictErr
	}
	if record.Target.NoOp {
		if !record.Ready || len(record.Target.Catalog) != 0 || record.Target.Proof != (TargetProof{}) {
			return conflictErr
		}
		return nil
	}
	image, err := validateImage(record.Target.Catalog)
	if err != nil || image.SchemaGeneration != record.SourceGeneration+1 {
		return errors.Join(err, conflictErr)
	}
	if !record.Ready {
		if record.Target.Proof != (TargetProof{}) {
			return conflictErr
		}
		return nil
	}
	return ValidateDDLTarget(record.Target, record.Applied, record.SourceGeneration, validateImage, catalogImageErr)
}

// ReadBuildRecord reads and validates JournalName under root.
func ReadBuildRecord(
	root *os.Root,
	maxSQLBytes int,
	validateImage func([]byte) (CatalogImage, error),
	conflictErr, catalogImageErr error,
) (DDLBuildRecord, bool, error) {
	return ReadRecord(root, JournalName, journalDomain, conflictErr, func(r DDLBuildRecord) error {
		return ValidateBuildRecord(r, maxSQLBytes, validateImage, conflictErr, catalogImageErr)
	})
}

// WriteBuildRecord validates and atomically persists JournalName under root.
func WriteBuildRecord(
	root *os.Root,
	record DDLBuildRecord,
	maxSQLBytes int,
	validateImage func([]byte) (CatalogImage, error),
	conflictErr, catalogImageErr error,
) error {
	return WriteRecord(root, JournalName, journalDomain, record, conflictErr, func(r DDLBuildRecord) error {
		return ValidateBuildRecord(r, maxSQLBytes, validateImage, conflictErr, catalogImageErr)
	})
}

// ReadReadyBuild reads the ready non-noop build record for operation under directory.
func ReadReadyBuild(
	directory string,
	operation [32]byte,
	maxSQLBytes int,
	validateImage func([]byte) (CatalogImage, error),
	conflictErr, catalogImageErr error,
) (DDLBuildRecord, bool, error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return DDLBuildRecord{}, false, err
	}
	defer root.Close()
	record, found, err := ReadBuildRecord(root, maxSQLBytes, validateImage, conflictErr, catalogImageErr)
	if err != nil || !found || record.Operation != operation {
		return DDLBuildRecord{}, false, err
	}
	if !record.Ready || record.Target.NoOp {
		return DDLBuildRecord{}, false, conflictErr
	}
	return record, true, nil
}

// BuildSourceApplied returns the exact source cut of a retained build if raw
// matches its target catalog bytes.
func BuildSourceApplied(
	directory string,
	raw []byte,
	maxSQLBytes int,
	validateImage func([]byte) (CatalogImage, error),
	conflictErr, catalogImageErr error,
) (uint64, bool, error) {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return 0, false, err
	}
	defer root.Close()
	record, found, err := ReadBuildRecord(root, maxSQLBytes, validateImage, conflictErr, catalogImageErr)
	if err != nil || !found {
		return 0, false, err
	}
	if !bytes.Equal(record.Target.Catalog, raw) {
		return 0, false, nil
	}
	if !record.Ready || record.Target.NoOp {
		return 0, false, conflictErr
	}
	return record.Applied, true, nil
}

// ObserveRetainedBuild returns the immutable receipt of a retained build.
func ObserveRetainedBuild(
	directory string,
	operation [32]byte,
	maxSQLBytes int,
	validateImage func([]byte) (CatalogImage, error),
	conflictErr, catalogImageErr error,
) (RetainedBuildRecord, bool, error) {
	record, found, err := ReadReadyBuild(directory, operation, maxSQLBytes, validateImage, conflictErr, catalogImageErr)
	if err != nil || !found {
		return RetainedBuildRecord{}, false, err
	}
	return RetainedBuildRecord{
		Operation:              operation,
		SourceApplied:          record.Applied,
		SourceSchemaGeneration: record.SourceGeneration,
		SQL:                    record.SQL,
		Target:                 record.Target,
	}, true, nil
}

// ObserveJournaledBuild returns an exact ready build for operation matched
// against origin, selected lineage, or current catalog bytes.
func ObserveJournaledBuild(
	directory string,
	operation [32]byte,
	current []byte,
	maxSQLBytes int,
	deps ActivationDeps,
) (RetainedBuildRecord, bool, error) {
	var result RetainedBuildRecord
	record, found, err := ReadReadyBuild(directory, operation, maxSQLBytes, deps.ValidateImage, deps.Errors.DDLConflict, deps.Errors.CatalogImage)
	if err != nil || !found {
		return result, false, err
	}
	var candidates [][]byte
	if origin, selected, readErr := ReadLineageFile(directory, OriginName, deps.MaxCatalogBytes, deps.Errors.CatalogImage); readErr != nil {
		return result, false, readErr
	} else if selected {
		candidates = append(candidates, origin)
	}
	if lineage, selected, readErr := ReadLineage(directory, deps.Lineage); readErr != nil {
		return result, false, readErr
	} else if selected {
		candidates = append(candidates, lineage.Catalog)
	}
	if len(current) != 0 {
		candidates = append(candidates, current)
	}
	var sourceImage CatalogImage
	matched := false
	for _, candidate := range candidates {
		if sha256.Sum256(candidate) != record.SourceDigest {
			continue
		}
		image, openErr := deps.ValidateImage(candidate)
		if openErr == nil && image.SchemaGeneration == record.SourceGeneration {
			sourceImage, matched = image, true
			break
		}
	}
	if !matched {
		return result, false, deps.Errors.DDLConflict
	}
	return RetainedBuildRecord{
		Operation:                    operation,
		SourceApplied:                record.Applied,
		SourceSchemaGeneration:       record.SourceGeneration,
		SourceRelationManifestDigest: sourceImage.RelationManifestDigest,
		SQL:                          record.SQL,
		Target:                       record.Target,
	}, true, nil
}

// RemoveReservedImages removes unpublished target relation files and journals
// from TargetsDirectory under directory.
func RemoveReservedImages(
	directory string,
	storages []string,
	validateStorage func(string) error,
	conflictErr error,
) error {
	root, err := os.OpenRoot(filepath.Join(directory, TargetsDirectory))
	if err != nil {
		return err
	}
	defer root.Close()
	for _, storage := range storages {
		if validateStorage(storage) != nil {
			return conflictErr
		}
		for _, name := range []string{storage + ".vjc.rjournal", storage + ".vjc"} {
			info, err := root.Lstat(name)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil || !info.Mode().IsRegular() {
				return errors.Join(err, conflictErr)
			}
			if err := root.Remove(name); err != nil {
				return err
			}
		}
	}
	return SyncNamespaceDirectory(root, ".")
}

// JournalBuildHost exposes the narrow driver operations required by BuildJournaledTarget.
type JournalBuildHost interface {
	Valid() bool
	ReadBuildSource(expectedApplied uint64) (directory string, source []byte, generation uint64, unchanged bool, err error)
	RejectMutableShadow(directory string) error
	BuildTarget(ctx context.Context, expectedApplied uint64, text string, hasPrevious bool, previousCatalog []byte, onReserve func(raw []byte) error) (DDLTarget, error)
}

// BuildJournaledTarget reserves image identities before materialization and
// persists the exact certified result before returning.
func BuildJournaledTarget(
	ctx context.Context,
	operation [32]byte,
	expectedApplied uint64,
	text string,
	maxSQLBytes int,
	host JournalBuildHost,
	deps ActivationDeps,
) (DDLTarget, error) {
	conflictErr := deps.Errors.DDLConflict
	if !host.Valid() || ctx == nil || operation == ([32]byte{}) ||
		expectedApplied == 0 || len(text) == 0 || len(text) > maxSQLBytes {
		return DDLTarget{}, conflictErr
	}
	if err := ctx.Err(); err != nil {
		return DDLTarget{}, err
	}
	directory, source, generation, unchanged, err := host.ReadBuildSource(expectedApplied)
	if err != nil {
		return DDLTarget{}, err
	}
	if !unchanged {
		return DDLTarget{}, deps.Errors.TxConflict
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return DDLTarget{}, err
	}
	defer root.Close()
	lock, err := OpenRegular(root, JournalName+".lock", os.O_RDWR|os.O_CREATE, conflictErr)
	if err != nil {
		return DDLTarget{}, err
	}
	defer lock.Close()
	if err = storeio.LockWriter(lock); err != nil {
		return DDLTarget{}, err
	}
	defer storeio.UnlockWriter(lock)
	if err := host.RejectMutableShadow(directory); err != nil {
		return DDLTarget{}, err
	}
	previous, found, err := ReadBuildRecord(root, maxSQLBytes, deps.ValidateImage, conflictErr, deps.Errors.CatalogImage)
	if err != nil {
		return DDLTarget{}, err
	}
	sourceDigest := sha256.Sum256(source)
	if found && previous.Operation == operation {
		if expectedApplied < previous.Applied || previous.SQL != text {
			return DDLTarget{}, fmt.Errorf("%w: retained cut=%d requested=%d sql-match=%t",
				conflictErr, previous.Applied, expectedApplied, previous.SQL == text)
		}
		if previous.Applied == expectedApplied && previous.Ready {
			return previous.Target, nil
		}
		if previous.SourceGeneration != generation || previous.SourceDigest != sourceDigest {
			return DDLTarget{}, fmt.Errorf("rebase source changed generation-match=%t digest-match=%t: %w",
				previous.SourceGeneration == generation, previous.SourceDigest == sourceDigest, deps.Errors.TxConflict)
		}
		if previous.Ready {
			retainedImage, imageErr := deps.ValidateImage(previous.Target.Catalog)
			marker, staged, markerErr := ReadStageMarker(directory, deps.SyncDir, deps.Errors.CatalogImage)
			if imageErr != nil || markerErr != nil || staged && marker.SchemaGeneration >= retainedImage.SchemaGeneration {
				return DDLTarget{}, fmt.Errorf("%w: target already staged=%t: %v",
					conflictErr,
					staged && marker.SchemaGeneration >= retainedImage.SchemaGeneration,
					errors.Join(imageErr, markerErr))
			}
		}
	} else if found && (!previous.Ready || !previous.Target.NoOp &&
		(generation < previous.Target.Proof.Catalog.SchemaGeneration ||
			generation == previous.Target.Proof.Catalog.SchemaGeneration && sourceDigest != previous.Target.Proof.Catalog.Digest)) {
		return DDLTarget{}, conflictErr
	}
	record := DDLBuildRecord{
		Version:          1,
		Operation:        operation,
		Applied:          expectedApplied,
		SourceGeneration: generation,
		SourceDigest:     sourceDigest,
		SQL:              text,
	}
	onReserve := func(raw []byte) error {
		record.Target.Catalog = raw
		return WriteBuildRecord(root, record, maxSQLBytes, deps.ValidateImage, conflictErr, deps.Errors.CatalogImage)
	}
	target, err := host.BuildTarget(ctx, expectedApplied, text, found && previous.Operation == operation, previous.Target.Catalog, onReserve)
	if err != nil {
		return DDLTarget{}, err
	}
	record.Ready, record.Target = true, target
	if err := WriteBuildRecord(root, record, maxSQLBytes, deps.ValidateImage, conflictErr, deps.Errors.CatalogImage); err != nil {
		return DDLTarget{}, err
	}
	return target, nil
}
