package schemacat

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

var activationMagic = [8]byte{'V', 'D', 'B', 'S', 'A', 'C', 'T', 0}
var activationChecksumDomain = []byte("vibedb/sql/schema-activation/format-0\x00")
var catalogCASDomain = []byte("vibedb/sql/schema-catalog-cas/format-0\x00")

// CatalogCASDigest authenticates one exact canonical current catalog, prepared
// target, rollout request, and final authorization.
func CatalogCASDigest(
	currentDigest, targetDigest, requestDigest, authorizationDigest [sha256.Size]byte,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(catalogCASDomain)
	_, _ = h.Write(currentDigest[:])
	_, _ = h.Write(targetDigest[:])
	_, _ = h.Write(requestDigest[:])
	_, _ = h.Write(authorizationDigest[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

// ActivationDeps bundles the callbacks used by activation record operations.
type ActivationDeps struct {
	MaxCatalogBytes      int64
	Errors               Errors
	SyncDir              func(string) error
	SyncHook             func(string) error
	CanonicalCatalogPath func(string) (string, error)
	ReadCatalogFile      func(string) ([]byte, bool, error)
	ValidateImage        func([]byte) (CatalogImage, error)
	Lineage              LineageDeps
}

// EncodeActivation encodes record into its canonical authenticated binary format.
func EncodeActivation(record Activation, catalogImageErr error) ([]byte, error) {
	if record.TargetDigest == ([sha256.Size]byte{}) || len(record.Command) == 0 ||
		len(record.Command) > replicatedstate.MaxSchemaTransitionBytes {
		return nil, catalogImageErr
	}
	if _, err := replicatedstate.OpenSchemaTransition(record.Command); err != nil {
		return nil, errors.Join(err, catalogImageErr)
	}
	total := ActivationHeaderBytes + len(record.Command) + sha256.Size
	raw := make([]byte, total)
	copy(raw[:8], activationMagic[:])
	binary.LittleEndian.PutUint16(raw[10:12], uint16(len(record.Command)))
	binary.LittleEndian.PutUint32(raw[12:16], uint32(total))
	copy(raw[16:48], record.TargetDigest[:])
	binary.LittleEndian.PutUint64(raw[48:56], record.CommittedApplied)
	copy(raw[ActivationHeaderBytes:], record.Command)
	h := sha256.New()
	_, _ = h.Write(activationChecksumDomain)
	_, _ = h.Write(raw[:total-sha256.Size])
	_ = h.Sum(raw[total-sha256.Size : total-sha256.Size])
	return raw, nil
}

// DecodeActivation decodes and re-encodes raw to prove byte-level canonicity.
func DecodeActivation(raw []byte, catalogImageErr error) (Activation, error) {
	if len(raw) < ActivationHeaderBytes+sha256.Size ||
		!bytes.Equal(raw[:8], activationMagic[:]) ||
		binary.LittleEndian.Uint32(raw[12:16]) != uint32(len(raw)) {
		return Activation{}, catalogImageErr
	}
	commandBytes := int(binary.LittleEndian.Uint16(raw[10:12]))
	if commandBytes == 0 || commandBytes > replicatedstate.MaxSchemaTransitionBytes ||
		ActivationHeaderBytes+commandBytes+sha256.Size != len(raw) {
		return Activation{}, catalogImageErr
	}
	checksumAt := len(raw) - sha256.Size
	h := sha256.New()
	_, _ = h.Write(activationChecksumDomain)
	_, _ = h.Write(raw[:checksumAt])
	var checksum [sha256.Size]byte
	_ = h.Sum(checksum[:0])
	if !bytes.Equal(checksum[:], raw[checksumAt:]) {
		return Activation{}, catalogImageErr
	}
	record := Activation{Command: make([]byte, commandBytes)}
	copy(record.TargetDigest[:], raw[16:48])
	record.CommittedApplied = binary.LittleEndian.Uint64(raw[48:56])
	copy(record.Command, raw[ActivationHeaderBytes:checksumAt])
	canonical, err := EncodeActivation(record, catalogImageErr)
	if err != nil || !bytes.Equal(canonical, raw) {
		return Activation{}, errors.Join(err, catalogImageErr)
	}
	record.Command = record.Command[:len(record.Command):len(record.Command)]
	return record, nil
}

// ReadActivation reads and validates ActivationName under dataDir.
func ReadActivation(dataDir string, catalogImageErr error) (Activation, bool, error) {
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return Activation{}, false, err
	}
	defer root.Close()
	file, err := root.Open(ActivationName)
	if os.IsNotExist(err) {
		return Activation{}, false, nil
	}
	if err != nil {
		return Activation{}, false, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file,
		int64(ActivationHeaderBytes+replicatedstate.MaxSchemaTransitionBytes+sha256.Size+1)))
	err = errors.Join(readErr, file.Close())
	if err != nil {
		return Activation{}, false, err
	}
	record, err := DecodeActivation(raw, catalogImageErr)
	return record, err == nil, err
}

// WriteActivation writes record unless an unretired conflicting activation exists.
func WriteActivation(dataDir string, record Activation, deps ActivationDeps) error {
	catalogImageErr := deps.Errors.CatalogImage
	if existing, found, readErr := ReadActivation(dataDir, catalogImageErr); readErr != nil {
		return readErr
	} else if found {
		if existing.TargetDigest == record.TargetDigest && bytes.Equal(existing.Command, record.Command) {
			return FenceFiles(dataDir, catalogImageErr, deps.SyncDir, deps.SyncHook, ActivationName)
		}
		old, err := replicatedstate.OpenSchemaTransition(existing.Command)
		if err != nil {
			return err
		}
		retired, err := ProofRetired(dataDir, existing.TargetDigest, old.ToSchemaGeneration, deps.Lineage)
		next, openErr := replicatedstate.OpenSchemaTransition(record.Command)
		if err != nil || openErr != nil || !retired || next.From.SchemaGeneration != old.ToSchemaGeneration {
			return errors.Join(err, openErr, catalogImageErr)
		}
	}
	return ReplaceActivation(dataDir, record, deps.SyncDir, deps.SyncHook, catalogImageErr)
}

// ReplaceActivation atomically replaces ActivationName under dataDir.
func ReplaceActivation(dataDir string, record Activation, syncDir, syncHook func(string) error, catalogImageErr error) error {
	raw, err := EncodeActivation(record, catalogImageErr)
	if err != nil {
		return err
	}
	return writeAtomicTempFile(dataDir, ActivationTemp, ActivationName, raw, syncDir, syncHook)
}

// ActivationMatchesCatalog reports whether catalogPath matches its durable
// activation record without an already-selected drained lineage.
func ActivationMatchesCatalog(catalogPath string, deps ActivationDeps) (bool, error) {
	if _, selected, err := SelectedLineage(catalogPath, deps.Lineage); err != nil || selected {
		return false, err
	}
	raw, found, err := deps.ReadCatalogFile(catalogPath)
	if err != nil || !found {
		return false, err
	}
	record, activationFound, err := ReadActivation(catalogPath+".tables", deps.Errors.CatalogImage)
	if err != nil || !activationFound {
		return false, err
	}
	image, err := deps.ValidateImage(raw)
	if err != nil {
		return false, err
	}
	return record.TargetDigest == image.Digest, nil
}

// OpenActivation canonicalizes path, reads its activation record, and decodes
// its embedded Raft schema transition.
func OpenActivation(path string, deps ActivationDeps) (absolute string, record Activation, transition replicatedstate.SchemaTransitionView, found bool, err error) {
	absolute, err = deps.CanonicalCatalogPath(path)
	if err != nil {
		return "", record, transition, false, err
	}
	record, found, err = ReadActivation(absolute+".tables", deps.Errors.CatalogImage)
	if err != nil || !found {
		return absolute, record, transition, found, err
	}
	transition, err = replicatedstate.OpenSchemaTransition(record.Command)
	if err != nil {
		return absolute, record, transition, false, err
	}
	return absolute, record, transition, true, nil
}

// ReadValidatedCatalogImage reads and validates the canonical catalog image at path.
func ReadValidatedCatalogImage(path string, deps ActivationDeps) ([]byte, CatalogImage, error) {
	raw, found, err := deps.ReadCatalogFile(path)
	if err != nil || !found {
		return nil, CatalogImage{}, errors.Join(err, deps.Errors.CatalogImage)
	}
	image, err := deps.ValidateImage(raw)
	if err != nil {
		return nil, CatalogImage{}, err
	}
	return raw, image, nil
}

// FencePublished is a convenience helper wrapping FencePublishedCatalog with deps.
func FencePublished(path string, deps ActivationDeps) error {
	return FencePublishedCatalog(path, deps.Errors.CatalogImage, func(p string) (bool, error) {
		_, selected, err := SelectedLineage(p, deps.Lineage)
		return selected, err
	}, deps.SyncDir, deps.SyncHook)
}

// ObservePublishedTransition returns the authenticated command only when its
// target catalog is the currently durable catalog.
func ObservePublishedTransition(path string, deps ActivationDeps) (replicatedstate.SchemaTransitionView, bool, error) {
	absolute, record, transition, found, err := OpenActivation(path, deps)
	if err != nil || !found {
		return replicatedstate.SchemaTransitionView{}, found, err
	}
	_, image, err := ReadValidatedCatalogImage(absolute, deps)
	if err != nil {
		return replicatedstate.SchemaTransitionView{}, false, err
	}
	if image.SchemaGeneration == transition.From.SchemaGeneration &&
		image.RelationManifestDigest == transition.FromManifest &&
		CatalogCASDigest(image.Digest, record.TargetDigest,
			transition.RequestDigest, transition.AuthorizationDigest) == transition.CatalogCASDigest {
		// Persist-before-proposal is a normal restart cut. Only the exact CAS
		// source is an unpublished rollout; an unrelated catalog remains an error.
		return replicatedstate.SchemaTransitionView{}, false, nil
	}
	if image.Digest != record.TargetDigest ||
		image.SchemaGeneration != transition.ToSchemaGeneration ||
		image.RelationManifestDigest != transition.ToManifest {
		return replicatedstate.SchemaTransitionView{}, false, errors.Join(err, deps.Errors.CatalogImage)
	}
	if err := FencePublished(absolute, deps); err != nil {
		return replicatedstate.SchemaTransitionView{}, false, err
	}
	return transition, true, nil
}

// ObservePersistedTransition returns the exact prepared command, including at
// the crash cut after its Raft commit but before catalog publication.
func ObservePersistedTransition(path string, deps ActivationDeps) (replicatedstate.SchemaTransitionView, bool, error) {
	catalogImageErr := deps.Errors.CatalogImage
	absolute, record, transition, found, err := OpenActivation(path, deps)
	if err != nil || !found {
		return replicatedstate.SchemaTransitionView{}, found, err
	}
	marker, found, err := ReadStageMarker(absolute+".tables", deps.SyncDir, catalogImageErr)
	lineageSelected := false
	if err == nil && found && (marker.CatalogDigest != record.TargetDigest ||
		marker.SchemaGeneration != transition.ToSchemaGeneration ||
		marker.Authorization != transition.RequestDigest ||
		marker.ApplyContract != transition.ToApplyContract ||
		marker.PlacementDigest != transition.ToPlacementDigest) {
		lineage, selected, lineageErr := SelectedLineage(absolute, deps.Lineage)
		if lineageErr != nil || !selected ||
			!bytes.Equal(lineage.Activation.Command, record.Command) ||
			lineage.Activation.TargetDigest != record.TargetDigest {
			return replicatedstate.SchemaTransitionView{}, false,
				errors.Join(err, lineageErr, catalogImageErr)
		}
		marker, lineageSelected = lineage.Marker, true
	}
	if err != nil || !found || marker.CatalogDigest != record.TargetDigest ||
		marker.SchemaGeneration != transition.ToSchemaGeneration ||
		marker.Authorization != transition.RequestDigest ||
		marker.ApplyContract != transition.ToApplyContract ||
		marker.PlacementDigest != transition.ToPlacementDigest {
		return replicatedstate.SchemaTransitionView{}, false, errors.Join(err, catalogImageErr)
	}
	var raw []byte
	if lineageSelected {
		raw, found, err = deps.ReadCatalogFile(absolute)
		if err != nil || !found {
			return replicatedstate.SchemaTransitionView{}, false, errors.Join(err, catalogImageErr)
		}
	} else {
		root, openErr := os.OpenRoot(absolute + ".tables")
		if openErr != nil {
			return replicatedstate.SchemaTransitionView{}, false, openErr
		}
		file, openErr := root.Open(TargetCatalogName)
		if openErr != nil {
			return replicatedstate.SchemaTransitionView{}, false, errors.Join(openErr, root.Close())
		}
		raw, openErr = io.ReadAll(io.LimitReader(file, deps.MaxCatalogBytes+1))
		openErr = errors.Join(openErr, file.Close(), root.Close())
		if openErr != nil {
			return replicatedstate.SchemaTransitionView{}, false, openErr
		}
	}
	image, err := deps.ValidateImage(raw)
	if err != nil || image.Digest != record.TargetDigest ||
		image.SchemaGeneration != transition.ToSchemaGeneration ||
		image.RelationManifestDigest != transition.ToManifest {
		return replicatedstate.SchemaTransitionView{}, false, errors.Join(err, catalogImageErr)
	}
	if err := FenceFiles(absolute+".tables", catalogImageErr, deps.SyncDir, deps.SyncHook,
		ActivationName, StageMarkerName, TargetCatalogName); err != nil {
		return replicatedstate.SchemaTransitionView{}, false, err
	}
	return transition, true, nil
}

// ObservePersistedCut returns the source cut the activation was staged at and
// the Raft index its command committed at (zero until published).
func ObservePersistedCut(path string, command []byte, deps ActivationDeps) (sourceApplied, committedApplied uint64, err error) {
	record, marker, err := PersistedActivation(path, command, deps)
	if err != nil {
		return 0, 0, err
	}
	if record.CommittedApplied != 0 && record.CommittedApplied <= marker.SourceApplied {
		return 0, 0, deps.Errors.CatalogImage
	}
	return marker.SourceApplied, record.CommittedApplied, nil
}

// PersistedActivation validates and loads the persisted activation and marker
// matching command.
func PersistedActivation(path string, command []byte, deps ActivationDeps) (record Activation, marker StageMarker, err error) {
	catalogImageErr := deps.Errors.CatalogImage
	transition, found, err := ObservePersistedTransition(path, deps)
	if err != nil || !found || !bytes.Equal(transition.Bytes(), command) {
		return record, marker, errors.Join(err, catalogImageErr)
	}
	absolute, err := deps.CanonicalCatalogPath(path)
	if err != nil {
		return record, marker, err
	}
	dataDir := absolute + ".tables"
	record, found, err = ReadActivation(dataDir, catalogImageErr)
	if err != nil || !found || !bytes.Equal(record.Command, command) {
		return record, marker, errors.Join(err, catalogImageErr)
	}
	marker, found, err = ReadStageMarker(dataDir, deps.SyncDir, catalogImageErr)
	if err != nil || !found {
		return record, marker, errors.Join(err, catalogImageErr)
	}
	return record, marker, nil
}

// DrainPublishedSource observes or removes old source relation files after
// reauthenticating the activation, published catalog, stage marker, and
// finalized checkpoint membership transition.
func DrainPublishedSource(path string, command []byte, remove bool, deps ActivationDeps) (bool, error) {
	catalogImageErr := deps.Errors.CatalogImage
	absolute, err := deps.CanonicalCatalogPath(path)
	if err != nil || len(command) == 0 || len(command) > replicatedstate.MaxSchemaTransitionBytes {
		return false, errors.Join(err, catalogImageErr)
	}
	if lineage, selected, err := SelectedLineage(absolute, deps.Lineage); err != nil {
		return false, fmt.Errorf("observe selected schema lineage: %w", err)
	} else if selected && bytes.Equal(lineage.Activation.Command, command) {
		return true, nil
	}
	record, found, err := ReadActivation(absolute+".tables", catalogImageErr)
	if err != nil || !found || !bytes.Equal(record.Command, command) {
		return false, fmt.Errorf("%w: drain activation found=%t command=%t: %v",
			catalogImageErr, found, bytes.Equal(record.Command, command), err)
	}
	if _, active, observeErr := ObservePublishedTransition(path, deps); observeErr != nil || !active {
		return false, fmt.Errorf("%w: drain published active=%t: %v", catalogImageErr, active, observeErr)
	}
	marker, found, err := ReadStageMarker(absolute+".tables", deps.SyncDir, catalogImageErr)
	if err != nil || !found || len(marker.SourceStorages) == 0 {
		return false, fmt.Errorf("%w: drain marker found=%t source-storages=%d: %v",
			catalogImageErr, found, len(marker.SourceStorages), err)
	}
	if err := durable.ValidateSelectedCheckpointMembershipTransition(
		absolute+".tables", marker.Membership, marker.Authorization,
		record.CommittedApplied, sha256.Sum256(record.Command),
	); err != nil {
		return false, fmt.Errorf("validate selected drain checkpoint: %w", err)
	}
	root, err := os.OpenRoot(filepath.Join(absolute+".tables", SourcesDirectory))
	if err != nil {
		return false, fmt.Errorf("open drain source directory: %w", err)
	}
	defer root.Close()
	for _, storage := range marker.SourceStorages {
		if slices.Contains(marker.Storages, storage) {
			return false, fmt.Errorf("%w: drain source aliases target", catalogImageErr)
		}
		base := hex.EncodeToString(storage[:]) + ".vjc"
		for _, name := range [...]string{base, base + ".rjournal"} {
			_, statErr := root.Stat(name)
			if os.IsNotExist(statErr) {
				continue
			}
			if statErr != nil {
				return false, fmt.Errorf("stat drain source %q: %w", name, statErr)
			}
			if !remove {
				return false, nil
			}
			if err = root.Remove(name); err != nil && !os.IsNotExist(err) {
				return false, fmt.Errorf("remove drain source %q: %w", name, err)
			}
		}
	}
	if err = SyncDirectory(filepath.Join(absolute+".tables", SourcesDirectory), deps.SyncDir, deps.SyncHook); err != nil {
		return false, fmt.Errorf("fence drained source directory: %w", err)
	}
	if !remove {
		return false, nil
	}
	if err := RetainDrainedLineage(absolute, marker, record, deps.Lineage); err != nil {
		return false, fmt.Errorf("retain drained schema lineage: %w", err)
	}
	return true, nil
}

// ResolveCommittedTransition resolves an optional committed RF3 command alias
// against the persisted local activation command.
func ResolveCommittedTransition(
	transition replicatedstate.SchemaTransitionView,
	rawCommand []byte,
	committedRaw string,
	catalogImageErr error,
) ([]byte, replicatedstate.SchemaTransitionView, error) {
	if committedRaw == "" {
		return rawCommand, transition, nil
	}
	committed, committedErr := replicatedstate.OpenSchemaTransition([]byte(committedRaw))
	if committedErr != nil || !transition.SameChange(committed) {
		return nil, replicatedstate.SchemaTransitionView{}, errors.Join(committedErr, catalogImageErr)
	}
	return []byte(committedRaw), committed, nil
}

// PublishHost exposes the narrow locked operations needed by PublishCatalog.
type PublishHost interface {
	Valid() bool
	DataDir() string
	Path() string
	Lock()
	Unlock()
	CheckLocked() error
	ObserveSchemaTransition(command []byte) (applied uint64, committed bool, err error)
	HasCheckpointGroup() bool
	FinalizeMembershipTransition(membership durable.CheckpointMembershipWitness, authorization [32]byte, applied uint64, commandDigest [32]byte) error
	MarshalCatalogLocked() ([]byte, error)
	DirectorySync(dir string) error
	WrapCatalogEnvelope(raw []byte) []byte
	ReplaceCatalogFile(src, dst string) error
}

// PublishCatalog performs the exact old->new catalog CAS only after the
// persisted machine proves the authorized schema command is its final durable
// Raft entry.
func PublishCatalog(host PublishHost, deps ActivationDeps) (published bool, err error) {
	catalogImageErr := deps.Errors.CatalogImage
	if !host.Valid() {
		return false, deps.Errors.Closed
	}
	dataDir := host.DataDir()
	record, found, err := ReadActivation(dataDir, catalogImageErr)
	if err != nil || !found {
		return false, errors.Join(err, catalogImageErr)
	}
	transition, err := replicatedstate.OpenSchemaTransition(record.Command)
	if err != nil || record.TargetDigest == ([32]byte{}) {
		return false, errors.Join(err, catalogImageErr)
	}
	marker, markerFound, err := ReadStageMarker(dataDir, deps.SyncDir, catalogImageErr)
	if err != nil || !markerFound || marker.CatalogDigest != record.TargetDigest ||
		marker.PlacementDigest != transition.ToPlacementDigest ||
		marker.SourceApplied == ^uint64(0) {
		return false, errors.Join(err, catalogImageErr)
	}
	if err := FenceFiles(dataDir, catalogImageErr, deps.SyncDir, deps.SyncHook,
		ActivationName, StageMarkerName, TargetCatalogName); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return false, err
	}
	file, err := root.Open(TargetCatalogName)
	if err != nil {
		_ = root.Close()
		return false, err
	}
	targetRaw, err := io.ReadAll(io.LimitReader(file, deps.MaxCatalogBytes+1))
	err = errors.Join(err, file.Close(), root.Close())
	if err != nil {
		return false, err
	}
	targetImage, err := deps.ValidateImage(targetRaw)
	if err != nil || targetImage.Digest != record.TargetDigest ||
		targetImage.SchemaGeneration != transition.ToSchemaGeneration ||
		targetImage.RelationManifestDigest != transition.ToManifest {
		return false, errors.Join(err, catalogImageErr)
	}

	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return false, err
	}
	applied, committed, err := host.ObserveSchemaTransition(record.Command)
	if err != nil || !committed || applied <= marker.SourceApplied ||
		record.CommittedApplied != 0 && record.CommittedApplied != applied {
		return false, errors.Join(err, catalogImageErr)
	}
	if !host.HasCheckpointGroup() {
		return false, catalogImageErr
	}
	commandDigest := sha256.Sum256(record.Command)
	if record.CommittedApplied == 0 {
		// Restart opens the target against this index, so it must be durable
		// before the membership or the catalog names the target.
		record.CommittedApplied = applied
		if err := ReplaceActivation(dataDir, record, deps.SyncDir, deps.SyncHook, catalogImageErr); err != nil {
			return false, err
		}
	}
	if err := host.FinalizeMembershipTransition(
		marker.Membership, marker.Authorization, applied, commandDigest,
	); err != nil {
		return false, err
	}
	currentMemory, err := host.MarshalCatalogLocked()
	if err != nil {
		return false, err
	}
	path := host.Path()
	currentDisk, exists, err := deps.ReadCatalogFile(path)
	if err != nil || !exists ||
		!bytes.Equal(currentMemory, currentDisk) && !bytes.Equal(targetRaw, currentDisk) {
		return false, errors.Join(err, catalogImageErr)
	}
	currentDigest := sha256.Sum256(currentMemory)
	wantCAS := CatalogCASDigest(
		currentDigest, targetImage.Digest, transition.RequestDigest,
		transition.AuthorizationDigest,
	)
	if wantCAS != transition.CatalogCASDigest {
		return false, catalogImageErr
	}
	if bytes.Equal(targetRaw, currentDisk) {
		if err := host.DirectorySync(filepath.Dir(path)); err != nil {
			return true, errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
		return true, nil
	}
	envelopedTarget := host.WrapCatalogEnvelope(targetRaw)
	if int64(len(envelopedTarget)) > deps.MaxCatalogBytes {
		return false, fmt.Errorf(
			"%w: encoded catalog is %d bytes, maximum is %d",
			deps.Errors.CatalogTooLarge, len(envelopedTarget), deps.MaxCatalogBytes,
		)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".schema-*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err = tmp.Chmod(0o600); err == nil {
		_, err = tmp.Write(envelopedTarget)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return false, err
	}
	if err = host.ReplaceCatalogFile(tmpName, path); err != nil {
		return false, err
	}
	cleanup = false
	if err = host.DirectorySync(filepath.Dir(path)); err != nil {
		return true, errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	return true, nil
}

// PersistTransition verifies the stage marker and target catalog, fences them,
// and writes the durable activation record for command.
func PersistTransition(dataDir string, command []byte, deps ActivationDeps) error {
	catalogImageErr := deps.Errors.CatalogImage
	transition, err := replicatedstate.OpenSchemaTransition(command)
	if err != nil {
		return fmt.Errorf("persist schema transition decode: %w", err)
	}
	marker, found, err := ReadStageMarker(dataDir, deps.SyncDir, catalogImageErr)
	if err != nil || !found || marker.SchemaGeneration != transition.ToSchemaGeneration ||
		marker.CatalogDigest == ([32]byte{}) || marker.ApplyContract != transition.ToApplyContract ||
		marker.PlacementDigest != transition.ToPlacementDigest ||
		marker.SourceApplied != transition.SourceApplied ||
		marker.Authorization != transition.RequestDigest {
		return fmt.Errorf("persist schema transition stage marker found=%t generation=%t catalog=%t contract=%t placement=%t cut=%t request=%t: %w",
			found, marker.SchemaGeneration == transition.ToSchemaGeneration,
			marker.CatalogDigest != ([32]byte{}), marker.ApplyContract == transition.ToApplyContract,
			marker.PlacementDigest == transition.ToPlacementDigest,
			marker.SourceApplied == transition.SourceApplied,
			marker.Authorization == transition.RequestDigest,
			errors.Join(err, catalogImageErr))
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return fmt.Errorf("persist schema transition open target: %w", err)
	}
	file, err := root.Open(TargetCatalogName)
	if err != nil {
		_ = root.Close()
		return err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, deps.MaxCatalogBytes+1))
	err = errors.Join(readErr, file.Close(), root.Close())
	if err != nil {
		return fmt.Errorf("persist schema transition read target: %w", err)
	}
	image, err := deps.ValidateImage(raw)
	if err != nil || image.Digest != marker.CatalogDigest ||
		image.SchemaGeneration != marker.SchemaGeneration ||
		image.RelationManifestDigest != transition.ToManifest {
		return fmt.Errorf("persist schema transition target identity: %w", errors.Join(err, catalogImageErr))
	}
	if err := FenceFiles(dataDir, catalogImageErr, deps.SyncDir, deps.SyncHook,
		StageMarkerName, TargetCatalogName); err != nil {
		return fmt.Errorf("persist schema transition fence target: %w", err)
	}
	err = WriteActivation(dataDir, Activation{
		TargetDigest: marker.CatalogDigest, Command: command,
	}, deps)
	if err != nil {
		return fmt.Errorf("persist schema transition activation record: %w", err)
	}
	return nil
}

// ComputeCatalogCASDigest computes the CAS digest against the currently durable
// catalog file at path.
func ComputeCatalogCASDigest(
	path string,
	proof TargetProof,
	requestDigest, authorizationDigest [sha256.Size]byte,
	deps ActivationDeps,
) ([sha256.Size]byte, error) {
	raw, found, err := deps.ReadCatalogFile(path)
	if err != nil || !found {
		return [sha256.Size]byte{}, errors.Join(err, deps.Errors.CatalogImage)
	}
	currentDigest := sha256.Sum256(raw)
	return CatalogCASDigest(currentDigest, proof.Catalog.Digest, requestDigest, authorizationDigest), nil
}
