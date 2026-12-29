package schemacat

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// LineageDeps bundles the callbacks required by schema lineage operations.
type LineageDeps struct {
	MaxCatalogBytes int64
	CatalogImageErr error
	SyncDir         func(string) error
	SyncHook        func(string) error
	ReadCatalogFile func(string) ([]byte, bool, error)
	ValidateImage   func([]byte) (CatalogImage, error)
}

// ReadLineageFile reads a bounded regular file under directory.
func ReadLineageFile(directory, name string, maximum int64, catalogImageErr error) ([]byte, bool, error) {
	root, err := os.OpenRoot(directory)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maximum {
		return nil, false, errors.Join(err, catalogImageErr)
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, false, err
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, false, errors.Join(err, file.Close(), catalogImageErr)
	}
	raw, err := io.ReadAll(io.LimitReader(file, maximum+1))
	err = errors.Join(err, file.Close())
	if len(raw) > int(maximum) {
		err = errors.Join(err, catalogImageErr)
	}
	return raw, err == nil, err
}

// WriteLineageFile atomically replaces name under directory via temp/fsync/rename/dirsync.
func WriteLineageFile(directory, name string, raw []byte, syncDir, syncHook func(string) error) error {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	temp := name + ".tmp"
	if err := root.Remove(temp); err != nil && !os.IsNotExist(err) {
		return err
	}
	file, err := root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(raw)
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err == nil {
		err = root.Rename(temp, name)
	}
	if err == nil {
		err = SyncDirectory(directory, syncDir, syncHook)
	}
	return err
}

// EncodeLineage encodes a validated, drained schema lineage record.
func EncodeLineage(record Lineage, deps LineageDeps) ([]byte, error) {
	image, err := deps.ValidateImage(record.Catalog)
	if err != nil || record.Origin == ([32]byte{}) || record.Marker.CatalogDigest != image.Digest || record.Activation.TargetDigest != image.Digest {
		return nil, errors.Join(err, deps.CatalogImageErr)
	}
	transition, err := replicatedstate.OpenSchemaTransition(record.Activation.Command)
	m := record.Marker
	if err != nil || image.SchemaGeneration != transition.ToSchemaGeneration || image.RelationManifestDigest != transition.ToManifest ||
		m.SchemaGeneration != image.SchemaGeneration || m.Membership.Sequence == 0 ||
		m.Membership.Source == ([sha256.Size]byte{}) || m.Membership.Target == ([sha256.Size]byte{}) ||
		m.Authorization != transition.RequestDigest || m.ApplyContract != transition.ToApplyContract || m.PlacementDigest != transition.ToPlacementDigest {
		return nil, errors.Join(err, deps.CatalogImageErr)
	}
	marker, err := EncodeStageMarker(m, deps.CatalogImageErr)
	if err != nil {
		return nil, err
	}
	activation, err := EncodeActivation(record.Activation, deps.CatalogImageErr)
	if err != nil {
		return nil, err
	}
	lineageMaxBytes := deps.MaxCatalogBytes + (1 << 20)
	total := 56 + len(record.Catalog) + len(marker) + len(activation) + sha256.Size
	if int64(total) > lineageMaxBytes {
		return nil, deps.CatalogImageErr
	}
	raw := make([]byte, total)
	copy(raw, "VDBSLIN1")
	copy(raw[8:40], record.Origin[:])
	binary.LittleEndian.PutUint32(raw[40:44], uint32(len(record.Catalog)))
	binary.LittleEndian.PutUint32(raw[44:48], uint32(len(marker)))
	binary.LittleEndian.PutUint32(raw[48:52], uint32(len(activation)))
	at := 56
	at += copy(raw[at:], record.Catalog)
	at += copy(raw[at:], marker)
	at += copy(raw[at:], activation)
	digest := sha256.Sum256(raw[:at])
	copy(raw[at:], digest[:])
	return raw, nil
}

// ReadLineage reads, verifies, and re-validates LineageName against OriginName.
func ReadLineage(directory string, deps LineageDeps) (Lineage, bool, error) {
	var record Lineage
	lineageMaxBytes := deps.MaxCatalogBytes + (1 << 20)
	raw, found, err := ReadLineageFile(directory, LineageName, lineageMaxBytes, deps.CatalogImageErr)
	if err != nil || !found {
		return record, false, err
	}
	if len(raw) < 88 || string(raw[:8]) != "VDBSLIN1" || binary.LittleEndian.Uint32(raw[52:56]) != 0 {
		return record, false, deps.CatalogImageErr
	}
	catalogBytes := uint64(binary.LittleEndian.Uint32(raw[40:44]))
	markerBytes := uint64(binary.LittleEndian.Uint32(raw[44:48]))
	activationBytes := uint64(binary.LittleEndian.Uint32(raw[48:52]))
	if 88+catalogBytes+markerBytes+activationBytes != uint64(len(raw)) {
		return record, false, deps.CatalogImageErr
	}
	digest := sha256.Sum256(raw[:len(raw)-sha256.Size])
	if !bytes.Equal(digest[:], raw[len(raw)-sha256.Size:]) {
		return record, false, deps.CatalogImageErr
	}
	copy(record.Origin[:], raw[8:40])
	at := uint64(56)
	record.Catalog = raw[at : at+catalogBytes : at+catalogBytes]
	at += catalogBytes
	record.Marker, err = DecodeStageMarker(raw[at:at+markerBytes], deps.CatalogImageErr)
	if err != nil {
		return record, false, err
	}
	at += markerBytes
	record.Activation, err = DecodeActivation(raw[at:at+activationBytes], deps.CatalogImageErr)
	if err != nil {
		return record, false, err
	}
	canonical, err := EncodeLineage(record, deps)
	if err != nil || !bytes.Equal(canonical, raw) {
		return record, false, errors.Join(err, deps.CatalogImageErr)
	}
	origin, found, err := ReadLineageFile(directory, OriginName, deps.MaxCatalogBytes, deps.CatalogImageErr)
	if err != nil || !found || sha256.Sum256(origin) != record.Origin {
		return record, false, errors.Join(err, deps.CatalogImageErr)
	}
	if _, err := deps.ValidateImage(origin); err != nil {
		return record, false, err
	}
	return record, true, nil
}

// EnsureOrigin captures the immutable origin catalog before preparing membership.
func EnsureOrigin(path string, deps LineageDeps) error {
	raw, found, err := deps.ReadCatalogFile(path)
	if err != nil || !found {
		return fmt.Errorf("%w: retain lineage catalog found=%t: %v", deps.CatalogImageErr, found, err)
	}
	if _, err := deps.ValidateImage(raw); err != nil {
		return err
	}
	directory := path + ".tables"
	origin, found, err := ReadLineageFile(directory, OriginName, deps.MaxCatalogBytes, deps.CatalogImageErr)
	if err != nil {
		return err
	}
	if !found {
		lineageMaxBytes := deps.MaxCatalogBytes + (1 << 20)
		if _, exists, err := ReadLineageFile(directory, LineageName, lineageMaxBytes, deps.CatalogImageErr); err != nil || exists {
			return errors.Join(err, deps.CatalogImageErr)
		}
		return WriteLineageFile(directory, OriginName, raw, deps.SyncDir, deps.SyncHook)
	}
	if bytes.Equal(origin, raw) {
		return FenceFiles(directory, deps.CatalogImageErr, deps.SyncDir, deps.SyncHook, OriginName)
	}
	lineage, found, err := ReadLineage(directory, deps)
	if err != nil || !found || !bytes.Equal(lineage.Catalog, raw) {
		return errors.Join(err, deps.CatalogImageErr)
	}
	return FenceFiles(directory, deps.CatalogImageErr, deps.SyncDir, deps.SyncHook, OriginName, LineageName)
}

// ProofRetired reports whether the proof slot for (digest, generation) has been
// durably selected and drained.
func ProofRetired(directory string, digest [32]byte, generation uint64, deps LineageDeps) (bool, error) {
	if !strings.HasSuffix(directory, ".tables") {
		return false, deps.CatalogImageErr
	}
	lineage, found, err := SelectedLineage(strings.TrimSuffix(directory, ".tables"), deps)
	if err != nil || !found {
		return false, err
	}
	if lineage.Marker.CatalogDigest != digest || lineage.Marker.SchemaGeneration != generation {
		return false, nil
	}
	return true, nil
}

// RetainDrainedLineage advances the bounded lineage slot after a rollout target
// has been published and its source relation files drained.
func RetainDrainedLineage(path string, marker StageMarker, activation Activation, deps LineageDeps) error {
	raw, found, err := deps.ReadCatalogFile(path)
	if err != nil || !found {
		return errors.Join(err, deps.CatalogImageErr)
	}
	directory := path + ".tables"
	origin, found, err := ReadLineageFile(directory, OriginName, deps.MaxCatalogBytes, deps.CatalogImageErr)
	if err != nil || !found {
		return fmt.Errorf("%w: retain lineage origin found=%t: %v", deps.CatalogImageErr, found, err)
	}
	prior, exists, err := ReadLineage(directory, deps)
	if err != nil {
		return fmt.Errorf("read prior schema lineage: %w", err)
	}
	transition, err := replicatedstate.OpenSchemaTransition(activation.Command)
	if err != nil {
		return fmt.Errorf("open retained schema activation: %w", err)
	}
	source := origin
	if exists {
		if bytes.Equal(prior.Catalog, raw) && bytes.Equal(prior.Activation.Command, activation.Command) {
			return FenceFiles(directory, deps.CatalogImageErr, deps.SyncDir, deps.SyncHook, OriginName, LineageName)
		}
		source = prior.Catalog
	}
	sourceImage, err := deps.ValidateImage(source)
	wantCAS := CatalogCASDigest(sourceImage.Digest, activation.TargetDigest,
		transition.RequestDigest, transition.AuthorizationDigest)
	if err != nil || sourceImage.SchemaGeneration != transition.From.SchemaGeneration ||
		sourceImage.RelationManifestDigest != transition.FromManifest || wantCAS != transition.CatalogCASDigest {
		return fmt.Errorf("%w: drained lineage source generation=%d/%d manifest=%t catalog-cas=%t: %v",
			deps.CatalogImageErr, sourceImage.SchemaGeneration,
			transition.From.SchemaGeneration, sourceImage.RelationManifestDigest == transition.FromManifest,
			wantCAS == transition.CatalogCASDigest, err)
	}
	encoded, err := EncodeLineage(Lineage{Origin: sha256.Sum256(origin), Catalog: raw, Marker: marker, Activation: activation}, deps)
	if err != nil {
		return fmt.Errorf("encode retained schema lineage: %w", err)
	}
	if err := WriteLineageFile(directory, LineageName, encoded, deps.SyncDir, deps.SyncHook); err != nil {
		return fmt.Errorf("write retained schema lineage: %w", err)
	}
	return nil
}

// SelectedLineage returns the drained lineage record only when it matches the
// currently durable catalog bytes at path and all files are re-fenced.
func SelectedLineage(path string, deps LineageDeps) (Lineage, bool, error) {
	lineage, found, err := ReadLineage(path+".tables", deps)
	if err != nil || !found {
		return lineage, false, err
	}
	raw, found, err := deps.ReadCatalogFile(path)
	if err != nil || !found {
		return lineage, false, errors.Join(err, deps.CatalogImageErr)
	}
	if !bytes.Equal(lineage.Catalog, raw) {
		return lineage, false, nil
	}
	if err := FenceFiles(path+".tables", deps.CatalogImageErr, deps.SyncDir, deps.SyncHook, OriginName, LineageName); err != nil {
		return lineage, false, err
	}
	return lineage, true, FenceFiles(filepath.Dir(path), deps.CatalogImageErr, deps.SyncDir, deps.SyncHook, filepath.Base(path))
}
