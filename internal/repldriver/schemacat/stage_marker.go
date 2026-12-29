package schemacat

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

var stageMagic = [8]byte{'V', 'D', 'B', 'S', 'T', 'G', 0, 0}
var stageChecksumDomain = []byte("vibedb/sql/schema-stage-marker/format-0\x00")

// EncodeStageMarker encodes marker into its canonical authenticated binary format.
func EncodeStageMarker(marker StageMarker, catalogImageErr error) ([]byte, error) {
	if marker.SchemaGeneration == 0 || marker.SourceApplied == 0 ||
		marker.Membership.Sequence == 0 || marker.Membership.Source == ([32]byte{}) ||
		marker.Membership.Target == ([32]byte{}) || marker.CatalogDigest == ([32]byte{}) ||
		marker.RelationWitness == ([32]byte{}) || marker.ApplyContract == ([32]byte{}) ||
		marker.Authorization == ([32]byte{}) || marker.TargetWitness == ([32]byte{}) ||
		len(marker.Storages) == 0 || len(marker.Storages) > replication.MaxRelationsPerBundle ||
		len(marker.SourceStorages) == 0 || len(marker.SourceStorages) > replication.MaxRelationsPerBundle {
		return nil, catalogImageErr
	}
	total := StageHeaderBytes + 32*(len(marker.Storages)+len(marker.SourceStorages)) + StageChecksumBytes
	raw := make([]byte, total)
	copy(raw[0:8], stageMagic[:])
	binary.LittleEndian.PutUint16(raw[8:10], 0)
	binary.LittleEndian.PutUint16(raw[10:12], uint16(len(marker.Storages)))
	binary.LittleEndian.PutUint32(raw[12:16], uint32(total))
	binary.LittleEndian.PutUint64(raw[16:24], marker.SchemaGeneration)
	binary.LittleEndian.PutUint64(raw[24:32], marker.SourceApplied)
	binary.LittleEndian.PutUint64(raw[32:40], marker.Membership.Sequence)
	copy(raw[40:72], marker.CatalogDigest[:])
	copy(raw[72:104], marker.RelationWitness[:])
	copy(raw[104:136], marker.Authorization[:])
	copy(raw[136:168], marker.ApplyContract[:])
	copy(raw[168:200], marker.Membership.Source[:])
	copy(raw[200:232], marker.Membership.Target[:])
	copy(raw[232:264], marker.TargetWitness[:])
	binary.LittleEndian.PutUint16(raw[264:266], uint16(len(marker.SourceStorages)))
	copy(raw[272:304], marker.PlacementDigest[:])
	at := StageHeaderBytes
	for i := range marker.Storages {
		if marker.Storages[i] == ([32]byte{}) {
			return nil, catalogImageErr
		}
		copy(raw[at:at+32], marker.Storages[i][:])
		at += 32
	}
	for i := range marker.SourceStorages {
		if marker.SourceStorages[i] == ([32]byte{}) {
			return nil, catalogImageErr
		}
		copy(raw[at:at+32], marker.SourceStorages[i][:])
		at += 32
	}
	h := sha256.New()
	_, _ = h.Write(stageChecksumDomain)
	_, _ = h.Write(raw[:at])
	_ = h.Sum(raw[at:at])
	return raw, nil
}

// DecodeStageMarker decodes and re-encodes raw to prove byte-level canonicity.
func DecodeStageMarker(raw []byte, catalogImageErr error) (StageMarker, error) {
	if len(raw) < StageHeaderBytes+StageChecksumBytes ||
		!bytes.Equal(raw[:8], stageMagic[:]) ||
		binary.LittleEndian.Uint16(raw[8:10]) != 0 ||
		binary.LittleEndian.Uint32(raw[12:16]) != uint32(len(raw)) {
		return StageMarker{}, catalogImageErr
	}
	count := int(binary.LittleEndian.Uint16(raw[10:12]))
	sourceCount := int(binary.LittleEndian.Uint16(raw[264:266]))
	if count == 0 || count > replication.MaxRelationsPerBundle || sourceCount == 0 ||
		sourceCount > replication.MaxRelationsPerBundle ||
		binary.LittleEndian.Uint16(raw[266:268]) != 0 ||
		binary.LittleEndian.Uint32(raw[268:272]) != 0 ||
		StageHeaderBytes+32*(count+sourceCount)+StageChecksumBytes != len(raw) {
		return StageMarker{}, catalogImageErr
	}
	checksumAt := len(raw) - StageChecksumBytes
	h := sha256.New()
	_, _ = h.Write(stageChecksumDomain)
	_, _ = h.Write(raw[:checksumAt])
	var checksum [sha256.Size]byte
	_ = h.Sum(checksum[:0])
	if !bytes.Equal(checksum[:], raw[checksumAt:]) {
		return StageMarker{}, catalogImageErr
	}
	marker := StageMarker{
		SchemaGeneration: binary.LittleEndian.Uint64(raw[16:24]),
		SourceApplied:    binary.LittleEndian.Uint64(raw[24:32]),
		Membership: durable.CheckpointMembershipWitness{
			Sequence: binary.LittleEndian.Uint64(raw[32:40]),
		},
		Storages:       make([][32]byte, count),
		SourceStorages: make([][32]byte, sourceCount),
	}
	copy(marker.CatalogDigest[:], raw[40:72])
	copy(marker.RelationWitness[:], raw[72:104])
	copy(marker.Authorization[:], raw[104:136])
	copy(marker.ApplyContract[:], raw[136:168])
	copy(marker.Membership.Source[:], raw[168:200])
	copy(marker.Membership.Target[:], raw[200:232])
	copy(marker.TargetWitness[:], raw[232:264])
	copy(marker.PlacementDigest[:], raw[272:304])
	at := StageHeaderBytes
	for i := range marker.Storages {
		copy(marker.Storages[i][:], raw[at:at+32])
		at += 32
	}
	for i := range marker.SourceStorages {
		copy(marker.SourceStorages[i][:], raw[at:at+32])
		at += 32
	}
	canonical, err := EncodeStageMarker(marker, catalogImageErr)
	if err != nil || !bytes.Equal(canonical, raw) {
		return StageMarker{}, errors.Join(err, catalogImageErr)
	}
	return marker, nil
}

// ReadStageMarker reads and validates StageMarkerName under dataDir.
func ReadStageMarker(dataDir string, syncDir func(string) error, catalogImageErr error) (StageMarker, bool, error) {
	root, err := os.OpenRoot(dataDir)
	if os.IsNotExist(err) {
		return StageMarker{}, false, nil
	}
	if err != nil {
		return StageMarker{}, false, err
	}
	defer root.Close()
	file, err := root.Open(StageMarkerName)
	if os.IsNotExist(err) {
		if removeErr := root.Remove(StageMarkerTemp); removeErr != nil && !os.IsNotExist(removeErr) {
			return StageMarker{}, false, removeErr
		} else if removeErr == nil {
			if syncErr := syncDir(dataDir); syncErr != nil {
				return StageMarker{}, false, syncErr
			}
		}
		return StageMarker{}, false, nil
	}
	if err != nil {
		return StageMarker{}, false, err
	}
	raw, err := io.ReadAll(io.LimitReader(file, int64(StageHeaderBytes+
		64*replication.MaxRelationsPerBundle+StageChecksumBytes+1)))
	err = errors.Join(err, file.Close())
	if err != nil {
		return StageMarker{}, false, err
	}
	marker, err := DecodeStageMarker(raw, catalogImageErr)
	return marker, err == nil, err
}

// AddStageProtection registers prepared target and draining source relation
// paths derived from the durable stage marker under dataDir.
func AddStageProtection(
	dataDir string,
	syncDir func(string) error,
	catalogImageErr error,
	protect func(path, reason string),
) error {
	marker, found, err := ReadStageMarker(dataDir, syncDir, catalogImageErr)
	if err != nil || !found {
		return err
	}
	for i := range marker.Storages {
		name := hex.EncodeToString(marker.Storages[i][:]) + ".vjc"
		protect(filepath.Join(dataDir, TargetsDirectory, name), "prepared schema target")
	}
	for i := range marker.SourceStorages {
		name := hex.EncodeToString(marker.SourceStorages[i][:]) + ".vjc"
		protect(filepath.Join(dataDir, SourcesDirectory, name), "draining schema source")
	}
	return nil
}

// WriteStageMarker atomically writes marker to StageMarkerName under dataDir,
// refusing to overwrite an unretired proof slot.
func WriteStageMarker(
	dataDir string,
	marker StageMarker,
	syncDir, syncHook func(string) error,
	proofRetired func(dir string, digest [32]byte, gen uint64) (bool, error),
	catalogImageErr error,
) error {
	raw, err := EncodeStageMarker(marker, catalogImageErr)
	if err != nil {
		return err
	}
	if existing, found, readErr := ReadStageMarker(dataDir, syncDir, catalogImageErr); readErr != nil {
		return readErr
	} else if found {
		existingRaw, encodeErr := EncodeStageMarker(existing, catalogImageErr)
		if encodeErr == nil && bytes.Equal(existingRaw, raw) {
			return FenceFiles(dataDir, catalogImageErr, syncDir, syncHook, StageMarkerName)
		}
		retired, err := proofRetired(dataDir, existing.CatalogDigest, existing.SchemaGeneration)
		if err != nil || !retired || marker.SchemaGeneration != existing.SchemaGeneration+1 {
			return errors.Join(err, catalogImageErr)
		}
	}
	return writeAtomicTempFile(dataDir, StageMarkerTemp, StageMarkerName, raw, syncDir, syncHook)
}

// ReadTargetCatalog reads and validates TargetCatalogName against expected.
func ReadTargetCatalog(
	dataDir string,
	expected CatalogImage,
	maxCatalogBytes int64,
	validateImage func([]byte) (CatalogImage, error),
	catalogImageErr error,
) ([]byte, error) {
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open(TargetCatalogName)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxCatalogBytes+1))
	err = errors.Join(readErr, file.Close())
	if err != nil {
		return nil, err
	}
	image, err := validateImage(raw)
	if err != nil || image != expected {
		return nil, errors.Join(err, catalogImageErr)
	}
	return raw[:len(raw):len(raw)], nil
}

// WriteTargetCatalog atomically persists the exact canonical target catalog
// bytes beside the membership marker.
func WriteTargetCatalog(
	dataDir string,
	raw []byte,
	expected CatalogImage,
	maxCatalogBytes int64,
	validateImage func([]byte) (CatalogImage, error),
	syncDir, syncHook func(string) error,
	proofRetired func(dir string, digest [32]byte, gen uint64) (bool, error),
	catalogImageErr error,
) error {
	image, err := validateImage(raw)
	if err != nil || image != expected {
		return errors.Join(err, catalogImageErr)
	}
	if existing, readErr := ReadTargetCatalog(dataDir, expected, maxCatalogBytes, validateImage, catalogImageErr); readErr == nil {
		if bytes.Equal(existing, raw) {
			return FenceFiles(dataDir, catalogImageErr, syncDir, syncHook, TargetCatalogName)
		}
		return catalogImageErr
	} else if !os.IsNotExist(readErr) {
		prior, found, err := ReadLineageFile(dataDir, TargetCatalogName, maxCatalogBytes, catalogImageErr)
		if err != nil || !found {
			return errors.Join(err, readErr)
		}
		old, err := validateImage(prior)
		if err != nil {
			return err
		}
		retired, err := proofRetired(dataDir, old.Digest, old.SchemaGeneration)
		if err != nil || !retired || expected.SchemaGeneration != old.SchemaGeneration+1 {
			return errors.Join(err, readErr)
		}
	}
	return writeAtomicTempFile(dataDir, TargetCatalogTemp, TargetCatalogName, raw, syncDir, syncHook)
}

// ParseStorageIDs decodes hex-encoded 32-byte storage identifiers.
func ParseStorageIDs(storages []string, catalogImageErr error) ([][32]byte, error) {
	result := make([][32]byte, len(storages))
	for i := range storages {
		if _, err := hex.Decode(result[i][:], []byte(storages[i])); err != nil {
			return nil, catalogImageErr
		}
	}
	return result, nil
}

func writeAtomicTempFile(dataDir, tempName, finalName string, raw []byte, syncDir, syncHook func(string) error) error {
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer root.Close()
	_ = root.Remove(tempName)
	file, err := root.OpenFile(tempName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		_, err = file.Write(raw)
	}
	if err == nil {
		err = file.Sync()
	}
	if file != nil {
		err = errors.Join(err, file.Close())
	}
	if err == nil {
		err = root.Rename(tempName, finalName)
	}
	if err == nil {
		err = SyncDirectory(dataDir, syncDir, syncHook)
	}
	return err
}
