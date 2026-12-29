package pitr

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson"
)

const (
	manifestFormatVersion = 1
	maxBackupChainDepth   = 1024

	prefixBlobs   = "blobs/sha256/"
	prefixBackups = "backups/"
	prefixWAL     = "wal/"
)

// ArtifactInput is an input file/chunk to be archived as part of a base backup.
type ArtifactInput struct {
	Path string
	Data []byte
}

// BackupArtifact describes a content-addressed artifact stored in a base backup.
type BackupArtifact struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// BaseBackupManifest describes a point-in-time base or incremental backup and
// its content-addressed artifacts. Encoded and decoded exclusively via
// github.com/thesyncim/vibejson.
type BaseBackupManifest struct {
	Version           int              `json:"version"`
	BackupID          string           `json:"backup_id"`
	BaseLSN           uint64           `json:"base_lsn"`
	TimestampUnixNano int64            `json:"timestamp_unix_nano"`
	BaseBackupID      string           `json:"base_backup_id,omitempty"`
	ParentBackupID    string           `json:"parent_backup_id,omitempty"`
	ChainDepth        uint32           `json:"chain_depth,omitempty"`
	ReusedChunkCount  uint64           `json:"reused_chunk_count,omitempty"`
	NewChunkCount     uint64           `json:"new_chunk_count,omitempty"`
	SavedBytes        uint64           `json:"saved_bytes,omitempty"`
	Artifacts         []BackupArtifact `json:"artifacts"`
}

// MarshalBaseBackupManifest encodes manifest using vibejson.
func MarshalBaseBackupManifest(manifest *BaseBackupManifest) ([]byte, error) {
	if err := validateManifest(manifest); err != nil {
		return nil, err
	}
	raw, err := vibejson.Marshal(manifest)
	if err != nil {
		return nil, fmt.Errorf("pitr: marshal base backup manifest: %w", err)
	}
	return raw, nil
}

// UnmarshalBaseBackupManifest decodes and validates a BaseBackupManifest using vibejson.
func UnmarshalBaseBackupManifest(raw []byte) (*BaseBackupManifest, error) {
	var manifest BaseBackupManifest
	if err := vibejson.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("%w: unmarshal base backup manifest: %v", ErrCorrupted, err)
	}
	if err := validateManifest(&manifest); err != nil {
		return nil, err
	}
	return &manifest, nil
}

func validateManifest(m *BaseBackupManifest) error {
	if m == nil {
		return fmt.Errorf("%w: nil manifest", ErrCorrupted)
	}
	if m.Version != manifestFormatVersion {
		return fmt.Errorf("%w: unsupported manifest version %d", ErrCorrupted, m.Version)
	}
	if err := validateBackupID(m.BackupID); err != nil {
		return fmt.Errorf("%w: %v", ErrCorrupted, err)
	}
	if m.ChainDepth > maxBackupChainDepth {
		return fmt.Errorf("%w: chain depth %d exceeds limit %d", ErrCorrupted, m.ChainDepth, maxBackupChainDepth)
	}
	if m.ChainDepth == 0 {
		if m.BaseBackupID != "" || m.ParentBackupID != "" {
			return fmt.Errorf("%w: full backup manifest must not set base/parent backup id", ErrCorrupted)
		}
	} else {
		if err := validateBackupID(m.BaseBackupID); err != nil {
			return fmt.Errorf("%w: invalid base_backup_id: %v", ErrCorrupted, err)
		}
		if err := validateBackupID(m.ParentBackupID); err != nil {
			return fmt.Errorf("%w: invalid parent_backup_id: %v", ErrCorrupted, err)
		}
		if m.ParentBackupID == m.BackupID || m.BaseBackupID == m.BackupID {
			return fmt.Errorf("%w: incremental backup %q cannot reference itself", ErrCorrupted, m.BackupID)
		}
		if m.ChainDepth == 1 && m.BaseBackupID != m.ParentBackupID {
			return fmt.Errorf("%w: depth-1 incremental %q base_backup_id %q != parent_backup_id %q",
				ErrCorrupted, m.BackupID, m.BaseBackupID, m.ParentBackupID)
		}
	}
	var seen bytemap.Set
	if len(m.Artifacts) > 0 {
		seen.Reserve(len(m.Artifacts))
	}
	for _, art := range m.Artifacts {
		if err := checkUniqueArtifactPath(&seen, art.Path, ErrCorrupted, ErrCorrupted); err != nil {
			return err
		}
		if !isValidSHA256Hex(art.SHA256) {
			return fmt.Errorf("%w: invalid artifact sha256 %q", ErrCorrupted, art.SHA256)
		}
		if art.SizeBytes < 0 {
			return fmt.Errorf("%w: negative artifact size %d", ErrCorrupted, art.SizeBytes)
		}
	}
	return nil
}

func checkUniqueArtifactPath(seen *bytemap.Set, path string, invalidErr, dupErr error) error {
	if err := ValidateKey(path); err != nil {
		return fmt.Errorf("%w: invalid artifact path %q", invalidErr, path)
	}
	if !seen.AddString(path) {
		return fmt.Errorf("%w: duplicate artifact path %q", dupErr, path)
	}
	return nil
}

func validateBackupID(id string) error {
	if id == "" || strings.ContainsAny(id, "/\\\x00") || id == "." || id == ".." {
		return fmt.Errorf("%w: invalid backup id %q", ErrInvalidKey, id)
	}
	return nil
}

func isValidSHA256Hex(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func blobObjectKey(sha256HexStr string) string {
	return prefixBlobs + sha256HexStr
}

func backupManifestObjectKey(baseLSN uint64, backupID string) string {
	return fmt.Sprintf("%s%020d-%s.json", prefixBackups, baseLSN, backupID)
}

func walSegmentObjectKey(firstLSN, lastLSN, segmentID uint64) string {
	return fmt.Sprintf("%s%020d-%020d-%020d.wal", prefixWAL, firstLSN, lastLSN, segmentID)
}

// ParseWALSegmentObjectKey parses the LSN range and segment ID of a WAL
// segment object key.
func ParseWALSegmentObjectKey(key string) (firstLSN, lastLSN, segmentID uint64, ok bool) {
	return parseWALSegmentObjectKey(key)
}

func parseWALSegmentObjectKey(key string) (firstLSN, lastLSN, segmentID uint64, ok bool) {
	// Canonical format from walSegmentObjectKey: "wal/%020d-%020d-%020d.wal" (62-byte body).
	if !strings.HasPrefix(key, prefixWAL) || !strings.HasSuffix(key, ".wal") {
		return 0, 0, 0, false
	}
	body := key[len(prefixWAL) : len(key)-len(".wal")]
	if len(body) != 62 || body[20] != '-' || body[41] != '-' {
		return 0, 0, 0, false
	}
	f, err := strconv.ParseUint(body[0:20], 10, 64)
	if err != nil || f == 0 {
		return 0, 0, 0, false
	}
	l, err := strconv.ParseUint(body[21:41], 10, 64)
	if err != nil || l < f {
		return 0, 0, 0, false
	}
	segID, err := strconv.ParseUint(body[42:62], 10, 64)
	if err != nil {
		return 0, 0, 0, false
	}
	return f, l, segID, true
}
