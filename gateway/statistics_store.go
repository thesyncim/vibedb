package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibejson"
)

// DistributedStatisticsStore optionally persists ANALYZE table statistics
// durably across gateway restarts without modifying authoritative catalog
// generation numbers or wire/disk grammars.
type DistributedStatisticsStore interface {
	Load(ctx context.Context) ([]TableStatistics, error)
	Save(ctx context.Context, stats []TableStatistics) error
}

// FileStatisticsStore is a crash-safe, SHA-256-checksummed store for
// ANALYZE-collected distributed table statistics. Writes use temp-file +
// chmod(0600) + fsync + atomic rename + directory fsync.
type FileStatisticsStore struct {
	path string
	mu   sync.Mutex
}

// NewFileStatisticsStore creates a FileStatisticsStore persisted at path.
func NewFileStatisticsStore(path string) (*FileStatisticsStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("gateway: empty statistics store path")
	}
	clean := filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("gateway: create statistics store dir: %w", err)
	}
	return &FileStatisticsStore{path: clean}, nil
}

var statsStoreMagic = [8]byte{'V', 'D', 'B', 'S', 'T', 'A', 'T', 'S'}

const (
	statsStoreFormatVersion uint16 = 1
	statsStoreHeaderLen            = len(statsStoreMagic) + 2 + 4
)

func encodeStatisticsStoreFrame(stats []TableStatistics) ([]byte, error) {
	ordered := slices.Clone(stats)
	slices.SortFunc(ordered, func(a, b TableStatistics) int {
		return strings.Compare(a.Table, b.Table)
	})
	payload, err := vibejson.Marshal(&ordered)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 0, statsStoreHeaderLen+len(payload)+sha256.Size)
	buf = append(buf, statsStoreMagic[:]...)
	buf = binary.LittleEndian.AppendUint16(buf, statsStoreFormatVersion)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = append(buf, payload...)
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	return buf, nil
}

func decodeStatisticsStoreFrame(raw []byte) ([]TableStatistics, error) {
	if len(raw) < statsStoreHeaderLen+sha256.Size {
		return nil, fmt.Errorf("gateway: truncated statistics store frame (%d bytes)", len(raw))
	}
	body := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], trailer) {
		return nil, fmt.Errorf("gateway: statistics store checksum mismatch")
	}
	if !bytes.Equal(body[:8], statsStoreMagic[:]) {
		return nil, fmt.Errorf("gateway: invalid statistics store magic")
	}
	if ver := binary.LittleEndian.Uint16(body[8:10]); ver != statsStoreFormatVersion {
		return nil, fmt.Errorf("gateway: unsupported statistics store version %d", ver)
	}
	n := int(binary.LittleEndian.Uint32(body[10:14]))
	if statsStoreHeaderLen+n != len(body) {
		return nil, fmt.Errorf("gateway: statistics store payload length mismatch")
	}
	var stats []TableStatistics
	if err := vibejson.Unmarshal(body[statsStoreHeaderLen:], &stats); err != nil {
		return nil, err
	}
	return stats, nil
}

func (s *FileStatisticsStore) Load(ctx context.Context) ([]TableStatistics, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return decodeStatisticsStoreFrame(raw)
}

// fsyncDirHook syncs the directory of the statistics store. Tests override it
// to inject faults after the atomic rename.
var fsyncDirHook = fsyncDir

func (s *FileStatisticsStore) Save(ctx context.Context, stats []TableStatistics) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := encodeStatisticsStoreFrame(stats)
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".stats-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return err
	}
	cleanup = false
	if err := fsyncDirHook(dir); err != nil {
		return fmt.Errorf("gateway: sync statistics store directory %q: %w: %w", dir, ErrCommitOutcomeUnknown, err)
	}
	return nil
}

func (b *PostgreSQLBackend) loadPersistedStatistics() {
	if b == nil || b.StatsStore == nil || b.Executor == nil || b.Executor.catalog == nil {
		return
	}
	b.statsOnce.Do(func() {
		loaded, err := b.StatsStore.Load(context.Background())
		if err != nil || len(loaded) == 0 {
			return
		}
		if err := b.Executor.catalog.UpdateTableStatistics(loaded, nil); err == nil {
			b.Executor.InvalidatePlanCache()
		}
	})
}
