package pageio

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
)

// WALSyncMethod selects the durability flush primitive used by DataSync and
// SyncDataFD across storage layers, matching PostgreSQL's wal_sync_method names.
type WALSyncMethod uint32

const (
	// WALSyncAuto resolves to DefaultWALSyncMethod (PostgreSQL's OS default).
	WALSyncAuto WALSyncMethod = iota
	// WALSyncFsync calls fsync(2).
	WALSyncFsync
	// WALSyncFdatasync calls fdatasync(2) on Linux (falls back to fsync on
	// platforms without distinct fdatasync durability semantics).
	WALSyncFdatasync
	// WALSyncFsyncWritethrough calls F_FULLFSYNC on Darwin to drain volatile
	// drive write caches, and fsync(2) on other platforms.
	WALSyncFsyncWritethrough
)

var configuredWALSyncMethod atomic.Uint32

func init() {
	if raw := strings.TrimSpace(os.Getenv("VIBEDB_WAL_SYNC_METHOD")); raw != "" {
		if m, err := ParseWALSyncMethod(raw); err == nil {
			_ = SetDefaultWALSyncMethod(m)
		}
	}
}

// ParseWALSyncMethod parses a PostgreSQL-compatible wal_sync_method setting:
// "auto" (or ""), "fsync", "fdatasync", or "fsync_writethrough".
func ParseWALSyncMethod(raw string) (WALSyncMethod, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return WALSyncAuto, nil
	case "fsync":
		return WALSyncFsync, nil
	case "fdatasync":
		return WALSyncFdatasync, nil
	case "fsync_writethrough":
		return WALSyncFsyncWritethrough, nil
	default:
		return WALSyncAuto, fmt.Errorf("pageio: invalid wal_sync_method %q (want auto, fsync, fdatasync, or fsync_writethrough)", raw)
	}
}

// DefaultWALSyncMethod returns PostgreSQL's platform default wal_sync_method:
// fdatasync on Linux, fsync on Darwin, Windows, and other targets.
func DefaultWALSyncMethod() WALSyncMethod {
	if runtime.GOOS == "linux" {
		return WALSyncFdatasync
	}
	return WALSyncFsync
}

// EffectiveWALSyncMethod returns the concrete process-wide WAL sync method
// currently used by DataSync and SyncDataFD.
func EffectiveWALSyncMethod() WALSyncMethod {
	m := WALSyncMethod(configuredWALSyncMethod.Load())
	if m == WALSyncAuto {
		return DefaultWALSyncMethod()
	}
	return m
}

// SetDefaultWALSyncMethod sets the process-wide WAL sync method used by
// DataSync and SyncDataFD. Passing WALSyncAuto resets to DefaultWALSyncMethod.
func SetDefaultWALSyncMethod(m WALSyncMethod) error {
	switch m {
	case WALSyncAuto, WALSyncFsync, WALSyncFdatasync, WALSyncFsyncWritethrough:
		configuredWALSyncMethod.Store(uint32(m))
		return nil
	default:
		return fmt.Errorf("pageio: unknown wal_sync_method %d", m)
	}
}

// String returns the canonical PostgreSQL wal_sync_method string. For
// WALSyncAuto, it returns DefaultWALSyncMethod().String().
func (m WALSyncMethod) String() string {
	switch m {
	case WALSyncAuto:
		return DefaultWALSyncMethod().String()
	case WALSyncFsync:
		return "fsync"
	case WALSyncFdatasync:
		return "fdatasync"
	case WALSyncFsyncWritethrough:
		return "fsync_writethrough"
	default:
		return fmt.Sprintf("WALSyncMethod(%d)", uint32(m))
	}
}
