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
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

const (
	extensionStoreFormatVersion uint16 = 1
	maxExtensionStoreBytes             = 4 << 20
)

var extensionStoreMagic = [8]byte{'V', 'D', 'B', 'E', 'X', 'T', 0, 0}

// DistributedExtensionStore persists enabled extension state across gateway
// restarts or shared cluster control-plane storage.
type DistributedExtensionStore interface {
	Load(ctx context.Context) ([]byte, error)
	Save(ctx context.Context, snapshot []byte) error
}

// FileExtensionStore is a crash-safe, SHA-256-checksummed canonical binary
// frame store for cluster extension state. Writes use temp-file + chmod(0600)
// + fsync + atomic rename + directory sync.
type FileExtensionStore struct {
	path string
	mu   sync.Mutex
}

var _ DistributedExtensionStore = (*FileExtensionStore)(nil)

// NewFileExtensionStore creates a FileExtensionStore persisted at path.
func NewFileExtensionStore(path string) (*FileExtensionStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("gateway: empty extension store path")
	}
	clean := filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("gateway: create extension store dir: %w", err)
	}
	return &FileExtensionStore{path: clean}, nil
}

func encodeExtensionStoreFrame(payload []byte) []byte {
	buf := make([]byte, 0, 8+2+4+len(payload)+sha256.Size)
	buf = append(buf, extensionStoreMagic[:]...)
	buf = binary.LittleEndian.AppendUint16(buf, extensionStoreFormatVersion)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = append(buf, payload...)
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	return buf
}

func decodeExtensionStoreFrame(raw []byte) ([]byte, error) {
	const headerLen = 8 + 2 + 4
	if len(raw) < headerLen+sha256.Size {
		return nil, fmt.Errorf("gateway: truncated extension store frame (%d bytes)", len(raw))
	}
	if len(raw) > maxExtensionStoreBytes {
		return nil, fmt.Errorf("gateway: extension store frame exceeds limit (%d bytes)", len(raw))
	}
	body := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], trailer) {
		return nil, fmt.Errorf("gateway: extension store checksum mismatch")
	}
	if !bytes.Equal(body[:8], extensionStoreMagic[:]) {
		return nil, fmt.Errorf("gateway: invalid extension store magic")
	}
	ver := binary.LittleEndian.Uint16(body[8:10])
	if ver != extensionStoreFormatVersion {
		return nil, fmt.Errorf("gateway: unsupported extension store version %d", ver)
	}
	n := int(binary.LittleEndian.Uint32(body[10:14]))
	if n < 0 || headerLen+n != len(body) {
		return nil, fmt.Errorf("gateway: invalid extension store payload length %d", n)
	}
	return bytes.Clone(body[headerLen : headerLen+n]), nil
}

// Load reads and verifies the checksummed extension snapshot from disk.
// Returns (nil, nil) if the store file does not yet exist.
func (s *FileExtensionStore) Load(ctx context.Context) ([]byte, error) {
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
		return nil, fmt.Errorf("gateway: read extension store %s: %w", s.path, err)
	}
	if len(raw) == 0 {
		return nil, nil
	}
	return decodeExtensionStoreFrame(raw)
}

// Save atomically persists snapshot with SHA-256 integrity framing.
func (s *FileExtensionStore) Save(ctx context.Context, snapshot []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(snapshot) > maxExtensionStoreBytes-64 {
		return fmt.Errorf("gateway: extension snapshot too large (%d bytes)", len(snapshot))
	}
	frame := encodeExtensionStoreFrame(snapshot)

	s.mu.Lock()
	defer s.mu.Unlock()

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("gateway: create extension store dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".extensions-*.tmp")
	if err != nil {
		return fmt.Errorf("gateway: create temp extension store: %w", err)
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("gateway: chmod temp extension store: %w", err)
	}
	if _, err := tmp.Write(frame); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("gateway: write temp extension store: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("gateway: fsync temp extension store: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("gateway: close temp extension store: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("gateway: publish extension store: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	success = true
	return nil
}

type clusterExtensionManager struct {
	mu    sync.Mutex
	mgr   *ext.Manager
	store DistributedExtensionStore
}

func (b *PostgreSQLBackend) extensionManager() *clusterExtensionManager {
	if b == nil {
		return &clusterExtensionManager{mgr: ext.NewManager()}
	}
	b.extensionsOnce.Do(func() {
		mgr := b.Extensions
		if mgr == nil {
			mgr = ext.NewManager()
		}
		store := b.ExtensionStore
		if store == nil {
			if fvs, ok := b.ViewStore.(*FileViewStore); ok && fvs != nil && fvs.path != "" {
				if sibling, err := NewFileExtensionStore(fvs.path + ".extensions"); err == nil {
					store = sibling
				}
			}
		}
		if store != nil {
			if raw, err := store.Load(context.Background()); err == nil && len(raw) > 0 {
				_ = mgr.Restore(raw)
			}
		}
		b.extensions = &clusterExtensionManager{
			mgr:   mgr,
			store: store,
		}
	})
	return b.extensions
}

func (m *clusterExtensionManager) createExtension(ctx context.Context, stmt *sqlast.CreateExtensionStmt) error {
	if stmt == nil {
		return fmt.Errorf("gateway: invalid CREATE EXTENSION descriptor")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var before []byte
	if m.store != nil {
		var err error
		before, err = m.mgr.Snapshot()
		if err != nil {
			return err
		}
	}

	err := m.mgr.CreateExtension(stmt.Name, ext.CreateOptions{
		IfNotExists: stmt.IfNotExists,
		Schema:      stmt.Schema,
		Version:     stmt.Version,
		Cascade:     stmt.Cascade,
	})
	if err != nil {
		return err
	}
	if m.store != nil {
		after, snapErr := m.mgr.Snapshot()
		if snapErr != nil {
			_ = m.mgr.Restore(before)
			return snapErr
		}
		if saveErr := m.store.Save(ctx, after); saveErr != nil {
			_ = m.mgr.Restore(before)
			return saveErr
		}
	}
	return nil
}

func (m *clusterExtensionManager) dropExtension(ctx context.Context, stmt *sqlast.DropExtensionStmt) error {
	if stmt == nil {
		return fmt.Errorf("gateway: invalid DROP EXTENSION descriptor")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var before []byte
	if m.store != nil {
		var err error
		before, err = m.mgr.Snapshot()
		if err != nil {
			return err
		}
	}

	var err error
	if stmt.IfExists {
		err = m.mgr.DropExtensionIfExists(stmt.Name, stmt.Cascade)
	} else {
		err = m.mgr.DropExtension(stmt.Name, stmt.Cascade)
	}
	if err != nil {
		return err
	}
	if m.store != nil {
		after, snapErr := m.mgr.Snapshot()
		if snapErr != nil {
			_ = m.mgr.Restore(before)
			return snapErr
		}
		if saveErr := m.store.Save(ctx, after); saveErr != nil {
			_ = m.mgr.Restore(before)
			return saveErr
		}
	}
	return nil
}

// queryExtensions is the extension Manager a session statement evaluates
// against: the backend's, which CREATE EXTENSION and DROP EXTENSION change.
func (s *postgresSession) queryExtensions() *ext.Manager {
	if s == nil || s.backend == nil {
		return nil
	}
	return s.backend.ExtensionManager()
}

// ExtensionManager returns this gateway backend's extension Manager.
func (b *PostgreSQLBackend) ExtensionManager() *ext.Manager {
	return b.extensionManager().mgr
}

// PGExtensionRows returns pg_catalog.pg_extension rows for b.
func (b *PostgreSQLBackend) PGExtensionRows() []ext.PGExtensionRow {
	return ext.PGExtensionRows(b.ExtensionManager())
}

// PGAvailableExtensionRows returns pg_catalog.pg_available_extensions rows for b.
func (b *PostgreSQLBackend) PGAvailableExtensionRows() []ext.PGAvailableExtensionRow {
	return ext.PGAvailableExtensionRows(b.ExtensionManager())
}

// QueryExtensionSQL executes a SQL SELECT against b's live extension catalog
// (pg_catalog.pg_extension, pg_catalog.pg_available_extensions) and enabled
// ext/ built-in scalar functions.
func (b *PostgreSQLBackend) QueryExtensionSQL(ctx context.Context, sqlText string, args ...any) (*query.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parsed, err := sqlast.ParseStatement(sqlText)
	if err != nil {
		return nil, err
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Select == nil {
		return nil, fmt.Errorf("gateway: QueryExtensionSQL expects a SELECT statement")
	}
	if expanded, ok := driver.ExpandVirtualPGExtensionStar(sqlText, parsed.Select); ok {
		if reparsed, pErr := sqlast.ParseStatement(expanded); pErr == nil && reparsed.Kind == sqlast.KindSelect && reparsed.Select != nil {
			sqlText = expanded
			parsed = reparsed
		}
	}
	stmt, err := query.PrepareParsedStatement(sqlText, parsed.Select)
	if err != nil {
		return nil, err
	}
	defer stmt.Release()

	exec := &query.Exec{
		Options: query.ExecOptions{
			Workers:    1,
			Extensions: b.ExtensionManager(),
		},
	}
	var src query.Source
	if deps, ok := virtualPGCatalogDeps(parsed.Select); ok && len(deps) > 0 {
		vdb, catalogFuncs, err := driver.BuildVirtualPGCatalogWithExtensions(nil, nil, nil, nil, b.ExtensionManager(), deps, "", "")
		if err != nil {
			return nil, err
		}
		exec.Options.CatalogFuncs = catalogFuncs
		driving := stmt.Table()
		if driving == "" {
			driving = deps[0]
		}
		src = query.FromDatabase(vdb.Snapshot(), driving)
	}
	if _, err := stmt.RunInto(exec, src, args); err != nil {
		return nil, err
	}
	return &exec.Result, nil
}
