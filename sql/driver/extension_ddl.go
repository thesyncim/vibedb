package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

const extensionsSidecarFilename = "extensions.json"

type preparedExtensionDDL struct {
	source string
	create *sqlast.CreateExtensionStmt
	drop   *sqlast.DropExtensionStmt
}

func (c *conn) prepareExtensionDDL(
	source string,
	tree *sqlast.Statement,
) (*preparedExtensionDDL, error) {
	prepared := &preparedExtensionDDL{source: source}
	switch tree.Kind {
	case sqlast.KindCreateExtension:
		if tree.CreateExtension == nil {
			return nil, fmt.Errorf("vibedb: invalid CREATE EXTENSION descriptor")
		}
		prepared.create = tree.CreateExtension
	case sqlast.KindDropExtension:
		if tree.DropExtension == nil {
			return nil, fmt.Errorf("vibedb: invalid DROP EXTENSION descriptor")
		}
		prepared.drop = tree.DropExtension
	default:
		return nil, fmt.Errorf("vibedb: statement is not extension DDL")
	}
	return prepared, nil
}

func (c *conn) execExtensionDDL(
	ctx context.Context,
	prepared *preparedExtensionDDL,
) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared extension DDL")
	}
	if c.tx != nil {
		return nil, ErrDDLInTransaction
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	mgr, err := c.db.extensionManagerLocked()
	if err != nil {
		return nil, err
	}
	before, snapErr := mgr.Snapshot()
	if snapErr != nil {
		return nil, snapErr
	}

	err = prepared.apply(mgr)
	if err != nil {
		return nil, err
	}

	if err := c.db.persistExtensionsLocked(mgr); err != nil {
		_ = mgr.Restore(before)
		return nil, err
	}
	return result{}, nil
}

func (d *database) extensionsFilePath() string {
	if d == nil || d.dataDir == "" {
		return ""
	}
	return filepath.Join(d.dataDir, extensionsSidecarFilename)
}

func (d *database) extensionManagerLocked() (*ext.Manager, error) {
	if d.extensions != nil {
		return d.extensions, nil
	}
	mgr := ext.NewManager()
	if path := d.extensionsFilePath(); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("vibedb: read extensions catalog %s: %w", path, err)
			}
		} else if len(raw) > 0 {
			if err := mgr.Restore(raw); err != nil {
				return nil, fmt.Errorf("vibedb: restore extensions catalog %s: %w", path, err)
			}
		}
	}
	d.extensions = mgr
	return mgr, nil
}

func (d *database) persistExtensionsLocked(mgr *ext.Manager) error {
	path := d.extensionsFilePath()
	if path == "" || mgr == nil {
		return nil
	}
	data, err := mgr.Snapshot()
	if err != nil {
		return fmt.Errorf("vibedb: snapshot extensions catalog: %w", err)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create extensions dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".extensions-*.tmp")
	if err != nil {
		return fmt.Errorf("vibedb: create temp extensions file: %w", err)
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
		return fmt.Errorf("vibedb: chmod temp extensions file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("vibedb: write temp extensions file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("vibedb: fsync temp extensions file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("vibedb: close temp extensions file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("vibedb: publish extensions catalog: %w", err)
	}
	if d.syncDir != nil {
		if err := d.syncDir(dir); err != nil {
			return fmt.Errorf("vibedb: sync extensions dir: %w", err)
		}
	}
	success = true
	return nil
}

// ExtensionManager returns this database's per-database extension Manager,
// loading persisted extension state on first access.
func (d *Database) ExtensionManager() *ext.Manager {
	if d == nil || d.connector == nil || d.connector.db == nil {
		return nil
	}
	db := d.connector.db
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	mgr, err := db.extensionManagerLocked()
	if err != nil {
		return nil
	}
	return mgr
}

// PGExtensionRows returns pg_catalog.pg_extension rows for d.
func (d *Database) PGExtensionRows() []ext.PGExtensionRow {
	return ext.PGExtensionRows(d.ExtensionManager())
}

// PGAvailableExtensionRows returns pg_catalog.pg_available_extensions rows for d.
func (d *Database) PGAvailableExtensionRows() []ext.PGAvailableExtensionRow {
	return ext.PGAvailableExtensionRows(d.ExtensionManager())
}

// ExtensionManager returns the extension Manager for s's database.
func (s *Session) ExtensionManager() *ext.Manager {
	if s == nil || s.conn == nil || s.conn.db == nil {
		return nil
	}
	db := s.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	mgr, err := db.extensionManagerLocked()
	if err != nil {
		return nil
	}
	return mgr
}

// PGExtensionRows returns pg_catalog.pg_extension rows for s's database.
func (s *Session) PGExtensionRows() []ext.PGExtensionRow {
	return ext.PGExtensionRows(s.ExtensionManager())
}

// PGAvailableExtensionRows returns pg_catalog.pg_available_extensions rows for s's database.
func (s *Session) PGAvailableExtensionRows() []ext.PGAvailableExtensionRow {
	return ext.PGAvailableExtensionRows(s.ExtensionManager())
}

func (prepared *preparedExtensionDDL) apply(mgr *ext.Manager) error {
	var err error
	switch {
	case prepared.create != nil:
		err = mgr.CreateExtension(prepared.create.Name, ext.CreateOptions{
			IfNotExists: prepared.create.IfNotExists,
			Schema:      prepared.create.Schema,
			Version:     prepared.create.Version,
			Cascade:     prepared.create.Cascade,
		})
	case prepared.drop != nil:
		if prepared.drop.IfExists {
			err = mgr.DropExtensionIfExists(prepared.drop.Name, prepared.drop.Cascade)
		} else {
			err = mgr.DropExtension(prepared.drop.Name, prepared.drop.Cascade)
		}
	default:
		return fmt.Errorf("vibedb: invalid extension DDL")
	}
	return err
}
