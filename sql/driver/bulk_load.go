package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrBulkLoadIncomplete reports that a database was left by a bulk load that
// never reached EndBulkLoad. Its table files were written without durability
// barriers, so their contents after a crash are undefined; the database must
// be deleted and the load repeated.
var ErrBulkLoadIncomplete = errors.New("vibedb: database was left by an interrupted bulk load")

// ErrBulkLoadState reports a BeginBulkLoad/EndBulkLoad call that does not
// match the database's bulk-load state.
var ErrBulkLoadState = errors.New("vibedb: invalid bulk load state")

// bulkLoadMarkerSuffix names the durable in-progress marker written beside the
// SQL catalog before any barrier is deferred and removed only after every
// table has been fenced again.
const bulkLoadMarkerSuffix = ".bulkload"

func bulkLoadMarkerPath(catalogPath string) string {
	return catalogPath + bulkLoadMarkerSuffix
}

// checkBulkLoadMarker fails closed when catalogPath carries a bulk-load
// marker. Every open path runs it after taking the catalog writer lock, so a
// live bulk load in another process is reported as a lock conflict instead.
func checkBulkLoadMarker(catalogPath string) error {
	marker := bulkLoadMarkerPath(catalogPath)
	if _, err := os.Lstat(marker); err == nil {
		return fmt.Errorf(
			"%w: %s exists; delete the database (%s, %s.tables) and run the import again",
			ErrBulkLoadIncomplete, marker, catalogPath, catalogPath,
		)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("vibedb: check bulk load marker %s: %w", marker, err)
	}
	return nil
}

// BeginBulkLoad switches the database into bulk-load mode for streaming
// importers that reach the driver connection through (*sql.Conn).Raw. See
// beginBulkLoadLocked.
func (c *conn) BeginBulkLoad(ctx context.Context) error {
	return c.db.beginBulkLoad(ctx)
}

// EndBulkLoad makes everything written since BeginBulkLoad durable and leaves
// bulk-load mode. See endBulkLoadLocked.
func (c *conn) EndBulkLoad(ctx context.Context) error {
	return c.db.endBulkLoad(ctx)
}

func (d *database) beginBulkLoad(ctx context.Context) error {
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	if d.closed {
		return sqldriver.ErrBadConn
	}
	return d.beginBulkLoadLocked()
}

// beginBulkLoadLocked starts a bulk load. The database must hold no tables: a
// crash before EndBulkLoad condemns every table file, so bulk mode never risks
// data that existed before the load. It writes and fences the marker (file
// and directory entry) before any barrier is deferred, then defers barriers on
// every table collection, now and as later DDL publishes new ones.
func (d *database) beginBulkLoadLocked() error {
	if d.bulkLoad {
		return fmt.Errorf("%w: bulk load already active", ErrBulkLoadState)
	}
	if d.catalog.ReplicatedShardStore != nil || d.catalog.ShardStore != nil {
		return fmt.Errorf("%w: bulk load requires a standalone database", ErrBulkLoadState)
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if len(d.catalog.Tables) != 0 {
		return fmt.Errorf(
			"%w: bulk load requires a database with no tables (found %d)",
			ErrBulkLoadState, len(d.catalog.Tables),
		)
	}
	marker := bulkLoadMarkerPath(d.path)
	file, err := os.OpenFile(marker, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("vibedb: create bulk load marker: %w", err)
	}
	_, writeErr := file.WriteString("vibedb bulk load in progress\n")
	syncErr := storeio.DataSync(file)
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return errors.Join(
			fmt.Errorf("vibedb: write bulk load marker: %w", err),
			os.Remove(marker),
		)
	}
	if err := d.directorySync(filepath.Dir(d.path)); err != nil {
		return errors.Join(
			fmt.Errorf("vibedb: fence bulk load marker: %w", err),
			os.Remove(marker),
		)
	}
	d.bulkLoad = true
	d.bulkDeferred = d.bulkDeferred[:0]
	for _, t := range d.tables {
		if t != nil && t.collection != nil {
			d.deferPublishedSyncsLocked(t.collection)
		}
	}
	return nil
}

func (d *database) endBulkLoad(ctx context.Context) error {
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	if d.closed {
		return sqldriver.ErrBadConn
	}
	return d.endBulkLoadLocked()
}

// endBulkLoadLocked restores barriers on every table collection and fences
// it at power-safe strength (a checkpoint plus F_FULLFSYNC on Darwin), fences
// the catalog and table directories, and only then removes the marker and
// fences its directory entry. Any failure leaves the marker, and with it the
// fail-closed open, in place.
func (d *database) endBulkLoadLocked() error {
	if !d.bulkLoad {
		return fmt.Errorf("%w: no bulk load active", ErrBulkLoadState)
	}
	// Every live table first, by name, then any other collection deferred
	// since BeginBulkLoad (hidden storage, or a table incarnation that DDL has
	// since replaced). A collection whose Close has completed was discarded or
	// superseded and is no longer part of the database.
	names := make([]string, 0, len(d.tables))
	for name, t := range d.tables {
		if t != nil && t.collection != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		if err := d.tables[name].collection.ResumeSyncs(); err != nil {
			return fmt.Errorf("vibedb: bulk load: make table %q durable: %w", name, err)
		}
	}
	for _, collection := range d.bulkDeferred {
		if !collection.SyncsDeferred() || collection.CloseCompleted() {
			continue
		}
		if err := collection.ResumeSyncs(); err != nil && !errors.Is(err, durable.ErrClosed) {
			return fmt.Errorf("vibedb: bulk load: make storage durable: %w", err)
		}
	}
	d.bulkDeferred = nil
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if _, err := os.Stat(d.dataDir); err == nil {
		if err := d.directorySync(d.dataDir); err != nil {
			return fmt.Errorf("vibedb: bulk load: fence table directory: %w", err)
		}
	}
	if err := d.directorySync(filepath.Dir(d.path)); err != nil {
		return fmt.Errorf("vibedb: bulk load: fence catalog directory: %w", err)
	}
	if err := os.Remove(bulkLoadMarkerPath(d.path)); err != nil {
		return fmt.Errorf("vibedb: bulk load: remove marker: %w", err)
	}
	if err := d.directorySync(filepath.Dir(d.path)); err != nil {
		return fmt.Errorf("vibedb: bulk load: fence marker removal: %w", err)
	}
	d.bulkLoad = false
	return nil
}

// deferPublishedSyncsLocked applies bulk-load barrier deferral to a collection
// that DDL has just published as a table's storage. DeferSyncs fails only for
// a closed collection, which a fresh publication never is.
func (d *database) deferPublishedSyncsLocked(collection *durable.Collection) {
	if d.bulkLoad && collection.DeferSyncs() == nil {
		d.bulkDeferred = append(d.bulkDeferred, collection)
	}
}
