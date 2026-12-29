package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// ImageTable identifies a closed, checkpointed SQL file. Path is valid
// only during the staging callback. An empty path denotes a lazy empty table.
type ImageTable struct {
	dbimage.File
	meta *tableMeta
}

// Columnar reports whether the target must preserve columnar storage.
func (t ImageTable) Columnar() bool { return t.meta.Columnar }

// Triggers returns the frozen bindings for RF3 schema provisioning.
func (t ImageTable) Triggers() []TriggerInfo { return slices.Clone(t.meta.Triggers) }

// WithLocalImage holds the ordinary writer lock through recovery, checkpoint,
// staging and optional cutover. Pass an empty job for a read-only copy.
// The callback receives the procedure and trigger function catalogs from the same locked cut,
// or nil for absent catalogs.
// The catalog rename is the irrevocable decision. Its non-JSON prefix also fences
// binaries that predate promotion. A retry finishes the directory barrier after an ambiguous rename.
func WithLocalImage(path, job string, stage func(map[string]ImageTable, ImageProcedures, map[string]string) error) error {
	if job != "" && len(job) != 64 || stage == nil {
		return errors.New("invalid promotion job")
	}
	// Refusals name the operation: a job is a promotion, an empty job a snapshot capture.
	op := "promotion"
	if job == "" {
		op = "snapshot"
	}
	path, err := canonicalCatalogPath(path)
	if err != nil {
		return err
	}
	prefix := promotionMarker + job + "\n"
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxCatalogBytes+int64(len(prefix)) {
		return errors.Join(fmt.Errorf("%s requires an existing regular catalog", op), err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if job != "" && len(raw) >= len(prefix) && string(raw[:len(prefix)]) == prefix {
		if _, _, err := splitUnfencedCatalogCommit(raw[len(prefix):]); err != nil {
			return err
		}
		return syncDirectory(filepath.Dir(path))
	}
	d, err := openDatabase(path)
	if err != nil {
		return err
	}
	// This database was never published to sessions. Transfer ownership so
	// close can drain journals without releasing the exclusive catalog lock.
	lock := d.lockFile
	d.lockFile = nil
	defer func() { _ = storeio.UnlockWriter(lock); _ = lock.Close() }()
	// A snapshot restores the whole SQL catalog. RF3 currently imports
	// individual declarations and routines, which would silently omit the
	// graph definitions. Reject both offline and private online seeds
	// before staging can publish readiness or retire the source.
	if job != "" && d.catalog.PropertyGraphs.len() != 0 {
		return errors.Join(errors.New("promotion cannot migrate persistent property graphs: save the CREATE PROPERTY GRAPH statements and remove the bindings before promotion"), d.closeTerminal())
	}
	tables, err := d.imageTables(op)
	var functions *nameTable[string]
	if err == nil {
		functions, _, err = (&conn{db: d}).triggerFunctionCatalog()
		if err == nil {
			for _, t := range tables {
				for _, tr := range t.meta.Triggers {
					if functions.get(tr.Function) == "" {
						err = fmt.Errorf("missing trigger function %q", tr.Function)
					}
				}
			}
		}
	}
	var procedures ImageProcedures
	if err == nil {
		r, path := (&conn{db: d}).procedureRegistry()
		if err = r.load(path); err == nil {
			if snap := r.snap.Load(); snap != nil && len(snap.procs) > 0 {
				procedures = newImageProcedures(snap.procs)
			}
		}
	}
	if err = errors.Join(err, d.closeTerminal()); err != nil {
		return err
	}
	block := imageblock.Borrow()
	defer block.Release()
	buf := block[:]
	for name, t := range tables {
		if t.Path == "" {
			continue
		}
		f, e := os.Open(t.Path)
		if e != nil {
			return e
		}
		report, e := durable.Verify(f)
		if e = errors.Join(e, f.Close()); e != nil {
			return e
		}
		if !report.OK() {
			if len(report.Findings) > 0 {
				return fmt.Errorf("invalid table %q: %v", name, report.Findings[0])
			}
			return fmt.Errorf("invalid table %q", name)
		}
		t.Digest, e = dbimage.Digest(t.Path, buf)
		if e != nil {
			return e
		}
		tables[name] = t
	}
	if job != "" {
		raw, err = os.ReadFile(path)
		if err != nil {
			return err
		}
	}
	if err = stage(tables, procedures, newTriggerFunctionFile(functions).Functions); err != nil || job == "" {
		return err
	}
	return atomicWriteFile(path, append([]byte(prefix), raw...), syncDirectory)
}

// imageTables checks that the catalog fits a local image; op names the
// operation (promotion or snapshot) in refusals.
func (d *database) imageTables(op string) (map[string]ImageTable, error) {
	c := &d.catalog
	if c.Tables.len() == 0 || c.Views.len()+c.Sequences.len()+c.Roles.len()+c.Grants.len() != 0 || c.hasShardStore() || c.hasShardStoreFence() || c.hasReplicatedShardStore() {
		return nil, fmt.Errorf("%s requires a standalone tables-only catalog", op)
	}
	jobs, ok := d.jobs.Store.(*dbjob.FileStore)
	if !ok {
		return nil, errors.New("expected local job ledger")
	}
	if err := jobs.CheckImageIdle(context.Background()); err != nil {
		return nil, err
	}
	out := make(map[string]ImageTable, c.Tables.len())
	for name, t := range d.tables.all {
		if t == nil || t.meta == nil {
			return nil, fmt.Errorf("missing %s metadata for %q", op, name)
		}
		m := t.meta
		// CHECK and FOREIGN KEY rules travel in the declaration and are
		// compared with VerifyDeclaration before any member is prepared.
		if m.MaterializedView != nil {
			return nil, fmt.Errorf("unsupported %s layout for %q", op, name)
		}
		for _, idx := range m.Indexes {
			if idx.Unique || idx.Method != "" {
				return nil, fmt.Errorf("unsupported %s index %q", op, idx.Name)
			}
		}
		entry := ImageTable{meta: m}
		if t.collection != nil {
			entry.Path = d.tablePath(name)
			entry.Rows = t.collection.Len()
		}
		out[name] = entry
	}
	return out, nil
}
