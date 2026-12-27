package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/store/durable"
)

// StageImage stages an isolated image for the snapshot repository. The
// destination must be a new private catalog. The caller owns its cleanup.
func (s *Session) StageImage(ctx context.Context, dst string) error {
	return s.stageImage(ctx, dst, nil)
}
func (s *Session) stageImage(ctx context.Context, dst string, tail *JournalCursor) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.state != SessionIdle || s.conn.tx != nil {
		return ErrTransactionActive
	}
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(os.ErrExist, err)
	}
	if err := os.Mkdir(dst+".tables", 0700); err != nil {
		return err
	}
	d := s.conn.db
	if d == nil {
		return s.stageMemory(ctx, dst)
	}
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	if d.closed {
		return ErrDatabaseClosed
	}
	// A staged commit that failed partway leaves its tables half applied
	// until reopen rolls it forward; an image taken now would be torn.
	if err := d.stagedFailureError(); err != nil {
		return err
	}
	if d.bulkLoad || d.cluster != nil || d.catalog.ReplicatedShardStore != nil || d.catalog.ShardStore != nil || len(d.catalog.Sequences)+len(d.catalog.Roles)+len(d.catalog.Grants) > 0 {
		return errors.New("snapshot requires a standalone catalog without sequences or roles")
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	jobs, ok := d.jobs.Store.(*dbjob.FileStore)
	if !ok {
		return errors.New("expected local job ledger")
	}
	if err := jobs.CheckImageIdle(ctx); err != nil {
		return err
	}
	tables := make([]*durable.Table, 0, len(d.tables))
	for name, t := range d.tables {
		// Include every empty store in a live cursor’s initial cut. Otherwise the
		// first insert publishes a new file outside the cursor's journal set.
		if tail != nil && t.collection == nil {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := d.materializeLocked(name, nil); err != nil {
				return err
			}
		}
		if t.collection != nil {
			tables = append(tables, t.collection)
		}
	}
	block := imageblock.Borrow()
	defer block.Release()
	buf := block[:]
	copyFile := func(src, out string, optional bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, e := dbimage.StageCopy(src, out, buf)
		if optional && errors.Is(e, os.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		return f.Close()
	}
	return d.txnLog.WithImageCut(ctx, tables, func(marker string) error {
		if tail != nil {
			if err := tail.reset(d, jobs, nil); err != nil {
				return err
			}
		}
		if err := copyFile(d.path, dst, false); err != nil {
			return err
		}
		if err := jobs.StageImage(func(path string) error { return copyFile(path, dst+".jobs", true) }); err != nil {
			return err
		}
		dir := dst + ".tables"
		for _, name := range []string{"trigger_functions.json", "procedures.json"} {
			if err := copyFile(filepath.Join(d.dataDir, name), filepath.Join(dir, name), true); err != nil {
				return err
			}
		}
		if err := copyFile(marker, filepath.Join(dir, filepath.Base(marker)), true); err != nil {
			return err
		}
		for name, t := range d.tables {
			if t.collection == nil {
				continue
			}
			path := d.tablePath(name)
			out := filepath.Join(dir, filepath.Base(path))
			if err := copyFile(path, out, false); err != nil {
				return err
			}
			if err := copyFile(durable.RecoveryJournalPath(path), durable.RecoveryJournalPath(out), false); err != nil {
				return err
			}
		}
		return nil
	})
}

// Memory sessions are single-consumer. Borrow rows in bounded batches,
// re-deriving durable keys rather than assuming an in-memory key encoding.
func (s *Session) stageMemory(ctx context.Context, dst string) (err error) {
	tc := s.conn.temps
	if tc == nil || len(tc.tables) == 0 || len(tc.sequences)+len(tc.views) != 0 {
		return errors.New("expected in-memory tables without sequences or views")
	}
	d, e := openDatabase(dst)
	if e != nil {
		return e
	}
	defer func() {
		if d != nil {
			err = errors.Join(err, d.closeTerminal())
		}
	}()
	for name, t := range tc.tables {
		if t.syntheticPK || t.materialization != nil || t.meta.Columnar {
			return fmt.Errorf("unsupported in-memory snapshot layout for %q", name)
		}
		m := cloneTableMeta(t.meta)
		m.Materialized = false
		m.Storage, err = d.newStorageIdentityLocked()
		if err != nil {
			return err
		}
		d.catalog.Tables[name] = m
	}
	if mem := s.conn.memory; mem != nil {
		r := &mem.procedures
		r.mu.Lock()
		var raw []byte
		if snap := r.snap.Load(); snap != nil && len(snap.procs) > 0 {
			raw, err = marshalProcedures(snap.procs)
		}
		r.mu.Unlock()
		if err != nil {
			return err
		}
		if len(raw) > 0 {
			if err := atomicWriteFile(filepath.Join(d.dataDir, "procedures.json"), raw, d.directorySync); err != nil {
				return err
			}
		}
	}
	if mem := s.conn.memory; mem != nil && len(mem.triggerFunctions) != 0 {
		data, err := json.Marshal(triggerFunctionFile{Version: 1, Functions: mem.triggerFunctions})
		if err != nil {
			return err
		}
		if err := atomicWriteFile(filepath.Join(d.dataDir, "trigger_functions.json"), data, d.directorySync); err != nil {
			return err
		}
	}
	if _, err = d.persistCatalogLocked(); err != nil {
		return err
	}
	err = d.closeTerminal()
	d = nil
	if err != nil {
		return err
	}
	d, err = openDatabase(dst)
	if err != nil {
		return err
	}
	for name, t := range tc.tables {
		if t.rows.count == 0 {
			continue
		}
		target, e := d.materializeLocked(name, nil)
		if e != nil {
			return e
		}
		limits, e := tableMutationLimits(target)
		if e != nil {
			return e
		}
		batch := make([]seedDocument, 0, min(128, limits.MaxBatchDocuments))
		size := 0
		flush := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			err := target.collection.Update(func(w *durable.WriteBatch) error {
				for _, r := range batch {
					if e := w.Put([]byte(r.key), r.document); e != nil {
						return e
					}
				}
				return nil
			})
			clear(batch)
			batch = batch[:0]
			size = 0
			return err
		}
		for _, doc := range t.rows.all {
			key, e := tableDocumentKey(target, doc, limits.MaxKeyBytes)
			if e != nil {
				return e
			}
			if len(batch) > 0 && size+len(doc)+len(key) > limits.MaxBatchBytes {
				if e = flush(); e != nil {
					return e
				}
			}
			batch = append(batch, seedDocument{key: key, document: doc})
			size += len(key) + len(doc)
			if len(batch) == cap(batch) || size >= 256<<10 {
				if e = flush(); e != nil {
					return e
				}
			}
		}
		if len(batch) != 0 {
			if e = flush(); e != nil {
				return e
			}
		}
		if target.collection.Len() != uint64(t.rows.count) {
			return fmt.Errorf("snapshot key mismatch for %q", name)
		}
	}
	return nil
}

// ImageCursor belongs to one active capture loop. It retains only the
// last observed catalog epoch, job revision and generation per table.
// No registration or write-path counter is needed on the source.
type ImageCursor struct {
	epoch       *catalogLayoutEpoch
	revision    uint64
	index       bytemap.Table[uint32]
	generations []uint64
	initialized bool
}

// Changed samples before staging. A concurrent commit can cause one
// redundant capture, but can never be acknowledged by an older image.
// Reset the cursor on any failed publication.
func (c *ImageCursor) Changed(ctx context.Context, s *Session) (bool, error) {
	if err := s.ready(ctx); err != nil {
		return false, err
	}
	if s.state != SessionIdle || s.conn.tx != nil {
		return false, ErrTransactionActive
	}
	d := s.conn.db
	if d == nil {
		return true, nil
	}
	if err := rlockContext(ctx, &d.mu); err != nil {
		return false, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return false, ErrDatabaseClosed
	}
	if err := d.stagedFailureError(); err != nil {
		return false, err
	}
	jobs, ok := d.jobs.Store.(*dbjob.FileStore)
	if !ok {
		return false, errors.New("expected local job ledger")
	}
	rev, err := jobs.ImageRevision()
	if err != nil {
		return false, err
	}
	epoch := d.layoutEpoch.Load()
	changed := d.catalogWritePending || c.epoch != epoch || c.revision != rev || !c.initialized || c.index.Len() != len(d.tables)
	if c.epoch != epoch || !c.initialized {
		c.index.Reset()
		c.generations = c.generations[:0]
		c.initialized = true
	}
	for name, t := range d.tables {
		gen := t.collection.Generation()
		idx, ok := c.index.GetString(name)
		if !ok {
			changed = true
			c.index.PutString(name, uint32(len(c.generations)))
			c.generations = append(c.generations, gen)
			continue
		}
		if c.generations[idx] != gen {
			changed = true
			c.generations[idx] = gen
		}
	}
	c.epoch, c.revision = epoch, rev
	return changed, nil
}
