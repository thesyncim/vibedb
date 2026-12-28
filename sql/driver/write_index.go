package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func (d *database) createIndexLocked(statement *query.DMLStatement) (sqldriver.Result, error) {
	return d.createIndexLockedContext(backgroundContext, statement, 0)
}

// validateIndexDefinition checks a lowered CREATE INDEX against the index
// family it declares: exact definitions compile as exact, USING tin
// definitions compile as tin. Routing by Kind keeps a tin definition from
// reaching the exact compiler, which rejects it as corruption-shaped, and
// keeps an exact definition from entering the tin catalog section.
func validateIndexDefinition(definition query.IndexDefinition) error {
	if definition.Definition.Kind == store.IndexTin {
		if _, err := store.CompileTinDefinition(definition.Definition); err != nil {
			return fmt.Errorf("vibedb: CREATE INDEX: %w", err)
		}
		return nil
	}
	if _, err := store.CompileExactIndex(definition.Definition); err != nil {
		return fmt.Errorf("vibedb: CREATE INDEX: %w", err)
	}
	return nil
}

// indexDefinitionMethod reports the catalog access-method spelling for a
// lowered CREATE INDEX: "tin" for full-text declarations, "" for exact.
func indexDefinitionMethod(definition query.IndexDefinition) string {
	if definition.Definition.Kind == store.IndexTin {
		return indexMethodTin
	}
	return ""
}

// compileReplicatedLocalIndex validates one local index definition for a
// replicated schema image, preserving its access method: exact definitions
// compile as exact, USING tin definitions compile as tin. Every replicated
// path must route through here; compiling by family keeps a tin declaration
// from failing closed as "not an exact index" or, worse, materializing as
// exact on a replica while the primary answers full text.
func compileReplicatedLocalIndex(definition store.IndexDefinition) (indexMeta, error) {
	if definition.Kind == store.IndexTin {
		if _, err := store.CompileTinDefinition(definition); err != nil {
			return indexMeta{}, err
		}
		return indexMeta{
			Name:   definition.Name,
			Paths:  append([]string(nil), definition.Paths...),
			Method: indexMethodTin,
		}, nil
	}
	compiled, err := store.CompileExactIndex(definition)
	if err != nil {
		return indexMeta{}, err
	}
	return indexMeta{
		Name: definition.Name, Paths: compiled.Specs[:compiled.N],
	}, nil
}

// createIndexContext keeps the catalog mutex only around validation and the
// final metadata publication. A materialized table delegates the expensive
// scan to durable.Table.CreateIndexContext, whose optimistic leaf
// reconciliation leaves concurrent SQL reads and writes running.
func (d *database) createIndexContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.createIndexContextJob(ctx, statement, 0)
}
func (d *database) createIndexContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if d.closed {
		d.mu.Unlock()
		return nil, sqldriver.ErrBadConn
	}
	if d.catalog.ReplicatedShardStore != nil {
		d.mu.Unlock()
		return nil, ErrDirectWriteFenced
	}
	if err := d.settleCatalogLocked(); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	definition, err := statement.LowerIndex()
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	t, exists := d.tables.find(definition.Table)
	if !exists {
		d.mu.Unlock()
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name,
			definition.Definition.Paths,
		); err != nil {
			d.mu.Unlock()
			return nil, err
		}
	}
	for _, index := range t.meta.Indexes {
		if index.Name == definition.Definition.Name {
			d.mu.Unlock()
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}
	if t.isColumnar() {
		defer d.mu.Unlock()
		return d.createIndexLockedContext(ctx, statement, jobID)
	}
	if jobID != 0 && t.collection != nil {
		if f, ok := d.jobs.Store.(*dbjob.FileStore); ok {
			if err := f.Flush(ctx); err != nil {
				d.mu.Unlock()
				return nil, err
			}
		}
	}
	if definition.Unique && t.collection != nil {
		defer d.mu.Unlock()
		return d.createUniqueIndexMaterializedLockedContext(
			ctx, definition, t, jobID,
		)
	}
	if t.collection == nil {
		defer d.mu.Unlock()
		return d.createIndexLockedContext(ctx, statement, jobID)
	}
	collection := t.collection
	if err := contextCheckpoint(ctx); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	d.mu.Unlock()

	_, err = collection.CreateIndexContext(ctx, definition.Definition)
	if err != nil {
		// CreateIndexContext observes cancellation only before its atomic
		// publication transaction, so a cancellation result proves no index was
		// committed. Return it before reacquiring the catalog lock: another DDL
		// may hold that lock while replacing this table, and cancellation must not
		// block again or be rewritten as a later serialization conflict.
		if cancelErr := contextCancellationError(ctx); cancelErr != nil &&
			errors.Is(err, cancelErr) {
			return nil, err
		}
	}
	// Catalog DDL may replace the table while the durable online build is
	// running without the catalog mutex. Check the exact object identity before
	// interpreting any durable result: retirement can deliberately close the
	// old table, and that implementation detail must surface as a logical
	// serialization conflict rather than ErrClosed. A second identity check is
	// still required under the publication lock below because replacement can
	// race this observation.
	d.mu.RLock()
	current, exists := d.tables.find(definition.Table)
	d.mu.RUnlock()
	if !exists || current != t {
		return nil, fmt.Errorf(
			"%w: table %q storage changed during CREATE INDEX",
			ErrTransactionConflict, definition.Table,
		)
	}
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		// The durable root may already expose the new index. Mirror whatever can
		// be observed, retain a pending SQL-catalog repair even if the poisoned
		// table cannot be snapshotted, and fence the retained/unknown layout
		// before returning the durability error.
		d.mu.Lock()
		if current, exists := d.tables.find(definition.Table); !exists || current != t {
			d.mu.Unlock()
			return nil, fmt.Errorf(
				"%w: table %q storage changed during CREATE INDEX",
				ErrTransactionConflict, definition.Table,
			)
		}
		_, _ = t.syncIndexMeta()
		d.catalogWritePending = true
		d.advanceLayoutEpochLocked()
		d.mu.Unlock()
		return nil, err
	}
	if errors.Is(err, store.ErrIndexExists) && definition.IfNotExists {
		err = nil
	}
	if errors.Is(err, store.ErrIndexExists) {
		return nil, fmt.Errorf(
			"%w: %q", ErrIndexExists, definition.Definition.Name,
		)
	}
	if errors.Is(err, durable.ErrIndexBuildInProgress) {
		return nil, fmt.Errorf(
			"%w: table %q", ErrIndexBuildInProgress, definition.Table,
		)
	}
	if err != nil {
		return nil, err
	}

	if err := lockContext(ctx, &d.mu); err != nil {
		// The durable catalog is already authoritative for this exact storage
		// incarnation. A canceled SQL metadata mirror is repaired on reopen or by
		// the next catalog settlement. If catalog DDL replaced the incarnation
		// while the online build ran, the committed index belongs only to retired
		// storage and must never be acknowledged as part of the current table.
		d.mu.Lock()
		if current, exists := d.tables.find(definition.Table); !exists || current != t {
			d.mu.Unlock()
			return nil, fmt.Errorf(
				"%w: table %q storage changed during CREATE INDEX",
				ErrTransactionConflict, definition.Table,
			)
		}
		_, _ = t.syncIndexMeta()
		d.catalogWritePending = true
		d.advanceLayoutEpochLocked()
		d.mu.Unlock()
		return nil, fmt.Errorf(
			"%w: durable index committed before SQL catalog cancellation: %v",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	defer d.mu.Unlock()
	if current, exists := d.tables.find(definition.Table); !exists || current != t {
		return nil, fmt.Errorf(
			"%w: table %q storage changed during CREATE INDEX",
			ErrTransactionConflict, definition.Table,
		)
	}
	// The durable index publication is already visible through snapshots of
	// this exact table object, even if refreshing or persisting its SQL mirror
	// fails below.
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	if _, syncErr := t.syncIndexMeta(); syncErr != nil {
		d.catalogWritePending = true
		return nil, fmt.Errorf(
			"%w: durable index committed before SQL catalog refresh: %v",
			durable.ErrCommitOutcomeUnknown, syncErr,
		)
	}
	published, persistErr := d.persistCatalogJobLocked(jobID)
	if persistErr != nil {
		d.catalogWritePending = !published
		if published {
			return nil, persistErr
		}
		return nil, fmt.Errorf(
			"%w: durable index committed before SQL catalog publication: %v",
			durable.ErrCommitOutcomeUnknown, persistErr,
		)
	}
	return result{}, nil
}

// createUniqueIndexMaterializedLockedContext holds db.mu across the durable
// build and SQL-catalog publication. Until the uniqueness bit is visible in
// the in-memory layout, that fence prevents an ordinary SQL writer from
// inserting a duplicate after durable validation but before metadata install.
// The durable alias also persists Unique, so crash recovery cannot downgrade a
// successfully published constraint when the SQL mirror trails it.
func (d *database) createUniqueIndexMaterializedLockedContext(
	ctx context.Context,
	definition query.IndexDefinition,
	t *table,
	jobID uint64,
) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	_, err := t.collection.CreateUniqueIndexContext(ctx, definition.Definition)
	if err != nil {
		if errors.Is(err, store.ErrUniqueIndexViolation) {
			return nil, fmt.Errorf(
				"%w: index %q found duplicate existing values",
				ErrUniqueConstraint, definition.Definition.Name,
			)
		}
		if errors.Is(err, store.ErrIndexExists) && definition.IfNotExists {
			return result{}, nil
		}
		if errors.Is(err, store.ErrIndexExists) {
			return nil, fmt.Errorf(
				"%w: %q", ErrIndexExists, definition.Definition.Name,
			)
		}
		if errors.Is(err, durable.ErrIndexBuildInProgress) {
			return nil, fmt.Errorf(
				"%w: table %q", ErrIndexBuildInProgress, definition.Table,
			)
		}
		if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			// The durable page catalog is authoritative for the Unique bit. Mirror
			// whatever is observable and retain a pending SQL-catalog repair.
			_, _ = t.syncIndexMeta()
			d.catalogWritePending = true
			d.advanceLayoutEpochLocked()
			return nil, err
		}
		return nil, err
	}

	// A nil durable result proves publication. Install the in-memory constraint
	// even if reading the durable catalog or persisting its SQL mirror fails;
	// subsequent SQL writes must remain fenced by the new invariant.
	t.meta.Indexes = append(t.meta.Indexes, indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: true,
	})
	if _, syncErr := t.syncIndexMeta(); syncErr != nil {
		d.catalogWritePending = true
		d.advanceLayoutEpochLocked()
		return nil, fmt.Errorf(
			"%w: durable unique index committed before SQL catalog refresh: %v",
			durable.ErrCommitOutcomeUnknown, syncErr,
		)
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	published, persistErr := d.persistCatalogJobLocked(jobID)
	if persistErr != nil {
		d.catalogWritePending = !published
		if published {
			return nil, persistErr
		}
		return nil, fmt.Errorf(
			"%w: durable unique index committed before SQL catalog publication: %v",
			durable.ErrCommitOutcomeUnknown, persistErr,
		)
	}
	return result{}, nil
}

func (d *database) createIndexLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	if d.catalog.ReplicatedShardStore != nil {
		return nil, ErrDirectWriteFenced
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		return nil, err
	}
	definition, err := statement.LowerIndex()
	if err != nil {
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		return nil, err
	}
	t, exists := d.tables.find(definition.Table)
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name,
			definition.Definition.Paths,
		); err != nil {
			return nil, err
		}
	}
	for _, index := range t.meta.Indexes {
		if index.Name == definition.Definition.Name {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}
	if t.collection != nil && !t.isColumnar() {
		return nil, errors.New(
			"vibedb: materialized CREATE INDEX reached the catalog-only path",
		)
	}
	proposed := append([]indexMeta(nil), t.meta.Indexes...)
	proposed = append(proposed, indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: definition.Unique,
		Method: indexDefinitionMethod(definition),
	})
	candidateMeta := t.meta.clone()
	candidateMeta.Indexes = proposed
	if err := durable.ValidateOptions((&table{
		meta: candidateMeta, schema: t.schema,
	}).durableOptions()); err != nil {
		return nil, fmt.Errorf(
			"vibedb: CREATE INDEX %q cannot be represented durably: %w",
			definition.Definition.Name, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	previous := t.meta.Indexes
	t.meta.Indexes = proposed
	if published, err := d.persistCatalogJobLocked(jobID); err != nil {
		if !published {
			t.meta.Indexes = previous
		} else {
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	return result{}, nil
}
