package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

// replaceTablePrimaryKeyLockedContext promotes a PK-less table (whose storage
// key is syntheticRowIDPath) to a declared 1..4 column PRIMARY KEY, validating
// NOT NULL and uniqueness across all existing rows and atomically rekeying the
// durable table when materialized.
func (d *database) replaceTablePrimaryKeyLockedContext(
	ctx context.Context,
	name string,
	pkPaths []*sqlast.PathExpr,
) error {
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	old, ok := d.tables.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if !isSyntheticRowID(old.meta.PrimaryKey) {
		return fmt.Errorf("%w: multiple primary keys for table %q are not allowed", ErrInvalidTableDefinition, name)
	}
	if len(pkPaths) == 0 || len(pkPaths) > maxPrimaryKeyColumns {
		return fmt.Errorf("%w: PRIMARY KEY requires between 1 and %d columns", ErrInvalidTableDefinition, maxPrimaryKeyColumns)
	}
	pointers := make([]string, len(pkPaths))
	primaries := make([]vibejson.CompiledPointer, len(pkPaths))
	var seenPtr bytemap.Set
	seenPtr.Reserve(len(pkPaths))
	var ptrBuf []byte
	for i, path := range pkPaths {
		if path == nil {
			return fmt.Errorf("%w: invalid PRIMARY KEY column", ErrInvalidTableDefinition)
		}
		ptrBuf = path.AppendPointer(ptrBuf[:0])
		if !seenPtr.Add(ptrBuf) {
			return fmt.Errorf("%w: duplicate PRIMARY KEY column %q", ErrInvalidTableDefinition, string(ptrBuf))
		}
		ptr := string(ptrBuf)
		compiled, err := vibejson.CompilePointer(ptr)
		if err != nil {
			return fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, err)
		}
		pointers[i] = ptr
		primaries[i] = compiled
	}
	if err := d.clusterRoutingState().ValidatePlacementLocality(name, pointers); err != nil {
		return err
	}

	const scalarTypes = store.SchemaBool | store.SchemaNumber | store.SchemaInteger | store.SchemaString
	var newSchema *store.Schema
	if old.meta.Schema != nil {
		fields := make([]store.SchemaField, len(old.meta.Schema.Fields))
		for i, f := range old.meta.Schema.Fields {
			fields[i] = store.SchemaField{
				Path:     f.Path,
				Types:    store.SchemaType(f.Types),
				Required: f.Required,
			}
		}
		for _, ptr := range pointers {
			found := false
			for i := range fields {
				if fields[i].Path != ptr {
					continue
				}
				found = true
				cleaned := fields[i].Types &^ store.SchemaNull
				if cleaned == 0 || cleaned&^scalarTypes != 0 {
					return fmt.Errorf("%w: PRIMARY KEY column %q has non-scalar type %s", ErrInvalidTableDefinition, ptr, fields[i].Types)
				}
				fields[i].Types = cleaned
				fields[i].Required = true
				break
			}
			if !found {
				return fmt.Errorf("%w: %q", query.ErrUndefinedColumn, strings.TrimPrefix(ptr, "/"))
			}
		}
		compiled, err := store.CompileSchema(store.SchemaDefinition{
			Root:   store.SchemaType(old.meta.Schema.Root),
			Fields: fields,
		})
		if err != nil {
			return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY: %w", err)
		}
		for _, ptr := range pointers {
			if err := validatePrimarySchema(ptr, compiled); err != nil {
				return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY: %w", err)
			}
		}
		newSchema = compiled
	}

	var primaryKeysMeta []string
	var compiledPrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		compiledPrimaries = primaries
	}

	// Fast path: table has not yet materialized durable storage (e.g. --schema-only).
	if old.collection == nil && old.file == nil {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		prevMeta := old.meta.clone()
		prevSchema := old.schema
		prevPrimary := old.primary
		prevPrimaries := old.primaries

		old.meta.PrimaryKey = pointers[0]
		old.meta.PrimaryKeys = primaryKeysMeta
		if newSchema != nil {
			nextSM := schemaMetaFrom(newSchema)
			nextSM.preserveFieldMetadata(prevMeta.Schema)
			old.meta.Schema = nextSM
			old.schema = newSchema
		}
		old.primary = primaries[0]
		old.primaries = compiledPrimaries
		old.meta.invalidateCompiledConstraints()

		published, err := d.persistCatalogLocked()
		if err != nil {
			if !published {
				old.meta = prevMeta
				d.catalog.Tables.set(name, prevMeta)
				old.schema = prevSchema
				old.primary = prevPrimary
				old.primaries = prevPrimaries
			} else {
				d.advanceLayoutEpochLocked()
			}
			return err
		}
		old.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
		return nil
	}

	// Populated table path: atomically build a replacement storage incarnation
	// rekeyed by the declared PRIMARY KEY while checking NOT NULL & uniqueness.
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if err := d.checkRetirementCapacityLocked(1); err != nil {
		return err
	}
	identity, err := d.newStorageIdentityLocked()
	if err != nil {
		return err
	}
	meta := old.meta.clone()
	meta.Storage = identity
	meta.PrimaryKey = pointers[0]
	meta.PrimaryKeys = primaryKeysMeta
	if newSchema != nil {
		meta.Schema = schemaMetaFrom(newSchema)
		meta.Schema.preserveFieldMetadata(old.meta.Schema)
	}
	meta.Materialized = false

	candidate := &table{
		meta:      meta,
		schema:    newSchema,
		primary:   primaries[0],
		primaries: compiledPrimaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY %q: %w", name, err)
	}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY %q: %w", name, err)
	}
	if err := d.buildRekeyedReplacementStorageLocked(ctx, name, old, candidate); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return errors.Join(err, d.discardTableStorageLocked(name, candidate))
	}

	return d.swapTableIncarnationLocked(name, old, candidate, false, "replaced table", " (unpublished replacement)", func() {
		d.primaryKeyRewrites.Add(1)
	})
}

func (d *database) buildRekeyedReplacementStorageLocked(
	ctx context.Context,
	name string,
	old *table,
	candidate *table,
) error {
	var tape []vibejson.IndexEntry
	// The replacement stays private until publishTableStorageLocked renames it
	// into place, so its bounded batches are deferred and fenced once.
	return d.buildReplacementStorageCoreLocked(
		ctx, old, candidate, true, true, "rekeyed SQL storage",
		func(collection *durable.Table, _, document []byte) (string, []byte, error) {
			if candidate.schema != nil {
				if valErr := validateDocument(candidate.schema, document, collection.MaxDocumentBytes(), &tape); valErr != nil {
					return "", nil, valErr
				}
			}
			newKey, keyErr := candidate.documentKey(document, collection.MaxKeyBytes())
			if keyErr != nil {
				return "", nil, keyErr
			}
			return newKey, append([]byte(nil), document...), nil
		},
		func(collection *durable.Table, copied uint64) error {
			// A repeated new key overwrites its earlier row, so the replacement
			// holds fewer rows than were copied exactly when the new key is not unique.
			if collection.Len() != copied {
				return fmt.Errorf("%w: table %q contains duplicate primary key values", ErrDuplicatePrimaryKey, name)
			}
			return nil
		},
	)
}
