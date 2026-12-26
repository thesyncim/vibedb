package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// syntheticRowIDPath is the reserved internal primary-key pointer used when a
// CREATE TABLE omits a PRIMARY KEY (standard PostgreSQL pg_dump pre-data DDL).
// It is never added to meta.Schema.Fields, is hidden from pg_catalog /
// information_schema / TableInfo introspection, and can be promoted to a real
// PRIMARY KEY by a subsequent ALTER TABLE ... ADD CONSTRAINT ... PRIMARY KEY.
const syntheticRowIDPath = "/__vibedb_rowid"

const syntheticRowIDKeyBytes = 9

var syntheticRowIDCounter atomic.Uint64

func init() {
	seed := uint64(time.Now().UnixNano()) << 16
	if seed == 0 {
		seed = 1
	}
	syntheticRowIDCounter.Store(seed)
}

func isSyntheticRowID(primaryKey string) bool {
	return primaryKey == syntheticRowIDPath
}

func appendSyntheticRowIDKey(dst []byte) ([]byte, string) {
	start := len(dst)
	id := syntheticRowIDCounter.Add(1)
	dst = append(dst,
		0x01,
		byte(id>>56), byte(id>>48), byte(id>>40), byte(id>>32),
		byte(id>>24), byte(id>>16), byte(id>>8), byte(id),
	)
	return dst, byteview.String(dst[start:])
}

// normalizeSequenceName canonicalizes PostgreSQL regclass / sequence names
// emitted by pg_dump (e.g. "public.diplomas_id_seq", `"public"."seq"`, `"seq"`)
// into the bare sequence name stored in VibeDB's catalog. Unqualified names
// return verbatim with zero allocations.
func normalizeSequenceName(name string) string {
	if name == "" {
		return ""
	}
	needsWork := name[0] == ' ' || name[0] == '\t' || name[0] == '"' ||
		name[len(name)-1] == ' ' || name[len(name)-1] == '\t' || name[len(name)-1] == '"'
	if !needsWork {
		for i := 0; i < len(name); i++ {
			if name[i] == '.' || name[i] == '"' {
				needsWork = true
				break
			}
		}
	}
	if !needsWork {
		return name
	}
	s := strings.TrimSpace(name)
	if len(s) > 9 && strings.HasPrefix(s, `"public".`) {
		s = strings.TrimSpace(s[9:])
	} else if len(s) > 7 && strings.EqualFold(s[:7], "public.") {
		s = strings.TrimSpace(s[7:])
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		inner := s[1 : len(s)-1]
		if strings.Contains(inner, `""`) {
			return strings.ReplaceAll(inner, `""`, `"`)
		}
		return inner
	}
	return s
}

// extractNextvalSequenceName recognizes PostgreSQL pg_dump sequence defaults:
//
//	nextval('public.diplomas_id_seq'::regclass)
//	nextval('diplomas_id_seq')
//	pg_catalog.nextval('public.diplomas_id_seq'::pg_catalog.regclass)
//
// and returns the normalized sequence name for zero-alloc sequence default
// execution.
func extractNextvalSequenceName(defaultSQL string) (string, bool) {
	s := strings.TrimSpace(defaultSQL)
	if len(s) > 11 && strings.EqualFold(s[:11], "pg_catalog.") {
		s = strings.TrimSpace(s[11:])
	}
	if len(s) < 11 || !strings.EqualFold(s[:7], "nextval") {
		return "", false
	}
	s = strings.TrimSpace(s[7:])
	if len(s) < 4 || s[0] != '(' || s[len(s)-1] != ')' {
		return "", false
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if len(inner) < 2 || inner[0] != '\'' {
		return "", false
	}
	// Parse single-quoted literal with '' unescaping.
	var seq strings.Builder
	i := 1
	closed := false
	for i < len(inner) {
		if inner[i] == '\'' {
			if i+1 < len(inner) && inner[i+1] == '\'' {
				seq.WriteByte('\'')
				i += 2
				continue
			}
			i++
			closed = true
			break
		}
		seq.WriteByte(inner[i])
		i++
	}
	if !closed {
		return "", false
	}
	rest := strings.TrimSpace(inner[i:])
	if rest != "" {
		if !strings.HasPrefix(rest, "::") {
			return "", false
		}
		castTarget := strings.TrimSpace(rest[2:])
		if len(castTarget) > 11 && strings.EqualFold(castTarget[:11], "pg_catalog.") {
			castTarget = strings.TrimSpace(castTarget[11:])
		}
		if !strings.EqualFold(castTarget, "regclass") && !strings.EqualFold(castTarget, "text") {
			return "", false
		}
	}
	name := normalizeSequenceName(seq.String())
	if name == "" {
		return "", false
	}
	return name, true
}

func (c *conn) checkOwnerChangeAllowed(owner, action string) error {
	role := c.activeRole
	if role == "" {
		return nil
	}
	if owner != "" && role == owner {
		return nil
	}
	snap := c.db.rbac.Load()
	if snap != nil {
		if entry, ok := snap.lookupRole(role); ok && entry.superuser {
			return nil
		}
	}
	return superuserDeniedError(role, action)
}

func (c *conn) execComment(ctx context.Context, stmt *sqlast.CommentStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing COMMENT statement descriptor")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	return result{}, nil
}

func (c *conn) execAlterOwner(ctx context.Context, stmt *sqlast.AlterOwnerStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing ALTER OWNER statement descriptor")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if err := c.checkOwnerChangeAllowed(stmt.Owner, "ALTER "+stmt.ObjectKind+" OWNER TO"); err != nil {
		return nil, err
	}
	return result{}, nil
}

// Tables exposes catalog table metadata directly on the underlying driver
// connection so streaming importers (internal/pgdump) can unwrap it via
// (*sql.Conn).Raw without issuing metadata SQL queries.
func (c *conn) Tables(ctx context.Context) ([]TableInfo, error) {
	return (&Session{conn: c}).Tables(ctx)
}

// CopyBatchLimits reports the per-table durable write-batch limits (max rows
// and max bytes per atomic commit) so streaming bulk importers size commit
// chunks without ever overflowing table MaxBatchDocuments / MaxBatchBytes.
func (c *conn) CopyBatchLimits() (maxRows int, maxBytes int) {
	return store.MaxChunkDocuments, 16 << 20
}

// PrimaryKeyRewrites reports how many ALTER TABLE ADD PRIMARY KEY statements
// have rebuilt a populated table's storage under the new key since the
// database was opened. Adding a primary key to a table that holds no rows yet
// only updates the catalog and is not counted. Streaming importers read it
// through (*sql.Conn).Raw to report load orders that rewrite tables.
func (c *conn) PrimaryKeyRewrites() uint64 {
	return c.db.primaryKeyRewrites.Load()
}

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
	old, ok := d.tables[name]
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
	if err := d.cluster.validatePlacementLocality(name, pointers); err != nil {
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
		prevMeta := cloneTableMeta(old.meta)
		prevSchema := old.schema
		prevPrimary := old.primary
		prevPrimaries := old.primaries

		old.meta.PrimaryKey = pointers[0]
		old.meta.PrimaryKeys = primaryKeysMeta
		if newSchema != nil {
			nextSM := schemaMetaFrom(newSchema)
			preserveSchemaFieldMetadata(nextSM, prevMeta.Schema)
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
				d.catalog.Tables[name] = prevMeta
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
	meta := cloneTableMeta(old.meta)
	meta.Storage = identity
	meta.PrimaryKey = pointers[0]
	meta.PrimaryKeys = primaryKeysMeta
	if newSchema != nil {
		meta.Schema = schemaMetaFrom(newSchema)
		preserveSchemaFieldMetadata(meta.Schema, old.meta.Schema)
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
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return fmt.Errorf("vibedb: ALTER TABLE ADD PRIMARY KEY %q: %w", name, err)
	}
	if err := d.buildRekeyedReplacementStorageLocked(ctx, name, old, candidate); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return errors.Join(err, d.discardTableStorageLocked(name, candidate))
	}

	detachedOld := false
	adoptedCandidate := false
	if old.collection != nil {
		if d.txnLog == nil {
			return errors.Join(
				errors.New("vibedb: database transaction log is not open"),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		if err := d.txnLog.DetachTable(old.collection); err != nil {
			return errors.Join(
				fmt.Errorf("vibedb: detach replaced table %q from transaction log: %w", name, err),
				d.discardTableStorageLocked(name, candidate),
			)
		}
		detachedOld = true
		if candidate.collection == nil {
			adoptErr := d.txnLog.AdoptTable(old.collection)
			if adoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
			return errors.Join(
				errors.New("vibedb: replacement table has no durable table"),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		if err := d.txnLog.AdoptTable(candidate.collection); err != nil {
			adoptErr := d.txnLog.AdoptTable(old.collection)
			if adoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
			return errors.Join(
				fmt.Errorf("vibedb: attach replacement table %q to transaction log: %w", name, err),
				adoptErr,
				d.discardTableStorageLocked(name, candidate),
			)
		}
		adoptedCandidate = true
	}

	oldMeta := d.catalog.Tables[name]
	oldPath := d.tablePathForMeta(oldMeta)
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	d.catalog.Tables[name] = meta
	d.tables[name] = candidate
	d.retired = append(d.retired, retiredTable{
		name:       name,
		path:       oldPath,
		journal:    durable.RecoveryJournalPath(oldPath),
		file:       old.file,
		collection: old.collection,
	})
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		d.catalog.Tables[name] = oldMeta
		d.tables[name] = old
		d.retired = d.retired[:retiredBefore]
		d.catalogWritePending = previousPending
		var candidateDetachErr error
		if adoptedCandidate {
			candidateDetachErr = d.txnLog.DetachTable(candidate.collection)
		}
		var oldAdoptErr error
		if detachedOld {
			oldAdoptErr = d.txnLog.AdoptTable(old.collection)
			if oldAdoptErr != nil {
				d.retainTxnReattachLocked(old.collection)
			}
		}
		if candidateDetachErr != nil {
			d.retired = append(d.retired, retiredTable{
				name:       name + " (unpublished replacement)",
				path:       d.tablePathForMeta(candidate.meta),
				journal:    durable.RecoveryJournalPath(d.tablePathForMeta(candidate.meta)),
				file:       candidate.file,
				collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return errors.Join(persistErr, candidateDetachErr, oldAdoptErr)
		}
		return errors.Join(persistErr, oldAdoptErr, d.discardTableStorageLocked(name, candidate))
	}
	d.advanceLayoutEpochLocked()
	d.primaryKeyRewrites.Add(1)
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func (d *database) buildRekeyedReplacementStorageLocked(
	ctx context.Context,
	name string,
	old *table,
	candidate *table,
) error {
	if err := d.ensureDataDir(); err != nil {
		return err
	}
	path := d.tablePathForMeta(candidate.meta)
	file, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(path)+".tmp-",
	)
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	collection, err := durable.Create(file, durableOptions(candidate))
	// The replacement stays private until publishTableStorageLocked renames it
	// into place, so its bounded batches need no per-batch barrier: they are
	// deferred and ResumeSyncs fences the whole file once before publication.
	if err == nil {
		err = collection.DeferSyncs()
	}
	var copied uint64
	if err == nil && old.collection != nil {
		var snapshot *durable.Snapshot
		snapshot, err = old.collection.Snapshot()
		if err == nil {
			batch := make([]seedDocument, 0, collection.MaxBatchDocuments())
			batchBytes := 0
			var tape []vibejson.IndexEntry
			flush := func() error {
				if len(batch) == 0 {
					return nil
				}
				if candidate.isColumnar() {
					if putErr := putColumnarSeeds(candidate, collection, batch); putErr != nil {
						return putErr
					}
				} else if updateErr := collection.Update(func(write *durable.WriteBatch) error {
					for i := range batch {
						if putErr := write.Put([]byte(batch[i].key), batch[i].document); putErr != nil {
							return putErr
						}
					}
					return nil
				}); updateErr != nil {
					return updateErr
				}
				for i := range batch {
					batch[i] = seedDocument{}
				}
				batch = batch[:0]
				batchBytes = 0
				return nil
			}
			err = rangeTableSnapshotRaw(old, snapshot, collection.MaxKeyBytes(), func(_, document []byte) error {
				if checkpointErr := contextCheckpoint(ctx); checkpointErr != nil {
					return checkpointErr
				}
				if candidate.schema != nil {
					if valErr := validateDocument(candidate.schema, document, collection.MaxDocumentBytes(), &tape); valErr != nil {
						return valErr
					}
				}
				newKey, keyErr := tableDocumentKey(candidate, document, collection.MaxKeyBytes())
				if keyErr != nil {
					return keyErr
				}
				copied++
				docCopy := append([]byte(nil), document...)
				entryBytes := len(newKey) + len(docCopy)
				if entryBytes > collection.MaxBatchBytes() {
					return durable.ErrBatchTooLarge
				}
				if len(batch) == collection.MaxBatchDocuments() ||
					batchBytes > collection.MaxBatchBytes()-entryBytes {
					if flushErr := flush(); flushErr != nil {
						return flushErr
					}
				}
				batch = append(batch, seedDocument{key: newKey, document: docCopy})
				batchBytes += entryBytes
				return nil
			})
			if err == nil {
				err = flush()
			}
			if closeErr := snapshot.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}
	// A repeated new key overwrites its earlier row, so the replacement holds
	// fewer rows than were copied exactly when the new key is not unique. This
	// costs no per-row memory, unlike a set of every key seen.
	if err == nil && collection.Len() != copied {
		err = fmt.Errorf("%w: table %q contains duplicate primary key values", ErrDuplicatePrimaryKey, name)
	}
	if err == nil {
		err = collection.ResumeSyncs()
	}
	if err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	if _, statErr := os.Lstat(path); statErr == nil || !os.IsNotExist(statErr) {
		if statErr == nil {
			statErr = errors.New("storage identity path already exists")
		}
		return errors.Join(statErr, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, durableOptions(candidate),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish rekeyed SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}

// addUniqueConstraintLockedContext handles ALTER TABLE ... ADD [CONSTRAINT name] UNIQUE (cols...).
// uniqueConstraintIndex returns the unique index that ALTER TABLE ... ADD
// [CONSTRAINT name] UNIQUE (cols) adds to a table with meta. An unnamed
// constraint is named <table>_<columns>_key, with a numeric suffix if an
// index already has that name, as in PostgreSQL.
func uniqueConstraintIndex(tableName, constraintName string, cols []*sqlast.PathExpr, meta *tableMeta) (indexMeta, error) {
	if len(cols) == 0 {
		return indexMeta{}, fmt.Errorf("%w: UNIQUE constraint requires at least one column", ErrInvalidTableDefinition)
	}
	paths := make([]string, len(cols))
	colNames := make([]string, len(cols))
	for i, p := range cols {
		if p == nil {
			return indexMeta{}, fmt.Errorf("%w: invalid UNIQUE column", ErrInvalidTableDefinition)
		}
		paths[i] = string(p.AppendPointer(nil))
		// A nested key such as profile.email needs only its top-level
		// column; the schema does not describe what is inside it.
		column := paths[i]
		if j := strings.IndexByte(column[1:], '/'); j >= 0 {
			column = column[:j+1]
		}
		if !columnExistsInTableMeta(meta, column) {
			return indexMeta{}, fmt.Errorf("%w: column %q named in key does not exist", query.ErrUndefinedColumn, strings.TrimPrefix(column, "/"))
		}
		colNames[i] = columnNameFromPointer(paths[i])
	}
	taken := func(name string) bool {
		return slices.ContainsFunc(meta.Indexes, func(idx indexMeta) bool { return idx.Name == name })
	}
	name := constraintName
	if name == "" {
		base := fmt.Sprintf("%s_%s_key", tableName, strings.Join(colNames, "_"))
		name = base
		for suffix := 1; taken(name); suffix++ {
			name = fmt.Sprintf("%s%d", base, suffix)
		}
	} else if taken(name) {
		return indexMeta{}, fmt.Errorf("%w: %q", ErrIndexExists, name)
	}
	return indexMeta{Name: name, Paths: paths, Unique: true}, nil
}

func (d *database) addUniqueConstraintLockedContext(
	ctx context.Context,
	tableName string,
	constraintName string,
	cols []*sqlast.PathExpr,
) error {
	t, exists := d.tables[tableName]
	if !exists {
		return fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	idx, err := uniqueConstraintIndex(tableName, constraintName, cols, t.meta)
	if err != nil {
		return err
	}
	idxName, paths := idx.Name, idx.Paths
	if err := d.cluster.validateUniqueIndexLocality(tableName, idxName, paths); err != nil {
		return err
	}
	def := query.IndexDefinition{
		Table:  tableName,
		Unique: true,
		Definition: store.IndexDefinition{
			Name:   idxName,
			Paths:  paths,
			Unique: true,
		},
	}
	if err := validateIndexDefinition(def); err != nil {
		return err
	}
	if t.collection != nil && !t.isColumnar() {
		_, err := d.createUniqueIndexMaterializedLockedContext(ctx, def, t, 0)
		return err
	}
	proposed := append([]indexMeta(nil), t.meta.Indexes...)
	proposed = append(proposed, indexMeta{
		Name:   idxName,
		Paths:  paths,
		Unique: true,
	})
	candidateMeta := cloneTableMeta(t.meta)
	candidateMeta.Indexes = proposed
	if err := durable.ValidateOptions(durableOptions(&table{
		meta: candidateMeta, schema: t.schema,
	})); err != nil {
		return fmt.Errorf("vibedb: ADD CONSTRAINT %q cannot be represented durably: %w", idxName, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	previous := t.meta.Indexes
	t.meta.Indexes = proposed
	if published, err := d.persistCatalogLocked(); err != nil {
		if !published {
			t.meta.Indexes = previous
		} else {
			d.advanceLayoutEpochLocked()
		}
		return err
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	return nil
}

// hasArrayColumns reports whether meta declares any strict array column
// (TEXT[], INTEGER[], VECTOR(N), ARRAY) — excluding ANY/JSON/JSONB.
func hasArrayColumns(meta *tableMeta) bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.SQLType == "JSON" || f.SQLType == "JSONB" || isVectorSQLType(f.SQLType) {
			continue
		}
		if store.SchemaType(f.Types)&^store.SchemaNull == store.SchemaArray {
			return true
		}
	}
	return false
}

// coerceArrayColumns converts PostgreSQL array literals ('{a,"b c"}', '{}') and
// JSON/pgvector array string literals ('[0.1,0.2]') written as SQL strings into
// declared ARRAY / TEXT[] / VECTOR(N) columns into native JSON arrays.
// When all array columns already hold native JSON arrays (or NULL), this does
// zero allocations.
func coerceArrayColumns(document []byte, meta *tableMeta, maxDocumentBytes int) ([]byte, error) {
	if !hasArrayColumns(meta) {
		return document, nil
	}
	var arrayKeysBuf [8]string
	arrayKeys := arrayKeysBuf[:0]
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.SQLType == "JSON" || f.SQLType == "JSONB" || isVectorSQLType(f.SQLType) {
			continue
		}
		if store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaArray {
			continue
		}
		key := strings.TrimPrefix(f.Path, "/")
		if key == "" || strings.Contains(key, "/") {
			continue
		}
		arrayKeys = append(arrayKeys, key)
	}
	if len(arrayKeys) == 0 {
		return document, nil
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	iter, isObj := root.ObjectIter()
	if !isObj {
		return document, nil
	}
	var (
		keyScratch [64]byte
		keyText    = keyScratch[:0]
		patches    []jsonObjectPatch
	)
	for {
		key, val, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if len(val.Src) < 2 || val.Src[0] != '"' {
			continue
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, textErr
			}
			keyBytes = keyText
		}
		matched := false
		for _, ak := range arrayKeys {
			if string(keyBytes) == ak {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			continue
		}
		trimmed := (vibejson.RawValue{Src: decoded}).TrimSpace().Src
		if len(trimmed) < 2 {
			continue
		}
		if trimmed[0] == '[' && trimmed[len(trimmed)-1] == ']' {
			if !vibejson.Valid(trimmed) {
				continue
			}
			canonical, canErr := vibejson.AppendCanonicalize(nil, trimmed)
			if canErr != nil {
				continue
			}
			patches = append(patches, jsonObjectPatch{
				column: string(keyBytes),
				value:  canonical,
			})
			continue
		}
		if trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
			converted, ok := appendPGArrayLiteralToJSON(nil, trimmed)
			if !ok {
				continue
			}
			patches = append(patches, jsonObjectPatch{
				column: string(keyBytes),
				value:  converted,
			})
		}
	}
	if len(patches) == 0 {
		return document, nil
	}
	return patchJSONObject(document, patches, maxDocumentBytes)
}

// appendPGArrayLiteralToJSON converts a PostgreSQL array text literal
// (`{}`, `{a,b}`, `{"direito civil","art. 1.º, \"caput\""}`, `{NULL,a}`)
// into a JSON array appended to dst.
func appendPGArrayLiteralToJSON(dst, src []byte) ([]byte, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, '[')
	inner := src[1 : len(src)-1]
	// Check empty array (all ASCII whitespace).
	allSpace := true
	for _, b := range inner {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			allSpace = false
			break
		}
	}
	if allSpace {
		return append(dst, ']'), true
	}
	first := true
	for i := 0; i < len(inner); {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
			i++
		}
		if i >= len(inner) {
			return dst[:start], false
		}
		if inner[i] == '{' {
			// Nested array element.
			depth := 0
			inQuote := false
			subStart := i
			for i < len(inner) {
				c := inner[i]
				if inQuote {
					if c == '\\' && i+1 < len(inner) {
						i += 2
						continue
					}
					if c == '"' {
						inQuote = false
					}
					i++
					continue
				}
				if c == '"' {
					inQuote = true
				} else if c == '{' {
					depth++
				} else if c == '}' {
					depth--
					if depth == 0 {
						i++
						break
					}
				}
				i++
			}
			if depth != 0 {
				return dst[:start], false
			}
			var ok bool
			dst, ok = appendPGArrayLiteralToJSON(dst, inner[subStart:i])
			if !ok {
				return dst[:start], false
			}
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		if inner[i] == '"' {
			i++
			dst = append(dst, '"')
			closed := false
			for i < len(inner) {
				c := inner[i]
				if c == '\\' && i+1 < len(inner) {
					i++
					dst = appendPGArrayJSONEscapedByte(dst, inner[i])
					i++
					continue
				}
				if c == '"' {
					if i+1 < len(inner) && inner[i+1] == '"' {
						dst = appendPGArrayJSONEscapedByte(dst, '"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				dst = appendPGArrayJSONEscapedByte(dst, c)
				i++
			}
			if !closed {
				return dst[:start], false
			}
			dst = append(dst, '"')
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		elemStart := i
		for i < len(inner) && inner[i] != ',' {
			if inner[i] == '\\' && i+1 < len(inner) {
				i += 2
				continue
			}
			i++
		}
		rawElem := inner[elemStart:i]
		// Trim surrounding ASCII whitespace on unquoted element.
		for len(rawElem) > 0 && (rawElem[0] == ' ' || rawElem[0] == '\t' || rawElem[0] == '\r' || rawElem[0] == '\n') {
			rawElem = rawElem[1:]
		}
		for len(rawElem) > 0 && (rawElem[len(rawElem)-1] == ' ' || rawElem[len(rawElem)-1] == '\t' || rawElem[len(rawElem)-1] == '\r' || rawElem[len(rawElem)-1] == '\n') {
			rawElem = rawElem[:len(rawElem)-1]
		}
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return dst[:start], false
			}
		}
		if len(rawElem) == 0 {
			return dst[:start], false
		}
		if len(rawElem) == 4 &&
			(rawElem[0]|0x20) == 'n' && (rawElem[1]|0x20) == 'u' &&
			(rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 'l' {
			dst = append(dst, "null"...)
			continue
		}
		dst = append(dst, '"')
		for j := 0; j < len(rawElem); j++ {
			if rawElem[j] == '\\' && j+1 < len(rawElem) {
				j++
			}
			dst = appendPGArrayJSONEscapedByte(dst, rawElem[j])
		}
		dst = append(dst, '"')
	}
	return append(dst, ']'), true
}

func appendPGArrayJSONEscapedByte(dst []byte, c byte) []byte {
	switch c {
	case '"':
		return append(dst, '\\', '"')
	case '\\':
		return append(dst, '\\', '\\')
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		if c < 0x20 {
			const hexDigits = "0123456789abcdef"
			return append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		return append(dst, c)
	}
}
