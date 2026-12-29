package driver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

const (
	storageIdentityBytes      = 32
	maxStorageIdentityTries   = 32
	maxStorageRecoveryEntries = 4096
	maxRetiredTables          = 64
)

func validateStorageIdentity(identity string) error {
	if identity == "" {
		return errors.New("identity is empty")
	}
	if len(identity) != storageIdentityBytes*2 {
		return fmt.Errorf(
			"identity is %d bytes, want %d lowercase hexadecimal bytes",
			len(identity), storageIdentityBytes*2,
		)
	}
	for _, c := range []byte(identity) {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return errors.New("identity must be lowercase hexadecimal")
		}
	}
	return nil
}

func (d *database) tablePathForMeta(meta *tableMeta) string {
	if meta == nil || meta.Storage == "" {
		return ""
	}
	return filepath.Join(d.dataDir, meta.Storage+".vjc")
}

func (d *database) newStorageIdentityLocked() (string, error) {
	var random [storageIdentityBytes]byte
	for attempt := 0; attempt < maxStorageIdentityTries; attempt++ {
		if _, err := rand.Read(random[:]); err != nil {
			return "", fmt.Errorf("vibedb: allocate SQL storage identity: %w", err)
		}
		identity := hex.EncodeToString(random[:])
		path := filepath.Join(d.dataDir, identity+".vjc")
		if d.storagePathInUseLocked(path) {
			continue
		}
		if _, err := os.Lstat(path); err == nil || !os.IsNotExist(err) {
			if err != nil {
				return "", err
			}
			continue
		}
		journal := durable.RecoveryJournalPath(path)
		if _, err := os.Lstat(journal); err == nil || !os.IsNotExist(err) {
			if err != nil {
				return "", err
			}
			continue
		}
		return identity, nil
	}
	return "", errors.New("vibedb: could not allocate a unique SQL storage identity")
}

func (d *database) storagePathInUseLocked(path string) bool {
	if rs := currentReplicatedStorageSeam(); rs != nil {
		for _, fn := range [2]func(string, CatalogHost) (ReplicatedStorageSpec, bool, error){rs.ActiveApplySpec, rs.ReservedApplySpec} {
			if spec, ok, err := fn(d.dataDir, d.catalog.catalogHost()); err == nil && ok && (spec.ApplyPath == path || spec.CapturePath == path) {
				return true
			}
		}
	}
	for _, meta := range d.catalog.Tables.all {
		if d.tablePathForMeta(meta) == path {
			return true
		}
	}
	for i := range d.retired {
		if d.retired[i].path == path {
			return true
		}
	}
	return false
}

// recoverOrphanedTableStorage removes only names owned by the private SQL
// table namespace and absent from the fully validated catalog. Such files are
// the bounded recovery record for a crash before or after a catalog cutover.
func (d *database) recoverOrphanedTableStorage(protected *protectedStoragePaths) error {
	directory, err := os.Open(d.dataDir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer directory.Close()

	var protectedNames bytemap.Set
	protectedNames.Reserve(len(protected.entries) * 2)
	activeSpec, hasActiveSpec, specErr := d.activeReplicatedApplySpec()
	if specErr != nil {
		return specErr
	}
	for _, entry := range protected.entries {
		path, name := entry.path, entry.name
		base := filepath.Base(path)
		protectedNames.AddString(base)
		meta := d.catalog.Tables.get(name)
		protectJournal := meta != nil && meta.Materialized
		if hasActiveSpec &&
			(activeSpec.ApplyPath == path || activeSpec.CapturePath == path) {
			protectJournal = true
		}
		if !protectJournal {
			if _, statErr := os.Lstat(path); statErr == nil {
				protectJournal = true
			} else if !os.IsNotExist(statErr) {
				return statErr
			}
		}
		if protectJournal {
			protectedNames.AddString(base + ".rjournal")
			protectedNames.AddString(base + durable.SplitArchiveSuffix)
		}
	}
	removed := false
	var result error
	entries := 0
	for {
		names, readErr := directory.Readdirnames(128)
		for _, name := range names {
			entries++
			if entries > maxStorageRecoveryEntries {
				result = fmt.Errorf(
					"%w: SQL table directory has more than %d entries",
					ErrTooManyStorageFiles, maxStorageRecoveryEntries,
				)
				break
			}
			if protectedNames.HasString(name) || !managedStorageName(name) {
				continue
			}
			if removeErr := os.Remove(filepath.Join(d.dataDir, name)); removeErr != nil &&
				!os.IsNotExist(removeErr) {
				result = fmt.Errorf(
					"%w: remove orphaned SQL storage %q: %w",
					durable.ErrCommitOutcomeUnknown, name, removeErr,
				)
				break
			}
			removed = true
		}
		if result != nil || errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			result = readErr
			break
		}
	}
	if removed {
		if syncErr := d.directorySync(d.dataDir); syncErr != nil {
			result = errors.Join(result, fmt.Errorf(
				"%w: fence orphaned SQL storage cleanup: %w",
				durable.ErrCommitOutcomeUnknown, syncErr,
			))
		}
	}
	return result
}

func managedStorageName(name string) bool {
	if base, ok := strings.CutSuffix(name, ".vjc"+durable.SplitArchiveSuffix); ok {
		return storageIdentityValid(base)
	}
	name = strings.TrimSuffix(name, ".rjournal")
	if strings.HasSuffix(name, ".vjc") {
		return storageIdentityValid(strings.TrimSuffix(name, ".vjc"))
	}
	if !strings.HasPrefix(name, ".") {
		return false
	}
	name = strings.TrimPrefix(name, ".")
	const marker = ".vjc.tmp-"
	at := strings.Index(name, marker)
	return at == storageIdentityBytes*2 &&
		len(name) > at+len(marker) &&
		storageIdentityValid(name[:at])
}

func storageIdentityValid(identity string) bool {
	return identity != "" && validateStorageIdentity(identity) == nil
}

func (source *tableMeta) clone() *tableMeta {
	clone := tableMeta{
		PrimaryKey:                 source.PrimaryKey,
		Storage:                    source.Storage,
		Materialized:               source.Materialized,
		Columnar:                   source.Columnar,
		SealedRecoveryJournalBytes: source.SealedRecoveryJournalBytes,
	}
	if len(source.PrimaryKeys) != 0 {
		clone.PrimaryKeys = append([]string(nil), source.PrimaryKeys...)
	}
	if source.Schema != nil {
		schema := *source.Schema
		schema.Fields = append([]schemaFieldMeta(nil), source.Schema.Fields...)
		clone.Schema = &schema
	}
	clone.Indexes = make([]indexMeta, len(source.Indexes))
	for i := range source.Indexes {
		clone.Indexes[i] = indexMeta{
			Name:   source.Indexes[i].Name,
			Paths:  append([]string(nil), source.Indexes[i].Paths...),
			Unique: source.Indexes[i].Unique,
			Method: source.Indexes[i].Method,
		}
	}
	clone.Triggers = source.Triggers // Trigger sets are immutable after publication.
	if len(source.Checks) != 0 {
		clone.Checks = append([]string(nil), source.Checks...)
	}
	if len(source.CheckNames) != 0 {
		clone.CheckNames = append([]string(nil), source.CheckNames...)
	}
	if len(source.ForeignKeys) != 0 {
		clone.ForeignKeys = make([]foreignKeyMeta, len(source.ForeignKeys))
		for i := range source.ForeignKeys {
			clone.ForeignKeys[i] = foreignKeyMeta{
				Name:       source.ForeignKeys[i].Name,
				Columns:    append([]string(nil), source.ForeignKeys[i].Columns...),
				RefTable:   source.ForeignKeys[i].RefTable,
				RefColumns: append([]string(nil), source.ForeignKeys[i].RefColumns...),
				OnDelete:   source.ForeignKeys[i].OnDelete,
				OnUpdate:   source.ForeignKeys[i].OnUpdate,
			}
		}
	}
	if source.MaterializedView != nil {
		mv := *source.MaterializedView
		mv.Columns = cloneStringSlice(source.MaterializedView.Columns)
		mv.Outputs = cloneStringSlice(source.MaterializedView.Outputs)
		clone.MaterializedView = &mv
	}
	if source.Stats != nil {
		clone.Stats = source.Stats.clone()
	}
	if source.Partitioning != nil {
		clone.Partitioning = source.Partitioning.clone()
	}
	return &clone
}

func (source *TableStats) clone() *TableStats {
	if source == nil {
		return nil
	}
	cloned := *source
	if len(source.Columns) != 0 {
		cloned.Columns = make([]ColumnStats, len(source.Columns))
		copy(cloned.Columns, source.Columns)
	}
	return &cloned
}

func (d *database) checkRetirementCapacityLocked(add int) error {
	if add <= maxRetiredTables-len(d.retired) {
		return nil
	}
	return fmt.Errorf(
		"%w: %d retired table incarnations, maximum is %d",
		ErrTooManyRetiredTables, len(d.retired)+add, maxRetiredTables,
	)
}

// truncateTableStorageLockedContext is the storage cutover seam for TRUNCATE.
func (d *database) truncateTableStorageLockedContext(
	ctx context.Context,
	name string,
) error {
	t, ok := d.tables.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if childTable, fkName := d.firstReferencingForeignKeyLocked(name, true); childTable != "" {
		return fmt.Errorf(
			"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
			ErrDependentObjects, name, fkName, childTable,
		)
	}
	if err := d.replaceTableStorageLockedContext(
		ctx, name, t.meta.Indexes, t.schema, false,
	); err != nil {
		return err
	}
	d.hnswOnTruncateTableLocked(name, d.tables.get(name))
	d.sidecarsOnTruncateTableLocked(name, d.tables.get(name))
	return nil
}

// truncateTablesLockedContext executes TRUNCATE [TABLE] t1 [, t2 ...]
// [RESTART IDENTITY | CONTINUE IDENTITY] [CASCADE | RESTRICT] under d.mu.
func (d *database) truncateTablesLockedContext(
	ctx context.Context,
	c *conn,
	stmt *sqlast.TruncateStmt,
) error {
	if stmt == nil {
		return errors.New("vibedb: TRUNCATE has no parsed definition")
	}
	rawTargets := stmt.Tables
	if len(rawTargets) == 0 && stmt.Table != "" {
		rawTargets = []string{stmt.Table}
	}
	if len(rawTargets) == 0 {
		return errors.New("vibedb: TRUNCATE requires at least one table")
	}

	// Deduplicate explicit targets while preserving source order, and validate
	// each target exists and is a base table (not a view or materialized view).
	targets := make([]string, 0, len(rawTargets))
	var targetSet bytemap.Set
	targetSet.Reserve(len(rawTargets))
	for i, name := range rawTargets {
		if targetSet.HasString(name) {
			continue
		}
		pos := stmt.Pos
		if i < len(stmt.Positions) {
			pos = stmt.Positions[i]
		}
		if _, isView := d.catalog.Views.find(name); isView {
			return &wrongObjectTypeError{
				operation: "TRUNCATE",
				name:      name,
				actual:    "view",
				expected:  "table",
				hint:      "truncate a base table instead; views are read-only",
				pos:       pos,
			}
		}
		if _, isGraph := d.catalog.PropertyGraphs.find(name); isGraph {
			return wrongPropertyGraphObjectType("TRUNCATE", name, pos)
		}
		t, ok := d.tables.find(name)
		if !ok {
			return fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if t.meta.isMaterializedView() {
			return &wrongObjectTypeError{
				operation: "TRUNCATE",
				name:      name,
				actual:    "materialized view",
				expected:  "table",
				hint:      "materialized views are read-only; use REFRESH MATERIALIZED VIEW to update their contents",
				pos:       pos,
			}
		}
		targetSet.AddString(name)
		targets = append(targets, name)
	}

	// Resolve foreign-key references: CASCADE transitively adds referencing
	// child tables (enforcing RBAC on each cascaded table); RESTRICT (default)
	// refuses when any referencing child table is outside the truncate set.
	if stmt.Cascade {
		for i := 0; i < len(targets); i++ {
			parent := targets[i]
			for _, ref := range d.referencingForeignKeysLocked(parent) {
				if targetSet.HasString(ref.childTable) {
					continue
				}
				if c != nil && c.activeRole != "" {
					if err := d.checkRoleTablePrivilege(c.activeRole, ref.childTable, sqlast.PrivTruncate); err != nil {
						return err
					}
				}
				targetSet.AddString(ref.childTable)
				targets = append(targets, ref.childTable)
			}
		}
	} else {
		for _, name := range targets {
			for _, ref := range d.referencingForeignKeysLocked(name) {
				if ref.childTable == name {
					continue
				}
				if !targetSet.HasString(ref.childTable) {
					return fmt.Errorf(
						"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
						ErrDependentObjects, name, ref.fk.Name, ref.childTable,
					)
				}
			}
		}
	}

	// Replace each target table's storage incarnation with an empty table,
	// preserving all secondary, unique, and full-text indexes and schema metadata.
	for _, name := range targets {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		t, ok := d.tables.find(name)
		if !ok {
			return fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if err := d.replaceTableStorageLockedContext(
			ctx, name, t.meta.Indexes, t.schema, false,
		); err != nil {
			return err
		}
		d.hnswOnTruncateTableLocked(name, d.tables.get(name))
		d.sidecarsOnTruncateTableLocked(name, d.tables.get(name))
	}

	if stmt.RestartIdentity {
		if err := d.restartOwnedSequencesLockedContext(ctx, &targetSet); err != nil {
			return err
		}
	}
	return nil
}

func (d *database) checkRoleTablePrivilege(role, table string, priv sqlast.TablePrivilege) error {
	p := uint8(priv)
	snap := d.rbac.Load()
	if snap == nil {
		return permissionDeniedError(role, table, p)
	}
	entry, ok := snap.lookupRole(role)
	if !ok {
		return &PermissionDeniedError{Detail: fmt.Sprintf("active role %q no longer exists", role)}
	}
	if !entry.hasPrivilege(table, p) {
		return permissionDeniedError(role, table, p)
	}
	return nil
}

// dropIndexStorageLockedContext removes one index of a table. Only a columnar
// or replicated table is rebuilt for that, as a new storage incarnation.
func (d *database) dropIndexStorageLockedContext(
	ctx context.Context,
	tableName string,
	indexName string,
) error {
	t, ok := d.tables.find(tableName)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	indexes := make([]indexMeta, 0, len(t.meta.Indexes))
	found := false
	var dropped indexMeta
	for i := range t.meta.Indexes {
		if t.meta.Indexes[i].Name == indexName {
			found = true
			dropped = t.meta.Indexes[i]
			continue
		}
		indexes = append(indexes, t.meta.Indexes[i])
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrIndexNotFound, indexName)
	}
	if dropped.Unique && dropped.Method == "" {
		prospective := t.meta.clone()
		prospective.Indexes = indexes
		for _, ref := range d.referencingForeignKeysLocked(tableName) {
			if _, _, _, stillBacked := prospective.matchUniqueBacking(ref.fk.RefColumns); !stillBacked {
				return fmt.Errorf(
					"%w: cannot drop index %q on table %q because foreign key constraint %q on table %q depends on it",
					ErrDependentObjects, indexName, tableName, ref.fk.Name, ref.childTable,
				)
			}
		}
	}
	if err := d.checkDropIndexPropertyGraphLocked(tableName, indexName); err != nil {
		return err
	}
	if t.collection == nil || t.isColumnar() || d.catalog.hasReplicatedShardStore() {
		return d.replaceTableStorageLockedContext(
			ctx, tableName, indexes, t.schema, true,
		)
	}
	return d.dropIndexInPlaceLocked(ctx, tableName, t, indexName)
}

// dropIndexInPlaceLocked removes an index from the table's file, which then is
// what names its indexes: Open repairs a catalog that a crash left behind it.
func (d *database) dropIndexInPlaceLocked(
	ctx context.Context, tableName string, t *table, indexName string,
) error {
	err := t.collection.DropIndexContext(ctx, indexName)
	if errors.Is(err, durable.ErrIndexBuildInProgress) {
		return fmt.Errorf("%w: table %q", ErrIndexBuildInProgress, tableName)
	}
	if err != nil && !errors.Is(err, durable.ErrCommitOutcomeUnknown) && !errors.Is(err, store.ErrIndexNotFound) {
		return err
	}
	if errors.Is(err, store.ErrIndexNotFound) {
		err = nil // The catalog trails the file.
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	if _, syncErr := t.syncIndexMeta(); err != nil || syncErr != nil {
		d.catalogWritePending = true
		if err != nil {
			return err
		}
		return fmt.Errorf("%w: index dropped before SQL catalog refresh: %v", durable.ErrCommitOutcomeUnknown, syncErr)
	}
	published, err := d.persistCatalogJobLocked(0)
	if err != nil {
		d.catalogWritePending = !published
		if !published {
			err = fmt.Errorf("%w: index dropped before SQL catalog publication: %v", durable.ErrCommitOutcomeUnknown, err)
		}
	}
	return err
}

// resolveDropIndexLocked applies DROP INDEX's optional ON qualification. Index
// names are table-local today, so an unqualified duplicate is an error even
// with IF EXISTS: existence does not choose between two destructive targets.
func (d *database) resolveDropIndexLocked(
	drop *sqlast.DropIndexStmt,
) (tableName string, found bool, err error) {
	if drop == nil {
		return "", false, errors.New("vibedb: DROP INDEX has no parsed definition")
	}
	if drop.HasTable {
		t, exists := d.tables.find(drop.Table)
		if !exists {
			if drop.IfExists {
				return "", false, nil
			}
			return "", false, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		for i := range t.meta.Indexes {
			if t.meta.Indexes[i].Name == drop.Name {
				return drop.Table, true, nil
			}
		}
		if drop.IfExists {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%w: %q on table %q",
			ErrIndexNotFound, drop.Name, drop.Table)
	}
	for name, t := range d.tables.all {
		for i := range t.meta.Indexes {
			if t.meta.Indexes[i].Name != drop.Name {
				continue
			}
			if found {
				return "", false, fmt.Errorf(
					"%w: %q exists on tables %q and %q; add ON table",
					ErrIndexAmbiguous, drop.Name, tableName, name,
				)
			}
			tableName, found = name, true
		}
	}
	if found || drop.IfExists {
		return tableName, found, nil
	}
	return "", false, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
}
