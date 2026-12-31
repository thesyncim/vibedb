package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

// --- DDL Execution ----------------------------------------------------------

func (d *database) lookupPartitionParentLocked(parentName string) (*table, error) {
	parent, ok := d.tables.find(parentName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, parentName)
	}
	if parent.meta == nil || !parent.meta.Partitioning.isParent() {
		return nil, fmt.Errorf("vibedb: table %q is not a partitioned table", parentName)
	}
	return parent, nil
}

func (d *database) createPartitionChildLockedContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	ct := statement.Tree().CreateTable
	spec := ct.PartitionOf
	childName := ct.Table
	if err := validateCatalogTableName(childName); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", childName, err)
	}
	if _, exists := d.tables.find(childName); exists {
		if ct.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, childName)
	}
	parent, err := d.lookupPartitionParentLocked(spec.Parent)
	if err != nil {
		return nil, err
	}
	if err := checkCatalogTableCount(d.tables.len() + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", childName, err)
	}
	pm := parent.meta.Partitioning
	var desc childPartitionMeta
	var newChildren []childPartitionMeta
	if spec.Default {
		if pm.DefaultChild != "" {
			return nil, fmt.Errorf("vibedb: partitioned table %q already has default partition %q", spec.Parent, pm.DefaultChild)
		}
		desc = childPartitionMeta{Name: childName}
	} else {
		desc, err = buildChildPartitionMeta(childName, pm.KeyType, spec)
		if err != nil {
			return nil, err
		}
		newChildren, _, err = insertChildSorted(pm.Children, desc)
		if err != nil {
			return nil, err
		}
		if pm.DefaultChild != "" {
			if err := d.validateDefaultPartitionExcludesLocked(ctx, spec.Parent, pm, desc); err != nil {
				return nil, err
			}
		}
	}
	columnar, err := parseTableAccessMethod(ct.AccessMethod, parent.meta.Columnar)
	if err != nil {
		return nil, err
	}
	child, childMeta, err := d.buildChildTableLocked(childName, spec.Parent, parent, desc, spec.Default, columnar)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	if spec.Default {
		pm.DefaultChild = childName
	} else {
		pm.Children = newChildren
	}
	d.catalog.Tables.set(childName, childMeta)
	d.tables.set(childName, child)
	if err := d.commitPartitionCatalogLocked(jobID, func() {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
		d.catalog.Tables.remove(childName)
		d.tables.remove(childName)
	}); err != nil {
		return nil, err
	}
	return result{}, nil
}

func parseTableAccessMethod(method string, defaultColumnar bool) (bool, error) {
	switch method {
	case "":
		return defaultColumnar, nil
	case "columnar":
		return true, nil
	case "row", "heap", "document":
		return false, nil
	default:
		return false, fmt.Errorf("vibedb: unsupported table access method %q", method)
	}
}

func (d *database) commitPartitionCatalogLocked(jobID uint64, restore func()) error {
	published, err := d.persistCatalogJobLocked(jobID)
	if err != nil {
		if !published {
			restore()
		} else {
			d.advanceLayoutEpochLocked()
		}
		return err
	}
	d.advanceLayoutEpochLocked()
	return nil
}

func resolvePartitionChildDesc(
	parentName, childName string,
	pm *tablePartitionMeta,
	spec *sqlast.PartitionOfSpec,
) (desc childPartitionMeta, newChildren []childPartitionMeta, err error) {
	if spec.Default {
		if pm.DefaultChild != "" {
			return desc, nil, fmt.Errorf("vibedb: partitioned table %q already has default partition %q", parentName, pm.DefaultChild)
		}
		return childPartitionMeta{Name: childName}, nil, nil
	}
	desc, err = buildChildPartitionMeta(childName, pm.KeyType, spec)
	if err != nil {
		return desc, nil, err
	}
	newChildren, _, err = insertChildSorted(pm.Children, desc)
	return desc, newChildren, err
}

func (d *database) buildChildTableLocked(
	childName, parentName string,
	parent *table,
	desc childPartitionMeta,
	isDefault bool,
	columnar bool,
) (*table, *tableMeta, error) {
	storage, err := d.newStorageIdentityLocked()
	if err != nil {
		return nil, nil, err
	}
	childMeta := parent.meta.clone()
	childMeta.Storage = storage
	childMeta.Columnar = columnar
	childMeta.Materialized = false
	childMeta.SealedRecoveryJournalBytes = 0
	childMeta.Stats = nil
	// Scope any inherited index names to the child table to avoid collisions.
	for i := range childMeta.Indexes {
		childMeta.Indexes[i].Name = childName + "_" + childMeta.Indexes[i].Name
	}
	childPart := &tablePartitionMeta{
		KeyColumn: parent.meta.Partitioning.KeyColumn,
		KeyType:   parent.meta.Partitioning.KeyType,
		Parent:    parentName,
	}
	if !isDefault {
		childPart.Children = []childPartitionMeta{desc}
	}
	childMeta.Partitioning = childPart
	var primaries []vibejson.CompiledPointer
	if len(parent.primaries) > 1 {
		primaries = slices.Clone(parent.primaries)
	}
	child := &table{
		meta:      childMeta,
		schema:    parent.schema,
		primary:   parent.primary,
		primaries: primaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := child.initColumnarLayout(); err != nil {
		return nil, nil, err
	}
	if err := durable.ValidateOptions(child.durableOptions()); err != nil {
		return nil, nil, fmt.Errorf("vibedb: partition %q cannot be represented durably: %w", childName, err)
	}
	return child, childMeta, nil
}

// ensureAutoPartitionChildrenLocked creates any missing aligned bucket children
// in one atomic catalog persist when IntervalNS > 0. Caller holds d.mu.
func (d *database) ensureAutoPartitionChildrenLocked(
	ctx context.Context,
	parentName string,
	parent *table,
	bucketStarts []int64,
) error {
	if len(bucketStarts) == 0 {
		return nil
	}
	pm := parent.meta.Partitioning
	if pm.IntervalNS <= 0 {
		return errors.New("vibedb: no partition matches row key")
	}
	type pendingChild struct {
		name string
		tbl  *table
		meta *tableMeta
	}
	oldChildren := pm.Children
	working := slices.Clone(pm.Children)
	var created []pendingChild
	isTemp := isTemporalPartitionType(pm.KeyType)
	for _, start := range bucketStarts {
		end := start + pm.IntervalNS
		childName := autoChildTableName(parentName, start)
		if _, exists := d.tables.find(childName); exists {
			return fmt.Errorf("%w: auto partition %q already exists", ErrTableExists, childName)
		}
		if err := checkCatalogTableCount(d.tables.len() + len(created) + 1); err != nil {
			return err
		}
		loStr := strconv.FormatInt(start, 10)
		hiStr := strconv.FormatInt(end, 10)
		if isTemp {
			loStr = time.Unix(0, start).UTC().Format(time.RFC3339Nano)
			hiStr = time.Unix(0, end).UTC().Format(time.RFC3339Nano)
		}
		desc := childPartitionMeta{
			Name:      childName,
			Lower:     loStr,
			Upper:     hiStr,
			HasLower:  true,
			HasUpper:  true,
			LowerNum:  start,
			UpperNum:  end,
			IsNumeric: true,
		}
		var err error
		working, _, err = insertChildSorted(working, desc)
		if err != nil {
			return err
		}
		child, childMeta, err := d.buildChildTableLocked(childName, parentName, parent, desc, false, parent.meta.Columnar)
		if err != nil {
			return err
		}
		created = append(created, pendingChild{name: childName, tbl: child, meta: childMeta})
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	pm.Children = working
	for _, pc := range created {
		d.catalog.Tables.set(pc.name, pc.meta)
		d.tables.set(pc.name, pc.tbl)
	}
	return d.commitPartitionCatalogLocked(0, func() {
		pm.Children = oldChildren
		for _, pc := range created {
			d.catalog.Tables.remove(pc.name)
			d.tables.remove(pc.name)
		}
	})
}

func (d *database) attachPartitionLocked(ctx context.Context, alt *sqlast.AlterTableStmt) error {
	parentName := alt.Table
	childName := alt.PartitionChild
	parent, err := d.lookupPartitionParentLocked(parentName)
	if err != nil {
		return err
	}
	child, ok := d.tables.find(childName)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, childName)
	}
	if child.meta == nil || child.meta.Partitioning.isChild() {
		return fmt.Errorf("vibedb: table %q is already a partition of %q", childName, child.meta.Partitioning.Parent)
	}
	if child.meta.Partitioning.isParent() {
		return fmt.Errorf("vibedb: cannot attach partitioned table %q as a child partition", childName)
	}
	if child.meta.PrimaryKey != parent.meta.PrimaryKey || !slices.Equal(child.meta.PrimaryKeys, parent.meta.PrimaryKeys) {
		return newPartitionError("42P16", ErrInvalidTableDefinition,
			"vibedb: partition %q primary key does not match parent %q", childName, parentName)
	}
	if err := validateAttachColumnSchema(parentName, childName, parent.meta, child.meta); err != nil {
		return err
	}
	pm := parent.meta.Partitioning
	spec := alt.PartitionBound
	desc, newChildren, err := resolvePartitionChildDesc(parentName, childName, pm, spec)
	if err != nil {
		return err
	}
	if err := validateAttachPartitionRowsLocked(ctx, parentName, childName, child, pm, desc, spec.Default); err != nil {
		return err
	}
	if !spec.Default && pm.DefaultChild != "" {
		if err := d.validateDefaultPartitionExcludesLocked(ctx, parentName, pm, desc); err != nil {
			return err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	oldChildPart := child.meta.Partitioning
	if spec.Default {
		pm.DefaultChild = childName
	} else {
		pm.Children = newChildren
	}
	newChildPart := &tablePartitionMeta{
		KeyColumn: pm.KeyColumn,
		KeyType:   pm.KeyType,
		Parent:    parentName,
	}
	if !spec.Default {
		newChildPart.Children = []childPartitionMeta{desc}
	}
	child.meta.Partitioning = newChildPart
	return d.commitPartitionCatalogLocked(0, func() {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
		child.meta.Partitioning = oldChildPart
	})
}

func validateAttachColumnSchema(parentName, childName string, parentMeta, childMeta *tableMeta) error {
	pSchema := parentMeta.Schema
	cSchema := childMeta.Schema
	if (pSchema == nil) != (cSchema == nil) {
		return newPartitionError("42P16", ErrInvalidTableDefinition,
			"vibedb: partition %q schema does not match parent %q", childName, parentName)
	}
	if pSchema == nil {
		return nil
	}
	childFields := make(map[string]schemaFieldMeta, len(cSchema.Fields))
	for _, cf := range cSchema.Fields {
		childFields[cf.Path] = cf
	}
	parentSeen := make(map[string]struct{}, len(pSchema.Fields))
	for _, pf := range pSchema.Fields {
		parentSeen[pf.Path] = struct{}{}
		colName := strings.TrimPrefix(pf.Path, "/")
		cf, ok := childFields[pf.Path]
		if !ok {
			return newPartitionError("42P16", ErrInvalidTableDefinition,
				"vibedb: table %q is missing column %q required by parent %q", childName, colName, parentName)
		}
		pType := canonicalAttachSQLType(pf.SQLType)
		cType := canonicalAttachSQLType(cf.SQLType)
		if pType != "" || cType != "" {
			if pType != cType {
				return newPartitionError("42804", query.ErrScalarType,
					"vibedb: child table %q has type %s for column %q, expected %s", childName, cf.SQLType, colName, pf.SQLType)
			}
		} else {
			pBase := store.SchemaType(pf.Types) &^ store.SchemaNull
			cBase := store.SchemaType(cf.Types) &^ store.SchemaNull
			if pBase != cBase || pf.ExactNumeric != cf.ExactNumeric {
				return newPartitionError("42804", query.ErrScalarType,
					"vibedb: child table %q has incompatible type for column %q", childName, colName)
			}
		}
		pNotNull := pf.Required || (pf.Types != 0 && store.SchemaType(pf.Types)&store.SchemaNull == 0)
		cNotNull := cf.Required || (cf.Types != 0 && store.SchemaType(cf.Types)&store.SchemaNull == 0)
		if pNotNull && !cNotNull {
			return newPartitionError("23502", store.ErrSchemaViolation,
				"vibedb: column %q in child table %q must be marked NOT NULL", colName, childName)
		}
	}
	for _, cf := range cSchema.Fields {
		if _, ok := parentSeen[cf.Path]; !ok {
			colName := strings.TrimPrefix(cf.Path, "/")
			return newPartitionError("42P16", ErrInvalidTableDefinition,
				"vibedb: table %q contains column %q not in parent %q", childName, colName, parentName)
		}
	}
	return nil
}

func validateAttachPartitionRowsLocked(
	ctx context.Context,
	parentName, childName string,
	child *table,
	pm *tablePartitionMeta,
	desc childPartitionMeta,
	isDefault bool,
) error {
	if child.collection == nil {
		return nil
	}
	snapshot, err := child.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	var keyScratch []byte
	return child.rangeSnapshotRaw(snapshot, child.collection.MaxKeyBytes(), func(_, doc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		kNum, kStr, kIsNum, kerr := extractDocPartitionKey(doc, pm, &keyScratch)
		if kerr != nil {
			return newPartitionError("23514", ErrCheckViolation,
				"vibedb: partition constraint of relation %q is violated by some row: %s", childName, kerr.Error())
		}
		if isDefault {
			if existing, ok := findRangePartitionForKey(pm.Children, kNum, kStr, kIsNum); ok {
				return newPartitionError("23514", ErrCheckViolation,
					"vibedb: partition constraint of relation %q is violated by some row: key %q belongs to existing partition %q of %q",
					childName, kStr, existing, parentName)
			}
			return nil
		}
		if !childContainsKey(desc, kNum, kStr, kIsNum) {
			return newPartitionError("23514", ErrCheckViolation,
				"vibedb: partition constraint of relation %q is violated by some row: key %q is outside partition bound",
				childName, kStr)
		}
		return nil
	})
}

func (d *database) validateDefaultPartitionExcludesLocked(
	ctx context.Context,
	parentName string,
	pm *tablePartitionMeta,
	newChild childPartitionMeta,
) error {
	defTbl, ok := d.tables.find(pm.DefaultChild)
	if !ok || defTbl.collection == nil {
		return nil
	}
	snapshot, err := defTbl.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	var keyScratch []byte
	return defTbl.rangeSnapshotRaw(snapshot, defTbl.collection.MaxKeyBytes(), func(_, doc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		kNum, kStr, kIsNum, kerr := extractDocPartitionKey(doc, pm, &keyScratch)
		if kerr != nil {
			return newPartitionError("23514", ErrCheckViolation,
				"vibedb: updated partition constraint for default partition %q would be violated by some row: %s", pm.DefaultChild, kerr.Error())
		}
		if childContainsKey(newChild, kNum, kStr, kIsNum) {
			return newPartitionError("23514", ErrCheckViolation,
				"vibedb: updated partition constraint for default partition %q would be violated by some row: key %q belongs to new partition %q of %q",
				pm.DefaultChild, kStr, newChild.Name, parentName)
		}
		return nil
	})
}

func (d *database) detachPartitionLocked(ctx context.Context, alt *sqlast.AlterTableStmt) error {
	parentName := alt.Table
	childName := alt.PartitionChild
	parent, err := d.lookupPartitionParentLocked(parentName)
	if err != nil {
		return err
	}
	pm := parent.meta.Partitioning
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	found := false
	if pm.DefaultChild == childName {
		pm.DefaultChild = ""
		found = true
	} else {
		for i := range pm.Children {
			if pm.Children[i].Name == childName {
				pm.Children = append(slices.Clone(pm.Children[:i]), pm.Children[i+1:]...)
				found = true
				break
			}
		}
	}
	if !found {
		return fmt.Errorf("vibedb: %q is not a partition of %q", childName, parentName)
	}
	child := d.tables.get(childName)
	var oldChildPart *tablePartitionMeta
	if child != nil && child.meta != nil {
		oldChildPart = child.meta.Partitioning
		child.meta.Partitioning = nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
		if child != nil && child.meta != nil {
			child.meta.Partitioning = oldChildPart
		}
		return err
	}
	return d.commitPartitionCatalogLocked(0, func() {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
		if child != nil && child.meta != nil {
			child.meta.Partitioning = oldChildPart
		}
	})
}

func (d *database) dropPartitionChildrenBatchedLocked(
	ctx context.Context,
	parentName string,
	pm *tablePartitionMeta,
	children []string,
	errContext string,
) (int64, error) {
	var totalDropped int64
	for len(children) > 0 {
		avail := maxRetiredTables - len(d.retired)
		if avail <= 0 {
			if err := d.settleDroppedTablesLocked(); err != nil {
				return totalDropped, err
			}
			avail = maxRetiredTables - len(d.retired)
			if avail <= 0 {
				return totalDropped, fmt.Errorf("%w: retirement queue full during %s", ErrTooManyRetiredTables, errContext)
			}
		}
		batchSize := min(len(children), avail)
		dropped, err := d.dropPartitionBatchLocked(ctx, parentName, pm, children[:batchSize])
		totalDropped += dropped
		if err != nil {
			return totalDropped, err
		}
		children = children[batchSize:]
	}
	return totalDropped, nil
}

// expirePartitionsLocked atomically detaches all child partitions whose upper
// bound is <= cutoff and unlinks their storage files in batched O(1) catalog
// commits without row-level delete write amplification.
func (d *database) expirePartitionsLocked(ctx context.Context, alt *sqlast.AlterTableStmt) (int64, error) {
	parentName := alt.Table
	parent, err := d.lookupPartitionParentLocked(parentName)
	if err != nil {
		if alt.IfExists && errors.Is(err, ErrTableNotFound) {
			return 0, nil
		}
		return 0, err
	}
	pm := parent.meta.Partitioning
	cutoffNum, cutoffStr, cutoffIsNum, err := parsePartitionCutoff(alt.ExpireBefore, pm)
	if err != nil {
		return 0, err
	}
	var expired []string
	for i := range pm.Children {
		ch := &pm.Children[i]
		if ch.HasUpper && comparePartitionKey(ch.UpperNum, ch.Upper, cutoffNum, cutoffStr, ch.IsNumeric && cutoffIsNum) <= 0 {
			expired = append(expired, ch.Name)
		}
	}
	if len(expired) == 0 {
		return 0, nil
	}
	return d.dropPartitionChildrenBatchedLocked(ctx, parentName, pm, expired, "EXPIRE PARTITIONS")
}

func (d *database) dropPartitionBatchLocked(
	ctx context.Context,
	parentName string,
	pm *tablePartitionMeta,
	batch []string,
) (int64, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return 0, err
	}
	type savedPartitionEntry struct {
		name string
		meta *tableMeta
		tbl  *table
	}
	var batchSet bytemap.Set
	batchSet.Reserve(len(batch))
	for _, name := range batch {
		batchSet.AddString(name)
	}
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	newChildren := make([]childPartitionMeta, 0, len(pm.Children))
	for _, ch := range pm.Children {
		if batchSet.HasString(ch.Name) {
			continue
		}
		newChildren = append(newChildren, ch)
	}
	if batchSet.HasString(pm.DefaultChild) {
		pm.DefaultChild = ""
	}
	pm.Children = newChildren

	saved := make([]savedPartitionEntry, 0, len(batch))
	var detached []*durable.Table
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)

	reattachDetached := func(baseErr error) error {
		for _, dt := range detached {
			if aerr := d.reattachTxnTableLocked(dt); aerr != nil {
				baseErr = errors.Join(baseErr, aerr)
			}
		}
		return baseErr
	}

	for _, name := range batch {
		t, exists := d.tables.find(name)
		if !exists {
			continue
		}
		meta := d.catalog.Tables.get(name)
		storagePath := d.tablePathForMeta(meta)
		if t.collection != nil {
			if d.txnLog == nil {
				pm.Children = oldChildren
				pm.DefaultChild = oldDefault
				return 0, reattachDetached(errors.New("vibedb: database transaction log is not open"))
			}
			if err := d.txnLog.DetachTable(t.collection); err != nil {
				pm.Children = oldChildren
				pm.DefaultChild = oldDefault
				return 0, reattachDetached(fmt.Errorf("vibedb: detach expired partition %q: %w", name, err))
			}
			detached = append(detached, t.collection)
		}
		saved = append(saved, savedPartitionEntry{name: name, meta: meta, tbl: t})
		d.catalog.Tables.remove(name)
		d.tables.remove(name)
		if t.collection != nil || t.file != nil {
			d.retired = append(d.retired, retiredTable{
				name: name, path: storagePath,
				journal: durable.RecoveryJournalPath(storagePath),
				file:    t.file, collection: t.collection,
			})
		}
	}

	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			pm.Children = oldChildren
			pm.DefaultChild = oldDefault
			for _, sv := range saved {
				d.catalog.Tables.set(sv.name, sv.meta)
				d.tables.set(sv.name, sv.tbl)
			}
			d.retired = d.retired[:retiredBefore]
			d.catalogWritePending = previousPending
			err = reattachDetached(err)
		} else {
			d.advanceLayoutEpochLocked()
		}
		return 0, err
	}
	for _, sv := range saved {
		d.hnswOnDropTableLocked(sv.name)
		d.sidecarsOnDropTableLocked(sv.name)
	}
	d.advanceLayoutEpochLocked()
	if err := d.settleDroppedTablesLocked(); err != nil {
		return int64(len(saved)), err
	}
	_ = parentName
	return int64(len(saved)), nil
}

// detachDroppedChildFromParentLocked removes a child partition descriptor from
// its parent tableMeta during DROP TABLE <child>. Caller holds d.mu.
func (d *database) detachDroppedChildFromParentLocked(childName string, childMeta *tableMeta) (restore func()) {
	if childMeta == nil || !childMeta.Partitioning.isChild() {
		return nil
	}
	parent := d.tables.get(childMeta.Partitioning.Parent)
	if parent == nil || parent.meta == nil || parent.meta.Partitioning == nil {
		return nil
	}
	pm := parent.meta.Partitioning
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	if pm.DefaultChild == childName {
		pm.DefaultChild = ""
	} else {
		for i := range pm.Children {
			if pm.Children[i].Name == childName {
				pm.Children = append(slices.Clone(pm.Children[:i]), pm.Children[i+1:]...)
				break
			}
		}
	}
	return func() {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
	}
}

// sealTableStorage is the synchronous ALTER TABLE ... SEAL hook.
// Non-columnar and empty tables succeed as a no-op; columnar wide-block
// sealing wires into this single entry point.
func (d *database) sealTableStorage(ctx context.Context, name string, t *table) error {
	return d.sealTableStorageWithMeta(ctx, name, t, nil, nil)
}

func (d *database) sealTableStorageWithMeta(
	ctx context.Context,
	name string,
	t *table,
	parentClusterBy []string,
	parentSkipColumns []string,
) error {
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if t == nil || t.meta == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if t.meta.Partitioning.isParent() {
		pm := t.meta.Partitioning
		for i := range pm.Children {
			chName := pm.Children[i].Name
			if ch := d.tables.get(chName); ch != nil {
				if err := d.sealTableStorageWithMeta(ctx, chName, ch, pm.ClusterBy, pm.SkipColumns); err != nil {
					return err
				}
			}
		}
		if pm.DefaultChild != "" {
			if ch := d.tables.get(pm.DefaultChild); ch != nil {
				if err := d.sealTableStorageWithMeta(ctx, pm.DefaultChild, ch, pm.ClusterBy, pm.SkipColumns); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if t.collection == nil || !t.isColumnar() {
		return nil
	}
	clusterByNames := parentClusterBy
	skipColNames := parentSkipColumns
	if pm := t.meta.Partitioning; pm != nil {
		if len(clusterByNames) == 0 {
			clusterByNames = pm.ClusterBy
		}
		if len(skipColNames) == 0 {
			skipColNames = pm.SkipColumns
		}
		if pm.isChild() && (len(clusterByNames) == 0 || len(skipColNames) == 0) {
			if parent := d.tables.get(pm.Parent); parent != nil && parent.meta != nil && parent.meta.Partitioning != nil {
				if len(clusterByNames) == 0 {
					clusterByNames = parent.meta.Partitioning.ClusterBy
				}
				if len(skipColNames) == 0 {
					skipColNames = parent.meta.Partitioning.SkipColumns
				}
			}
		}
	}
	var clusterByCols []int
	var skipTextCols []int
	for _, colName := range clusterByNames {
		if idx := findColumnarColIndex(t.columnarCols, colName); idx >= 0 {
			clusterByCols = append(clusterByCols, idx)
		}
	}
	for _, colName := range skipColNames {
		if idx := findColumnarColIndex(t.columnarCols, colName); idx >= 0 {
			if t.columnarCols[idx].Type == columnbatch.TypeBytes {
				skipTextCols = append(skipTextCols, idx)
			}
		}
	}
	if len(skipTextCols) == 0 {
		for i := range t.columnarCols {
			if t.columnarCols[i].Type == columnbatch.TypeBytes {
				skipTextCols = append(skipTextCols, i)
			}
		}
	}
	_, err := t.collection.SealWideColumnar(clusterByCols, skipTextCols)
	return err
}

func findColumnarColIndex(cols []columnbatch.ColSpec, name string) int {
	clean := strings.TrimPrefix(name, "/")
	for i := range cols {
		if cols[i].Name == clean {
			return i
		}
	}
	return -1
}
