package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// dropTableLockedContext publishes the namespace removal before attempting
// physical cleanup. That ordering is the essential durability rule: a crash
// after the catalog rename may leave an unreachable table file, but a crash
// after deleting the file must never leave the catalog claiming the table
// still exists. Existing snapshots are retained in retired until their
// table can close, so DROP remains safe with cursors that outlive it.
func (d *database) dropTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.dropTableLockedContextJob(ctx, statement, 0)
}

func (d *database) prepareDropTableRetireLocked(name string, t *table, kind string) (retire, detached bool, err error) {
	retire = t.collection != nil || t.file != nil
	if retire {
		if err := d.checkRetirementCapacityLocked(1); err != nil {
			return false, false, err
		}
	}
	if t.collection != nil {
		if d.txnLog == nil {
			return false, false, errors.New("vibedb: database transaction log is not open")
		}
		if err := d.txnLog.DetachTable(t.collection); err != nil {
			return false, false, fmt.Errorf(
				"vibedb: detach dropped %s %q from transaction log: %w",
				kind, name, err,
			)
		}
		detached = true
	}
	return retire, detached, nil
}

func (d *database) appendRetiredTableLocked(name, storagePath string, t *table) {
	d.retired = append(d.retired, retiredTable{
		name: name, path: storagePath,
		journal: durable.RecoveryJournalPath(storagePath),
		file:    t.file, collection: t.collection,
	})
}

func (d *database) rollbackDroppedTableRetireLocked(
	name string, meta *tableMeta, t *table, retiredBefore int, previousPending, detached bool,
) error {
	d.catalog.Tables.set(name, meta)
	d.tables.set(name, t)
	d.retired = d.retired[:retiredBefore]
	d.catalogWritePending = previousPending
	if !detached {
		return nil
	}
	adoptErr := d.txnLog.AdoptTable(t.collection)
	if adoptErr != nil {
		d.retainTxnReattachLocked(t.collection)
	}
	return adoptErr
}

func (d *database) dropTableLockedContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropTable
	name := drop.Table
	t, exists := d.tables.find(name)
	if !exists {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if !drop.Cascade {
		if dependent := d.firstDependentViewLocked(name, false); dependent != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by view %q; DROP dependent views first",
				ErrDependentObjects, name, dependent,
			)
		}
		if dep := d.firstDependentPropertyGraphLocked(name); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, dep,
			)
		}
		if childTable, fkName := d.firstReferencingForeignKeyLocked(name, true); childTable != "" {
			return nil, fmt.Errorf(
				"%w: table %q is referenced by foreign key constraint %q on table %q; drop the constraint or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, fkName, childTable,
			)
		}
	}
	if !drop.Cascade && t.meta != nil && t.meta.Partitioning.isParent() {
		pm := t.meta.Partitioning
		if len(pm.Children) > 0 || pm.DefaultChild != "" {
			return nil, fmt.Errorf(
				"%w: partitioned table %q has %d attached partition(s); DROP partitions or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, len(pm.Children),
			)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop.Cascade && t.meta != nil && t.meta.Partitioning.isParent() {
		pm := t.meta.Partitioning
		var childNames []string
		for i := range pm.Children {
			childNames = append(childNames, pm.Children[i].Name)
		}
		if pm.DefaultChild != "" {
			childNames = append(childNames, pm.DefaultChild)
		}
		for len(childNames) > 0 {
			avail := maxRetiredTables - len(d.retired)
			if avail <= 0 {
				if err := d.settleDroppedTablesLocked(); err != nil {
					return nil, err
				}
				avail = maxRetiredTables - len(d.retired)
				if avail <= 0 {
					return nil, fmt.Errorf("%w: retirement queue full during CASCADE DROP", ErrTooManyRetiredTables)
				}
			}
			n := len(childNames)
			if n > avail {
				n = avail
			}
			if _, err := d.dropPartitionBatchLocked(ctx, name, pm, childNames[:n]); err != nil {
				return nil, err
			}
			childNames = childNames[n:]
		}
	}
	retire, detached, err := d.prepareDropTableRetireLocked(name, t, "table")
	if err != nil {
		return nil, err
	}
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	meta := d.catalog.Tables.get(name)
	storagePath := d.tablePathForMeta(meta)
	var rb struct {
		ownedSeqs   []namedMetaEntry[*sequenceMeta]
		savedFKs    []namedMetaEntry[[]foreignKeyMeta]
		savedViews  []namedMetaEntry[*viewMeta]
		savedGraphs []droppedPropertyGraph
	}
	var ownedSeqNames []string
	for seqName, seqMeta := range d.catalog.Sequences.all {
		if seqMeta != nil && seqMeta.OwnerTable == name {
			ownedSeqNames = append(ownedSeqNames, seqName)
			rb.ownedSeqs = append(rb.ownedSeqs, namedMetaEntry[*sequenceMeta]{name: seqName, val: seqMeta})
		}
	}
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := false
	if drop.Cascade {
		if depViews := dependentViews(d.catalog.Views, name, false); len(depViews) != 0 {
			rb.savedViews = make([]namedMetaEntry[*viewMeta], 0, len(depViews))
			for _, dep := range depViews {
				rb.savedViews = append(rb.savedViews, namedMetaEntry[*viewMeta]{name: dep, val: d.catalog.Views.get(dep)})
				d.catalog.Views.remove(dep)
				if d.removeObjectGrantsLocked(dep) {
					grantsChanged = true
				}
			}
		}
		rb.savedGraphs = d.dropDependentPropertyGraphsLocked(name)
		for otherName, otherTable := range d.tables.all {
			if otherName == name || otherTable == nil || otherTable.meta == nil || len(otherTable.meta.ForeignKeys) == 0 {
				continue
			}
			remaining := withoutReferencingFKs(otherTable.meta.ForeignKeys, name)
			if len(remaining) != len(otherTable.meta.ForeignKeys) {
				rb.savedFKs = append(rb.savedFKs, namedMetaEntry[[]foreignKeyMeta]{name: otherName, val: otherTable.meta.ForeignKeys})
				otherTable.meta.ForeignKeys = remaining
			}
		}
	}
	for _, seqName := range ownedSeqNames {
		d.catalog.Sequences.remove(seqName)
	}
	if d.removeObjectGrantsLocked(name) {
		grantsChanged = true
	}
	restoreParentPartition := d.detachDroppedChildFromParentLocked(name, meta)
	d.catalog.Tables.remove(name)
	d.tables.remove(name)
	if retire {
		d.appendRetiredTableLocked(name, storagePath, t)
	}
	published, err := d.persistCatalogJobLocked(jobID)
	if err != nil && !published {
		if restoreParentPartition != nil {
			restoreParentPartition()
		}
		if grantsChanged {
			d.catalog.Grants = savedGrants
		}
		for _, sf := range rb.savedFKs {
			if otherTable := d.tables.get(sf.name); otherTable != nil && otherTable.meta != nil {
				otherTable.meta.ForeignKeys = sf.val
			}
		}
		for _, seq := range rb.ownedSeqs {
			d.catalog.Sequences.set(seq.name, seq.val)
		}
		d.restorePropertyGraphsLocked(rb.savedGraphs)
		for _, sv := range rb.savedViews {
			d.catalog.Views.set(sv.name, sv.val)
		}
		adoptErr := d.rollbackDroppedTableRetireLocked(name, meta, t, retiredBefore, previousPending, detached)
		return nil, errors.Join(err, adoptErr)
	}
	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	_ = d.retireSequences(ownedSeqNames)
	if err != nil {
		d.advanceLayoutEpochLocked()
		return nil, err
	}
	d.hnswOnDropTableLocked(name)
	d.sidecarsOnDropTableLocked(name)
	d.advanceLayoutEpochLocked()
	if err := d.settleDroppedTablesLocked(); err != nil {
		return nil, err
	}
	return result{}, nil
}

// withoutReferencingFKs keeps the original slice intact for rollback and
// allocates a replacement only for a child that retains other constraints.
func withoutReferencingFKs(fks []foreignKeyMeta, parent string) []foreignKeyMeta {
	keep := 0
	for i := range fks {
		if fks[i].RefTable != parent {
			keep++
		}
	}
	if keep == len(fks) {
		return fks
	}
	if keep == 0 {
		return nil
	}
	kept := make([]foreignKeyMeta, 0, keep)
	for i := range fks {
		if fks[i].RefTable != parent {
			kept = append(kept, fks[i])
		}
	}
	return kept
}
