package driver

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/pkg/dbjob"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

// recoverVisibleNamespace re-establishes every namespace fence that a prior
// process may have lost after publishing a rename but before a terminal close.
// Pending-fence flags are necessarily in-memory, so a reopen cannot know which
// one failed. Fencing both possible directories is the bounded recovery record:
// the catalog parent first, then the table directory before any visible table
// file is opened.
func (d *database) recoverVisibleNamespace() error {
	parent := filepath.Dir(d.path)
	if err := d.directorySync(parent); err != nil {
		return fmt.Errorf(
			"%w: recover SQL catalog namespace fence: %w",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	info, err := os.Stat(d.dataDir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("vibedb: inspect SQL table directory: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf(
			"vibedb: SQL table path %s is not a directory",
			d.dataDir,
		)
	}
	if err := d.directorySync(d.dataDir); err != nil {
		return fmt.Errorf(
			"%w: recover SQL table namespace fence: %w",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	return nil
}

type protectedStoragePath struct {
	path string
	name string
}

type protectedStoragePaths struct {
	idx     bytemap.Table[uint32]
	entries []protectedStoragePath
}

func (p *protectedStoragePaths) reserve(n int) {
	if n <= 0 {
		return
	}
	p.idx.Reserve(n)
	if cap(p.entries) < n {
		p.entries = make([]protectedStoragePath, 0, n)
	}
}

func (p *protectedStoragePaths) get(path string) (string, bool) {
	idx, ok := p.idx.GetString(path)
	if !ok || int(idx) >= len(p.entries) {
		return "", false
	}
	return p.entries[idx].name, true
}

func (p *protectedStoragePaths) set(path, name string) {
	if idx, ok := p.idx.GetString(path); ok && int(idx) < len(p.entries) {
		p.entries[idx].name = name
		return
	}
	p.idx.PutString(path, uint32(len(p.entries)))
	p.entries = append(p.entries, protectedStoragePath{path: path, name: name})
}

type catalogTableOpen struct {
	name        string
	table       *table
	file        *os.File
	apply       bool
	capture     bool
	distributed bool
	// relation is 1 + the relation-directory index of an added relation.
	relation int
}

func (d *database) openCatalogTablesWithTransactionsLocked(openOptions ReplicatedOpenOptions) error {
	requests := make([]durable.TransactionTableOpen, 0, d.tables.len()+3)
	opened := make([]catalogTableOpen, 0, d.tables.len()+3)
	abortFiles := func(cause error) error {
		for i := range opened {
			cause = errors.Join(cause, opened[i].file.Close())
		}
		return cause
	}
	if path := d.distributedTransactionStatePath(); path != "" {
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err == nil {
			opened = append(opened, catalogTableOpen{file: file, distributed: true})
			requests = append(requests, durable.TransactionTableOpen{
				File: file, Options: distributedTransactionStateOptions(),
			})
		} else if !os.IsNotExist(err) {
			return abortFiles(err)
		}
	}
	if d.catalog.hasReplicatedApply() {
		if err := d.appendReplicatedApplyOpensLocked(&opened, &requests); err != nil {
			return abortFiles(err)
		}
	}
	var stackNames [linearNameLimit]string
	names := d.tables.sortedNames(stackNames[:0])
	for _, name := range names {
		t := d.tables.get(name)
		path := d.tablePathForMeta(t.meta)
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if os.IsNotExist(err) {
			if t.meta.Materialized {
				return abortFiles(fmt.Errorf(
					"vibedb: materialized SQL table %q is missing its data file",
					name,
				))
			}
			continue
		}
		if err != nil {
			return abortFiles(err)
		}
		options := t.durableOptions()
		// The durable page catalog is authoritative after an interrupted online
		// index publication. Nil rehydrates that complete durable definition.
		options.Indexes = nil
		opened = append(opened, catalogTableOpen{
			name: name, table: t, file: file,
		})
		requests = append(requests, durable.TransactionTableOpen{
			File: file, Options: options,
		})
	}
	for i := range requests {
		requests[i].Options.OpenWriterLockContext = openOptions.WriterLockContext
		requests[i].Options.OpenWriterLockDeadline = openOptions.WriterLockDeadline
	}
	txnOptions := durable.TxnLogOptions{}
	if d.catalog.hasReplicatedShardStore() {
		if capBytes := replicatedTransactionMarkerBytes(d.catalog.replicatedShardStoreRaw); capBytes != 0 {
			txnOptions = durable.TxnLogOptions{Capacity: capBytes, SealedCapacity: true, PortableCapacity: true}
		}
	}
	var retention startupRetention
	defer retention.release()
	if !d.catalog.hasReplicatedApply() && !d.catalog.hasReplicatedShardStore() && len(requests) > 0 {
		retention.dir = d.dataDir
		match := retention.matches
		for i := range requests {
			if opened[i].table != nil {
				requests[i].RetainJournal = match
			}
		}
	}
	collections, txnLog, checkpointGroup, err := d.openCatalogTableBatchLocked(txnOptions, requests, opened)
	if err != nil {
		return abortFiles(err)
	}
	return d.attachAndValidateOpenedTablesLocked(opened, collections, txnLog, checkpointGroup, &retention)
}

func (d *database) appendReplicatedApplyOpensLocked(
	opened *[]catalogTableOpen,
	requests *[]durable.TransactionTableOpen,
) error {
	rs := currentReplicatedStorageSeam()
	if rs == nil {
		return errNoReplBuild
	}
	spec, ok, err := d.activeReplicatedApplySpec()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: active apply spec missing", ErrReplicatedApplyMismatch)
	}
	path := spec.ApplyPath
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if os.IsNotExist(err) {
		return fmt.Errorf(
			"%w: hidden table %s is missing",
			ErrReplicatedApplyMismatch, path,
		)
	}
	if err != nil {
		return err
	}
	*opened = append(*opened, catalogTableOpen{file: file, apply: true})
	*requests = append(*requests, durable.TransactionTableOpen{
		File: file, Options: spec.ApplyOptions,
	})
	capturePath := spec.CapturePath
	hasSidecar, hasCaptureMember, sidecarErr := durable.CheckpointGroupHasMember(
		d.dataDir, driverTransitionCaptureTableName,
	)
	captureFile, captureErr := os.OpenFile(capturePath, os.O_RDWR, 0)
	if os.IsNotExist(captureErr) {
		if sidecarErr == nil && hasSidecar && hasCaptureMember {
			return fmt.Errorf(
				"%w: hidden capture table %s is missing",
				ErrReplicatedApplyMismatch, capturePath,
			)
		}
	} else if captureErr != nil {
		return captureErr
	} else if sidecarErr == nil && hasSidecar && !hasCaptureMember {
		// A crash between publishing a lazily created capture file and
		// atomically adding it to the checkpoint sidecar leaves an empty
		// generation-1 residue outside the group. Clean only that exact
		// residue; fail closed on any non-empty or modified file.
		report, verifyErr := durable.Verify(captureFile)
		closeErr := captureFile.Close()
		if verifyErr != nil || closeErr != nil || len(report.Findings) != 0 ||
			report.Documents != 0 || report.Generation != 1 {
			return errors.Join(
				fmt.Errorf("%w: unattached hidden capture table %s", ErrReplicatedApplyMismatch, capturePath),
				verifyErr, closeErr,
			)
		}
		if rmErr := os.Remove(capturePath); rmErr != nil && !os.IsNotExist(rmErr) {
			return rmErr
		}
		if rmErr := os.Remove(durable.RecoveryJournalPath(capturePath)); rmErr != nil && !os.IsNotExist(rmErr) {
			return rmErr
		}
		if syncErr := d.directorySync(d.dataDir); syncErr != nil {
			return syncErr
		}
	} else {
		*opened = append(*opened, catalogTableOpen{file: captureFile, capture: true})
		*requests = append(*requests, durable.TransactionTableOpen{
			File: captureFile, Options: spec.CaptureOptions,
		})
	}
	// Open exactly the added relations the durable membership names.
	relations, err := rs.ReadAddedRelations(d.dataDir)
	if err != nil {
		return err
	}
	directory := make([]replicatedAddedRelation, len(relations))
	names := make([]string, len(relations))
	for i, rel := range relations {
		directory[i] = replicatedAddedRelation{Name: rel.Name, Storage: rel.Path}
		names[i] = rel.Name
	}
	d.setReplicatedRelationDirectory(directory)
	var named []bool
	if len(names) != 0 {
		if _, named, err = durable.CheckpointGroupNamesMembers(d.dataDir, names); err != nil {
			return err
		}
	}
	for i, rel := range relations {
		if i >= len(named) || !named[i] {
			continue
		}
		file, err := os.OpenFile(rel.Path, os.O_RDWR, 0)
		if err != nil {
			return fmt.Errorf("%w: added relation %q storage: %w",
				ErrReplicatedApplyMismatch, rel.Name, err)
		}
		*opened = append(*opened, catalogTableOpen{file: file, relation: i + 1})
		*requests = append(*requests, durable.TransactionTableOpen{
			File: file, Options: rel.Options,
		})
	}
	return nil
}

func (d *database) openCatalogTableBatchLocked(
	txnOptions durable.TxnLogOptions,
	requests []durable.TransactionTableOpen,
	opened []catalogTableOpen,
) ([]*durable.Table, *durable.TxnLog, *durable.CheckpointGroup, error) {
	if !d.catalog.hasReplicatedApply() {
		collections, txnLog, err := durable.OpenTablesWithTransactions(
			d.dataDir, txnOptions, requests,
		)
		return collections, txnLog, nil, err
	}
	relationDir := d.getReplicatedRelationDirectory()
	groupNames := make([]string, len(opened))
	for i, entry := range opened {
		switch {
		case entry.apply:
			groupNames[i] = driverSystemTableName
		case entry.capture:
			groupNames[i] = driverTransitionCaptureTableName
		case entry.relation != 0:
			groupNames[i] = relationDir[entry.relation-1].Name
		case entry.name != "":
			groupNames[i] = entry.name
		default:
			return nil, nil, nil, fmt.Errorf(
				"%w: unsupported checkpoint-group participant",
				ErrReplicatedApplyMismatch,
			)
		}
	}
	replicatedCheckpointOpts := durable.CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true, OverlaySlotGeometry: true}
	var (
		collections     []*durable.Table
		txnLog          *durable.TxnLog
		checkpointGroup *durable.CheckpointGroup
		err             error
	)
	switch {
	case len(d.getSchemaTransition()) != 0 && !d.isSchemaMembershipSelected():
		collections, txnLog, checkpointGroup, err =
			durable.OpenTablesWithCheckpointMembershipTransition(
				d.dataDir, txnOptions, requests, groupNames,
				d.getSchemaMembership(), d.getSchemaCheckpointAuthority(),
				durable.CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true},
			)
	case d.isReplicatedSnapshotRecovery():
		collections, txnLog, checkpointGroup, err =
			durable.OpenTablesWithSnapshotCheckpointGroup(
				d.dataDir, txnOptions, requests, groupNames,
				driverSystemTableName,
				replicatedCheckpointOpts,
			)
		if errors.Is(err, durable.ErrCheckpointGroupSeedChanged) {
			err = errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
	case d.isReplicatedSeedRecovery():
		collections, txnLog, checkpointGroup, err =
			durable.OpenTablesWithSeededCheckpointGroup(
				d.dataDir, txnOptions, requests, groupNames,
				driverSystemTableName,
				replicatedCheckpointOpts,
			)
	default:
		collections, txnLog, checkpointGroup, err =
			durable.OpenTablesWithCheckpointGroup(
				d.dataDir, txnOptions, requests, groupNames,
				replicatedCheckpointOpts,
			)
	}
	if errors.Is(err, durable.ErrCheckpointGroupMissing) {
		d.setReplicatedSeedPending(d.isReplicatedSeedRecovery())
		collections, txnLog, err = durable.OpenTablesWithTransactions(
			d.dataDir, txnOptions, requests,
		)
	}
	return collections, txnLog, checkpointGroup, err
}

func (d *database) attachAndValidateOpenedTablesLocked(
	opened []catalogTableOpen,
	collections []*durable.Table,
	txnLog *durable.TxnLog,
	checkpointGroup *durable.CheckpointGroup,
	retention *startupRetention,
) error {
	// Transfer every successful batch-open resource before the first fallible
	// profile or catalog-mirror validation. Failed-open teardown then owns the
	// complete set and cannot leak a later table or the transaction log.
	var recoveredImage bool
	hasReplicatedShardStore := d.catalog.hasReplicatedShardStore()
	rs := currentReplicatedStorageSeam()
	var activeSpec ReplicatedStorageSpec
	var hasActiveSpec bool
	if d.catalog.hasReplicatedApply() {
		var err error
		if activeSpec, hasActiveSpec, err = d.activeReplicatedApplySpec(); err != nil {
			return err
		}
	}
	relationDir := d.getReplicatedRelationDirectory()
	for i := range opened {
		entry := opened[i]
		collection := collections[i]
		if entry.distributed {
			d.setDistributedTxnFile(entry.file)
			d.setDistributedTxnTable(collection)
			continue
		}
		if entry.apply {
			d.setReplicatedApplyFile(entry.file)
			d.setReplicatedApplyTable(collection)
			continue
		}
		if entry.capture {
			d.setReplicatedCaptureFile(entry.file)
			d.setReplicatedCaptureTable(collection)
			continue
		}
		if entry.relation != 0 {
			rel := relationDir[entry.relation-1]
			d.appendReplicatedRelation(ReplicatedOpenRelation{
				Name: rel.Name, Storage: rel.Storage, File: entry.file, Table: collection,
			})
			continue
		}
		entry.table.file = entry.file
		entry.table.collection = collection
		entry.table.attachSQLTypedTupleSchema()
		// After a crash the publisher may reconnect after ordinary SQL
		// writers. Preserve the journal path for recovered columnar redo.
		if checkpointGroup == nil && !hasReplicatedShardStore {
			recoveredImage = recoveredImage || collection.CanRecoverFold()
			if entry.table.isColumnar() && (collection.HasRecoveredImage() || collection.LiveReplayWindow()) {
				entry.table.columnarCursors.Or(keepColumnarRedo)
			}
		}
	}
	if recoveredImage && retention.dir != "" {
		retention.preservePublisherWindows(opened)
	}
	d.txnLog = txnLog
	d.checkpointGroup = checkpointGroup
	if checkpointGroup != nil && checkpointGroup.SeedActivationPending() {
		d.setReplicatedSeedPending(true)
	}
	for i := range opened {
		entry := opened[i]
		collection := collections[i]
		if entry.distributed {
			if err := validateDistributedTransactionStateTable(collection); err != nil {
				return err
			}
			continue
		}
		if entry.apply {
			if rs == nil {
				return errNoReplBuild
			}
			if err := rs.ValidateApplyTable(d.catalog.catalogHost(), collection); err != nil {
				return err
			}
			continue
		}
		if entry.capture {
			if rs == nil || !hasActiveSpec {
				return ErrReplicatedApplyMismatch
			}
			o := activeSpec.CaptureOptions
			if collection == nil || !collection.HasOpaqueValues() || !collection.HasSynchronousDurability() || !collection.SupportsUpdate() ||
				collection.MaxKeyBytes() != o.MaxKeyBytes || collection.MaxDocumentBytes() != o.MaxDocumentBytes ||
				collection.MaxBatchDocuments() != o.MaxBatchDocuments || collection.MaxBatchBytes() != o.MaxBatchBytes {
				return ErrReplicatedApplyMismatch
			}
			continue
		}
		if hasReplicatedShardStore {
			continue
		}
		if !entry.table.meta.Materialized {
			entry.table.meta.Materialized = true
			d.catalogWritePending = true
		}
		changed, syncErr := entry.table.syncIndexMeta()
		if syncErr != nil {
			return fmt.Errorf(
				"vibedb: read durable table %q index catalog: %w",
				entry.name, syncErr,
			)
		}
		if changed {
			d.catalogWritePending = true
		}
	}
	return nil
}

func readCatalogFile(path string) ([]byte, bool, error) {
	return readCatalogWithJobs(path, nil)
}
func readCatalogWithJobs(path string, journal *dbjob.FileStore) ([]byte, bool, error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, false, err
	}
	if info.Size() > maxCatalogBytes {
		_ = file.Close()
		return nil, false, fmt.Errorf(
			"%w: %s is %d bytes, maximum is %d",
			ErrCatalogTooLarge, path, info.Size(), maxCatalogBytes,
		)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxCatalogBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return nil, false, readErr
	}
	if closeErr != nil {
		return nil, false, closeErr
	}
	if len(raw) > maxCatalogBytes {
		return nil, false, fmt.Errorf(
			"%w: %s grew beyond %d bytes while it was read",
			ErrCatalogTooLarge, path, maxCatalogBytes,
		)
	}
	payload, frame, err := splitCatalogCommit(raw)
	if err == nil && journal != nil {
		err = journal.RestoreCatalog(frame)
	}
	if err != nil {
		return nil, false, fmt.Errorf("vibedb: read SQL catalog %s: %w", path, err)
	}
	return payload, true, nil
}

// canonicalCatalogPath gives the catalog, writer lock, and table directory one
// filesystem identity. An existing catalog is resolved through every symlink;
// a new catalog resolves its already-existing parent before the three sibling
// paths are derived. Silently creating missing ancestors would make CREATE
// TABLE acknowledge data whose ancestor directory entries were never fenced,
// and a lexical path through a symlink would permit a second lock beside the
// same real catalog.
func canonicalCatalogPath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if _, err := os.Lstat(absolute); err == nil {
		resolved, resolveErr := filepath.EvalSymlinks(absolute)
		if resolveErr != nil {
			return "", fmt.Errorf(
				"vibedb: resolve SQL catalog path %s: %w",
				absolute, resolveErr,
			)
		}
		return resolved, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	parent := filepath.Dir(absolute)
	resolvedParent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", fmt.Errorf(
			"vibedb: SQL catalog parent directory must already exist: %w",
			err,
		)
	}
	info, err := os.Stat(resolvedParent)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf(
			"vibedb: SQL catalog parent %s is not a directory",
			resolvedParent,
		)
	}
	return filepath.Join(resolvedParent, filepath.Base(absolute)), nil
}
