package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// referencingRowsPage is the number of referencing rows read at once.
const referencingRowsPage = 1024

// referencingSQLKeys bounds the referenced keys sent as a SQL condition. A
// longer list reads every row's foreign key and compares it here, in one pass.
const referencingSQLKeys = 1024

// referencedKeys is a set of referenced keys that a transaction deletes or
// changes, and the foreign key whose child rows must not hold one of them.
type referencedKeys struct {
	table  string
	cols   []string
	set    map[string]struct{}
	tuples [][]distribution.Scalar
	where  string
	params []shardservice.Param
	// compared reports that where only drops rows without a complete foreign
	// key, so each row's key is still compared with set.
	compared bool
}

func newReferencedKeys(ref referencingClusterFK, tuples [][]distribution.Scalar) (*referencedKeys, error) {
	k := &referencedKeys{
		table: ref.childTable, cols: ref.fk.Columns, tuples: tuples,
		set: make(map[string]struct{}, len(tuples)),
	}
	for _, tuple := range tuples {
		key, err := canonicalScalarTupleKey(tuple)
		if err != nil {
			return nil, err
		}
		k.set[key] = struct{}{}
	}
	limit := referencingSQLKeys
	if n := fkCompositeBatchLimit(len(k.cols)); n > 0 {
		limit = n
	}
	var where strings.Builder
	if len(tuples) <= limit {
		params, err := appendFKTuplePredicate(&where, k.cols, tuples)
		if err != nil {
			return nil, err
		}
		k.where, k.params = where.String(), params
		return k, nil
	}
	for i, col := range k.cols {
		if i > 0 {
			where.WriteString(" AND ")
		}
		where.WriteString(quoteSQLIdentifier(col) + " IS NOT NULL")
	}
	k.where, k.compared = where.String(), true
	return k, nil
}

// referencingKeyReader reads the latest committed rows of a child table that
// hold a referenced key. With txn zero, prepared writes are ignored. With txn
// set, another transaction's prepared write to the child table is an error
// that names it when this gateway runs it, and is waited for briefly
// otherwise. visit is called serially, may see a key again after a topology
// change, and must not keep key.
type referencingKeyReader interface {
	referencingKeys(ctx context.Context, keys *referencedKeys, txn uint64, visit func(group uint64, key []byte) error) error
}

func (a *ShardParticipantAdapter) referencingKeyReader() referencingKeyReader {
	r, _ := a.Store.(referencingKeyReader)
	return r
}

func (s *DistributedTxSession) referencingKeyReader() referencingKeyReader {
	switch p := s.coord.Participants().(type) {
	case referencingKeyReader:
		return p
	case *ShardParticipantAdapter:
		return p.referencingKeyReader()
	}
	return nil
}

func (s *ReplicatedShardParticipantStore) referencingKeys(ctx context.Context, keys *referencedKeys, txn uint64, visit func(group uint64, key []byte) error) error {
	ctx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		snap := s.catalog.Current()
		if snap == nil {
			return ErrNoCatalog
		}
		err := s.referencingKeysAt(ctx, snap, keys, txn, visit)
		if err == nil || attempt >= defaultMaxRetries {
			return err
		}
		// The shards moved: the new catalog can place a row on a shard this
		// pass did not ask, so the whole table is read again.
		if _, ok := s.maybeRefresh(ctx, snap, err); !ok {
			return err
		}
	}
}

func (s *ReplicatedShardParticipantStore) referencingKeysAt(ctx context.Context, snap *Snapshot, keys *referencedKeys, txn uint64, visit func(group uint64, key []byte) error) error {
	shards, err := tableShardsInto(snap, keys.table, nil)
	if err != nil {
		return err
	}
	if len(shards) == 1 {
		return s.referencingShardKeys(ctx, snap, shards[0].groupID, keys, txn, visit)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	for _, shard := range shards {
		wg.Go(func() {
			err := s.referencingShardKeys(ctx, snap, shard.groupID, keys, txn, func(group uint64, key []byte) error {
				mu.Lock()
				defer mu.Unlock()
				if first != nil {
					return first
				}
				return visit(group, key)
			})
			if err != nil {
				mu.Lock()
				if first == nil {
					first = err
					cancel()
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return first
}

func (s *ReplicatedShardParticipantStore) referencingShardKeys(ctx context.Context, snap *Snapshot, group uint64, keys *referencedKeys, txn uint64, visit func(group uint64, key []byte) error) error {
	route, err := s.resolveRoute(snap, group)
	if err != nil {
		return err
	}
	profile, _, _, err := s.resolveTableProfile(snap, keys.table)
	if err != nil {
		return err
	}
	pkCols := tablePrimaryKeyColumns(profile.PrimaryKeys)
	if len(pkCols) == 0 {
		pkCols = []string{"id"}
	}
	columns := pkCols
	if keys.compared {
		columns = slices.Concat(pkCols, keys.cols)
	}
	req := &shardservice.ShardRequest{
		Distribution:         route.Distribution,
		Shard:                route.Shard,
		AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
		RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
		OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
		ExecutionMode:        shardservice.ExecutionReadOnly,
		ReadPolicy:           shardservice.ReadStrong,
		CommittedRead:        true,
		SQL:                  keys.query(columns),
		Params:               keys.params,
	}
	if txn != 0 {
		req.CommittedReadTransaction, req.CommittedReadRelation = s.deriveTxnID(txn), profile.Relation
	}
	req.Deadline, _ = statementDeadline(ctx)
	for waits := 0; ; waits++ {
		err := s.queryPages(ctx, route, req, func(resp *shardservice.ShardResponse) error {
			if resp.Rows.Len() == 0 {
				return nil
			}
			if resp.Rows.Columns() != len(columns) {
				return ErrReplicatedTransaction
			}
			ids, held := resp.Rows.Head(len(pkCols)), resp.Rows
			if keys.compared {
				for range pkCols {
					held = held.DropColumn(0)
				}
			}
			for row := range resp.Rows.Len() {
				if keys.compared {
					_, key, ok := rowToScalarTuple(&held, row, len(keys.cols))
					if !ok {
						return ErrReplicatedTransaction
					}
					if _, hit := keys.set[key]; !hit {
						continue
					}
				}
				page, err := participantPageRow(keys.table, len(pkCols), &ids, row)
				if err != nil {
					return err
				}
				if err := visit(group, page.key); err != nil {
					return err
				}
			}
			return nil
		})
		if !errors.Is(err, ErrReplicatedReadIntentActive) {
			return err
		}
		if err := s.waitForReferencingIntent(ctx, group, err, waits); err != nil {
			return err
		}
	}
}

func (k *referencedKeys) query(columns []string) string {
	var q strings.Builder
	q.WriteString("SELECT ")
	for i, col := range columns {
		if i > 0 {
			q.WriteString(", ")
		}
		q.WriteString(quoteSQLIdentifier(col))
	}
	q.WriteString(" FROM " + quoteSQLIdentifier(k.table) + " WHERE " + k.where)
	return q.String()
}

// queryPages runs req once on its shard and hands fn the result page by page,
// all from one snapshot. An error of fn ends the query.
func (s *ReplicatedShardParticipantStore) queryPages(ctx context.Context, route ReplicatedRoute, req *shardservice.ShardRequest, fn func(*shardservice.ShardResponse) error) error {
	ctx = context.WithValue(ctx, sqlCursorPinKey{}, &sqlCursorPin{})
	req.Cursor = shardservice.SQLCursorRequest{Op: shardservice.SQLCursorOpen, PageBytes: shardPageBytes}
	var id uint64
	for {
		resp, err := s.executor.QuerySQL(ctx, route, req)
		if err == nil && resp == nil {
			err = ErrStaleGeneration
		} else if err == nil && resp.Kind == shardservice.ResponseError {
			err = shardError(resp)
		}
		if err == nil {
			id = resp.CursorID
			err = fn(resp)
		}
		if err == nil && id != 0 {
			req.Cursor = shardservice.SQLCursorRequest{Op: shardservice.SQLCursorNext, PageBytes: shardPageBytes, ID: id}
			continue
		}
		if id != 0 {
			// Best effort: the shard drops a cursor nobody reads.
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			req.Cursor = shardservice.SQLCursorRequest{Op: shardservice.SQLCursorClose, ID: id}
			_, _ = s.executor.QuerySQL(closeCtx, route, req)
		}
		return err
	}
}

// referencingIntentWaits bounds the waits for transactions of other gateways,
// which together last about 100 ms.
const referencingIntentWaits = 8

// waitForReferencingIntent handles a read refused by another transaction's
// prepared write. It returns nil when the read may run again.
func (s *ReplicatedShardParticipantStore) waitForReferencingIntent(ctx context.Context, group uint64, refusal error, waits int) error {
	conflict := &distributedtxn.SerializationFailureError{GroupID: group}
	owner, ok := replicatedIntentOwner(refusal)
	if !ok {
		return conflict
	}
	g := s.getOrCreateGroup(group)
	g.mu.RLock()
	for txn := range g.stagedTxns {
		if s.deriveTxnID(txn) == owner {
			conflict.ConflictTxnID = txn
			break
		}
	}
	g.mu.RUnlock()
	// The coordinator decides whether this transaction waits for one of its own.
	if conflict.ConflictTxnID != 0 || waits >= referencingIntentWaits {
		return conflict
	}
	if s.settleOwner(ctx, group, owner).settled {
		return nil
	}
	return waitReferencingBackoff(ctx, waits)
}

func waitReferencingBackoff(ctx context.Context, waits int) error {
	timer := time.NewTimer(min(time.Millisecond<<waits, 25*time.Millisecond))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

// referencingRows returns the child rows of ref that hold one of tuples as
// this transaction sees them, and makes the commit fail when another
// transaction has added one by then. With refuse set, the first row is the
// violation it returns, now or at commit, and no rows are returned.
func (s *DistributedTxSession) referencingRows(ctx context.Context, snap *Snapshot, ref referencingClusterFK, tuples [][]distribution.Scalar, refuse error) ([]distributedCandidateRow, error) {
	keys, err := newReferencedKeys(ref, tuples)
	if err != nil {
		return nil, err
	}
	childPtrs, err := compileFKPointers(ref.fk.Pointers)
	if err != nil {
		return nil, err
	}
	holds := func(doc []byte) bool {
		tuple, found, err := extractScalarTuple(doc, childPtrs)
		if err != nil || !found {
			return false
		}
		key, err := canonicalScalarTupleKey(tuple)
		if err != nil {
			return false
		}
		_, hit := keys.set[key]
		return hit
	}
	var matched []distributedCandidateRow
	reader := s.referencingKeyReader()
	if reader == nil {
		err := s.forEachTableRow(ctx, snap, ref.childTable, func(row distributedCandidateRow) error {
			if !holds(row.doc) {
				return nil
			}
			if refuse != nil {
				return refuse
			}
			matched = append(matched, row.clone())
			return nil
		})
		return matched, err
	}

	// The transaction's own writes replace the committed rows below.
	shards, err := tableShardsInto(snap, ref.childTable, nil)
	if err != nil {
		return nil, err
	}
	prefix := append([]byte(ref.childTable), 0, 0)
	own := make(map[string]struct{})
	for _, shard := range shards {
		if err := s.txn.StagedWrites(shard.groupID, prefix, func(key, doc []byte) error {
			own[string(key)] = struct{}{}
			if doc == nil || !holds(doc) {
				return nil
			}
			if refuse != nil {
				return refuse
			}
			matched = append(matched, childRow(shard.groupID, key, doc, len(ref.childTable)))
			return nil
		}); err != nil {
			return nil, err
		}
	}
	committed := make(map[uint64][][]byte)
	seen := make(map[string]struct{})
	if err := reader.referencingKeys(ctx, keys, 0, func(group uint64, key []byte) error {
		if _, ok := own[string(key)]; ok {
			return nil
		}
		if refuse != nil {
			return refuse
		}
		if _, ok := seen[string(key)]; !ok {
			seen[string(key)] = struct{}{}
			committed[group] = append(committed[group], bytes.Clone(key))
		}
		return nil
	}); err != nil {
		return nil, wrapDistributedTxError(err)
	}
	for group, groupKeys := range committed {
		for len(groupKeys) > 0 {
			page := groupKeys[:min(len(groupKeys), referencingRowsPage)]
			groupKeys = groupKeys[len(page):]
			docs, found, err := s.txn.ReadBatch(ctx, group, page)
			if err != nil {
				return nil, wrapDistributedTxError(err)
			}
			for i, key := range page {
				// The row was added or changed after this transaction's
				// snapshot, so its snapshot cannot say what to do with it.
				if !found[i] || !holds(docs[i]) {
					return nil, wrapDistributedTxError(&distributedtxn.SerializationFailureError{GroupID: group, Key: key})
				}
				matched = append(matched, childRow(group, key, docs[i], len(ref.childTable)))
			}
		}
	}
	slices.SortFunc(matched, func(a, b distributedCandidateRow) int { return bytes.Compare(a.key, b.key) })

	return matched, s.txn.AddCommitCheck(ctx, func(ctx context.Context, txn uint64, staged func(uint64, []byte) bool) error {
		return reader.referencingKeys(ctx, keys, txn, func(group uint64, key []byte) error {
			if staged(group, key) {
				return nil
			}
			if refuse != nil {
				return refuse
			}
			return &distributedtxn.SerializationFailureError{GroupID: group, Key: bytes.Clone(key)}
		})
	})
}

func childRow(group uint64, key, doc []byte, table int) distributedCandidateRow {
	row := distributedCandidateRow{groupID: group, key: bytes.Clone(key), doc: bytes.Clone(doc)}
	row.pk = string(row.key[table+1:])
	return row
}

func referencingRowError(parentTable string, ref referencingClusterFK) error {
	return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
		sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
}

// parentKeyReader reports which keys, rows or unique index entries of one
// shard, are missing from its latest committed state. Another transaction's
// prepared write to one of them is waited for as in referencingKeyReader.
type parentKeyReader interface {
	missingParentKeys(ctx context.Context, group uint64, keys [][]byte, missing func(i int) error) error
}

func (s *DistributedTxSession) parentKeyReader() parentKeyReader {
	switch p := s.coord.Participants().(type) {
	case parentKeyReader:
		return p
	case *ShardParticipantAdapter:
		r, _ := p.Store.(parentKeyReader)
		return r
	}
	return nil
}

func (s *ReplicatedShardParticipantStore) missingParentKeys(ctx context.Context, group uint64, keys [][]byte, missing func(i int) error) error {
	queries := make([]replicatedPointBatchQuery, len(keys))
	for i, key := range keys {
		queries[i].key = key
		if isDistributedGlobalIndexKey(key) {
			continue
		}
		table, orderedKey, ok := splitDistributedKey(key)
		if !ok {
			return ErrReplicatedTransaction
		}
		queries[i].table, queries[i].orderedKey = table, orderedKey
	}
	for waits := 0; ; waits++ {
		answers, err := s.readPointsBatchFromShard(ctx, group, queries)
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			if err := s.waitForReferencingIntent(ctx, group, err, waits); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		for i := range answers {
			if !answers[i].Found {
				if err := missing(i); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

// requiredParents checks that the parents a statement's rows of one foreign
// key refer to exist, in the statement and, unless the commit validates that
// read itself, again at commit. The child rows must be written before
// holdUntilCommit's check runs, which it does after every write is prepared: a
// transaction that removes a parent then sees the child row.
type requiredParents struct {
	session *DistributedTxSession
	table   string
	fk      sqldriver.ClusterForeignKey
	groups  map[uint64]*requiredParentKeys
}

type requiredParentKeys struct {
	keys   [][]byte
	tuples [][]distribution.Scalar
}

func (p *requiredParents) violation(tuple []distribution.Scalar) error {
	return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
		sqldriver.ErrForeignKeyViolation, p.table, p.fk.Name, p.fk.RefTable, formatScalarTuple(tuple))
}

func (p *requiredParents) require(ctx context.Context, group uint64, key []byte, tuple []distribution.Scalar) error {
	txn := p.session.txn
	var (
		found bool
		err   error
	)
	tracked := p.session.parentKeyReader() == nil || txn.ValidatesReadsWithWrites(group)
	if tracked {
		_, found, err = txn.Read(ctx, group, key)
	} else {
		for waits := 0; ; waits++ {
			_, found, _, err = txn.ReadLatest(ctx, group, key)
			// Another gateway is changing the row: it commits or aborts soon.
			var conflict *distributedtxn.WriteConflictError
			if !errors.As(err, &conflict) || conflict.ConflictTxnID != 0 || waits >= referencingIntentWaits {
				break
			}
			if err := waitReferencingBackoff(ctx, waits); err != nil {
				return err
			}
		}
	}
	if err != nil {
		return wrapDistributedTxError(err)
	}
	if !found {
		return p.violation(tuple)
	}
	if tracked {
		return nil
	}
	if p.groups == nil {
		p.groups = make(map[uint64]*requiredParentKeys)
	}
	keys := p.groups[group]
	if keys == nil {
		keys = &requiredParentKeys{}
		p.groups[group] = keys
	}
	keys.keys = append(keys.keys, bytes.Clone(key))
	keys.tuples = append(keys.tuples, slices.Clone(tuple))
	return nil
}

func (p *requiredParents) holdUntilCommit(ctx context.Context) error {
	reader := p.session.parentKeyReader()
	for group, required := range p.groups {
		if err := p.session.txn.AddCommitCheck(ctx, func(ctx context.Context, _ uint64, staged func(uint64, []byte) bool) error {
			// A parent this transaction writes itself is settled by its own
			// checks: it would have refused to remove one with children.
			keys, tuples := make([][]byte, 0, len(required.keys)), make([][]distribution.Scalar, 0, len(required.keys))
			for i, key := range required.keys {
				if !staged(group, key) {
					keys, tuples = append(keys, key), append(tuples, required.tuples[i])
				}
			}
			if len(keys) == 0 {
				return nil
			}
			return reader.missingParentKeys(ctx, group, keys, func(i int) error { return p.violation(tuples[i]) })
		}); err != nil {
			return wrapDistributedTxError(err)
		}
	}
	return nil
}
