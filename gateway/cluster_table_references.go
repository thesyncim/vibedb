package gateway

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/shardservice"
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
	set    bytemap.Set
	tuples [][]distribution.Scalar
	where  string
	params []shardservice.Param
	// compared reports that where only drops rows without a complete foreign
	// key, so each row's key is still compared with set.
	compared bool
}

func (fk *clusterForeignKey) newReferencedKeys(tuples [][]distribution.Scalar) (*referencedKeys, error) {
	k := &referencedKeys{
		table: fk.Child, cols: fk.ChildColumns, tuples: tuples,
	}
	if len(tuples) > 0 {
		k.set.Reserve(len(tuples))
	}
	for _, tuple := range tuples {
		key, err := canonicalScalarTupleKey(tuple)
		if err != nil {
			return nil, err
		}
		k.set.AddString(key)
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
	shards, err := snap.tableShardsInto(keys.table, nil)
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
					if !keys.set.HasString(key) {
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

// referencingRows returns the child rows of fk that hold one of tuples as
// this transaction sees them, and makes the commit fail when another
// transaction has added one by then. With refuse set, the first row is the
// violation it returns, now or at commit, and no rows are returned.
func (s *DistributedTxSession) referencingRows(ctx context.Context, snap *Snapshot, fk *clusterForeignKey, tuples [][]distribution.Scalar, refuse error) ([]distributedCandidateRow, error) {
	keys, err := fk.newReferencedKeys(tuples)
	if err != nil {
		return nil, err
	}
	holds := func(doc []byte) bool {
		tuple, found, err := extractScalarTuple(doc, fk.child)
		if err != nil || !found {
			return false
		}
		key, err := canonicalScalarTupleKey(tuple)
		if err != nil {
			return false
		}
		return keys.set.HasString(key)
	}
	var matched []distributedCandidateRow
	reader := s.referencingKeyReader()
	if reader == nil {
		err := s.forEachTableRow(ctx, snap, fk.Child, func(row distributedCandidateRow) error {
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
	shards, err := snap.tableShardsInto(fk.Child, nil)
	if err != nil {
		return nil, err
	}
	var prefixBuf [128]byte
	prefix := append(append(prefixBuf[:0], fk.Child...), 0, 0)
	var own bytemap.Set
	for _, shard := range shards {
		if err := s.txn.StagedWrites(shard.groupID, prefix, func(key, doc []byte) error {
			own.Add(key)
			if doc == nil || !holds(doc) {
				return nil
			}
			if refuse != nil {
				return refuse
			}
			matched = append(matched, childRow(shard.groupID, key, doc, len(fk.Child)))
			return nil
		}); err != nil {
			return nil, err
		}
	}
	type committedGroupKeys struct {
		group uint64
		keys  [][]byte
	}
	var committed []committedGroupKeys
	var seen bytemap.Set
	if err := reader.referencingKeys(ctx, keys, 0, func(group uint64, key []byte) error {
		if own.Has(key) {
			return nil
		}
		if refuse != nil {
			return refuse
		}
		if seen.Add(key) {
			cloned := bytes.Clone(key)
			slot := -1
			for i := range committed {
				if committed[i].group == group {
					slot = i
					break
				}
			}
			if slot < 0 {
				committed = append(committed, committedGroupKeys{group: group, keys: [][]byte{cloned}})
			} else {
				committed[slot].keys = append(committed[slot].keys, cloned)
			}
		}
		return nil
	}); err != nil {
		return nil, wrapDistributedTxError(err)
	}
	for _, entry := range committed {
		group, groupKeys := entry.group, entry.keys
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
				matched = append(matched, childRow(group, key, docs[i], len(fk.Child)))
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
	buf := make([]byte, len(key)+len(doc))
	copy(buf, key)
	copy(buf[len(key):], doc)
	k := buf[:len(key):len(key)]
	d := buf[len(key):]
	return distributedCandidateRow{
		groupID: group,
		key:     k,
		doc:     d,
		pk:      k[table+1:],
	}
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

// requiredParents holds the parents that a statement's rows of one foreign key
// refer to. They are looked up in the statement and, unless the commit
// validates that read itself, again at commit. That check runs after every
// write is prepared, so a transaction that removes a parent meanwhile sees the
// child row.
type requiredParentKeys struct {
	group  uint64
	keys   [][]byte
	tuples [][]distribution.Scalar
}

type requiredParents struct {
	session *DistributedTxSession
	key     *stmt.ForeignKey
	groups  []requiredParentKeys
}

func (p *requiredParents) findGroup(group uint64) *requiredParentKeys {
	for i := range p.groups {
		if p.groups[i].group == group {
			return &p.groups[i]
		}
	}
	return nil
}

// require reports whether the parent stored under key exists, and holds one
// that does until commit.
func (p *requiredParents) require(ctx context.Context, group uint64, key []byte, tuple []distribution.Scalar) (bool, error) {
	txn := p.session.txn
	if p.session.parentKeyReader() == nil || txn.ValidatesReadsWithWrites(group) {
		_, found, err := txn.Read(ctx, group, key)
		return found, wrapDistributedTxError(err)
	}
	var (
		found bool
		err   error
	)
	for waits := 0; ; waits++ {
		_, found, _, err = txn.ReadLatest(ctx, group, key)
		// Another gateway is changing the row: it commits or aborts soon.
		var conflict *distributedtxn.WriteConflictError
		if !errors.As(err, &conflict) || conflict.ConflictTxnID != 0 || waits >= referencingIntentWaits {
			break
		}
		if err := waitReferencingBackoff(ctx, waits); err != nil {
			return false, err
		}
	}
	if err != nil || !found {
		return false, wrapDistributedTxError(err)
	}
	keys := p.findGroup(group)
	if keys == nil {
		if keys, err = p.holdUntilCommit(ctx, group); err != nil {
			return false, err
		}
	}
	keys.keys = append(keys.keys, bytes.Clone(key))
	keys.tuples = append(keys.tuples, slices.Clone(tuple))
	return true, nil
}

// requiredParentsScratch holds reusable buffers for batched parent lookups so
// a warmed call allocates nothing.
type requiredParentsScratch struct {
	groups    []uint64
	keys      [][]byte
	arena     []byte
	ends      []int
	ordered   []byte
	colOrder  []int
	scalars   []distribution.Scalar
	exist     []bool
	list      []requiredParentGroup
	active    int
	ctx       context.Context
	txn       *distributedtxn.InteractiveTxn
	hasReader bool
	readFn    func(int)
}

type requiredParentGroup struct {
	group   uint64
	idx     []int
	keys    [][]byte
	found   []bool
	err     error
	latest  bool
	scratch distributedtxn.ScanScratch
}

func (s *requiredParentsScratch) reset() {
	// A later batch can use fewer slots than an earlier one.
	s.groups = memlife.ReuseCap(s.groups, maxPooledParentRows)
	s.keys = memlife.ResetSlice(s.keys[:cap(s.keys)], maxPooledParentRows)
	s.arena = memlife.ReuseBytes(s.arena, maxPooledInsertBytes)
	s.ends = memlife.ReuseCap(s.ends, maxPooledParentRows)
	s.ordered = memlife.ReuseBytes(s.ordered, maxPooledInsertBytes)
	s.colOrder = memlife.ReuseCap(s.colOrder, maxPooledParentRows)
	s.scalars = memlife.ResetSlice(s.scalars[:cap(s.scalars)], maxPooledParentRows)
	s.exist = memlife.ReuseCap(s.exist, maxPooledParentRows)
	if cap(s.list) > 128 {
		s.list = nil
	}
	for i := range s.list {
		g := &s.list[i]
		g.idx = memlife.ReuseCap(g.idx, maxPooledParentRows)
		g.keys = memlife.ResetSlice(g.keys[:cap(g.keys)], maxPooledParentRows)
		g.found, g.err, g.latest = nil, nil, false
		g.scratch.Clear()
		g.scratch.Reset()
	}
	s.active, s.ctx, s.txn, s.hasReader = 0, nil, nil, false
}

func (s *requiredParentsScratch) readGroup(slot int) {
	g := &s.list[slot]
	if !s.hasReader || s.txn.ValidatesReadsWithWrites(g.group) {
		_, g.found, g.err = s.txn.ReadBatchInto(s.ctx, g.group, g.keys, &g.scratch)
		return
	}
	g.latest = true
	for waits := 0; ; waits++ {
		g.found, g.err = s.txn.ReadLatestBatchInto(s.ctx, g.group, g.keys, &g.scratch)
		var conflict *distributedtxn.WriteConflictError
		if !errors.As(g.err, &conflict) || conflict.ConflictTxnID != 0 || waits >= referencingIntentWaits {
			return
		}
		if err := waitReferencingBackoff(s.ctx, waits); err != nil {
			g.err = err
			return
		}
	}
}

// requireBatch reports which of keys exist, reading all shard groups in one
// parallel round trip and reusing s. If every key exists, parents in groups
// that are not validated with writes are held until commit.
func (p *requiredParents) requireBatch(ctx context.Context, s *requiredParentsScratch, groups []uint64, keys [][]byte, tuples [][]distribution.Scalar) ([]bool, error) {
	n := len(keys)
	s.exist = slices.Grow(s.exist[:0], n)[:n]
	exist := s.exist
	clear(exist)
	if n == 0 {
		return exist, nil
	}
	if n == 1 {
		var err error
		exist[0], err = p.require(ctx, groups[0], keys[0], tuples[0])
		return exist, err
	}
	for i := range s.active {
		g := &s.list[i]
		g.idx, g.keys, g.found, g.err, g.latest = g.idx[:0], g.keys[:0], nil, nil, false
	}
	s.active = 0
	for i, group := range groups {
		slot := -1
		for j := range s.active {
			if s.list[j].group == group {
				slot = j
				break
			}
		}
		if slot < 0 {
			if s.active == len(s.list) {
				s.list = append(s.list, requiredParentGroup{})
			}
			slot = s.active
			s.list[slot].group = group
			s.active++
		}
		g := &s.list[slot]
		g.idx = append(g.idx, i)
		g.keys = append(g.keys, keys[i])
	}
	if s.readFn == nil {
		s.readFn = s.readGroup
	}
	s.ctx, s.txn, s.hasReader = ctx, p.session.txn, p.session.parentKeyReader() != nil
	if s.active == 1 {
		s.readGroup(0)
	} else {
		distributedtxn.VisitParticipants(ctx, s.active, s.readFn)
	}
	s.ctx, s.txn = nil, nil
	for i := range s.active {
		if err := s.list[i].err; err != nil {
			return nil, wrapDistributedTxError(err)
		}
		g := &s.list[i]
		for j, at := range g.idx {
			exist[at] = g.found[j]
		}
	}
	for at := range exist {
		if !exist[at] {
			clear(exist[at+1:])
			return exist, nil
		}
	}
	for i := range s.active {
		g := &s.list[i]
		if !g.latest {
			continue
		}
		held := p.findGroup(g.group)
		if held == nil {
			var err error
			if held, err = p.holdUntilCommit(ctx, g.group); err != nil {
				return nil, err
			}
		}
		for _, at := range g.idx {
			held.keys = append(held.keys, bytes.Clone(keys[at]))
			held.tuples = append(held.tuples, slices.Clone(tuples[at]))
		}
	}
	return exist, nil
}

// holdUntilCommit registers one check for all parents of a group.
func (p *requiredParents) holdUntilCommit(ctx context.Context, group uint64) (*requiredParentKeys, error) {
	p.groups = append(p.groups, requiredParentKeys{group: group})
	idx := len(p.groups) - 1
	reader, fk := p.session.parentKeyReader(), p.key
	return &p.groups[idx], wrapDistributedTxError(p.session.txn.AddCommitCheck(ctx, func(ctx context.Context, _ uint64, staged func(uint64, []byte) bool) error {
		required := p.findGroup(group)
		if required == nil {
			return nil
		}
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
		return reader.missingParentKeys(ctx, group, keys, func(i int) error { return missingParentError(fk, tuples[i]) })
	}))
}
