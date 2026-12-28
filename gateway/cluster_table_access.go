package gateway

import (
	"bytes"
	"context"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// clusterTable reads and writes one table through a distributed transaction
// under the table access contract. A contract key is the row's orderedkey
// tuple, the same bytes the memory and file engines key rows by; the stored
// cluster key is the table prefix followed by that tuple, so translating
// between them is one prefix.
//
// Round trips are the cost that matters here. Get groups its keys by shard
// and issues one batched read per shard, fanned out in parallel; a scan reads
// each shard a page at a time with one key page and one batched value read
// per page. Writes are staged in the transaction and travel at commit.
type clusterTable struct {
	txn    *distributedtxn.InteractiveTxn
	prefix []byte // table, NUL, NUL

	arity        int
	bits         uint8
	manifest     *distribution.Manifest
	distribution distribution.DistributionName
	// routed holds the shards keys have resolved to since reset. A statement
	// on a few keys never derives the group of a shard it does not touch.
	routed []distributedShardTarget
	shards []distributedShardTarget // every shard, for Scan

	routeKey []byte

	// Get scratch, kept across calls so a warmed Get allocates nothing.
	rowArena []byte
	rowEnds  []int
	slots    []int // request index -> group slot
	nextPut  int   // the Get row the next put is expected to store
	groups   []clusterGetGroup
	active   int // groups in the batch
	unread   int // keys of the batch that go to a shard
	getCtx   context.Context
	readSlot func(int) // t.readGroup, bound once so fan-out never allocates

	scan       clusterScan
	shardScans []clusterShardScan
	liveScans  []int  // shardScans slots still being read this round
	scanPrefix []byte // table, NUL
	scanCtx    context.Context
	scanShard  int       // t.shards slot of the batch the sink holds
	fetchSlot  func(int) // t.fetchShard, bound once
	readsClock bool      // rows carry their statement's times

	// Write state. Apply keeps the table's global indexes.
	session      *DistributedTxSession
	name         string
	indexes      []GlobalIndexProgram
	indexScratch GlobalIndexWorkspace
	claims       tableaccess.Claims

	// What Holders found absent, so that Apply does not read it again.
	absent        absentKeys   // primary keys
	absentEntries []absentKeys // by index
	entries       []indexEntry
	claimed       []uint64 // hashes of the entries one Apply claims
}

// clusterGetGroup is one shard's share of a Get.
type clusterGetGroup struct {
	group   uint64
	idx     []int
	keys    [][]byte
	docs    [][]byte
	found   []bool
	err     error
	scratch distributedtxn.ScanScratch
}

type clusterScan struct {
	batch tableaccess.RowBatch
	push  *tableaccess.Pushdown
	eval  tableaccess.PushEval
}

var (
	_ tableaccess.Prober       = (*clusterTable)(nil)
	_ tableaccess.CursorReader = (*clusterTable)(nil)
	_ tableaccess.Writer       = (*clusterTable)(nil)
)

// newClusterTable opens table in session's transaction.
func (session *DistributedTxSession) newClusterTable(snap *Snapshot, table string) (*clusterTable, error) {
	indexes, err := snap.compileTableGlobalIndexes(table)
	if err != nil {
		return nil, err
	}
	t := allocClusterTable()
	if err := t.reset(session, snap, table, indexes, snap.TableReadsClock(table)); err != nil {
		return nil, err
	}
	return t, nil
}

func allocClusterTable() *clusterTable {
	t := new(clusterTable)
	t.readSlot = t.readGroup
	t.fetchSlot = t.fetchShard
	return t
}

// reset points t at another transaction or catalog generation and keeps
// its buffers. indexes are the table's compiled global indexes, readsClock is
// its [Snapshot.TableReadsClock].
func (t *clusterTable) reset(session *DistributedTxSession, snap *Snapshot, table string, indexes []GlobalIndexProgram, readsClock bool) error {
	placement, spec, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil {
		return tableaccess.ErrUnknownTable
	}
	t.txn, t.readsClock = session.txn, readsClock
	t.session, t.name, t.indexes = session, table, indexes
	t.prefix = append(append(t.prefix[:0], table...), 0, 0)
	t.arity, t.bits, t.manifest = spec.Arity, spec.EffectiveBucketBits(), manifest
	t.distribution = placement.Distribution
	t.routed, t.shards = t.routed[:0], t.shards[:0]
	t.rowEnds, t.nextPut = t.rowEnds[:0], 0
	t.forget()
	return nil
}

// release drops t's transaction, catalog and rows, and any buffer grown past
// maxBytes, so a pooled table holds only small scratch.
func (t *clusterTable) release(maxBytes int) {
	t.txn, t.manifest, t.getCtx, t.scanCtx = nil, nil, nil, nil
	t.distribution = ""
	t.prefix = memlife.ReuseBytes(t.prefix, maxBytes)
	t.routeKey = memlife.ReuseBytes(t.routeKey, maxBytes)
	t.scanPrefix = memlife.ReuseBytes(t.scanPrefix, maxBytes)
	t.rowEnds = memlife.ReuseCap(t.rowEnds, maxBytes/8)
	t.slots = memlife.ReuseCap(t.slots, maxBytes/8)
	t.active, t.unread, t.nextPut = 0, 0, 0
	if len(t.indexes) != 0 {
		t.indexScratch = GlobalIndexWorkspace{}
	}
	t.session, t.name, t.indexes = nil, "", nil
	t.claims.Release(maxBytes)
	t.releaseProbe(maxBytes)
	t.routed = memlife.ResetSlice(t.routed, 1024)
	t.shards = memlife.ResetSlice(t.shards[:cap(t.shards)], 1024)
	t.rowArena = memlife.ReuseBytes(t.rowArena, maxBytes)
	if cap(t.groups) > 256 {
		t.groups = nil
	}
	for i := range t.groups {
		g := &t.groups[i]
		g.keys = memlife.ResetSlice(g.keys[:cap(g.keys)], maxBytes/24)
		g.idx = memlife.ReuseCap(g.idx, maxBytes/8)
		g.docs, g.found, g.err = nil, nil, nil
		g.scratch.ResetBounded(maxBytes)
	}
	if cap(t.shardScans) > 256 {
		t.shardScans = nil
	}
	for i := range t.shardScans {
		sc := &t.shardScans[i]
		sc.keys, sc.docs, sc.found, sc.err = nil, nil, nil, nil
		sc.scratch.ResetBounded(maxBytes)
	}
	t.liveScans = memlife.ReuseCap(t.liveScans, 256)
	if t.scan.batch.Cap() > maxBytes {
		t.scan.batch = tableaccess.RowBatch{}
	}
}

func (t *clusterTable) resetForPool() bool {
	t.release(maxPooledInsertBytes)
	return true
}

// tableShards returns every shard of the table, in manifest order.
func (t *clusterTable) tableShards() []distributedShardTarget {
	if len(t.shards) != 0 {
		return t.shards
	}
	for i := range t.manifest.ShardCount() {
		if sh, ok := t.manifest.ShardMetadataAt(i); ok {
			t.shards = append(t.shards, distributedShardTarget{
				groupID: DistributedShardGroupID(t.distribution, sh.ID), shard: sh.ID,
			})
		}
	}
	return t.shards
}

// route maps a contract key to its shard group.
func (t *clusterTable) route(key []byte) (uint64, error) {
	point, err := pointForOrderedCompositeKey(key, t.arity, t.bits)
	if err != nil {
		return 0, err
	}
	target, ok := t.manifest.ResolvePointTarget(point)
	if !ok {
		return 0, &CatalogError{Reason: "primary key did not resolve to a shard"}
	}
	for i := range t.routed {
		if t.routed[i].shard == target.Shard {
			return t.routed[i].groupID, nil
		}
	}
	group := DistributedShardGroupID(t.distribution, target.Shard)
	t.routed = append(t.routed, distributedShardTarget{groupID: group, shard: target.Shard})
	return group, nil
}

// rowKey builds the stored key of a contract key in a reused buffer.
func (t *clusterTable) rowKey(key []byte) []byte {
	t.routeKey = append(append(t.routeKey[:0], t.prefix...), key...)
	return t.routeKey
}

func (t *clusterTable) Ordered() bool { return false }

func (t *clusterTable) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	if len(keys) == 0 {
		return nil
	}
	t.beginRead()
	for _, key := range keys {
		group, err := t.route(key)
		if err != nil {
			return err
		}
		t.want(group, t.prefix, key, t.absent.take(key))
	}
	if err := t.read(ctx); err != nil {
		return err
	}
	// Rows go back in request order.
	for i := range keys {
		var doc []byte
		if doc, found[i] = t.row(i); found[i] {
			dst.Append(keys[i], doc)
		}
	}
	return nil
}

// beginRead starts a batch of point reads.
func (t *clusterTable) beginRead() {
	for i := range t.groups {
		g := &t.groups[i]
		g.idx, g.keys = g.idx[:0], g.keys[:0]
	}
	t.active, t.unread = 0, 0
	t.rowArena, t.rowEnds = t.rowArena[:0], t.rowEnds[:0]
	t.slots, t.nextPut = t.slots[:0], 0
}

// want adds the stored key prefix+key of a shard group to the batch. A key
// known to be absent is not read.
func (t *clusterTable) want(group uint64, prefix, key []byte, absent bool) {
	slot := -1
	for j := 0; j < t.active; j++ {
		if t.groups[j].group == group {
			slot = j
			break
		}
	}
	if slot < 0 {
		if t.active == len(t.groups) {
			t.groups = append(t.groups, clusterGetGroup{})
		}
		slot = t.active
		t.groups[slot].group = group
		t.active++
	}
	t.rowArena = append(append(t.rowArena, prefix...), key...)
	t.rowEnds = append(t.rowEnds, len(t.rowArena))
	if absent {
		slot = ^slot
	} else {
		t.unread++
	}
	t.slots = append(t.slots, slot)
}

// read reads the batch: one batched read per shard group, in parallel.
func (t *clusterTable) read(ctx context.Context) error {
	if t.unread == 0 {
		return nil
	}
	// The arena is stable now: slice the stored keys out of it.
	start := 0
	for i, end := range t.rowEnds {
		if slot := t.slots[i]; slot >= 0 {
			g := &t.groups[slot]
			g.idx = append(g.idx, i)
			g.keys = append(g.keys, t.rowArena[start:end:end])
		}
		start = end
	}
	t.getCtx = ctx
	if t.active == 1 {
		t.readGroup(0)
	} else {
		distributedtxn.VisitParticipants(ctx, t.active, t.readSlot)
	}
	t.getCtx = nil
	for i := range t.groups[:t.active] {
		if err := t.groups[i].err; err != nil {
			return wrapDistributedTxError(err)
		}
	}
	return nil
}

// row returns what the batch read for its key i.
func (t *clusterTable) row(i int) ([]byte, bool) {
	slot := t.slots[i]
	if slot < 0 {
		return nil, false
	}
	g := &t.groups[slot]
	at := g.position(i)
	return g.docs[at], g.found[at]
}

// readGroup issues group slot i's one batched read.
func (t *clusterTable) readGroup(i int) {
	g := &t.groups[i]
	g.docs, g.found, g.err = t.txn.ReadBatchInto(t.getCtx, g.group, g.keys, &g.scratch)
}

// position finds request index i among the group's keys. Requests arrive in
// increasing index order, so a moving cursor would do; the group sizes are
// small enough that a scan from the last hit is as fast.
func (g *clusterGetGroup) position(i int) int {
	lo, hi := 0, len(g.idx)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if g.idx[mid] < i {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// Scan reads all shards of the table in rounds. Each round fetches the next
// page of every unfinished shard in parallel, a key page and one batched
// value read per shard, so a round costs the slowest shard's round trip, not
// the sum. Then the round's rows go to the sink, shard by shard. A page's
// documents are lent to the sink, so a row is copied only when the sink keeps
// it.
//
// Every shard's first page is fetched before the sink first runs, so each
// shard's cursor is fenced before any write the sink stages: the scan sees
// every row once, as it was when the scan began.
func (t *clusterTable) Scan(ctx context.Context, span tableaccess.Span, push *tableaccess.Pushdown, batchRows int, sink tableaccess.Sink) error {
	if batchRows <= 0 {
		batchRows = tableaccess.DefaultBatchRows
	}
	shards := t.tableShards()
	n := len(shards)
	if cap(t.shardScans) < n {
		t.shardScans = make([]clusterShardScan, n)
	}
	scans := t.shardScans[:n]
	for i := range scans {
		sc := &scans[i]
		sc.group, sc.done, sc.err = shards[i].groupID, false, nil
		sc.cursor.Reset()
	}
	t.scanPrefix = append(t.scanPrefix[:0], t.prefix[:len(t.prefix)-1]...)
	t.scanCtx, t.scan.push = ctx, push
	defer func() {
		t.scanCtx, t.scan.push = nil, nil
		for i := range scans {
			scans[i].cursor.Reset()
			scans[i].release()
		}
	}()
	b := &t.scan.batch
	b.Reset()
	defer b.Reset()
	for {
		t.liveScans = t.liveScans[:0]
		for i := range scans {
			if !scans[i].done {
				t.liveScans = append(t.liveScans, i)
			}
		}
		live := len(t.liveScans)
		if live == 0 {
			return nil
		}
		if live == 1 {
			t.fetchShard(0)
		} else {
			distributedtxn.VisitParticipants(ctx, live, t.fetchSlot)
		}
		for _, i := range t.liveScans {
			sc := &scans[i]
			t.scanShard = i
			if sc.err != nil {
				return wrapDistributedTxError(sc.err)
			}
			for j, key := range sc.keys {
				if !sc.found[j] || len(key) <= len(t.prefix) || key[len(t.prefix)-1] != 0 {
					continue
				}
				key = key[len(t.prefix):]
				if !span.Contains(key) {
					continue
				}
				tableaccess.AppendBorrowed(b, key, sc.docs[j])
				if b.Len() >= batchRows {
					if err := t.flush(ctx, sink); err != nil {
						return stopped(err)
					}
				}
			}
			// The page's rows are borrowed only until its shard's next page.
			if b.Len() > 0 {
				if err := t.flush(ctx, sink); err != nil {
					return stopped(err)
				}
			}
		}
	}
}

// clusterShardScan is one shard's cursor and current page within a Scan.
type clusterShardScan struct {
	group   uint64
	cursor  distributedtxn.ScanCursor
	scratch distributedtxn.ScanScratch
	keys    [][]byte
	docs    [][]byte
	found   []bool
	done    bool
	err     error
}

func (sc *clusterShardScan) release() {
	sc.keys, sc.docs, sc.found = nil, nil, nil
	sc.scratch.Clear()
	sc.err = nil
}

// fetchShard reads live shard slot i's next non-empty page, or marks it done.
func (t *clusterTable) fetchShard(i int) {
	sc := &t.shardScans[t.liveScans[i]]
	sc.keys, sc.docs, sc.found = nil, nil, nil
	for {
		keys, done, err := t.txn.ScanPrefixPage(t.scanCtx, sc.group, t.scanPrefix, &sc.cursor, dmlScanPageKeys, &sc.scratch)
		if err != nil {
			sc.err = err
			return
		}
		sc.done = done
		if len(keys) != 0 {
			sc.keys = keys
			sc.docs, sc.found, sc.err = t.txn.ReadBatchInto(t.scanCtx, sc.group, keys, &sc.scratch)
			return
		}
		if done {
			return
		}
	}
}

func (t *clusterTable) flush(ctx context.Context, sink tableaccess.Sink) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b := &t.scan.batch
	err := t.scan.eval.Apply(t.scan.push, b, 0)
	if err == nil && b.Len() > 0 {
		err = sink(b)
	}
	b.Reset()
	return err
}

// scanTable visits every row of table the transaction sees, through the
// table access scan: all shards a page at a time in parallel rounds, push
// evaluated before rows reach fn. fn receives each batch with the group and
// the t.shards position of the shard it came from; keys are contract keys
// (the stored key without the table prefix). The batch is borrowed until fn
// returns, and fn may stage writes: the scan does not see them.
func (s *DistributedTxSession) scanTable(
	ctx context.Context,
	snap *Snapshot,
	table string,
	push *tableaccess.Pushdown,
	fn func(group uint64, shard int, b *tableaccess.RowBatch) error,
) error {
	t := scanTablePool.Get()
	defer scanTablePool.Put(t)
	shards, err := snap.tableShardsInto(table, t.shards[:0])
	if err != nil {
		return err
	}
	t.txn, t.shards = s.txn, shards
	t.prefix = append(append(t.prefix[:0], table...), 0, 0)
	err = t.Scan(ctx, tableaccess.Span{}, push, 0, func(b *tableaccess.RowBatch) error {
		return fn(t.shards[t.scanShard].groupID, t.scanShard, b)
	})
	return err
}

// scanTablePool holds scanTable's page buffers between statements: a scan
// holds a page per shard, which is too much to grow anew for each one.
var scanTablePool = memlife.NewPool(allocClusterTable, (*clusterTable).resetForPool)

func stopped(err error) error {
	if err == tableaccess.ErrStop {
		return nil
	}
	return err
}

// OpenScan returns a pausable, rewindable cursor over span and push. Every
// shard's first page is fetched on the first Next call before sink runs,
// fencing all shards at the same read cut and write fence.
func (t *clusterTable) OpenScan(span tableaccess.Span, push *tableaccess.Pushdown) (tableaccess.ScanCursor, error) {
	shards := t.tableShards()
	n := len(shards)
	c := &clusterScanCursor{
		t:          t,
		span:       span,
		push:       push,
		scanPrefix: append([]byte(nil), t.prefix[:len(t.prefix)-1]...),
		scans:      make([]clusterShardScan, n),
		live:       make([]int, 0, n),
	}
	c.fetchSlot = c.fetchShard
	for i := range c.scans {
		c.scans[i].group = shards[i].groupID
		c.scans[i].cursor.Reset()
	}
	return c, nil
}

// clusterScanCursor pauses and resumes a multi-shard scan at the exact shard
// cursor token, write fence, and buffered page offset.
type clusterScanCursor struct {
	t          *clusterTable
	span       tableaccess.Span
	push       *tableaccess.Pushdown
	scanPrefix []byte
	scans      []clusterShardScan
	live       []int
	livePos    int
	rowPos     int
	batch      tableaccess.RowBatch
	eval       tableaccess.PushEval
	ctx        context.Context
	fetchSlot  func(int)
	done       bool
}

func (c *clusterScanCursor) fetchShard(i int) {
	sc := &c.scans[c.live[i]]
	sc.keys, sc.docs, sc.found = nil, nil, nil
	for {
		keys, done, err := c.t.txn.ScanPrefixPage(c.ctx, sc.group, c.scanPrefix, &sc.cursor, dmlScanPageKeys, &sc.scratch)
		if err != nil {
			sc.err = err
			return
		}
		sc.done = done
		if len(keys) != 0 {
			sc.keys = keys
			sc.docs, sc.found, sc.err = c.t.txn.ReadBatchInto(c.ctx, sc.group, keys, &sc.scratch)
			return
		}
		if done {
			return
		}
	}
}

func (c *clusterScanCursor) hasUnfinished() bool {
	for i := range c.scans {
		if !c.scans[i].done {
			return true
		}
	}
	return false
}

func (c *clusterScanCursor) Next(ctx context.Context, batchRows int, sink tableaccess.Sink) (bool, error) {
	if c.done || c.t == nil {
		return false, nil
	}
	if batchRows <= 0 {
		batchRows = tableaccess.DefaultBatchRows
	}
	prefix := c.t.prefix
	b := &c.batch
	b.Reset()
	for {
		if c.livePos >= len(c.live) {
			c.live = c.live[:0]
			for i := range c.scans {
				if !c.scans[i].done {
					c.live = append(c.live, i)
				}
			}
			live := len(c.live)
			if live == 0 {
				c.done = true
				return false, nil
			}
			c.ctx = ctx
			if live == 1 {
				c.fetchShard(0)
			} else {
				distributedtxn.VisitParticipants(ctx, live, c.fetchSlot)
			}
			c.ctx = nil
			c.livePos, c.rowPos = 0, 0
		}
		sc := &c.scans[c.live[c.livePos]]
		if sc.err != nil {
			return false, wrapDistributedTxError(sc.err)
		}
		for ; c.rowPos < len(sc.keys); c.rowPos++ {
			if !sc.found[c.rowPos] {
				continue
			}
			key := sc.keys[c.rowPos]
			if len(key) <= len(prefix) || key[len(prefix)-1] != 0 {
				continue
			}
			key = key[len(prefix):]
			if !c.span.Contains(key) {
				continue
			}
			tableaccess.AppendBorrowed(b, key, sc.docs[c.rowPos])
			if b.Len() >= batchRows {
				c.rowPos++
				break
			}
		}
		if c.rowPos >= len(sc.keys) {
			c.livePos++
			c.rowPos = 0
		}
		if b.Len() == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			b.Reset()
			return false, err
		}
		err := c.eval.Apply(c.push, b, 0)
		if err != nil {
			b.Reset()
			return false, err
		}
		if b.Len() == 0 {
			continue
		}
		err = sink(b)
		b.Reset()
		if err == tableaccess.ErrStop {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		more := c.livePos < len(c.live) || c.hasUnfinished()
		if !more {
			c.done = true
		}
		return more, nil
	}
}

func (c *clusterScanCursor) Rewind() bool {
	if c.t == nil {
		return false
	}
	for i := range c.scans {
		sc := &c.scans[i]
		// NextGroup keeps the write fence fixed on the first read.
		sc.cursor.NextGroup()
		sc.done, sc.err = false, nil
		sc.release()
	}
	c.live = c.live[:0]
	c.livePos, c.rowPos, c.done = 0, 0, false
	c.batch.Reset()
	return true
}

func (c *clusterScanCursor) Close() {
	for i := range c.scans {
		c.scans[i].release()
	}
	c.scans = nil
	c.live = nil
	c.batch.Reset()
	c.t = nil
	c.done = true
}

// Apply stages the changes. Every new key is read in one parallel round trip
// before the first write, and so are the unique index entries of new rows.
func (t *clusterTable) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	if err := t.readNewEntries(ctx, c); err != nil {
		return 0, err
	}
	if err := t.claims.Read(ctx, t, c); err != nil {
		return 0, err
	}
	for i := range c.Len() {
		if !t.claims.Take(c, i) {
			return i, tableaccess.ErrKeyExists
		}
		if err := t.apply(ctx, c, i); err != nil {
			return i, err
		}
	}
	return c.Len(), nil
}

// apply stages one change and the index entries it moves. Old entries go
// first, so a row never collides with itself.
func (t *clusterTable) apply(ctx context.Context, c *tableaccess.Changes, i int) error {
	kind := c.Kind(i)
	if kind == tableaccess.Insert && len(t.indexes) == 0 {
		key, doc := c.New(i)
		return t.put(ctx, key, doc)
	}
	oldKey, old := c.Old(i)
	key, doc := c.New(i)
	if len(t.indexes) != 0 {
		var err error
		switch kind {
		case tableaccess.Insert:
			err = t.session.stageGlobalIndexInsert(ctx, t.name, t.indexes, doc, &t.indexScratch, t.absentEntries)
		case tableaccess.Delete:
			err = t.session.stageGlobalIndexDelete(ctx, t.name, t.indexes, old, &t.indexScratch)
		default:
			moved := globalIndexUpdates{table: t.name, programs: t.indexes}
			if err = moved.release(ctx, t.session, old, doc); err == nil {
				err = moved.claim(ctx, t.session)
			}
		}
		if err != nil {
			return err
		}
	}
	if kind == tableaccess.Delete || c.Moves(i) {
		if err := t.remove(ctx, oldKey); err != nil || kind == tableaccess.Delete {
			return err
		}
	}
	return t.put(ctx, key, doc)
}

// put stages one row. An INSERT stores the keys it just looked up, in the
// same order, so put first tries the row after the last one it stored and
// reuses the shard and stored key Get worked out.
func (t *clusterTable) put(ctx context.Context, key, doc []byte) error {
	group, stored, err := t.locate(key)
	if err != nil {
		return err
	}
	if t.readsClock {
		return wrapDistributedTxError(t.txn.PutTimed(ctx, group, stored, doc, statementTimes(ctx)))
	}
	return wrapDistributedTxError(t.txn.Put(ctx, group, stored, doc))
}

// locate returns the shard and stored key a put of key goes to.
func (t *clusterTable) locate(key []byte) (uint64, []byte, error) {
	if i := t.nextPut; i < len(t.rowEnds) {
		start := 0
		if i > 0 {
			start = t.rowEnds[i-1]
		}
		if stored := t.rowArena[start:t.rowEnds[i]]; bytes.Equal(stored[len(t.prefix):], key) {
			t.nextPut++
			slot := t.slots[i]
			if slot < 0 {
				slot = ^slot
			}
			return t.groups[slot].group, stored, nil
		}
		t.nextPut = len(t.rowEnds)
	}
	group, err := t.route(key)
	if err != nil {
		return 0, nil, err
	}
	return group, t.rowKey(key), nil
}

func (t *clusterTable) remove(ctx context.Context, key []byte) error {
	group, err := t.route(key)
	if err != nil {
		return err
	}
	return wrapDistributedTxError(t.txn.Delete(ctx, group, t.rowKey(key)))
}

// clusterTxn is the table access contract's transaction over one
// distributed transaction. Tables are opened once and reused, so a statement
// that touches a table repeatedly pays its catalog lookup once.
type clusterTxn struct {
	session *DistributedTxSession
	snap    *Snapshot
	tables  []*clusterTable
	names   []string
	marks   uint64
	done    bool
}

var _ tableaccess.Txn = (*clusterTxn)(nil)

// TableAccess returns the contract view of s at the catalog generation snap.
func (s *DistributedTxSession) TableAccess(snap *Snapshot) tableaccess.Txn {
	return &clusterTxn{session: s, snap: snap}
}

func (x *clusterTxn) open(table string) (*clusterTable, error) {
	if x.done {
		return nil, tableaccess.ErrTxnDone
	}
	for i, name := range x.names {
		if name == table {
			return x.tables[i], nil
		}
	}
	t, err := x.session.newClusterTable(x.snap, table)
	if err != nil {
		return nil, err
	}
	x.names = append(x.names, table)
	x.tables = append(x.tables, t)
	return t, nil
}

func (x *clusterTxn) Reader(table string) (tableaccess.Reader, error) { return x.open(table) }

func (x *clusterTxn) Writer(table string) (tableaccess.Writer, error) {
	if x.session.ReadOnly() {
		return nil, tableaccess.ErrReadOnly
	}
	return x.open(table)
}

// markName names mark n's savepoint. No SQL savepoint can have such a name.
func markName(n uint64) string { return "\x00mark" + strconv.FormatUint(n, 10) }

func (x *clusterTxn) Mark(ctx context.Context) (tableaccess.Mark, error) {
	if x.done {
		return tableaccess.Mark{}, tableaccess.ErrTxnDone
	}
	x.forget()
	x.marks++
	mark := tableaccess.Mark{At: x.marks}
	return mark, wrapDistributedTxError(x.session.txn.Savepoint(ctx, markName(mark.At)))
}

func (x *clusterTxn) RollbackTo(ctx context.Context, mark tableaccess.Mark) error {
	x.forget()
	return wrapDistributedTxError(x.session.txn.RollbackTo(ctx, markName(mark.At)))
}

func (x *clusterTxn) Release(ctx context.Context, mark tableaccess.Mark) error {
	return wrapDistributedTxError(x.session.txn.ReleaseSavepoint(ctx, markName(mark.At)))
}

func (x *clusterTxn) Commit(ctx context.Context) error {
	if x.done {
		return tableaccess.ErrTxnDone
	}
	x.done = true
	_, err := x.session.Commit(ctx)
	return err
}

func (x *clusterTxn) Rollback() error {
	if x.done {
		return tableaccess.ErrTxnDone
	}
	x.done = true
	return x.session.Rollback(context.Background())
}
