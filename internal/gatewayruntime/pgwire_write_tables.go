package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime/trace"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Independent tables must not share an outcome-unknown coordinated outbox.
// Keep legacy recovery identities and allow bounded concurrent direct writes.
// The local endpoint has the same fixed 64-table bound as its data processes.
const (
	maxPostgresTableWriters   = 64
	postgresTableCacheSlots   = 256
	postgresTableCacheMaxSQL  = 4096
	postgresTableActiveShards = 16
	postgresTableClosingBit   = int64(1) << 62
	postgresTableCountMask    = postgresTableClosingBit - 1
)

type postgresTableCacheEntry struct {
	sql   string
	table string
}

type postgresTablePair struct {
	lane *postgresDurableWriter
	gate *postgresTableGate
}

type postgresTableDir struct {
	index  bytemap.Table[uint32]
	pairs  []postgresTablePair
	closed bool
}

type postgresTableActiveShard struct {
	state atomic.Int64
	_     [56]byte
}

type postgresTableWriters struct {
	mu           sync.Mutex
	drained      sync.Cond
	path         string
	authority    serviceauthz.Authority
	service      postgresDurableService
	tableIndex   bytemap.Table[uint32]
	tablePairs   []postgresTablePair
	dir          atomic.Pointer[postgresTableDir]
	activeShards [postgresTableActiveShards]postgresTableActiveShard
	ctx          context.Context
	cancel       context.CancelFunc
	childCtxs    [postgresDirectLanes]context.Context
	childCancels [postgresDirectLanes]context.CancelFunc
	ctxPick      atomic.Uint64
	workers      sync.WaitGroup
	direct       *postgresDirectPool
	closeDone    chan struct{}
	closeErr     error
	closed       bool
	tableCache   [postgresTableCacheSlots]atomic.Pointer[postgresTableCacheEntry]
}

func (w *postgresTableWriters) lookupTableLocked(table string) (int, bool) {
	idx, ok := w.tableIndex.GetString(table)
	if !ok {
		return -1, false
	}
	return int(idx), true
}

func (w *postgresTableWriters) setWriterLocked(table string, lane *postgresDurableWriter) int {
	if idx, ok := w.tableIndex.GetString(table); ok {
		w.tablePairs[idx].lane = lane
		return int(idx)
	}
	idx := len(w.tablePairs)
	w.tablePairs = append(w.tablePairs, postgresTablePair{lane: lane})
	w.tableIndex.PutString(table, uint32(idx))
	return idx
}

func (w *postgresTableWriters) publishDirLocked() {
	if w.closed {
		w.dir.Store(&postgresTableDir{closed: true})
		return
	}
	dir := &postgresTableDir{
		pairs: make([]postgresTablePair, 0, len(w.tablePairs)),
	}
	dir.index.Reserve(len(w.tablePairs))
	w.tableIndex.Iterate(func(key []byte, idx uint32) bool {
		pair := w.tablePairs[idx]
		if pair.gate != nil {
			dir.index.Put(key, uint32(len(dir.pairs)))
			dir.pairs = append(dir.pairs, pair)
		}
		return true
	})
	w.dir.Store(dir)
}

func (w *postgresTableWriters) acquireActive(shard *postgresTableActiveShard) bool {
	if shard.state.Add(1)&postgresTableClosingBit != 0 {
		w.releaseActive(shard)
		return false
	}
	return true
}

// postgresWriteCtx merges a caller context with the writer's shutdown context
// without registering two context.AfterFunc callbacks when Done is never used.
// If any callee observes Done, the standard parent/shutdown link is wired
// lazily under mu and torn down by cleanup on return.
type postgresWriteCtx struct {
	parent  context.Context
	stopCtx context.Context
	state   atomic.Int32 // 0=unlinked, 1=linked, 2=closed
	mu      sync.Mutex
	cancel  context.CancelFunc
	stop    func() bool
	done    <-chan struct{}
}

var closedWriteCtxChan = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

func (c *postgresWriteCtx) Deadline() (time.Time, bool) { return c.parent.Deadline() }

func (c *postgresWriteCtx) Value(key any) any { return c.parent.Value(key) }

func (c *postgresWriteCtx) Err() error {
	if c.state.Load() == 2 {
		return context.Canceled
	}
	if err := c.parent.Err(); err != nil {
		return err
	}
	return c.stopCtx.Err()
}

func (c *postgresWriteCtx) Done() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done != nil {
		return c.done
	}
	if c.state.Load() == 2 {
		c.done = closedWriteCtxChan
		return c.done
	}
	merged, cancel := context.WithCancel(c.parent)
	stop := context.AfterFunc(c.stopCtx, cancel)
	c.cancel = cancel
	c.stop = stop
	c.done = merged.Done()
	c.state.Store(1)
	return c.done
}

func (c *postgresWriteCtx) cleanup() {
	if c.state.CompareAndSwap(0, 2) {
		return
	}
	c.mu.Lock()
	stop, cancel := c.stop, c.cancel
	c.stop, c.cancel = nil, nil
	c.state.Store(2)
	c.mu.Unlock()
	if stop != nil {
		stop()
	}
	if cancel != nil {
		cancel()
	}
}

func (w *postgresTableWriters) releaseActive(shard *postgresTableActiveShard) {
	if shard.state.Add(-1) == postgresTableClosingBit {
		w.mu.Lock()
		w.drained.Broadcast()
		w.mu.Unlock()
	}
}

func postgresTableSQLHash(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func (w *postgresTableWriters) resolveWriteTable(q gateway.Query) (string, error) {
	if len(q.SQL) <= postgresTableCacheMaxSQL {
		slot := postgresTableSQLHash(q.SQL) & (postgresTableCacheSlots - 1)
		if entry := w.tableCache[slot].Load(); entry != nil && entry.sql == q.SQL {
			return entry.table, nil
		}
		table, err := sqlast.WriteTarget(q.SQL)
		if err != nil || table == "" {
			return "", errors.Join(err, errInvalidDurableRequestAdapter)
		}
		tableStr := strings.Clone(table)
		w.tableCache[slot].Store(&postgresTableCacheEntry{sql: strings.Clone(q.SQL), table: tableStr})
		return tableStr, nil
	}
	table, err := sqlast.WriteTarget(q.SQL)
	if err != nil || table == "" {
		return "", errors.Join(err, errInvalidDurableRequestAdapter)
	}
	return table, nil
}

func postgresTableJournalName(table string) string {
	sum := sha256.Sum256([]byte(table))
	return hexBytesString(sum[:]) + ".journal"
}

func openPostgresTableWriters(path string, authority serviceauthz.Authority, service postgresDurableService) (*postgresTableWriters, error) {
	legacy, err := openPostgresDurableWriter(path, authority, service)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &postgresTableWriters{path: path + ".tables", authority: authority, service: service,
		closeDone: make(chan struct{}), ctx: ctx, cancel: cancel}
	w.drained.L = &w.mu
	for i := range w.childCtxs {
		w.childCtxs[i], w.childCancels[i] = context.WithCancel(ctx)
	}
	fail := func(err error) (*postgresTableWriters, error) { _ = w.Close(); return nil, err }
	// Before multi-table support the only writable table was documents. A
	// retained pending command is stronger evidence and must never be rerouted.
	table := legacy.record.Table
	if table == "" {
		table = "documents"
	}
	if legacy.record.Query != nil {
		pending, parseErr := sqlast.WriteTarget(legacy.record.Query.SQL)
		if parseErr != nil || legacy.record.Table != "" && pending != table {
			_ = legacy.Close()
			return fail(errors.Join(parseErr, errInvalidDurableRequestAdapter))
		}
		table = pending
	}
	w.setWriterLocked(table, legacy)
	if legacy.record.Table == "" {
		legacy.record.Table = table
		if err = legacy.save(); err != nil {
			return fail(err)
		}
	}
	if err = os.MkdirAll(w.path, 0700); err != nil {
		return fail(err)
	}
	info, err := os.Lstat(w.path)
	if err != nil || !info.IsDir() {
		return fail(errors.Join(err, errInvalidDurableRequestAdapter))
	}
	parent, err := os.Open(filepath.Dir(w.path))
	if err != nil {
		return fail(err)
	}
	if err = errors.Join(parent.Sync(), parent.Close()); err != nil {
		return fail(err)
	}
	dir, err := os.Open(w.path)
	if err != nil {
		return fail(err)
	}
	entries, readErr := dir.ReadDir(3*maxPostgresTableWriters + 1)
	err = errors.Join(dir.Close(), readErr)
	if err != nil && !errors.Is(err, io.EOF) {
		return fail(err)
	}
	if len(entries) > 3*maxPostgresTableWriters {
		return fail(errInvalidDurableRequestAdapter)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".lock") || strings.HasSuffix(name, ".pending") {
			continue
		}
		if entry.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(name, ".journal") || len(w.tablePairs) >= maxPostgresTableWriters {
			return fail(errInvalidDurableRequestAdapter)
		}
		lane, openErr := openPostgresDurableWriter(filepath.Join(w.path, name), authority, service)
		if openErr != nil {
			return fail(openErr)
		}
		table = lane.record.Table
		if _, exists := w.lookupTableLocked(table); table == "" || name != postgresTableJournalName(table) || exists {
			_ = lane.Close()
			return fail(errInvalidDurableRequestAdapter)
		}
		if lane.record.Query != nil {
			pending, parseErr := sqlast.WriteTarget(lane.record.Query.SQL)
			if parseErr != nil || pending != table {
				_ = lane.Close()
				return fail(errors.Join(parseErr, errInvalidDurableRequestAdapter))
			}
		}
		w.setWriterLocked(table, lane)
	}
	if _, ok := service.(postgresPreparedDirectService); ok {
		w.direct, err = openPostgresDirectPool(path+".direct", authority, service)
		if err != nil {
			return fail(err)
		}
	}
	for i := range w.tablePairs {
		w.start(w.tablePairs[i].lane)
	}
	w.publishDirLocked()
	return w, nil
}

func (w *postgresTableWriters) start(lane *postgresDurableWriter) {
	w.workers.Add(1)
	go func() { defer w.workers.Done(); lane.Run(w.ctx) }()
}

func (w *postgresTableWriters) Write(ctx context.Context, authority serviceauthz.Authority, q gateway.Query) (*gateway.Result, error) {
	region := trace.StartRegion(ctx, "pg.write")
	defer region.End()
	if authority != w.authority {
		return nil, gateway.ErrReplicatedUnauthorized
	}
	table, err := w.resolveWriteTable(q)
	if err != nil {
		return nil, err
	}
	var lane *postgresDurableWriter
	var gate *postgresTableGate
	var shard *postgresTableActiveShard
	dir := w.dir.Load()
	if dir != nil && dir.closed {
		return nil, errInvalidDurableRequestAdapter
	}
	if dir != nil {
		if idx, ok := dir.index.GetString(table); ok {
			shard = &w.activeShards[idx&(postgresTableActiveShards-1)]
			if !w.acquireActive(shard) {
				return nil, errInvalidDurableRequestAdapter
			}
			pair := dir.pairs[idx]
			lane, gate = pair.lane, pair.gate
		}
	}
	if lane == nil {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return nil, errInvalidDurableRequestAdapter
		}
		idx, exists := w.lookupTableLocked(table)
		if !exists {
			if len(w.tablePairs) >= maxPostgresTableWriters {
				w.mu.Unlock()
				return nil, gateway.ErrTransactionByteLimit
			}
			lane, err = openPostgresDurableWriter(filepath.Join(w.path, postgresTableJournalName(table)), authority, w.service, table)
			if err == nil {
				idx = w.setWriterLocked(table, lane)
				w.start(lane)
			}
		} else {
			lane = w.tablePairs[idx].lane
		}
		if err != nil {
			w.mu.Unlock()
			return nil, err
		}
		gate = w.tablePairs[idx].gate
		if gate == nil {
			gate = &postgresTableGate{}
			w.tablePairs[idx].gate = gate
		}
		w.publishDirLocked()
		shard = &w.activeShards[idx&(postgresTableActiveShards-1)]
		// w.mu is held and w.closed was checked false above, so Close cannot
		// have set postgresTableClosingBit on this shard yet.
		shard.state.Add(1)
		w.mu.Unlock()
	}
	defer w.releaseActive(shard)
	wctx := &postgresWriteCtx{
		parent:  ctx,
		stopCtx: w.childCtxs[w.ctxPick.Add(1)&(postgresDirectLanes-1)],
	}
	defer wctx.cleanup()
	ctx = wctx
	if w.direct != nil {
		if err = gate.acquireShared(ctx); err != nil {
			return nil, err
		}
		// Old journals retain their original crash-recovery contract. Resolve any
		// predecessor before new direct work, without saving an empty outbox.
		err = lane.drainPrevious(ctx)
		if err != nil {
			gate.releaseShared()
			return nil, err
		}
		result, handled, err := w.direct.Write(ctx, q)
		gate.releaseShared()
		if handled {
			return result, err
		}
	}
	if err = gate.acquireExclusive(ctx); err != nil {
		return nil, err
	}
	defer gate.releaseExclusive()
	return lane.Write(ctx, authority, q)
}

func (w *postgresTableWriters) Run(ctx context.Context) {
	select {
	case <-ctx.Done():
		w.cancel()
	case <-w.ctx.Done():
	}
}

func (w *postgresTableWriters) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		<-w.closeDone
		return w.closeErr
	}
	w.closed = true
	w.publishDirLocked()
	for i := range w.activeShards {
		w.activeShards[i].state.Or(postgresTableClosingBit)
	}
	w.cancel()
	for _, cancelChild := range w.childCancels {
		if cancelChild != nil {
			cancelChild()
		}
	}
	for {
		busy := false
		for i := range w.activeShards {
			if w.activeShards[i].state.Load()&postgresTableCountMask != 0 {
				busy = true
				break
			}
		}
		if !busy {
			break
		}
		w.drained.Wait()
	}
	w.mu.Unlock()
	w.workers.Wait()
	var err error
	if w.direct != nil {
		err = w.direct.Close()
	}
	for i := range w.tablePairs {
		err = errors.Join(err, w.tablePairs[i].lane.Close())
	}
	w.closeErr = err
	close(w.closeDone)
	return err
}

func (w *postgresDurableWriter) drainPrevious(ctx context.Context) error {
	if !w.needsDrain.Load() {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.gate:
	}
	defer func() {
		w.syncNeedsDrain()
		w.gate <- struct{}{}
	}()
	if w.poison != nil {
		return w.poison
	}
	previous := w.record.Identity.RequestID
	if _, err := w.resolveLeaderChanges(ctx, false); err != nil && !postgresWriteSettled(err) || w.record.Query != nil {
		return w.outcomeError(previous, err, true)
	}
	return nil
}
