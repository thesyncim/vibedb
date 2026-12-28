package durable

import (
	"bytes"
	"errors"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// AutoSidecarSuffix is appended to a primary .vjc table path for its
	// persisted analytical VSB1 sidecar bundle.
	AutoSidecarSuffix = ".vsb1"
	// AutoSidecarMinRows gates automatic sidecar builds at checkpoint/flush so
	// small tables pay zero persistence or build overhead.
	AutoSidecarMinRows uint64 = 1024
	// AutoSidecarDefaultMaxCard bounds automatic dictionary cardinality for VBD1.
	AutoSidecarDefaultMaxCard = 4096

	autoSidecarDebounce      = 50 * time.Millisecond
	autoSidecarMaxSampleDocs = 64
	autoSidecarMaxIntCols    = 16
	autoSidecarMaxDictCols   = 16
)

// attachedIndexSlot wraps an opaque upper-layer index bundle pointer (such as
// query's FileBSIBundle or []FileBP128Bundle) on a Table instance so lookups are
// wait-free, lock-free, zero-allocation, and isolated per Table with zero global
// registries or cross-DB leakage.
type attachedIndexSlot struct {
	val any
}

var (
	autoSidecarWorkers sync.Map // map[*Table]*autoSidecarWorker (deleted in closeAutoSidecar)
)

// autoSidecarWorker coalesces checkpoint/flush refresh triggers into a single
// debounced background goroutine so Flush and Checkpoint never block the write
// critical path on a full-corpus .vsb1 rebuild.
type autoSidecarWorker struct {
	mu          sync.Mutex
	olapActive  atomic.Bool
	started     bool
	closing     bool
	flushOnStop bool
	dirty       bool
	running     bool
	idle        *sync.Cond
	kickCh      chan struct{}
	stopCh      chan struct{}
	doneCh      chan struct{}
}

func (c *Table) getOrCreateAutoSidecarWorker() *autoSidecarWorker {
	if v, ok := autoSidecarWorkers.Load(c); ok {
		return v.(*autoSidecarWorker)
	}
	w := &autoSidecarWorker{}
	w.idle = sync.NewCond(&w.mu)
	actual, _ := autoSidecarWorkers.LoadOrStore(c, w)
	return actual.(*autoSidecarWorker)
}

func (c *Table) isOLAPActive() bool {
	if c == nil {
		return false
	}
	v, ok := autoSidecarWorkers.Load(c)
	if !ok {
		return false
	}
	return v.(*autoSidecarWorker).olapActive.Load()
}

// PromoteOLAP marks c as an analytical table so subsequent Flush/Checkpoint
// cycles keep its persisted VSB1 sidecar bundle fresh in the background.
// Pure OLTP KV tables never call PromoteOLAP and pay zero sidecar overhead.
func (c *Table) PromoteOLAP() {
	if c == nil || c.isColumnar() {
		return
	}
	c.getOrCreateAutoSidecarWorker().olapActive.Store(true)
}

// PromoteOLAP marks s's backing table as an analytical table.
func (s *Snapshot) PromoteOLAP() {
	if s == nil || s.collection == nil {
		return
	}
	s.collection.PromoteOLAP()
}

// PromoteAndRefreshAutoSidecar promotes c to OLAP mode and schedules a
// coalesced background VSB1 refresh if c does not already have a matching
// sidecar attached.
func (c *Table) PromoteAndRefreshAutoSidecar() {
	if c == nil || c.isColumnar() {
		return
	}
	w := c.getOrCreateAutoSidecarWorker()
	first := !w.olapActive.Swap(true)
	if !first && c.autoSidecar.Load() != nil {
		return
	}
	if c.overlay() != nil && c.overlay().hasPending() {
		return
	}
	w.trigger(c)
}

// PromoteAndRefreshAutoSidecar promotes s's backing table to OLAP mode and
// schedules a background VSB1 refresh when no matching sidecar is attached.
func (s *Snapshot) PromoteAndRefreshAutoSidecar() {
	if s == nil || s.collection == nil {
		return
	}
	c := s.collection
	if c.isColumnar() {
		return
	}
	w := c.getOrCreateAutoSidecarWorker()
	if w.olapActive.Swap(true) {
		if cur := c.autoSidecar.Load(); cur != nil && cur.MatchesSnapshot(s) {
			return
		}
	}
	if c.overlay() != nil && c.overlay().hasPending() {
		return
	}
	w.trigger(c)
}

func (w *autoSidecarWorker) trigger(c *Table) {
	w.mu.Lock()
	if w.closing {
		w.mu.Unlock()
		return
	}
	w.dirty = true
	if !w.started {
		w.started = true
		w.kickCh = make(chan struct{}, 1)
		w.stopCh = make(chan struct{})
		w.doneCh = make(chan struct{})
		go w.loop(c)
	}
	select {
	case w.kickCh <- struct{}{}:
	default:
	}
	w.mu.Unlock()
}

func (w *autoSidecarWorker) loop(c *Table) {
	defer close(w.doneCh)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		select {
		case <-w.stopCh:
			w.runFinalIfRequested(c)
			return
		case <-w.kickCh:
		}
		if timer == nil {
			timer = time.NewTimer(autoSidecarDebounce)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(autoSidecarDebounce)
		}
		select {
		case <-w.stopCh:
			w.runFinalIfRequested(c)
			return
		case <-timer.C:
		}
		w.mu.Lock()
		if !w.dirty {
			w.mu.Unlock()
			continue
		}
		w.dirty = false
		w.running = true
		w.mu.Unlock()

		c.runAutoSidecarRefreshOnce()

		w.mu.Lock()
		w.running = false
		if !w.dirty {
			w.idle.Broadcast()
		}
		w.mu.Unlock()
	}
}

func (w *autoSidecarWorker) runFinalIfRequested(c *Table) {
	w.mu.Lock()
	doFinal := w.flushOnStop && w.dirty
	w.dirty = false
	if doFinal {
		w.running = true
	}
	w.mu.Unlock()
	if doFinal {
		c.runAutoSidecarRefreshOnce()
		w.mu.Lock()
		w.running = false
		w.idle.Broadcast()
		w.mu.Unlock()
	} else {
		w.mu.Lock()
		w.idle.Broadcast()
		w.mu.Unlock()
	}
}

// drainAutoSidecarWorker stops any background refresh worker for c and waits
// until it exits. When flushPending is true, a previously triggered dirty build
// runs once before exit so Flush+Close persists the sidecar cleanly.
// Must NOT be called while holding c.writer or c.autoSidecarMu.
func (c *Table) drainAutoSidecarWorker(flushPending bool) {
	if c == nil {
		return
	}
	v, ok := autoSidecarWorkers.Load(c)
	if !ok {
		return
	}
	w := v.(*autoSidecarWorker)
	w.mu.Lock()
	if !w.started {
		w.closing = true
		w.mu.Unlock()
		return
	}
	if !w.closing {
		w.closing = true
		w.flushOnStop = flushPending
		close(w.stopCh)
	}
	doneCh := w.doneCh
	w.mu.Unlock()
	<-doneCh
}

// waitAutoSidecarIdle waits for any currently queued/running async refresh to
// settle (used by tests verifying asynchronous Flush refresh).
func (c *Table) waitAutoSidecarIdle() {
	if c == nil {
		return
	}
	v, ok := autoSidecarWorkers.Load(c)
	if !ok {
		return
	}
	w := v.(*autoSidecarWorker)
	w.mu.Lock()
	for w.started && !w.closing && (w.dirty || w.running) {
		w.idle.Wait()
	}
	w.mu.Unlock()
}

// RegisterCloseHook registers a callback invoked with c's StoreID immediately
// before c's auto-loaded VSB1 mmap sidecar is unmapped on Table.Close. Hooks
// are instance-owned on c so independent tables never leak across DBs.
func (c *Table) RegisterCloseHook(fn func([16]byte)) {
	if c == nil || fn == nil {
		return
	}
	c.autoSidecarMu.Lock()
	defer c.autoSidecarMu.Unlock()
	if c.closed {
		return
	}
	var old []func([16]byte)
	if p := c.closeHooks.Load(); p != nil {
		old = *p
	}
	next := make([]func([16]byte), len(old)+1)
	copy(next, old)
	next[len(old)] = fn
	c.closeHooks.Store(&next)
}

func (c *Table) runCloseHooks() {
	p := c.closeHooks.Swap(nil)
	if p == nil {
		return
	}
	for _, fn := range *p {
		fn(c.storeID)
	}
}

// SetAttachedBSI stores an opaque snapshot-pinned BSI bundle on c (wait-free
// RCU publish). Passing nil detaches it. Automatically cleared on Table.Close.
func (c *Table) SetAttachedBSI(v any) {
	if c == nil {
		return
	}
	if v == nil {
		c.attachedBSI.Store(nil)
		return
	}
	c.attachedBSI.Store(&attachedIndexSlot{val: v})
}

// AttachedBSI returns the opaque BSI bundle attached to c, or nil.
func (c *Table) AttachedBSI() any {
	if c == nil {
		return nil
	}
	slot := c.attachedBSI.Load()
	if slot == nil {
		return nil
	}
	return slot.val
}

// SetAttachedBSI stores an opaque snapshot-pinned BSI bundle on s's table.
func (s *Snapshot) SetAttachedBSI(v any) {
	if s == nil || s.collection == nil {
		return
	}
	s.collection.SetAttachedBSI(v)
}

// AttachedBSI returns the opaque BSI bundle attached to s's table, or nil.
func (s *Snapshot) AttachedBSI() any {
	if s == nil || s.collection == nil {
		return nil
	}
	return s.collection.AttachedBSI()
}

// SetAttachedBP128 stores an opaque snapshot-pinned BP128 bundle slice on c.
// Passing nil detaches it. Automatically cleared on Table.Close.
func (c *Table) SetAttachedBP128(v any) {
	if c == nil {
		return
	}
	if v == nil {
		c.attachedBP128.Store(nil)
		return
	}
	c.attachedBP128.Store(&attachedIndexSlot{val: v})
}

// AttachedBP128 returns the opaque BP128 bundle slice attached to c, or nil.
func (c *Table) AttachedBP128() any {
	if c == nil {
		return nil
	}
	slot := c.attachedBP128.Load()
	if slot == nil {
		return nil
	}
	return slot.val
}

// SetAttachedBP128 stores an opaque snapshot-pinned BP128 bundle slice on s's table.
func (s *Snapshot) SetAttachedBP128(v any) {
	if s == nil || s.collection == nil {
		return
	}
	s.collection.SetAttachedBP128(v)
}

// AttachedBP128 returns the opaque BP128 bundle slice attached to s's table, or nil.
func (s *Snapshot) AttachedBP128() any {
	if s == nil || s.collection == nil {
		return nil
	}
	return s.collection.AttachedBP128()
}

// AttachBP128Mu serializes copy-on-write updates to c's attachedBP128 slot.
func (s *Snapshot) UpdateAttachedBP128(fn func(cur any) any) {
	if s == nil || s.collection == nil || fn == nil {
		return
	}
	c := s.collection
	c.autoSidecarMu.Lock()
	defer c.autoSidecarMu.Unlock()
	var cur any
	if slot := c.attachedBP128.Load(); slot != nil {
		cur = slot.val
	}
	next := fn(cur)
	if next == nil {
		c.attachedBP128.Store(nil)
		return
	}
	c.attachedBP128.Store(&attachedIndexSlot{val: next})
}

func autoSidecarPath(primaryPath string) string {
	if primaryPath == "" {
		return ""
	}
	return primaryPath + AutoSidecarSuffix
}

func (c *Table) setAutoSidecarPath(path string) {
	c.autoSidecarMu.Lock()
	c.autoSidecarPath = path
	c.autoSidecarMu.Unlock()
}

// AutoSidecarPath returns the sidecar bundle path associated with c, or "".
func (c *Table) AutoSidecarPath() string {
	if c == nil {
		return ""
	}
	c.autoSidecarMu.Lock()
	p := c.autoSidecarPath
	c.autoSidecarMu.Unlock()
	return p
}

// AutoSidecarBundle returns the wait-free RCU-published SidecarBundle currently
// attached to c, or nil when none is loaded.
func (c *Table) AutoSidecarBundle() *SidecarBundle {
	if c == nil {
		return nil
	}
	return c.autoSidecar.Load()
}

// AutoSidecarBundle returns the table's attached SidecarBundle if and only if
// it matches s's exact immutable SnapshotIdentity (wait-free, zero locks, zero
// allocations on the hot read path).
func (s *Snapshot) AutoSidecarBundle() *SidecarBundle {
	if s == nil || s.collection == nil || s.state == nil || s.live != nil {
		return nil
	}
	sb := s.collection.autoSidecar.Load()
	if sb == nil || !sb.MatchesSnapshot(s) {
		return nil
	}
	return sb
}

// tryLoadAutoSidecar attempts a silent fail-closed zero-rebuild mmap load of
// any snapshot-matching .vsb1 sidecar alongside c's primary file. Missing,
// stale, or corrupt sidecars are ignored safely without failing Open.
func (c *Table) tryLoadAutoSidecar() {
	if c == nil || c.isColumnar() || c.autoSidecarLoaded.Load() {
		return
	}
	c.autoSidecarMu.Lock()
	defer c.autoSidecarMu.Unlock()
	if c.autoSidecarLoaded.Load() || c.closed {
		return
	}
	path := c.autoSidecarPath
	if path == "" && c.file != nil {
		path = autoSidecarPath(c.file.Name())
		c.autoSidecarPath = path
	}
	c.autoSidecarLoaded.Store(true)
	if path == "" {
		return
	}
	if _, err := os.Stat(path); err != nil {
		return
	}
	// An existing sidecar file marks this table as OLAP-promoted so even a
	// stale or corrupt .vsb1 heals automatically on the next Flush/Checkpoint.
	c.PromoteOLAP()
	if c.overlay() != nil && c.overlay().hasPending() {
		return
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return
	}
	defer snap.Close()
	if !snap.HasDocumentLeaves() || snap.Len() == 0 {
		return
	}
	sb, err := OpenSidecarBundleMmap(path, &snap)
	if err != nil {
		// Fail closed silently on stale or corrupt sidecars; next checkpoint refreshes.
		return
	}
	c.swapAutoSidecarLocked(sb)
}

func (c *Table) swapAutoSidecarLocked(next *SidecarBundle) {
	old := c.autoSidecar.Swap(next)
	if old != nil && old != next {
		// Defer Munmap until Table.Close drains all active readers/snapshots so
		// concurrent wait-free loads never observe an unmapped page.
		c.autoSidecarRetired = append(c.autoSidecarRetired, old)
	}
}

// closeAutoSidecar detaches upper-layer registries and unmaps the current and
// any retired VSB1 sidecar bundles. Must be called only after Table.Close has
// drained all active readers and snapshot leases.
func (c *Table) closeAutoSidecar() {
	if c == nil {
		return
	}
	c.drainAutoSidecarWorker(false)
	autoSidecarWorkers.Delete(c)
	c.attachedBSI.Store(nil)
	c.attachedBP128.Store(nil)
	c.runCloseHooks()
	c.autoSidecarMu.Lock()
	cur := c.autoSidecar.Swap(nil)
	retired := c.autoSidecarRetired
	c.autoSidecarRetired = nil
	c.autoSidecarMu.Unlock()
	if cur != nil {
		_ = cur.Close()
	}
	for _, old := range retired {
		_ = old.Close()
	}
}

// maybeRefreshAutoSidecar schedules a coalesced, debounced background refresh
// of c's VSB1 sidecar bundle without blocking Flush or Checkpoint on the write
// critical path.
func (c *Table) maybeRefreshAutoSidecar() {
	if c == nil || c.isColumnar() || !c.isOLAPActive() {
		return
	}
	if c.overlay() != nil && c.overlay().hasPending() {
		return
	}
	c.getOrCreateAutoSidecarWorker().trigger(c)
}

func (c *Table) runAutoSidecarRefreshOnce() {
	if c == nil || c.isColumnar() {
		return
	}
	if c.overlay() != nil && c.overlay().hasPending() {
		return
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return
	}
	defer snap.Close()
	if !snap.HasDocumentLeaves() || snap.Len() < AutoSidecarMinRows {
		return
	}
	if cur := c.autoSidecar.Load(); cur != nil && cur.MatchesSnapshot(&snap) {
		return
	}
	_ = c.refreshAutoSidecarWithSnapshot(&snap, nil)
}

// RefreshAutoSidecar builds (using auto-discovered int/dict columns), atomically
// persists to c.AutoSidecarPath(), mmap-opens, and wait-free RCU-publishes a
// fresh VSB1 sidecar bundle matching c's current clean snapshot.
func (c *Table) RefreshAutoSidecar() (*SidecarBundle, error) {
	if c == nil {
		return nil, ErrClosed
	}
	if c.isColumnar() {
		return nil, errors.New("vibedb: auto sidecar requires document-leaf table")
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return nil, err
	}
	defer snap.Close()
	if !snap.HasDocumentLeaves() {
		return nil, errors.New("vibedb: snapshot has no document leaves")
	}
	return c.refreshAutoSidecarWithSnapshotReturn(&snap, nil)
}

// BuildAndPersistAutoSidecar builds a VSB1 bundle using explicit opts,
// atomically persists it alongside c's primary file, mmap-reopens it, and
// wait-free RCU-publishes it on c.
func (c *Table) BuildAndPersistAutoSidecar(opts SidecarBundleOptions) (*SidecarBundle, error) {
	if c == nil {
		return nil, ErrClosed
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return nil, err
	}
	defer snap.Close()
	if !snap.HasDocumentLeaves() {
		return nil, errors.New("vibedb: snapshot has no document leaves")
	}
	return c.refreshAutoSidecarWithSnapshotReturn(&snap, &opts)
}

func (c *Table) refreshAutoSidecarWithSnapshot(snap *Snapshot, explicit *SidecarBundleOptions) error {
	_, err := c.refreshAutoSidecarWithSnapshotReturn(snap, explicit)
	return err
}

func (c *Table) refreshAutoSidecarWithSnapshotReturn(snap *Snapshot, explicit *SidecarBundleOptions) (*SidecarBundle, error) {
	c.autoSidecarMu.Lock()
	defer c.autoSidecarMu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	path := c.autoSidecarPath
	if path == "" && c.file != nil {
		path = autoSidecarPath(c.file.Name())
		c.autoSidecarPath = path
	}
	if path == "" {
		return nil, errors.New("vibedb: table has no file path for auto sidecar")
	}
	var opts SidecarBundleOptions
	if explicit != nil {
		opts = *explicit
	} else {
		var ok bool
		opts, ok = snap.discoverAutoSidecarOptions()
		if !ok {
			return nil, nil
		}
	}
	if len(opts.IntCols) == 0 && len(opts.DictCols) == 0 && len(opts.ZoneCols) == 0 &&
		len(opts.DeltaPairs) == 0 && len(opts.FDPairs) == 0 {
		return nil, nil
	}
	sb, err := BuildSidecarBundle(snap, opts)
	if err != nil {
		return nil, err
	}
	if sb.Int == nil && sb.Dict == nil && sb.VCC == nil && sb.Zone == nil {
		return nil, nil
	}
	if err := SaveSidecarBundle(path, sb); err != nil {
		return nil, err
	}
	mapped, err := OpenSidecarBundleMmap(path, snap)
	if err != nil {
		return nil, err
	}
	c.PromoteOLAP()
	c.swapAutoSidecarLocked(mapped)
	c.autoSidecarLoaded.Store(true)
	return mapped, nil
}

type sampleColKind uint8

const (
	sampleKindUnknown sampleColKind = iota
	sampleKindInt
	sampleKindStr
	sampleKindMixed
)

func (s *Snapshot) discoverAutoSidecarOptions() (SidecarBundleOptions, bool) {
	if s == nil || s.collection == nil || s.state == nil {
		return SidecarBundleOptions{}, false
	}
	root := &s.state.root
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	var cursor storeio.PrimaryGraphCursor
	if err := storeio.InitPrimaryGraphCursor(
		&cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), bounds, nil, nil,
	); err != nil {
		return SidecarBundleOptions{}, false
	}
	defer cursor.Close()

	var kinds bytemap.Table[sampleColKind]
	var docBuf []byte
	sampled := 0
	for sampled < autoSidecarMaxSampleDocs {
		_, leaf, ok := cursor.CurrentUnifiedLeaf()
		if !ok {
			break
		}
		leafRows := leaf.Len()
		for r := 0; r < leafRows && sampled < autoSidecarMaxSampleDocs; r++ {
			var vok bool
			docBuf, vok = leaf.AppendValue(docBuf[:0], r)
			if !vok || len(docBuf) == 0 {
				continue
			}
			sampled++
			scanTopLevelJSONKinds(docBuf, &kinds)
		}
		if err := cursor.NextLeaf(); err != nil {
			break
		}
	}
	if kinds.Len() == 0 {
		return SidecarBundleOptions{}, false
	}
	names := make([]string, 0, kinds.Len())
	kinds.Iterate(func(k []byte, _ sampleColKind) bool {
		names = append(names, string(k))
		return true
	})
	sort.Strings(names)

	var opts SidecarBundleOptions
	opts.MaxCard = AutoSidecarDefaultMaxCard
	for _, k := range names {
		ptr := "/" + k
		kind, _ := kinds.GetString(k)
		switch kind {
		case sampleKindInt:
			if len(opts.IntCols) < autoSidecarMaxIntCols {
				opts.IntCols = append(opts.IntCols, ptr)
				opts.ZoneCols = append(opts.ZoneCols, storeio.LeafZoneColSpec{Name: ptr, Kind: storeio.LeafZoneInt})
			}
		case sampleKindStr:
			if len(opts.DictCols) < autoSidecarMaxDictCols {
				opts.DictCols = append(opts.DictCols, ptr)
			}
		}
	}
	if len(opts.IntCols) == 0 && len(opts.DictCols) == 0 {
		return SidecarBundleOptions{}, false
	}
	return opts, true
}

func skipAutoJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func scanAutoJSONString(b []byte, i int) (end int, hasEsc bool, ok bool) {
	if i >= len(b) || b[i] != '"' {
		return 0, false, false
	}
	for j := i + 1; j < len(b); j++ {
		c := b[j]
		if c == '"' {
			return j + 1, hasEsc, true
		}
		if c == '\\' {
			hasEsc = true
			j++
			if j >= len(b) {
				return 0, false, false
			}
			continue
		}
		if c < 0x20 {
			return 0, false, false
		}
	}
	return 0, false, false
}

func skipAutoJSONValue(b []byte, i int) (int, bool) {
	i = skipAutoJSONWS(b, i)
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		end, _, ok := scanAutoJSONString(b, i)
		return end, ok
	case '{', '[':
		depth := 0
		for i < len(b) {
			switch b[i] {
			case '"':
				end, _, ok := scanAutoJSONString(b, i)
				if !ok {
					return 0, false
				}
				i = end
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			}
			i++
		}
		return 0, false
	default:
		j := i
		for j < len(b) {
			switch b[j] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return j, j > i
			}
			j++
		}
		return j, j > i
	}
}

func parseAutoJSONInt64Ok(val []byte) bool {
	if len(val) == 0 {
		return false
	}
	i := 0
	neg := false
	if val[0] == '-' {
		neg = true
		i = 1
		if i >= len(val) {
			return false
		}
	}
	const maxPos = uint64(1<<63 - 1)
	const maxNeg = uint64(1 << 63)
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	var acc uint64
	for ; i < len(val); i++ {
		d := val[i] - '0'
		if d > 9 {
			return false
		}
		if acc > (limit-uint64(d))/10 {
			return false
		}
		acc = acc*10 + uint64(d)
	}
	return true
}

func scanTopLevelJSONKinds(doc []byte, kinds *bytemap.Table[sampleColKind]) {
	i := skipAutoJSONWS(doc, 0)
	if i >= len(doc) || doc[i] != '{' {
		return
	}
	i = skipAutoJSONWS(doc, i+1)
	if i < len(doc) && doc[i] == '}' {
		return
	}
	for i < len(doc) {
		kEnd, kEsc, ok := scanAutoJSONString(doc, i)
		if !ok {
			return
		}
		keyRaw := doc[i+1 : kEnd-1]
		i = skipAutoJSONWS(doc, kEnd)
		if i >= len(doc) || doc[i] != ':' {
			return
		}
		vStart := skipAutoJSONWS(doc, i+1)
		vEnd, ok := skipAutoJSONValue(doc, vStart)
		if !ok {
			return
		}
		i = skipAutoJSONWS(doc, vEnd)
		if !kEsc && len(keyRaw) > 0 && keyRaw[0] != '_' {
			val := doc[vStart:vEnd]
			if !bytes.Equal(val, bsiNullLiteral) && len(val) > 0 {
				cur, _ := kinds.Get(keyRaw)
				if cur != sampleKindMixed {
					var next sampleColKind
					switch val[0] {
					case '"':
						// Bound automatic dict string length to <= 64 bytes.
						if len(val) <= 66 && !bytes.ContainsRune(val[1:len(val)-1], '\\') {
							if cur == sampleKindUnknown || cur == sampleKindStr {
								next = sampleKindStr
							} else {
								next = sampleKindMixed
							}
						} else {
							next = sampleKindMixed
						}
					case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
						if !parseAutoJSONInt64Ok(val) {
							next = sampleKindMixed
						} else if cur == sampleKindUnknown || cur == sampleKindInt {
							next = sampleKindInt
						} else {
							next = sampleKindMixed
						}
					default:
						next = sampleKindMixed
					}
					if next != cur {
						kinds.Put(keyRaw, next)
					}
				}
			}
		}
		if i >= len(doc) {
			return
		}
		if doc[i] == '}' {
			return
		}
		if doc[i] != ',' {
			return
		}
		i = skipAutoJSONWS(doc, i+1)
	}
}
