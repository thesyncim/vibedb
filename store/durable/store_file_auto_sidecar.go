package durable

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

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

var (
	autoSidecarCloseHooksMu sync.Mutex
	autoSidecarCloseHooks   atomic.Pointer[[]func([16]byte)]
	autoSidecarWorkers      sync.Map // map[*Table]*autoSidecarWorker (deleted in closeAutoSidecar)
)

// autoSidecarWorker coalesces checkpoint/flush refresh triggers into a single
// debounced background goroutine so Flush and Checkpoint never block the write
// critical path on a full-corpus .vsb1 rebuild.
type autoSidecarWorker struct {
	mu          sync.Mutex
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

func getOrCreateAutoSidecarWorker(c *Table) *autoSidecarWorker {
	if v, ok := autoSidecarWorkers.Load(c); ok {
		return v.(*autoSidecarWorker)
	}
	w := &autoSidecarWorker{}
	w.idle = sync.NewCond(&w.mu)
	actual, _ := autoSidecarWorkers.LoadOrStore(c, w)
	return actual.(*autoSidecarWorker)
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

// RegisterAutoSidecarCloseHook registers a callback invoked with a table's
// StoreID immediately before its auto-loaded VSB1 mmap sidecar is unmapped on
// Table.Close, allowing upper layers (such as query's FileBSIBundle registry)
// to detach borrowed views cleanly.
func RegisterAutoSidecarCloseHook(fn func([16]byte)) {
	if fn == nil {
		return
	}
	autoSidecarCloseHooksMu.Lock()
	defer autoSidecarCloseHooksMu.Unlock()
	var old []func([16]byte)
	if p := autoSidecarCloseHooks.Load(); p != nil {
		old = *p
	}
	next := make([]func([16]byte), len(old)+1)
	copy(next, old)
	next[len(old)] = fn
	autoSidecarCloseHooks.Store(&next)
}

func runAutoSidecarCloseHooks(storeID [16]byte) {
	p := autoSidecarCloseHooks.Load()
	if p == nil {
		return
	}
	for _, fn := range *p {
		fn(storeID)
	}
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
	if s == nil || s.collection == nil || s.state == nil {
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
	if c.primaryUnifiedOverlay != nil && c.primaryUnifiedOverlay.hasPending() {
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
	runAutoSidecarCloseHooks(c.storeID)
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
	if c == nil || c.isColumnar() {
		return
	}
	if c.primaryUnifiedOverlay != nil && c.primaryUnifiedOverlay.hasPending() {
		return
	}
	getOrCreateAutoSidecarWorker(c).trigger(c)
}

func (c *Table) runAutoSidecarRefreshOnce() {
	if c == nil || c.isColumnar() {
		return
	}
	if c.primaryUnifiedOverlay != nil && c.primaryUnifiedOverlay.hasPending() {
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
		opts, ok = discoverAutoSidecarOptions(snap)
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

func discoverAutoSidecarOptions(s *Snapshot) (SidecarBundleOptions, bool) {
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

	kinds := make(map[string]sampleColKind)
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
			dec := json.NewDecoder(bytes.NewReader(docBuf))
			dec.UseNumber()
			var obj map[string]any
			if err := dec.Decode(&obj); err != nil {
				continue
			}
			for k, v := range obj {
				if v == nil || k == "" || k[0] == '_' {
					continue
				}
				cur := kinds[k]
				if cur == sampleKindMixed {
					continue
				}
				switch tv := v.(type) {
				case json.Number:
					if _, err := strconv.ParseInt(tv.String(), 10, 64); err != nil {
						kinds[k] = sampleKindMixed
					} else if cur == sampleKindUnknown || cur == sampleKindInt {
						kinds[k] = sampleKindInt
					} else {
						kinds[k] = sampleKindMixed
					}
				case string:
					if len(tv) > 64 {
						kinds[k] = sampleKindMixed
					} else if cur == sampleKindUnknown || cur == sampleKindStr {
						kinds[k] = sampleKindStr
					} else {
						kinds[k] = sampleKindMixed
					}
				default:
					kinds[k] = sampleKindMixed
				}
			}
		}
		if err := cursor.NextLeaf(); err != nil {
			break
		}
	}
	if len(kinds) == 0 {
		return SidecarBundleOptions{}, false
	}
	names := make([]string, 0, len(kinds))
	for k := range kinds {
		names = append(names, k)
	}
	sort.Strings(names)

	var opts SidecarBundleOptions
	opts.MaxCard = AutoSidecarDefaultMaxCard
	for _, k := range names {
		ptr := "/" + k
		switch kinds[k] {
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
