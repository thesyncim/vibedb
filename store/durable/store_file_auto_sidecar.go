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

	autoSidecarMaxSampleDocs = 64
	autoSidecarMaxIntCols    = 16
	autoSidecarMaxDictCols   = 16
)

var (
	autoSidecarCloseHooksMu sync.Mutex
	autoSidecarCloseHooks   atomic.Pointer[[]func([16]byte)]
)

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

// maybeRefreshAutoSidecar persists and RCU-publishes an updated VSB1 bundle on
// clean checkpoint/flush boundaries when the table meets AutoSidecarMinRows.
// Best-effort: failures never fail Flush or Checkpoint.
func (c *Table) maybeRefreshAutoSidecar() {
	if c == nil || c.isColumnar() || c.closed {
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
