package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibejson"
	"go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

// pitrWALSource is the committed-log read contract satisfied by both
// *raftstore.Store and *raftstore.GroupView.
type pitrWALSource interface {
	FirstIndex() (uint64, error)
	LogBounds() (last, commit uint64, err error)
	Entries(lo, hi, maxSize uint64) ([]*raftpb.Entry, error)
}

// pitrGroupSource is one archived Raft group. LogKey is the node-log key of a
// node-log group (0 for a per-group WAL); RetainedBytes reports the group's
// retained log bytes for the retention ceiling.
type pitrGroupSource struct {
	Name          string
	LogKey        uint64
	Log           pitrWALSource
	RetainedBytes func() (uint64, error)
}

// pitrGroupDiscovery returns the groups currently hosted by the node. The
// archiver reconciles its sources with it on every flush, so groups adopted
// after startup (placement, split children, reload) are archived and retired
// groups are dropped.
type pitrGroupDiscovery func() ([]pitrGroupSource, error)

func pitrGroupName(distribution, shard string, allocationGeneration uint64) string {
	return fmt.Sprintf("%s/%s/gen-%d", distribution, shard, allocationGeneration)
}

func nodeStorePITRDiscovery(store *raftstore.NodeStore) pitrGroupDiscovery {
	return func() ([]pitrGroupSource, error) {
		descriptors, err := store.GroupDescriptors()
		if err != nil {
			return nil, err
		}
		groups := make([]pitrGroupSource, 0, len(descriptors))
		for _, d := range descriptors {
			view := store.Group(d.LogKey)
			groups = append(groups, pitrGroupSource{
				Name:   pitrGroupName(d.Distribution, d.Shard, d.AllocationGeneration),
				LogKey: d.LogKey,
				Log:    view,
				RetainedBytes: func() (uint64, error) {
					m, err := view.LiveMetrics()
					return m.LiveBytes, err
				},
			})
		}
		return groups, nil
	}
}

type pitrGenesisMetadata struct {
	Version   int      `json:"version"`
	NodeID    string   `json:"node_id"`
	Groups    []string `json:"groups"`
	CreatedAt int64    `json:"created_at_unix_nano"`
}

type pitrSourceState struct {
	pitrGroupSource
	hold *pitrGroupHold
}

// pitrShardArchiver archives committed Raft entries of every group on a node
// into SHA-256-chained VPIT segments. Every committed index is archived; an
// index truncated before it was read becomes an explicit gap record.
type pitrShardArchiver struct {
	store             pitr.ObjectStore
	archiver          *pitr.Archiver
	encoder           *pitr.SegmentEncoder
	interval          time.Duration
	maxSegmentRecords int
	now               func() time.Time
	runtime           *pitrRuntime
	discover          pitrGroupDiscovery

	mu        sync.Mutex
	static    []pitrGroupSource
	sources   []*pitrSourceState
	cursors   pitrCursorTable
	nextSegID uint64
	nextLSN   uint64
	prevSHA   [32]byte
	lastTS    int64
	closed    bool

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
	started  bool
}

func newPITRShardArchiver(ctx context.Context, cfg rf3PITRConfig, sources []pitrGroupSource) (*pitrShardArchiver, error) {
	return newPITRShardArchiverWithDiscovery(ctx, cfg, sources, nil)
}

func newPITRShardArchiverWithDiscovery(ctx context.Context, cfg rf3PITRConfig, static []pitrGroupSource, discover pitrGroupDiscovery) (*pitrShardArchiver, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if strings.TrimSpace(cfg.NodeID) == "" {
		return nil, fmt.Errorf("pitr: archiver identity is required")
	}
	store := cfg.StoreOverride
	if store == nil {
		var err error
		store, err = pitr.OpenStore(cfg.Store)
		if err != nil {
			return nil, fmt.Errorf("pitr: open archive store: %w", err)
		}
	}
	if err := pitr.ClaimArchiveOwner(ctx, store, cfg.NodeID); err != nil {
		return nil, err
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = defaultPITRInterval
	}
	maxRecords := cfg.MaxSegmentRecords
	if maxRecords <= 0 {
		maxRecords = defaultPITRMaxSegmentRecords
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	runtime := cfg.runtime
	if runtime == nil {
		runtime = newPITRRuntime(cfg.RetentionCeilingBytes, nowFn)
	}

	archiver := pitr.NewArchiver(store)
	existingBackups, err := store.List(ctx, "backups/")
	if err != nil {
		return nil, fmt.Errorf("pitr: list existing base backups: %w", err)
	}
	cursors, err := loadPITRWALCursors(ctx, store)
	if err != nil {
		return nil, err
	}
	if len(existingBackups) == 0 {
		// The genesis manifest anchors the segment chain at LSN 0. It holds
		// only metadata: the archive contains no database snapshot.
		names := make([]string, 0, len(static))
		for _, s := range static {
			names = append(names, s.Name)
		}
		meta := pitrGenesisMetadata{Version: pitrGenesisMetadataVersion, NodeID: cfg.NodeID, Groups: names, CreatedAt: nowFn().UnixNano()}
		metaBytes, err := vibejson.Marshal(&meta)
		if err != nil {
			return nil, fmt.Errorf("pitr: marshal genesis metadata: %w", err)
		}
		if _, err := archiver.ArchiveBaseBackup(ctx, "genesis-000", 0, meta.CreatedAt, []pitr.ArtifactInput{
			{Path: "node/genesis.vibejson", Data: metaBytes},
		}); err != nil {
			return nil, fmt.Errorf("pitr: archive genesis base backup: %w", err)
		}
	}
	nextSegID, nextLSN, prevSHA, err := archiver.NextChainState(ctx)
	if err != nil {
		return nil, fmt.Errorf("pitr: load chain state: %w", err)
	}
	lastTS, err := pitrLastArchivedTimestamp(ctx, store)
	if err != nil {
		return nil, err
	}
	a := &pitrShardArchiver{
		store:             store,
		archiver:          archiver,
		encoder:           pitr.NewSegmentEncoder(),
		interval:          interval,
		maxSegmentRecords: maxRecords,
		now:               nowFn,
		runtime:           runtime,
		discover:          discover,
		static:            slices.Clone(static),
		cursors:           cursors,
		nextSegID:         nextSegID,
		nextLSN:           nextLSN,
		prevSHA:           prevSHA,
		lastTS:            lastTS,
		stopCh:            make(chan struct{}),
		doneCh:            make(chan struct{}),
	}
	a.mu.Lock()
	err = a.reconcileLocked()
	a.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return a, nil
}

func pitrLastArchivedTimestamp(ctx context.Context, store pitr.ObjectStore) (int64, error) {
	objs, err := store.List(ctx, pitrWALSegmentListPrefix)
	if err != nil || len(objs) == 0 {
		return 0, err
	}
	raw, err := store.Get(ctx, objs[len(objs)-1].Key)
	if err != nil {
		return 0, fmt.Errorf("pitr: read latest wal segment: %w", err)
	}
	hdr, _, err := pitr.NewSegmentDecoder().DecodeHeader(raw)
	if err != nil {
		return 0, fmt.Errorf("pitr: verify latest wal segment: %w", err)
	}
	return hdr.MaxTimestamp, nil
}

// reconcileLocked replaces the source set with the static sources plus the
// node's current groups, keeping each group's durable cursor.
func (a *pitrShardArchiver) reconcileLocked() error {
	want := a.static
	if a.discover != nil {
		discovered, err := a.discover()
		if err != nil {
			return fmt.Errorf("pitr: discover node groups: %w", err)
		}
		if len(want) == 0 {
			want = discovered
		} else if len(discovered) != 0 {
			want = append(slices.Clone(want), discovered...)
		}
	}
	// The usual flush sees the same ordered set of unique groups. Refresh
	// their borrowed log views without rebuilding either index or the holds.
	if len(want) == len(a.sources) && a.runtime.holds.Load() != nil {
		stable := true
		for i, g := range want {
			old := a.sources[i]
			if g.Log == nil || g.Name != old.Name || g.LogKey != old.LogKey {
				stable = false
				break
			}
		}
		if stable {
			for i := range want {
				a.sources[i].pitrGroupSource = want[i]
			}
			return nil
		}
	}
	var previous bytemap.Table[uint32]
	previous.Reserve(len(a.sources))
	for i, s := range a.sources {
		previous.PutString(s.Name, uint32(i))
	}
	next := make([]*pitrSourceState, 0, len(want))
	var seen bytemap.Set
	seen.Reserve(len(want))
	changed := len(want) != len(a.sources)
	for _, g := range want {
		if g.Log == nil {
			continue
		}
		if !seen.AddString(g.Name) {
			return fmt.Errorf("pitr: two archived groups share the name %q", g.Name)
		}
		if prevIdx, ok := previous.GetString(g.Name); ok && a.sources[prevIdx].LogKey == g.LogKey {
			old := a.sources[prevIdx]
			old.pitrGroupSource = g
			next = append(next, old)
			continue
		}
		changed = true
		s := &pitrSourceState{pitrGroupSource: g, hold: &pitrGroupHold{}}
		cursor, _ := a.cursors.next.GetString(g.Name)
		s.hold.next.Store(cursor)
		next = append(next, s)
	}
	a.sources = next
	if changed || a.runtime.holds.Load() == nil {
		a.runtime.publishHolds(next)
	}
	return nil
}

// RegisterGroup adds a per-group WAL source adopted after startup (SIGHUP
// reload of a manifest without a node log). Node-log groups are discovered.
func (a *pitrShardArchiver) RegisterGroup(src pitrGroupSource) error {
	if a == nil || src.Log == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	for _, existing := range a.static {
		if existing.Name == src.Name {
			return nil
		}
	}
	a.static = append(a.static, src)
	return a.reconcileLocked()
}

func legacyPITRGroupSource(g preparedRF3Group) (pitrGroupSource, bool) {
	if g.nodeLog != nil || g.wal == nil {
		return pitrGroupSource{}, false
	}
	wal := g.wal
	return pitrGroupSource{
		Name:          pitrGroupName(g.base.Binding.Distribution, g.base.Binding.Shard, g.base.Binding.AllocationGeneration),
		Log:           wal,
		RetainedBytes: func() (uint64, error) { return wal.Metrics().LiveBytes, nil },
	}, true
}

// preparePITRRuntime creates the shared archive state and, on a node-log
// process, installs the checkpoint hold before any Runtime is adopted.
func preparePITRRuntime(cfg *rf3PITRConfig, profile *rafttransport.PeerTLS, nodeOwner *rf3NodeOwner) {
	if !cfg.Enabled() {
		return
	}
	cfg.NodeID = pitrNodeIdentity(profile)
	cfg.runtime = newPITRRuntime(cfg.RetentionCeilingBytes, cfg.Now)
	if nodeOwner != nil {
		nodeOwner.checkpoints.SetCheckpointHold(cfg.runtime.holdCheckpoint)
	}
}

func startRF3PITRArchiver(parent context.Context, cfg *rf3PITRConfig, groups []preparedRF3Group, nodeOwner *rf3NodeOwner) (*pitrShardArchiver, error) {
	var static []pitrGroupSource
	for _, g := range groups {
		if src, ok := legacyPITRGroupSource(g); ok {
			static = append(static, src)
		}
	}
	var discover pitrGroupDiscovery
	if nodeOwner != nil {
		discover = nodeStorePITRDiscovery(nodeOwner.store)
	}
	archiver, err := newPITRShardArchiverWithDiscovery(parent, *cfg, static, discover)
	if err != nil {
		return nil, err
	}
	if archiver != nil {
		cfg.runtime.archiver.Store(archiver)
		archiver.Start(parent)
	}
	return archiver, nil
}

// Start launches the background archive loop. It flushes every interval and
// whenever a held checkpoint asks the archiver to catch up.
func (a *pitrShardArchiver) Start(parent context.Context) {
	a.mu.Lock()
	if a.started || a.closed {
		a.mu.Unlock()
		return
	}
	a.started = true
	a.mu.Unlock()

	go func() {
		defer close(a.doneCh)
		ticker := time.NewTicker(a.interval)
		defer ticker.Stop()
		kick := a.runtime.kick
		for {
			select {
			case <-a.stopCh:
				return
			case <-parent.Done():
				return
			case <-ticker.C:
			case <-kick:
			}
			flushCtx, cancel := context.WithTimeout(parent, a.flushTimeout())
			_, err := a.Flush(flushCtx)
			cancel()
			// After a failed flush only the interval retries, so held
			// checkpoints cannot turn a store outage into a request loop.
			kick = a.runtime.kick
			if err != nil {
				kick = nil
				if parent.Err() == nil {
					fmt.Fprintf(os.Stderr, "vibedb-shard pitr archive flush error: %v\n", err)
				}
			}
		}
	}()
}

// flushTimeout bounds one background flush, so a store that hangs instead of
// failing still lets the retention ceiling release held checkpoints.
func (a *pitrShardArchiver) flushTimeout() time.Duration {
	return max(10*a.interval, time.Minute)
}

// pendingRecord is a record read from a source with the source cursor it
// establishes once archived.
type pendingRecord struct {
	rec    pitr.WALRecord
	source *pitrSourceState
	next   uint64
}

// Flush archives every committed entry not yet archived, in bounded rounds.
// A failed round archives nothing further; its records stay in the Raft log
// (or become a gap if truncated meanwhile) and are re-read by the next flush.
func (a *pitrShardArchiver) Flush(ctx context.Context) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	err := a.reconcileLocked()
	archived := 0
	for err == nil {
		var n int
		n, err = a.flushRoundLocked(ctx)
		archived += n
		if n == 0 {
			break
		}
	}
	if err == nil && archived > 0 {
		err = a.persistCursorsLocked(ctx)
	}
	a.updateLagLocked()
	a.updateRetentionLocked(err != nil)
	if err != nil {
		a.runtime.flushFailures.Add(1)
	}
	return archived, err
}

// updateRetentionLocked decides whether held checkpoints may proceed. After
// a successful flush they may not: the archiver is keeping up and each hold
// resolves once the cursor passes its fixed checkpoint index. After a failed
// flush they may once the retained log bytes of archived node-log groups
// exceed the ceiling. The measurement walks retained entries under the node
// store lock, so it runs only after failures.
func (a *pitrShardArchiver) updateRetentionLocked(failed bool) {
	if !failed {
		a.runtime.released.Store(false)
		return
	}
	var total uint64
	for _, s := range a.sources {
		if s.LogKey == 0 || s.RetainedBytes == nil {
			continue
		}
		if b, err := s.RetainedBytes(); err == nil {
			total += b
		}
	}
	a.runtime.retainedBytes.Store(total)
	over := total > a.runtime.ceiling
	if over && !a.runtime.released.Swap(true) {
		a.runtime.ceilingReleases.Add(1)
	} else if !over {
		a.runtime.released.Store(false)
	}
}

func (a *pitrShardArchiver) updateLagLocked() {
	var lag uint64
	for _, s := range a.sources {
		_, commit, err := s.Log.LogBounds()
		if err != nil {
			continue
		}
		if next, _ := a.cursors.next.GetString(s.Name); commit+1 > next && next != 0 {
			lag += commit + 1 - next
		} else if next == 0 && commit > 0 {
			first, err := s.Log.FirstIndex()
			if err == nil && commit+1 > max(first, 1) {
				lag += commit + 1 - max(first, 1)
			}
		}
	}
	a.runtime.lagEntries.Store(lag)
	if lag == 0 {
		a.runtime.lagSinceNano.Store(0)
	} else if a.runtime.lagSinceNano.Load() == 0 {
		a.runtime.lagSinceNano.Store(a.now().UnixNano())
	}
}

func (a *pitrShardArchiver) timestampLocked() int64 {
	ts := a.now().UnixNano()
	if ts < a.lastTS {
		ts = a.lastTS
	}
	a.lastTS = ts
	return ts
}

func (a *pitrShardArchiver) flushRoundLocked(ctx context.Context) (int, error) {
	limit := a.maxSegmentRecords * pitrFlushRoundSegments
	var batch []pendingRecord
	for _, src := range a.sources {
		if len(batch) >= limit {
			break
		}
		var err error
		batch, err = a.readSourceLocked(src, batch, limit)
		if err != nil {
			return 0, err
		}
	}
	if len(batch) == 0 {
		return 0, nil
	}
	archived := 0
	for len(batch) > 0 {
		chunk := batch[:min(len(batch), a.maxSegmentRecords)]
		a.encoder.Reset(a.nextSegID, a.prevSHA, pitr.DefaultCompression)
		lsn := a.nextLSN
		for i := range chunk {
			chunk[i].rec.LSN = lsn
			lsn++
			if err := a.encoder.AppendRecord(chunk[i].rec); err != nil {
				return archived, fmt.Errorf("pitr: encode record lsn=%d: %w", chunk[i].rec.LSN, err)
			}
		}
		segBytes, segSHA, err := a.encoder.Finalize()
		if err != nil {
			return archived, fmt.Errorf("pitr: finalize wal segment %d: %w", a.nextSegID, err)
		}
		if _, _, err := a.archiver.ArchiveWALSegment(ctx, segBytes); err != nil {
			return archived, fmt.Errorf("pitr: archive wal segment %d: %w", a.nextSegID, err)
		}
		a.nextSegID++
		a.nextLSN = lsn
		a.prevSHA = segSHA
		for _, p := range chunk {
			if a.cursors.advanceString(p.source.Name, p.next) {
				p.source.hold.next.Store(p.next)
			}
			if p.rec.Kind == pitr.RecordGap {
				_, from, to, _ := pitr.DecodeGapRecord(p.rec)
				a.runtime.gaps.Add(1)
				a.runtime.gapEntries.Add(to - from + 1)
				fmt.Fprintf(os.Stderr, "vibedb-shard pitr archive gap: group %q Raft indexes %d..%d were truncated before they were archived\n", p.source.Name, from, to)
			}
		}
		a.runtime.archivedRecords.Add(uint64(len(chunk)))
		archived += len(chunk)
		batch = batch[len(chunk):]
	}
	return archived, nil
}

// readSourceLocked appends src's unarchived committed entries, preceded by a
// gap record when its log was truncated past the durable cursor.
func (a *pitrShardArchiver) readSourceLocked(src *pitrSourceState, batch []pendingRecord, limit int) ([]pendingRecord, error) {
	_, commit, err := src.Log.LogBounds()
	if err != nil {
		return batch, fmt.Errorf("pitr: read log bounds for %q: %w", src.Name, err)
	}
	mark := len(batch)
	for attempt := 0; ; attempt++ {
		batch = batch[:mark]
		first, err := src.Log.FirstIndex()
		if err != nil {
			return batch, fmt.Errorf("pitr: read first index for %q: %w", src.Name, err)
		}
		first = max(first, 1)
		next, _ := a.cursors.next.GetString(src.Name)
		switch {
		case next == 0:
			// First sight of the group: its archive range starts here.
			next = first
		case next < first:
			batch = append(batch, pendingRecord{
				rec:    pitr.WALRecord{TimestampUnixNano: a.timestampLocked(), Kind: pitr.RecordGap, Key: pitr.GapKey(src.Name), Value: pitr.EncodeGap(next, first-1)},
				source: src,
				next:   first,
			})
			next = first
		}
		batch, err = a.readEntriesLocked(src, batch, next, commit, limit)
		if errors.Is(err, raft.ErrCompacted) && attempt == 0 {
			// Truncated between FirstIndex and Entries: re-read the bounds so
			// the truncated range becomes a gap record.
			continue
		}
		return batch, err
	}
}

func (a *pitrShardArchiver) readEntriesLocked(src *pitrSourceState, batch []pendingRecord, next, commit uint64, limit int) ([]pendingRecord, error) {
	for next <= commit && len(batch) < limit {
		entries, err := src.Log.Entries(next, commit+1, defaultPITRChunkMaxBytes)
		if err != nil {
			return batch, fmt.Errorf("pitr: read committed entries [%d..%d] for %q: %w", next, commit, src.Name, err)
		}
		if len(entries) == 0 {
			return batch, nil
		}
		ts := a.timestampLocked()
		for _, ent := range entries {
			if len(batch) >= limit {
				return batch, nil
			}
			if ent == nil || ent.GetIndex() != next {
				return batch, fmt.Errorf("pitr: %q returned an entry out of order at index %d", src.Name, next)
			}
			batch = append(batch, pendingRecord{
				rec:    pitr.WALRecord{TimestampUnixNano: ts, Kind: pitr.RecordPut, Key: pitr.EntryKey(src.Name, next), Value: append([]byte(nil), ent.Data...)},
				source: src,
				next:   next + 1,
			})
			next++
		}
	}
	return batch, nil
}

// Close stops the archive loop and performs a final bounded flush.
func (a *pitrShardArchiver) Close(ctx context.Context) error {
	a.mu.Lock()
	a.closed = true
	started := a.started
	a.mu.Unlock()

	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
	if started {
		<-a.doneCh
	}
	_, flushErr := a.Flush(ctx)
	return flushErr
}
