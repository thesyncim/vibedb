package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibejson"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

const (
	defaultPITRInterval          = 5 * time.Second
	defaultPITRMaxSegmentRecords = 4096
	defaultPITRChunkMaxBytes     = 4 << 20
	rf3PITRShutdownFlushTimeout  = 5 * time.Second
	pitrWALCursorObjectKey       = "meta/wal_cursors.vibejson"
)

// rf3PITRConfig configures optional continuous PITR WAL archiving on a shard daemon.
// When nil or Enabled() == false, PITR archiving is completely inactive with zero overhead.
type rf3PITRConfig struct {
	Store             pitr.StoreConfig
	StoreOverride     pitr.ObjectStore // optional test injection
	Interval          time.Duration
	MaxSegmentRecords int
	NodeID            string
	Now               func() time.Time
}

func (c *rf3PITRConfig) Enabled() bool {
	if c == nil {
		return false
	}
	return c.StoreOverride != nil || c.Store.Enabled()
}

type pitrFlagBindings struct {
	archiveDir        *string
	s3Bucket          *string
	s3Endpoint        *string
	s3Region          *string
	s3Prefix          *string
	s3PathStyle       *bool
	interval          *time.Duration
	maxSegmentRecords *int
}

func registerPITRFlags(fs *flag.FlagSet) *pitrFlagBindings {
	return &pitrFlagBindings{
		archiveDir:        fs.String("pitr-archive-dir", "", "optional local filesystem directory for continuous PITR WAL archiving"),
		s3Bucket:          fs.String("pitr-s3-bucket", "", "optional S3-compatible bucket for continuous PITR WAL archiving"),
		s3Endpoint:        fs.String("pitr-s3-endpoint", "", "optional S3 endpoint URL for continuous PITR WAL archiving"),
		s3Region:          fs.String("pitr-s3-region", "", "optional S3 region for continuous PITR WAL archiving"),
		s3Prefix:          fs.String("pitr-s3-prefix", "", "optional S3 key prefix for continuous PITR WAL archiving"),
		s3PathStyle:       fs.Bool("pitr-s3-path-style", false, "use path-style S3 addressing for continuous PITR WAL archiving"),
		interval:          fs.Duration("pitr-interval", defaultPITRInterval, "continuous PITR WAL archive flush interval"),
		maxSegmentRecords: fs.Int("pitr-max-segment-records", defaultPITRMaxSegmentRecords, "maximum WAL records per VPIT archive segment"),
	}
}

func (b *pitrFlagBindings) config() (*rf3PITRConfig, error) {
	if b == nil {
		return nil, nil
	}
	dir := strings.TrimSpace(*b.archiveDir)
	bucket := strings.TrimSpace(*b.s3Bucket)
	if dir == "" && bucket == "" {
		return nil, nil
	}
	if dir != "" && bucket != "" {
		return nil, fmt.Errorf("pitr: -pitr-archive-dir and -pitr-s3-bucket are mutually exclusive")
	}
	if *b.interval <= 0 {
		return nil, fmt.Errorf("pitr: -pitr-interval must be positive")
	}
	if *b.maxSegmentRecords <= 0 {
		return nil, fmt.Errorf("pitr: -pitr-max-segment-records must be positive")
	}
	return &rf3PITRConfig{
		Store: pitr.StoreConfig{
			ArchiveDir:     dir,
			S3Bucket:       bucket,
			S3Endpoint:     strings.TrimSpace(*b.s3Endpoint),
			S3Region:       strings.TrimSpace(*b.s3Region),
			S3Prefix:       strings.TrimSpace(*b.s3Prefix),
			S3UsePathStyle: *b.s3PathStyle,
		},
		Interval:          *b.interval,
		MaxSegmentRecords: *b.maxSegmentRecords,
	}, nil
}

// pitrWALSource is the minimal committed-WAL read contract satisfied by both
// *raftstore.Store and *raftstore.GroupView.
type pitrWALSource interface {
	FirstIndex() (uint64, error)
	LogBounds() (last, commit uint64, err error)
	Entries(lo, hi, maxSize uint64) ([]*raftpb.Entry, error)
}

type pitrGroupSource struct {
	Name      string
	Log       pitrWALSource
	NextIndex uint64
}

type pitrGenesisMetadata struct {
	Version   int      `json:"version"`
	NodeID    string   `json:"node_id,omitempty"`
	Groups    []string `json:"groups"`
	CreatedAt int64    `json:"created_at_unix_nano"`
}

type pitrWALCursorDoc struct {
	Version    int               `json:"version"`
	NextIndex  map[string]uint64 `json:"next_index"`
	UpdatedAt  int64             `json:"updated_at_unix_nano"`
}

// pitrShardArchiver continuously archives committed WAL entries and direct mutations
// into checksummed, LZ4-compressed, SHA-256-chained "VPIT" segments via pitr.Archiver.
type pitrShardArchiver struct {
	store             pitr.ObjectStore
	archiver          *pitr.Archiver
	encoder           *pitr.SegmentEncoder
	interval          time.Duration
	maxSegmentRecords int
	now               func() time.Time

	mu          sync.Mutex
	sources     []*pitrGroupSource
	cursors     map[string]uint64
	pending     []pitr.WALRecord
	nextSegID   uint64
	nextLSN     uint64
	prevSHA     [32]byte
	lastFlushed uint64
	closed      bool

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
	started  bool
}

func loadPITRWALCursors(ctx context.Context, store pitr.ObjectStore) (map[string]uint64, error) {
	cursors := make(map[string]uint64)
	raw, err := store.Get(ctx, pitrWALCursorObjectKey)
	if err == nil && len(raw) > 0 {
		var doc pitrWALCursorDoc
		if unmarshalErr := vibejson.Unmarshal(raw, &doc); unmarshalErr == nil && doc.NextIndex != nil {
			for k, v := range doc.NextIndex {
				if v > cursors[k] {
					cursors[k] = v
				}
			}
		}
	} else if err != nil && !errors.Is(err, pitr.ErrNotFound) {
		return nil, fmt.Errorf("pitr: read wal cursor state: %w", err)
	}

	// Also inspect the latest archived WAL segment (if any) so a crash between
	// ArchiveWALSegment and persisting meta/wal_cursors.vibejson never duplicates
	// already-archived Raft WAL entries on restart.
	walObjs, err := store.List(ctx, "wal/")
	if err != nil {
		return nil, fmt.Errorf("pitr: list wal segments for cursor recovery: %w", err)
	}
	if len(walObjs) > 0 {
		lastKey := walObjs[len(walObjs)-1].Key
		segBytes, err := store.Get(ctx, lastKey)
		if err != nil {
			return nil, fmt.Errorf("pitr: read latest wal segment %q for cursor recovery: %w", lastKey, err)
		}
		dec := pitr.NewSegmentDecoder()
		if _, _, err := dec.Decode(segBytes, func(rec pitr.WALRecord) error {
			group, idx, ok := parsePITRWALRecordKey(rec.Key)
			if ok && idx+1 > cursors[group] {
				cursors[group] = idx + 1
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("pitr: decode latest wal segment %q for cursor recovery: %w", lastKey, err)
		}
	}
	return cursors, nil
}

func parsePITRWALRecordKey(key []byte) (group string, index uint64, ok bool) {
	const prefix = "wal/"
	s := string(key)
	if !strings.HasPrefix(s, prefix) {
		return "", 0, false
	}
	rest := s[len(prefix):]
	slash := strings.LastIndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return "", 0, false
	}
	idx, err := strconv.ParseUint(rest[slash+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return rest[:slash], idx, true
}

func (a *pitrShardArchiver) persistCursorsLocked(ctx context.Context) error {
	if len(a.cursors) == 0 {
		return nil
	}
	doc := pitrWALCursorDoc{
		Version:   1,
		NextIndex: make(map[string]uint64, len(a.cursors)),
		UpdatedAt: a.now().UnixNano(),
	}
	for k, v := range a.cursors {
		doc.NextIndex[k] = v
	}
	raw, err := vibejson.Marshal(&doc)
	if err != nil {
		return fmt.Errorf("pitr: marshal wal cursors: %w", err)
	}
	if err := a.store.Put(ctx, pitrWALCursorObjectKey, raw); err != nil {
		return fmt.Errorf("pitr: persist wal cursors: %w", err)
	}
	return nil
}

func newPITRShardArchiver(ctx context.Context, cfg rf3PITRConfig, sources []pitrGroupSource) (*pitrShardArchiver, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	store := cfg.StoreOverride
	if store == nil {
		var err error
		store, err = pitr.OpenStore(cfg.Store)
		if err != nil {
			return nil, fmt.Errorf("pitr: open archive store: %w", err)
		}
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

	archiver := pitr.NewArchiver(store)

	// Ensure a genesis base backup manifest exists so point-in-time recovery always
	// has a verified base anchor even before the first periodic base snapshot.
	existingBackups, err := store.List(ctx, "backups/")
	if err != nil {
		return nil, fmt.Errorf("pitr: list existing base backups: %w", err)
	}
	cursors, err := loadPITRWALCursors(ctx, store)
	if err != nil {
		return nil, err
	}
	groupNames := make([]string, 0, len(sources))
	copiedSources := make([]*pitrGroupSource, 0, len(sources))
	for i := range sources {
		s := sources[i]
		if savedNext := cursors[s.Name]; savedNext > s.NextIndex {
			s.NextIndex = savedNext
		}
		if s.NextIndex > 0 {
			cursors[s.Name] = s.NextIndex
		}
		copiedSources = append(copiedSources, &s)
		groupNames = append(groupNames, s.Name)
	}
	if len(existingBackups) == 0 {
		meta := pitrGenesisMetadata{
			Version:   1,
			NodeID:    cfg.NodeID,
			Groups:    groupNames,
			CreatedAt: nowFn().UnixNano(),
		}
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

	var lastFlushed uint64
	if nextLSN > 1 {
		lastFlushed = nextLSN - 1
	}

	return &pitrShardArchiver{
		store:             store,
		archiver:          archiver,
		encoder:           pitr.NewSegmentEncoder(),
		interval:          interval,
		maxSegmentRecords: maxRecords,
		now:               nowFn,
		sources:           copiedSources,
		cursors:           cursors,
		nextSegID:         nextSegID,
		nextLSN:           nextLSN,
		prevSHA:           prevSHA,
		lastFlushed:       lastFlushed,
		stopCh:            make(chan struct{}),
		doneCh:            make(chan struct{}),
	}, nil
}

// RegisterGroup registers an additional WAL group source dynamically (e.g., after SIGHUP reload or split adoption).
func (a *pitrShardArchiver) RegisterGroup(src pitrGroupSource) {
	if a == nil || src.Log == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	for _, existing := range a.sources {
		if existing.Name == src.Name {
			return
		}
	}
	if savedNext := a.cursors[src.Name]; savedNext > src.NextIndex {
		src.NextIndex = savedNext
	}
	if src.NextIndex > 0 {
		a.cursors[src.Name] = src.NextIndex
	}
	copied := src
	a.sources = append(a.sources, &copied)
}

func startRF3PITRArchiver(parent context.Context, cfg rf3PITRConfig, groups []preparedRF3Group) (*pitrShardArchiver, error) {
	sources := make([]pitrGroupSource, 0, len(groups))
	for _, g := range groups {
		var logSrc pitrWALSource
		if g.nodeLog != nil {
			logSrc = g.nodeLog
		} else if g.wal != nil {
			logSrc = g.wal
		}
		if logSrc == nil {
			continue
		}
		name := fmt.Sprintf("%s/%s/gen-%d",
			g.base.Binding.Distribution, g.base.Binding.Shard, g.base.Binding.AllocationGeneration)
		sources = append(sources, pitrGroupSource{
			Name: name,
			Log:  logSrc,
		})
	}
	archiver, err := newPITRShardArchiver(parent, cfg, sources)
	if err != nil {
		return nil, err
	}
	if archiver != nil {
		archiver.Start(parent)
	}
	return archiver, nil
}

// Start launches the background periodic WAL archival loop.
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
		for {
			select {
			case <-a.stopCh:
				return
			case <-parent.Done():
				return
			case <-ticker.C:
				if _, err := a.Flush(parent); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					fmt.Fprintf(os.Stderr, "vibedb-shard pitr archive flush error: %v\n", err)
				}
			}
		}
	}()
}

// AppendMutation queues a committed mutation record for the next PITR segment flush.
func (a *pitrShardArchiver) AppendMutation(kind pitr.RecordKind, key, value []byte, tsUnixNano int64) {
	if tsUnixNano == 0 {
		tsUnixNano = a.now().UnixNano()
	}
	kCopy := append([]byte(nil), key...)
	var vCopy []byte
	if len(value) > 0 {
		vCopy = append([]byte(nil), value...)
	}
	a.mu.Lock()
	if !a.closed {
		a.pending = append(a.pending, pitr.WALRecord{
			TimestampUnixNano: tsUnixNano,
			Kind:              kind,
			Key:               kCopy,
			Value:             vCopy,
		})
	}
	a.mu.Unlock()
}

// Flush reads any newly committed entries from registered WAL sources plus any queued
// direct mutations and writes checksummed "VPIT" segments to the archive store.
func (a *pitrShardArchiver) Flush(ctx context.Context) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return 0, err
	}

	// Collect newly committed entries from all registered Raft WAL sources.
	batch := a.pending
	a.pending = nil

	for _, src := range a.sources {
		if src.Log == nil {
			continue
		}
		_, commit, err := src.Log.LogBounds()
		if err != nil {
			a.pending = append(batch, a.pending...)
			return 0, fmt.Errorf("pitr: read log bounds for %q: %w", src.Name, err)
		}
		if commit == 0 {
			continue
		}
		first, err := src.Log.FirstIndex()
		if err != nil {
			a.pending = append(batch, a.pending...)
			return 0, fmt.Errorf("pitr: read first index for %q: %w", src.Name, err)
		}
		if first == 0 {
			first = 1
		}
		if src.NextIndex < first {
			src.NextIndex = first
		}
		for src.NextIndex <= commit {
			entries, err := src.Log.Entries(src.NextIndex, commit+1, defaultPITRChunkMaxBytes)
			if err != nil {
				a.pending = append(batch, a.pending...)
				return 0, fmt.Errorf("pitr: read committed entries [%d..%d] for %q: %w", src.NextIndex, commit, src.Name, err)
			}
			if len(entries) == 0 {
				break
			}
			ts := a.now().UnixNano()
			for _, ent := range entries {
				if ent == nil {
					continue
				}
				entIndex := ent.GetIndex()
				if entIndex >= src.NextIndex {
					src.NextIndex = entIndex + 1
				}
				if len(ent.Data) == 0 {
					continue
				}
				key := []byte(fmt.Sprintf("wal/%s/%020d", src.Name, entIndex))
				val := append([]byte(nil), ent.Data...)
				batch = append(batch, pitr.WALRecord{
					TimestampUnixNano: ts,
					Kind:              pitr.RecordPut,
					Key:               key,
					Value:             val,
				})
			}
		}
		if src.NextIndex > a.cursors[src.Name] {
			a.cursors[src.Name] = src.NextIndex
		}
	}

	if len(batch) == 0 {
		return 0, nil
	}

	archived := 0
	for len(batch) > 0 {
		chunkSize := len(batch)
		if chunkSize > a.maxSegmentRecords {
			chunkSize = a.maxSegmentRecords
		}
		chunk := batch[:chunkSize]

		a.encoder.Reset(a.nextSegID, a.prevSHA, pitr.DefaultCompression)
		curLSN := a.nextLSN
		for i := range chunk {
			rec := chunk[i]
			rec.LSN = curLSN
			curLSN++
			if err := a.encoder.AppendRecord(rec); err != nil {
				a.pending = append(batch, a.pending...)
				return archived, fmt.Errorf("pitr: encode wal record lsn=%d: %w", rec.LSN, err)
			}
		}
		segBytes, segSHA, err := a.encoder.Finalize()
		if err != nil {
			a.pending = append(batch, a.pending...)
			return archived, fmt.Errorf("pitr: finalize wal segment %d: %w", a.nextSegID, err)
		}
		if _, _, err := a.archiver.ArchiveWALSegment(ctx, segBytes); err != nil {
			a.pending = append(batch, a.pending...)
			return archived, fmt.Errorf("pitr: archive wal segment %d: %w", a.nextSegID, err)
		}
		a.nextSegID++
		a.nextLSN = curLSN
		a.lastFlushed = curLSN - 1
		a.prevSHA = segSHA
		archived += len(chunk)
		batch = batch[chunkSize:]
	}

	if err := a.persistCursorsLocked(ctx); err != nil {
		return archived, err
	}

	return archived, nil
}

// ArchiveBaseSnapshot flushes pending WAL records and archives a base backup manifest
// anchored at the latest archived LSN.
func (a *pitrShardArchiver) ArchiveBaseSnapshot(ctx context.Context, backupID string, artifacts []pitr.ArtifactInput) (*pitr.BaseBackupManifest, error) {
	if _, err := a.Flush(ctx); err != nil {
		return nil, err
	}
	a.mu.Lock()
	baseLSN := a.lastFlushed
	ts := a.now().UnixNano()
	a.mu.Unlock()
	return a.archiver.ArchiveBaseBackup(ctx, backupID, baseLSN, ts, artifacts)
}

// Close stops the background archival loop and performs a final bounded flush of all
// committed WAL entries and buffered mutations.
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
