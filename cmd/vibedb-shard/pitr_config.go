package main

import (
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	defaultPITRInterval              = 5 * time.Second
	defaultPITRMaxSegmentRecords     = 4096
	defaultPITRChunkMaxBytes         = 4 << 20
	defaultPITRRetentionCeilingBytes = 1 << 30
	pitrFlushRoundSegments           = 8
	rf3PITRShutdownFlushTimeout      = 5 * time.Second
	pitrWALCursorObjectKey           = "meta/wal_cursors.vibejson"
	pitrWALSegmentListPrefix         = "wal/"
	pitrCursorDocVersion             = 2
	pitrGenesisMetadataVersion       = 2
)

// errPITRLegacyServe names the refusal of PITR flags on the legacy
// single-process `serve` command, which has no Raft log to archive.
var errPITRLegacyServe = errors.New("pitr: archiving is not supported by vibedb-shard serve")

// rf3PITRConfig configures optional Raft log archiving on a shard daemon.
// When nil or Enabled() == false, archiving is inactive.
type rf3PITRConfig struct {
	Store                 pitr.StoreConfig
	StoreOverride         pitr.ObjectStore // optional test injection
	Interval              time.Duration
	MaxSegmentRecords     int
	RetentionCeilingBytes uint64
	// NodeID is the archiver identity claimed in the archive prefix. It is
	// derived from the node's peer certificate and stable across restarts.
	NodeID string
	Now    func() time.Time
	// runtime is process state shared by the checkpoint hold, metrics, and
	// archiver. It is created before any Runtime ticks.
	runtime *pitrRuntime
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
	retentionCeiling  *uint64
}

func registerPITRFlags(fs *flag.FlagSet) *pitrFlagBindings {
	return &pitrFlagBindings{
		archiveDir:        fs.String("pitr-archive-dir", "", "optional local filesystem directory for Raft log archiving"),
		s3Bucket:          fs.String("pitr-s3-bucket", "", "optional S3-compatible bucket for Raft log archiving"),
		s3Endpoint:        fs.String("pitr-s3-endpoint", "", "optional S3 endpoint URL for Raft log archiving"),
		s3Region:          fs.String("pitr-s3-region", "", "optional S3 region for Raft log archiving"),
		s3Prefix:          fs.String("pitr-s3-prefix", "", "optional S3 key prefix for Raft log archiving; one prefix per node"),
		s3PathStyle:       fs.Bool("pitr-s3-path-style", false, "use path-style S3 addressing for Raft log archiving"),
		interval:          fs.Duration("pitr-interval", defaultPITRInterval, "Raft log archive flush interval"),
		maxSegmentRecords: fs.Int("pitr-max-segment-records", defaultPITRMaxSegmentRecords, "maximum records per VPIT archive segment"),
		retentionCeiling:  fs.Uint64("pitr-retention-ceiling-bytes", defaultPITRRetentionCeilingBytes, "node-log bytes the archiver may hold back from checkpoint truncation; above it truncation proceeds and the gap is recorded"),
	}
}

func (b *pitrFlagBindings) set() bool {
	return b != nil && (strings.TrimSpace(*b.archiveDir) != "" || strings.TrimSpace(*b.s3Bucket) != "")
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
	if *b.retentionCeiling == 0 {
		return nil, fmt.Errorf("pitr: -pitr-retention-ceiling-bytes must be positive")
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
		Interval:              *b.interval,
		MaxSegmentRecords:     *b.maxSegmentRecords,
		RetentionCeilingBytes: *b.retentionCeiling,
	}, nil
}

// pitrNodeIdentity is the archive owner identity of a node: the cluster and
// node IDs certified by its peer TLS profile.
func pitrNodeIdentity(profile *rafttransport.PeerTLS) string {
	local := profile.LocalIdentity()
	return fmt.Sprintf("cluster-%x/node-%x", local.TrustDomain.ClusterID, local.Node)
}
