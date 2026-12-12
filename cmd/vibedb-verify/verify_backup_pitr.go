package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibejson"
)

// reorderFlagsFirst permits flags either before or after a single positional
// target path (e.g. both "backup --json /repo" and "backup /repo --json").
func reorderFlagsFirst(args []string, valueFlags map[string]bool) []string {
	flags := make([]string, 0, len(args))
	positional := make([]string, 0, 1)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && len(arg) > 1 {
			flags = append(flags, arg)
			name := strings.TrimLeft(arg, "-")
			if !strings.Contains(name, "=") && valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		positional = append(positional, arg)
	}
	return append(flags, positional...)
}

func runVerifyBackup(args []string) int {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	asJSON := fs.Bool("json", false, "emit machine-readable JSON verification scorecard")
	strictSingle := fs.Bool("strict-single-keyspace", false, "require all shard groups in a backup to form a single keyspace partition")
	allowForeign := fs.Bool("allow-foreign-build", false, "do not fail on buildgate grammar mismatch")
	failOrphans := fs.Bool("fail-on-orphans", false, "treat orphaned partial upload artifacts and unreferenced chunks as findings")
	rateLimit := fs.Int64("rate-limit-bytes", 0, "optional bytes/sec bandwidth throttle for offline scrub I/O")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"rate-limit-bytes": true,
	})
	if err := fs.Parse(reordered); err != nil || fs.NArg() != 1 || strings.TrimSpace(fs.Arg(0)) == "" {
		usage()
		return 2
	}
	if *rateLimit < 0 {
		fmt.Fprintln(os.Stderr, "error: --rate-limit-bytes must be >= 0")
		return 2
	}
	target := fs.Arg(0)

	report, err := clusterbackup.ScrubRepository(context.Background(), target, clusterbackup.ScrubOptions{
		StrictSingleKeyspace: *strictSingle,
		AllowForeignBuild:    *allowForeign,
		FailOnOrphans:        *failOrphans,
		BytesPerSecond:       *rateLimit,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error backup=%q: %v\n", target, err)
		return 1
	}

	if *asJSON {
		raw, err := vibejson.Marshal(&report)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error encode json: %v\n", err)
			return 1
		}
		_, _ = os.Stdout.Write(append(raw, '\n'))
		if report.OK {
			return 0
		}
		return 1
	}

	for _, b := range report.Backups {
		fmt.Printf(
			"backup cert=%s op=%s gen=%d depth=%d groups=%d logical_bytes=%d reused_chunks=%d new_chunks=%d saved_bytes=%d build_ok=%t range_ok=%t chain_ok=%t artifacts_ok=%t\n",
			b.Certificate, b.Operation, b.CatalogGeneration, b.ChainDepth, b.Groups,
			b.LogicalBytes, b.ReusedChunkCount, b.NewChunkCount, b.SavedBytes,
			b.BuildCompatible, b.RangeCoverageOK, b.ParentChainOK, b.ArtifactsOK,
		)
	}
	for _, orphan := range report.OrphanFiles {
		fmt.Printf("orphan file=%q\n", orphan)
	}
	for _, chunk := range report.UnreferencedChunks {
		fmt.Printf("unreferenced_chunk file=%q\n", chunk)
	}
	for _, f := range report.Findings {
		fmt.Printf(
			"finding kind=%s backup=%q file=%q group=%d chunk=%d chunk_hash=%q detail=%q\n",
			f.Kind, f.Backup, f.File, f.GroupIndex, f.ChunkIndex, f.ChunkHash, f.Detail,
		)
	}
	fmt.Printf(
		"summary backups=%d artifacts=%d chunks=%d lz4_chunks=%d logical_bytes=%d disk_bytes=%d chains_closed=%t range_ok=%t orphans=%d unreferenced_chunks=%d findings=%d\n",
		report.BackupCount, report.ArtifactsVerified, report.ChunksVerified, report.ChunkLZ4Verified,
		report.LogicalBytes, report.OnDiskBytes, report.ParentChainsClosed, report.RangeCoverageOK,
		len(report.OrphanFiles), len(report.UnreferencedChunks), len(report.Findings),
	)
	if report.OK {
		fmt.Println("result ok")
		return 0
	}
	fmt.Printf("result fail findings=%d\n", len(report.Findings))
	return 1
}

func runVerifyPITR(args []string) int {
	fs := flag.NewFlagSet("pitr", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	asJSON := fs.Bool("json", false, "emit machine-readable JSON verification scorecard")
	maxHLCGap := fs.Duration("max-hlc-gap", 0, "optional maximum allowed HLC timestamp gap between consecutive WAL records/segments")
	monotonicTS := fs.Bool("monotonic-timestamps", false, "require monotonically non-decreasing per-record WAL HLC timestamps")
	failOrphans := fs.Bool("fail-on-orphans", false, "treat orphaned temp files and unreferenced blobs as findings")
	rateLimit := fs.Int64("rate-limit-bytes", 0, "optional bytes/sec bandwidth throttle for offline scrub I/O")
	s3Endpoint := fs.String("s3-endpoint", "", "optional S3 endpoint URL override")
	s3Region := fs.String("s3-region", "", "optional S3 region override")
	s3PathStyle := fs.Bool("s3-path-style", false, "force path-style S3 addressing")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"max-hlc-gap":      true,
		"rate-limit-bytes": true,
		"s3-endpoint":      true,
		"s3-region":        true,
	})
	if err := fs.Parse(reordered); err != nil || fs.NArg() != 1 || strings.TrimSpace(fs.Arg(0)) == "" {
		usage()
		return 2
	}
	if *rateLimit < 0 || *maxHLCGap < 0 {
		fmt.Fprintln(os.Stderr, "error: duration and rate-limit flags must be >= 0")
		return 2
	}
	target := strings.TrimSpace(fs.Arg(0))

	// For local filesystem targets, verify the directory exists before opening
	// FileStore so vibedb-verify remains strictly read-only and never creates a
	// missing directory.
	if !strings.HasPrefix(target, "s3://") && !strings.HasPrefix(target, "file://") {
		info, err := os.Stat(target)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error open=%q: %v\n", target, err)
			return 1
		}
		if !info.IsDir() {
			fmt.Fprintf(os.Stderr, "error open=%q: PITR archive path is not a directory\n", target)
			return 1
		}
	}

	cfg, err := pitr.ParseArchiveURI(target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error open=%q: %v\n", target, err)
		return 1
	}
	if ep := strings.TrimSpace(*s3Endpoint); ep != "" {
		cfg.S3Endpoint = ep
	}
	if reg := strings.TrimSpace(*s3Region); reg != "" {
		cfg.S3Region = reg
	}
	if *s3PathStyle {
		cfg.S3UsePathStyle = true
	}
	if cfg.ArchiveDir != "" {
		if info, statErr := os.Stat(cfg.ArchiveDir); statErr != nil || !info.IsDir() {
			fmt.Fprintf(os.Stderr, "error open=%q: %v\n", target, statErr)
			return 1
		}
	}

	store, err := pitr.OpenStore(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error open=%q: %v\n", target, err)
		return 1
	}

	report, err := pitr.ScrubArchive(context.Background(), store, pitr.ScrubOptions{
		MaxHLCGap:                  *maxHLCGap,
		RequireMonotonicTimestamps: *monotonicTS,
		BytesPerSecond:             *rateLimit,
		FailOnOrphans:              *failOrphans,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error pitr=%q: %v\n", target, err)
		return 1
	}

	if *asJSON {
		raw, err := vibejson.Marshal(&report)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error encode json: %v\n", err)
			return 1
		}
		_, _ = os.Stdout.Write(append(raw, '\n'))
		if report.OK {
			return 0
		}
		return 1
	}

	for _, b := range report.Backups {
		fmt.Printf(
			"backup id=%s base_lsn=%d depth=%d parent=%q base=%q artifacts=%d bytes=%d reused_chunks=%d new_chunks=%d saved_bytes=%d\n",
			b.BackupID, b.BaseLSN, b.ChainDepth, b.ParentBackupID, b.BaseBackupID,
			b.ArtifactCount, b.TotalBytes, b.ReusedChunkCount, b.NewChunkCount, b.SavedBytes,
		)
	}
	for _, s := range report.Segments {
		fmt.Printf(
			"segment id=%d key=%q lsn=%d..%d records=%d compression=%s bytes=%d min_ts=%s max_ts=%s sha256=%s\n",
			s.SegmentID, s.Key, s.FirstLSN, s.LastLSN, s.RecordCount, s.Compression, s.SizeBytes,
			formatPITRTime(s.MinTimestamp), formatPITRTime(s.MaxTimestamp), s.SHA256,
		)
	}
	for _, f := range report.Findings {
		fmt.Printf(
			"finding kind=%s backup=%q artifact=%q blob=%q segment=%q lsn=%d detail=%q\n",
			f.Kind, f.BackupID, f.ArtifactPath, f.BlobSHA256, f.SegmentKey, f.LSN, f.Detail,
		)
	}
	fmt.Printf(
		"summary backups=%d segments=%d blobs=%d records=%d lsn_range=%d..%d chain_verified=%t continuous=%t parent_chains_closed=%t orphan_blobs=%d orphan_temps=%d findings=%d\n",
		report.BackupCount, report.SegmentCount, report.BlobsVerified, report.TotalRecords,
		report.EarliestLSN, report.LatestLSN, report.ChainVerified, report.Continuous,
		report.ParentChainsClosed, len(report.OrphanBlobs), len(report.OrphanTempFiles), len(report.Findings),
	)
	if report.OK {
		fmt.Println("result ok")
		return 0
	}
	fmt.Printf("result fail findings=%d\n", len(report.Findings))
	return 1
}

func formatPITRTime(ns int64) string {
	if ns <= 0 {
		return "none"
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}
