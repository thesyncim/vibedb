package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibejson"
)

func runClusterPITR(args []string) int {
	return runClusterPITRWithWriters(args, os.Stdout, os.Stderr)
}

func runClusterPITRWithWriters(args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 {
		return usageError(stderr, "cluster pitr", "missing pitr action")
	}
	switch args[0] {
	case "status":
		return runClusterPITRStatus(args[1:], stdout, stderr)
	case "prune":
		return runClusterPITRPrune(args[1:], stdout, stderr)
	case "export":
		return runClusterPITRExport(args[1:], stdout, stderr)
	case "restore":
		return runClusterPITRRestore(args[1:], stdout, stderr)
	default:
		return usageError(stderr, "cluster pitr", "unknown pitr action %q", args[0])
	}
}

func clusterPITRUsage(w io.Writer) {
	fmt.Fprintln(w, "usage:")
	fmt.Fprintln(w, "  vibedb cluster pitr status --archive <path|s3://...> [--json] [--s3-endpoint <url>] [--s3-region <region>] [--s3-path-style]")
	fmt.Fprintln(w, "  vibedb cluster pitr prune --archive <path|s3://...> --before <RFC3339|LSN> [--json] [--s3-endpoint <url>] [--s3-region <region>] [--s3-path-style]")
	fmt.Fprintln(w, "  vibedb cluster pitr export --archive <path|s3://...> (--to-timestamp <RFC3339> | --to-lsn <n> | --latest) --out <dir> [--json] [--s3-endpoint <url>] [--s3-region <region>] [--s3-path-style]")
	fmt.Fprintln(w, "  vibedb cluster pitr restore --archive-dir <path|s3://...> --output-dir <dir> [--group-id <group>] [--until-index <n>] [--until-time <RFC3339>] [--json] [--s3-endpoint <url>] [--s3-region <region>] [--s3-path-style]")
	fmt.Fprintln(w, "export writes verified archived Raft log entries to a directory; restore validates continuity and replays committed entries up to the requested point in time.")
}

type pitrCLIStoreFlags struct {
	archive     *string
	s3Endpoint  *string
	s3Region    *string
	s3PathStyle *bool
}

func registerPITRCLIStoreFlags(fs *flag.FlagSet) *pitrCLIStoreFlags {
	return &pitrCLIStoreFlags{
		archive:     fs.String("archive", "", "PITR archive location (local path, file://..., or s3://bucket[/prefix])"),
		s3Endpoint:  fs.String("s3-endpoint", "", "optional S3 endpoint URL override"),
		s3Region:    fs.String("s3-region", "", "optional S3 region override"),
		s3PathStyle: fs.Bool("s3-path-style", false, "force path-style S3 addressing"),
	}
}

func (f *pitrCLIStoreFlags) openStore() (pitr.ObjectStore, error) {
	cfg, err := pitr.ParseArchiveURI(*f.archive)
	if err != nil {
		return nil, err
	}
	if ep := strings.TrimSpace(*f.s3Endpoint); ep != "" {
		cfg.S3Endpoint = ep
	}
	if reg := strings.TrimSpace(*f.s3Region); reg != "" {
		cfg.S3Region = reg
	}
	if *f.s3PathStyle {
		cfg.S3UsePathStyle = true
	}
	return pitr.OpenStore(cfg)
}

func runClusterPITRStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cluster pitr status", flag.ContinueOnError)
	storeFlags := registerPITRCLIStoreFlags(fs)
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	if !parseCommandFlags(stderr, fs, "cluster pitr status", args) {
		return 2
	}
	if strings.TrimSpace(*storeFlags.archive) == "" {
		return usageError(stderr, "cluster pitr status", "--archive is required")
	}

	store, err := storeFlags.openStore()
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr status: open archive: %v\n", err)
		return 1
	}

	status, err := pitr.InspectArchive(context.Background(), store)
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr status: verify archive: %v\n", err)
		return 1
	}

	if *asJSON {
		raw, err := vibejson.Marshal(&status)
		if err != nil {
			fmt.Fprintf(stderr, "cluster pitr status: encode json: %v\n", err)
			return 1
		}
		_, _ = stdout.Write(append(raw, '\n'))
		return 0
	}

	fmt.Fprintf(stdout, "chain_verified=%t continuous=%t gaps=%d backups=%d segments=%d total_records=%d total_bytes=%d lsn_range=%d..%d\n",
		status.ChainVerified, status.Continuous, len(status.Gaps), status.BackupCount, status.SegmentCount, status.TotalRecords,
		status.TotalArchiveBytes, status.EarliestLSN, status.LatestLSN)
	for _, owner := range status.Owners {
		fmt.Fprintf(stdout, "owner identity=%s\n", owner)
	}
	for _, g := range status.Groups {
		fmt.Fprintf(stdout, "group name=%s raft_index_range=%d..%d entries=%d\n", g.Group, g.FirstIndex, g.LastIndex, g.Entries)
	}
	for _, g := range status.Gaps {
		fmt.Fprintf(stdout, "gap group=%s missing_raft_indexes=%d..%d lsn=%d recorded=%t timestamp=%s\n",
			g.Group, g.FromIndex, g.ToIndex, g.LSN, g.Recorded, formatUnixNanoRFC3339(g.TimestampUnixNano))
	}
	if status.EarliestTimestamp > 0 || status.LatestTimestamp > 0 {
		fmt.Fprintf(stdout, "timestamp_range=%s..%s\n",
			formatUnixNanoRFC3339(status.EarliestTimestamp),
			formatUnixNanoRFC3339(status.LatestTimestamp))
	}
	for _, b := range status.Backups {
		fmt.Fprintf(stdout, "backup id=%s base_lsn=%d timestamp=%s artifacts=%d bytes=%d\n",
			b.BackupID, b.BaseLSN, formatUnixNanoRFC3339(b.TimestampUnixNano), b.ArtifactCount, b.TotalBytes)
	}
	for _, s := range status.Segments {
		fmt.Fprintf(stdout, "segment id=%d lsn=%d..%d records=%d compression=%s bytes=%d uncompressed=%d min_ts=%s max_ts=%s sha256=%s\n",
			s.SegmentID, s.FirstLSN, s.LastLSN, s.RecordCount, s.Compression, s.SizeBytes,
			s.UncompressedBytes, formatUnixNanoRFC3339(s.MinTimestamp), formatUnixNanoRFC3339(s.MaxTimestamp), s.SHA256)
	}
	return 0
}

type pitrPruneCLIOutput struct {
	CutoffLSN       uint64 `json:"cutoff_lsn"`
	DeletedBackups  int    `json:"deleted_backups"`
	DeletedBlobs    int    `json:"deleted_blobs"`
	DeletedSegments int    `json:"deleted_segments"`
	RetainedBackups int    `json:"retained_backups"`
}

func runClusterPITRPrune(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cluster pitr prune", flag.ContinueOnError)
	storeFlags := registerPITRCLIStoreFlags(fs)
	before := fs.String("before", "", "cutoff RFC3339 timestamp or numeric LSN")
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	if !parseCommandFlags(stderr, fs, "cluster pitr prune", args) {
		return 2
	}
	if strings.TrimSpace(*storeFlags.archive) == "" || strings.TrimSpace(*before) == "" {
		return usageError(stderr, "cluster pitr prune", "--archive and --before are required")
	}

	store, err := storeFlags.openStore()
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr prune: open archive: %v\n", err)
		return 1
	}

	rawBefore := strings.TrimSpace(*before)
	var (
		res       pitr.PruneResult
		cutoffLSN uint64
	)
	if lsn, parseErr := strconv.ParseUint(rawBefore, 10, 64); parseErr == nil {
		cutoffLSN = lsn
		res, err = pitr.PruneBefore(context.Background(), store, lsn)
	} else {
		ts, tsErr := parseRFC3339Timestamp(rawBefore)
		if tsErr != nil {
			return usageError(stderr, "cluster pitr prune", "invalid --before %q (expected RFC3339 timestamp or uint64 LSN)", rawBefore)
		}
		res, cutoffLSN, err = pitr.PruneBeforeTime(context.Background(), store, ts.UnixNano())
	}
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr prune: %v\n", err)
		return 1
	}

	out := pitrPruneCLIOutput{
		CutoffLSN:       cutoffLSN,
		DeletedBackups:  res.DeletedBackups,
		DeletedBlobs:    res.DeletedBlobs,
		DeletedSegments: res.DeletedSegments,
		RetainedBackups: res.RetainedBackups,
	}
	if *asJSON {
		raw, err := vibejson.Marshal(&out)
		if err != nil {
			fmt.Fprintf(stderr, "cluster pitr prune: encode json: %v\n", err)
			return 1
		}
		_, _ = stdout.Write(append(raw, '\n'))
		return 0
	}

	fmt.Fprintf(stdout, "cutoff_lsn=%d deleted_backups=%d deleted_blobs=%d deleted_segments=%d retained_backups=%d\n",
		out.CutoffLSN, out.DeletedBackups, out.DeletedBlobs, out.DeletedSegments, out.RetainedBackups)
	return 0
}

type pitrExportCLIOutput struct {
	BackupID                         string `json:"backup_id"`
	BaseLSN                          uint64 `json:"base_lsn"`
	ExportedThroughLSN               uint64 `json:"exported_through_lsn"`
	ExportedThroughTimestampUnixNano int64  `json:"exported_through_timestamp_unix_nano"`
	Segments                         int    `json:"segments"`
	Records                          int64  `json:"records"`
	ManifestPath                     string `json:"manifest_path"`
	RecordsPath                      string `json:"records_path,omitempty"`
}

func runClusterPITRExport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cluster pitr export", flag.ContinueOnError)
	storeFlags := registerPITRCLIStoreFlags(fs)
	toTimestamp := fs.String("to-timestamp", "", "export records archived at or before this RFC3339 time")
	toLSN := fs.String("to-lsn", "", "export records up to this archive LSN (uint64)")
	latest := fs.Bool("latest", false, "export every archived record")
	outDir := fs.String("out", "", "output directory for the exported records")
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	if !parseCommandFlags(stderr, fs, "cluster pitr export", args) {
		return 2
	}
	if strings.TrimSpace(*storeFlags.archive) == "" || strings.TrimSpace(*outDir) == "" {
		return usageError(stderr, "cluster pitr export", "--archive and --out are required")
	}

	targetModes := 0
	if strings.TrimSpace(*toTimestamp) != "" {
		targetModes++
	}
	if strings.TrimSpace(*toLSN) != "" {
		targetModes++
	}
	if *latest {
		targetModes++
	}
	if targetModes != 1 {
		return usageError(stderr, "cluster pitr export", "specify exactly one of --to-timestamp, --to-lsn, or --latest")
	}

	var target pitr.RecoveryTarget
	switch {
	case *latest:
		target = pitr.TargetLatest()
	case strings.TrimSpace(*toLSN) != "":
		lsn, err := strconv.ParseUint(strings.TrimSpace(*toLSN), 10, 64)
		if err != nil {
			return usageError(stderr, "cluster pitr export", "invalid --to-lsn %q: %v", *toLSN, err)
		}
		target = pitr.TargetLSN(lsn)
	default:
		ts, err := parseRFC3339Timestamp(strings.TrimSpace(*toTimestamp))
		if err != nil {
			return usageError(stderr, "cluster pitr export", "invalid --to-timestamp %q: %v", *toTimestamp, err)
		}
		target = pitr.TargetTime(ts.UnixNano())
	}

	store, err := storeFlags.openStore()
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr export: open archive: %v\n", err)
		return 1
	}

	res, err := pitr.ExportToDir(context.Background(), store, target, strings.TrimSpace(*outDir))
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr export: %v\n", err)
		return 1
	}

	out := pitrExportCLIOutput{
		BackupID:                         res.Recovery.BackupID,
		BaseLSN:                          res.Recovery.BaseLSN,
		ExportedThroughLSN:               res.Recovery.RecoveredLSN,
		ExportedThroughTimestampUnixNano: res.Recovery.RecoveredTimestampUnixNano,
		Segments:                         res.Recovery.SegmentsReplayed,
		Records:                          res.Recovery.RecordsReplayed,
		ManifestPath:                     res.ManifestPath,
		RecordsPath:                      res.RecordsPath,
	}
	if *asJSON {
		raw, err := vibejson.Marshal(&out)
		if err != nil {
			fmt.Fprintf(stderr, "cluster pitr export: encode json: %v\n", err)
			return 1
		}
		_, _ = stdout.Write(append(raw, '\n'))
		return 0
	}

	fmt.Fprintf(stdout, "exported_through_lsn=%d exported_through_time=%s records=%d base_id=%s base_lsn=%d manifest=%s\n",
		out.ExportedThroughLSN, formatUnixNanoRFC3339(out.ExportedThroughTimestampUnixNano), out.Records,
		out.BackupID, out.BaseLSN, out.ManifestPath)
	fmt.Fprintln(stdout, "note: this is an export of archived Raft log entries; it is not a database and cannot be restored into one")
	return 0
}

type pitrRestoreCLIOutput struct {
	Group                  string `json:"group"`
	BackupID               string `json:"backup_id,omitempty"`
	BaseLSN                uint64 `json:"base_lsn,omitempty"`
	AppliedCount           uint64 `json:"applied_count"`
	FirstIndex             uint64 `json:"first_index"`
	FinalIndex             uint64 `json:"final_index"`
	FinalLSN               uint64 `json:"final_lsn"`
	FinalTimestampUnixNano int64  `json:"final_timestamp_unix_nano"`
	RestoredKeys           uint64 `json:"restored_keys"`
	StoppedBeforeGap       bool   `json:"stopped_before_gap,omitempty"`
	OutputDir              string `json:"output_dir"`
	ManifestPath           string `json:"manifest_path"`
	RestoredDBPath         string `json:"restored_db_path"`
	ReplayedSegmentPath    string `json:"replayed_segment_path,omitempty"`
}

func runClusterPITRRestore(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cluster pitr restore", flag.ContinueOnError)
	storeFlags := registerPITRCLIStoreFlags(fs)
	archiveDir := fs.String("archive-dir", "", "PITR archive location (alias for --archive)")
	targetDir := fs.String("target-dir", "", "output directory for restored state (alias for --output-dir)")
	outputDir := fs.String("output-dir", "", "output directory for restored state")
	groupID := fs.String("group-id", "", "Raft group name/ID to replay (required when archive contains multiple groups)")
	untilIndexStr := fs.String("until-index", "", "replay committed entries up to and including this Raft index (uint64)")
	untilTimeStr := fs.String("until-time", "", "replay committed entries at or before this RFC3339 timestamp")
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")
	if !parseCommandFlags(stderr, fs, "cluster pitr restore", args) {
		return 2
	}

	archiveURI := strings.TrimSpace(*storeFlags.archive)
	if alt := strings.TrimSpace(*archiveDir); alt != "" {
		if archiveURI != "" && archiveURI != alt {
			return usageError(stderr, "cluster pitr restore", "--archive and --archive-dir disagree")
		}
		archiveURI = alt
	}
	outDir := strings.TrimSpace(*outputDir)
	if alt := strings.TrimSpace(*targetDir); alt != "" {
		if outDir != "" && outDir != alt {
			return usageError(stderr, "cluster pitr restore", "--output-dir and --target-dir disagree")
		}
		outDir = alt
	}
	if archiveURI == "" || outDir == "" {
		return usageError(stderr, "cluster pitr restore", "--archive-dir and --output-dir are required")
	}
	*storeFlags.archive = archiveURI

	var untilIndex uint64
	if raw := strings.TrimSpace(*untilIndexStr); raw != "" {
		parsed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || parsed == 0 {
			return usageError(stderr, "cluster pitr restore", "invalid --until-index %q: expected positive uint64", raw)
		}
		untilIndex = parsed
	}
	var untilTime int64
	if raw := strings.TrimSpace(*untilTimeStr); raw != "" {
		ts, err := parseRFC3339Timestamp(raw)
		if err != nil {
			return usageError(stderr, "cluster pitr restore", "invalid --until-time %q: %v", raw, err)
		}
		untilTime = ts.UnixNano()
	}

	store, err := storeFlags.openStore()
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr restore: open archive: %v\n", err)
		return 1
	}

	res, err := pitr.RestoreToPointInTime(context.Background(), store, pitr.RestoreOptions{
		Group:             strings.TrimSpace(*groupID),
		UntilIndex:        untilIndex,
		UntilTimeUnixNano: untilTime,
		OutputDir:         outDir,
	})
	if err != nil {
		fmt.Fprintf(stderr, "cluster pitr restore: %v\n", err)
		return 1
	}

	out := pitrRestoreCLIOutput{
		Group:                  res.Replay.Group,
		BackupID:               res.Replay.BackupID,
		BaseLSN:                res.Replay.BaseLSN,
		AppliedCount:           res.Replay.AppliedCount,
		FirstIndex:             res.Replay.FirstIndex,
		FinalIndex:             res.Replay.FinalIndex,
		FinalLSN:               res.Replay.FinalLSN,
		FinalTimestampUnixNano: res.Replay.FinalTimestampUnixNano,
		RestoredKeys:           res.RestoredKeys,
		StoppedBeforeGap:       res.Replay.StoppedBeforeGap,
		OutputDir:              res.OutputDir,
		ManifestPath:           res.ManifestPath,
		RestoredDBPath:         res.RestoredDBPath,
		ReplayedSegmentPath:    res.ReplayedSegmentPath,
	}
	if *asJSON {
		raw, err := vibejson.Marshal(&out)
		if err != nil {
			fmt.Fprintf(stderr, "cluster pitr restore: encode json: %v\n", err)
			return 1
		}
		_, _ = stdout.Write(append(raw, '\n'))
		return 0
	}

	fmt.Fprintf(stdout, "group=%s applied_count=%d final_index=%d final_lsn=%d final_time=%s restored_keys=%d db=%s manifest=%s\n",
		out.Group, out.AppliedCount, out.FinalIndex, out.FinalLSN,
		formatUnixNanoRFC3339(out.FinalTimestampUnixNano), out.RestoredKeys, out.RestoredDBPath, out.ManifestPath)
	return 0
}

func parseRFC3339Timestamp(raw string) (time.Time, error) {
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts.UTC(), nil
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, err
	}
	return ts.UTC(), nil
}

func formatUnixNanoRFC3339(ns int64) string {
	if ns == 0 {
		return "none"
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}
