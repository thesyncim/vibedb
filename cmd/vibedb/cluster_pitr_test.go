//go:build !norepl

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func TestClusterPITRCLIStatusExportPruneAndTamperDetection(t *testing.T) {
	ctx := context.Background()
	archiveDir := t.TempDir()
	store, err := pitr.NewFileStore(archiveDir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	archiver := pitr.NewArchiver(store)

	t0 := time.Date(2026, 11, 29, 14, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)
	t3 := t0.Add(30 * time.Second)

	// Base backup 0 at LSN 0.
	if _, err := archiver.ArchiveBaseBackup(ctx, "base-000", 0, t0.UnixNano(), []pitr.ArtifactInput{
		{Path: "meta/node.txt", Data: []byte("genesis-v1")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup(0): %v", err)
	}

	enc := pitr.NewSegmentEncoder()
	var prevSHA [32]byte

	// Segment 1 (LSN 1..2 at T1): valid business writes.
	enc.Reset(1, prevSHA, pitr.CompressionLZ4)
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 1, TimestampUnixNano: t1.UnixNano(), Kind: pitr.RecordPut,
		Key: []byte("orders/1001"), Value: []byte("paid:250"),
	}); err != nil {
		t.Fatalf("AppendRecord(1): %v", err)
	}
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 2, TimestampUnixNano: t1.Add(time.Second).UnixNano(), Kind: pitr.RecordPut,
		Key: []byte("orders/1002"), Value: []byte("paid:400"),
	}); err != nil {
		t.Fatalf("AppendRecord(2): %v", err)
	}
	seg1, sum1, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finalize(1): %v", err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatalf("ArchiveWALSegment(1): %v", err)
	}
	prevSHA = sum1

	// Segment 2 (LSN 3..4 at T2): accidental bad write & deletion!
	enc.Reset(2, prevSHA, pitr.CompressionLZ4)
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 3, TimestampUnixNano: t2.UnixNano(), Kind: pitr.RecordPut,
		Key: []byte("orders/1001"), Value: []byte("CORRUPTED-DROP"),
	}); err != nil {
		t.Fatalf("AppendRecord(3): %v", err)
	}
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 4, TimestampUnixNano: t2.Add(time.Second).UnixNano(), Kind: pitr.RecordDelete,
		Key: []byte("orders/1002"),
	}); err != nil {
		t.Fatalf("AppendRecord(4): %v", err)
	}
	seg2, sum2, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finalize(2): %v", err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil {
		t.Fatalf("ArchiveWALSegment(2): %v", err)
	}
	prevSHA = sum2

	// 1. vibedb cluster pitr status --archive <dir> --json
	var stdout, stderr bytes.Buffer
	code := runClusterPITRWithWriters([]string{"status", "--archive", archiveDir, "--json"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("pitr status exit=%d stderr=%s", code, stderr.String())
	}
	var status pitr.ArchiveStatus
	if err := vibejson.Unmarshal(stdout.Bytes(), &status); err != nil {
		t.Fatalf("unmarshal status json: %v (raw=%s)", err, stdout.String())
	}
	if !status.ChainVerified || status.BackupCount != 1 || status.SegmentCount != 2 || status.EarliestLSN != 1 || status.LatestLSN != 4 {
		t.Fatalf("unexpected status: %+v", status)
	}

	// Also verify human-readable status output.
	stdout.Reset()
	stderr.Reset()
	if code := runClusterPITRWithWriters([]string{"status", "--archive", archiveDir}, &stdout, &stderr); code != 0 {
		t.Fatalf("pitr status text exit=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "chain_verified=true continuous=true gaps=0") {
		t.Fatalf("expected chain_verified=true in output, got: %s", stdout.String())
	}

	// 2. vibedb cluster pitr export --archive <dir> --to-timestamp <T1+2s> --out <outDir> --json
	// Exports exactly the T1 records; the T2 records are excluded.
	outDir := filepath.Join(t.TempDir(), "export-t1")
	stdout.Reset()
	stderr.Reset()
	code = runClusterPITRWithWriters([]string{
		"export",
		"--archive", archiveDir,
		"--to-timestamp", t1.Add(2 * time.Second).Format(time.RFC3339Nano),
		"--out", outDir,
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("pitr export exit=%d stderr=%s", code, stderr.String())
	}
	var exportOut pitrExportCLIOutput
	if err := vibejson.Unmarshal(stdout.Bytes(), &exportOut); err != nil {
		t.Fatalf("unmarshal export json: %v", err)
	}
	if exportOut.ExportedThroughLSN != 2 || exportOut.Records != 2 || exportOut.ExportedThroughTimestampUnixNano == 0 {
		t.Fatalf("unexpected export output: %+v", exportOut)
	}
	got := exportedRecords(t, exportOut.RecordsPath)
	if got["orders/1001"] != "paid:250" || got["orders/1002"] != "paid:400" || len(got) != 2 {
		t.Fatalf("T1 export mismatch (T2 record leaked or T1 record missing): %+v", got)
	}

	// The text form names the exported point and says it is not a database.
	stdout.Reset()
	stderr.Reset()
	if code := runClusterPITRWithWriters([]string{"export", "--archive", archiveDir, "--to-lsn", "1", "--out", filepath.Join(t.TempDir(), "export-lsn1")}, &stdout, &stderr); code != 0 {
		t.Fatalf("pitr export text exit=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "exported_through_lsn=1 ") || !strings.Contains(stdout.String(), "not a database") {
		t.Fatalf("export text output: %s", stdout.String())
	}

	// A time target after the last archived record is refused, naming the latest time.
	stdout.Reset()
	stderr.Reset()
	if code := runClusterPITRWithWriters([]string{"export", "--archive", archiveDir, "--to-timestamp", t2.Add(time.Hour).Format(time.RFC3339Nano), "--out", filepath.Join(t.TempDir(), "export-late")}, &stdout, &stderr); code == 0 ||
		!strings.Contains(stderr.String(), "latest recoverable time") {
		t.Fatalf("late time target: code=%d stderr=%s", code, stderr.String())
	}

	// 3. Add base backup at LSN 2 and segment 3 (LSN 5 at T3), then prune --before <RFC3339>.
	if _, err := archiver.ArchiveBaseBackup(ctx, "base-002", 2, t1.Add(5*time.Second).UnixNano(), []pitr.ArtifactInput{
		{Path: "meta/node.txt", Data: []byte("snapshot-lsn-2")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup(2): %v", err)
	}
	enc.Reset(3, prevSHA, pitr.CompressionLZ4)
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 5, TimestampUnixNano: t3.UnixNano(), Kind: pitr.RecordPut,
		Key: []byte("orders/1003"), Value: []byte("paid:900"),
	}); err != nil {
		t.Fatalf("AppendRecord(5): %v", err)
	}
	seg3, _, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finalize(3): %v", err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg3); err != nil {
		t.Fatalf("ArchiveWALSegment(3): %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	code = runClusterPITRWithWriters([]string{
		"prune",
		"--archive", archiveDir,
		"--before", t1.Add(6 * time.Second).Format(time.RFC3339),
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("pitr prune exit=%d stderr=%s", code, stderr.String())
	}
	var pruneOut pitrPruneCLIOutput
	if err := vibejson.Unmarshal(stdout.Bytes(), &pruneOut); err != nil {
		t.Fatalf("unmarshal prune json: %v", err)
	}
	if pruneOut.CutoffLSN != 2 || pruneOut.DeletedBackups != 1 || pruneOut.DeletedSegments != 1 || pruneOut.RetainedBackups != 1 {
		t.Fatalf("unexpected prune output: %+v", pruneOut)
	}

	// Remaining chain MUST still verify cleanly via pitr status!
	stdout.Reset()
	stderr.Reset()
	if code := runClusterPITRWithWriters([]string{"status", "--archive", archiveDir, "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("pitr status after prune exit=%d stderr=%s", code, stderr.String())
	}
	var postPruneStatus pitr.ArchiveStatus
	if err := vibejson.Unmarshal(stdout.Bytes(), &postPruneStatus); err != nil {
		t.Fatalf("unmarshal post-prune status: %v", err)
	}
	if !postPruneStatus.ChainVerified || postPruneStatus.SegmentCount != 2 || postPruneStatus.BackupCount != 1 {
		t.Fatalf("unexpected post-prune status: %+v", postPruneStatus)
	}

	// 4. Tamper with a remaining segment -> BOTH status and restore MUST fail closed!
	tamperKey := postPruneStatus.Segments[0].Key
	tamperPath := filepath.Join(archiveDir, filepath.FromSlash(tamperKey))
	rawSeg, err := os.ReadFile(tamperPath)
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	rawSeg[len(rawSeg)-1] ^= 0xFF
	if err := os.WriteFile(tamperPath, rawSeg, 0o600); err != nil {
		t.Fatalf("write tampered segment: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	if code := runClusterPITRWithWriters([]string{"status", "--archive", archiveDir}, &stdout, &stderr); code == 0 {
		t.Fatalf("expected non-zero exit for tampered archive status, stdout=%s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "corrupted") {
		t.Fatalf("expected corruption error on stderr, got: %s", stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	tamperedOut := filepath.Join(t.TempDir(), "export-tampered")
	if code := runClusterPITRWithWriters([]string{"export", "--archive", archiveDir, "--latest", "--out", tamperedOut}, &stdout, &stderr); code == 0 {
		t.Fatalf("expected non-zero exit for tampered archive export, stdout=%s", stdout.String())
	}
}

func TestClusterPITRCLIUsageErrors(t *testing.T) {
	cases := [][]string{
		{},
		{"unknown"},
		{"status"},
		{"prune", "--archive", "/tmp/x"},
		{"prune", "--archive", "/tmp/x", "--before", "not-a-date"},
		{"export", "--archive", "/tmp/x", "--out", "/tmp/out"},
		{"export", "--archive", "/tmp/x", "--latest", "--to-lsn", "5", "--out", "/tmp/out"},
		{"restore", "--archive", "/tmp/x", "--latest", "--out", "/tmp/out"},
	}
	for _, args := range cases {
		var stdout, stderr bytes.Buffer
		if code := runClusterPITRWithWriters(args, &stdout, &stderr); code != 2 {
			t.Errorf("args=%v: expected exit 2, got %d (stderr=%s)", args, code, stderr.String())
		}
	}
}

type mockCLIS3Server struct {
	mu      sync.Mutex
	bucket  string
	objects map[string][]byte
}

func newMockCLIS3Server(bucket string) *mockCLIS3Server {
	return &mockCLIS3Server{
		bucket:  bucket,
		objects: make(map[string][]byte),
	}
}

func (m *mockCLIS3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	prefix := m.bucket + "/"
	if !strings.HasPrefix(path, prefix) && path != m.bucket {
		http.Error(w, "NoSuchBucket", http.StatusNotFound)
		return
	}
	key := strings.TrimPrefix(path, prefix)
	if path == m.bucket {
		key = ""
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if r.Method == http.MethodGet && key == "" && r.URL.Query().Get("list-type") == "2" {
		pfx := r.URL.Query().Get("prefix")
		var keys []string
		for k := range m.objects {
			if strings.HasPrefix(k, pfx) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		type s3Content struct {
			Key  string `xml:"Key"`
			Size int    `xml:"Size"`
		}
		type listResult struct {
			XMLName     xml.Name    `xml:"ListBucketResult"`
			IsTruncated bool        `xml:"IsTruncated"`
			Contents    []s3Content `xml:"Contents"`
		}
		res := listResult{IsTruncated: false}
		for _, k := range keys {
			res.Contents = append(res.Contents, s3Content{Key: k, Size: len(m.objects[k])})
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(res)
		return
	}

	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		m.objects[key] = body
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		data, ok := m.objects[key]
		if !ok {
			http.Error(w, "NoSuchKey", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	case http.MethodHead:
		data, ok := m.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		delete(m.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "MethodNotAllowed", http.StatusMethodNotAllowed)
	}
}

func TestClusterPITRCLIS3EndToEnd(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(newMockCLIS3Server("pitr-bucket"))
	defer srv.Close()

	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")

	store, err := pitr.NewS3Store(pitr.S3Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "pitr-bucket",
		Prefix:          "cluster-a",
		AccessKeyID:     "test-access-key",
		SecretAccessKey: "test-secret-key",
		UsePathStyle:    true,
	})
	if err != nil {
		t.Fatalf("NewS3Store: %v", err)
	}
	archiver := pitr.NewArchiver(store)
	t0 := time.Date(2026, 11, 29, 15, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)

	if _, err := archiver.ArchiveBaseBackup(ctx, "base-000", 0, t0.UnixNano(), []pitr.ArtifactInput{
		{Path: "meta/s3.txt", Data: []byte("s3-genesis")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup: %v", err)
	}

	enc := pitr.NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, pitr.CompressionLZ4)
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 1, TimestampUnixNano: t1.UnixNano(), Kind: pitr.RecordPut,
		Key: []byte("tenant/a"), Value: []byte("good-t1"),
	}); err != nil {
		t.Fatal(err)
	}
	seg1, sum1, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatal(err)
	}

	enc.Reset(2, sum1, pitr.CompressionLZ4)
	if err := enc.AppendRecord(pitr.WALRecord{
		LSN: 2, TimestampUnixNano: t2.UnixNano(), Kind: pitr.RecordPut,
		Key: []byte("tenant/a"), Value: []byte("bad-t2"),
	}); err != nil {
		t.Fatal(err)
	}
	seg2, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil {
		t.Fatal(err)
	}

	archiveURI := "s3://pitr-bucket/cluster-a"
	var stdout, stderr bytes.Buffer
	code := runClusterPITRWithWriters([]string{
		"status", "--archive", archiveURI, "--s3-endpoint", srv.URL, "--s3-path-style", "--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("s3 status exit=%d stderr=%s", code, stderr.String())
	}
	var status pitr.ArchiveStatus
	if err := vibejson.Unmarshal(stdout.Bytes(), &status); err != nil {
		t.Fatalf("unmarshal s3 status: %v", err)
	}
	if !status.ChainVerified || status.SegmentCount != 2 || status.LatestLSN != 2 {
		t.Fatalf("unexpected s3 status: %+v", status)
	}

	outDir := filepath.Join(t.TempDir(), "s3-export-t1")
	stdout.Reset()
	stderr.Reset()
	code = runClusterPITRWithWriters([]string{
		"export",
		"--archive", archiveURI,
		"--s3-endpoint", srv.URL,
		"--s3-path-style",
		"--to-timestamp", t1.Add(time.Second).Format(time.RFC3339),
		"--out", outDir,
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("s3 export exit=%d stderr=%s", code, stderr.String())
	}
	var exportOut pitrExportCLIOutput
	if err := vibejson.Unmarshal(stdout.Bytes(), &exportOut); err != nil {
		t.Fatalf("unmarshal s3 export: %v", err)
	}
	if exportOut.ExportedThroughLSN != 1 || exportOut.Records != 1 {
		t.Fatalf("unexpected s3 export output: %+v", exportOut)
	}
	if got := exportedRecords(t, exportOut.RecordsPath); len(got) != 1 || !containsValue(got, "good-t1") {
		t.Fatalf("expected good-t1 only in S3 export, got %+v", got)
	}
}

func exportedRecords(t *testing.T, path string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read exported records: %v", err)
	}
	got := make(map[string]string)
	if _, _, err := pitr.NewSegmentDecoder().Decode(raw, func(rec pitr.WALRecord) error {
		got[string(rec.Key)] = string(rec.Value)
		return nil
	}); err != nil {
		t.Fatalf("decode exported records: %v", err)
	}
	return got
}

func containsValue(m map[string]string, want string) bool {
	for _, v := range m {
		if v == want {
			return true
		}
	}
	return false
}

func pitrCLITestMutationCommand(t *testing.T, seq uint64, muts ...replication.Mutation) []byte {
	t.Helper()
	cmd := replication.Command{
		Kind:                   replication.CommandMutationBatch,
		ClusterID:              replication.ID128{1},
		ClusterIncarnation:     replication.ID128{2},
		TopologyRecoveryEpoch:  1,
		GroupID:                replication.ID128{3},
		ShardIncarnation:       replication.ID128{4},
		ReplicaSetVersion:      1,
		Distribution:           "users",
		Shard:                  "s0",
		AllocationGeneration:   1,
		OwnershipEpoch:         1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		SchemaGeneration:       1,
		ClientID:               replication.ID128{0xcc},
		ClientEpoch:            1,
		ClientSequence:         seq,
		Tenant:                 []byte("tenant-cli"),
		Fingerprint:            sha256.Sum256([]byte{byte(seq), 0x77}),
		Batches:                []replication.RelationMutationBatch{{Relation: 1, Mutations: muts}},
	}
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	return raw
}

func TestClusterPITRRestoreCLI(t *testing.T) {
	ctx := context.Background()
	archiveDir := t.TempDir()
	store, err := pitr.NewFileStore(archiveDir)
	if err != nil {
		t.Fatal(err)
	}
	archiver := pitr.NewArchiver(store)
	t0 := time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)

	enc := pitr.NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, pitr.DefaultCompression)
	entries := []struct {
		lsn   uint64
		index uint64
		ts    time.Time
		data  []byte
	}{
		{
			lsn: 1, index: 2, ts: t0.Add(1 * time.Second),
			data: pitrCLITestMutationCommand(t, 1,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("k1"), Value: []byte(`{"v":1}`)}),
		},
		{
			lsn: 2, index: 3, ts: t0.Add(2 * time.Second),
			data: pitrCLITestMutationCommand(t, 2,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("k2"), Value: []byte(`{"v":2}`)}),
		},
		{
			// Accidental drop at index 4 that PITR restore must stop before!
			lsn: 3, index: 4, ts: t0.Add(3 * time.Second),
			data: pitrCLITestMutationCommand(t, 3,
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("k1")},
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("k2")}),
		},
	}
	for _, e := range entries {
		if err := enc.AppendRecord(pitr.WALRecord{
			LSN:               e.lsn,
			TimestampUnixNano: e.ts.UnixNano(),
			Kind:              pitr.RecordPut,
			Key:               pitr.EntryKey("shard-0", e.index),
			Value:             e.data,
		}); err != nil {
			t.Fatal(err)
		}
	}
	segRaw, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, segRaw); err != nil {
		t.Fatal(err)
	}

	// 1. Restore via --archive-dir / --output-dir / --group-id / --until-index=3 --json.
	outByIndex := filepath.Join(t.TempDir(), "restore-index")
	var stdout, stderr bytes.Buffer
	code := runClusterPITRWithWriters([]string{
		"restore",
		"--archive-dir", archiveDir,
		"--output-dir", outByIndex,
		"--group-id", "shard-0",
		"--until-index", "3",
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("restore --until-index exit=%d stderr=%s", code, stderr.String())
	}
	var out pitrRestoreCLIOutput
	if err := vibejson.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal restore output: %v (raw=%s)", err, stdout.String())
	}
	if out.Group != "shard-0" || out.AppliedCount != 2 || out.FirstIndex != 2 || out.FinalIndex != 3 || out.RestoredKeys != 2 {
		t.Fatalf("unexpected restore output: %+v", out)
	}
	// Open the restored durable database and verify k1 and k2 survived (index 4 drop was excluded)!
	dbFile, err := os.OpenFile(out.RestoredDBPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dbFile.Close() }()
	col, err := durable.Open(dbFile, pitr.RestoredDBOptions())
	if err != nil {
		t.Fatalf("open restored db: %v", err)
	}
	defer func() { _ = col.Close() }()
	if got, found, err := col.AppendRaw(nil, []byte("k1")); err != nil || !found || string(got) != `{"v":1}` {
		t.Fatalf("restored k1 = (%q, %v, %v)", got, found, err)
	}
	if got, found, err := col.AppendRaw(nil, []byte("k2")); err != nil || !found || string(got) != `{"v":2}` {
		t.Fatalf("restored k2 = (%q, %v, %v)", got, found, err)
	}

	// 2. Restore via --target-dir alias and --until-time stopping before the index 4 drop.
	outByTime := filepath.Join(t.TempDir(), "restore-time")
	stdout.Reset()
	stderr.Reset()
	code = runClusterPITRWithWriters([]string{
		"restore",
		"--archive-dir", archiveDir,
		"--target-dir", outByTime,
		"--group-id", "shard-0",
		"--until-time", t0.Add(2 * time.Second).Format(time.RFC3339),
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("restore --until-time exit=%d stderr=%s", code, stderr.String())
	}
	var outTime pitrRestoreCLIOutput
	if err := vibejson.Unmarshal(stdout.Bytes(), &outTime); err != nil {
		t.Fatalf("unmarshal restore time output: %v", err)
	}
	if outTime.AppliedCount != 2 || outTime.FinalIndex != 3 || outTime.RestoredKeys != 2 {
		t.Fatalf("unexpected time restore output: %+v", outTime)
	}

	// 3. Reject archive with an unbridged gap when restore is unbounded.
	gapArchive := t.TempDir()
	gapStore, err := pitr.NewFileStore(gapArchive)
	if err != nil {
		t.Fatal(err)
	}
	gapArchiver := pitr.NewArchiver(gapStore)
	gapEnc := pitr.NewSegmentEncoder()
	gapEnc.Reset(1, [32]byte{}, pitr.DefaultCompression)
	_ = gapEnc.AppendRecord(pitr.WALRecord{LSN: 1, TimestampUnixNano: t0.Add(1 * time.Second).UnixNano(), Kind: pitr.RecordPut, Key: pitr.EntryKey("shard-0", 2), Value: entries[0].data})
	_ = gapEnc.AppendRecord(pitr.WALRecord{LSN: 2, TimestampUnixNano: t0.Add(2 * time.Second).UnixNano(), Kind: pitr.RecordGap, Key: pitr.GapKey("shard-0"), Value: pitr.EncodeGap(3, 4)})
	_ = gapEnc.AppendRecord(pitr.WALRecord{LSN: 3, TimestampUnixNano: t0.Add(3 * time.Second).UnixNano(), Kind: pitr.RecordPut, Key: pitr.EntryKey("shard-0", 5), Value: entries[1].data})
	gapSeg, _, err := gapEnc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := gapArchiver.ArchiveWALSegment(ctx, gapSeg); err != nil {
		t.Fatal(err)
	}

	gapOut := filepath.Join(t.TempDir(), "restore-gap")
	stdout.Reset()
	stderr.Reset()
	code = runClusterPITRWithWriters([]string{
		"restore",
		"--archive-dir", gapArchive,
		"--output-dir", gapOut,
		"--group-id", "shard-0",
	}, &stdout, &stderr)
	if code == 0 || !strings.Contains(stderr.String(), "not continuous") {
		t.Fatalf("expected gap rejection, got code=%d stderr=%s", code, stderr.String())
	}
	if _, statErr := os.Stat(filepath.Join(gapOut, "restore_manifest.vibejson")); !os.IsNotExist(statErr) {
		t.Fatalf("gap failure must not write restore_manifest.vibejson: statErr=%v", statErr)
	}
}
