package gatewayruntime

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	vibejson "github.com/thesyncim/vibejson"
)

var testBackupLimits = clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 16 << 20}

type publishedTestBackup struct {
	certificate clusterbackup.Certificate
	artifact    []byte
}

// publishTestBackup publishes one single-group backup whose artifact is
// opaque bytes; the repository authenticates only size and hash.
func publishTestBackup(t *testing.T, repository *clusterbackup.BackupRepository, seed byte) publishedTestBackup {
	t.Helper()
	artifact := bytes.Repeat([]byte{seed}, 64<<10)
	var id [16]byte
	for i := range id {
		id[i] = seed
	}
	group := raftmember.GroupKey{ClusterID: id, ClusterIncarnation: id, TopologyRecoveryEpoch: 1, ShardIncarnation: id, GroupID: id}
	cut := clusterbackup.GroupCut{Group: group, SourceMember: 1, OwnershipEpoch: 1, OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, SchemaGeneration: 1, ReplicaSetVersion: 1,
		SnapshotIndex: 9, SnapshotTerm: 2, Lineage: sha256.Sum256([]byte{seed, 1}),
		RelationManifestDigest: sha256.Sum256([]byte{seed, 2}), ArtifactHash: sha256.Sum256(artifact),
		ArtifactBytes: uint64(len(artifact)), ArtifactManifestDigest: sha256.Sum256([]byte{seed, 3})}
	certificate, err := clusterbackup.Certify(sha256.Sum256([]byte{seed, 4}), clusterbackup.CatalogCut{Generation: 3,
		Digest: sha256.Sum256([]byte{seed, 5}), PolicyGeneration: 1, Groups: []raftmember.GroupKey{group}},
		[]clusterbackup.GroupCut{cut})
	if err != nil {
		t.Fatal(err)
	}
	if err = repository.Publish(certificate, clusterbackup.ArtifactInput{Reader: bytes.NewReader(artifact)}); err != nil {
		t.Fatal(err)
	}
	return publishedTestBackup{certificate: certificate, artifact: artifact}
}

func testBackupRuntime(t *testing.T, repository *clusterbackup.BackupRepository, capabilities serviceauthz.Capability) *gatewayBackupOperatorRuntime {
	t.Helper()
	principal := serviceauthz.Authority{Node: rafttransport.NodeID{7}, Generation: 3}
	policy, err := serviceauthz.NewPolicy(3, []serviceauthz.Entry{{Node: principal.Node, Capabilities: capabilities}})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	return &gatewayBackupOperatorRuntime{gate: gate, principal: principal, repository: repository}
}

func serveBackupLine(t *testing.T, runtime gatewayBackupOperator, line string) string {
	t.Helper()
	raw := []byte(line)
	if classifyServeEnvelope(raw) != serveBackup || validateGatewayBackupEnvelope(raw) != nil {
		t.Fatalf("canonical envelope rejected: %s", line)
	}
	var request serveRequest
	var wire gatewayBackupWireRequest
	if err := gatewayBackupRequestDecoder.Decode(raw, &wire); err != nil {
		t.Fatal(err)
	}
	request = wire.request
	if serveRequestCapability(&request) != serviceauthz.CapabilityBackup {
		t.Fatalf("%s is not gated by the backup capability", request.Op)
	}
	var output bytes.Buffer
	if err := writeServeResponse(vibejson.NewWriter(&output), executeGatewayBackup(t.Context(), runtime, request)); err != nil {
		t.Fatal(err)
	}
	return output.String()
}

// TestGatewayBackupListAndReleaseAreGatedCrashSafeAndRestoreSafe drives the
// served backup_list and backup_release operations over a real repository. A
// release while a restore is reading is safe: an artifact view opened before
// the release keeps its exact bytes, and a restore staging root is its own
// verified copy that release never touches.
func TestGatewayBackupListAndReleaseAreGatedCrashSafeAndRestoreSafe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repository")
	repository, err := clusterbackup.OpenBackupRepository(path, testBackupLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	first, second := publishTestBackup(t, repository, 0x11), publishTestBackup(t, repository, 0x22)
	runtime := testBackupRuntime(t, repository, serviceauthz.CapabilityBackup)
	firstID := hex.EncodeToString(first.certificate.Operation[:])

	listed := serveBackupLine(t, runtime, `{"op":"backup_list"}`)
	for _, backup := range []publishedTestBackup{first, second} {
		want := `{"backup_id":"` + hex.EncodeToString(backup.certificate.Operation[:]) +
			`","backup_proof":"` + hex.EncodeToString(backup.certificate.Digest[:]) +
			`","catalog_generation":3,"groups":1,"bytes":`
		if !strings.Contains(listed, want) {
			t.Fatalf("list %q lacks %q", listed, want)
		}
	}

	// A restore is mid-read from the repository and has a verified staging copy.
	group := first.certificate.Groups[0].Group
	view, err := repository.OpenBackupArtifact(t.Context(), first.certificate.Operation, group)
	if err != nil {
		t.Fatal(err)
	}
	prefix := make([]byte, len(first.artifact)/2)
	if _, err = io.ReadFull(view, prefix); err != nil {
		t.Fatal(err)
	}
	cut := first.certificate.Groups[0]
	permit, err := clusterbackup.AdmitRestore(first.certificate, []clusterbackup.ArtifactEvidence{{Group: cut.Group,
		SnapshotIndex: cut.SnapshotIndex, SnapshotTerm: cut.SnapshotTerm, Lineage: cut.Lineage,
		RelationManifestDigest: cut.RelationManifestDigest, ArtifactHash: cut.ArtifactHash,
		ArtifactBytes: cut.ArtifactBytes, ArtifactManifestDigest: cut.ArtifactManifestDigest}},
		sha256.Sum256([]byte("restore")), [16]byte{0x99}, [16]byte{0x98})
	if err != nil {
		t.Fatal(err)
	}
	staging, err := clusterbackup.BuildRestoreStagingRoot(t.Context(), filepath.Join(t.TempDir(), "staging"),
		testBackupLimits, first.certificate, permit, repository)
	if err != nil {
		t.Fatal(err)
	}
	defer staging.Close()

	released := serveBackupLine(t, runtime, `{"op":"backup_release","backup_id":"`+firstID+`"}`)
	if !strings.Contains(released, `"backup_released":true`) ||
		!strings.Contains(released, `"backup_proof":"`+hex.EncodeToString(first.certificate.Digest[:])+`"`) {
		t.Fatalf("release response %q", released)
	}
	rest, err := io.ReadAll(view)
	if err != nil || !bytes.Equal(append(prefix, rest...), first.artifact) || view.Close() != nil {
		t.Fatalf("in-flight restore read was torn by release: err=%v", err)
	}
	staged, err := staging.Repository.OpenArtifact(first.certificate.Digest, 0)
	if err != nil {
		t.Fatal(err)
	}
	if raw, err := io.ReadAll(staged); err != nil || !bytes.Equal(raw, first.artifact) || staged.Close() != nil {
		t.Fatalf("staged restore copy changed after release: %v", err)
	}

	listed = serveBackupLine(t, runtime, `{"op":"backup_list"}`)
	if strings.Contains(listed, firstID) || !strings.Contains(listed, hex.EncodeToString(second.certificate.Operation[:])) {
		t.Fatalf("list after release %q", listed)
	}
	if again := serveBackupLine(t, runtime, `{"op":"backup_release","backup_id":"`+firstID+`"}`); !strings.Contains(again, clusterbackup.ErrNotFound.Error()) {
		t.Fatalf("second release %q", again)
	}
	if _, err = repository.Certificate(first.certificate.Digest); !errors.Is(err, clusterbackup.ErrNotFound) {
		t.Fatalf("released certificate still served: %v", err)
	}

	// The release is durable across reopen; the other backup is intact.
	if err = repository.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := clusterbackup.OpenBackupRepository(path, testBackupLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if summaries, err := reopened.List(); err != nil || len(summaries) != 1 || summaries[0].Certificate != second.certificate.Digest {
		t.Fatalf("reopened list=%+v err=%v", summaries, err)
	}

	// Authority: a principal without the backup capability can neither list nor release.
	denied := testBackupRuntime(t, reopened, serviceauthz.CapabilityTopology)
	for _, line := range []string{`{"op":"backup_list"}`, `{"op":"backup_release","backup_id":"` + hex.EncodeToString(second.certificate.Operation[:]) + `"}`} {
		if got := serveBackupLine(t, denied, line); !strings.Contains(got, errGatewayBackupOperator.Error()) {
			t.Fatalf("unauthorized %s served: %q", line, got)
		}
	}
	for _, invalid := range []string{
		`{"op":"backup_list","backup_id":"` + firstID + `"}`,
		`{"op":"backup_release"}`,
		`{"op":"backup_release","backup_id":"` + strings.ToUpper(firstID) + `"}`,
	} {
		if validateGatewayBackupEnvelope([]byte(invalid)) == nil {
			t.Fatalf("invalid envelope accepted: %s", invalid)
		}
	}
}

// TestBackupRepositoryCommandListsAndReleasesOffline drives the shipped
// vibedb-gateway backup-repository command. The repository writer lock makes
// it refuse while another owner (a serving gateway) holds the repository.
func TestBackupRepositoryCommandListsAndReleasesOffline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repository")
	repository, err := clusterbackup.OpenBackupRepository(path, testBackupLimits)
	if err != nil {
		t.Fatal(err)
	}
	first, second := publishTestBackup(t, repository, 0x31), publishTestBackup(t, repository, 0x32)
	limits := []string{"-max-backups", "4", "-max-artifacts", "8", "-max-artifact-bytes", "1048576", "-max-disk-bytes", "16777216"}
	command := func(arguments ...string) (int, string, string) {
		var stdout, stderr bytes.Buffer
		code := runBackupRepository(append(arguments, limits...), &stdout, &stderr)
		return code, stdout.String(), stderr.String()
	}
	if code, _, stderr := command("list", "-repository", path); code != 1 || stderr == "" {
		t.Fatalf("command opened a repository another owner holds: code=%d stderr=%q", code, stderr)
	}
	if err = repository.Close(); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := command("list", "-repository", path)
	if code != 0 || !strings.Contains(stdout, hex.EncodeToString(first.certificate.Operation[:])) ||
		!strings.Contains(stdout, hex.EncodeToString(second.certificate.Operation[:])) {
		t.Fatalf("list code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	firstID := hex.EncodeToString(first.certificate.Operation[:])
	code, stdout, stderr = command("release", "-repository", path, "-backup-id", firstID)
	if code != 0 || stdout != `{"backup_id":"`+firstID+`","backup_proof":"`+hex.EncodeToString(first.certificate.Digest[:])+`","backup_released":true}`+"\n" {
		t.Fatalf("release code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if code, _, stderr = command("release", "-repository", path, "-backup-id", firstID); code != 1 ||
		!strings.Contains(stderr, clusterbackup.ErrNotFound.Error()) {
		t.Fatalf("repeated release code=%d stderr=%q", code, stderr)
	}
	code, stdout, _ = command("list", "-repository", path)
	if code != 0 || strings.Contains(stdout, firstID) || !strings.Contains(stdout, hex.EncodeToString(second.certificate.Operation[:])) {
		t.Fatalf("list after release code=%d stdout=%q", code, stdout)
	}
	for _, arguments := range [][]string{
		{"release", "-repository", path},
		{"list", "-repository", path, "-backup-id", firstID},
		{"release", "-repository", "relative", "-backup-id", firstID},
		{"purge", "-repository", path},
	} {
		if code, _, _ := command(arguments...); code != 2 {
			t.Fatalf("%v accepted: code=%d", arguments, code)
		}
	}
}
