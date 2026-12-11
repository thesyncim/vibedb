package gatewayruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	vibejson "github.com/thesyncim/vibejson"
)

// runBackupRepository is the offline administration path for a server-local
// backup repository: list its published backups, verify them (including any
// consistent HLC sidecars), or release one. The repository's writer lock
// refuses it while a serving gateway holds the same repository; a running
// gateway serves backup_list and backup_release instead.
func runBackupRepository(arguments []string, stdout, stderr io.Writer) int {
	if len(arguments) == 0 || arguments[0] != "list" && arguments[0] != "release" && arguments[0] != "verify" {
		fmt.Fprintln(stderr, "usage: vibedb-gateway backup-repository list|verify|release -repository <abs> [-backup-id <hex>] [limits]")
		return 2
	}
	action := arguments[0]
	flags := flag.NewFlagSet("backup-repository "+action, flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("repository", "", "absolute server-local durable backup repository directory")
	backupID := flags.String("backup-id", "", "64-hex backup_id to release or verify")
	maxBackups := flags.Int("max-backups", 16, "retained certified backup bound the repository was opened with")
	maxArtifacts := flags.Int("max-artifacts", 4096, "retained backup artifact bound")
	maxArtifactBytes := flags.Uint64("max-artifact-bytes", 64<<30, "bytes per backup artifact")
	maxDiskBytes := flags.Uint64("max-disk-bytes", 256<<30, "aggregate backup repository bytes")
	if err := flags.Parse(arguments[1:]); err != nil || flags.NArg() != 0 || *path == "" ||
		!filepath.IsAbs(*path) || filepath.Clean(*path) != *path ||
		(action == "release" && *backupID == "") ||
		(action == "list" && *backupID != "") {
		return 2
	}
	var operation [sha256.Size]byte
	if *backupID != "" {
		if count, err := hex.Decode(operation[:], []byte(*backupID)); err != nil || count != len(operation) ||
			hex.EncodeToString(operation[:]) != *backupID || operation == ([sha256.Size]byte{}) {
			fmt.Fprintln(stderr, "backup-repository: -backup-id must be 64 lowercase hex digits")
			return 2
		}
	}
	if _, err := os.Lstat(*path); err != nil {
		fmt.Fprintf(stderr, "backup-repository: %v\n", err)
		return 1
	}
	repository, err := clusterbackup.OpenBackupRepository(*path, clusterbackup.RepositoryLimits{
		MaxBackups: *maxBackups, MaxArtifacts: *maxArtifacts,
		MaxArtifactBytes: *maxArtifactBytes, MaxDiskBytes: *maxDiskBytes,
	})
	if err != nil {
		fmt.Fprintf(stderr, "backup-repository: open %s: %v\n", *path, err)
		return 1
	}
	defer repository.Close()
	response := &serveResponse{}
	switch action {
	case "list":
		response.BackupList, err = repository.List()
		response.BackupListed = true
	case "verify":
		var summaries []clusterbackup.BackupSummary
		summaries, err = repository.List()
		if err == nil {
			verified := make([]clusterbackup.BackupSummary, 0, len(summaries))
			for _, summary := range summaries {
				if operation != ([sha256.Size]byte{}) && summary.Operation != operation {
					continue
				}
				cert, certErr := repository.Certificate(summary.Certificate)
				if certErr != nil {
					err = certErr
					break
				}
				cc, ok, sidecarErr := repository.VerifyConsistentSidecarIfPresent(cert)
				if sidecarErr != nil {
					err = sidecarErr
					break
				}
				summary.Consistent = ok
				if ok {
					summary.SnapshotTimestamp = cc.SnapshotTimestamp
				}
				verified = append(verified, summary)
			}
			if err == nil && operation != ([sha256.Size]byte{}) && len(verified) == 0 {
				err = clusterbackup.ErrNotFound
			}
			response.BackupList = verified
			response.BackupListed = true
		}
	default:
		response.BackupID = operation
		response.BackupProof, err = repository.ReleaseOperation(operation)
		response.BackupReleased = err == nil
	}
	if err != nil {
		fmt.Fprintf(stderr, "backup-repository %s: %v\n", action, err)
		return 1
	}
	writer := vibejson.NewWriter(stdout)
	if err = writeServeResponse(writer, response); err != nil {
		fmt.Fprintf(stderr, "backup-repository %s: %v\n", action, err)
		return 1
	}
	if err = repository.Close(); err != nil {
		fmt.Fprintf(stderr, "backup-repository %s: close: %v\n", action, err)
		return 1
	}
	return 0
}
