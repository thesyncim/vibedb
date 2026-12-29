package kubeoperator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/thesyncim/vibedb/internal/clusterrestore"
)

func (r *Reconciler) executeRestore(ctx context.Context, cluster *VibeDBCluster) error {
	if r.RestoreRunner != nil {
		return r.RestoreRunner(ctx, cluster)
	}
	spec := cluster.Spec.Restore
	if spec == nil {
		return nil
	}
	// When certified local restore inputs are supplied, invoke VibeDB's existing
	// RestoreGroup engine directly.
	if spec.RootDir != "" && spec.TemplatePath != "" && spec.OperationPath != "" && spec.ArtifactPath != "" {
		return r.executeLocalRestoreGroup(ctx, spec)
	}
	// Otherwise persist an authenticated restore tracking ConfigMap for cluster bootstrap.
	cm := &ConfigMap{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		Metadata: cluster.childMeta(cluster.Metadata.Name+"-restore", "restore"),
		Data: map[string]string{
			"operationID":  spec.RestoreOperationKey(),
			"backupURI":    spec.BackupURI,
			"pointInTime":  spec.PointInTime,
			"groupOrdinal": strconv.FormatUint(uint64(spec.GroupOrdinal), 10),
		},
	}
	_, err := r.Client.ApplyConfigMap(ctx, cm)
	return err
}

func isCanonicalAbsPath(p string) bool {
	return filepath.IsAbs(p) && filepath.Clean(p) == p
}

func (r *Reconciler) executeLocalRestoreGroup(ctx context.Context, spec *RestoreSpec) error {
	for _, p := range []string{spec.RootDir, spec.TemplatePath, spec.OperationPath, spec.ArtifactPath} {
		if !isCanonicalAbsPath(p) {
			return fmt.Errorf("%w: restore path %q must be canonical and absolute", ErrInvalidClusterSpec, p)
		}
	}
	if err := os.MkdirAll(spec.RootDir, 0o700); err != nil {
		return err
	}
	template, err := readBoundedFile(spec.TemplatePath, RestoreTemplateMaxBytes, false, false, nil)
	if err != nil {
		return err
	}
	opRaw, err := readBoundedFile(spec.OperationPath, maxRestoreOpFileBytes, false, false, nil)
	if err != nil {
		return err
	}
	operation, err := clusterrestore.OpenOperation(opRaw)
	if err != nil {
		return err
	}
	artifact, err := os.Open(spec.ArtifactPath)
	if err != nil {
		return err
	}
	_, restoreErr := RestoreGroup(ctx, RestoreGroupConfig{
		Root:      spec.RootDir,
		Template:  template,
		Operation: operation,
		Ordinal:   spec.GroupOrdinal,
		Artifact:  artifact,
	})
	closeErr := artifact.Close()
	return errors.Join(restoreErr, closeErr)
}

func readBoundedFile(path string, maxBytes int64, requireRegular, allowEmpty bool, sentinel error) ([]byte, error) {
	if requireRegular {
		info, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || (!allowEmpty && info.Size() <= 0) || info.Size() > maxBytes {
			return nil, sentinel
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxBytes+1))
	ioErr := errors.Join(readErr, f.Close())
	if ioErr != nil || (!allowEmpty && len(raw) == 0) || int64(len(raw)) > maxBytes {
		if sentinel != nil {
			return nil, errors.Join(sentinel, ioErr)
		}
		return nil, errors.Join(ioErr, fmt.Errorf("input %q empty or exceeds %d bytes", path, maxBytes))
	}
	return raw, nil
}

func (r *Reconciler) reconcileBackupStatus(ctx context.Context, cluster *VibeDBCluster, status *VibeDBClusterStatus) {
	now, gen := r.now(), cluster.Metadata.Generation
	if !cluster.Spec.Backup.Enabled {
		status.setCond(ConditionBackupHealthy, ConditionTrue, gen, "BackupDisabled", "scheduled backups are disabled", now)
		return
	}
	if r.Admin == nil {
		status.setCond(ConditionBackupHealthy, ConditionTrue, gen, "CronJobScheduled",
			fmt.Sprintf("backup CronJob scheduled (%s)", cluster.Spec.Backup.Schedule), now)
		return
	}
	bStatus, err := r.Admin.VerifyBackup(ctx, cluster)
	if err != nil {
		status.setCond(ConditionBackupHealthy, ConditionFalse, gen, "BackupVerifyFailed", err.Error(), now)
		return
	}
	if bStatus.LastBackupTime != nil {
		t := bStatus.LastBackupTime.UTC()
		status.LastBackupTime = &t
	}
	condStatus, reason, msg := ConditionFalse, "BackupUnhealthy", bStatus.Message
	if bStatus.Healthy {
		condStatus, reason = ConditionTrue, "BackupHealthy"
		if msg == "" {
			msg = fmt.Sprintf("backup healthy (%s)", cluster.Spec.Backup.RepositoryURI)
		}
	} else if msg == "" {
		msg = "backup verification reported unhealthy state"
	}
	status.setCond(ConditionBackupHealthy, condStatus, gen, reason, msg, now)
}
