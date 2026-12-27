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
		Metadata: ObjectMeta{
			Name:            cluster.Metadata.Name + "-restore",
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "restore"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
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

func (r *Reconciler) executeLocalRestoreGroup(ctx context.Context, spec *RestoreSpec) error {
	for _, p := range []string{spec.RootDir, spec.TemplatePath, spec.OperationPath, spec.ArtifactPath} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fmt.Errorf("%w: restore path %q must be canonical and absolute", ErrInvalidClusterSpec, p)
		}
	}
	if err := os.MkdirAll(spec.RootDir, 0o700); err != nil {
		return err
	}
	template, err := readBoundedFile(spec.TemplatePath, RestoreTemplateMaxBytes)
	if err != nil {
		return err
	}
	opRaw, err := readBoundedFile(spec.OperationPath, maxRestoreOpFileBytes)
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

func readBoundedFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxBytes+1))
	closeErr := f.Close()
	if readErr != nil || closeErr != nil || int64(len(raw)) == 0 || int64(len(raw)) > maxBytes {
		return nil, errors.Join(readErr, closeErr, fmt.Errorf("restore input %q empty or exceeds %d bytes", path, maxBytes))
	}
	return raw, nil
}

func (r *Reconciler) reconcileBackupStatus(ctx context.Context, cluster *VibeDBCluster, status *VibeDBClusterStatus) {
	now := r.now()
	if !cluster.Spec.Backup.Enabled {
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupDisabled",
			Message:            "scheduled backups are disabled",
		}, now)
		return
	}
	if r.Admin == nil {
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "CronJobScheduled",
			Message:            fmt.Sprintf("backup CronJob scheduled (%s)", cluster.Spec.Backup.Schedule),
		}, now)
		return
	}
	bStatus, err := r.Admin.VerifyBackup(ctx, cluster)
	if err != nil {
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupVerifyFailed",
			Message:            err.Error(),
		}, now)
		return
	}
	if bStatus.LastBackupTime != nil {
		t := bStatus.LastBackupTime.UTC()
		status.LastBackupTime = &t
	}
	if bStatus.Healthy {
		msg := bStatus.Message
		if msg == "" {
			msg = fmt.Sprintf("backup healthy (%s)", cluster.Spec.Backup.RepositoryURI)
		}
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionTrue,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupHealthy",
			Message:            msg,
		}, now)
	} else {
		msg := bStatus.Message
		if msg == "" {
			msg = "backup verification reported unhealthy state"
		}
		status.SetCondition(Condition{
			Type:               ConditionBackupHealthy,
			Status:             ConditionFalse,
			ObservedGeneration: cluster.Metadata.Generation,
			Reason:             "BackupUnhealthy",
			Message:            msg,
		}, now)
	}
}
