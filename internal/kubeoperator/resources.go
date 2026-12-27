package kubeoperator

import (
	"context"
	"fmt"
	"strconv"
)

func (r *Reconciler) convergeResources(ctx context.Context, cluster *VibeDBCluster, shardReplicas int32, tlsState tlsInspection) error {
	if _, err := r.Client.ApplyConfigMap(ctx, buildClusterConfigMap(cluster)); err != nil {
		return fmt.Errorf("apply configmap: %w", err)
	}
	if _, err := r.Client.ApplyService(ctx, buildShardPeerService(cluster)); err != nil {
		return fmt.Errorf("apply shard peer service: %w", err)
	}
	if _, err := r.Client.ApplyService(ctx, buildGatewayService(cluster)); err != nil {
		return fmt.Errorf("apply gateway service: %w", err)
	}
	if _, err := r.Client.ApplyPodDisruptionBudget(ctx, buildShardPDB(cluster, shardReplicas)); err != nil {
		return fmt.Errorf("apply shard pdb: %w", err)
	}
	if _, err := r.Client.ApplyPodDisruptionBudget(ctx, buildGatewayPDB(cluster)); err != nil {
		return fmt.Errorf("apply gateway pdb: %w", err)
	}
	if _, err := r.Client.ApplyStatefulSet(ctx, buildShardStatefulSet(cluster, shardReplicas, tlsState)); err != nil {
		return fmt.Errorf("apply shard statefulset: %w", err)
	}
	if _, err := r.Client.ApplyDeployment(ctx, buildGatewayDeployment(cluster, tlsState)); err != nil {
		return fmt.Errorf("apply gateway deployment: %w", err)
	}
	if cluster.Spec.Backup.Enabled {
		if _, err := r.Client.ApplyCronJob(ctx, buildBackupCronJob(cluster)); err != nil {
			return fmt.Errorf("apply backup cronjob: %w", err)
		}
	} else {
		if err := r.Client.DeleteCronJob(ctx, cluster.Metadata.Namespace, backupCronJobName(cluster.Metadata.Name)); err != nil && !IsNotFound(err) {
			return fmt.Errorf("delete disabled backup cronjob: %w", err)
		}
	}
	return nil
}

// --- Resource builders ---

func shardStatefulSetName(clusterName string) string  { return clusterName + "-shards" }
func shardPeerServiceName(clusterName string) string  { return clusterName + "-shard-peer" }
func shardPDBName(clusterName string) string          { return clusterName + "-shards-pdb" }
func gatewayDeploymentName(clusterName string) string { return clusterName + "-gateways" }
func gatewayServiceName(clusterName string) string    { return clusterName + "-gateway" }
func gatewayPDBName(clusterName string) string        { return clusterName + "-gateways-pdb" }
func clusterConfigMapName(clusterName string) string  { return clusterName + "-config" }
func backupCronJobName(clusterName string) string     { return clusterName + "-backup" }

func ownerRef(cluster *VibeDBCluster) OwnerReference {
	return OwnerReference{
		APIVersion:         CRDAPIVersion,
		Kind:               CRDKind,
		Name:               cluster.Metadata.Name,
		UID:                cluster.Metadata.UID,
		Controller:         boolPtr(true),
		BlockOwnerDeletion: boolPtr(true),
	}
}

func clusterLabels(cluster *VibeDBCluster, component string) map[string]string {
	return map[string]string{
		LabelCluster:   cluster.Metadata.Name,
		LabelName:      "vibedb-" + component,
		LabelComponent: component,
		LabelPartOf:    "vibedb",
		LabelManagedBy: "vibedb-operator",
	}
}

func selectorLabels(cluster *VibeDBCluster, component string) map[string]string {
	return map[string]string{
		LabelCluster:   cluster.Metadata.Name,
		LabelComponent: component,
	}
}

func buildClusterConfigMap(cluster *VibeDBCluster) *ConfigMap {
	data := map[string]string{
		"cluster.name":       cluster.Metadata.Name,
		"shards.replicas":    strconv.FormatInt(int64(cluster.Spec.Shards.Replicas), 10),
		"shards.storageSize": cluster.Spec.Shards.StorageSize,
		"gateways.replicas":  strconv.FormatInt(int64(cluster.Spec.Gateways.Replicas), 10),
		"image":              cluster.Spec.Image,
	}
	if cluster.Spec.Shards.MemoryBudgetBytes > 0 {
		data["shards.memoryBudgetBytes"] = strconv.FormatInt(cluster.Spec.Shards.MemoryBudgetBytes, 10)
	}
	if cluster.Spec.TLS.SecretName != "" {
		data["tls.secretName"] = cluster.Spec.TLS.SecretName
	}
	if cluster.Spec.Backup.Enabled {
		data["backup.schedule"] = cluster.Spec.Backup.Schedule
		data["backup.repositoryURI"] = cluster.Spec.Backup.RepositoryURI
		data["backup.retentionDays"] = strconv.FormatInt(int64(cluster.Spec.Backup.RetentionDays), 10)
	}
	return &ConfigMap{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		Metadata: ObjectMeta{
			Name:            clusterConfigMapName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "config"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Data: data,
	}
}

func buildShardPeerService(cluster *VibeDBCluster) *Service {
	return &Service{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: ObjectMeta{
			Name:            shardPeerServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "shard"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: ServiceSpec{
			ClusterIP:                "None",
			PublishNotReadyAddresses: true,
			Selector:                 selectorLabels(cluster, "shard"),
			Ports: []ServicePort{
				{Name: "peer", Port: 7411, TargetPort: *StrVal("peer"), Protocol: "TCP"},
				{Name: "native", Port: 7511, TargetPort: *StrVal("native"), Protocol: "TCP"},
				{Name: "snapshot", Port: 7611, TargetPort: *StrVal("snapshot"), Protocol: "TCP"},
				{Name: "control", Port: 7711, TargetPort: *StrVal("control"), Protocol: "TCP"},
			},
		},
	}
}

func buildGatewayService(cluster *VibeDBCluster) *Service {
	return &Service{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: ObjectMeta{
			Name:            gatewayServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "gateway"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: ServiceSpec{
			Type:     cluster.Spec.Gateways.ServiceType,
			Selector: selectorLabels(cluster, "gateway"),
			Ports: []ServicePort{
				{Name: "client", Port: 7400, TargetPort: *StrVal("client"), Protocol: "TCP"},
				{Name: "control", Port: 7401, TargetPort: *StrVal("control"), Protocol: "TCP"},
			},
		},
	}
}

func buildShardPDB(cluster *VibeDBCluster, replicas int32) *PodDisruptionBudget {
	return &PodDisruptionBudget{
		TypeMeta: TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		Metadata: ObjectMeta{
			Name:            shardPDBName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "shard"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: PodDisruptionBudgetSpec{
			MinAvailable: IntVal(MinQuorum(replicas)),
			Selector:     &LabelSelector{MatchLabels: selectorLabels(cluster, "shard")},
		},
	}
}

func buildGatewayPDB(cluster *VibeDBCluster) *PodDisruptionBudget {
	minAvail := cluster.Spec.Gateways.Replicas - 1
	if minAvail < 1 {
		minAvail = 1
	}
	return &PodDisruptionBudget{
		TypeMeta: TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		Metadata: ObjectMeta{
			Name:            gatewayPDBName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          clusterLabels(cluster, "gateway"),
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: PodDisruptionBudgetSpec{
			MinAvailable: IntVal(minAvail),
			Selector:     &LabelSelector{MatchLabels: selectorLabels(cluster, "gateway")},
		},
	}
}

func hardenedPodSecurityContext() *PodSecurityContext {
	return &PodSecurityContext{
		RunAsNonRoot:        boolPtr(true),
		RunAsUser:           int64Ptr(65532),
		RunAsGroup:          int64Ptr(65532),
		FSGroup:             int64Ptr(65532),
		FSGroupChangePolicy: "OnRootMismatch",
		SeccompProfile:      &SeccompProfile{Type: "RuntimeDefault"},
	}
}

func hardenedContainerSecurityContext() *SecurityContext {
	return &SecurityContext{
		AllowPrivilegeEscalation: boolPtr(false),
		Capabilities:             &Capabilities{Drop: []string{"ALL"}},
	}
}

func templateAnnotations(cluster *VibeDBCluster, tlsState tlsInspection) map[string]string {
	ann := map[string]string{
		AnnotationDesiredImage: cluster.Spec.Image,
	}
	if tlsState.valid && tlsState.hash != "" {
		ann[AnnotationTLSHash] = tlsState.hash
		if tlsState.resourceVersion != "" {
			ann[AnnotationTLSResourceVersion] = tlsState.resourceVersion
		}
	} else if !tlsState.valid && cluster.Status.TLSSecretHash != "" {
		// Preserve the last known valid TLS hash so workloads do not roll onto an expired cert.
		ann[AnnotationTLSHash] = cluster.Status.TLSSecretHash
	}
	return ann
}

func buildShardStatefulSet(cluster *VibeDBCluster, replicas int32, tlsState tlsInspection) *StatefulSet {
	sel := selectorLabels(cluster, "shard")
	labels := clusterLabels(cluster, "shard")

	env := []EnvVar{
		{Name: "VIBEDB_CLUSTER_NAME", Value: cluster.Metadata.Name},
	}
	if cluster.Spec.Shards.MemoryBudgetBytes > 0 {
		env = append(env, EnvVar{
			Name:  "VIBEDB_MEMORY_BUDGET_BYTES",
			Value: strconv.FormatInt(cluster.Spec.Shards.MemoryBudgetBytes, 10),
		})
	}

	mounts := []VolumeMount{
		{Name: "data", MountPath: "/var/lib/vibedb"},
		{Name: "config", MountPath: "/etc/vibedb", ReadOnly: true},
	}
	volumes := []Volume{
		{Name: "config", ConfigMap: &ConfigMapVolumeSource{Name: clusterConfigMapName(cluster.Metadata.Name)}},
	}
	if cluster.Spec.TLS.SecretName != "" {
		mounts = append(mounts, VolumeMount{Name: "tls", MountPath: "/run/secrets/vibedb", ReadOnly: true})
		volumes = append(volumes, Volume{Name: "tls", Secret: &SecretVolumeSource{SecretName: cluster.Spec.TLS.SecretName}})
	}

	pvcSpec := PersistentVolumeClaimSpec{
		AccessModes: []string{"ReadWriteOnce"},
		Resources: ResourceRequirements{
			Requests: map[string]string{"storage": cluster.Spec.Shards.StorageSize},
		},
	}
	if cluster.Spec.Shards.StorageClassName != "" {
		pvcSpec.StorageClassName = strPtr(cluster.Spec.Shards.StorageClassName)
	}

	resources := cluster.Spec.Shards.Resources.DeepCopy()
	if len(resources.Requests) == 0 {
		resources.Requests = map[string]string{"cpu": "500m", "memory": "1Gi"}
	}

	return &StatefulSet{
		TypeMeta: TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		Metadata: ObjectMeta{
			Name:            shardStatefulSetName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          labels,
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: StatefulSetSpec{
			ServiceName:          shardPeerServiceName(cluster.Metadata.Name),
			Replicas:             int32Ptr(replicas),
			MinReadySeconds:      5,
			RevisionHistoryLimit: int32Ptr(2),
			PodManagementPolicy:  "Parallel",
			// OnDelete guarantees the reconciling controller owns every pod eviction
			// and enforces Raft quorum + leader transfer before deletion.
			UpdateStrategy: StatefulSetUpdateStrategy{Type: "OnDelete"},
			PersistentVolumeClaimRetentionPolicy: &StatefulSetPVCRetentionPolicy{
				WhenDeleted: "Retain",
				WhenScaled:  "Retain",
			},
			Selector: &LabelSelector{MatchLabels: sel},
			Template: PodTemplateSpec{
				Metadata: ObjectMeta{
					Labels:      labels,
					Annotations: templateAnnotations(cluster, tlsState),
				},
				Spec: PodSpec{
					AutomountServiceAccountToken:  boolPtr(false),
					EnableServiceLinks:            boolPtr(false),
					TerminationGracePeriodSeconds: int64Ptr(120),
					SecurityContext:               hardenedPodSecurityContext(),
					TopologySpreadConstraints: []TopologySpreadConstraint{
						{
							MaxSkew:           1,
							TopologyKey:       "kubernetes.io/hostname",
							WhenUnsatisfiable: "DoNotSchedule",
							LabelSelector:     &LabelSelector{MatchLabels: sel},
						},
					},
					Affinity: &Affinity{
						PodAntiAffinity: &PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []PodAffinityTerm{
								{
									TopologyKey:   "kubernetes.io/hostname",
									LabelSelector: &LabelSelector{MatchLabels: sel},
								},
							},
						},
					},
					Containers: []Container{
						{
							Name:            "shard",
							Image:           cluster.Spec.Image,
							Command:         []string{"vibedb-shard"},
							Args:            []string{"serve-rf3", "-manifest", "/var/lib/vibedb/member/serve-rf3.vibejson"},
							Env:             env,
							SecurityContext: hardenedContainerSecurityContext(),
							Ports: []ContainerPort{
								{Name: "peer", ContainerPort: 7411, Protocol: "TCP"},
								{Name: "native", ContainerPort: 7511, Protocol: "TCP"},
								{Name: "snapshot", ContainerPort: 7611, Protocol: "TCP"},
								{Name: "control", ContainerPort: 7711, Protocol: "TCP"},
							},
							StartupProbe:   &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("native")}, PeriodSeconds: 2, FailureThreshold: 60},
							ReadinessProbe: &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("native")}, PeriodSeconds: 2, FailureThreshold: 2},
							LivenessProbe:  &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("native")}, PeriodSeconds: 10, FailureThreshold: 6},
							Resources:      resources,
							VolumeMounts:   mounts,
						},
					},
					Volumes: volumes,
				},
			},
			VolumeClaimTemplates: []PersistentVolumeClaimTemplate{
				{
					Metadata: ObjectMeta{Name: "data"},
					Spec:     pvcSpec,
				},
			},
		},
	}
}

func buildGatewayDeployment(cluster *VibeDBCluster, tlsState tlsInspection) *Deployment {
	sel := selectorLabels(cluster, "gateway")
	labels := clusterLabels(cluster, "gateway")

	mounts := []VolumeMount{
		{Name: "config", MountPath: "/etc/vibedb", ReadOnly: true},
	}
	volumes := []Volume{
		{Name: "config", ConfigMap: &ConfigMapVolumeSource{Name: clusterConfigMapName(cluster.Metadata.Name)}},
	}
	if cluster.Spec.TLS.SecretName != "" {
		mounts = append(mounts, VolumeMount{Name: "tls", MountPath: "/run/secrets/vibedb", ReadOnly: true})
		volumes = append(volumes, Volume{Name: "tls", Secret: &SecretVolumeSource{SecretName: cluster.Spec.TLS.SecretName}})
	}

	resources := cluster.Spec.Gateways.Resources.DeepCopy()
	if len(resources.Requests) == 0 {
		resources.Requests = map[string]string{"cpu": "250m", "memory": "512Mi"}
	}

	return &Deployment{
		TypeMeta: TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		Metadata: ObjectMeta{
			Name:            gatewayDeploymentName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          labels,
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: DeploymentSpec{
			Replicas: int32Ptr(cluster.Spec.Gateways.Replicas),
			Selector: &LabelSelector{MatchLabels: sel},
			Strategy: DeploymentStrategy{
				Type: "RollingUpdate",
				RollingUpdate: &RollingUpdateDeployment{
					MaxUnavailable: IntVal(1),
					MaxSurge:       IntVal(1),
				},
			},
			Template: PodTemplateSpec{
				Metadata: ObjectMeta{
					Labels:      labels,
					Annotations: templateAnnotations(cluster, tlsState),
				},
				Spec: PodSpec{
					AutomountServiceAccountToken:  boolPtr(false),
					EnableServiceLinks:            boolPtr(false),
					TerminationGracePeriodSeconds: int64Ptr(60),
					SecurityContext:               hardenedPodSecurityContext(),
					Containers: []Container{
						{
							Name:            "gateway",
							Image:           cluster.Spec.Image,
							Command:         []string{"vibedb-gateway"},
							Args:            []string{"serve", "-listen=0.0.0.0:7400"},
							SecurityContext: hardenedContainerSecurityContext(),
							Ports: []ContainerPort{
								{Name: "client", ContainerPort: 7400, Protocol: "TCP"},
								{Name: "control", ContainerPort: 7401, Protocol: "TCP"},
							},
							StartupProbe:   &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("client")}, PeriodSeconds: 2, FailureThreshold: 30},
							ReadinessProbe: &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("client")}, PeriodSeconds: 2, FailureThreshold: 2},
							LivenessProbe:  &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal("client")}, PeriodSeconds: 10, FailureThreshold: 6},
							Resources:      resources,
							VolumeMounts:   mounts,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
}

func buildBackupCronJob(cluster *VibeDBCluster) *CronJob {
	labels := clusterLabels(cluster, "backup")
	return &CronJob{
		TypeMeta: TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		Metadata: ObjectMeta{
			Name:            backupCronJobName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          labels,
			OwnerReferences: []OwnerReference{ownerRef(cluster)},
		},
		Spec: CronJobSpec{
			Schedule:                   cluster.Spec.Backup.Schedule,
			ConcurrencyPolicy:          "Forbid",
			SuccessfulJobsHistoryLimit: int32Ptr(3),
			FailedJobsHistoryLimit:     int32Ptr(3),
			JobTemplate: JobTemplateSpec{
				Metadata: ObjectMeta{Labels: labels},
				Spec: JobSpec{
					BackoffLimit: int32Ptr(2),
					Template: PodTemplateSpec{
						Metadata: ObjectMeta{Labels: labels},
						Spec: PodSpec{
							RestartPolicy:   "OnFailure",
							SecurityContext: hardenedPodSecurityContext(),
							Containers: []Container{
								{
									Name:    "backup",
									Image:   cluster.Spec.Image,
									Command: []string{"vibedb"},
									Args: []string{
										"backup",
										"--cluster=" + cluster.Metadata.Name,
										"--repository-uri=" + cluster.Spec.Backup.RepositoryURI,
										"--retention-days=" + strconv.FormatInt(int64(cluster.Spec.Backup.RetentionDays), 10),
									},
									SecurityContext: hardenedContainerSecurityContext(),
								},
							},
						},
					},
				},
			},
		},
	}
}
