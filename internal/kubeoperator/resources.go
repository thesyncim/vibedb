package kubeoperator

import (
	"context"
	"fmt"
	"strconv"
)

func (r *Reconciler) convergeResources(ctx context.Context, cluster *VibeDBCluster, shardReplicas int32, tlsState tlsInspection) error {
	if _, err := r.Client.ApplyConfigMap(ctx, cluster.buildConfigMap()); err != nil {
		return fmt.Errorf("apply configmap: %w", err)
	}
	if _, err := r.Client.ApplyService(ctx, cluster.buildShardPeerService()); err != nil {
		return fmt.Errorf("apply shard peer service: %w", err)
	}
	if _, err := r.Client.ApplyService(ctx, cluster.buildGatewayService()); err != nil {
		return fmt.Errorf("apply gateway service: %w", err)
	}
	if _, err := r.Client.ApplyPodDisruptionBudget(ctx, cluster.buildShardPDB(shardReplicas)); err != nil {
		return fmt.Errorf("apply shard pdb: %w", err)
	}
	if _, err := r.Client.ApplyPodDisruptionBudget(ctx, cluster.buildGatewayPDB()); err != nil {
		return fmt.Errorf("apply gateway pdb: %w", err)
	}
	if _, err := r.Client.ApplyStatefulSet(ctx, cluster.buildShardStatefulSet(shardReplicas, tlsState)); err != nil {
		return fmt.Errorf("apply shard statefulset: %w", err)
	}
	if _, err := r.Client.ApplyDeployment(ctx, cluster.buildGatewayDeployment(tlsState)); err != nil {
		return fmt.Errorf("apply gateway deployment: %w", err)
	}
	if cluster.Spec.Backup.Enabled {
		if _, err := r.Client.ApplyCronJob(ctx, cluster.buildBackupCronJob()); err != nil {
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

func (cluster *VibeDBCluster) ownerRef() OwnerReference {
	return OwnerReference{
		APIVersion:         CRDAPIVersion,
		Kind:               CRDKind,
		Name:               cluster.Metadata.Name,
		UID:                cluster.Metadata.UID,
		Controller:         boolPtr(true),
		BlockOwnerDeletion: boolPtr(true),
	}
}

func (cluster *VibeDBCluster) labels(component string) map[string]string {
	return map[string]string{
		LabelCluster:   cluster.Metadata.Name,
		LabelName:      "vibedb-" + component,
		LabelComponent: component,
		LabelPartOf:    "vibedb",
		LabelManagedBy: "vibedb-operator",
	}
}

func (cluster *VibeDBCluster) selectorLabels(component string) map[string]string {
	return map[string]string{
		LabelCluster:   cluster.Metadata.Name,
		LabelComponent: component,
	}
}

func (cluster *VibeDBCluster) childMeta(name, component string) ObjectMeta {
	return ObjectMeta{
		Name:            name,
		Namespace:       cluster.Metadata.Namespace,
		Labels:          cluster.labels(component),
		OwnerReferences: []OwnerReference{cluster.ownerRef()},
	}
}

func (cluster *VibeDBCluster) workloadVolumes(includeData bool) ([]VolumeMount, []Volume) {
	var mounts []VolumeMount
	if includeData {
		mounts = append(mounts, VolumeMount{Name: "data", MountPath: "/var/lib/vibedb"})
	}
	mounts = append(mounts, VolumeMount{Name: "config", MountPath: "/etc/vibedb", ReadOnly: true})
	volumes := []Volume{
		{Name: "config", ConfigMap: &ConfigMapVolumeSource{Name: clusterConfigMapName(cluster.Metadata.Name)}},
	}
	if cluster.Spec.TLS.SecretName != "" {
		mounts = append(mounts, VolumeMount{Name: "tls", MountPath: "/run/secrets/vibedb", ReadOnly: true})
		volumes = append(volumes, Volume{Name: "tls", Secret: &SecretVolumeSource{SecretName: cluster.Spec.TLS.SecretName}})
	}
	return mounts, volumes
}

func tcpProbe(port string, period, failure int32) *Probe {
	return &Probe{TCPSocket: &TCPSocketAction{Port: *StrVal(port)}, PeriodSeconds: period, FailureThreshold: failure}
}

var shardPortDefs = [...]struct {
	name string
	port int32
}{
	{"peer", 7411},
	{"native", 7511},
	{"snapshot", 7611},
	{"control", 7711},
}

func (cluster *VibeDBCluster) buildConfigMap() *ConfigMap {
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
		Metadata: cluster.childMeta(clusterConfigMapName(cluster.Metadata.Name), "config"),
		Data:     data,
	}
}

func (cluster *VibeDBCluster) buildService(name, component, svcType, clusterIP string, publishNotReady bool, ports []ServicePort) *Service {
	return &Service{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: cluster.childMeta(name, component),
		Spec: ServiceSpec{
			Type: svcType, ClusterIP: clusterIP, PublishNotReadyAddresses: publishNotReady,
			Selector: cluster.selectorLabels(component), Ports: ports,
		},
	}
}

func (cluster *VibeDBCluster) buildShardPeerService() *Service {
	ports := make([]ServicePort, len(shardPortDefs))
	for i, p := range shardPortDefs {
		ports[i] = ServicePort{Name: p.name, Port: p.port, TargetPort: *StrVal(p.name), Protocol: "TCP"}
	}
	return cluster.buildService(shardPeerServiceName(cluster.Metadata.Name), "shard", "", "None", true, ports)
}

func (cluster *VibeDBCluster) buildGatewayService() *Service {
	return cluster.buildService(gatewayServiceName(cluster.Metadata.Name), "gateway", cluster.Spec.Gateways.ServiceType, "", false, []ServicePort{
		{Name: "client", Port: 7400, TargetPort: *StrVal("client"), Protocol: "TCP"},
		{Name: "control", Port: 7401, TargetPort: *StrVal("control"), Protocol: "TCP"},
	})
}

func (cluster *VibeDBCluster) buildPDB(name, component string, minAvail int32) *PodDisruptionBudget {
	return &PodDisruptionBudget{
		TypeMeta: TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		Metadata: cluster.childMeta(name, component),
		Spec:     PodDisruptionBudgetSpec{MinAvailable: IntVal(minAvail), Selector: &LabelSelector{MatchLabels: cluster.selectorLabels(component)}},
	}
}

func (cluster *VibeDBCluster) buildShardPDB(replicas int32) *PodDisruptionBudget {
	return cluster.buildPDB(shardPDBName(cluster.Metadata.Name), "shard", MinQuorum(replicas))
}

func (cluster *VibeDBCluster) buildGatewayPDB() *PodDisruptionBudget {
	return cluster.buildPDB(gatewayPDBName(cluster.Metadata.Name), "gateway", max(cluster.Spec.Gateways.Replicas-1, 1))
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

func (cluster *VibeDBCluster) templateAnnotations(tlsState tlsInspection) map[string]string {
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

func (cluster *VibeDBCluster) workloadPodTemplate(
	component, command string, args []string, env []EnvVar, ports []ContainerPort,
	probePort string, startupFail int32, includeData bool, gracePeriod int64,
	res ResourceRequirements, defaultCPU, defaultMem string, tlsState tlsInspection,
) PodTemplateSpec {
	mounts, volumes := cluster.workloadVolumes(includeData)
	resources := res.DeepCopy()
	if len(resources.Requests) == 0 {
		resources.Requests = map[string]string{"cpu": defaultCPU, "memory": defaultMem}
	}
	return PodTemplateSpec{
		Metadata: ObjectMeta{Labels: cluster.labels(component), Annotations: cluster.templateAnnotations(tlsState)},
		Spec: PodSpec{
			AutomountServiceAccountToken:  boolPtr(false),
			EnableServiceLinks:            boolPtr(false),
			TerminationGracePeriodSeconds: int64Ptr(gracePeriod),
			SecurityContext:               hardenedPodSecurityContext(),
			Containers: []Container{{
				Name: component, Image: cluster.Spec.Image, Command: []string{command}, Args: args, Env: env,
				SecurityContext: hardenedContainerSecurityContext(), Ports: ports,
				StartupProbe:   tcpProbe(probePort, 2, startupFail),
				ReadinessProbe: tcpProbe(probePort, 2, 2),
				LivenessProbe:  tcpProbe(probePort, 10, 6),
				Resources:      resources, VolumeMounts: mounts,
			}},
			Volumes: volumes,
		},
	}
}

func (cluster *VibeDBCluster) buildShardStatefulSet(replicas int32, tlsState tlsInspection) *StatefulSet {
	sel := cluster.selectorLabels("shard")
	env := []EnvVar{{Name: "VIBEDB_CLUSTER_NAME", Value: cluster.Metadata.Name}}
	if cluster.Spec.Shards.MemoryBudgetBytes > 0 {
		env = append(env, EnvVar{Name: "VIBEDB_MEMORY_BUDGET_BYTES", Value: strconv.FormatInt(cluster.Spec.Shards.MemoryBudgetBytes, 10)})
	}
	ports := make([]ContainerPort, len(shardPortDefs))
	for i, p := range shardPortDefs {
		ports[i] = ContainerPort{Name: p.name, ContainerPort: p.port, Protocol: "TCP"}
	}
	pvcSpec := PersistentVolumeClaimSpec{
		AccessModes: []string{"ReadWriteOnce"},
		Resources:   ResourceRequirements{Requests: map[string]string{"storage": cluster.Spec.Shards.StorageSize}},
	}
	if cluster.Spec.Shards.StorageClassName != "" {
		pvcSpec.StorageClassName = strPtr(cluster.Spec.Shards.StorageClassName)
	}
	tmpl := cluster.workloadPodTemplate("shard", "vibedb-shard",
		[]string{"serve-rf3", "-manifest", "/var/lib/vibedb/member/serve-rf3.vibejson"},
		env, ports, "native", 60, true, 120, cluster.Spec.Shards.Resources, "500m", "1Gi", tlsState)
	tmpl.Spec.TopologySpreadConstraints = []TopologySpreadConstraint{{
		MaxSkew: 1, TopologyKey: "kubernetes.io/hostname", WhenUnsatisfiable: "DoNotSchedule",
		LabelSelector: &LabelSelector{MatchLabels: sel},
	}}
	tmpl.Spec.Affinity = &Affinity{PodAntiAffinity: &PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []PodAffinityTerm{{
			TopologyKey: "kubernetes.io/hostname", LabelSelector: &LabelSelector{MatchLabels: sel},
		}},
	}}
	return &StatefulSet{
		TypeMeta: TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		Metadata: cluster.childMeta(shardStatefulSetName(cluster.Metadata.Name), "shard"),
		Spec: StatefulSetSpec{
			ServiceName: shardPeerServiceName(cluster.Metadata.Name), Replicas: int32Ptr(replicas),
			MinReadySeconds: 5, RevisionHistoryLimit: int32Ptr(2), PodManagementPolicy: "Parallel",
			// OnDelete guarantees the reconciling controller owns every pod eviction
			// and enforces Raft quorum + leader transfer before deletion.
			UpdateStrategy:                       StatefulSetUpdateStrategy{Type: "OnDelete"},
			PersistentVolumeClaimRetentionPolicy: &StatefulSetPVCRetentionPolicy{WhenDeleted: "Retain", WhenScaled: "Retain"},
			Selector:                             &LabelSelector{MatchLabels: sel},
			Template:                             tmpl,
			VolumeClaimTemplates:                 []PersistentVolumeClaimTemplate{{Metadata: ObjectMeta{Name: "data"}, Spec: pvcSpec}},
		},
	}
}

func (cluster *VibeDBCluster) buildGatewayDeployment(tlsState tlsInspection) *Deployment {
	ports := []ContainerPort{
		{Name: "client", ContainerPort: 7400, Protocol: "TCP"},
		{Name: "control", ContainerPort: 7401, Protocol: "TCP"},
	}
	return &Deployment{
		TypeMeta: TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		Metadata: cluster.childMeta(gatewayDeploymentName(cluster.Metadata.Name), "gateway"),
		Spec: DeploymentSpec{
			Replicas: int32Ptr(cluster.Spec.Gateways.Replicas),
			Selector: &LabelSelector{MatchLabels: cluster.selectorLabels("gateway")},
			Strategy: DeploymentStrategy{
				Type:          "RollingUpdate",
				RollingUpdate: &RollingUpdateDeployment{MaxUnavailable: IntVal(1), MaxSurge: IntVal(1)},
			},
			Template: cluster.workloadPodTemplate("gateway", "vibedb-gateway",
				[]string{"serve", "-listen=0.0.0.0:7400"},
				nil, ports, "client", 30, false, 60, cluster.Spec.Gateways.Resources, "250m", "512Mi", tlsState),
		},
	}
}

func (cluster *VibeDBCluster) buildBackupCronJob() *CronJob {
	labels := cluster.labels("backup")
	return &CronJob{
		TypeMeta: TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		Metadata: cluster.childMeta(backupCronJobName(cluster.Metadata.Name), "backup"),
		Spec: CronJobSpec{
			Schedule: cluster.Spec.Backup.Schedule, ConcurrencyPolicy: "Forbid",
			SuccessfulJobsHistoryLimit: int32Ptr(3), FailedJobsHistoryLimit: int32Ptr(3),
			JobTemplate: JobTemplateSpec{
				Metadata: ObjectMeta{Labels: labels},
				Spec: JobSpec{
					BackoffLimit: int32Ptr(2),
					Template: PodTemplateSpec{
						Metadata: ObjectMeta{Labels: labels},
						Spec: PodSpec{
							RestartPolicy: "OnFailure", SecurityContext: hardenedPodSecurityContext(),
							Containers: []Container{{
								Name: "backup", Image: cluster.Spec.Image, Command: []string{"vibedb"},
								Args: []string{
									"backup", "--cluster=" + cluster.Metadata.Name,
									"--repository-uri=" + cluster.Spec.Backup.RepositoryURI,
									"--retention-days=" + strconv.FormatInt(int64(cluster.Spec.Backup.RetentionDays), 10),
								},
								SecurityContext: hardenedContainerSecurityContext(),
							}},
						},
					},
				},
			},
		},
	}
}
