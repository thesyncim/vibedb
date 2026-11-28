package k8soperator

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibejson"
)

const (
	labelAppName     = "app.kubernetes.io/name"
	labelAppInstance = "app.kubernetes.io/instance"
	labelAppManaged  = "app.kubernetes.io/managed-by"
	labelPartOf      = "app.kubernetes.io/part-of"

	managedByOperator = "vibedb-k8soperator"
	appNameVibeDB     = "vibedb"
)

// K8sServicePort models a Kubernetes ServicePort.
type K8sServicePort struct {
	Name       string `json:"name"`
	Port       int32  `json:"port"`
	TargetPort int32  `json:"targetPort"`
	Protocol   string `json:"protocol"`
}

// K8sServiceSpec models a Kubernetes ServiceSpec.
type K8sServiceSpec struct {
	ClusterIP                string            `json:"clusterIP,omitempty"`
	PublishNotReadyAddresses bool              `json:"publishNotReadyAddresses,omitempty"`
	Selector                 map[string]string `json:"selector"`
	Ports                    []K8sServicePort  `json:"ports"`
}

// K8sService models a Kubernetes v1/Service object.
type K8sService struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Metadata   ObjectMeta     `json:"metadata"`
	Spec       K8sServiceSpec `json:"spec"`
}

// K8sLabelSelector models a Kubernetes metav1.LabelSelector.
type K8sLabelSelector struct {
	MatchLabels map[string]string `json:"matchLabels"`
}

// K8sPodDisruptionBudgetSpec models a Kubernetes policy/v1 PodDisruptionBudgetSpec.
type K8sPodDisruptionBudgetSpec struct {
	MinAvailable int32            `json:"minAvailable"`
	Selector     K8sLabelSelector `json:"selector"`
}

// K8sPodDisruptionBudget models a Kubernetes policy/v1/PodDisruptionBudget object.
type K8sPodDisruptionBudget struct {
	APIVersion string                     `json:"apiVersion"`
	Kind       string                     `json:"kind"`
	Metadata   ObjectMeta                 `json:"metadata"`
	Spec       K8sPodDisruptionBudgetSpec `json:"spec"`
}

// K8sContainerPort models a container port exposure.
type K8sContainerPort struct {
	Name          string `json:"name"`
	ContainerPort int32  `json:"containerPort"`
	Protocol      string `json:"protocol"`
}

// K8sHTTPGetAction models a readiness/liveness HTTP probe target.
type K8sHTTPGetAction struct {
	Path string `json:"path"`
	Port int32  `json:"port"`
}

// K8sProbe models a Kubernetes container health probe.
type K8sProbe struct {
	HTTPGet             K8sHTTPGetAction `json:"httpGet"`
	InitialDelaySeconds int32            `json:"initialDelaySeconds"`
	PeriodSeconds       int32            `json:"periodSeconds"`
	TimeoutSeconds      int32            `json:"timeoutSeconds"`
	FailureThreshold    int32            `json:"failureThreshold"`
}

// K8sVolumeMount models a container volume mount.
type K8sVolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

// K8sSecretVolumeSource models a secret volume backing a pod mount.
type K8sSecretVolumeSource struct {
	SecretName string `json:"secretName"`
}

// K8sVolume models a pod volume.
type K8sVolume struct {
	Name   string                 `json:"name"`
	Secret *K8sSecretVolumeSource `json:"secret,omitempty"`
}

// K8sContainer models the primary VibeDB container specification.
type K8sContainer struct {
	Name           string               `json:"name"`
	Image          string               `json:"image"`
	Ports          []K8sContainerPort   `json:"ports"`
	Resources      ResourceRequirements `json:"resources,omitempty"`
	ReadinessProbe K8sProbe             `json:"readinessProbe"`
	VolumeMounts   []K8sVolumeMount     `json:"volumeMounts,omitempty"`
}

// K8sPodSpec models the pod spec inside a StatefulSet PodTemplateSpec.
type K8sPodSpec struct {
	Containers []K8sContainer `json:"containers"`
	Volumes    []K8sVolume    `json:"volumes,omitempty"`
}

// K8sPodTemplateSpec models the pod template embedded in a StatefulSet.
type K8sPodTemplateSpec struct {
	Metadata ObjectMeta `json:"metadata"`
	Spec     K8sPodSpec `json:"spec"`
}

// K8sStatefulSetUpdateStrategy models apps/v1 StatefulSetUpdateStrategy.
type K8sStatefulSetUpdateStrategy struct {
	Type string `json:"type"`
}

// K8sPVCResourceList models storage capacity in a PVC ResourceRequirements.
type K8sPVCResourceList struct {
	Storage string `json:"storage"`
}

// K8sPVCResourceRequirements models the resources block of a PersistentVolumeClaimSpec.
type K8sPVCResourceRequirements struct {
	Requests K8sPVCResourceList `json:"requests"`
}

// K8sVolumeClaimTemplateSpec models the spec of a StatefulSet VolumeClaimTemplate.
type K8sVolumeClaimTemplateSpec struct {
	AccessModes []string                   `json:"accessModes"`
	Resources   K8sPVCResourceRequirements `json:"resources"`
}

// K8sVolumeClaimTemplate models a Kubernetes PersistentVolumeClaim template
// embedded in StatefulSet.spec.volumeClaimTemplates.
type K8sVolumeClaimTemplate struct {
	Metadata ObjectMeta                 `json:"metadata"`
	Spec     K8sVolumeClaimTemplateSpec `json:"spec"`
}

// K8sStatefulSetSpec models a Kubernetes apps/v1 StatefulSetSpec.
type K8sStatefulSetSpec struct {
	ServiceName          string                       `json:"serviceName"`
	Replicas             int32                        `json:"replicas"`
	PodManagementPolicy  string                       `json:"podManagementPolicy"`
	UpdateStrategy       K8sStatefulSetUpdateStrategy `json:"updateStrategy"`
	Selector             K8sLabelSelector             `json:"selector"`
	Template             K8sPodTemplateSpec           `json:"template"`
	VolumeClaimTemplates []K8sVolumeClaimTemplate     `json:"volumeClaimTemplates"`
}

// K8sStatefulSet models a Kubernetes apps/v1/StatefulSet object.
type K8sStatefulSet struct {
	APIVersion string             `json:"apiVersion"`
	Kind       string             `json:"kind"`
	Metadata   ObjectMeta         `json:"metadata"`
	Spec       K8sStatefulSetSpec `json:"spec"`
}

// HeadlessServiceName returns the canonical headless peer Service name.
func HeadlessServiceName(clusterName string) string {
	return clusterName + "-headless"
}

// ClientServiceName returns the canonical client Service name.
func ClientServiceName(clusterName string) string {
	return clusterName
}

// PDBName returns the canonical PodDisruptionBudget name.
func PDBName(clusterName string) string {
	return clusterName + "-pdb"
}

// StatefulSetName returns the canonical StatefulSet name.
func StatefulSetName(clusterName string) string {
	return clusterName
}

// PodName returns the canonical StatefulSet pod name for a given ordinal.
func PodName(clusterName string, ordinal int32) string {
	return clusterName + "-" + strconv.FormatInt(int64(ordinal), 10)
}

func clusterLabels(clusterName string) map[string]string {
	return map[string]string{
		labelAppName:     appNameVibeDB,
		labelAppInstance: clusterName,
		labelAppManaged:  managedByOperator,
		labelPartOf:      appNameVibeDB,
	}
}

func selectorLabels(clusterName string) map[string]string {
	return map[string]string{
		labelAppName:     appNameVibeDB,
		labelAppInstance: clusterName,
	}
}

// BuildHeadlessService constructs the deterministic peer-discovery headless Service.
func BuildHeadlessService(spec VibeDBClusterSpec) K8sService {
	spec = spec.WithDefaults()
	return K8sService{
		APIVersion: "v1",
		Kind:       "Service",
		Metadata: ObjectMeta{
			Name:      HeadlessServiceName(spec.Name),
			Namespace: spec.Namespace,
			Labels:    clusterLabels(spec.Name),
		},
		Spec: K8sServiceSpec{
			ClusterIP:                "None",
			PublishNotReadyAddresses: true,
			Selector:                 selectorLabels(spec.Name),
			Ports: []K8sServicePort{
				{Name: "raft", Port: DefaultRaftPort, TargetPort: DefaultRaftPort, Protocol: "TCP"},
				{Name: "pgwire", Port: spec.PGWirePort, TargetPort: spec.PGWirePort, Protocol: "TCP"},
				{Name: "metrics", Port: spec.MetricsPort, TargetPort: spec.MetricsPort, Protocol: "TCP"},
			},
		},
	}
}

// BuildClientService constructs the deterministic client-facing Service.
func BuildClientService(spec VibeDBClusterSpec) K8sService {
	spec = spec.WithDefaults()
	return K8sService{
		APIVersion: "v1",
		Kind:       "Service",
		Metadata: ObjectMeta{
			Name:      ClientServiceName(spec.Name),
			Namespace: spec.Namespace,
			Labels:    clusterLabels(spec.Name),
		},
		Spec: K8sServiceSpec{
			Selector: selectorLabels(spec.Name),
			Ports: []K8sServicePort{
				{Name: "pgwire", Port: spec.PGWirePort, TargetPort: spec.PGWirePort, Protocol: "TCP"},
				{Name: "metrics", Port: spec.MetricsPort, TargetPort: spec.MetricsPort, Protocol: "TCP"},
			},
		},
	}
}

// BuildPodDisruptionBudget constructs a quorum-safe PodDisruptionBudget for
// effectiveReplicas pods.
func BuildPodDisruptionBudget(spec VibeDBClusterSpec, effectiveReplicas int32) K8sPodDisruptionBudget {
	spec = spec.WithDefaults()
	if effectiveReplicas <= 0 {
		effectiveReplicas = spec.Replicas
	}
	return K8sPodDisruptionBudget{
		APIVersion: "policy/v1",
		Kind:       "PodDisruptionBudget",
		Metadata: ObjectMeta{
			Name:      PDBName(spec.Name),
			Namespace: spec.Namespace,
			Labels:    clusterLabels(spec.Name),
		},
		Spec: K8sPodDisruptionBudgetSpec{
			MinAvailable: QuorumMinAvailable(effectiveReplicas, spec.MaxUnavailable),
			Selector: K8sLabelSelector{
				MatchLabels: selectorLabels(spec.Name),
			},
		},
	}
}

// BuildStatefulSet constructs the deterministic StatefulSet using OnDelete
// update strategy so the operator controls quorum-safe pod-by-pod upgrades.
func BuildStatefulSet(spec VibeDBClusterSpec) K8sStatefulSet {
	spec = spec.WithDefaults()
	mounts := []K8sVolumeMount{
		{Name: "data", MountPath: "/var/lib/vibedb"},
	}
	var volumes []K8sVolume
	if spec.TLS.Enabled {
		mounts = append(mounts,
			K8sVolumeMount{Name: "tls-ca", MountPath: "/etc/vibedb/tls/ca", ReadOnly: true},
			K8sVolumeMount{Name: "tls-cert", MountPath: "/etc/vibedb/tls/cert", ReadOnly: true},
		)
		volumes = []K8sVolume{
			{Name: "tls-ca", Secret: &K8sSecretVolumeSource{SecretName: spec.TLS.CASecretRef}},
			{Name: "tls-cert", Secret: &K8sSecretVolumeSource{SecretName: spec.TLS.CertSecretRef}},
		}
	}

	return K8sStatefulSet{
		APIVersion: "apps/v1",
		Kind:       "StatefulSet",
		Metadata: ObjectMeta{
			Name:      StatefulSetName(spec.Name),
			Namespace: spec.Namespace,
			Labels:    clusterLabels(spec.Name),
		},
		Spec: K8sStatefulSetSpec{
			ServiceName:         HeadlessServiceName(spec.Name),
			Replicas:            spec.Replicas,
			PodManagementPolicy: "Parallel",
			UpdateStrategy:      K8sStatefulSetUpdateStrategy{Type: "OnDelete"},
			Selector: K8sLabelSelector{
				MatchLabels: selectorLabels(spec.Name),
			},
			Template: K8sPodTemplateSpec{
				Metadata: ObjectMeta{
					Labels: clusterLabels(spec.Name),
				},
				Spec: K8sPodSpec{
					Containers: []K8sContainer{
						{
							Name:  appNameVibeDB,
							Image: spec.Image,
							Ports: []K8sContainerPort{
								{Name: "raft", ContainerPort: DefaultRaftPort, Protocol: "TCP"},
								{Name: "pgwire", ContainerPort: spec.PGWirePort, Protocol: "TCP"},
								{Name: "metrics", ContainerPort: spec.MetricsPort, Protocol: "TCP"},
							},
							Resources: spec.Resources,
							ReadinessProbe: K8sProbe{
								HTTPGet: K8sHTTPGetAction{
									Path: "/readyz",
									Port: spec.MetricsPort,
								},
								InitialDelaySeconds: 5,
								PeriodSeconds:       5,
								TimeoutSeconds:      2,
								FailureThreshold:    3,
							},
							VolumeMounts: mounts,
						},
					},
					Volumes: volumes,
				},
			},
			VolumeClaimTemplates: []K8sVolumeClaimTemplate{
				{
					Metadata: ObjectMeta{Name: "data"},
					Spec: K8sVolumeClaimTemplateSpec{
						AccessModes: []string{"ReadWriteOnce"},
						Resources: K8sPVCResourceRequirements{
							Requests: K8sPVCResourceList{
								Storage: strconv.FormatInt(int64(spec.StorageSizeGiB), 10) + "Gi",
							},
						},
					},
				},
			},
		},
	}
}

// headlessServiceMatches performs an allocation-free structural comparison.
func headlessServiceMatches(svc *K8sService, spec *VibeDBClusterSpec) bool {
	if svc == nil {
		return false
	}
	if svc.Metadata.Namespace != spec.Namespace || svc.Spec.ClusterIP != "None" || !svc.Spec.PublishNotReadyAddresses {
		return false
	}
	if len(svc.Spec.Ports) != 3 {
		return false
	}
	if svc.Spec.Ports[0].Port != DefaultRaftPort ||
		svc.Spec.Ports[1].Port != spec.PGWirePort ||
		svc.Spec.Ports[2].Port != spec.MetricsPort {
		return false
	}
	return svc.Spec.Selector[labelAppName] == appNameVibeDB &&
		svc.Spec.Selector[labelAppInstance] == spec.Name
}

// clientServiceMatches performs an allocation-free structural comparison.
func clientServiceMatches(svc *K8sService, spec *VibeDBClusterSpec) bool {
	if svc == nil {
		return false
	}
	if svc.Metadata.Namespace != spec.Namespace || svc.Spec.ClusterIP == "None" {
		return false
	}
	if len(svc.Spec.Ports) != 2 {
		return false
	}
	if svc.Spec.Ports[0].Port != spec.PGWirePort ||
		svc.Spec.Ports[1].Port != spec.MetricsPort {
		return false
	}
	return svc.Spec.Selector[labelAppName] == appNameVibeDB &&
		svc.Spec.Selector[labelAppInstance] == spec.Name
}

// pdbMatches performs an allocation-free comparison of PDB state.
func pdbMatches(pdb *K8sPodDisruptionBudget, spec *VibeDBClusterSpec, expectedMinAvailable int32) bool {
	if pdb == nil {
		return false
	}
	if pdb.Metadata.Namespace != spec.Namespace || pdb.Spec.MinAvailable != expectedMinAvailable {
		return false
	}
	return pdb.Spec.Selector.MatchLabels[labelAppName] == appNameVibeDB &&
		pdb.Spec.Selector.MatchLabels[labelAppInstance] == spec.Name
}

// statefulSetStructuralMatches checks non-replica, non-image StatefulSet fields
// without heap allocations so steady-state reconcile stays allocation-light.
func statefulSetStructuralMatches(sts *K8sStatefulSet, spec *VibeDBClusterSpec) bool {
	if sts == nil {
		return false
	}
	if sts.Metadata.Namespace != spec.Namespace ||
		!matchesSuffix(sts.Spec.ServiceName, spec.Name, "-headless") ||
		sts.Spec.PodManagementPolicy != "Parallel" ||
		sts.Spec.UpdateStrategy.Type != "OnDelete" {
		return false
	}
	if sts.Spec.Selector.MatchLabels[labelAppName] != appNameVibeDB ||
		sts.Spec.Selector.MatchLabels[labelAppInstance] != spec.Name {
		return false
	}
	if len(sts.Spec.Template.Spec.Containers) != 1 {
		return false
	}
	c := &sts.Spec.Template.Spec.Containers[0]
	if len(c.Ports) != 3 ||
		c.Ports[0].ContainerPort != DefaultRaftPort ||
		c.Ports[1].ContainerPort != spec.PGWirePort ||
		c.Ports[2].ContainerPort != spec.MetricsPort {
		return false
	}
	if c.Resources != spec.Resources {
		return false
	}
	if c.ReadinessProbe.HTTPGet.Port != spec.MetricsPort || c.ReadinessProbe.HTTPGet.Path != "/readyz" {
		return false
	}
	if len(sts.Spec.VolumeClaimTemplates) != 1 {
		return false
	}
	vct := &sts.Spec.VolumeClaimTemplates[0]
	if vct.Metadata.Name != "data" ||
		len(vct.Spec.AccessModes) != 1 ||
		vct.Spec.AccessModes[0] != "ReadWriteOnce" ||
		!storageMatchesGiB(vct.Spec.Resources.Requests.Storage, spec.StorageSizeGiB) {
		return false
	}
	if spec.TLS.Enabled {
		if len(c.VolumeMounts) != 3 {
			return false
		}
		if len(sts.Spec.Template.Spec.Volumes) != 2 ||
			sts.Spec.Template.Spec.Volumes[0].Secret == nil ||
			sts.Spec.Template.Spec.Volumes[1].Secret == nil ||
			sts.Spec.Template.Spec.Volumes[0].Secret.SecretName != spec.TLS.CASecretRef ||
			sts.Spec.Template.Spec.Volumes[1].Secret.SecretName != spec.TLS.CertSecretRef {
			return false
		}
	} else if len(c.VolumeMounts) != 1 || len(sts.Spec.Template.Spec.Volumes) != 0 {
		return false
	}
	return true
}

func matchesSuffix(s, prefix, suffix string) bool {
	return len(s) == len(prefix)+len(suffix) &&
		strings.HasPrefix(s, prefix) &&
		strings.HasSuffix(s, suffix)
}

func storageMatchesGiB(storage string, gib int32) bool {
	if gib <= 0 || len(storage) < 3 || storage[len(storage)-2] != 'G' || storage[len(storage)-1] != 'i' {
		return false
	}
	numStr := storage[:len(storage)-2]
	if len(numStr) > 1 && numStr[0] == '0' {
		return false
	}
	var v int64
	for i := 0; i < len(numStr); i++ {
		c := numStr[i]
		if c < '0' || c > '9' {
			return false
		}
		v = v*10 + int64(c-'0')
		if v > int64(gib) {
			return false
		}
	}
	return v == int64(gib)
}

// statefulSetImage returns the primary container image of a StatefulSet.
func statefulSetImage(sts *K8sStatefulSet) string {
	if sts == nil || len(sts.Spec.Template.Spec.Containers) == 0 {
		return ""
	}
	return sts.Spec.Template.Spec.Containers[0].Image
}

// RenderClusterManifestsJSON serializes Headless Service, Client Service,
// PodDisruptionBudget, and StatefulSet as vibejson-encoded JSON documents.
func RenderClusterManifestsJSON(spec VibeDBClusterSpec) ([][]byte, error) {
	spec = spec.WithDefaults()
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	headless := BuildHeadlessService(spec)
	client := BuildClientService(spec)
	pdb := BuildPodDisruptionBudget(spec, spec.Replicas)
	sts := BuildStatefulSet(spec)

	out := make([][]byte, 4)
	var err error
	if out[0], err = vibejson.Marshal(&headless); err != nil {
		return nil, err
	}
	if out[1], err = vibejson.Marshal(&client); err != nil {
		return nil, err
	}
	if out[2], err = vibejson.Marshal(&pdb); err != nil {
		return nil, err
	}
	if out[3], err = vibejson.Marshal(&sts); err != nil {
		return nil, err
	}
	return out, nil
}

// RenderClusterManifestsYAML renders Headless Service, Client Service,
// PodDisruptionBudget, and StatefulSet as a deterministic multi-document YAML.
func RenderClusterManifestsYAML(spec VibeDBClusterSpec) (string, error) {
	spec = spec.WithDefaults()
	if err := spec.Validate(); err != nil {
		return "", err
	}
	headless := BuildHeadlessService(spec)
	client := BuildClientService(spec)
	pdb := BuildPodDisruptionBudget(spec, spec.Replicas)
	sts := BuildStatefulSet(spec)

	var b strings.Builder
	b.Grow(2048)

	// 1. Headless Service
	fmt.Fprintf(&b, `apiVersion: v1
kind: Service
metadata:
  name: %s
  namespace: %s
  labels:
    app.kubernetes.io/name: %s
    app.kubernetes.io/instance: %s
    app.kubernetes.io/managed-by: %s
    app.kubernetes.io/part-of: %s
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app.kubernetes.io/name: %s
    app.kubernetes.io/instance: %s
  ports:
    - name: raft
      port: %d
      targetPort: %d
      protocol: TCP
    - name: pgwire
      port: %d
      targetPort: %d
      protocol: TCP
    - name: metrics
      port: %d
      targetPort: %d
      protocol: TCP
---
`,
		headless.Metadata.Name, headless.Metadata.Namespace,
		appNameVibeDB, spec.Name, managedByOperator, appNameVibeDB,
		appNameVibeDB, spec.Name,
		DefaultRaftPort, DefaultRaftPort,
		spec.PGWirePort, spec.PGWirePort,
		spec.MetricsPort, spec.MetricsPort,
	)

	// 2. Client Service
	fmt.Fprintf(&b, `apiVersion: v1
kind: Service
metadata:
  name: %s
  namespace: %s
  labels:
    app.kubernetes.io/name: %s
    app.kubernetes.io/instance: %s
    app.kubernetes.io/managed-by: %s
    app.kubernetes.io/part-of: %s
spec:
  selector:
    app.kubernetes.io/name: %s
    app.kubernetes.io/instance: %s
  ports:
    - name: pgwire
      port: %d
      targetPort: %d
      protocol: TCP
    - name: metrics
      port: %d
      targetPort: %d
      protocol: TCP
---
`,
		client.Metadata.Name, client.Metadata.Namespace,
		appNameVibeDB, spec.Name, managedByOperator, appNameVibeDB,
		appNameVibeDB, spec.Name,
		spec.PGWirePort, spec.PGWirePort,
		spec.MetricsPort, spec.MetricsPort,
	)

	// 3. PodDisruptionBudget
	fmt.Fprintf(&b, `apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: %s
  namespace: %s
  labels:
    app.kubernetes.io/name: %s
    app.kubernetes.io/instance: %s
    app.kubernetes.io/managed-by: %s
    app.kubernetes.io/part-of: %s
spec:
  minAvailable: %d
  selector:
    matchLabels:
      app.kubernetes.io/name: %s
      app.kubernetes.io/instance: %s
---
`,
		pdb.Metadata.Name, pdb.Metadata.Namespace,
		appNameVibeDB, spec.Name, managedByOperator, appNameVibeDB,
		pdb.Spec.MinAvailable,
		appNameVibeDB, spec.Name,
	)

	// 4. StatefulSet
	fmt.Fprintf(&b, `apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: %s
  namespace: %s
  labels:
    app.kubernetes.io/name: %s
    app.kubernetes.io/instance: %s
    app.kubernetes.io/managed-by: %s
    app.kubernetes.io/part-of: %s
spec:
  serviceName: %s
  replicas: %d
  podManagementPolicy: %s
  updateStrategy:
    type: %s
  selector:
    matchLabels:
      app.kubernetes.io/name: %s
      app.kubernetes.io/instance: %s
  template:
    metadata:
      labels:
        app.kubernetes.io/name: %s
        app.kubernetes.io/instance: %s
        app.kubernetes.io/managed-by: %s
        app.kubernetes.io/part-of: %s
    spec:
      containers:
        - name: %s
          image: %s
          ports:
            - name: raft
              containerPort: %d
              protocol: TCP
            - name: pgwire
              containerPort: %d
              protocol: TCP
            - name: metrics
              containerPort: %d
              protocol: TCP
          readinessProbe:
            httpGet:
              path: /readyz
              port: %d
            initialDelaySeconds: 5
            periodSeconds: 5
            timeoutSeconds: 2
            failureThreshold: 3
`,
		sts.Metadata.Name, sts.Metadata.Namespace,
		appNameVibeDB, spec.Name, managedByOperator, appNameVibeDB,
		sts.Spec.ServiceName, sts.Spec.Replicas, sts.Spec.PodManagementPolicy, sts.Spec.UpdateStrategy.Type,
		appNameVibeDB, spec.Name,
		appNameVibeDB, spec.Name, managedByOperator, appNameVibeDB,
		appNameVibeDB, spec.Image,
		DefaultRaftPort, spec.PGWirePort, spec.MetricsPort,
		spec.MetricsPort,
	)

	if spec.Resources.Requests.CPU != "" || spec.Resources.Requests.Memory != "" ||
		spec.Resources.Limits.CPU != "" || spec.Resources.Limits.Memory != "" {
		b.WriteString("          resources:\n")
		if spec.Resources.Requests.CPU != "" || spec.Resources.Requests.Memory != "" {
			b.WriteString("            requests:\n")
			if spec.Resources.Requests.CPU != "" {
				fmt.Fprintf(&b, "              cpu: %q\n", spec.Resources.Requests.CPU)
			}
			if spec.Resources.Requests.Memory != "" {
				fmt.Fprintf(&b, "              memory: %q\n", spec.Resources.Requests.Memory)
			}
		}
		if spec.Resources.Limits.CPU != "" || spec.Resources.Limits.Memory != "" {
			b.WriteString("            limits:\n")
			if spec.Resources.Limits.CPU != "" {
				fmt.Fprintf(&b, "              cpu: %q\n", spec.Resources.Limits.CPU)
			}
			if spec.Resources.Limits.Memory != "" {
				fmt.Fprintf(&b, "              memory: %q\n", spec.Resources.Limits.Memory)
			}
		}
	}

	b.WriteString("          volumeMounts:\n")
	b.WriteString("            - name: data\n")
	b.WriteString("              mountPath: /var/lib/vibedb\n")
	if spec.TLS.Enabled {
		b.WriteString("            - name: tls-ca\n")
		b.WriteString("              mountPath: /etc/vibedb/tls/ca\n")
		b.WriteString("              readOnly: true\n")
		b.WriteString("            - name: tls-cert\n")
		b.WriteString("              mountPath: /etc/vibedb/tls/cert\n")
		b.WriteString("              readOnly: true\n")
		fmt.Fprintf(&b, `      volumes:
        - name: tls-ca
          secret:
            secretName: %s
        - name: tls-cert
          secret:
            secretName: %s
`, spec.TLS.CASecretRef, spec.TLS.CertSecretRef)
	}

	fmt.Fprintf(&b, `  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes:
          - ReadWriteOnce
        resources:
          requests:
            storage: %dGi
`, spec.StorageSizeGiB)

	return b.String(), nil
}

// RenderCRDYAML returns the Kubernetes apiextensions.k8s.io/v1
// CustomResourceDefinition YAML for VibeDBCluster.
func RenderCRDYAML() string {
	return crdManifestYAML
}

// RenderCRDJSON returns the Kubernetes apiextensions.k8s.io/v1
// CustomResourceDefinition serialized via vibejson.
func RenderCRDJSON() ([]byte, error) {
	crd := buildCRDObject()
	return vibejson.Marshal(&crd)
}

type k8sCRD struct {
	APIVersion string     `json:"apiVersion"`
	Kind       string     `json:"kind"`
	Metadata   ObjectMeta `json:"metadata"`
	Spec       k8sCRDSpec `json:"spec"`
}

type k8sCRDSpec struct {
	Group    string          `json:"group"`
	Scope    string          `json:"scope"`
	Names    k8sCRDNames     `json:"names"`
	Versions []k8sCRDVersion `json:"versions"`
}

type k8sCRDNames struct {
	Plural     string   `json:"plural"`
	Singular   string   `json:"singular"`
	Kind       string   `json:"kind"`
	ShortNames []string `json:"shortNames"`
}

type k8sCRDVersion struct {
	Name         string             `json:"name"`
	Served       bool               `json:"served"`
	Storage      bool               `json:"storage"`
	Subresources k8sCRDSubresources `json:"subresources"`
	Schema       k8sCRDSchema       `json:"schema"`
}

type k8sCRDSubresources struct {
	Status map[string]any `json:"status"`
}

type k8sCRDSchema struct {
	OpenAPIV3Schema map[string]any `json:"openAPIV3Schema"`
}

func buildCRDObject() k8sCRD {
	return k8sCRD{
		APIVersion: "apiextensions.k8s.io/v1",
		Kind:       "CustomResourceDefinition",
		Metadata: ObjectMeta{
			Name: "vibedbclusters." + APIGroup,
		},
		Spec: k8sCRDSpec{
			Group: APIGroup,
			Scope: "Namespaced",
			Names: k8sCRDNames{
				Plural:     "vibedbclusters",
				Singular:   "vibedbcluster",
				Kind:       KindVibeDBCluster,
				ShortNames: []string{"vdb", "vdbc"},
			},
			Versions: []k8sCRDVersion{
				{
					Name:    "v1alpha1",
					Served:  true,
					Storage: true,
					Subresources: k8sCRDSubresources{
						Status: map[string]any{},
					},
					Schema: k8sCRDSchema{
						OpenAPIV3Schema: map[string]any{
							"type": "object",
							"properties": map[string]any{
								"spec": map[string]any{
									"type":     "object",
									"required": []string{"name", "replicas", "image", "version"},
									"properties": map[string]any{
										"name":           map[string]any{"type": "string"},
										"namespace":      map[string]any{"type": "string"},
										"replicas":       map[string]any{"type": "integer", "minimum": 3},
										"image":          map[string]any{"type": "string"},
										"storageSizeGiB": map[string]any{"type": "integer", "minimum": 1},
										"metricsPort":    map[string]any{"type": "integer", "minimum": 1, "maximum": 65535},
										"pgWirePort":     map[string]any{"type": "integer", "minimum": 1, "maximum": 65535},
										"maxUnavailable": map[string]any{"type": "integer", "minimum": 1},
										"version": map[string]any{
											"type":     "object",
											"required": []string{"major", "minor"},
											"properties": map[string]any{
												"major": map[string]any{"type": "integer", "minimum": 0},
												"minor": map[string]any{"type": "integer", "minimum": 0},
											},
										},
										"resources": map[string]any{
											"type": "object",
											"properties": map[string]any{
												"requests": map[string]any{
													"type": "object",
													"properties": map[string]any{
														"cpu":    map[string]any{"type": "string"},
														"memory": map[string]any{"type": "string"},
													},
												},
												"limits": map[string]any{
													"type": "object",
													"properties": map[string]any{
														"cpu":    map[string]any{"type": "string"},
														"memory": map[string]any{"type": "string"},
													},
												},
											},
										},
										"tls": map[string]any{
											"type": "object",
											"properties": map[string]any{
												"enabled":       map[string]any{"type": "boolean"},
												"caSecretRef":   map[string]any{"type": "string"},
												"certSecretRef": map[string]any{"type": "string"},
											},
										},
										"backupSchedule": map[string]any{
											"type": "object",
											"properties": map[string]any{
												"interval":       map[string]any{"type": "integer", "minimum": 0},
												"targetType":     map[string]any{"type": "string", "enum": []string{"s3", "fs"}},
												"targetURI":      map[string]any{"type": "string"},
												"retentionCount": map[string]any{"type": "integer", "minimum": 0},
											},
										},
									},
								},
								"status": map[string]any{
									"type": "object",
									"properties": map[string]any{
										"phase":              map[string]any{"type": "string"},
										"observedGeneration": map[string]any{"type": "integer"},
										"readyReplicas":      map[string]any{"type": "integer"},
										"currentVersion": map[string]any{
											"type": "object",
											"properties": map[string]any{
												"major": map[string]any{"type": "integer", "minimum": 0},
												"minor": map[string]any{"type": "integer", "minimum": 0},
											},
										},
										"lastBackupTime": map[string]any{"type": "string", "format": "date-time"},
										"conditions": map[string]any{
											"type": "array",
											"items": map[string]any{
												"type": "object",
												"properties": map[string]any{
													"type":               map[string]any{"type": "string"},
													"status":             map[string]any{"type": "string"},
													"reason":             map[string]any{"type": "string"},
													"message":            map[string]any{"type": "string"},
													"lastTransitionTime": map[string]any{"type": "string", "format": "date-time"},
												},
											},
										},
										"nodeStatuses": map[string]any{
											"type": "array",
											"items": map[string]any{
												"type": "object",
												"properties": map[string]any{
													"podName": map[string]any{"type": "string"},
													"ordinal": map[string]any{"type": "integer"},
													"image":   map[string]any{"type": "string"},
													"version": map[string]any{
														"type": "object",
														"properties": map[string]any{
															"major": map[string]any{"type": "integer", "minimum": 0},
															"minor": map[string]any{"type": "integer", "minimum": 0},
														},
													},
													"ready":        map[string]any{"type": "boolean"},
													"drained":      map[string]any{"type": "boolean"},
													"quorumMember": map[string]any{"type": "boolean"},
													"message":      map[string]any{"type": "string"},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

const crdManifestYAML = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: vibedbclusters.vibedb.io
spec:
  group: vibedb.io
  scope: Namespaced
  names:
    plural: vibedbclusters
    singular: vibedbcluster
    kind: VibeDBCluster
    shortNames:
      - vdb
      - vdbc
  versions:
    - name: v1alpha1
      served: true
      storage: true
      subresources:
        status: {}
      schema:
        openAPIV3Schema:
          type: object
          properties:
            spec:
              type: object
              required:
                - name
                - replicas
                - image
                - version
              properties:
                name:
                  type: string
                namespace:
                  type: string
                replicas:
                  type: integer
                  minimum: 3
                image:
                  type: string
                version:
                  type: object
                  required:
                    - major
                    - minor
                  properties:
                    major:
                      type: integer
                      minimum: 0
                    minor:
                      type: integer
                      minimum: 0
                storageSizeGiB:
                  type: integer
                  minimum: 1
                metricsPort:
                  type: integer
                  minimum: 1
                  maximum: 65535
                pgWirePort:
                  type: integer
                  minimum: 1
                  maximum: 65535
                maxUnavailable:
                  type: integer
                  minimum: 1
                resources:
                  type: object
                  properties:
                    requests:
                      type: object
                      properties:
                        cpu:
                          type: string
                        memory:
                          type: string
                    limits:
                      type: object
                      properties:
                        cpu:
                          type: string
                        memory:
                          type: string
                tls:
                  type: object
                  properties:
                    enabled:
                      type: boolean
                    caSecretRef:
                      type: string
                    certSecretRef:
                      type: string
                backupSchedule:
                  type: object
                  properties:
                    interval:
                      type: integer
                      minimum: 0
                    targetType:
                      type: string
                      enum:
                        - s3
                        - fs
                    targetURI:
                      type: string
                    retentionCount:
                      type: integer
                      minimum: 0
            status:
              type: object
              properties:
                phase:
                  type: string
                observedGeneration:
                  type: integer
                readyReplicas:
                  type: integer
                currentVersion:
                  type: object
                  properties:
                    major:
                      type: integer
                      minimum: 0
                    minor:
                      type: integer
                      minimum: 0
                lastBackupTime:
                  type: string
                  format: date-time
                conditions:
                  type: array
                  items:
                    type: object
                    properties:
                      type:
                        type: string
                      status:
                        type: string
                      reason:
                        type: string
                      message:
                        type: string
                      lastTransitionTime:
                        type: string
                        format: date-time
                nodeStatuses:
                  type: array
                  items:
                    type: object
                    properties:
                      podName:
                        type: string
                      ordinal:
                        type: integer
                      image:
                        type: string
                      version:
                        type: object
                        properties:
                          major:
                            type: integer
                            minimum: 0
                          minor:
                            type: integer
                            minimum: 0
                      ready:
                        type: boolean
                      drained:
                        type: boolean
                      quorumMember:
                        type: boolean
                      message:
                        type: string
`
