package kubeoperator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeKubeAPIServer is a thread-safe in-process Kubernetes API server backed by
// httptest.Server supporting VibeDBCluster CRUD/status/watch, StatefulSets,
// Deployments, Services, ConfigMaps, Secrets, PDBs, CronJobs, Pods, and Leases.
type fakeKubeAPIServer struct {
	server *httptest.Server

	mu           sync.Mutex
	rvCounter    int64
	clusters     map[NamespacedName]*VibeDBCluster
	statefulSets map[NamespacedName]*StatefulSet
	deployments  map[NamespacedName]*Deployment
	services     map[NamespacedName]*Service
	configMaps   map[NamespacedName]*ConfigMap
	secrets      map[NamespacedName]*Secret
	pdbs         map[NamespacedName]*PodDisruptionBudget
	cronJobs     map[NamespacedName]*CronJob
	pods         map[NamespacedName]*Pod
	leases       map[NamespacedName]*Lease

	// Pod lifecycle hooks for tests.
	autoMaterializePods bool
	recreatePodReady    bool
	onPodDeleted        func(podName string)
	onSTSScaled         func(name string, oldReplicas, newReplicas int32)

	// Ordered audit trail shared with fakeClusterAdmin when wired.
	eventLog *orderedEventLog

	// Streaming watch management.
	watchMu       sync.Mutex
	watchers      map[int]chan watchPayload
	nextWatcherID int
	watchOpens    atomic.Int64
}

type watchPayload struct {
	eventType WatchEventType
	obj       any
	closeNow  bool
}

type orderedEventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *orderedEventLog) Record(ev string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *orderedEventLog) Snapshot() []string {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.events))
	copy(out, l.events)
	return out
}

func (l *orderedEventLog) IndexOf(ev string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Index(l.events, ev)
}

func newFakeKubeAPIServer(t *testing.T, log *orderedEventLog) *fakeKubeAPIServer {
	t.Helper()
	f := &fakeKubeAPIServer{
		clusters:            make(map[NamespacedName]*VibeDBCluster),
		statefulSets:        make(map[NamespacedName]*StatefulSet),
		deployments:         make(map[NamespacedName]*Deployment),
		services:            make(map[NamespacedName]*Service),
		configMaps:          make(map[NamespacedName]*ConfigMap),
		secrets:             make(map[NamespacedName]*Secret),
		pdbs:                make(map[NamespacedName]*PodDisruptionBudget),
		cronJobs:            make(map[NamespacedName]*CronJob),
		pods:                make(map[NamespacedName]*Pod),
		leases:              make(map[NamespacedName]*Lease),
		watchers:            make(map[int]chan watchPayload),
		autoMaterializePods: true,
		recreatePodReady:    true,
		eventLog:            log,
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(func() {
		f.dropAllWatches()
		f.server.Close()
	})
	return f
}

func (f *fakeKubeAPIServer) client(t *testing.T) *HTTPKubeClient {
	t.Helper()
	c, err := NewHTTPKubeClient(KubeClientConfig{BaseURL: f.server.URL, RequestTimeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewHTTPKubeClient: %v", err)
	}
	return c
}

func (f *fakeKubeAPIServer) nextRVLocked() string {
	f.rvCounter++
	return strconv.FormatInt(f.rvCounter, 10)
}

func (f *fakeKubeAPIServer) putCluster(cl *VibeDBCluster) {
	f.mu.Lock()
	cp := cl.DeepCopy()
	if cp.Metadata.UID == "" {
		cp.Metadata.UID = "uid-" + cp.Metadata.Namespace + "-" + cp.Metadata.Name
	}
	if cp.Metadata.Generation == 0 {
		cp.Metadata.Generation = 1
	}
	cp.Metadata.ResourceVersion = f.nextRVLocked()
	key := NamespacedName{Namespace: cp.Metadata.Namespace, Name: cp.Metadata.Name}
	_, existed := f.clusters[key]
	f.clusters[key] = cp
	f.mu.Unlock()

	evType := WatchAdded
	if existed {
		evType = WatchModified
	}
	f.broadcastWatch(evType, cp.DeepCopy())
}

func (f *fakeKubeAPIServer) updateClusterSpec(ns, name string, mutate func(*VibeDBCluster)) {
	f.mu.Lock()
	key := NamespacedName{Namespace: ns, Name: name}
	cur := f.clusters[key].DeepCopy()
	mutate(cur)
	cur.Metadata.Generation++
	cur.Metadata.ResourceVersion = f.nextRVLocked()
	f.clusters[key] = cur
	f.mu.Unlock()
	f.broadcastWatch(WatchModified, cur.DeepCopy())
}

func (f *fakeKubeAPIServer) markClusterDeleting(ns, name string) {
	f.mu.Lock()
	key := NamespacedName{Namespace: ns, Name: name}
	cur := f.clusters[key].DeepCopy()
	now := time.Now().UTC()
	cur.Metadata.DeletionTimestamp = &now
	cur.Metadata.ResourceVersion = f.nextRVLocked()
	f.clusters[key] = cur
	f.mu.Unlock()
	f.broadcastWatch(WatchModified, cur.DeepCopy())
}

func (f *fakeKubeAPIServer) getCluster(ns, name string) *VibeDBCluster {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.clusters[NamespacedName{Namespace: ns, Name: name}]; ok {
		return c.DeepCopy()
	}
	return nil
}

func (f *fakeKubeAPIServer) putSecret(secret *Secret) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *secret
	cp.Metadata = secret.Metadata.DeepCopy()
	cp.Metadata.ResourceVersion = f.nextRVLocked()
	cp.Data = make(map[string][]byte, len(secret.Data))
	for k, v := range secret.Data {
		cp.Data[k] = append([]byte(nil), v...)
	}
	f.secrets[NamespacedName{Namespace: cp.Metadata.Namespace, Name: cp.Metadata.Name}] = &cp
}

func (f *fakeKubeAPIServer) setPodReady(ns, name string, ready bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	pod, ok := f.pods[NamespacedName{Namespace: ns, Name: name}]
	if !ok {
		return
	}
	status := ConditionFalse
	phase := "Pending"
	if ready {
		status = ConditionTrue
		phase = "Running"
	}
	pod.Status.Phase = phase
	pod.Status.Conditions = []PodCondition{{Type: "Ready", Status: status}}
}

func (f *fakeKubeAPIServer) broadcastWatch(evType WatchEventType, obj any) {
	f.watchMu.Lock()
	defer f.watchMu.Unlock()
	for _, ch := range f.watchers {
		select {
		case ch <- watchPayload{eventType: evType, obj: obj}:
		default:
		}
	}
}

func (f *fakeKubeAPIServer) dropAllWatches() {
	f.watchMu.Lock()
	defer f.watchMu.Unlock()
	for id, ch := range f.watchers {
		select {
		case ch <- watchPayload{closeNow: true}:
		default:
		}
		delete(f.watchers, id)
	}
}

func (f *fakeKubeAPIServer) materializeStatefulSetPodsLocked(sts *StatefulSet) {
	if !f.autoMaterializePods || sts.Spec.Replicas == nil {
		return
	}
	desired := int(*sts.Spec.Replicas)
	// Create missing ordinals 0..desired-1.
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", sts.Metadata.Name, i)
		key := NamespacedName{Namespace: sts.Metadata.Namespace, Name: podName}
		if _, exists := f.pods[key]; exists {
			continue
		}
		f.pods[key] = podFromTemplate(sts.Metadata.Namespace, podName, sts.Spec.Template, f.recreatePodReady)
	}
	// Delete pods >= desired (StatefulSet scale-down).
	for key := range f.pods {
		if key.Namespace != sts.Metadata.Namespace || !strings.HasPrefix(key.Name, sts.Metadata.Name+"-") {
			continue
		}
		if ord := extractOrdinal(key.Name); ord >= desired {
			delete(f.pods, key)
		}
	}
}

func (f *fakeKubeAPIServer) materializeDeploymentPodsLocked(dep *Deployment) {
	if !f.autoMaterializePods || dep.Spec.Replicas == nil {
		return
	}
	desired := int(*dep.Spec.Replicas)
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
		key := NamespacedName{Namespace: dep.Metadata.Namespace, Name: podName}
		f.pods[key] = podFromTemplate(dep.Metadata.Namespace, podName, dep.Spec.Template, true)
	}
	for key := range f.pods {
		if key.Namespace != dep.Metadata.Namespace || !strings.HasPrefix(key.Name, dep.Metadata.Name+"-") {
			continue
		}
		if ord := extractOrdinal(key.Name); ord >= desired {
			delete(f.pods, key)
		}
	}
}

func podFromTemplate(ns, name string, tmpl PodTemplateSpec, ready bool) *Pod {
	meta := tmpl.Metadata.DeepCopy()
	meta.Name = name
	meta.Namespace = ns
	cond := ConditionFalse
	phase := "Pending"
	if ready {
		cond = ConditionTrue
		phase = "Running"
	}
	containers := make([]Container, len(tmpl.Spec.Containers))
	copy(containers, tmpl.Spec.Containers)
	return &Pod{
		TypeMeta: TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Metadata: meta,
		Spec:     PodSpec{Containers: containers},
		Status: PodStatus{
			Phase:      phase,
			Conditions: []PodCondition{{Type: "Ready", Status: cond}},
		},
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeNotFound(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusNotFound, K8sStatus{Status: "Failure", Reason: "NotFound", Code: 404, Message: msg})
}

func (f *fakeKubeAPIServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	parts := strings.Split(strings.Trim(path, "/"), "/")

	// CRD endpoints:
	// /apis/vibedb.io/v1alpha1/vibedbclusters
	// /apis/vibedb.io/v1alpha1/namespaces/{ns}/vibedbclusters
	// /apis/vibedb.io/v1alpha1/namespaces/{ns}/vibedbclusters/{name}
	// /apis/vibedb.io/v1alpha1/namespaces/{ns}/vibedbclusters/{name}/status
	if len(parts) >= 4 && parts[0] == "apis" && parts[1] == CRDGroup && parts[2] == CRDVersion {
		f.handleCRD(w, r, parts[3:])
		return
	}
	// Apps v1: /apis/apps/v1/namespaces/{ns}/{statefulsets|deployments}[/{name}]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "apps" && parts[2] == "v1" && parts[3] == "namespaces" {
		ns, res := parts[4], parts[5]
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		switch res {
		case "statefulsets":
			f.handleStatefulSets(w, r, ns, name)
			return
		case "deployments":
			f.handleDeployments(w, r, ns, name)
			return
		}
	}
	// Core v1: /api/v1/namespaces/{ns}/{services|configmaps|secrets|pods}[/{name}]
	if len(parts) >= 5 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "namespaces" {
		ns, res := parts[3], parts[4]
		name := ""
		if len(parts) >= 6 {
			name = parts[5]
		}
		switch res {
		case "services":
			f.handleServices(w, r, ns, name)
			return
		case "configmaps":
			f.handleConfigMaps(w, r, ns, name)
			return
		case "secrets":
			f.handleSecrets(w, r, ns, name)
			return
		case "pods":
			f.handlePods(w, r, ns, name)
			return
		}
	}
	// Policy v1: /apis/policy/v1/namespaces/{ns}/poddisruptionbudgets[/{name}]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "policy" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "poddisruptionbudgets" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		f.handlePDBs(w, r, parts[4], name)
		return
	}
	// Batch v1: /apis/batch/v1/namespaces/{ns}/cronjobs[/{name}]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "batch" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "cronjobs" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		f.handleCronJobs(w, r, parts[4], name)
		return
	}
	// Coordination v1: /apis/coordination.k8s.io/v1/namespaces/{ns}/leases[/{name}]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "coordination.k8s.io" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "leases" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		f.handleLeases(w, r, parts[4], name)
		return
	}
	writeNotFound(w, "unknown path "+path)
}

func (f *fakeKubeAPIServer) handleCRD(w http.ResponseWriter, r *http.Request, tail []string) {
	var ns, name string
	isStatus := false
	if tail[0] == CRDPlural {
		ns = ""
	} else if len(tail) >= 3 && tail[0] == "namespaces" && tail[2] == CRDPlural {
		ns = tail[1]
		if len(tail) >= 4 {
			name = tail[3]
		}
		if len(tail) >= 5 && tail[4] == "status" {
			isStatus = true
		}
	} else {
		writeNotFound(w, "invalid crd path")
		return
	}

	if name == "" && r.Method == http.MethodGet && r.URL.Query().Get("watch") == "true" {
		f.serveWatch(w, r, ns)
		return
	}
	if name == "" && r.Method == http.MethodGet {
		f.mu.Lock()
		list := VibeDBClusterList{
			TypeMeta: TypeMeta{APIVersion: CRDAPIVersion, Kind: "VibeDBClusterList"},
			Metadata: ListMeta{ResourceVersion: strconv.FormatInt(f.rvCounter, 10)},
		}
		for _, cl := range f.clusters {
			if ns == "" || cl.Metadata.Namespace == ns {
				list.Items = append(list.Items, *cl.DeepCopy())
			}
		}
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, list)
		return
	}

	key := NamespacedName{Namespace: ns, Name: name}
	switch {
	case r.Method == http.MethodGet && !isStatus:
		f.mu.Lock()
		cl, ok := f.clusters[key]
		var cp *VibeDBCluster
		if ok {
			cp = cl.DeepCopy()
		}
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "cluster not found")
			return
		}
		writeJSON(w, http.StatusOK, cp)

	case r.Method == http.MethodPut && isStatus:
		var incoming VibeDBCluster
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		cur, ok := f.clusters[key]
		if !ok {
			f.mu.Unlock()
			writeNotFound(w, "cluster not found")
			return
		}
		updated := cur.DeepCopy()
		updated.Status = incoming.Status
		updated.Metadata.ResourceVersion = f.nextRVLocked()
		f.clusters[key] = updated
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, updated)

	case r.Method == http.MethodPut && !isStatus:
		var incoming VibeDBCluster
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		cur, ok := f.clusters[key]
		if !ok {
			f.mu.Unlock()
			writeNotFound(w, "cluster not found")
			return
		}
		updated := incoming.DeepCopy()
		updated.Status = cur.Status
		updated.Metadata.ResourceVersion = f.nextRVLocked()
		if updated.Metadata.DeletionTimestamp != nil && len(updated.Metadata.Finalizers) == 0 {
			delete(f.clusters, key)
			f.mu.Unlock()
			f.broadcastWatch(WatchDeleted, updated)
			writeJSON(w, http.StatusOK, updated)
			return
		}
		f.clusters[key] = updated
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, updated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) serveWatch(w http.ResponseWriter, r *http.Request, ns string) {
	f.watchOpens.Add(1)
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch := make(chan watchPayload, 32)
	f.watchMu.Lock()
	id := f.nextWatcherID
	f.nextWatcherID++
	f.watchers[id] = ch
	f.watchMu.Unlock()
	defer func() {
		f.watchMu.Lock()
		delete(f.watchers, id)
		f.watchMu.Unlock()
	}()

	enc := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			if msg.closeNow {
				return
			}
			if cl, ok := msg.obj.(*VibeDBCluster); ok && ns != "" && cl.Metadata.Namespace != ns {
				continue
			}
			if err := enc.Encode(map[string]any{"type": msg.eventType, "object": msg.obj}); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (f *fakeKubeAPIServer) handleStatefulSets(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		sts, ok := f.statefulSets[NamespacedName{Namespace: ns, Name: name}]
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "statefulset not found")
			return
		}
		writeJSON(w, http.StatusOK, sts)
	case http.MethodPost:
		var sts StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		key := NamespacedName{Namespace: ns, Name: sts.Metadata.Name}
		f.mu.Lock()
		sts.Metadata.ResourceVersion = f.nextRVLocked()
		f.statefulSets[key] = &sts
		f.materializeStatefulSetPodsLocked(&sts)
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &sts)
	case http.MethodPatch:
		key := NamespacedName{Namespace: ns, Name: name}
		var patch StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&patch)
		f.mu.Lock()
		existing, ok := f.statefulSets[key]
		if !ok {
			f.mu.Unlock()
			writeNotFound(w, "statefulset not found")
			return
		}
		oldReplicas := int32(0)
		if existing.Spec.Replicas != nil {
			oldReplicas = *existing.Spec.Replicas
		}
		vct := existing.Spec.VolumeClaimTemplates
		merged := patch
		if len(merged.Spec.VolumeClaimTemplates) == 0 {
			merged.Spec.VolumeClaimTemplates = vct
		}
		merged.Metadata.ResourceVersion = f.nextRVLocked()
		f.statefulSets[key] = &merged
		newReplicas := oldReplicas
		if merged.Spec.Replicas != nil {
			newReplicas = *merged.Spec.Replicas
		}
		if newReplicas != oldReplicas {
			f.eventLog.Record(fmt.Sprintf("sts-scale:%s:%d->%d", name, oldReplicas, newReplicas))
			if f.onSTSScaled != nil {
				f.onSTSScaled(name, oldReplicas, newReplicas)
			}
		}
		f.materializeStatefulSetPodsLocked(&merged)
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &merged)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handleDeployments(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		dep, ok := f.deployments[NamespacedName{Namespace: ns, Name: name}]
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "deployment not found")
			return
		}
		writeJSON(w, http.StatusOK, dep)
	case http.MethodPost:
		var dep Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		key := NamespacedName{Namespace: ns, Name: dep.Metadata.Name}
		f.mu.Lock()
		dep.Metadata.ResourceVersion = f.nextRVLocked()
		f.deployments[key] = &dep
		f.materializeDeploymentPodsLocked(&dep)
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &dep)
	case http.MethodPatch:
		key := NamespacedName{Namespace: ns, Name: name}
		var dep Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		f.mu.Lock()
		if _, ok := f.deployments[key]; !ok {
			f.mu.Unlock()
			writeNotFound(w, "deployment not found")
			return
		}
		dep.Metadata.ResourceVersion = f.nextRVLocked()
		f.deployments[key] = &dep
		f.materializeDeploymentPodsLocked(&dep)
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &dep)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handleServices(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var svc Service
		_ = json.NewDecoder(r.Body).Decode(&svc)
		f.mu.Lock()
		svc.Metadata.ResourceVersion = f.nextRVLocked()
		if svc.Spec.ClusterIP == "" {
			svc.Spec.ClusterIP = "10.96.0.10"
		}
		f.services[NamespacedName{Namespace: ns, Name: svc.Metadata.Name}] = &svc
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &svc)
	case http.MethodPatch:
		key := NamespacedName{Namespace: ns, Name: name}
		var svc Service
		_ = json.NewDecoder(r.Body).Decode(&svc)
		f.mu.Lock()
		cur, ok := f.services[key]
		if !ok {
			f.mu.Unlock()
			writeNotFound(w, "service not found")
			return
		}
		if svc.Spec.ClusterIP == "" {
			svc.Spec.ClusterIP = cur.Spec.ClusterIP
		}
		svc.Metadata.ResourceVersion = f.nextRVLocked()
		f.services[key] = &svc
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &svc)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handleConfigMaps(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var cm ConfigMap
		_ = json.NewDecoder(r.Body).Decode(&cm)
		f.mu.Lock()
		cm.Metadata.ResourceVersion = f.nextRVLocked()
		f.configMaps[NamespacedName{Namespace: ns, Name: cm.Metadata.Name}] = &cm
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &cm)
	case http.MethodPatch:
		key := NamespacedName{Namespace: ns, Name: name}
		var cm ConfigMap
		_ = json.NewDecoder(r.Body).Decode(&cm)
		f.mu.Lock()
		if _, ok := f.configMaps[key]; !ok {
			f.mu.Unlock()
			writeNotFound(w, "configmap not found")
			return
		}
		cm.Metadata.ResourceVersion = f.nextRVLocked()
		f.configMaps[key] = &cm
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &cm)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handleSecrets(w http.ResponseWriter, r *http.Request, ns, name string) {
	key := NamespacedName{Namespace: ns, Name: name}
	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		sec, ok := f.secrets[key]
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "secret not found")
			return
		}
		writeJSON(w, http.StatusOK, sec)
	case http.MethodPost:
		var sec Secret
		_ = json.NewDecoder(r.Body).Decode(&sec)
		f.putSecret(&sec)
		writeJSON(w, http.StatusCreated, &sec)
	case http.MethodPatch:
		var sec Secret
		_ = json.NewDecoder(r.Body).Decode(&sec)
		f.mu.Lock()
		_, ok := f.secrets[key]
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "secret not found")
			return
		}
		f.putSecret(&sec)
		writeJSON(w, http.StatusOK, &sec)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handlePDBs(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var pdb PodDisruptionBudget
		_ = json.NewDecoder(r.Body).Decode(&pdb)
		f.mu.Lock()
		pdb.Metadata.ResourceVersion = f.nextRVLocked()
		f.pdbs[NamespacedName{Namespace: ns, Name: pdb.Metadata.Name}] = &pdb
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &pdb)
	case http.MethodPatch:
		key := NamespacedName{Namespace: ns, Name: name}
		var pdb PodDisruptionBudget
		_ = json.NewDecoder(r.Body).Decode(&pdb)
		f.mu.Lock()
		if _, ok := f.pdbs[key]; !ok {
			f.mu.Unlock()
			writeNotFound(w, "pdb not found")
			return
		}
		pdb.Metadata.ResourceVersion = f.nextRVLocked()
		f.pdbs[key] = &pdb
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &pdb)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handleCronJobs(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var cj CronJob
		_ = json.NewDecoder(r.Body).Decode(&cj)
		f.mu.Lock()
		cj.Metadata.ResourceVersion = f.nextRVLocked()
		f.cronJobs[NamespacedName{Namespace: ns, Name: cj.Metadata.Name}] = &cj
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &cj)
	case http.MethodPatch:
		key := NamespacedName{Namespace: ns, Name: name}
		var cj CronJob
		_ = json.NewDecoder(r.Body).Decode(&cj)
		f.mu.Lock()
		if _, ok := f.cronJobs[key]; !ok {
			f.mu.Unlock()
			writeNotFound(w, "cronjob not found")
			return
		}
		cj.Metadata.ResourceVersion = f.nextRVLocked()
		f.cronJobs[key] = &cj
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &cj)
	case http.MethodDelete:
		key := NamespacedName{Namespace: ns, Name: name}
		f.mu.Lock()
		_, ok := f.cronJobs[key]
		delete(f.cronJobs, key)
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "cronjob not found")
			return
		}
		writeJSON(w, http.StatusOK, K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handlePods(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		sel := parseLabelSelector(r.URL.Query().Get("labelSelector"))
		f.mu.Lock()
		var items []Pod
		for key, pod := range f.pods {
			if key.Namespace != ns {
				continue
			}
			if matchesLabels(pod.Metadata.Labels, sel) {
				items = append(items, *pod)
			}
		}
		f.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].Metadata.Name < items[j].Metadata.Name })
		writeJSON(w, http.StatusOK, PodList{
			TypeMeta: TypeMeta{APIVersion: "v1", Kind: "PodList"},
			Items:    items,
		})
	case http.MethodDelete:
		key := NamespacedName{Namespace: ns, Name: name}
		f.mu.Lock()
		if _, ok := f.pods[key]; !ok {
			f.mu.Unlock()
			writeNotFound(w, "pod not found")
			return
		}
		delete(f.pods, key)
		f.eventLog.Record("delete-pod:" + name)
		// Simulate StatefulSet recreating the deleted pod from the latest template!
		if f.autoMaterializePods {
			for stsKey, sts := range f.statefulSets {
				if stsKey.Namespace == ns && strings.HasPrefix(name, sts.Metadata.Name+"-") {
					f.pods[key] = podFromTemplate(ns, name, sts.Spec.Template, f.recreatePodReady)
					break
				}
			}
		}
		hook := f.onPodDeleted
		f.mu.Unlock()
		if hook != nil {
			hook(name)
		}
		writeJSON(w, http.StatusOK, K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeKubeAPIServer) handleLeases(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		l, ok := f.leases[NamespacedName{Namespace: ns, Name: name}]
		f.mu.Unlock()
		if !ok {
			writeNotFound(w, "lease not found")
			return
		}
		writeJSON(w, http.StatusOK, l)
	case http.MethodPost:
		var l Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := NamespacedName{Namespace: ns, Name: l.Metadata.Name}
		f.mu.Lock()
		if _, exists := f.leases[key]; exists {
			f.mu.Unlock()
			writeJSON(w, http.StatusConflict, K8sStatus{Reason: "AlreadyExists", Code: 409})
			return
		}
		l.Metadata.ResourceVersion = f.nextRVLocked()
		f.leases[key] = &l
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, &l)
	case http.MethodPut:
		var l Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := NamespacedName{Namespace: ns, Name: name}
		f.mu.Lock()
		if _, exists := f.leases[key]; !exists {
			f.mu.Unlock()
			writeNotFound(w, "lease not found")
			return
		}
		l.Metadata.ResourceVersion = f.nextRVLocked()
		f.leases[key] = &l
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, &l)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func parseLabelSelector(raw string) map[string]string {
	out := make(map[string]string)
	if raw == "" {
		return out
	}
	for _, part := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(part, "=")
		if ok {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func matchesLabels(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}
