package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

type qualifyLabelPair struct {
	key string
	val string
}

func parseQualifyLabelSelector(raw string, dst []qualifyLabelPair) []qualifyLabelPair {
	for _, part := range strings.Split(raw, ",") {
		if lk, lv, ok := strings.Cut(part, "="); ok {
			dst = append(dst, qualifyLabelPair{
				key: strings.TrimSpace(lk),
				val: strings.TrimSpace(lv),
			})
		}
	}
	return dst
}

type qualifyWatchFrame struct {
	Type   kubeoperator.WatchEventType `json:"type"`
	Object json.RawMessage             `json:"object"`
}

type qualifyKubeServer struct {
	server *httptest.Server

	mu           sync.Mutex
	rvCounter    int64
	clusters     map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster
	statefulSets map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet
	deployments  map[kubeoperator.NamespacedName]*kubeoperator.Deployment
	services     map[kubeoperator.NamespacedName]*kubeoperator.Service
	configMaps   map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap
	pdbs         map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget
	cronJobs     map[kubeoperator.NamespacedName]*kubeoperator.CronJob
	pods         map[kubeoperator.NamespacedName]*kubeoperator.Pod
	leases       map[kubeoperator.NamespacedName]*kubeoperator.Lease

	recreateShardReady bool
	onShardRecreated   func(podName, image string)
	onGatewayUpdated   func(podName, image string)
	log                *qualifyEventLog
	pdbRejections      atomic.Int64

	watchMu       sync.Mutex
	watchers      map[int]chan qualifyWatchEvent
	nextWatcherID int
}

type qualifyWatchEvent struct {
	evType kubeoperator.WatchEventType
	obj    any
	close  bool
}

func newQualifyKubeServer(log *qualifyEventLog) *qualifyKubeServer {
	ks := &qualifyKubeServer{
		clusters:           make(map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster),
		statefulSets:       make(map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet),
		deployments:        make(map[kubeoperator.NamespacedName]*kubeoperator.Deployment),
		services:           make(map[kubeoperator.NamespacedName]*kubeoperator.Service),
		configMaps:         make(map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap),
		pdbs:               make(map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget),
		cronJobs:           make(map[kubeoperator.NamespacedName]*kubeoperator.CronJob),
		pods:               make(map[kubeoperator.NamespacedName]*kubeoperator.Pod),
		leases:             make(map[kubeoperator.NamespacedName]*kubeoperator.Lease),
		watchers:           make(map[int]chan qualifyWatchEvent),
		recreateShardReady: true,
		log:                log,
	}
	ks.server = httptest.NewServer(http.HandlerFunc(ks.serveHTTP))
	return ks
}

func (k *qualifyKubeServer) close() {
	k.watchMu.Lock()
	for id, ch := range k.watchers {
		select {
		case ch <- qualifyWatchEvent{close: true}:
		default:
		}
		delete(k.watchers, id)
	}
	k.watchMu.Unlock()
	k.server.Close()
}

func (k *qualifyKubeServer) nextRVLocked() string {
	k.rvCounter++
	return strconv.FormatInt(k.rvCounter, 10)
}

func (k *qualifyKubeServer) putCluster(cl *kubeoperator.VibeDBCluster) {
	k.mu.Lock()
	cp := cl.DeepCopy()
	if cp.Metadata.UID == "" {
		cp.Metadata.UID = "uid-" + cp.Metadata.Namespace + "-" + cp.Metadata.Name
	}
	if cp.Metadata.Generation == 0 {
		cp.Metadata.Generation = 1
	}
	cp.Metadata.ResourceVersion = k.nextRVLocked()
	key := kubeoperator.NamespacedName{Namespace: cp.Metadata.Namespace, Name: cp.Metadata.Name}
	_, existed := k.clusters[key]
	k.clusters[key] = cp
	k.mu.Unlock()
	ev := kubeoperator.WatchAdded
	if existed {
		ev = kubeoperator.WatchModified
	}
	k.broadcast(ev, cp.DeepCopy())
}

func (k *qualifyKubeServer) updateClusterSpec(ns, name string, mutate func(*kubeoperator.VibeDBCluster)) {
	k.mu.Lock()
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	cur := k.clusters[key].DeepCopy()
	mutate(cur)
	cur.Metadata.Generation++
	cur.Metadata.ResourceVersion = k.nextRVLocked()
	k.clusters[key] = cur
	k.mu.Unlock()
	k.broadcast(kubeoperator.WatchModified, cur.DeepCopy())
}

func (k *qualifyKubeServer) markDeleting(ns, name string) {
	k.mu.Lock()
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	cur := k.clusters[key].DeepCopy()
	now := time.Now().UTC()
	cur.Metadata.DeletionTimestamp = &now
	cur.Metadata.ResourceVersion = k.nextRVLocked()
	k.clusters[key] = cur
	k.mu.Unlock()
	k.broadcast(kubeoperator.WatchModified, cur.DeepCopy())
}

func (k *qualifyKubeServer) getCluster(ns, name string) *kubeoperator.VibeDBCluster {
	k.mu.Lock()
	defer k.mu.Unlock()
	if cl, ok := k.clusters[kubeoperator.NamespacedName{Namespace: ns, Name: name}]; ok {
		return cl.DeepCopy()
	}
	return nil
}

func (k *qualifyKubeServer) setPodReady(ns, name string, ready bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	p, ok := k.pods[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
	if !ok {
		return
	}
	if ready {
		p.Status.Phase = "Running"
		p.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionTrue}}
	} else {
		p.Status.Phase = "Pending"
		p.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionFalse}}
	}
}

func (k *qualifyKubeServer) broadcast(evType kubeoperator.WatchEventType, obj any) {
	k.watchMu.Lock()
	defer k.watchMu.Unlock()
	for _, ch := range k.watchers {
		select {
		case ch <- qualifyWatchEvent{evType: evType, obj: obj}:
		default:
		}
	}
}

func (k *qualifyKubeServer) checkPDBLocked(ns string, victim *kubeoperator.Pod) error {
	if !qualifyPodReady(victim) {
		return nil
	}
	for pdbKey, pdb := range k.pdbs {
		if pdbKey.Namespace != ns || pdb.Spec.Selector == nil || pdb.Spec.MinAvailable == nil {
			continue
		}
		if !qualifyLabelsMatch(victim.Metadata.Labels, pdb.Spec.Selector.MatchLabels) {
			continue
		}
		var readyCount int32
		for podKey, p := range k.pods {
			if podKey.Namespace == ns && qualifyLabelsMatch(p.Metadata.Labels, pdb.Spec.Selector.MatchLabels) && qualifyPodReady(p) {
				readyCount++
			}
		}
		if readyCount-1 < pdb.Spec.MinAvailable.IntVal {
			k.pdbRejections.Add(1)
			return fmt.Errorf("PDB %s violation: ready=%d would drop to %d < minAvailable=%d",
				pdb.Metadata.Name, readyCount, readyCount-1, pdb.Spec.MinAvailable.IntVal)
		}
	}
	return nil
}

func (k *qualifyKubeServer) materializeSTSLocked(sts *kubeoperator.StatefulSet) {
	if sts.Spec.Replicas == nil {
		return
	}
	desired := int(*sts.Spec.Replicas)
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", sts.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: sts.Metadata.Namespace, Name: podName}
		if _, exists := k.pods[key]; exists {
			continue
		}
		k.pods[key] = qualifyPodFromTemplate(sts.Metadata.Namespace, podName, sts.Spec.Template, true)
	}
	for key := range k.pods {
		if key.Namespace != sts.Metadata.Namespace || !strings.HasPrefix(key.Name, sts.Metadata.Name+"-") {
			continue
		}
		if ord := qualifyPodOrdinal(key.Name); ord >= desired {
			delete(k.pods, key)
		}
	}
}

func (k *qualifyKubeServer) materializeDeployLocked(dep *kubeoperator.Deployment) []func() {
	if dep.Spec.Replicas == nil {
		return nil
	}
	desired := int(*dep.Spec.Replicas)
	var cbs []func()
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: dep.Metadata.Namespace, Name: podName}
		prev, existed := k.pods[key]
		prevImg := ""
		if existed && len(prev.Spec.Containers) > 0 {
			prevImg = prev.Spec.Containers[0].Image
		}
		k.pods[key] = qualifyPodFromTemplate(dep.Metadata.Namespace, podName, dep.Spec.Template, true)
		if existed && len(dep.Spec.Template.Spec.Containers) > 0 {
			newImg := dep.Spec.Template.Spec.Containers[0].Image
			if newImg != prevImg && k.onGatewayUpdated != nil {
				fn := k.onGatewayUpdated
				pName, img := podName, newImg
				cbs = append(cbs, func() { fn(pName, img) })
			}
		}
	}
	return cbs
}

func qualifyPodFromTemplate(ns, name string, tmpl kubeoperator.PodTemplateSpec, ready bool) *kubeoperator.Pod {
	meta := tmpl.Metadata.DeepCopy()
	meta.Name = name
	meta.Namespace = ns
	cond := kubeoperator.ConditionFalse
	phase := "Pending"
	if ready {
		cond = kubeoperator.ConditionTrue
		phase = "Running"
	}
	containers := make([]kubeoperator.Container, len(tmpl.Spec.Containers))
	copy(containers, tmpl.Spec.Containers)
	return &kubeoperator.Pod{
		TypeMeta: kubeoperator.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		Metadata: meta,
		Spec:     kubeoperator.PodSpec{Containers: containers},
		Status:   kubeoperator.PodStatus{Phase: phase, Conditions: []kubeoperator.PodCondition{{Type: "Ready", Status: cond}}},
	}
}

func qualifyPodReady(p *kubeoperator.Pod) bool {
	if p == nil || p.Metadata.DeletionTimestamp != nil || p.Status.Phase != "Running" {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" {
			return c.Status == kubeoperator.ConditionTrue
		}
	}
	return false
}

func qualifyPodOrdinal(name string) int {
	cut := strings.LastIndexByte(name, '-')
	if cut < 0 || cut == len(name)-1 {
		return -1
	}
	n, err := strconv.Atoi(name[cut+1:])
	if err != nil {
		return -1
	}
	return n
}

func qualifyLabelsMatchPairs(labels map[string]string, sel []qualifyLabelPair) bool {
	for _, p := range sel {
		if labels[p.key] != p.val {
			return false
		}
	}
	return true
}

func qualifyLabelsMatch(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func writeQualifyJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeQualifyNotFound(w http.ResponseWriter, msg string) {
	writeQualifyJSON(w, http.StatusNotFound, kubeoperator.K8sStatus{Status: "Failure", Reason: "NotFound", Code: 404, Message: msg})
}
