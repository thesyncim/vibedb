package kubeoperator_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

// e2eKubeServer is an in-process Kubernetes API server that actively ENFORCES
// PodDisruptionBudgets on every pod deletion and simulates realistic StatefulSet
// (OnDelete) and Deployment (RollingUpdate) pod rollouts.
type e2eKubeServer struct {
	server *httptest.Server

	mu           sync.Mutex
	rvCounter    int64
	clusters     map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster
	statefulSets map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet
	deployments  map[kubeoperator.NamespacedName]*kubeoperator.Deployment
	services     map[kubeoperator.NamespacedName]*kubeoperator.Service
	configMaps   map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap
	secrets      map[kubeoperator.NamespacedName]*kubeoperator.Secret
	pdbs         map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget
	cronJobs     map[kubeoperator.NamespacedName]*kubeoperator.CronJob
	pods         map[kubeoperator.NamespacedName]*kubeoperator.Pod
	leases       map[kubeoperator.NamespacedName]*kubeoperator.Lease

	recreateShardReady       bool
	holdSecondGatewayUpgrade bool
	onShardRecreated         func(podName, image string)
	onGatewayUpdated         func(podName, image string)
	log                      *e2eEventLog

	pdbRejections            atomic.Int64
	minObservedReadyShards   int32
	minObservedReadyGateways int32

	watchMu       sync.Mutex
	watchers      map[int]chan e2eWatchEvent
	nextWatcherID int
}

type e2eWatchEvent struct {
	evType kubeoperator.WatchEventType
	obj    any
	close  bool
}

func newE2EKubeServer(t *testing.T, log *e2eEventLog) *e2eKubeServer {
	t.Helper()
	k := &e2eKubeServer{
		clusters:                 make(map[kubeoperator.NamespacedName]*kubeoperator.VibeDBCluster),
		statefulSets:             make(map[kubeoperator.NamespacedName]*kubeoperator.StatefulSet),
		deployments:              make(map[kubeoperator.NamespacedName]*kubeoperator.Deployment),
		services:                 make(map[kubeoperator.NamespacedName]*kubeoperator.Service),
		configMaps:               make(map[kubeoperator.NamespacedName]*kubeoperator.ConfigMap),
		secrets:                  make(map[kubeoperator.NamespacedName]*kubeoperator.Secret),
		pdbs:                     make(map[kubeoperator.NamespacedName]*kubeoperator.PodDisruptionBudget),
		cronJobs:                 make(map[kubeoperator.NamespacedName]*kubeoperator.CronJob),
		pods:                     make(map[kubeoperator.NamespacedName]*kubeoperator.Pod),
		leases:                   make(map[kubeoperator.NamespacedName]*kubeoperator.Lease),
		watchers:                 make(map[int]chan e2eWatchEvent),
		recreateShardReady:       true,
		minObservedReadyShards:   100,
		minObservedReadyGateways: 100,
		log:                      log,
	}
	k.server = httptest.NewServer(http.HandlerFunc(k.serveHTTP))
	t.Cleanup(func() {
		k.dropWatches()
		k.server.Close()
	})
	return k
}

func (k *e2eKubeServer) client(t *testing.T) *kubeoperator.HTTPKubeClient {
	t.Helper()
	c, err := kubeoperator.NewHTTPKubeClient(kubeoperator.KubeClientConfig{
		BaseURL:        k.server.URL,
		RequestTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHTTPKubeClient: %v", err)
	}
	return c
}

func (k *e2eKubeServer) nextRVLocked() string {
	k.rvCounter++
	return strconv.FormatInt(k.rvCounter, 10)
}

func (k *e2eKubeServer) putCluster(cl *kubeoperator.VibeDBCluster) {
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
	evType := kubeoperator.WatchAdded
	if existed {
		evType = kubeoperator.WatchModified
	}
	k.broadcast(evType, cp.DeepCopy())
}

func (k *e2eKubeServer) updateClusterSpec(ns, name string, mutate func(*kubeoperator.VibeDBCluster)) {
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

func (k *e2eKubeServer) markDeleting(ns, name string) {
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

func (k *e2eKubeServer) getCluster(ns, name string) *kubeoperator.VibeDBCluster {
	k.mu.Lock()
	defer k.mu.Unlock()
	if cl, ok := k.clusters[kubeoperator.NamespacedName{Namespace: ns, Name: name}]; ok {
		return cl.DeepCopy()
	}
	return nil
}

func (k *e2eKubeServer) putSecret(sec *kubeoperator.Secret) {
	k.mu.Lock()
	defer k.mu.Unlock()
	cp := *sec
	cp.Metadata = sec.Metadata.DeepCopy()
	cp.Metadata.ResourceVersion = k.nextRVLocked()
	cp.Data = make(map[string][]byte, len(sec.Data))
	for key, val := range sec.Data {
		cp.Data[key] = append([]byte(nil), val...)
	}
	k.secrets[kubeoperator.NamespacedName{Namespace: cp.Metadata.Namespace, Name: cp.Metadata.Name}] = &cp
}

func (k *e2eKubeServer) setPodReady(ns, name string, ready bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	pod, ok := k.pods[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
	if !ok {
		return
	}
	if ready {
		pod.Status.Phase = "Running"
		pod.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionTrue}}
	} else {
		pod.Status.Phase = "Pending"
		pod.Status.Conditions = []kubeoperator.PodCondition{{Type: "Ready", Status: kubeoperator.ConditionFalse}}
	}
}

func (k *e2eKubeServer) finishHeldGatewayUpgrade(ns, depName string) {
	k.mu.Lock()
	k.holdSecondGatewayUpgrade = false
	dep := k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: depName}]
	var callbacks []func()
	if dep != nil && dep.Spec.Replicas != nil {
		for i := 0; i < int(*dep.Spec.Replicas); i++ {
			podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
			key := kubeoperator.NamespacedName{Namespace: ns, Name: podName}
			k.pods[key] = makePodFromTemplate(ns, podName, dep.Spec.Template, true)
			if k.onGatewayUpdated != nil && len(dep.Spec.Template.Spec.Containers) > 0 {
				img := dep.Spec.Template.Spec.Containers[0].Image
				fn := k.onGatewayUpdated
				callbacks = append(callbacks, func() { fn(podName, img) })
			}
		}
	}
	k.mu.Unlock()
	for _, cb := range callbacks {
		cb()
	}
}

func (k *e2eKubeServer) broadcast(evType kubeoperator.WatchEventType, obj any) {
	k.watchMu.Lock()
	defer k.watchMu.Unlock()
	for _, ch := range k.watchers {
		select {
		case ch <- e2eWatchEvent{evType: evType, obj: obj}:
		default:
		}
	}
}

func (k *e2eKubeServer) dropWatches() {
	k.watchMu.Lock()
	defer k.watchMu.Unlock()
	for id, ch := range k.watchers {
		select {
		case ch <- e2eWatchEvent{close: true}:
		default:
		}
		delete(k.watchers, id)
	}
}

func (k *e2eKubeServer) recordReadyWatermarksLocked(ns string) {
	var readyShards, readyGateways int32
	for key, p := range k.pods {
		if key.Namespace != ns {
			continue
		}
		if podIsReady(p) {
			switch p.Metadata.Labels[kubeoperator.LabelComponent] {
			case "shard":
				readyShards++
			case "gateway":
				readyGateways++
			}
		}
	}
	if readyShards > 0 && readyShards < k.minObservedReadyShards {
		k.minObservedReadyShards = readyShards
	}
	if readyGateways > 0 && readyGateways < k.minObservedReadyGateways {
		k.minObservedReadyGateways = readyGateways
	}
}

func (k *e2eKubeServer) checkPDBLocked(ns string, victim *kubeoperator.Pod) error {
	if !podIsReady(victim) {
		return nil
	}
	for pdbKey, pdb := range k.pdbs {
		if pdbKey.Namespace != ns || pdb.Spec.Selector == nil || pdb.Spec.MinAvailable == nil {
			continue
		}
		if !labelsMatch(victim.Metadata.Labels, pdb.Spec.Selector.MatchLabels) {
			continue
		}
		var readyCount int32
		for podKey, p := range k.pods {
			if podKey.Namespace != ns {
				continue
			}
			if labelsMatch(p.Metadata.Labels, pdb.Spec.Selector.MatchLabels) && podIsReady(p) {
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

func (k *e2eKubeServer) materializeStatefulSetLocked(sts *kubeoperator.StatefulSet) []func() {
	if sts.Spec.Replicas == nil {
		return nil
	}
	desired := int(*sts.Spec.Replicas)
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", sts.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: sts.Metadata.Namespace, Name: podName}
		if _, exists := k.pods[key]; exists {
			continue
		}
		k.pods[key] = makePodFromTemplate(sts.Metadata.Namespace, podName, sts.Spec.Template, true)
	}
	for key := range k.pods {
		if key.Namespace != sts.Metadata.Namespace || !strings.HasPrefix(key.Name, sts.Metadata.Name+"-") {
			continue
		}
		if ord := podOrdinalSuffix(key.Name); ord >= desired {
			delete(k.pods, key)
		}
	}
	return nil
}

func (k *e2eKubeServer) materializeDeploymentLocked(dep *kubeoperator.Deployment) []func() {
	if dep.Spec.Replicas == nil {
		return nil
	}
	desired := int(*dep.Spec.Replicas)
	var callbacks []func()
	for i := 0; i < desired; i++ {
		podName := fmt.Sprintf("%s-%d", dep.Metadata.Name, i)
		key := kubeoperator.NamespacedName{Namespace: dep.Metadata.Namespace, Name: podName}
		existing, existed := k.pods[key]
		if existed && k.holdSecondGatewayUpgrade && i == 1 {
			// Intentionally hold gateway-1 on the old image until released so tests
			// verify the reconciler waits for all gateways before Finalize.
			if len(existing.Spec.Containers) > 0 && len(dep.Spec.Template.Spec.Containers) > 0 &&
				existing.Spec.Containers[0].Image != dep.Spec.Template.Spec.Containers[0].Image {
				continue
			}
		}
		prevImage := ""
		if existed && len(existing.Spec.Containers) > 0 {
			prevImage = existing.Spec.Containers[0].Image
		}
		k.pods[key] = makePodFromTemplate(dep.Metadata.Namespace, podName, dep.Spec.Template, true)
		if len(dep.Spec.Template.Spec.Containers) > 0 {
			newImage := dep.Spec.Template.Spec.Containers[0].Image
			if existed && newImage != prevImage && k.onGatewayUpdated != nil {
				fn := k.onGatewayUpdated
				pName, img := podName, newImage
				callbacks = append(callbacks, func() { fn(pName, img) })
			}
		}
	}
	for key := range k.pods {
		if key.Namespace != dep.Metadata.Namespace || !strings.HasPrefix(key.Name, dep.Metadata.Name+"-") {
			continue
		}
		if ord := podOrdinalSuffix(key.Name); ord >= desired {
			delete(k.pods, key)
		}
	}
	return callbacks
}

func makePodFromTemplate(ns, name string, tmpl kubeoperator.PodTemplateSpec, ready bool) *kubeoperator.Pod {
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
		Status: kubeoperator.PodStatus{
			Phase:      phase,
			Conditions: []kubeoperator.PodCondition{{Type: "Ready", Status: cond}},
		},
	}
}

func podIsReady(p *kubeoperator.Pod) bool {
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

func podOrdinalSuffix(name string) int {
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

func parseSelectorMap(raw string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		if k, v, ok := strings.Cut(part, "="); ok {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func labelsMatch(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}
