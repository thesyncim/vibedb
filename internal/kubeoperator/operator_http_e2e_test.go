package kubeoperator_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

func writeE2EJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeE2ENotFound(w http.ResponseWriter, msg string) {
	writeE2EJSON(w, http.StatusNotFound, kubeoperator.K8sStatus{Status: "Failure", Reason: "NotFound", Code: 404, Message: msg})
}

func (k *e2eKubeServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

	if len(parts) >= 4 && parts[0] == "apis" && parts[1] == kubeoperator.CRDGroup && parts[2] == kubeoperator.CRDVersion {
		k.handleCRD(w, r, parts[3:])
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "apps" && parts[2] == "v1" && parts[3] == "namespaces" {
		ns, res := parts[4], parts[5]
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		switch res {
		case "statefulsets":
			k.handleStatefulSets(w, r, ns, name)
			return
		case "deployments":
			k.handleDeployments(w, r, ns, name)
			return
		}
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "policy" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "poddisruptionbudgets" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		k.handlePDBs(w, r, parts[4], name)
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "batch" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "cronjobs" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		k.handleCronJobs(w, r, parts[4], name)
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "coordination.k8s.io" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "leases" {
		name := ""
		if len(parts) >= 7 {
			name = parts[6]
		}
		k.handleLeases(w, r, parts[4], name)
		return
	}
	if len(parts) >= 4 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "namespaces" {
		ns, res := parts[3], parts[4]
		name := ""
		if len(parts) >= 6 {
			name = parts[5]
		}
		switch res {
		case "services":
			k.handleServices(w, r, ns, name)
			return
		case "configmaps":
			k.handleConfigMaps(w, r, ns, name)
			return
		case "secrets":
			k.handleSecrets(w, r, ns, name)
			return
		case "pods":
			k.handlePods(w, r, ns, name)
			return
		}
	}
	writeE2ENotFound(w, "unknown path: "+r.URL.Path)
}

func (k *e2eKubeServer) handleCRD(w http.ResponseWriter, r *http.Request, tail []string) {
	if r.URL.Query().Get("watch") == "true" {
		k.handleWatch(w, r)
		return
	}
	ns, name, isStatus := "", "", false
	if len(tail) >= 3 && tail[0] == "namespaces" && tail[2] == kubeoperator.CRDPlural {
		ns = tail[1]
		if len(tail) >= 4 {
			name = tail[3]
		}
		if len(tail) >= 5 && tail[4] == "status" {
			isStatus = true
		}
	} else if len(tail) == 1 && tail[0] == kubeoperator.CRDPlural {
		// cluster-wide list
	} else {
		writeE2ENotFound(w, "invalid CRD path")
		return
	}

	switch r.Method {
	case http.MethodGet:
		if name == "" {
			k.mu.Lock()
			var items []kubeoperator.VibeDBCluster
			for key, cl := range k.clusters {
				if ns == "" || key.Namespace == ns {
					items = append(items, *cl.DeepCopy())
				}
			}
			rv := strconv.FormatInt(k.rvCounter, 10)
			k.mu.Unlock()
			writeE2EJSON(w, http.StatusOK, kubeoperator.VibeDBClusterList{
				TypeMeta: kubeoperator.TypeMeta{APIVersion: kubeoperator.CRDAPIVersion, Kind: "VibeDBClusterList"},
				Metadata: kubeoperator.ListMeta{ResourceVersion: rv},
				Items:    items,
			})
			return
		}
		cl := k.getCluster(ns, name)
		if cl == nil {
			writeE2ENotFound(w, "cluster not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, cl)
	case http.MethodPut:
		var incoming kubeoperator.VibeDBCluster
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		cur, ok := k.clusters[key]
		if !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "cluster not found")
			return
		}
		updated := cur.DeepCopy()
		if isStatus {
			updated.Status = incoming.Status
		} else {
			updated.Metadata.Finalizers = incoming.Metadata.Finalizers
			updated.Metadata.Annotations = incoming.Metadata.Annotations
			updated.Spec = incoming.Spec
		}
		updated.Metadata.ResourceVersion = k.nextRVLocked()
		if updated.Metadata.DeletionTimestamp != nil && len(updated.Metadata.Finalizers) == 0 {
			delete(k.clusters, key)
			k.mu.Unlock()
			k.broadcast(kubeoperator.WatchDeleted, updated.DeepCopy())
			writeE2EJSON(w, http.StatusOK, updated)
			return
		}
		k.clusters[key] = updated
		k.mu.Unlock()
		if !isStatus {
			k.broadcast(kubeoperator.WatchModified, updated.DeepCopy())
		}
		writeE2EJSON(w, http.StatusOK, updated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ch := make(chan e2eWatchEvent, 32)
	k.watchMu.Lock()
	id := k.nextWatcherID
	k.nextWatcherID++
	k.watchers[id] = ch
	k.watchMu.Unlock()
	defer func() {
		k.watchMu.Lock()
		delete(k.watchers, id)
		k.watchMu.Unlock()
	}()

	enc := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			if ev.close {
				return
			}
			raw, _ := json.Marshal(ev.obj)
			_ = enc.Encode(map[string]any{"type": ev.evType, "object": json.RawMessage(raw)})
			flusher.Flush()
		}
	}
}

func (k *e2eKubeServer) handleStatefulSets(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		sts, ok := k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "statefulset not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, sts)
	case http.MethodPost:
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: sts.Metadata.Name}] = &sts
		k.materializeStatefulSetLocked(&sts)
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &sts)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		cur, ok := k.statefulSets[key]
		if !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "statefulset not found")
			return
		}
		if cur.Spec.Replicas != nil && sts.Spec.Replicas != nil && *cur.Spec.Replicas != *sts.Spec.Replicas {
			k.log.Record(fmt.Sprintf("sts-scale:%s:%d->%d", name, *cur.Spec.Replicas, *sts.Spec.Replicas))
		}
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[key] = &sts
		k.materializeStatefulSetLocked(&sts)
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &sts)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleDeployments(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		dep, ok := k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "deployment not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, dep)
	case http.MethodPost:
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: dep.Metadata.Name}] = &dep
		cbs := k.materializeDeploymentLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeE2EJSON(w, http.StatusCreated, &dep)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		if _, ok := k.deployments[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "deployment not found")
			return
		}
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[key] = &dep
		cbs := k.materializeDeploymentLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeE2EJSON(w, http.StatusOK, &dep)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleServices(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var svc kubeoperator.Service
		_ = json.NewDecoder(r.Body).Decode(&svc)
		k.mu.Lock()
		svc.Metadata.ResourceVersion = k.nextRVLocked()
		k.services[kubeoperator.NamespacedName{Namespace: ns, Name: svc.Metadata.Name}] = &svc
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &svc)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var svc kubeoperator.Service
		_ = json.NewDecoder(r.Body).Decode(&svc)
		k.mu.Lock()
		if _, ok := k.services[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "service not found")
			return
		}
		svc.Metadata.ResourceVersion = k.nextRVLocked()
		k.services[key] = &svc
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &svc)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleConfigMaps(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var cm kubeoperator.ConfigMap
		_ = json.NewDecoder(r.Body).Decode(&cm)
		k.mu.Lock()
		cm.Metadata.ResourceVersion = k.nextRVLocked()
		k.configMaps[kubeoperator.NamespacedName{Namespace: ns, Name: cm.Metadata.Name}] = &cm
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &cm)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var cm kubeoperator.ConfigMap
		_ = json.NewDecoder(r.Body).Decode(&cm)
		k.mu.Lock()
		if _, ok := k.configMaps[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "configmap not found")
			return
		}
		cm.Metadata.ResourceVersion = k.nextRVLocked()
		k.configMaps[key] = &cm
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &cm)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleSecrets(w http.ResponseWriter, r *http.Request, ns, name string) {
	key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		sec, ok := k.secrets[key]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "secret not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, sec)
	case http.MethodPost:
		var sec kubeoperator.Secret
		_ = json.NewDecoder(r.Body).Decode(&sec)
		k.putSecret(&sec)
		writeE2EJSON(w, http.StatusCreated, &sec)
	case http.MethodPatch:
		var sec kubeoperator.Secret
		_ = json.NewDecoder(r.Body).Decode(&sec)
		k.mu.Lock()
		_, ok := k.secrets[key]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "secret not found")
			return
		}
		k.putSecret(&sec)
		writeE2EJSON(w, http.StatusOK, &sec)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handlePDBs(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var pdb kubeoperator.PodDisruptionBudget
		_ = json.NewDecoder(r.Body).Decode(&pdb)
		k.mu.Lock()
		pdb.Metadata.ResourceVersion = k.nextRVLocked()
		k.pdbs[kubeoperator.NamespacedName{Namespace: ns, Name: pdb.Metadata.Name}] = &pdb
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &pdb)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var pdb kubeoperator.PodDisruptionBudget
		_ = json.NewDecoder(r.Body).Decode(&pdb)
		k.mu.Lock()
		if _, ok := k.pdbs[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "pdb not found")
			return
		}
		pdb.Metadata.ResourceVersion = k.nextRVLocked()
		k.pdbs[key] = &pdb
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &pdb)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleCronJobs(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var cj kubeoperator.CronJob
		_ = json.NewDecoder(r.Body).Decode(&cj)
		k.mu.Lock()
		cj.Metadata.ResourceVersion = k.nextRVLocked()
		k.cronJobs[kubeoperator.NamespacedName{Namespace: ns, Name: cj.Metadata.Name}] = &cj
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &cj)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var cj kubeoperator.CronJob
		_ = json.NewDecoder(r.Body).Decode(&cj)
		k.mu.Lock()
		if _, ok := k.cronJobs[key]; !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "cronjob not found")
			return
		}
		cj.Metadata.ResourceVersion = k.nextRVLocked()
		k.cronJobs[key] = &cj
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &cj)
	case http.MethodDelete:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		_, ok := k.cronJobs[key]
		delete(k.cronJobs, key)
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "cronjob not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handlePods(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		sel := parseSelectorMap(r.URL.Query().Get("labelSelector"))
		k.mu.Lock()
		var items []kubeoperator.Pod
		for key, p := range k.pods {
			if key.Namespace == ns && labelsMatch(p.Metadata.Labels, sel) {
				items = append(items, *p)
			}
		}
		k.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].Metadata.Name < items[j].Metadata.Name })
		writeE2EJSON(w, http.StatusOK, kubeoperator.PodList{
			TypeMeta: kubeoperator.TypeMeta{APIVersion: "v1", Kind: "PodList"},
			Items:    items,
		})
	case http.MethodDelete:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		victim, ok := k.pods[key]
		if !ok {
			k.mu.Unlock()
			writeE2ENotFound(w, "pod not found")
			return
		}
		if pdbErr := k.checkPDBLocked(ns, victim); pdbErr != nil {
			k.mu.Unlock()
			writeE2EJSON(w, http.StatusTooManyRequests, kubeoperator.K8sStatus{
				Status:  "Failure",
				Reason:  "TooManyRequests",
				Code:    http.StatusTooManyRequests,
				Message: pdbErr.Error(),
			})
			return
		}
		delete(k.pods, key)
		k.recordReadyWatermarksLocked(ns)
		k.log.Record("delete-pod:" + name)

		var recreatedImage string
		for stsKey, sts := range k.statefulSets {
			if stsKey.Namespace == ns && strings.HasPrefix(name, sts.Metadata.Name+"-") {
				k.pods[key] = makePodFromTemplate(ns, name, sts.Spec.Template, k.recreateShardReady)
				if len(sts.Spec.Template.Spec.Containers) > 0 {
					recreatedImage = sts.Spec.Template.Spec.Containers[0].Image
				}
				break
			}
		}
		hook := k.onShardRecreated
		k.mu.Unlock()

		if hook != nil && recreatedImage != "" {
			hook(name, recreatedImage)
		}
		writeE2EJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *e2eKubeServer) handleLeases(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		l, ok := k.leases[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeE2ENotFound(w, "lease not found")
			return
		}
		writeE2EJSON(w, http.StatusOK, l)
	case http.MethodPost:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: l.Metadata.Name}
		k.mu.Lock()
		if _, exists := k.leases[key]; exists {
			k.mu.Unlock()
			writeE2EJSON(w, http.StatusConflict, kubeoperator.K8sStatus{Reason: "AlreadyExists", Code: 409})
			return
		}
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusCreated, &l)
	case http.MethodPut:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		if _, exists := k.leases[key]; !exists {
			k.mu.Unlock()
			writeE2ENotFound(w, "lease not found")
			return
		}
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeE2EJSON(w, http.StatusOK, &l)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}
