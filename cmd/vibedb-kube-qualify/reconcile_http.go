package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

func (k *qualifyKubeServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) >= 4 && parts[0] == "apis" && parts[1] == kubeoperator.CRDGroup && parts[2] == kubeoperator.CRDVersion {
		k.handleCRD(w, r, parts[3:])
		return
	}
	if len(parts) >= 6 && parts[0] == "apis" && parts[2] == "v1" && parts[3] == "namespaces" {
		key := kubeoperator.NamespacedName{Namespace: parts[4]}
		if len(parts) >= 7 {
			key.Name = parts[6]
		}
		switch {
		case parts[1] == "apps" && parts[5] == "statefulsets":
			k.handleStatefulSets(w, r, key.Namespace, key.Name)
		case parts[1] == "apps" && parts[5] == "deployments":
			k.handleDeployments(w, r, key.Namespace, key.Name)
		case parts[1] == "policy" && parts[5] == "poddisruptionbudgets":
			var pdb kubeoperator.PodDisruptionBudget
			applyQualifyResource(k, w, r, key, k.pdbs, &pdb, &pdb.Metadata, "pdb not found")
		case parts[1] == "batch" && parts[5] == "cronjobs":
			k.handleCronJobs(w, r, key)
		case parts[1] == "coordination.k8s.io" && parts[5] == "leases":
			k.handleLeases(w, r, key.Namespace, key.Name)
		default:
			writeQualifyNotFound(w, "unknown path")
		}
		return
	}
	if len(parts) >= 5 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "namespaces" {
		key := kubeoperator.NamespacedName{Namespace: parts[3]}
		if len(parts) >= 6 {
			key.Name = parts[5]
		}
		switch parts[4] {
		case "services":
			var svc kubeoperator.Service
			applyQualifyResource(k, w, r, key, k.services, &svc, &svc.Metadata, "service not found")
			return
		case "configmaps":
			var cm kubeoperator.ConfigMap
			applyQualifyResource(k, w, r, key, k.configMaps, &cm, &cm.Metadata, "cm not found")
			return
		case "pods":
			k.handlePods(w, r, key.Namespace, key.Name)
			return
		}
	}
	writeQualifyNotFound(w, "unknown path")
}

func (k *qualifyKubeServer) handleCRD(w http.ResponseWriter, r *http.Request, tail []string) {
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
			writeQualifyJSON(w, http.StatusOK, kubeoperator.VibeDBClusterList{
				TypeMeta: kubeoperator.TypeMeta{APIVersion: kubeoperator.CRDAPIVersion, Kind: "VibeDBClusterList"},
				Metadata: kubeoperator.ListMeta{ResourceVersion: rv},
				Items:    items,
			})
			return
		}
		cl := k.getCluster(ns, name)
		if cl == nil {
			writeQualifyNotFound(w, "cluster not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, cl)
	case http.MethodPut:
		var incoming kubeoperator.VibeDBCluster
		_ = json.NewDecoder(r.Body).Decode(&incoming)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		cur, ok := k.clusters[key]
		if !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "cluster not found")
			return
		}
		updated := cur.DeepCopy()
		if isStatus {
			updated.Status = incoming.Status
		} else {
			updated.Metadata.Finalizers = incoming.Metadata.Finalizers
			updated.Spec = incoming.Spec
		}
		updated.Metadata.ResourceVersion = k.nextRVLocked()
		if updated.Metadata.DeletionTimestamp != nil && len(updated.Metadata.Finalizers) == 0 {
			delete(k.clusters, key)
			k.mu.Unlock()
			k.broadcast(kubeoperator.WatchDeleted, updated.DeepCopy())
			writeQualifyJSON(w, http.StatusOK, updated)
			return
		}
		k.clusters[key] = updated
		k.mu.Unlock()
		if !isStatus {
			k.broadcast(kubeoperator.WatchModified, updated.DeepCopy())
		}
		writeQualifyJSON(w, http.StatusOK, updated)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	ch := make(chan qualifyWatchEvent, 32)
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
			_ = enc.Encode(qualifyWatchFrame{Type: ev.evType, Object: json.RawMessage(raw)})
			flusher.Flush()
		}
	}
}

func (k *qualifyKubeServer) handleStatefulSets(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		sts, ok := k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeQualifyNotFound(w, "sts not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, sts)
	case http.MethodPost:
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[kubeoperator.NamespacedName{Namespace: ns, Name: sts.Metadata.Name}] = &sts
		k.materializeSTSLocked(&sts)
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &sts)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var sts kubeoperator.StatefulSet
		_ = json.NewDecoder(r.Body).Decode(&sts)
		k.mu.Lock()
		cur, ok := k.statefulSets[key]
		if !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "sts not found")
			return
		}
		if cur.Spec.Replicas != nil && sts.Spec.Replicas != nil && *cur.Spec.Replicas != *sts.Spec.Replicas {
			k.log.Record(fmt.Sprintf("sts-scale:%s:%d->%d", name, *cur.Spec.Replicas, *sts.Spec.Replicas))
		}
		sts.Metadata.ResourceVersion = k.nextRVLocked()
		k.statefulSets[key] = &sts
		k.materializeSTSLocked(&sts)
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusOK, &sts)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleDeployments(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodPost:
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[kubeoperator.NamespacedName{Namespace: ns, Name: dep.Metadata.Name}] = &dep
		cbs := k.materializeDeployLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeQualifyJSON(w, http.StatusCreated, &dep)
	case http.MethodPatch:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		var dep kubeoperator.Deployment
		_ = json.NewDecoder(r.Body).Decode(&dep)
		k.mu.Lock()
		if _, ok := k.deployments[key]; !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "deployment not found")
			return
		}
		dep.Metadata.ResourceVersion = k.nextRVLocked()
		k.deployments[key] = &dep
		cbs := k.materializeDeployLocked(&dep)
		k.mu.Unlock()
		for _, cb := range cbs {
			cb()
		}
		writeQualifyJSON(w, http.StatusOK, &dep)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// A create uses the name in the body. An update addresses an existing
// object by URL. Keep version assignment and publication under the same lock.
func applyQualifyResource[T any](
	k *qualifyKubeServer, w http.ResponseWriter, r *http.Request,
	key kubeoperator.NamespacedName, objects map[kubeoperator.NamespacedName]*T,
	obj *T, meta *kubeoperator.ObjectMeta, missing string,
) {
	_ = json.NewDecoder(r.Body).Decode(obj)
	k.mu.Lock()
	meta.ResourceVersion = k.nextRVLocked()
	status := http.StatusOK
	if r.Method == http.MethodPost {
		key.Name = meta.Name
		status = http.StatusCreated
	} else if _, ok := objects[key]; !ok {
		k.mu.Unlock()
		writeQualifyNotFound(w, missing)
		return
	}
	objects[key] = obj
	k.mu.Unlock()
	writeQualifyJSON(w, status, obj)
}

func (k *qualifyKubeServer) handleCronJobs(w http.ResponseWriter, r *http.Request, key kubeoperator.NamespacedName) {
	if r.Method == http.MethodDelete {
		k.mu.Lock()
		_, ok := k.cronJobs[key]
		delete(k.cronJobs, key)
		k.mu.Unlock()
		if !ok {
			writeQualifyNotFound(w, "cronjob not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
		return
	}
	var cj kubeoperator.CronJob
	applyQualifyResource(k, w, r, key, k.cronJobs, &cj, &cj.Metadata, "cronjob not found")
}

func (k *qualifyKubeServer) handlePods(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		var selBuf [8]qualifyLabelPair
		sel := parseQualifyLabelSelector(r.URL.Query().Get("labelSelector"), selBuf[:0])
		k.mu.Lock()
		var items []kubeoperator.Pod
		for key, p := range k.pods {
			if key.Namespace == ns && qualifyLabelsMatchPairs(p.Metadata.Labels, sel) {
				items = append(items, *p)
			}
		}
		k.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].Metadata.Name < items[j].Metadata.Name })
		writeQualifyJSON(w, http.StatusOK, kubeoperator.PodList{
			TypeMeta: kubeoperator.TypeMeta{APIVersion: "v1", Kind: "PodList"},
			Items:    items,
		})
	case http.MethodDelete:
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		victim, ok := k.pods[key]
		if !ok {
			k.mu.Unlock()
			writeQualifyNotFound(w, "pod not found")
			return
		}
		if err := k.checkPDBLocked(ns, victim); err != nil {
			k.mu.Unlock()
			writeQualifyJSON(w, http.StatusTooManyRequests, kubeoperator.K8sStatus{
				Status: "Failure", Reason: "TooManyRequests", Code: http.StatusTooManyRequests, Message: err.Error(),
			})
			return
		}
		delete(k.pods, key)
		k.log.Record("delete-pod:" + name)
		var img string
		for stsKey, sts := range k.statefulSets {
			if stsKey.Namespace == ns && strings.HasPrefix(name, sts.Metadata.Name+"-") {
				k.pods[key] = qualifyPodFromTemplate(ns, name, sts.Spec.Template, k.recreateShardReady)
				if len(sts.Spec.Template.Spec.Containers) > 0 {
					img = sts.Spec.Template.Spec.Containers[0].Image
				}
				break
			}
		}
		hook := k.onShardRecreated
		k.mu.Unlock()
		if hook != nil && img != "" {
			hook(name, img)
		}
		writeQualifyJSON(w, http.StatusOK, kubeoperator.K8sStatus{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *qualifyKubeServer) handleLeases(w http.ResponseWriter, r *http.Request, ns, name string) {
	switch r.Method {
	case http.MethodGet:
		k.mu.Lock()
		l, ok := k.leases[kubeoperator.NamespacedName{Namespace: ns, Name: name}]
		k.mu.Unlock()
		if !ok {
			writeQualifyNotFound(w, "lease not found")
			return
		}
		writeQualifyJSON(w, http.StatusOK, l)
	case http.MethodPost:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: l.Metadata.Name}
		k.mu.Lock()
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusCreated, &l)
	case http.MethodPut:
		var l kubeoperator.Lease
		_ = json.NewDecoder(r.Body).Decode(&l)
		key := kubeoperator.NamespacedName{Namespace: ns, Name: name}
		k.mu.Lock()
		l.Metadata.ResourceVersion = k.nextRVLocked()
		k.leases[key] = &l
		k.mu.Unlock()
		writeQualifyJSON(w, http.StatusOK, &l)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}
