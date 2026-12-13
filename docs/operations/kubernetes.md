# Kubernetes RF3 qualification lane and reconciling operator

[Documentation](../README.md) / [Operations](README.md) / Kubernetes

VibeDB ships both a disposable Kind qualification lane
(`deploy/kubernetes/qualify-kind.sh`, 4-node Kind cluster with pinned K8s
`v1.34.8`) and a Kubernetes reconciling controller (`vibedb-operator reconcile`,
`internal/kubeoperator`) for `VibeDBCluster` custom resources. One-shot
subcommands (`bootstrap`, `render`, `validate`, `prepare`, `prepare-gateway`,
`restore-group`, `adopt-restore`) produce test PKI, deterministic manifests,
per-ordinal volume state, and restored roots; `reconcile` runs a full watch
loop with leader election, quorum-safe rolling upgrades (wired to
`UpgradeControlClient`), safe scaling, TLS certificate expiry checks, and
scheduled backup/restore convergence. Raft and the replicated catalog retain
consensus and topology authority.

## Topology and checks

| Workload | Replicas | PVC | Role |
| --- | ---: | ---: | --- |
| `vibedb-catalog`, `vibedb-ledger`, `vibedb-data` | 3 each | `20Gi` | Standalone `serve-rf3` per group replica |
| `vibedb-gateway` | 1 | `1Gi` | Gateway + session journal |
| Learner template | 0 | — | Static scaffold |

The script verifies deterministic manifest render/validate, in-cluster DNS for
all 10 Pods, an authenticated sequenced write + 128 reads (p99 ≤1 s, max ≤5 s),
rolling restart of every StatefulSet, exact write replay, preserved PVC UIDs,
and per-process RSS/storage/WAL bounds. Note: this per-replica `serve-rf3`
layout differs from the multi-group `serve-node` physical-node layout.

## Run locally

Requires Linux, Go 1.27+, Docker, `kind` (`v0.32.0`), `kubectl`, `timeout`, and
`base64`:

```sh
go install sigs.k8s.io/kind@v0.32.0
evidence_dir="$(mktemp -d "$PWD/.artifacts/kubernetes-rf3.XXXXXXXX")"
VIBEDB_KUBE_EVIDENCE_DIR="$evidence_dir" ./deploy/kubernetes/qualify-kind.sh
```

Set `GOEXPERIMENT=nosimd` for portable builds. Delete the temporary work
directory containing disposable 7-day test PKI after inspection.

To render and validate manifests without Docker/Kind:

```sh
state_dir="$(mktemp -d)" && chmod 0700 "$state_dir"
./bin/vibedb-operator bootstrap -namespace vibedb-test -state-dir "$state_dir" > bootstrap.yaml
./bin/vibedb-operator render -namespace vibedb-test -image vibedb:kube-qualification \
  -bootstrap-state-dir "$state_dir" > topology.yaml
./bin/vibedb-operator validate -manifest topology.yaml
```

## Security and limitations

- Distroless non-root image (`UID/GID 65532`), dropped capabilities, seccomp
  `RuntimeDefault`, read-only Secrets/ConfigMaps, PDBs, and shard anti-affinity.
- Reconciling operator convergence, quorum-safe rolling upgrades, scaling, TLS
  rotation, and backup/restore lifecycle are covered by E2E tests in
  `internal/kubeoperator` (`reconciler_test.go`, `operator_upgrade_e2e_test.go`)
  and `cmd/vibedb-kube-qualify` (`reconcile_qualify_test.go`). The Kind lane
  (`kubernetes-rf3` job in `.github/workflows/ci.yml`) does **not** exercise
  CPU/memory limits, NetworkPolicies, production PKI, or multi-zone failure
  qualification.

## Source map

- [deploy/kubernetes/qualify-kind.sh](../../deploy/kubernetes/qualify-kind.sh) · [Dockerfile](../../deploy/kubernetes/Dockerfile) · [cmd/vibedb-operator/](../../cmd/vibedb-operator) · [internal/kubeoperator/render.go](../../internal/kubeoperator/render.go) · [internal/kubeoperator/reconciler.go](../../internal/kubeoperator/reconciler.go) · [internal/kubeoperator/upgrade_control.go](../../internal/kubeoperator/upgrade_control.go)
