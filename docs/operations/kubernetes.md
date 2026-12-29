# Test VibeDB on Kubernetes

[Documentation](../README.md) / [Operations](README.md) / Kubernetes

Choose the smallest test that answers your question.

- To check YAML and bootstrap settings, [render manifests locally](#render-without-a-cluster).
- To exercise DNS, persistence and restart behavior, run the disposable
  [four-node Kind cluster](#run-locally). Keep its test credentials private.
- For a `VibeDBCluster` resource, [inspect the operator](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/kubeoperator).
  `vibedb-operator reconcile` coordinates changes to desired state, including
  scaling and upgrades. Raft and the replicated catalog determine membership.

## Topology and checks

| Workload | Replicas | PVC | Role |
| --- | ---: | ---: | --- |
| `vibedb-catalog`, `vibedb-ledger`, `vibedb-data` | 3 each | `20Gi` | Standalone `serve-rf3` per group replica |
| `vibedb-gateway` | 1 | `1Gi` | Gateway + session journal |
| Learner template | 0 | — | Static scaffold |

The qualification script verifies that repeated renders produce identical output and validates the generated manifests. Against the running cluster, it resolves all ten Pods over cluster DNS, submits an authenticated sequenced write, and measures 128 reads against latency thresholds of 1 second at p99 and 5 seconds maximum.

After performing a rolling restart of every StatefulSet, the script replays the original write, confirms that PVC identities persist across restarts, and records process RSS, storage usage, and WAL consumption. Because each replica in this topology runs as a standalone `serve-rf3` process, repeat performance and sizing measurements separately for multi-group `serve-node` deployments.

## Run locally

Requires Linux, Go 1.27+, Docker, `kind` (`v0.32.0`), `kubectl`, `timeout`, and
`base64`:

```sh
go install sigs.k8s.io/kind@v0.32.0
mkdir -p .artifacts
evidence_dir="$(mktemp -d "$PWD/.artifacts/kubernetes-rf3.XXXXXXXX")"
VIBEDB_KUBE_EVIDENCE_DIR="$evidence_dir" ./deploy/kubernetes/qualify-kind.sh
```

Set `GOEXPERIMENT=nosimd` for portable builds. Delete the temporary work
directory containing disposable 7-day test PKI after inspection.

### Render without a cluster

Use a private working directory for the generated credentials and YAML.
The following commands require neither Docker nor Kind.

```sh
mkdir -p bin
go build -o ./bin/vibedb-operator ./cmd/vibedb-operator
work="$(mktemp -d)" || exit 1
state_dir="$work/state"
mkdir -m 0700 "$state_dir" || exit 1
./bin/vibedb-operator bootstrap -namespace vibedb-test -state-dir "$state_dir" > "$work/bootstrap.yaml"
./bin/vibedb-operator render -namespace vibedb-test -image vibedb:kube-qualification \
  -bootstrap-state-dir "$state_dir" > "$work/topology.yaml"
./bin/vibedb-operator validate -manifest "$work/topology.yaml"
```

`bootstrap` writes the Secrets and ConfigMaps to standard output and
reports the identities it minted on standard error:

```text
shard-node-ids=<nine 32-hex IDs, comma-separated>
gateway-node=<32 hex>
client-node=<32 hex>
```

Re-running `bootstrap` against the same `-state-dir` reproduces the same identities because the state directory owns them. `render` emits one Namespace, five StatefulSets, six Services, and four PodDisruptionBudgets. `validate` produces no output and exits with status `0` when the manifest matches what `render` can produce; otherwise it exits with status `2` and prints:

```text
vibedb-operator: kubeoperator: invalid rendered manifest
```

Validation checks manifest structure only; DNS resolution and persistent storage behavior are exercised by the live Kind test. Because the temporary work directory contains private keys, remove it once inspection is complete.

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

- deploy/kubernetes/qualify-kind.sh · Dockerfile · [cmd/vibedb-operator/](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-operator) · [internal/kubeoperator/render.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/kubeoperator/render.go) · [internal/kubeoperator/reconciler.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/kubeoperator/reconciler.go) · [internal/kubeoperator/upgrade_control.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/kubeoperator/upgrade_control.go)
