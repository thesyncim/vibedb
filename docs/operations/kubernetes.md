# Test VibeDB on Kubernetes

[Documentation](../README.md) / [Operations](README.md) / Kubernetes

Choose the smallest test that answers your question.

- To check YAML and bootstrap settings, [render manifests locally](#render-without-a-cluster).
- To exercise DNS, persistence and restart behavior, run the disposable
  [four-node Kind cluster](#run-locally). Keep its test credentials private.
- For a `VibeDBCluster` resource, [inspect the operator](../../internal/kubeoperator/).
  `vibedb-operator reconcile` coordinates changes to desired state, including
  scaling and upgrades. Raft and the replicated catalog determine membership.

## Topology and checks

| Workload | Replicas | PVC | Role |
| --- | ---: | ---: | --- |
| `vibedb-catalog`, `vibedb-ledger`, `vibedb-data` | 3 each | `20Gi` | Standalone `serve-rf3` per group replica |
| `vibedb-gateway` | 1 | `1Gi` | Gateway + session journal |
| Learner template | 0 | — | Static scaffold |

The script checks that repeated renders match and validates the manifests.
It resolves all ten Pods through cluster DNS, issues an authenticated
sequenced write and measures 128 reads. The read thresholds are one
second at p99 and five seconds maximum.

After rolling every StatefulSet, it replays the original write, verifies
that PVC identities survived and checks process RSS, storage and WAL
usage. Each replica here runs `serve-rf3`. Repeat your measurements
separately for a multi-group `serve-node` deployment.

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

Running it again with the same `-state-dir` prints the same identities:
the state directory, not the command, owns them. `render` writes the
topology: one Namespace, five StatefulSets, six Services and four
PodDisruptionBudgets. `validate` prints nothing and exits with status 0
when the manifest is one it could have rendered. Anything else gives

```text
vibedb-operator: kubeoperator: invalid rendered manifest
```

and exit status 2. A successful validation checks the rendered manifest
only. The live test is what exercises DNS and storage. The work directory
holds private keys, so delete it when finished.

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
