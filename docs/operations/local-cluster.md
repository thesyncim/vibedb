# Run a local RF3 cluster

[Documentation](../README.md) / [Operations](README.md) / Local cluster

Run three processes on one machine, insert a row through `psql` and read it
after a restart. Keep the listener on loopback. It trusts local clients.
If one child exits, the supervisor stops the others.

## Prerequisites

- macOS or Linux with Go 1.27+ and `psql`.
- A short absolute root path (≤ ~80 chars so `<root>/node-1/pg-ddl.sock` fits
  within Unix socket limits).
- A free loopback SQL port (e.g. `127.0.0.1:7432`).

## 1. Build binaries

```sh
mkdir -p ./bin
go build -o ./bin/vibedb ./cmd/vibedb
go build -o ./bin/vibedb-shard ./cmd/vibedb-shard
```

Keep both executables in the same directory. Each node includes a gateway.
If you have an older launch script, remove `--gateway-binary` and replace
`--nodes` with `--replicas`. Use `--physical-nodes` to choose how many
processes host the replicas.

## 2. Start the cluster

Create an empty root in the first terminal. Write logs elsewhere and
leave the shell open so you can reuse the path on restart.

```sh
root=$(mktemp -d /tmp/vdb.XXXXXX)
./bin/vibedb cluster dev \
  --replicas 3 \
  --physical-nodes 3 \
  --root "$root" \
  --pg-listen 127.0.0.1:7432
```

Wait for `VibeDB development RF3 physical cluster ready: 127.0.0.1:<port> (3 nodes)`.
This starts 3 `serve-node` processes hosting the catalog, request-ledger, and
built-in data RF3 groups, with node 1 as controller and loopback SQL on
`127.0.0.1:7432` (user `local`, DB `vibedb`, no TLS). Use `--pg-listens
127.0.0.1:7432,127.0.0.1:7532,127.0.0.1:7632` for SQL on all nodes,
`--metrics-http-listens 127.0.0.1:9090,127.0.0.1:9091,127.0.0.1:9092` for each
node's [`/metrics`](observability.md#prometheus-metrics-healthz-readyz), or
`--physical-nodes 6` for a 6-node cluster.

### Read-authority policy

On Linux, fresh RF3 clusters enable quorum read authority (`CLOCK_BOOTTIME`,
5 s grant, ~6.11 s restart quarantine) automatically; macOS uses `ReadIndex`.
Override on first start with `--read-authority=false` or `--read-authority=true`
(omit on restart to reuse the recorded policy). See
[reads, leases, and time](../design/reads-and-time.md#read-authority).

## 3. Write and read via `psql`

In a second terminal, connect and run the SQL once.

```sh
psql 'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable'
```

```sql
CREATE TABLE employees (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  team TEXT NOT NULL,
  score INTEGER NOT NULL,
  active BOOLEAN NOT NULL
);
INSERT INTO employees (id, name, team, score, active)
VALUES ('employee-0001', 'Ada', 'Platform', 1, true);
SELECT id, name, team, score, active FROM employees WHERE id = 'employee-0001';
```

The default wire format returns JSON values. With `psql -At` the row looks
like this.

```text
"employee-0001"|"Ada"|"Platform"|1|true
```

## 4. Stop and verify restart

Exit `psql` with `\q`. Press Ctrl-C in the first terminal and wait for the
supervisor to exit. Restart with the saved root and the same binaries.

```sh
./bin/vibedb cluster dev --replicas 3 --physical-nodes 3 \
  --root "$root" --pg-listen 127.0.0.1:7432
```

Wait for readiness, reconnect from the second terminal and repeat only
the `SELECT`. Check that the same row comes back. For startup failures,
add `--diagnostics-on-exit` and check the [troubleshooting guide](troubleshooting.md).

To provision an empty table at startup, see [`--table-schema`](../reference/cli.md#cluster-dev).
Use the [wire endpoint](../api/pgwire.md) to test application migrations.

## Root layout and limitations

`<root>` is `0700` and contains private keys (`cluster.vibejson`,
`authorization-policy.vibejson`, `durable-ack-key`, `wal-key-source`,
`node-<n>/`, `backups/`, `.supervisor.lock`)—never share it in bug reports.

- Single host only; if any node exits, the supervisor stops all nodes.
- Generated client identity has `data_read`/`data_write` only (use
  `vibedb cluster init-operator` for `topology`/`membership`/`backup`).

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go), [cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go), [cluster_dev_ddl.go](../../cmd/vibedb/cluster_dev_ddl.go)
- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go)
