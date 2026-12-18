# Run a local RF3 cluster

[Documentation](../README.md) / [Operations](README.md) / Local cluster

This exercise answers one question. Does a row acknowledged by a three-voter
cluster survive a complete process restart? You will need two terminals.
The first runs the supervisor. The second runs a PostgreSQL client.

**Use a trusted machine.** The development listener accepts local clients
without authentication or TLS. Keep it on loopback. The supervisor stops
every child if one exits. For a failover test, use the
[separate process tests](node-failure.md#verify-restart-behavior-locally).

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

Wait for this line before connecting.

```text
VibeDB development RF3 physical cluster ready: 127.0.0.1:7432 (3 nodes)
```

Each of the three `serve-node` processes hosts replicas of the catalog,
request ledger and built-in data groups. Node 1 runs the controller.
To change the exercise, make these choices before startup.

| Goal | Option |
| --- | --- |
| Connect to every node | Replace `--pg-listen` with `--pg-listens 127.0.0.1:7432,127.0.0.1:7532,127.0.0.1:7632`. |
| [Scrape metrics](observability.md#prometheus-metrics-healthz-readyz) | Add `--metrics-http-listens 127.0.0.1:9090,127.0.0.1:9091,127.0.0.1:9092` on each launch. |
| Spread groups over six processes | Set `--physical-nodes 6`. Supply one endpoint per process if using either list option. |

### Read-authority policy

On Linux, fresh RF3 clusters enable quorum read authority (`CLOCK_BOOTTIME`,
5 s grant, ~6.11 s restart quarantine) automatically; macOS uses `ReadIndex`.
Override on first start with `--read-authority=false` or `--read-authority=true`
(omit on restart to reuse the recorded policy). See
[reads, leases, and time](../design/reads-and-time.md#read-authority).

## 3. Write and read via `psql`

In a second terminal, connect and run the SQL once.

```sh
psql -X -At -v ON_ERROR_STOP=1 'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable'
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

With the default JSON wire encoding, the last line should be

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

Keep the root private (mode `0700`). It contains keys as well as
`cluster.vibejson`, `authorization-policy.vibejson`, `durable-ack-key`,
`wal-key-source`, `node-<n>/`, `backups/` and `.supervisor.lock`.
Never attach this directory to a bug report.

The generated client identity grants only `data_read` and `data_write`.
For `topology`, `membership` or `backup`, provision an operator with
[`vibedb cluster init-operator`](scaling.md).

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go), [cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go), [cluster_dev_ddl.go](../../cmd/vibedb/cluster_dev_ddl.go)
- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go)
