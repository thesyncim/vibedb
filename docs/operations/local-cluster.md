# Run a local RF3 cluster

[Documentation](../README.md) / [Operations](README.md) / Local cluster

This guide starts a three-node VibeDB cluster on a single machine, writes a row through `psql`, restarts every process, and verifies that the row survives. Each process holds one of the three voting replicas (RF3) of every Raft group, so a write is acknowledged only after at least two of the three persist it to disk.

Use this setup to explore the cluster SQL endpoint or test an application against it. It does not exercise failover, because the supervisor stops all three processes as soon as any one exits; for leader kills and quorum loss, run the [separate process test](node-failure.md#verify-restart-behavior-locally).

**Run on a trusted host only.** The loopback PostgreSQL listener accepts user `local` without TLS or a password, and binds only to literal loopback addresses.

## Prerequisites

- macOS or Linux with Go 1.27 or later, and `psql`.
- A free loopback port for SQL. This page uses `127.0.0.1:7432`.
- An absolute path for the cluster root, short enough that
  `<root>/node-1/pg-ddl.sock` stays under the Unix socket path limit
  (104 bytes on macOS, 108 on Linux). `mktemp -d /tmp/vdb.XXXXXX` fits.
- Two terminals: one for the supervisor, one for `psql`.

## 1. Build the binaries

From the repository root:

```sh
mkdir -p ./bin
go build -o ./bin/vibedb ./cmd/vibedb
go build -o ./bin/vibedb-shard ./cmd/vibedb-shard
```

Both commands produce no output on success. By default, `vibedb cluster dev` looks for `vibedb-shard` alongside itself and then on `PATH`; pass `--shard-binary <path>` to point at a different build.

## 2. Start the cluster

In the first terminal, allocate an empty root directory and launch the supervisor. Keep this shell open so step 4 can reuse `$root`.

```sh
root=$(mktemp -d /tmp/vdb.XXXXXX)
./bin/vibedb cluster dev \
  --replicas 3 \
  --physical-nodes 3 \
  --root "$root" \
  --pg-listen 127.0.0.1:7432
```

The supervisor stays in the foreground. It is ready when it prints one
line:

```text
VibeDB development RF3 physical cluster ready: 127.0.0.1:23837 (3 nodes)
```

The address printed on that line is **not** the SQL port; it is node 1's [native endpoint](../api/native-tcp.md), which requires mutual TLS on a port chosen during the first start (your port number will differ). Connect `psql` to the `--pg-listen` address instead. The ready line indicates that all three `vibedb-shard serve-node` processes have reported ready (each hosting a replica of the catalog, request ledger, and data groups alongside its own gateway), while node 1 additionally runs the controller and owns the PostgreSQL listener.

### If the start fails

When startup fails, the supervisor prints the reason to standard error and exits:

| Message | Cause | Fix |
| --- | --- | --- |
| `cluster dev: reserve requested listener "127.0.0.1:7432": listen tcp 127.0.0.1:7432: bind: address already in use` | Another process has the SQL port. | Choose another `--pg-listen` port, or stop that process. |
| `cluster dev: acquire supervisor ownership: ... another supervisor owns this directory` | A supervisor is already running on this root. | Use that cluster, or stop it with Ctrl-C first. |
| `cluster dev: vibedb: invalid local development cluster` with nothing after it | The root is relative, or it is a non-empty directory that is not a cluster root, or it holds a cluster created with a different `--replicas` or `--physical-nodes`. | Pass an absolute path to an empty directory, or repeat the options the root was created with. |
| `... cluster root is too long for the PostgreSQL DDL Unix socket` | The root path is too long. | Use a shorter path, such as one under `/tmp`. |
| `... PostgreSQL endpoints must be distinct literal loopback addresses` | `--pg-listen` names a host name or a non-loopback address. | Use `127.0.0.1:<port>` or `[::1]:<port>`. |
| `cluster dev: --physical-nodes requires 3 or 6 for RF3` | Another process count was requested. | Use 3 or 6. |
| `cluster dev: development cluster readiness timeout` | A node did not report ready within 30 seconds. | Start again with `--diagnostics-on-exit`. It prints the last 64 KiB of each node's log. Then see [troubleshooting](troubleshooting.md). |
| `cluster dev: physical node 2 exited before cluster readiness` | A node process stopped during startup. The lines after it are that node's last output. | Read that output, then see [troubleshooting](troubleshooting.md). |

## 3. Write and read with `psql`

In the second terminal, connect to the SQL port:

```sh
psql -X -At -v ON_ERROR_STOP=1 'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable'
```

Run these statements once:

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

`psql` prints a tag for each statement and then the row:

```text
CREATE TABLE
INSERT 0 1
"employee-0001"|"Ada"|"Platform"|1|true
```

Text values appear in JSON quotes because the endpoint returns [JSON-typed results by default](../api/pgwire.md#try-it-with-psql). Meanwhile, the supervisor terminal logs table provisioning:

```text
development DDL preparing table="employees"
development DDL prepared table="employees"; reloading 3 nodes
```

`INSERT 0 1` confirms durability across a majority of the row's Raft group: the gateway sends that tag only after at least two replicas have persisted the write in their logs on disk.

| Symptom | Cause |
| --- | --- |
| `Connection refused` | The supervisor has not printed its ready line, or you connected to another port. |
| `server closed the connection unexpectedly` | You connected to the address on the ready line. That is the native endpoint. Use the `--pg-listen` address. |
| `CREATE TABLE` or `INSERT` fails with `53100` | The volume holding the root is at least 92% used or has under 256 MiB free, the nodes' [disk hard reserve](../reference/limits.md#before-starting-the-process). Free space, or put `--root` on another volume. To change the thresholds on a disposable cluster, pass `--node-disk-hard-reserve-pct`, `--node-disk-soft-pressure-pct` or `--node-disk-min-free-bytes` on every start; the root does not retain them. |

A `CREATE TABLE` that fails (for example while its Raft group is being provisioned) leaves no partial state behind; its name remains available, subsequent `CREATE TABLE` statements succeed, and the cluster restarts cleanly.

As on an embedded session, `<->`, `<=>`, `<#>`, and the vector distance functions require `CREATE EXTENSION vector` first (otherwise they fail with SQLSTATE `42883`). `CREATE EXTENSION` and `DROP EXTENSION` update the cluster catalog rather than a single listener: enabling `vector` on any `--pg-listens` address makes distance queries such as `SELECT id, vibe <-> '[1,0,0]' FROM v2` available on every address (in autocommit and inside `BEGIN`) and across restarts. A duplicate `CREATE EXTENSION vector` fails with `42710` on every address, `DROP EXTENSION` on an extension that is not enabled fails with `42704`, and an unknown extension name fails with `0A000`; `IF NOT EXISTS` and `IF EXISTS` convert the first two into no-ops. After `DROP EXTENSION` returns, the originating address rejects the operators immediately, while peer addresses do so as soon as they observe the new catalog generation (within roughly one second).

Roles are likewise stored in the cluster catalog rather than per endpoint, so `CREATE ROLE`, `ALTER ROLE`, `DROP ROLE`, `GRANT`, `REVOKE`, and `ALTER ROLE ... SET` executed on any `--pg-listens` address apply cluster-wide and survive restarts. A login, privilege check, or `SET ROLE` referencing a newly added role or grant re-reads the catalog before failing and therefore succeeds immediately. Conversely, after `REVOKE`, `DROP ROLE`, or a password change returns, every address rejects the old privilege, membership, or login within roughly one second of commit; listings such as `pg_roles` and `ALTER ROLE ... SET` defaults can lag by up to a second on peer addresses. Any address unable to reach the catalog group refuses logins and statements from sessions carrying a role with SQLSTATE `57P03` (see [Roles on several gateways](../design/security.md#roles-on-several-gateways)).

Views and `ANALYZE` statistics follow the same cluster-catalog model. A view created on one address becomes queryable everywhere immediately because a statement referencing an unseen relation re-reads the catalog before returning `42P01`. A `CREATE VIEW` reusing a name already taken on another address fails with `42P07`, and name collisions between views and tables fail with `42P07` on every address. `DROP VIEW` and `CREATE OR REPLACE VIEW` take effect immediately on the issuing address and within about one second of commit on peer addresses (including for previously prepared statements), and views persist across restarts. Each view and each table's statistics is stored as its own catalog entry of at most 4 MiB, indexed from the catalog head alongside tables. `ANALYZE` on one address propagates planner statistics to every address as it refreshes its catalog generation, and `DROP TABLE` deletes them.

## 4. Stop everything and restart

1. Leave `psql` with `\q`.
2. Press Ctrl-C in the first terminal; the supervisor shuts down all three nodes and exits silently with status `0`, after which `psql` connections fail with `Connection refused`.
3. Start the cluster again on the same root:

   ```sh
   ./bin/vibedb cluster dev --replicas 3 --physical-nodes 3 \
     --root "$root" --pg-listen 127.0.0.1:7432
   ```

   The ready line prints the same native address recorded in the root. You may omit `--pg-listen` when restarting because the root retains the SQL endpoint; supplying a different address fails with `PostgreSQL endpoints differ from retained node configuration`.
4. Reconnect and repeat only the `SELECT`:

   ```sql
   SELECT id, name, team, score, active FROM employees WHERE id = 'employee-0001';
   ```

   ```text
   "employee-0001"|"Ada"|"Platform"|1|true
   ```

That row is served from files persisted under `$root/node-1`, `node-2`, and `node-3`, with no process surviving the restart.

## Change the cluster shape

Choose the options below when initializing the root; `--replicas` and `--physical-nodes` cannot be changed later.

| Goal | Option |
| --- | --- |
| Give every node a SQL port | Replace `--pg-listen` with `--pg-listens 127.0.0.1:7432,127.0.0.1:7532,127.0.0.1:7632`. Pass exactly one address per node; otherwise the start fails with `--pg-listens needs exactly 3 endpoints`. |
| [Scrape metrics](observability.md#prometheus-metrics-healthz-readyz) | Add `--metrics-http-listens 127.0.0.1:9090,127.0.0.1:9091,127.0.0.1:9092`. Each address serves `/healthz`, `/readyz` and `/metrics`. The root does not remember this option, so pass it on every start. While it runs, `vibedb cluster doctor --cluster-root <root>` checks those addresses. |
| Spread the groups over six processes | Set `--physical-nodes 6`, and give six addresses to either list option. |
| Create a table before the first connection | Pass [`--table-schema <file.sql>`](../reference/cli.md#cluster-dev). |

With the metrics option, a healthy node answers like this:

```console
$ curl -s http://127.0.0.1:9090/healthz
{"status":"ok"}
$ curl -s http://127.0.0.1:9090/readyz
{"status":"ready"}
```

### Read-authority policy

On Linux, a newly created RF3 root enables quorum read authority by default, allowing a leader to serve strong reads without a Raft round while holding a grant of at most 500 ms measured on `CLOCK_BOOTTIME`. Roots created under the earlier policy 1 keep its 5-second grant. Because macOS lacks a qualified elapsed clock, every strong read there confirms leadership via `ReadIndex`. The root persists whichever policy was chosen; see [reads, leases and time](../design/reads-and-time.md#read-authority) for details.

To force `ReadIndex` on Linux as well, pass `--read-authority=false` on the initial start. Passing `--read-authority=true` on macOS fails with `explicit read authority requires a qualified elapsed clock`. Omit the flag on subsequent restarts, because passing a value that conflicts with the root fails with `read authority flag differs from retained cluster policy`.

## What the root holds

The supervisor creates the root directory with mode `0700`. Never attach a root directory to a bug report, as it contains private keys.

| Path | Contents |
| --- | --- |
| `cluster.vibejson` | The cluster's shape, ports and file locations. A restart reads it. |
| `node-1/`, `node-2/`, `node-3/` | Each node's Raft log, replicated groups and gateway state. |
| `roots.pem`, `node-<n>-cert.pem`, `node-<n>-key.pem` | A private certificate authority and seven identities: three nodes, their three gateways and one client. |
| `authorization-policy.vibejson` | Which identity may do what. |
| `durable-ack-key`, `wal-key-source` | The key the gateways derive acknowledgement keys from, and key material for the nodes' logs. |
| `catalog.vibejson`, `tables.vibejson`, `table-*.vibejson` | The table catalog, and one set of files per table created through SQL. |
| `backups/` | Node 1's backup repository. |
| `.supervisor.lock` | Held while a supervisor runs on this root. |

The generated certificates remain valid for 30 days from initial creation and are reused across restarts, so treat development roots as disposable. Because the generated client identity can only read and write data, create an operator identity with [`vibedb cluster init-operator`](scaling.md) before running topology, membership, or backup commands.

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go) parses the options, prints the ready line and supervises the nodes.
- [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) lays out the root and validates the listener addresses.
- [cmd/vibedb/cluster_dev_ddl.go](../../cmd/vibedb/cluster_dev_ddl.go) provisions a table created through SQL.
- [cmd/vibedb/cluster_dev_read_authority.go](../../cmd/vibedb/cluster_dev_read_authority.go) chooses and records the read-authority policy.
- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) is the node process.
- [internal/gatewayruntime/pgwire_ddl_process_test.go](../../internal/gatewayruntime/pgwire_ddl_process_test.go) starts this cluster from built binaries and runs DDL and writes through the SQL port.
