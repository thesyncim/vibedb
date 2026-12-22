# Run a local RF3 cluster

[Documentation](../README.md) / [Operations](README.md) / Local cluster

Start three VibeDB processes on your own machine, write a row through
`psql`, stop every process and check that the row is still there after a
restart. Each process holds one of the three voting copies (RF3) of every
Raft group, so a write is acknowledged only after two of the three
have it on disk.

Use this page to try the cluster endpoint or to test an application against
it. It does not test failover: the supervisor stops all three processes as
soon as one exits. For a leader kill and quorum loss, run the
[separate process test](node-failure.md#verify-restart-behavior-locally).

**Use a trusted machine.** The PostgreSQL listener accepts user `local`
without a password or TLS, and only on a literal loopback address.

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

Both commands print nothing on success. `vibedb cluster dev` looks for
`vibedb-shard` beside itself, then on `PATH`. Pass `--shard-binary <path>`
to use another build.

## 2. Start the cluster

In the first terminal, create an empty root and start the supervisor. Keep
the shell open: the restart in step 4 reuses `$root`.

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

The address on that line is **not** the SQL port. It is node 1's
[native endpoint](../api/native-tcp.md), which uses mutual TLS and a port
the supervisor picked on the first start. Your port will differ. Connect `psql` to the `--pg-listen`
address you chose. The line means all three `vibedb-shard serve-node`
processes reported ready. Each one hosts a replica of the catalog, the
request ledger and the data groups, and runs its own gateway. Node 1 also
runs the controller and owns the PostgreSQL listener.

### If the start fails

The supervisor writes the reason to standard error and exits.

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

Text comes back in JSON quotes because the endpoint sends
[JSON-typed results by default](../api/pgwire.md#try-it-with-psql). The
first terminal also logs the table being provisioned:

```text
development DDL preparing table="employees"
development DDL prepared table="employees"; reloading 3 nodes
```

`INSERT 0 1` is the acknowledgement this exercise is about. The gateway
sends it only after a majority of the row's Raft group has the
write in its log on disk.

| Symptom | Cause |
| --- | --- |
| `Connection refused` | The supervisor has not printed its ready line, or you connected to another port. |
| `server closed the connection unexpectedly` | You connected to the address on the ready line. That is the native endpoint. Use the `--pg-listen` address. |
| `INSERT` fails with `53100` and `disk free-space floor breached`, while `CREATE TABLE` succeeds | The volume holding the root is at least 92% used or has under 256 MiB free, the nodes' [disk hard reserve](../reference/limits.md#before-starting-the-process). `cluster dev` has no option to change it. Free space, or put `--root` on another volume. |

A `CREATE TABLE` that fails, for example while its Raft group is
being provisioned, leaves nothing behind. Its name stays free, later
`CREATE TABLE` statements work, and the cluster restarts normally.

`<->`, `<=>`, `<#>` and the vector distance functions need
`CREATE EXTENSION vector` first, as on an embedded session. Before that
they fail with SQLSTATE `42883`.

`CREATE EXTENSION` and `DROP EXTENSION` change the cluster catalog, not
one endpoint. Run `CREATE EXTENSION vector` on any `--pg-listens`
address and a distance such as `SELECT id, vibe <-> '[1,0,0]' FROM v2`
works on every address, in autocommit and inside `BEGIN`, and still
works after the cluster restarts. A second `CREATE EXTENSION vector`
fails with `42710` on every address. `DROP EXTENSION` of an extension
that is not enabled fails with `42704`, and an unknown name fails with
`0A000`. `IF NOT EXISTS` and `IF EXISTS` turn the first two into no-ops.
After `DROP EXTENSION` returns, the address that ran it refuses the
operators at once. The other addresses refuse them as soon as they read
the new catalog generation, within about a second.

Roles are cluster catalog state too. `CREATE ROLE`, `ALTER ROLE`,
`DROP ROLE`, `GRANT`, `REVOKE` and `ALTER ROLE ... SET` on any
`--pg-listens` address apply on every address and survive a restart; no
address keeps its own copy. A login, privilege check or `SET ROLE` that
names a role or privilege another address just added re-reads the
catalog before it refuses, so it succeeds at once. When `REVOKE`,
`DROP ROLE` or a password change returns, about a second after it commits,
every address refuses the old privilege, membership or login. Listings such
as `pg_roles` and `ALTER ROLE ... SET` defaults can be up to a second old on
the other addresses. An address that cannot reach the catalog group refuses
logins and the statements of sessions with a role, with `57P03`; see
[Roles on several gateways](../design/security.md#roles-on-several-gateways).

Views and `ANALYZE` statistics are cluster catalog state as well. A view
created on one address can be queried on every address at once: a
statement that names a relation the address has not seen re-reads the
catalog before it fails with `42P01`. `CREATE VIEW` of a name another
address already used fails with `42P07`. `DROP VIEW` and
`CREATE OR REPLACE VIEW` apply on every address when they return, about a
second after they commit if they took a definition away, also to statements prepared before. Views survive
a restart. A table cannot take a view's name,
nor a view a table's: either fails with `42P07` on every address. Each
view, and each table's statistics, is its own catalog value of at most
4 MiB; the catalog head lists them, as it lists tables. `ANALYZE` on one address gives every
address its planner statistics as soon as that address reads the new
catalog generation, and `DROP TABLE` removes them.

## 4. Stop everything and restart

1. Leave `psql` with `\q`.
2. Press Ctrl-C in the first terminal. The supervisor stops the three
   nodes and exits with status 0 without printing anything. A `psql`
   connection attempt now fails with `Connection refused`.
3. Start the cluster again on the same root:

   ```sh
   ./bin/vibedb cluster dev --replicas 3 --physical-nodes 3 \
     --root "$root" --pg-listen 127.0.0.1:7432
   ```

   The ready line shows the same native address as before, because the
   root records it. You may leave out `--pg-listen` on a restart. The root
   remembers the SQL address, and a different one is refused with
   `PostgreSQL endpoints differ from retained node configuration`.
4. Reconnect and repeat only the `SELECT`:

   ```sql
   SELECT id, name, team, score, active FROM employees WHERE id = 'employee-0001';
   ```

   ```text
   "employee-0001"|"Ada"|"Platform"|1|true
   ```

The row was read from files under `$root/node-1`, `node-2` and `node-3`.
No process survived the restart.

## Change the cluster shape

Choose these when you create the root. `--replicas` and `--physical-nodes`
cannot change afterwards.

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

On Linux, a new RF3 root enables quorum read authority: a leader may serve
a strong read without a Raft round while it holds a grant of at most
5 seconds, measured on `CLOCK_BOOTTIME`. On macOS there is no qualified
clock, so every strong read confirms leadership with `ReadIndex`. The root
records the choice. See
[reads, leases and time](../design/reads-and-time.md#read-authority).

Pass `--read-authority=false` on the first start to use `ReadIndex` on
Linux too. `--read-authority=true` on macOS fails with `explicit read
authority requires a qualified elapsed clock`. On a restart, omit the flag.
A value that disagrees with the root is refused with `read authority flag
differs from retained cluster policy`.

## What the root holds

The supervisor creates the root with mode `0700`. Never attach it to a bug
report: it holds private keys.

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

The certificates are valid for 30 days from the first start, and a restart
reuses them. Treat a development root as disposable.

The generated client identity may only read and write data. For topology,
membership or backup commands, create an operator identity with
[`vibedb cluster init-operator`](scaling.md).

## Source map

- [cmd/vibedb/cluster_dev.go](../../cmd/vibedb/cluster_dev.go) parses the options, prints the ready line and supervises the nodes.
- [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) lays out the root and validates the listener addresses.
- [cmd/vibedb/cluster_dev_ddl.go](../../cmd/vibedb/cluster_dev_ddl.go) provisions a table created through SQL.
- [cmd/vibedb/cluster_dev_read_authority.go](../../cmd/vibedb/cluster_dev_read_authority.go) chooses and records the read-authority policy.
- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) is the node process.
- [internal/gatewayruntime/pgwire_ddl_process_test.go](../../internal/gatewayruntime/pgwire_ddl_process_test.go) starts this cluster from built binaries and runs DDL and writes through the SQL port.
