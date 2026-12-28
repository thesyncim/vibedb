# Multi-host voter placement for online promotion

[Online promotion](online-promotion.md) · [Failure domains](local-promotion.md#check-before-you-move)

With `cluster promote --serve`, voters can be distributed across three hosts:
the candidate executes voter 1 and supervises voters 2 and 3 over private
launcher pipes, with every voter keeping its own Raft log and tables without
shared storage.

By default, remote receivers exit when their launcher disconnects. Passing
`--serve` to both remote **receiver** commands keeps them running
independently so that, once both persist the activation decision, they can
elect a leader and keep serving reads and writes even if the candidate host is
lost (clients must reconnect to a surviving endpoint). This requires two live
voters with intact original disks and peer connectivity. Surviving a crash
between the ownership claim and delivery of the decision additionally requires
[ledger recovery](#recover-a-missing-activation-decision), and surviving a
crash between source release and claim requires receiver `--standby` (earlier
failures still require the candidate workspace; lost voter disks are not
replaced automatically).

## Prepare the hosts

- Install matching `vibedb` and `vibedb-shard` binaries under a trusted
  service account with a private workspace at the identical absolute path on
  all three hosts (sizing the candidate for the source image plus three seed
  copies, and each remote host for its voter plus incoming seed).
- Use canonical IPv4 addresses and decimal ports without leading zeros; the
  manifest validator verifies all endpoints against one placement.
- Allocate a distinct private IPv4 address and six consecutive TCP ports per
  host with full mutual reachability (serving Raft peers, native shard
  traffic, snapshots, control, gateway control, and the native frontend from
  the base port upward). The cluster mints its own TLS identities during
  preparation.
- Supply an absolute path to a candidate-side launcher that starts the remote
  receiver, authenticates both ends, encrypts traffic, and forwards binary
  stdin/stdout verbatim—no PTY, no stdout banners (route diagnostics to
  stderr), and closing receiver stdin on disconnect. Because this private pipe
  carries data, member credentials, and the shared acknowledgment key with no
  extra authentication layer, transport security depends entirely on the
  launcher.

## Configure the candidate

The first listed address belongs to the candidate; the supervisor invokes the
launcher once per remote voter per startup with voter number (`2` or `3`) and
the absolute path of the private RF3 root:

```sh
export VIBEDB_PROMOTION_VOTERS=10.10.1.1:21000,10.10.1.2:21000,10.10.1.3:21000
export VIBEDB_PROMOTION_LAUNCHER=/opt/vibedb/launch-voter
```

With preconfigured SSH aliases and pinned host keys, a launcher targeting
`/srv/vibedb/move` looks like:

```sh
#!/bin/sh
set -eu
case "$1" in
  2) host=voter-two ;;
  3) host=voter-three ;;
  *) exit 2 ;;
esac
# Only pass a generated directory name through the remote shell.
suffix=${2#/srv/vibedb/move/rf3-}
case "$suffix" in ''|*[!0-9a-f]*) exit 2 ;; esac
exec ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes "$host" \
  /opt/vibedb/vibedb cluster promote --receive-voter "$1" \
  --root "/srv/vibedb/move/rf3-$suffix" --shard-binary /opt/vibedb/vibedb-shard
```

To expose local PostgreSQL listeners on each host, omit `--pg-listen` and set
`VIBEDB_PROMOTION_PG_LISTENS=127.0.0.1:25431,127.0.0.1:25432,127.0.0.1:25433`;
because these development listeners accept unauthenticated local traffic, keep
them disabled on hosts with untrusted local users. Run the
[online promotion command](online-promotion.md) with the same workspace path
and `--serve`, preserving placement and listener settings on every restart
(`--receive-voter` is exclusively for the launcher).

## Keep serving after candidate loss

Adding `--serve` to the remote receiver command decouples receiver lifetime
from the candidate (the candidate's own `--serve` flag does not affect remote
receivers). Run each receiver under a host service manager that survives
transport disconnect rather than a remote shell that kills its process group
on logout. Without ledger recovery, a receiver disconnected before activation
exits without opening SQL; after activation, stopping the candidate leaves
independent receivers running. Send `SIGTERM` for planned shutdown, stopping
a receiver before restarting its launcher against that disk (the workspace
lock stays held while running), and keep the original local writer fenced.

## Recover a missing activation decision

Place a linearizable handoff ledger outside the candidate failure domain, and
on **each receiver** point `VIBEDB_LEDGER_CERT` and `VIBEDB_LEDGER_KEY` at
host-local credentials authorized to read `vibedb_handoffs` (trusting the
ledger server certificate via system roots; the launcher never forwards
candidate secrets). Append the candidate's ledger endpoint and handoff name to
the receiver command:

```sh
--serve --ledger control.example.org:8443 --handoff orders-move
```

If the pipe closes after preflight and before the complete activation message
arrives, the receiver makes up to five attempts over mutual TLS to verify the
decision, validate the original seed and position, persist the active job, and
release its serving gate (during an election, the gateway retries the
authoritative admission read for up to 15 seconds).

Those flags alone only confirm an existing claim. Adding `--standby` to
**both receiver commands** (with `SELECT` and `UPDATE` privileges on
`vibedb_handoffs`, operating under the candidate's original job ID) allows
either standby to complete the claim if the supervisor dies before source
release—though only the source may fence or release its position.

Before advertising readiness for each quorum-verified position, the
supervisor registers that position under `rf3/<job ID>` (reusing the
registration on repeated polls). The receiver verifies seed and checkpoint,
derives the ticket from the handoff name and recorded position, and reads the
ticket holder; only `released` or `fenced` permits a conditional ownership
update, and both receivers must confirm the same winner (the position row
alone never authorizes serving).

Retain both the position row and final ticket for recovery. During continuous
catch-up, the remote supervisor retires the prior ticket only while it remains
`ready` and the same publisher delivered a newer verified cut, guarding any
fence, release, or winner with a conditional delete. After reconnecting, the
supervisor reads the durable owner position to reconstruct the prior ticket
before advancing (if a committed delete lost its reply, the absent ticket
permits retry, while the position update still checks the exact old value; new
seeds or competing candidates may leave older rows with no time-based expiry).

If the supervisor crashes between a Raft acknowledgment and advancing the
owner row, a standby can repair the registration given a complete checkpoint
from the supervisor, an existing position for the same owner and seed, and a
source fence or release at that exact checkpoint—conditionally advancing the
position and rechecking ownership while leaving the previous `ready` ticket
intact. A `ready` ticket, conflicting winner, or unreachable ledger keeps SQL
closed, and if no survivor received the final checkpoint and the ledger lacks
that position, the original workspace must be resumed.

### When the launcher stops sending data

On Linux and macOS, a `--serve --standby` receiver checks the ledger after two
seconds of input silence following preflight (including mid-frame stalls)
using its last synced checkpoint. Silence only triggers the check—SQL stays
closed until the ledger proves ownership and the active job is saved, and any
delayed activation from the supervisor is acknowledged only after the local
SQL gate opens. Each idle check runs under a two-second budget, reusing one
authenticated connection after a clean "not ready" reply to reread both
registration and holder (`ClaimPoll.ResumeClaim` reuses lookup keys and cursor
storage for unchanged checkpoints, while changed registrations run full
position validation; socket deadlines span both reads, and transport failures
discard the connection). Other platforms and non-standby receivers still
require EOF to initiate recovery.

### If the ledger is unreachable

After EOF or during independent restart, a standby runs batches of five
attempts; if the last error is a network error or dropped stream, it waits two
seconds and retries indefinitely (holding the workspace lock until stopped or
connectivity returns).

When the ticket for the standby's exact synced checkpoint reads `ready`, the
prepared standby holds the workspace and polls every 100 ms for the first 15
seconds, 500 ms until one minute, and two seconds thereafter (sharing one
reusable timer per standby across backoff and transport retries). The owner
row must hold that checkpoint or an earlier position on the same seed (left
untouched until the source fences or releases the exact checkpoint), keeping
SQL closed until a fence or release lets the standby race for ownership. Stop
the receiver before resuming the supervisor on that disk if abandoning the
handoff. Missing registrations and conflicting digests never extend the wait,
different winners and protocol errors stop recovery immediately, and receivers
without `--standby` keep the five-attempt cap.

## Restart both standbys without the supervisor

If both standby processes stop while their disks remain intact, start them
concurrently on their original hosts using each host's voter number and exact
absolute RF3 root path:

```sh
vibedb cluster promote --resume-voter 2 --root "$RF3_ROOT" \
  --shard-binary /opt/vibedb/vibedb-shard --serve --standby \
  --ledger control.example.org:8443 --handoff orders-move
```

This mode requires the same TLS credentials and handoff ledger and reads no
launcher stdin; configure the service manager to restart on transient ledger
or peer outages. It cannot replace a lost disk, and if neither receiver synced
the final checkpoint and the ledger lacks it, the original supervisor must be
resumed.

### Waiting for SQL after a restart

Before opening SQL, receivers must obtain a fresh authenticated service
directory. Initial polling budgets 200 ms per pinned source, doubling each
second after eight seconds up to ten seconds so a healthy survivor can reply
while another host stays unreachable (trying the last successful source first
and revalidating its certificate, identity, and directory revision; one-shot
gateway reads retain normal deadlines). The
[read-authority restart quarantine](reads-and-time.md#read-authority) still
applies—faster connections never shorten pre-crash promises.

### Standby checkpoint file

Each admitted `--standby` receiver maintains `.promotion/receiver` on its
disk: slot 0 is published atomically and subsequent advances alternate between
offsets 0 and 4,096 (growing the file to 4,168 logical bytes). Each slot holds
an 8-byte big-endian journal end, a 32-byte position digest, and a 32-byte
SHA-256 checksum over the identity digest (binding format version, voter
number, serving manifest, job ID, seed, and handoff name) plus the slot's
first 40 bytes. Restart picks the highest valid position and rechecks ledger
ownership before opening SQL. A single torn slot falls back to the other slot,
whereas a missing file or two invalid slots block independent restart
(receivers created before checkpoint support need a supervised start first).

## Recovery

The launcher validates every prepared group byte-for-byte against its entry in
the serving manifest at the recorded position (reordering entries or hand-
editing JSON breaks recovery, and duplicate top-level fields—including
equivalent JSON escapes—are rejected; entries read straight from the manifest
buffer and rewrite only on membership changes). On Linux and macOS, the
launcher creates credentials and extracts seeds with exclusive creation and
owner-only permissions, syncing each file before returning success (existing
files or symlinks fail creation; manifest replacements skip identical regular
files but still replace identical symlink targets).

Before a voter may campaign, its receiver installs an isolated seed, checks
SHA-256 across the entire stream, validates the serving manifest, syncs files,
and publishes the directory; the supervisor persists a receipt before
admitting that voter. Restarts reuse remote disks only when job ID, base,
schema, procedures, and manifest match (active voters also require the same
final cut), syncing both the published seed directory and the receipt directory
before Raft starts to cover crashes between rename and directory sync. Damaged
or conflicting receipts block admission, and missing remote directories after
admission refuse re-initialization from an old seed (never delete receipts to
force a retry).

Catch-up writes replicate through Raft; after each confirmed advance, the
supervisor pushes a 44-byte checkpoint over the launcher stream (`0xffffffff`
marker—outside valid job sizes—plus 8-byte big-endian journal end and 32-byte
digest, with base from the seed). Receivers keep the last complete checkpoint,
ignore truncated tails on disconnect, and reject regressions or conflicting
digests at the same end; upgrade receiver and supervisor together because
older receivers reject the marker as an invalid job length.

Only after claiming the exact final cut does the supervisor validate the
durable activation job and transmit it to both receivers concurrently (the
local SQL gate awaits both replies, though independent receivers saving the
decision may serve even if their acknowledgment is lost). Each receiver
revalidates identity and persists the job before opening its serving gate.
Interruptions require rerunning the supervisor with the original workspace and
both voter disks; lost disks require restoring from a verified backup while
keeping the old writer fenced.

## Recover an interrupted transfer

Retry with the same workspace, job, and voter disks. Pre-publication,
receivers look for a partial seed keyed by destination, job, voter number, and
manifest digest (keep all four stable across retries). Fresh receivers request
a full stream with `S`; retries send `C` and reply to each regular-file header
of at least 64 KiB with an 8-byte big-endian prefix length (`0` requests the
whole file; offsets past file size are rejected). Both ends hash the entire
archive including retained bytes, discarding bad staging copies on mismatch so
the next retry fetches cleanly.

Senders sort directory entries by name and, on Linux and macOS, open children
relative to the open directory descriptor to block symlink swaps, buffering
transfers through 64 KiB (names and files of 8 GiB or more use Go's standard
tar writer, accepted by the receiver). On Linux and macOS, receivers move
private single-link files into the new staging directory and append only the
suffix (shared files or systems without link-count checks need room for a
second copy); if multiple interruptions leave two staging directories, the next
attempt retains the longer prefix per file, including files never reached on
the retry. Published receivers reply `R` and reuse installed files even if the
supervisor missed the reply, keeping SQL closed until activation.

## Verify placement

The [CI test](../../scripts/ci/promotion-voters.sh) launches three Linux
containers on one host with independent database directories, applies 32
columnar updates across four batches on the original seed, writes through
voter 1, checks voters 2 and 3, then kills and deletes the candidate container
(including publisher, ledger, and workspace) before verifying that voter 2
commits a new insert readable from voter 3. This validates separate filesystems
and network endpoints on one physical host. In three Linux arm64 runs, release
to all three listeners took 33–38 ms, and post-removal voter-2 SQL verification
(connection, reads, insert, verification; excluding container removal) took
10–370 ms.

Variants exercise specific failure points:

- **`lost-ack`** drops both activation replies after launchers see them and
  removes the candidate before its SQL gate opens; survivors verify final rows
  and replicate a new insert (without ledger recovery, missing decisions still
  require the original supervisor workspace).
- **`delayed`** cuts both launcher streams after final registration, holds SQL
  closed past the initial retry window, then releases the exact position and
  removes the candidate; survivors serve and replicate without restarting. Both
  `delayed` and `delayed-checkpoint` start one SQL probe per survivor before
  release (sharing host clock, 5 ms listener poll, connection, and query)
  before running the post-removal write check.
- **`claimed`** runs a single-node test ledger in a fourth container and kills
  the supervisor right after the ownership update before saving the active job
  or sending activation; both receivers recover via the ledger (first survivor
  check took 5.06 s, 5.01 s, and 0.04 s across three Linux arm64 runs,
  excluding ledger quorum loss and end-to-end outage).
- **`split`** inserts 8,192 rows across 16 batches of 512 after readiness,
  polls once, preserves the original seed through leaf splits and 32 further
  updates, reads first and last keys on both remote voters before and after
  killing the candidate, and replicates a new row.
- **`released`** stops the candidate after release with no recorded winner and
  deletes it before its next poll; both standbys complete the claim and pass
  SQL verification.
- **`checkpoint`** stages an independent ready ticket, fences the source after
  final Raft acknowledgment, and kills the supervisor before updating its owner
  row; survivors recover the position and verify reads and a new write.
- **`delayed-checkpoint`** cuts both launcher streams before release with the
  owner row still lagging; standbys hold SQL closed past the initial retry
  window, repair registration after release, and replicate after candidate
  loss.
- **`stalled`** repeats the checkpoint fault while an extra writer keeps each
  receiver pipe open (no EOF); standbys reconcile through the ledger.
- **`partition`** disconnects the ledger before deleting the supervisor and
  probes each receiver's SQL port every 50 ms for five seconds (every probe
  must refuse, never time out), then restores the ledger and verifies reads
  and writes.
- **`restart`** stops both standby processes and shards after the final
  checkpoint lands on both disks, kills the supervisor before its position
  update, restarts both receivers from disk, and reruns SQL checks (process
  loss with an available ledger, not power loss).
- **`restart-partition`** combines disk restart with a disconnected ledger and
  deleted candidate, verifying the five-second SQL refusal check before
  reconnecting the ledger and replicating a new row.

### Timing survivor checks

One Linux arm64 Docker run per fault recorded first-survivor completion
(including connection/handshake, source reads, new write, and read-back):

| Supervisor loss | Before follower refresh | With follower refresh |
| --- | ---: | ---: |
| After checkpoint | 30 ms | 1,510 ms |
| After release | 20 ms | 370 ms |
| After claim | 4,980 ms | 770 ms |

Leader placement and election timing vary across runs (maximum fell while
median rose in this sample), and checks begin after container removal rather
than measuring client downtime or tail latency; the controlled
[discovery benchmark](../benchmarks/README.md#election-during-discovery)
isolates stalled voters.

When a probe discovers a higher-term leader for the same group and allocation,
the gateway cancels an outstanding read sent to the former leader and retries
within the original deadline (including caller deadlines shorter than the
gateway attempt timeout), still verifying read authority and never cancelling
proposals. `go test ./gateway -run TestLeaderHedgeRespectsShorterCallerDeadline`
isolates this path by freezing the old leader and electing its successor first.
Across four Linux arm64 Docker runs per
[read authority policy](reads-and-time.md#read-authority) (alternating
delayed checkpoint and delayed release twice), the slowest post-removal source
read dropped from 5.03 s (policy 1) to 1.56 s (policy 2); in one traced
policy 2 run where voter 3 won a new term ~282 ms after the read started, the
read completed in 358 ms. These reflect one Docker host rather than a
cross-machine recovery bound.
