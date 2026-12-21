# Place promotion voters on three hosts

[Online promotion](online-promotion.md) · [Failure domains](local-promotion.md#check-before-you-move)

Use this option with `cluster promote --serve`. The candidate runs voter 1
and supervises voters 2 and 3 over private launcher connections. Each
voter stores its own Raft log and tables. No data directory is shared.

**Choose who manages the voters after activation.** By default the
receivers stop when their launcher disconnects. Pass `--serve` to both
remote **receiver** commands to keep them running independently. Once
both have saved the activation decision, they can elect a leader and
serve reads and writes together if the candidate host disappears.
Clients must reconnect to a surviving endpoint.

This requires two live voters with their original disks and a working
peer network. To survive a crash between the ownership claim and
delivery of the decision, [configure ledger recovery](#recover-a-missing-activation-decision).
For a crash after source release but before the claim, enable receiver
`--standby` as described below. Keep the candidate workspace for earlier failures.
There is no automatic replacement of a lost voter disk.

## Prepare the hosts

- Install matching `vibedb` and `vibedb-shard` builds. Use a trusted service
  account with a private workspace at the same absolute path on each host.
  The candidate needs space for the source image and all three seed copies.
  Each other host needs space for its voter and incoming seed.
- Use canonical IPv4 addresses and decimal ports without leading zeros.
  The manifest validator checks all endpoints against one placement.
- Pick a distinct private IPv4 address per host and six consecutive TCP
  ports per address. Permit the three hosts to reach one another. Starting
  at the configured port, listeners serve Raft peers, native shard traffic,
  snapshots, control, gateway control and the native frontend. The cluster
  generates its own TLS identities during preparation.
- Provide an absolute path to a launcher on the candidate. It must start
  the receiver on the designated remote host, authenticate both ends,
  encrypt traffic, and pass binary stdin and stdout unchanged. Do not
  allocate a terminal or print banners on stdout. Route diagnostics to
  stderr. A disconnect must close the receiver's stdin. The stream
  contains data, member credentials and the shared acknowledgment key.
  There is no separate authentication layer on this private pipe.

## Configure the candidate

The first address belongs to the candidate. The launcher receives the
voter number (`2` or `3`) and the absolute path of the private RF3 root.
The supervisor invokes it once per remote voter per startup.

```sh
export VIBEDB_PROMOTION_VOTERS=10.10.1.1:21000,10.10.1.2:21000,10.10.1.3:21000
export VIBEDB_PROMOTION_LAUNCHER=/opt/vibedb/launch-voter
```

For example, with preconfigured SSH aliases and pinned host keys, a
launcher for a workspace at `/srv/vibedb/move` uses the following commands.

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

To use PostgreSQL locally on each host, omit `--pg-listen` and set
`VIBEDB_PROMOTION_PG_LISTENS=127.0.0.1:25431,127.0.0.1:25432,127.0.0.1:25433`.
These development listeners accept unauthenticated local traffic. Leave
them disabled on hosts with untrusted local users.

Run the [online promotion command](online-promotion.md) with the same
workspace path and `--serve`. Preserve placement and listener settings on
every restart. The receiver flag is for the launcher only.

## Keep serving after candidate loss

For independent operation, add `--serve` to the remote command above.
The candidate's own `--serve` flag does not change remote process lifetime.
Run each receiver under a host service manager that keeps it alive if
the transport disconnects. A remote shell that terminates the process
group on logout can still take down that voter.

Without ledger recovery, a receiver disconnected before activation exits without opening SQL.
After activation, stopping the candidate no longer shuts down independent
receivers. Send SIGTERM to each receiver for planned shutdown. It retains
the workspace lock while running. Stop it before restarting the original
launcher against that disk. Keep the original local writer fenced.

## Recover a missing activation decision

Run a linearizable handoff ledger outside the candidate failure domain.
On **each receiver**, set `VIBEDB_LEDGER_CERT` and `VIBEDB_LEDGER_KEY`
to host-local credentials with read access to `vibedb_handoffs`. Trust
the ledger server certificate through the system roots. The launcher
does not forward the candidate's secrets. Add the following flags to the
receiver command, using the candidate's ledger and exact handoff name.

```sh
--serve --ledger control.example.org:8443 --handoff orders-move
```

If the stream closes after preflight but before delivery of the complete
activation message, the receiver makes up to five attempts to verify the
decision over mutual TLS. It checks the original seed and position, saves
the active job and releases the serving gate. During a leader election
the gateway retries the authoritative admission read for up to 15 seconds.

With these flags the receiver can only confirm an existing claim. Add
`--standby` to **both receiver commands** to let either one finish the
claim even if the supervisor disconnects before source release. Give these receivers
SELECT and UPDATE access to `vibedb_handoffs`. Each uses the original
candidate's job ID. The source alone can fence or release its position.

For each new quorum-verified position the supervisor records the position
under `rf3/<job ID>` before advertising readiness. Repeated polls of the
same position reuse this registration. The receiver checks the seed and
checkpoint, computes the ticket from the handoff name and recorded
position, and reads its holder. Only `released` or `fenced` allows a
standby to attempt a conditional ownership update. Both receivers must
confirm the same winner. The position row alone never authorizes service.

Keep the position and final ticket for recovery. During continuous
catch-up, the remote supervisor retires the preceding ticket only when
it still says `ready` and the same publisher has supplied a newer verified
cut. A conditional delete protects any fence, release or winner.
After a reconnect the supervisor reads the durable owner position and
reconstructs the prior ticket before advancing. If the delete committed
but its reply was lost, the missing ticket permits a retry. The position
update still checks the exact old value. A new seed or a late competing
candidate can leave older rows behind. There is no time-based expiry.

If the supervisor dies after a Raft acknowledgement and before advancing
the owner row, a standby can repair the registration. It needs a complete
checkpoint from the supervisor, an existing position for the same owner
and seed, and a source fence or release for that exact checkpoint.
It conditionally advances the old position, then checks ownership again.
Recovery leaves the previous ready ticket in place.

A ticket still marked `ready`, a different winner or an unavailable ledger
keeps SQL closed. If no survivor received the final checkpoint and the
ledger lacks that position, resume the original workspace.

### When the launcher stops sending data

On Linux and macOS, a receiver running with `--serve --standby` checks
the ledger after two seconds without input following preflight. This
also works if the connection stalls halfway through a frame. The receiver
uses its last synced checkpoint. A timeout only starts a check. SQL stays
closed until the ledger proves ownership and the receiver saves the active
job. A matching activation from a delayed supervisor is acknowledged only
after the local SQL gate opens.

Each idle check has a two-second budget. After a clean “not ready”
response the receiver keeps one authenticated connection. It rereads
the registration and holder on every check. For an unchanged checkpoint,
`ClaimPoll.ResumeClaim` reuses the lookup keys and cursor storage. A
changed registration goes through full position validation. The socket
deadline covers both reads. A transport failure discards the connection.
The next check opens a new one. On other platforms
or without standby mode, launcher recovery still requires EOF.

### If the ledger is unreachable

After EOF or during independent restart, a standby makes five attempts.
If the last failure is a network operation error or a dropped stream,
it waits two seconds and repeats the group of attempts. This can keep
the workspace locked until connectivity returns. Stop the receiver to
give the workspace back to a supervisor during a prolonged outage.

If the ticket for the standby’s exact synced checkpoint says `ready`, a
prepared standby keeps the workspace. It waits 100 ms between checks
for the first 15 seconds after recovery begins, 500 ms until one minute,
then two seconds. Both wait periods and transport retries use a single
reusable timer per standby. Its owner row must contain that checkpoint or
an earlier position on the same seed. An earlier position stays unchanged
until the source fences or releases the exact checkpoint. SQL stays closed. A later
fence or release lets the standby compete for ownership. Stop the receiver
before resuming the supervisor on that disk if you abandon the handoff.

A missing registration or conflicting digest cannot extend the wait.
A different winner or a protocol error stops recovery immediately.
Receivers without `--standby` retain the five-attempt limit.

## Restart both standbys without the supervisor

Use this when the original standby receivers stopped and their disks
are intact. Start both services concurrently on their original hosts.
For voter 2, use the exact absolute RF3 directory the launcher received.
Use voter number 3 and its own disk on the other host.

```sh
vibedb cluster promote --resume-voter 2 --root "$RF3_ROOT" \
  --shard-binary /opt/vibedb/vibedb-shard --serve --standby \
  --ledger control.example.org:8443 --handoff orders-move
```

This command needs the same TLS credentials and handoff ledger. It
does not read launcher input. Configure the service manager to restart
the process if the ledger or peer is temporarily unavailable. The
command cannot replace a lost disk. If neither receiver synced the
last checkpoint and the ledger lacks it, resume the original supervisor.

### Waiting for SQL after a restart

Before opening SQL, a receiver needs a fresh, authenticated service
directory. While polling for the first successful read, it gives each
pinned source 200 ms. After eight seconds the budget doubles each
second up to ten seconds. This lets a surviving source answer while
another host is unreachable. The gateway tries the last successful
source first and checks its certificate, identity and directory revision
again. One-shot gateway reads keep their usual deadline.

The [read-authority restart quarantine](reads-and-time.md#read-authority)
still applies. A faster connection cannot shorten a promise made before
the crash.

### Standby checkpoint file

Each admitted `--standby` receiver creates `.promotion/receiver` on
its own disk. The first slot is published atomically. Each subsequent
advance writes and syncs the alternate slot. Slots start at offsets
0 and 4,096. Each contains an eight-byte big-endian journal end, a
32-byte position digest and a 32-byte SHA-256 checksum. The checksum
covers the identity digest followed by the first 40 bytes of the slot.
The identity digest binds format version, voter number, serving manifest,
job ID, seed and handoff name. The file grows to 4,168 logical bytes.

Restart selects the highest valid position and rechecks ledger ownership
before opening SQL. A torn slot leaves the previous checkpoint available.
A missing file or two invalid slots stop independent restart. Receivers
created before checkpoint support need a supervised start first.

## Recovery

The launcher compares each prepared group with its entry in the node's
serving manifest. The entry must match byte for byte at the recorded
position. Reordering entries or editing JSON by hand can block recovery.
The launcher rejects duplicate top-level fields, including names written
with equivalent JSON escapes. It reads group entries directly from the
manifest buffer and only rewrites the inventory when membership changes.

On Linux and macOS, the launcher creates credentials and extracts seed files
with exclusive creation and owner-only permissions. Each file is synced
before the operation returns success. A pre-existing file or symlink blocks
creation. When replacing a manifest, the launcher can skip an identical
regular file. An identical symlink target still requires replacing the link.

Before a voter can campaign, its receiver installs an isolated seed,
verifies the SHA-256 checksum over the entire transfer, checks the serving
manifest, syncs its files and publishes the directory.
The supervisor saves a receipt before admitting that voter. A restart
reuses the remote disk only when the job ID, base, schema, procedures
and manifest still match. An active voter also requires the same final
cut. On restart, the receiver syncs the directory containing the published
seed and the supervisor syncs the directory containing the receipt before
Raft can start. This covers a crash between rename and directory sync.
A damaged or conflicting receipt stops admission. The
receiver refuses to initialize from an old seed after admission when
the remote directory is missing. Never delete receipts to force a retry.

The candidate replicates catch-up writes through Raft. After each confirmed
advance it sends both receivers a 44-byte checkpoint on the existing launcher
stream. The four-byte big-endian marker `0xffffffff` is outside the job length
range. It precedes an eight-byte big-endian journal end and a 32-byte digest.
The seed supplies the base. Receivers retain the last complete checkpoint,
ignore a truncated tail on disconnect and reject regression or conflicting
digests at the same end. Upgrade the receiver and supervisor together.
An older receiver will reject the marker as an invalid job size.

Only after claiming
the exact final cut does the supervisor read and validate the durable
activation job. It sends the same record to both receivers concurrently.
The local SQL gate waits for both replies. An independent receiver that
saves the decision can serve even if its acknowledgement is lost.
Each receiver checks the identity again and saves the job before opening
its serving gate. After an interruption rerun the supervisor with the
original workspace and both original voter disks. If a disk is lost,
recover from a verified backup. Keep the old writer fenced.

## Recover an interrupted transfer

Retry with the same workspace, job and voter disks. Before publication,
the receiver looks for a partial seed identified by the destination, job,
voter number and manifest digest. Keep these stable across retries.

A fresh receiver requests a full stream with `S`. A retry sends `C` and,
after each regular file header for at least 64 KiB, replies with an
eight-byte unsigned big-endian prefix length. Zero requests the entire
file. The sender rejects offsets beyond the file size and sends only the
remaining bytes. Both sides hash the complete archive including retained
bytes. A checksum mismatch discards the bad staging copy and stops
installation. Retry to fetch a clean seed.

The sender orders each directory by filename. On Linux and macOS it
opens children relative to the open directory descriptor, so replacing
that directory with a symlink cannot redirect a transfer. The sender
retains the names in each active directory while it streams file contents
through a 64 KiB buffer. Long names and files of 8 GiB or more use the
standard Go tar writer. The receiver accepts the same archive format.

Both machines still read the prefix. On Linux and macOS the receiver moves
a private, single-link file into the new staging directory and appends
only the suffix. Shared files and systems without link-count checks need
temporary space for a second copy. If another interruption leaves two
staging directories, the next attempt keeps the longer prefix for each
file, including files the retry never reached.

After publication the receiver replies with `R` and reuses the installed files,
even if the supervisor missed the acknowledgement. A prepared voter
stays closed to SQL until activation.

## Verify placement

The [CI test](../../scripts/ci/promotion-voters.sh) runs three Linux
containers on one machine with separate database directories. It applies
32 columnar updates in four batches to the original seed, writes through
voter 1 and checks the final source value and new insert through voters
2 and 3. It kills and removes the entire candidate container, including
the publisher, ledger and workspace. Voter 2 must then commit another
insert and voter 3 must read it. This tests independent filesystems and
network endpoints on one physical host.

In three Linux arm64 runs, release to all three listeners took 33–38 ms.
After candidate loss, the voter 2 SQL check took 10–370 ms. This includes
connection, reads, insert and verification and excludes container removal.
It does not measure continuous client downtime.

The `lost-ack` variant withholds both activation replies from the
supervisor. Once the launchers observe both acknowledgements, the test
removes the candidate before it opens its SQL gate. The two remaining
voters must verify the final source rows, commit another insert and read
it from the other voter. This covers lost replies. Without ledger
recovery, a missing decision requires the original supervisor workspace.

The `delayed` test cuts both launcher streams after the final registration.
Both voters must keep SQL closed for longer than the initial retry window.
The source then releases the exact position and the candidate container
is removed. The surviving voters must serve and replicate a new write
without a receiver restart.

The `delayed` and `delayed-checkpoint` tests start one SQL probe per
survivor before release. Both containers share the host clock. The timer
starts immediately before the publisher calls `Release` and ends when the
probe reads the final columnar value over PostgreSQL. It includes a 5 ms
listener polling interval, connection setup and the query. The separate
write test runs after candidate removal. The first read can precede
removal, so measure election recovery separately.

The `claimed` test runs a separate, single-node test ledger in a fourth
container. It kills the supervisor immediately after the ownership update,
before it saves the active job or sends either activation message. Both
receivers must recover through the ledger and serve the same SQL checks.
On Linux arm64 the first survivor check took 5.06 s, 5.01 s and 0.04 s
in three runs. This test exercises candidate loss with an available ledger.
It does not cover ledger quorum loss or measure end-to-end outage.

The `split` case starts with two rows and adds 8,192 more in groups
of 512 after readiness. The publisher polls once after all 16 inserts.
It must keep its original seed through multiple leaf splits and 32
further updates. Both remote voters
must read the first and last inserted keys before and after the
candidate is killed. The survivors then commit and verify a new row.

The `released` case stops the candidate after source release, checks that
there is no recorded winner, and removes the candidate before its next
poll. The two standby receivers must finish the claim, read the final
columnar update and commit and verify a new row.

The `checkpoint` case stages an independent ready ticket and fences the
source after the final Raft acknowledgement. It kills the supervisor before
its owner row advances. Both remaining voters must recover the missing
position, serve the last of 32 columnar updates and verify a new write.

The `delayed-checkpoint` case cuts both launcher streams before source
release while the owner row still holds the previous position. Both
standbys must refuse SQL beyond the initial retry window, repair the
registration after release and replicate a new write after candidate loss.

The `stalled` case repeats the checkpoint failure with an extra writer
holding each receiver pipe open. The supervisor disappears without
delivering EOF. The two standbys must reconcile with the separate ledger
and pass the same SQL checks.

The `partition` case disconnects the ledger network before removing the
supervisor. It checks that both receiver processes survive five seconds
without the ledger. During that interval, a probe on each host tries
its SQL port every 50 ms. Every connection must be refused. A timeout
fails the test. After reconnecting the ledger, the test verifies reads
and writes on the survivors. The ledger keeps its disk and process throughout.

The `restart` case stops both standby processes and their shards after
the last checkpoint reaches both disks. It then kills the supervisor
before its position update. Both receivers restart from their private
disks and repeat the SQL checks. This tests process loss with an
available control ledger. It does not simulate power loss.

The `restart-partition` case combines both failures. The two receivers
restart from their private disks while the ledger is disconnected and
the candidate is gone. Both must pass the same five-second SQL refusal
check. Once the ledger returns, voter 2 must commit a new row and voter 3
must read it. This exercises isolated Linux containers on one machine.
The control ledger stays on its original disk.

### Timing survivor checks

The test logs connection time (including the SQL handshake), source
reads and subsequent SQL separately. One Linux arm64 Docker run per
fault gave these first-survivor times, including the new write and read.

| Supervisor loss | Before follower refresh | With follower refresh |
| --- | ---: | ---: |
| After checkpoint | 30 ms | 1,510 ms |
| After release | 20 ms | 370 ms |
| After claim | 4,980 ms | 770 ms |

Leader placement and election timing vary between runs. The maximum
fell in this sample and the median rose. These checks start after
container removal and cannot establish client downtime or tail latency.
The controlled [discovery benchmark](../benchmarks/README.md#election-during-discovery)
isolates a stalled voter.

A read sent to the former leader can outlive an election. When a probe
finds a leader in a higher term for the same group and allocation, the
gateway can cancel the old read and retry within the original deadline.
This also works when the caller's deadline is shorter than the gateway's
attempt timeout. The gateway still checks the new leader's read authority.
It never uses this signal to cancel a proposal.

To isolate that case, run `go test ./gateway -run TestLeaderHedgeRespectsShorterCallerDeadline`.
The test freezes the former leader and elects its successor before the
read. The [read authority policy](reads-and-time.md#read-authority) also
affects when voters can elect a successor.

In four Linux arm64 Docker runs per policy, the slowest source read
after candidate removal took 5.03 s with policy 1 and 1.56 s with policy 2.
Each set alternated delayed checkpoint and delayed release twice.
The removed candidate does not always lead the data group. In a separate
traced policy 2 run, both survivors initially named the removed leader,
then voter 3 won a new term about 282 ms after the first survivor read
started. The read completed in 358 ms. These are observations on one
Docker host, not a bound on recovery across machines.
