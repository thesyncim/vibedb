# Format and Protocol Architecture

[Internals Manual](README.md) · [Documentation](../README.md) · [Format 0](../format.md)

This document describes VibeDB's **actual** binary format and wire protocol
architecture on `origin/main` at revision `fbc9715d1`. It replaces earlier
speculative target plans that referenced deleted or unlanded packages, maps
the live layering across storage, codecs, indexes, replication, and RPC,
records the resolved magic collisions and remaining functional overlaps, and
tracks the incremental consolidation path grounded in live code.

## Live architecture at `fbc9715d1`

VibeDB separates durable storage, typed columnar codecs, derived indexes,
client/exchange wire framing, and consensus/replication envelopes across
distinct packages:

```text
+----------------------------------------------------------------------+
| Client Edge: pgwire (PG v3, VDB1, CSBA, CSW1)                        |
+----------------------------------------------------------------------+
        |                                       |
        v                                       v
+----------------------------------+  +--------------------------------+
| Gateway & Distributed Exec       |  | Direct Local Durable           |
| VZT1 (DBLM1), DBLM1, exchange XCB2 |  | sql/driver, store/durable      |
+----------------------------------+  +--------------------------------+
        |                                       |
        v                                       |
+----------------------------------+            |
| Shard RPC (shardservice, BE 5B)  |            |
| CWPT, CSBA, CSB2/CSD1/CSW1,      |            |
| PJA1/EJI1, RowLock Op-18/Kind-19 |            |
+----------------------------------+            |
        |                                       |
        +-------------------+-------------------+
                            v
+----------------------------------------------------------------------+
| Consensus, Replication & Distributed Txn                             |
| Raft peer: VDRF (BE, mTLS ALPN), VDBGATE, VBENROL/VBENACK            |
| Log/state: VDBCMD/VDBCMP, RMB1, VCR1, JID1/JCP1, VDBRSM              |
| 2PC/MVCC:  VTC1, VTP1, VTX1, VTI1, VTCI, VTJ1, VTM1, VTCM, VTRC      |
| Transfer:  VDBSNAP (UCT1/LZ4), VBSNAP/VBSREQ/BKI1, VBSPREQ           |
+----------------------------------------------------------------------+
                            |
                            v
+----------------------------------------------------------------------+
| Storage, Codecs, WAL & Derived Indexes                               |
| Pages/WAL: SJPAGE00, SJINL000, VJOURNAL, VRED, VJW1, MVB1, VSP1      |
| Leaves:    VCS1 (stripe), VCSB, VRS1/VRT1, VXP1                      |
| Codecs:    ALP1, BWV1, VS, VRA1, VTD1/VFD1/VFC1/VCD1/VDF1,           |
|            internal/codec (CTR1, XCR1, UCT1, FRL1, HXP1, AFM1, GSH1) |
| Indexes:   VLI2, LCI1, EF01, BFF1, TRG1, VBM1/VRP1/BSI1/VBD1,        |
|            VZM1, VSK1/VTT1/WSK1, VVR1, PGB1/BP1S, VSB1/VST1          |
+----------------------------------------------------------------------+
```

### Live core packages vs earlier draft docs

Earlier drafts described planned packages (`internal/extent`, `internal/leaf`,
`internal/derive`, `internal/ledger`) and dozens of prototype formats that do
not exist on `fbc9715d1`. Current live ownership is:

| Package | Live contents at `fbc9715d1` |
| --- | --- |
| [`internal/storeio`](../../pkg/storeio) | Format 0 pages/journals (`SJPAGE00`, `VJOURNAL`, `VRED`, `VJW1`), primary leaves (`VCS1`, `VCSB`, `VRS1`, `VXP1`), `ALP1`, `BWV1`, `VS`, `VRA1`, `VTD1`/`VFD1`/`VFC1`, `VCD1`/`VDF1`, `VSB1`, `VST1` stats, `VZM1`, `VSK1`/`VTT1`/`WSK1`, `VLI2`, `VRP1`/`BSI1`/`VBD1`, `VSP1` archive |
| [`internal/codec`](https://github.com/thesyncim/vibecodec/tree/v0.3.0/codec) | `CTR1`, `XCR1`, `UCT1`, `FRL1`, `HXP1`, `AFM1`, `GSH1`, `CMDL`, `CNCD` |
| [`vibekit/delta`](https://github.com/thesyncim/vibekit/tree/main/delta) | `MVB1` (`mvcc_bitset.go`) |
| [`vibedb-corpus/index`](https://github.com/thesyncim/vibedb-corpus/tree/v0.3.1/index) | `LCI1`, `EF01`, `BFF1`, `TRG1`, in-memory `VART` (`art_swar.go`) |
| [`internal/colwire`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire) | `CSB2`, `CSD1`, `CSW1`, `CWPT`, `UCT1` wire adapter |
| [`internal/exchange`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange) | `XCB2` shuffle blocks and bounded `Mailbox` |
| [`internal/replication`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication) | `VDBCMD`, `VDBCMP`, `RMB1`, `VCR1`, `JID1`/`JCP1` |
| [`internal/replicatedstate`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate) | `VDBRSM`, `VDBT*`, `VDBSNAP`/`UCT1` artifacts |
| [`internal/distributedtxn`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn) | `VTC1`, `VTP1`, `VTX1`, `VTI1`, `VTCI`, `VTJ1`, `VTCT`, `VTTT`, `VTM1`, `VTCM`, `VTRC` |
| [`query`](../../query) | `VQS1` out-of-core spill blocks (`out_of_core_exec.go`), `HLL1`, `DDS1`, `SBF1` |
| [`internal/rafttransport`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport) | `VDRF` peer frames, mTLS ALPN classes, `VBENROL`/`VBENACK` |
| [`internal/buildgate`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/buildgate) | `VDBGATE` 104-byte compatibility preface |
| [`internal/snapshottransfer`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer) | `VBSNAP`, `VBSREQ`/`VBSRES`, `BKI1` transfer wrapper |
| [`internal/splitartifact`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/splitartifact) | `VBSPREQ`/`VBSPRES` range-split streaming |
| [`vibecodec/paxblock`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/paxblock/paxblock.go) | `PAX1` sealed columnar block |
| [`internal/exprjit`](https://github.com/thesyncim/vibeexpr) | `EJI1` portable verified IR wire frame |
| [`internal/backupimage`](https://github.com/thesyncim/vibecodec/tree/v0.3.0/backupimage) | `BKI1` chunked LZ4+CRC32C stream |
| [`vibekit/crc32c`](https://github.com/thesyncim/vibekit/tree/main/crc32c) | Shared Castagnoli CRC32C table and helpers |

## Resolved collisions and remaining overlaps at `fbc9715d1`

### Zero live 4-byte magic collisions

All four historical 4-byte magic collisions are resolved (`4 -> 0`) on
`origin/main` at `fbc9715d1`:

1. **`VCS1` -> `VST1` (`0x31545356`)** for the optimizer stats block inside `VSB1` ([`vibecodec/vcs1`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vcs1/vcs1_stats.go)). `VCS1` now identifies only the compact primary leaf stripe (`internal/storeio/compact_primary_stripe.go`). Go exported symbols retain `VCS1*` names.
2. **`VTD1` -> `VTX1` (`0x31585456`)** for the interactive MVCC decision record (`internal/distributedtxn/interactive_mvcc.go`). `VTD1` now identifies only the shared immutable `TableDict` (`internal/storeio/table_dict.go`).
3. **`VFD1` -> `VDF1` (`0x31464456`)** for the FD dictionary fold inside `TVC1` (`internal/storeio/vcc1_correlation.go`, `vcc1_funcdep.go`). `VFD1` now identifies only the shared-`TableDict` FSST string column (`internal/storeio/table_dict.go`). Go symbols retain `VFD1*` names.
4. **`VSP1` -> `VQS1` (`0x31535156`)** for the out-of-core query spill block (`query/out_of_core_exec.go`). `VSP1` now identifies only the Format 0 split image archive (`internal/storeio/image_archive.go`).

Note: `VPC2` now identifies only the local publisher checkpoint `.publisher-v1` (`snapshot/publisher_resume.go`) after retiring the `internal/storeio` cascade frame codec. Similarly, `DBL1` has been retired and unified onto `DBLM1` across both standalone transfers and `VZT1FlagHasBloom` pushdown headers, and `JID2` has been retired and unified onto the single `JID1` format (`1..1024` fields).

### Real functional overlaps across live codecs

| Domain | Overlapping live formats | Notes |
| --- | --- | --- |
| Columnar wire framing | `CWPT`, `CSBA`, `CSB2`/`CSD1`/`CSW1`, `XCB2`, `VZT1` | `CWPT` carries raw leaf streams; `CSBA`, `XCB2`, and `VZT1` wrap `CSB2`/`CWPT` with distinct outer headers and checksums. |
| Columnar compression containers | `VRS1`, `CTR1`, `XCR1`, `UCT1`, `PAX1` | `UCT1` already unifies `CTR1`, `XCR1`, and `Raw` and is live in snapshot chunks (`snapshot_uct1.go`) and `PJA1` hash-group pushdown. |
| Endianness & checksum conventions | LE + trailing CRC32C vs LE + header CRC32C vs BE + no frame CRC (mTLS) | `CWPT` and `CSBA` checksum only `body`; `VZT1` checksums header and full frame; `VDBCMD`/`VDBCMP` append `CRC32C \|\| ^CRC32C`; `internal/replicatedstate` appends domain-separated SHA-256; `VDRF` and `shardservice` RPCs are big-endian. |
| Replication snapshot codecs | `VDBSNAP` (`internal/replicatedstate`), `BKI1` (`internal/backupimage`) | `VDBSNAP` + `BKI1` serve live RF3 snapshot transfer. |

## Core design invariants

Every format evolution must preserve four invariants:

1. **Fail-closed canonical framing:** verify magic, version, flags, zero
   reserved bytes, exact section offsets, unused bitmap tail bits, size
   overflows, and checksums before interpreting any payload bytes.
2. **Bounded memory before allocation:** reject untrusted declared lengths
   against hard ceilings (`MaxFrameBytes`, `MaxCommandBytes`,
   `MaxDecodedBlock`, `replicatedFrameByteBudget`) before allocating buffers.
3. **Zero-copy / pointer-free (`noscan`) hot paths:** borrowed view types
   clip slice capacities (`s[lo:hi:hi]`) and avoid GC pointers so warm encode
   and decode paths run allocation-free.
4. **Deterministic replay and explicit fencing:** replicated envelopes bind
   cluster/shard/route/schema epochs and exclude local clocks, Raft terms, or
   SQL text. Retries never change semantics.

### Write amplification and retention bounds

When a leaf buffers logical deltas of size $d$ that compress to $d_c$ and
flushes to its base leaf once per $\beta$ buffered delta payloads, steady-state
write amplification follows:

$$WA \approx \frac{d_c}{d} \cdot \left(1 + \frac{1}{\beta}\right)$$

While active snapshots pin a fraction $f \in [0, 1]$ of a table of size $S$,
reclamation cannot drop retained bytes below:

$$\text{Retained} \ge f \cdot S - \Delta_{\text{saved}}$$

where $\Delta_{\text{saved}} \ge 0$ is the space saved by delta/compressed
encoding of superseded versions.

## Realistic consolidation plan

Rather than introducing new parallel packages before callers migrate,
consolidation should proceed incrementally in four low-risk steps:

1. **Eliminate colliding 4-byte magics** — *done at `fbc9715d1`* (`VST1`, `VTX1`,
   `VDF1`, `VQS1`; zero live 4-byte collisions remain).
2. **Converge columnar compression on `UCT1`:** `UCT1` already wraps `CTR1`,
   `XCR1`, and `Raw` across snapshots and `PJA1`. Gradually move standalone
   `PAX1` callers only when benchmarks verify zero regression.
3. **Converge Bloom transfer headers** — *done at `fbc9715d1`* (`DBL1` retired;
   both `VZT1` pushdown headers and standalone predicate transfers now carry
   the 5-byte-magic `DBLM1` frame).
4. **Keep transport boundaries explicit:** do not force big-endian control
   RPCs (`VDRF`, `VDBGATE`, `VBSNAP`, `VBSPREQ`, `shardservice`) into
   little-endian columnar envelopes; their fixed-width layouts exist for
   zero-allocation framing and security fencing.

## Verification gates for any format change

- Update the authoritative chapter in `docs/formats/` in the same PR.
- Keep `scripts/docs/check.py` (`make docs-check`) green with zero errors.
- Prove round-trip determinism, corrupt-byte/truncation/trailing-byte rejection,
  and warm zero-alloc behavior with unit tests and fuzzing.
- Document any magic collision, endianness switch, or checksum coverage change
  explicitly in the [Master magic registry](README.md#master-magic-registry).
