# Format and Protocol Architecture

[Internals Manual](README.md) · [Documentation](../README.md) · [Format 0](../format.md)

This document describes VibeDB's **actual** binary format and wire protocol
architecture on `origin/main` at revision `8536349d4`. It replaces earlier
speculative target plans that referenced deleted or unlanded packages, maps
the live layering across storage, codecs, indexes, replication, and RPC, calls
out real magic overlaps and collisions, and outlines an incremental
consolidation path grounded in live code.

## Live architecture at `8536349d4`

VibeDB separates durable storage, typed columnar codecs, derived indexes,
client/exchange wire framing, and consensus/replication envelopes across
distinct packages:

```text
+----------------------------------------------------------------------+
| Client Edge: pgwire (PG v3, VDB1, VBPW, VZW1, CSBA, CSW1)            |
+----------------------------------------------------------------------+
        |                                       |
        v                                       v
+----------------------------------+  +--------------------------------+
| Gateway & Distributed Exec       |  | Direct Local Durable           |
| VZT1/DBL1, DBLM1, exchange XCB2  |  | sql/driver, store/durable      |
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
| Log/state: VDBCMD/VDBCMP, RMB1, VCR1, JID1/JID2/JCP1, VRL1, VDBRSM   |
| 2PC/MVCC:  VTC1, VTP1, VTD1, VTI1, VTCI, VTJ1, VTM1, VTCM, VTRC      |
| Transfer:  VDBSNAP (UCT1/LZ4), VBSNAP/VBSREQ/BKI1, VBSPREQ           |
+----------------------------------------------------------------------+
                            |
                            v
+----------------------------------------------------------------------+
| Storage, Codecs, WAL & Derived Indexes                               |
| Pages/WAL: SJPAGE00, SJINL000, VJOURNAL, VRED, VJW1, MVB1, VSP1      |
| Leaves:    VCS1 (stripe), VCSB, VPK1/VPTD/VPT2, VRS1/VRT1/TVR1, VXP1 |
| Codecs:    VPC2, ALP1, BWV1, VS, VRA1, VTD1/VFC1/VCD1/VFD1,          |
|            internal/codec (CTR1, XCR1, UCT1, FRL1, HXP1, AFM1, GSH1) |
| Indexes:   VLI2, LCI1, EF01, BFF1, TRG1, VBM1/VRP1/BSI1/VBD1,        |
|            VZM1/VZM2, VSK1/VTT1/WSK1, VVR1, PGB1/BP1S, VSB1/VCS1     |
+----------------------------------------------------------------------+
```

### Live core packages vs earlier draft docs

Earlier drafts described planned packages (`internal/extent`, `internal/leaf`,
`internal/derive`, `internal/ledger`) and dozens of prototype formats that do
not exist on `8536349d4`. Current live ownership is:

| Package | Live contents at `8536349d4` |
| --- | --- |
| [`internal/storeio`](../../internal/storeio) | Format 0 pages/journals (`SJPAGE00`, `VJOURNAL`, `VRED`, `VJW1`), primary leaves (`VCS1`, `VCSB`, `VPK1`/`VPTD`/`VPT2`, `VRS1`, `VXP1`), `VPC2`, `ALP1`, `BWV1`, `VS`, `VRA1`, `VTD1`/`VFC1`, `VCD1`/`VFD1`, `VSB1`, `VCS1` stats, `VZM1`/`VZM2`, `VSK1`/`VTT1`/`WSK1`, `VLI2`, `VRP1`/`BSI1`/`VBD1`, `VSP1` archive |
| [`internal/codec`](../../internal/codec) | `CTR1`, `XCR1`, `UCT1`, `FRL1`, `HXP1`, `AFM1`, `GSH1`, `CMDL`, `CNCD` |
| [`internal/delta`](../../internal/delta) | `MVB1` (`mvcc_bitset.go`) |
| [`internal/index`](../../internal/index) | `LCI1`, `EF01`, `BFF1`, `TRG1`, in-memory `VART` (`art_swar.go`) |
| [`internal/wire`](../../internal/wire) | `VWF1` (`frame.go`) and `pgv3_transcode.go` |
| [`internal/colwire`](../../internal/colwire) | `CSB2`, `CSD1`, `CSW1`, `CWPT`, `UCT1` wire adapter |
| [`internal/exchange`](../../internal/exchange) | `XCB2` shuffle blocks and bounded `Mailbox` |
| [`internal/replication`](../../internal/replication) | `VDBCMD`, `VDBCMP`, `RMB1`, `VCR1`, `JID1`/`JID2`/`JCP1` |
| [`internal/replicatedstate`](../../internal/replicatedstate) | `VRL1`, `VDBRSM`, `VDBT*`, `VDBSNAP`/`UCT1` artifacts |
| [`internal/distributedtxn`](../../internal/distributedtxn) | `VTC1`, `VTP1`, `VTD1`, `VTI1`, `VTCI`, `VTJ1`, `VTCT`, `VTTT`, `VTM1`, `VTCM`, `VTRC` |
| [`internal/rafttransport`](../../internal/rafttransport) | `VDRF` peer frames, mTLS ALPN classes, `VBENROL`/`VBENACK` |
| [`internal/buildgate`](../../internal/buildgate) | `VDBGATE` 104-byte compatibility preface |
| [`internal/snapshottransfer`](../../internal/snapshottransfer) | `VBSNAP`, `VBSREQ`/`VBSRES`, `BKI1` transfer wrapper |
| [`internal/splitartifact`](../../internal/splitartifact) | `VBSPREQ`/`VBSPRES` range-split streaming |
| [`internal/paxblock`](../../internal/paxblock) | `PAX1` sealed columnar block |
| [`internal/exprjit`](../../internal/exprjit) | `EJI1` portable verified IR wire frame |
| [`internal/backupimage`](../../internal/backupimage) | `BKI1` chunked LZ4+CRC32C stream |
| [`internal/crc32c`](../../internal/crc32c) | Shared Castagnoli CRC32C table and helpers |

## Real overlaps and collisions at `8536349d4`

### Five live 4-byte magic collisions

1. **`VCS1`**: compact primary leaf stripe (`internal/storeio/compact_primary_stripe.go`) vs optimizer stats block inside `VSB1` (`internal/storeio/vcs1_stats.go`).
2. **`VPC2`**: per-column codec cascade frame (`internal/storeio/cascade_frame_select.go`) vs local publisher checkpoint `.publisher-v1` (`snapshot/publisher_resume.go`).
3. **`VTD1`**: shared immutable `TableDict` (`internal/storeio/table_dict.go`) vs interactive MVCC transaction decision (`internal/distributedtxn/interactive_mvcc.go`).
4. **`VFD1`**: FD dictionary fold inside `TVC1` (`internal/storeio/vcc1_correlation.go`) vs shared-`TableDict` FSST string column (`internal/storeio/table_dict.go`).
5. **`VSP1`**: Format 0 split image archive (`internal/storeio/image_archive.go`) vs out-of-core query spill block (`query/out_of_core_exec.go`).

### Real functional overlaps across live codecs

| Domain | Overlapping live formats | Notes |
| --- | --- | --- |
| Columnar wire framing | `CWPT`, `CSBA`, `CSB2`/`CSD1`/`CSW1`, `XCB2`, `VZT1`, `VWF1`, `VZW1`, `VBPW` | `CWPT` carries raw leaf streams; `CSBA`, `XCB2`, and `VZT1` wrap `CSB2`/`CWPT` with distinct outer headers and checksums; `VWF1` (`internal/wire`) is a newer standalone frame. |
| Columnar compression containers | `VPC2`, `VPK1`, `VRS1`, `CTR1`, `XCR1`, `UCT1`, `PAX1` | `UCT1` already unifies `CTR1`, `XCR1`, and `Raw` and is live in snapshot chunks (`snapshot_uct1.go`), `colwire` (`uct1_frame.go`), and `PJA1` hash-group pushdown. |
| Endianness & checksum conventions | LE + trailing CRC32C vs LE + header CRC32C vs BE + no frame CRC (mTLS) | `CWPT` and `CSBA` checksum only `body`; `VZT1` checksums header and full frame; `VDBCMD`/`VDBCMP` append `CRC32C \|\| ^CRC32C`; `internal/replicatedstate` appends domain-separated SHA-256; `VDRF` and `shardservice` RPCs are big-endian. |
| Replication snapshot codecs | `VDBSNAP` (`internal/replicatedstate`), `VDS1`/`VDSQ` (`replication/`), `BKI1` (`internal/backupimage`) | `VDBSNAP` + `BKI1` serve live RF3 snapshot transfer; `VDS1` and `VDSQ` are live in top-level `replication/` as standalone Merkle delta / deterministic sequencer codecs. |
| Bloom filter framing | `DBL1` (embedded inside `VZT1`) vs `DBLM1` (standalone) | Both live in `gateway/` with different magic lengths (4 B vs 5 B) and headers. |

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

1. **Eliminate colliding 4-byte magics** on the next incompatible revision
   bump (`VCS1` stats, `VPC2` publisher checkpoint, `VTD1` interactive
   decision, `VFD1` correlation fold, `VSP1` query spill).
2. **Converge columnar compression on `UCT1`:** `UCT1` already wraps `CTR1`,
   `XCR1`, and `Raw` across snapshots, `colwire`, and `PJA1`. Gradually move
   standalone `VPC2`/`PAX1` callers only when benchmarks verify zero
   regression.
3. **Converge Bloom transfer headers:** unify `DBL1` (inside `VZT1`) and
   standalone `DBLM1` onto a single self-describing header format.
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
