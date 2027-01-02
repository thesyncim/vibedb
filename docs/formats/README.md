# Internals and Binary Formats Manual

[Documentation](../README.md) · [Format 0](../format.md) · [Architecture](ARCHITECTURE.md)

This manual specifies the byte-level layouts of VibeDB's live storage leaves,
columnar codecs, sidecar bundles, WAL framing, secondary indexes, wire
protocols, distributed exchange tunnels, replicated state records, and Raft
transport frames at repository revision `fbc9715d1`. Format 0 page envelopes,
root slots, redo journals, transaction markers, and catalog roots remain in
[Format 0 on disk](../format.md).

**All formats are unstable development formats.** Incompatible changes may
reuse version byte `1` without backwards compatibility. Decoders must match
the writer's revision and reject unknown magic tags, versions, nonzero
reserved bytes, truncated inputs, trailing bytes, overflows, or failing
checksums.

## Chapters

| Chapter | Specification | Scope |
| --- | --- | --- |
| Overview | [Format and protocol architecture](ARCHITECTURE.md) | Live layering at `fbc9715d1`, resolved magic collisions, invariants, and consolidation plan |
| Chapter 1 | [Storage leaves and sidecar bundle](storage-leaves.md) | `VCLF`, `VCSD`, `ALP1`, `BWV1`, `VS`, `VTD1`/`VFD1`/`VFC1`, `VCD1`/`VDF1`, `VRS1`/`VRT1`, `VSB1` (`VZM1`, `TBI1`/`BSI1`, `TDI1`/`VBD1`, `TVC1`, `VST1`), `VSK1`/`VTT1`/`WSK1`, `VRA1`, and `internal/codec` |
| Chapter 2 | [WAL and durability](wal-and-durability.md) | `VJOURNAL`, `VRED`, `VJW1` front-coded LZ4 journal batches, and crash/torn-tail recovery framing |
| Chapter 3 | [Indexes](indexes.md) | `LCI1`, `EF01`, `BFF1`, `TRG1`, `VVR1`, `IVR1`/`IRX1`/`RBTQ`/`RBQX`, `PGB1`/`BP1S`, `HLL1`/`DDS1`, `VGRAPH01`, `BFS1`, `VRNG0001`, `VTRGM001`, `VSPV0001`/`VSPV002`, `VCOLB001`/`VCOLB002`, `VHNSW001`/`VHNSW002`, and in-memory `VART` |
| Chapter 4 | [Wire protocols](wire-protocols.md) | PostgreSQL v3 framing, `VDB1` binary wire, `CWPT`, `CSBA`, `CSB2`, and `CSW1` |
| Chapter 5 | [Distributed exchange, replicated state, and Raft transport](distributed-and-replication.md) | `CSB2`/`CSD1`/`CSW1`/`CWPT`/`CSBA`/`UCT1`/`XCB2`/`VZT1`/`DBLM1`/`EJI1`/`PJA1`, `VDBCMD`/`VDBCMP`/`RMB1`/`VCR1`/`JID1`/`JCP1`/`VDBRSM`/`VDBSNAP`, `VTC1`..`VTRC`, row-lock wire, `VDRF`, peer TLS, `VDBGATE`, `VBENROL`, `VBSNAP`/`BKI1`, `VBSPREQ` |

## Conventions

- All multi-byte integers are unsigned or two's-complement **little-endian**
  unless a table explicitly marks **big-endian** (notably `shardservice` RPC
  frames, row-lock payloads, `VDRF`, `VDBGATE`, `VBSNAP`, `VBSPREQ`, and
  `VDB1`).
- Byte ranges are half-open `[start, end)` and offsets are decimal unless
  prefixed with `0x`.
- **CRC32C** always refers to the Castagnoli polynomial (`crc32.Castagnoli`),
  computed through the shared table in
  [`vibekit/crc32c`](https://github.com/thesyncim/vibekit/blob/main/crc32c/crc32c.go) (`storeio.PageChecksum`).
- **SHA-256** checksums in `internal/replicatedstate` are domain-separated:
  `SHA-256(domain || body)`.
- **Fail-closed decoding:** every decoder rejects wrong magic bytes,
  unsupported versions, nonzero reserved/flag bits, truncated input, trailing
  bytes, size overflows, and checksum mismatches.
- **Pointer-free (`noscan`) views:** zero-copy view types hold only slice
  headers and scalars so Go's GC avoids pointer scanning over raw buffers.
- **Source citations:** tables reference repository-relative paths and Go
  symbol names rather than brittle line numbers.

## Master magic registry

Every tag below is verified directly against live non-test `.go` source files
at revision `fbc9715d1`. Wiring status reflects actual cross-file references:

- **Live (multi-file)**: referenced across multiple non-test `.go` files on a
  serving, storage, or replication path.
- **Live (single-consumer)**: referenced by one external non-test file beyond
  its defining package/file.
- **Standalone**: defined in live source without external non-test callers yet.

### Storage leaves, columnar codecs, and sidecar bundles

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `VFP1` | `0x31504656` | [Verified SQL plan catalog](#verified-sql-plan-catalog) | LE, trailing CRC32C | Live | [plan_catalog.go](../../sql/driver/plan_catalog.go) |
| `ALP1` | `0x31504c41` | Adaptive lossless float64 / decimal block | LE; optional trailing 4 B CRC32C | Live | [`internal/storeio/alp_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.1/alp/alp_codec.go) |
| `BWV1` | `0x31565742` | MSB-first ByteSlice bank column (32 B hdr) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/bwv1_byteslice.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/bwv1/bwv1_byteslice.go) |
| `VS` | `0x5356` (2 B) | Structural string / FSST / timestamp / ALP column header | LE; enclosing container | Live | [`internal/storeio/structural_column.go`](../../pkg/storeio/structural_column.go) |
| `VTD1` | `0x31445456` | Shared immutable `TableDict` template + FSST dict | LE; trailing 4 B CRC32C | Live | [`internal/storeio/table_dict.go`](../../pkg/storeio/table_dict.go) |
| `VFC1` | `0x31434656` | Canonical shared-`TableDict` FSST column | LE; enclosing leaf | Live | [`internal/storeio/table_dict.go`](../../pkg/storeio/table_dict.go), [`vibecodec/tabledict`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/tabledict/table_dict_filter.go) |
| `VCD1` | `0x31444356` | Cross-column integer/timestamp delta block | LE; trailing 4 B CRC32C | Live | [`vcd1/vcd1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vcd1/vcd1.go), [`internal/storeio/vcc1_correlation.go`](../../pkg/storeio/vcc1_correlation.go) |
| `VFD1` | `0x31444656` | Shared-`TableDict` FSST string column inside compact leaf | LE; enclosing leaf | Live | [`internal/storeio/table_dict.go`](../../pkg/storeio/table_dict.go), [`vibecodec/tabledict`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/tabledict/table_dict_filter.go) |
| `VDF1` | `0x31464456` | FD dictionary fold inside `TVC1` (Go symbols retain `VFD1*` names) | LE; trailing 4 B CRC32C | Live | [`vdf1/vdf1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vdf1/vdf1.go), [`internal/storeio/vcc1_funcdep.go`](../../pkg/storeio/vcc1_funcdep.go) |
| `VRS1` | `0x31535256` | Fixed-schema compact typed columnar stripe | LE; trailing 4 B CRC32C | Live | [`internal/storeio/compact_primary_vrt1.go`](../../pkg/storeio/compact_primary_vrt1.go), [`vibecodec/vrs1`](https://github.com/thesyncim/vibecodec/blob/v0.5.0/vrs1/vrs1.go) |
| `VRT1` | `0x31545256` | Fixed-schema single-row typed tuple | LE; enclosing page | Live | [`store/durable/store_file_typed_tuple.go`](../../store/durable/store_file_typed_tuple.go) |
| `VCS1` | `0x31534356` | Compact primary leaf stripe | LE; enclosing page | Live | [`internal/storeio/compact_primary_stripe.go`](../../pkg/storeio/compact_primary_stripe.go) |
| `VST1` | `0x31545356` | Table/column optimizer stats block inside `VSB1` (Go symbols retain `VCS1*` names) | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vcs1_stats.go`](../../pkg/storeio/vcs1_stats.go), [`vibecodec/vcs1`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vcs1/vcs1_stats_builder.go) |
| `VCLF` | `0x464c4356` | [Columnar leaf](storage-leaves.md#14-typed-columnar-primary-leaves-vclf) | LE, BE ordinal base, page CRC32C | Live | [`pkg/storeio/columnar_primary_leaf.go`](../../pkg/storeio/columnar_primary_leaf.go) |
| `VCSD` | `0x44534356` | [Columnar stripe](storage-leaves.md#14-typed-columnar-primary-leaves-vclf) | LE, directory and span CRC32C | Live | [`columnbatch/stripe_directory.go`](https://github.com/thesyncim/vibecodec/blob/v0.15.4/columnbatch/stripe_directory.go) |
| `VXP1` | `0x31505856` | Primary exact leaf pack | LE; CRC32C validated | Live | [`internal/storeio/primary_exact_pack.go`](../../pkg/storeio/primary_exact_pack.go) |
| `VJTL` | `0x4c544a56` | Exact-term index leaf | LE; enclosing `SJPAGE00` | Live | [`internal/storeio/index_term_leaf.go`](../../pkg/storeio/index_term_leaf.go), [`vibetin/termleaf`](https://github.com/thesyncim/vibetin/blob/v0.3.0/termleaf/leaf.go) |
| `VJDS` | `0x53444a56` | Dense single-row exact-term leaf | LE; enclosing `SJPAGE00` | Live | [`vibetin/termleaf`](https://github.com/thesyncim/vibetin/blob/v0.3.0/termleaf/dense.go) |
| `VSB1` | `0x31425356` | Snapshot-pinned sidecar bundle | LE; trailing 4 B CRC32C | Live | [`internal/storeio/vsb1_sidecar_bundle.go`](../../pkg/storeio/vsb1_sidecar_bundle.go) |
| `TBI1` | `0x31494254` | Snapshot-pinned table `BSI1` section | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_bsi.go`](../../store/durable/store_file_bsi.go) |
| `TDI1` | `0x31494454` | Snapshot-pinned table `VBD1` section | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_bsi_dict.go`](../../store/durable/store_file_bsi_dict.go) |
| `TVC1` | `0x31435654` | Snapshot-pinned table `VCD1`/`VDF1` section | LE; trailing 4 B CRC32C | Live | [`store/durable/store_file_vcc1.go`](../../store/durable/store_file_vcc1.go) |
| `VSK1` | `0x314b5356` | Smart skip index with Binary-Fuse/XOR filters | LE; header + payload CRC32C | Live | [`smartskip/vsk1_smart_skip_index.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/smartskip/vsk1_smart_skip_index.go) |
| `VTT1` | `0x31545456` | Standalone token + trigram skip-filter trailer | LE; header CRC32C | Live | [`smartskip/vsk1_token_skip.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/smartskip/vsk1_token_skip.go) |
| `WSK1` | `0x314b5357` | Wide columnar block skip trailer | LE; header CRC32C | Live | [`vibecodec/columnarleaf`](https://github.com/thesyncim/vibecodec/tree/main/columnarleaf) |
| `VRA1` | `0x31415256` | 8-way interleaved rANS column codec | LE; trailing 4 B CRC32C | Live | [`internal/storeio/rans_column_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/rans/rans_column_codec.go) |
| `CMDL` | `0x4c444d43` | MDL Bayes-net conditional code model (used by `CTR1`) | LE; trailing 4 B CRC32C | Live | [`internal/codec/cond_mdl.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/cond_mdl.go), [`tree.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/tree.go), [`tree_encode.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/tree_encode.go) |
| `CNCD` | `0x44434e43` | Parent-conditioned dictionary-code column (used by `CTR1`) | LE; trailing 4 B CRC32C | Live | [`internal/codec/cond.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/cond.go), [`tree.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/tree.go), [`tree_encode.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/tree_encode.go) |
| `GSH1` | `0x31485347` | Grammar-shredded string column frame | LE; header/body CRC32C | Live | [`internal/codec/shred.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/shred.go) |
| `CTR1` | `0x31525443` | Unified MDL columnar tree codec frame | LE; header + trailer CRC32C | Live | [`internal/codec/tree.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/tree.go) |
| `HXP1` | `0x31505848` | 4-bit hex/UUID nibble-packed column frame | LE; header/body CRC32C | Live | [`internal/codec/hex_pack.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/hex_pack.go) |
| `AFM1` | `0x314d4641` | Lossless ALP float64 + order-1 Markov `VRA1` codec | LE; CRC32C validated | Live | [`internal/codec/alp_markov.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/alp_markov.go) |
| `XCR1` | `0x31524358` | FD-quotient + conditional `VRA1` rANS codec | LE; dual CRC32C | Live | [`internal/codec/fd_quotient_xcr1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/fd_quotient_xcr1.go) |
| `UCT1` | `0x31544355` | Unified MDL-racing columnar table (`CTR1`/`XCR1`/`Raw`) | LE; CRC32C validated | Live | [`internal/codec/unified_table_codec.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/codec/unified_table_codec.go) |
| `VDELTA01` | `56 44 45 4c 54 41 30 31` | Corpus incremental delta segment | LE; XXH64 validated | Live | [`corpus/delta/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/delta/format.go) |
| `VLXS0001` | `56 4c 58 53 30 30 30 31` | Corpus lexical statistics segment | LE; checksummed | Live | [`corpus/lexstats/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/lexstats/format.go) |
| `VREC0001` | `56 52 45 43 30 30 30 31` | Corpus record file | LE; checksummed | Live | [`corpus/recfile/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/recfile/format.go) |

### Format 0 envelopes, WAL, and durability

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `SJPAGE00` | `53 4a 50 41 47 45 30 30` | Format 0 page envelope | LE; dual CRC32C | Live | [`internal/storeio/page.go`](../../pkg/storeio/page.go) |
| `SJINL000` | `53 4a 49 4e 4c 30 30 30` | Format 0 inline superblock | LE; checksummed | Live | [`internal/storeio/inline_superblock.go`](../../pkg/storeio/inline_superblock.go) |
| `SJCATC00` | `53 4a 43 41 54 43 30 30` | Page catalog canonical record | LE; checksummed | Live | [`internal/storeio/page_catalog.go`](../../pkg/storeio/page_catalog.go) |
| `SGMIGR00` | `53 47 4d 49 47 52 30 30` | Generation migration manifest | LE; checksummed | Live | [`internal/storeio/generation_migration_manifest.go`](../../pkg/storeio/generation_migration_manifest.go) |
| `SGTVEC00` | `53 47 54 56 45 43 30 30` | Generation migration tablet vector | LE; checksummed | Removed (`internal/storeio/generation_migration_tablet_vector.go` deleted) | — |
| `SJMTRL00` | `53 4a 4d 54 52 4c 30 30` | Materialization journal capsule | LE; checksummed | Retired (slot preserved for format-0 `DataStart`) | `internal/storeio/materialization_journal.go` (deleted) |
| `VJOURNAL` | `56 4a 4f 55 52 4e 41 4c` | Format 0 redo journal header | LE; checksummed | Live | [`internal/storeio/recovery_journal_framing.go`](../../pkg/storeio/recovery_journal_framing.go) |
| `VRED` | `0x44455256` | Format 0 redo record frame | LE; sector-padded CRC32C pair | Live | [`internal/storeio/recovery_journal_framing.go`](../../pkg/storeio/recovery_journal_framing.go) |
| `VJW1` | `0x31574a56` | Front-coded LZ4 batch body inside `VRED` | LE; enclosing `VRED` CRC32C pair | Live | [`internal/storeio/vjw1_journal_codec.go`](../../pkg/storeio/vjw1_journal_codec.go), [`vibecodec/vjw1`](https://github.com/thesyncim/vibecodec/blob/v0.4.0/vjw1) |
| `MVB1` | `0x3142564d` | Sparse visibility-delta MVCC bitset frame | LE; header + trailing CRC32C | Removed in vibedb (`sql/driver/memory_fast_index.go` deleted; codec in vibekit) | [`vibekit/delta/mvcc_bitset.go`](https://github.com/thesyncim/vibekit/blob/main/delta/mvcc_bitset.go) |
| `VTXNMRK\x00` | `56 54 58 4e 4d 52 4b 00` | Cross-table transaction marker | LE; checksummed | Live | [`internal/storeio/txn_marker.go`](../../pkg/storeio/txn_marker.go) |
| `VSP1` | `0x31505356` | Format 0 split image archive | LE; SHA-256 | Live | [`internal/storeio/image_archive.go`](../../pkg/storeio/image_archive.go) |
| `VQS1` | `0x31535156` | Out-of-core query spill block | LE; header CRC32C + trailing full-block CRC32C | Removed | `query/out_of_core_exec.go` (deleted) |
| `STRROOT0` | `53 54 52 52 4f 4f 54 30` | Segmented tablet router root | LE; checksummed | Live | [`internal/storeio/segmented_tablet_router.go`](../../pkg/storeio/segmented_tablet_router.go) |
| `AMLAB000` / `AHLAB000` | ASCII 8 B | Tablet anchor map and handle | LE; checksummed | Live | [`internal/storeio/tablet_anchor_map.go`](../../pkg/storeio/tablet_anchor_map.go) |
| `VIBERVC\x00` | `56 49 42 45 52 56 43 00` | Durable root vector record | LE; checksummed | Live | [`internal/storeio/root_vector.go`](../../pkg/storeio/root_vector.go) |
| `VIBECPG\x00` / `VIBECPM\x00` / `VIBECMI\x00` | ASCII 8 B | Checkpoint group, membership, and resize intent | LE; checksummed | Live | [`store/durable/checkpoint_group.go`](../../store/durable/checkpoint_group.go) |
| `VDBCAT\x00\x02` | `56 44 42 43 41 54 00 02` | Durable catalog commit envelope | LE; checksummed | Live | [`sql/driver/catalog_envelope.go`](../../sql/driver/catalog_envelope.go) |
| `VDBTXSTG` | `56 44 42 54 58 53 54 47` | Staged local commit record | LE; checksummed | Live | [`sql/driver/staged_commit.go`](../../sql/driver/staged_commit.go) |

### Indexes, sketches, and statistics

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `LCI1` | `0x3149434c` | Learned-CDF monotone leaf directory | LE; CRC32C validated | Live | [`index/learned_cdf.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/learned_cdf.go) |
| `EF01` | `0x31304645` | Succinct Elias-Fano monotone postings | LE; trailing 4 B CRC32C | Live | [`index/elias_fano.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/elias_fano.go) |
| `BFF1` | `0x31464642` | 3-wise Binary Fuse filter (8-bit / 16-bit) | LE; trailing 4 B CRC32C | Live | [`index/binary_fuse.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/binary_fuse.go) |
| `TRG1` | `0x31475254` | Roaring trigram substring `LIKE` index | LE; CRC32C validated | Live | [`index/trigram_roaring.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/index/trigram_roaring.go) |
| `VBM1` | `0x314d4256` | Canonical 64K Array/Bitmap/Run container | LE; trailing 4 B CRC32C | Live | [`vibekit/bitmap/codec.go`](https://github.com/thesyncim/vibekit/blob/main/bitmap/codec.go) |
| `VRP1` | `0x31505256` | Hybrid Roaring + Run + Elias-Fano postings | LE; trailing 4 B CRC32C | Live | [`postings/roaring_postings.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/roaring_postings.go) |
| `BSI1` | `0x31495342` | Bit-sliced index over `VRP1` slices | LE; trailing 4 B CRC32C | Live | [`postings/vrp1_bsi.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi.go) |
| `VBD1` | `0x31444256` | Order-preserving string dictionary `BSI1` | LE; trailing 4 B CRC32C | Live | [`postings/vrp1_bsi_dict.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/postings/vrp1_bsi_dict.go) |
| `VZM1` | `0x314d5a56` | Column-major extent zonemap table | LE; CRC32C validated | Live | [`zonemap/zonemap_table.go`](https://github.com/thesyncim/vibedb-corpus/blob/v0.3.1/zonemap/zonemap_table.go) |
| `VVR1` | `0x31525656` | Flat Vamana + RaBitQ-ex vector graph | LE; header CRC32C | Live | [`internal/hnsw/vamana_rabitq_flat.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/vamana_rabitq_flat.go) |
| `PGB1` | `0x31424750` | BP128 inverted BM25 full-text index | LE; header CRC32C | Live | [`internal/pgfts/bm25_bp128.go`](https://github.com/thesyncim/vibetin/blob/main/pgfts/bm25_bp128.go) |
| `BP1S` | `0x53315042` | Snapshot-pinned durable `PGB1` sidecar | LE; header CRC32C | Live | [`store/durable/store_file_fts_bp128.go`](../../store/durable/store_file_fts_bp128.go) |
| `HLL1` | `0x314c4c48` | Streaming HyperLogLog++ 16K sketch | LE; trailing 4 B CRC32C | Test-only | [`query/streaming_sketches_impl_test.go`](../../query/streaming_sketches_impl_test.go) |
| `DDS1` | `0x31534444` | Streaming collapsing DDSketch quantile sketch | LE; trailing 4 B CRC32C | Test-only | [`query/streaming_sketches_impl_test.go`](../../query/streaming_sketches_impl_test.go) |
| `SBF1` | `0x31464253` | SafeBound join cardinality upper-bound stats | LE; CRC32C validated | Live | [`query/safebound_stats.go`](../../query/safebound_stats.go) |
| `VDBSTAT1` | `56 44 42 53 54 41 54 31` | Persisted `ANALYZE` statistics blob | LE; checksummed | Live | [`vibedb-ext/planner/analyze_wire.go`](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/analyze_wire.go) |
| `VGRAPH01` | `56 47 52 41 50 48 30 31` | Property graph persistent format | LE; checksummed | Live | [`internal/vgraph/format.go`](https://github.com/thesyncim/vibegraph/blob/main/format.go) |
| `BFS1` | `0x31534642` | Graph traversal stream frame | LE; checksummed | Live | [`graph/traversal_stream.go`](https://github.com/thesyncim/vibegraph/blob/main/graph/traversal_stream.go) |
| `VRNG0001` / `VRNGEND1` | ASCII 8 B | Range index persistent header/footer | LE; checksummed | Live | [`internal/rangeidx/persist.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/rangeidx/persist.go) |
| `VTRGM001` / `VTRGMEND` | ASCII 8 B | Trigram index persistent header/footer | LE; checksummed | Live | [`internal/trgm/persist.go`](https://github.com/thesyncim/vibetin/blob/main/trgm/persist.go) |
| `VSPV0001` / `VSPVEND!` / `VSPV002\x00` | ASCII 8 B | Sparse vector index persistence | LE; checksummed | Live | [`internal/sparsevec/persist.go`](https://github.com/thesyncim/vibevec/blob/main/sparsevec/persist.go), [`sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/sparsevec/sealed_v2.go) |
| `VCOLB001` / `VCOLBEND` / `VCOLB002` | ASCII 8 B | ColBERT index persistence | LE; checksummed | Live | [`internal/colbert/persist.go`](https://github.com/thesyncim/vibevec/blob/main/colbert/persist.go), [`sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/colbert/sealed_v2.go) |
| `VHNSW001` / `VHNSWEND` / `VHNSW002` | ASCII 8 B | HNSW index persistence | LE; checksummed | Live | [`internal/hnsw/persist.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/persist.go), [`sealed_v2.go`](https://github.com/thesyncim/vibevec/blob/main/hnsw/sealed_v2.go) |
| `vdbT` / `tin{D,C,S,F,G,I}` | ASCII 4 B | `tin` sidecar and wire stats/segment frames | LE; checksummed | Live | [`store/durable/store_file_tin_persist.go`](../../store/durable/store_file_tin_persist.go), [`internal/tin/sealed_stream.go`](https://github.com/thesyncim/vibetin/blob/main/tin/sealed_stream.go) |

### Wire protocols, exchange, replication, and Raft transport

| Magic (ASCII) | Hex (LE u32 / bytes) | Role | Endian / integrity | Status | Authoritative source |
| --- | --- | --- | --- | --- | --- |
| `CSB2` | `0x32425343` | Multi-column streaming wire frame | LE; trailing 4 B CRC32C | Live | [`internal/colwire/stream_frame_v2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_frame_v2.go) |
| `CSD1` | `0x31445343` | Cross-frame delta dictionary frame | LE; trailing 4 B CRC32C | Live | [`internal/colwire/stream_dict.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_dict.go) |
| `CSW1` | `0x31575343` | Structural / `ALP1` wire column | LE; trailing 4 B CRC32C | Live | [`internal/colwire/stream_dict.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/stream_dict.go), [`pgwire/csb2_direct.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pgwirecluster/csb2_direct.go) |
| `CWPT` | `0x54505743` | Zero-transcode storage passthrough frame | LE; header CRC32C over body | Live | [`internal/colwire/passthrough.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/colwire/passthrough.go) |
| `CSBA` | `0x41425343` | Adaptive sparse-filter envelope over `CSB2` | LE; body CRC32C + inner `CSB2` CRC32C | Live | [`shardservice/replicated_query_encode.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_query_encode.go), [`pgwire/csba.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pgwirecluster/csba.go) |
| `XCB2` | `0x32424358` | Distributed shuffle exchange block | LE; header CRC32C + conditional body CRC32C | Live | [`internal/exchange/block_csb2.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange/block_csb2.go) |
| `VZT1` | `0x31545a56` | Zero-transcode shard streaming tunnel | LE; dual CRC32C (header + frame) | Live | [`gateway/zero_transcode_stream.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/zero_transcode_stream.go) |
| `DBLM1` | `44 42 4c 4d 31` | Unified predicate-transfer Bloom filter (standalone and inside `VZT1`) | LE; header CRC32C over hdr+payload | Live | [`gateway/distributed_predicate_transfer.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_predicate_transfer.go), [`zero_transcode_stream.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/zero_transcode_stream.go) |
| `EJI1` | `0x31494a45` | Portable verified `exprjit` IR wire frame | LE; trailing 4 B CRC32C | Live | [`internal/exprjit/ir_wire.go`](https://github.com/thesyncim/vibeexpr/blob/main/ir_wire.go) |
| `PJA1` | `0x31414a50` | Shard `exprjit` partial aggregate frame | LE; trailing 4 B CRC32C | Live | [`shardservice/exprjit_pushdown.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/exprjit_pushdown.go) |
| `VDB1\x00\x01\x00\x00` | `56 44 42 31 00 01 00 00` | Native binary client wire protocol | Protocol-specific | Live | [`pgwire/binary_wire.go`](../../pgwire/binary_wire.go) |
| `VDBCMD\x00\x00` | `56 44 42 43 4d 44 00 00` | Outer deterministic replication command | LE; 8 B `CRC32C \|\| ^CRC32C` | Live | [`internal/replication/command.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/command.go) |
| `VDBCMP\x00\x00` | `56 44 42 43 4d 50 00 00` | Retained command completion envelope | LE; 8 B `CRC32C \|\| ^CRC32C` | Live | [`internal/replication/completion.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/completion.go) |
| `RMB1` | `0x31424d52` | Template-compressed mutation batch | LE; trailing 4 B CRC32C | Live | [`internal/replication/compact_batch_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/compact_batch_codec.go) |
| `VCR1` | `0x31524356` | Vectorized columnar Raft batch | LE; trailing 4 B CRC32C | Live | [`internal/replication/vcr1_columnar_batch_log.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/vcr1_columnar_batch_log.go) |
| `JID1` / `JCP1` | `0x3144494a` / `0x3150434a` | Apply-time JSON integer-delta (`1..1024` fields) and column-patch descriptors | LE; enclosing `VDBCMD` | Live | [`internal/replication/json_delta.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/json_delta.go), [`internal/replicatedstate/json_delta.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/json_delta.go) |
| `VDBRSM\x00\x00` | `56 44 42 52 53 4d 00 00` | Replicated state header | LE; trailing 32 B domain SHA-256 | Live | [`internal/replicatedstate/state_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/state_codec.go) |
| `VDBTCTL\x00` .. `VDBTREL\x00` | ASCII 8 B | Hidden transaction state records | LE; trailing 32 B domain SHA-256 | Live | [`internal/replicatedstate/transaction_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_codec.go) |
| `VDBSNAP\x00` / `VDBSCHK\x00` / `VDBSREL\x00` / `VDBSEND\x00` | ASCII 8 B | Snapshot artifact stream (`UCT1`/LZ4 chunks) | LE; domain SHA-256 | Live | [`internal/replicatedstate/snapshot_artifact.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact.go), [`snapshot_uct1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_uct1.go) |
| `VTC1` / `VTP1` | `0x31435456` / `0x31505456` | Inline txn coordinator and target records | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/codec.go) |
| `VTX1` | `0x31585456` | Interactive MVCC decision record | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/interactive_mvcc.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go) |
| `VTI1` / `VTCI` | `0x31495456` / `0x49435456` | Interactive MVCC intent and coordinator lease | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/interactive_mvcc.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go), [`interactive_record.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_record.go) |
| `VTJ1` / `VTCT` / `VTTT` | `0x314a5456` / `0x54435456` / `0x54545456` | Local txn journal and compacted tombstones | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/journal.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal.go) |
| `VTM1` / `VTCM` | `0x314d5456` / `0x4d435456` | Segmented txn manifest page & coordinator | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/manifest.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/manifest.go) |
| `VTRC` | `0x43525456` | Replicated txn control body | LE; trailing 4 B CRC32C | Live | [`internal/distributedtxn/replicated_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/replicated_codec.go) |
| `VDRF` | BE `0x56445246` | Raft peer transport frame (format 2) | BE; mTLS-authenticated stream | Live | [`internal/rafttransport/frame.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/frame.go) |
| `VDBGATE\x00` | `56 44 42 47 41 54 45 00` | Internal build compatibility preface (104 B) | BE capability words | Live | `internal/buildgate/preface.go` |
| `VBENROL\x00` / `VBENACK\x00` | ASCII 8 B | Enrollment control RPC & ACK | BE; `TrafficShardControl` | Live | [`internal/rafttransport/enrollment_control.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/enrollment_control.go) |
| `VBSNAP\x00\x00` | `56 42 53 4e 41 50 00 00` | Snapshot transfer descriptor (232 B) | BE; fixed-width | Live | [`internal/snapshottransfer/descriptor.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/descriptor.go) |
| `VBSREQ\x00\x00` / `VBSRES\x00\x00` | ASCII 8 B | Snapshot transfer request/response | BE; `TrafficSnapshot` | Live | [`internal/snapshottransfer/service.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/service.go), [`source_control.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/source_control.go) |
| `BKI1` | `0x31494b42` | LZ4+CRC32C backup/snapshot chunk stream | LE; per-chunk + EOF CRC32C | Live | [`internal/backupimage/stream.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/backupimage/stream.go), [`internal/snapshottransfer/bki1_wire.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/bki1_wire.go) |
| `VBSPREQ\x00` / `VBSPRES\x00` | ASCII 8 B | Range-split artifact stream RPC | BE; `TrafficSnapshot` | Live | [`internal/splitartifact/protocol.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/splitartifact/protocol.go) |

Subsystem-local control and persistence families are also live at `fbc9715d1`:
`VRL*` (`internal/requestledger`), `VRG*` (`internal/routegate`), `VEL*`
(`internal/executionpin`), `VMB1` (`shardservice/mutation_batch.go`), `VSC1`
(`shardcontrol/journal.go`), `VPIT` (`internal/pitr`), `VNS1`/`VIS1`/`VRPL`
(`gateway/`), `VDPA` (`clusterdriver/distributed_transaction.go`), `VDBRWAL\x00`/
`VDBRREC\x00`/`VDBSEGH\x00`/`VDBNODE\x00` (`internal/raftstore`), and
`VBCLUSBK`/`VBCONSBK`/`VBRSTACT`/`VBRSGRNT` (`internal/clusterbackup`,
`internal/clusterrestore`).

## Context disambiguation

All four historical 4-byte ASCII magic collisions have been eliminated at
`fbc9715d1` (**zero live 4-byte magic collisions remain**):

| Former tag | Retained format | Renamed format (hex) | Notes |
| --- | --- | --- | --- |
| `VCS1` | Compact primary leaf stripe ([`internal/storeio/compact_primary_stripe.go`](../../pkg/storeio/compact_primary_stripe.go)) | **`VST1`** (`0x31545356`) — optimizer stats block inside `VSB1` ([`internal/storeio/vcs1_stats.go`](../../pkg/storeio/vcs1_stats.go)) | Go exported symbols retain `VCS1*` names (`VCS1StatsView`, `VCS1Builder`, `OpenVCS1Into`, `OpenVCS1Stats`, `VSB1.VCS1`) |
| `VTD1` | Shared immutable `TableDict` template + FSST dictionary ([`internal/storeio/table_dict.go`](../../pkg/storeio/table_dict.go)) | **`VTX1`** (`0x31585456`) — interactive MVCC decision record ([`internal/distributedtxn/interactive_mvcc.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go)) | `decisionMagic` encodes `VTX1` for both format versions `1` and `2` |
| `VFD1` | Shared-`TableDict` FSST string column inside a compact leaf ([`internal/storeio/table_dict.go`](../../pkg/storeio/table_dict.go)) | **`VDF1`** (`0x31464456`) — FD dictionary fold inside `TVC1` ([`vdf1/vdf1.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.2/vdf1/vdf1.go), [`internal/storeio/vcc1_funcdep.go`](../../pkg/storeio/vcc1_funcdep.go)) | Go symbols retain `VFD1*` names (`OpenVFD1Into`, `VFDNullCode`, `DefaultVFDMaxExcPct`, `VCS1CorrFlagVFD1`) |
| `VSP1` | Format 0 split image archive ([`internal/storeio/image_archive.go`](../../pkg/storeio/image_archive.go)) | **`VQS1`** (`0x31535156`) — out-of-core query spill block (`query/out_of_core_exec.go`, removed) | Separate header CRC32C and full-block trailing CRC32C |

`VPC2` now identifies only the local publisher checkpoint file `.publisher-v1`
([`snapshot/publisher_resume.go`](../../snapshot/publisher_resume.go)) after
retiring the `internal/storeio` cascade frame codec.

Intentional cross-package reuses of the **same** logical format are not
collisions: `CSW1` (`colwire` + `pgwire`),
`VDBSNAP\x00` (`replicatedstate` + `clusterbackup` + `pitr`), `VDBSTAIL`
(`rangesplit`), `VRPL` (`requestledger` + `gateway`), and `VBSREQ\x00\x00`/
`VBSRES\x00\x00` (`snapshottransfer`).

## Removed formats (verified absent at `fbc9715d1`)

The following legacy or prototype tags referenced by older documentation no
longer exist anywhere in non-test Go code on `origin/main` (`fbc9715d1`):

`CSC1`, `VJW2`, `VGCB`, `SMF1`, `VCDU`, `TTD1`, `VPR1`, `VJS1`, `VER1`,
`VBF1`, `VDW1`, `VDP1`, `ISDM`, `RS01`, `VRB1`, `SRF1`, `DRF1`, `HLC1`,
`HK1\x01`, `DML1`, `VDV1`, `VLD1`, `VHA1`, `VPKQ`, `VMH1`, `VAC1`, `HCS1`,
`HVQ1`, `IVH1`, `VWS1`, `GCR1`, `DLOC`, `DRUN`, `CPC1`, `SLM1`, `SLA1`,
`CWL1`, `WEL1`, `MBS1`, `IPM1`, `VDR1` (and `replication/delta_catchup.go`),
plus retired `VPK1`, `VPTD`, `VPT2`, `VPC2` cascade framing, `PAR1` Parquet
interchange, `VBPW`, `VZW1`, `latemat_direct`, `uct1_frame`, `VWF1`, `VDS1`,
`VDSQ`, `VCSW`, `VZM2`, `DBL1` (unified onto `DBLM1`), and `JID2` (unified
onto `JID1`).


## Verified SQL plan catalog

File databases store `plan_functions.vdb` under the database's `.tables`
directory. The maximum file size is 9 MiB. All lengths are in bytes.

| Offset | Size | Meaning |
| --- | ---: | --- |
| 0 | 4 | ASCII `VFP1` |
| 4 | 4 | Total file length including checksum |
| 8 | 4 | Number of functions, at most 1,024 |
| 12 | Variable | Records sorted by strictly increasing lowercase name |
| Length minus 4 | 4 | CRC32C of all preceding bytes |

A record begins with two little-endian uint16 lengths for the name and
source, followed by those bytes in order. Names are ASCII identifiers of
1–63 bytes. Each source is at most 8,192 bytes and contains an unpadded
standard Base64 `EJI1` expression frame, `in.count:<graph>` or
`in.any:<graph>`. The loader checks every record and rejects trailing
bytes before binding. The type signature comes from the verified source.
Executables and graph snapshots remain in memory.

DDL writes a temporary file in the same directory, syncs its contents,
renames it and syncs the directory. A failed directory sync after rename
publishes the visible generation, reports an unknown commit outcome and
leaves the table-directory fence pending for retry.
