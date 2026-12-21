# Cluster result wire inventory

Every place that writes, reads, sizes or interprets the row-major JSON cell
grammar that carries query results between shards and gateways. Line numbers
are for commit `dc545b1`. This page is the change map for replacing that
grammar with a columnar typed batch format. The baseline numbers come from
`shardservice/wire_baseline_bench_test.go`.

## The v1 grammar (replaced by wire v2, below)

`ResponseRows` (kind 1): `u32 ncols`, then per column `u32 len + name + u32 OID`
(always 114, `pgOIDJSON`, `shardservice/execute.go:74`), then `u32 nrows`, then
for each row and each column `u8 null`. A non-null cell continues with
`u32 BE len + JSON text`. Trailers follow: position, document scan, exchange,
transaction, observed timestamp and SQL cursor.

`ResponseRowBatch` (kind 6) carries the same cells after
`u32 seq, u8 final, u32 ncols`, with column metadata only in `seq == 0`.

A cell is `exchange.Cell{Null bool; Bytes []byte}`
(`internal/exchange/block.go:158`), aliased as `shardservice.Cell`
(`shardservice/wire.go:1226`). The gateway's `Result.Rows [][]shardservice.Cell`
(`gateway/executor.go:269`) is the in-memory form of that grammar.

## Wire v2: columnar result rows

`wireVersion` is 2. Result rows travel as one `internal/colwire` batch per
frame instead of per-cell JSON text.

- `ResponseRows`: `ncols:uvarint (name_len:uvarint name oid:uvarint)*`, then
  the rows section, then the unchanged trailers.
- `ResponseRowBatch`: `seq:u32 final:u8 ncols:uvarint`, the column list only
  when `seq == 0`, then the rows section.
- Rows section: `form:u8 payload:uvarint batchLen:uvarint npad:u8 pad batch`.
  Form 0 is a typed colwire batch. Form 1 carries opaque byte cells (locator,
  primary key, documents, FTS stats blob) as a colwire string column whose
  values are the cell bytes, never re-parsed. `batchLen` 0 means no rows.
  `npad` aligns the batch to 8 bytes within the frame body when the batch is
  at least 256 bytes. `payload` is the shard's logical cell charge, so the
  gateway's admission verdict on a socket reply equals the in-process one.

One size rule is shared by every encoder, materializer and admission check
(`shardservice/rowdata.go`): a cell's payload is 0 for NULL, 1 for a bool,
`max(8, len(spelling))` for a number, the text length for a string, and the
raw length for JSON. A cell's frame charge is 1 for NULL and `5 + payload`
otherwise, plus `rowColumnReserve` (256) per column and a 45-byte fixed
header. These are upper bounds on the encoded frame, so an admitted result
always fits its limit. They are no longer exact frame sizes.

`ShardResponse.Data` (`RowData`) holds the rows in one of three forms: a
colwire builder (encode side), a parsed batch that borrows the decode
workspace, or owned row-major `query.Cell`s. Typed access:

- `ShardResponse.TypedColumn(col, dst []query.Cell) ([]query.Cell, error)` and
  `RowData.DecodeColumn(col, dst)` decode one column into a reused slice.
  A batch-oriented table-access reader can hand colwire columns through this
  without a row-major copy.
- `RowData.Cell(row, col)` gives random access.
- `DirectSQLTarget.Materialize(resp)` fills the pgwire `query.Result` column
  at a time and owns only variable-width bytes when the batch is borrowed.
- `ShardResponse.JSONRows()` is the single legacy bridge. It materializes
  `Rows` once, in one arena, for consumers that still read JSON cells.

### After (wire v2, 4096 rows, `-benchtime=1s`, same 4-core Xeon 2.3 GHz)

ns per row; allocs per op in parentheses where not zero. "decode typed" is
frame decode plus `DirectSQLTarget.Materialize`; "decode rowbatch" is
row-batch frame decode plus `TypedColumn` over every column.

| dataset | B/row v1 to v2 | encode (RF3 cursor) v1 to v2 | encode (row batch) v1 to v2 | decode v1 to v2 typed | decode rowbatch v1 to v2 |
| --- | --- | --- | --- | --- | --- |
| ids_ints | 34.3 to 5.5 | 28.4 to 72.8 | 128.8 (20) to 118.7 (3) | 82.0 to 14.1 | 128.0 (3) to 8.2 (1) |
| orders | 103.5 to 15.5 | 69.7 to 292.3 | 317.9 (42) to 349.9 (3) | 245.1 to 142.4 | 309.5 (5) to 37.0 (1) |
| docs | 122.1 to 31.5 | 23.8 to 238.3 | 179.4 (44) to 276.7 (3) | 136.8 to 78.0 | 180.8 (5) to 41.5 (1) |
| wide_mixed | 177.5 to 33.5 | 136.4 to 510.0 | 543.2 (65) to 743.2 (6) | 568.1 to 239.5 | 687.7 (7) to 69.6 (1) |

Frames are 3.9 to 6.7 times smaller and typed decode is 1.7 to 15.6 times
faster. Shard-side encode costs more CPU than spelling JSON, because the
colwire builder stages every cell, collects column statistics, chooses an
encoding, and tries LZ4 on bodies of 64 KiB or more. Profiles put that time in
`colwire.(*Builder).Append`, number canonicalization, float formatting and LZ4
(about 12 percent on wide_mixed). The builder internals are a separate
workstream.

### Still on the JSON bridge (follow-ups)

Each of these calls `ShardResponse.JSONRows()` and reads JSON cells:

- `gateway/executor.go`: multi-shard `fanout`, `fanoutGroupedBatches`,
  `doPaged`, paged-cursor accumulation in `single`, and
  `captureIndexedMutation`.
- `gateway/merge.go`: `mergeRowsWindow`, `validateRowResults`,
  `mergeAggregateRows`, `mergeGroupedAggregateRows`, `concatRows`, `kwayMerge`
  and legacy pages in `shardRun.setPage`. `cursorStream` and `shardRun.decode`
  read typed pages directly.
- `gateway/distributed_fts.go`, `gateway/exchange_grouped.go`,
  `gateway/global_index_backfill.go`, `gateway/global_index_lifecycle.go`,
  `gateway/global_index_read.go`, `gateway/pgwire_analyze.go`,
  `gateway/replicated_participant_page.go`, and
  `gateway/schema_ddl_preflight.go`.
- `shardservice/fts.go` `applyFTSGlobalScore`: scoring still parses and
  formats JSON cells.
- The repartition exchange (VBXB) is unchanged: `executeRepartition`,
  `pushReducedRows` and `internal/exchange`. Section 5 has the details.

## v1 baseline (4096 rows; medians of `-count=3 -benchtime=2s`, 4-core Xeon 2.3 GHz)

The table lists ns per row and B per row. Decode means frame decode plus the
gateway's `ParseJSONCell`.

| dataset | B/row | encode (RF3 cursor) | encode (row batch) | decode frame | ParseJSONCell | decode | roundtrip |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ids_ints (3 col) | 34.3 | 28.5 | 118.4 (20 allocs) | 14.7 | 66.3 | 80.5 | 117.2 |
| orders (6 col) | 103.5 | 62.9 | 268.4 (42 allocs) | 35.1 | 199.1 | 240.5 | 302.4 |
| docs (2 col) | 122.1 | 22.5 | 166.1 (44 allocs) | 10.7 | 120.8 | 132.9 | 159.2 |
| wide_mixed (12 col) | 177.5 | 123.2 | 538.3 (65 allocs) | 68.3 | 461.9 | 519.3 | 650.5 |

`ParseJSONCell` takes 82 to 91 percent of gateway decode time. The RF3 cursor
encode, frame decode, parse and roundtrip paths make no allocations once their
workspaces are warm. The row-batch encode allocates because `FrameEncoder`
drops arenas above 64 KiB (`shardservice/codec.go:515`, `:549`), so every
large batch frame is rebuilt by repeated `append` growth. It also copies every
cell twice: once into the cell arena, then again into the frame. The row-batch
decode allocates `[][]Cell` and `[]Cell` per frame
(`shardservice/codec.go:2885`).

## 1. Shard-side encoders

| Location | What | Typed input available? |
| --- | --- | --- |
| `shardservice/codec.go:2562` `FrameEncoder.EncodeResponse` | Canonical `ResponseRows` (`:2597`) and `ResponseRowBatch` (`:2624`) cell loops | Takes `[][]Cell` JSON. Would need a typed batch field on `ShardResponse`. |
| `shardservice/replicated_wire.go:1290` `appendEncodedShardResponseFrame` | Duplicate of the above for in-process `sqlResult` inside replicated and mux envelopes (`:1325`, `:1352`) | Same as above. |
| `shardservice/replicated_wire.go:1261` `estimateShardResponseWireBytes` | Size hint (`5 + len(Bytes)` per cell) | Becomes a typed size. |
| `shardservice/replicated_query_encode.go:48` `encodeSQLReadCursorInto` | **Hot path.** The RF3 SQL read streams a `query.Cursor` straight to the frame, using `Payload()` or else `AppendJSON` (`:130`). Callers: `replicated_query.go:1472`, `:1607`, `:1656`, `:1663` (via `encodeSQLReadCursor` `:150`), `replicated_query_as_of.go:104` | Yes. It already reads `query.Cell`. |
| `shardservice/replicated_query_encode.go:218` `materializeSQLReadCursor` | In-process semantic reply: JSON `Cell` slab plus a parallel `TypedCells` | Yes. The JSON half can be dropped. |
| `shardservice/replicated_query_encode.go:325` `materializeSQLReadCursorDirect` | Fused local path into `DirectSQLTarget`. Computes JSON length (`:419`) only for size parity | Yes. Only the sizing assumes JSON. |
| `shardservice/execute.go:1783` `streamCursorBatches` | **Hot path.** The socket row-batch stream: sizing pass with `AppendJSON` (`:1846`), then copy into the arena (`:1866`) | Yes, from `sqldriver.Cursor`. |
| `shardservice/execute.go:2123` `collectRows` | Socket `ResponseRows`. Allocates one cell per `AppendJSON(nil)` (`:2133`). Caller `executeQuery` `:1727` | Yes. |
| `shardservice/execute.go:598` `executeRepartition` (`:671`–`:676`) | Repartition producer: `AppendJSON` into VBXB rows | Yes. |
| `shardservice/sql_cursor.go:539` `sqlCursor.page` (`:556`–`:596`) | Paged RF3 SQL cursor: copies payload or `AppendJSON`, then rebases. `EncodeResponse` at `:528`, `:620` | Yes. |
| `shardservice/execute.go:967` `executeGlobalIndexLookup` (`:997`) | `locator` column | No. Opaque bytes; see section 7. |
| `shardservice/execute.go:1006` `executeMutationCapture` (`:1040`–`:1073`) | `primary_key`, `document`, `before_document`, `after_document` | No. Opaque document bytes. |
| `shardservice/execute.go:1112` `executeDocumentScan` (`:1145`) | `primary_key`, `document` | No. Opaque. |
| `shardservice/replicated_query.go:1418` | RF3 global-index `locator` rows | No. Opaque. |
| `shardservice/fts.go:647` `executeFTSStats` (`:691`–`:692`) | Binary FTS stats blob in a "JSON" column | No. Opaque binary. |
| `shardservice/fts.go:708` `applyFTSGlobalScore` (`:768`, `:853`), `:943` `finishFTSOrdered` (`:967`), `:988` `formatFTSScoreCols` (`:1006`) | Re-parses result cells as JSON and writes formatted score cells | Typed float would remove the parse and format. |
| `shardservice/replicated_graph.go:25` `set`, `:94` `encodeGraphRow` (`:95`) | Single-cell graph page with a hand-rolled `ResponseRows` frame | No. Opaque binary page. |
| `shardservice/reducer.go:97` `pushReducedRows` (`:112`, `:134`) | Reduced aggregate rows into VBXB | Via `distributedagg` JSON spellings. |
| `shardservice/replicated_dispatch.go:420` `WireReplicatedReply` (`:428`) | `EncodeResponse` of a semantic reply | Same as `EncodeResponse`. |

## 2. Decoders

| Location | What |
| --- | --- |
| `shardservice/codec.go:2764` `decodeResponseBodyInto` | The single decoder for both kinds: `ResponseRows` with a reusable workspace (`:2786`–`:2856`), `ResponseRowBatch` always allocating (`:2858`–`:2906`). Entry `DecodeResponse` `:2718`, workspace `:2729`. |
| `shardservice/replicated_wire.go:131` `DecodeReplicatedSQLResponseInto` | Nested RF3 SQL frame, raft- and mux-carried in `ReplicatedResponse.Value`. Callers: `gateway/replicated_semantic.go:433` `semanticReplyFromWireInto` and `shardservice/replicated_dispatch.go:320` `fillSemanticReplyFromExecutedResponse`. |
| `gateway/client.go:610` `roundTrip` (`:643`), `:673` `roundTripBatches` (`:714`, `:721`) | Socket shard client. |
| `shardservice/repartition.go:130` `roundTripExchangePeer` (`:156`) | Exchange peer replies (completion only). |
| `shardservice/replicated_dispatch.go:547` `cloneShardResponse` (`:566`) | Clones every cell's `Bytes`. |

Mux and raft carriers (`shardservice/replicated_mux_wire.go:437`, `:550`,
`:866`, `:950`; `shardservice/replicated_wire.go:1135`) treat the inner SQL
frame as opaque bytes. They change only through
`appendEncodedShardResponseFrame` and `estimateShardResponseWireBytes`.

## 3. Size accounting that assumes JSON cell sizes

| Location | Rule |
| --- | --- |
| `gateway/pgwire.go:2189`–`:2197`, `:2268` `retainedResultBytes` | `rows*cols*64 + 2*sum(len(Bytes))` |
| `gateway/pgwire.go:2017` | Same rule from `DirectSQLTarget.PayloadBytes` |
| `shardservice/replicated_dispatch.go:29`–`:34` `WireBytes` / `PayloadBytes` | Documented as JSON wire parity |
| `gateway/executor.go:1561` | Uses `directTarget.WireBytes` |
| `shardservice/replicated_query.go:1269` `replicatedSQLResponseFits` | Exact frame budget: `1 + 4 + len` per cell |
| `shardservice/replicated_query_encode.go` `take()` in both materializers (`:224`, `:342`) | Same budget |
| `shardservice/execute.go:1833`–`:1855` `pendingBytes`, `:552` `responsePayloadBytes`, `:385` | Row-batch limits |
| `shardservice/sql_cursor.go:567` | `size += 5 + len` page budget |
| `gateway/client.go:787` `rowBatchSizes` (`:796`) | Validates the negotiated batch limit against JSON bytes |
| `gateway/executor.go:2087` `responseBytes`, `:1923` `fanoutGroupedBatches` charge, `:2099` `appendGroupedBatch` | Gateway merge admission |
| `gateway/exchange_grouped.go:319`–`:347` `consumeReducedPartition`, `:568` `fanoutReplicatedRepartitionGrouped` | Exchange output admission |
| `gateway/distributed_agg_avg.go:431` `finalizeAVGColumnsAndRows` | AVG output admission |
| `gateway/coordinator_query.go:327`–`:417` `evalCoordinatorRowsWithStats` | Coordinator segment cost |
| `internal/distributedagg/grouped.go:263`, `:309`, `:382` | Aggregate state and output caps |
| `internal/exchange/block.go:379` `AppendRow` (`:396`–`:464`) | VBXB byte limits |

All of these need one typed-size rule that the encoder, in-process
materializers and gateway admission share. Today the RF3 and socket verdicts
match only because each one recomputes the JSON length.

## 4. Gateway consumers, by purpose

### pgwire output (2 sites)

`gateway/pgwire.go:2177` `materializeGatewayResult` and
`gateway/replicated_sql_stream.go:287` `cursorStream.NextBatch` call
`query.ParseJSONCell` on every cell. **This is the dominant decode cost.**
`TypedCells` (`gateway/pgwire.go:2225`, from `replicated_query.go:255`, `:497`
and `replicated_follower_read.go:300`) already skips the parse on in-process
replies. **Typed query.Cell: yes, directly.** The format can decode straight
into `query.ResultColumn.Cells`.

### Merge and sort (about 10 sites)

`gateway/merge.go`: `:94` `classifyCellInto` re-lexes JSON per compare key,
`:460` `groupedTopK`, `:533` `groupedFullSort`, `:573`
`prepareGroupedSortEntry`, `:600` `groupedEscapedTextBytes`, `:648`
`mergeRows`/`:652` `mergeRowsWindow`, `:705` `validateRowResults`, `:862`
`concatRows`, `:873` `shardRun.decode`, `:888` `kwayMerge`. Also the
`gateway/replicated_sql_stream.go:242` `nextRow` heap merge and
`gateway/replicated_query.go:103` `DoBatches`.

**Typed query.Cell: yes.** `cellValue` mirrors `query.Cell` kinds, so the
compare could use typed int, float and string values with no lexing.

### Aggregates (about 12 sites)

- `gateway/merge.go:839` `groupedAggregateMerger`
- `gateway/executor.go:1785` `fanoutGroupedBatches`, `:2048` `emptyAggregateResult`
- `gateway/distributed_agg_avg.go:446` `computeExactAVGCell` and `:494` `computeFloat8AVGCell`, which parse number text
- `internal/distributedagg/aggregate.go:111`, `:281`, `:425`, `:454`, `:471` `MergeCells`, which work on JSON number spellings
- `internal/distributedagg/grouped.go:189` `Merger.Add` and `:341` `Finish`
- `internal/distributedagg/float8_sum.go:22`

**Typed query.Cell: yes for COUNT, SUM, MIN and MAX on int and float.** Exact
numeric SUM keeps its decimal spelling, so it needs a decimal or bytes cell.
Group keys use `JSONGroupKeyEncoder` and need a typed key encoder that
produces the same bytes.

### Exchange and repartition (5 sites)

- `gateway/exchange_partition.go:38` `exchangeRowPartitioner.Partition` and `shardservice/repartition.go:24` `repartitionPartitioner.Partition` hash `JSONGroupKeyEncoder(cell.Bytes)`. **Partition placement must stay identical on shard and gateway.**
- `gateway/exchange_grouped.go:279` `consumeReducedPartition`, `:607` `partitionGroupedRow`
- `gateway/exchange_producer.go:39`

**Typed: yes**, with a typed group-key encoder.

### FTS (4 sites)

`gateway/distributed_fts.go:670` `fanoutFTS`, `:875` `fanoutFTSStats` (decodes
the binary stats blob from `Rows[0][0].Bytes`, `:948`), `:977` `mergeFTSTopK`
(`strconv.ParseFloat` of the score cell, `:1010`), `:1068`
`stripGatewayCellAt`.

**Typed: yes for scores.** The stats blob stays opaque.

### Global index (5 sites)

`gateway/global_index_read.go:563` `globalIndexBaseCalls` (`locator` to
`RouteLocatorValue`, `:586`), `gateway/global_index_backfill.go:242`
`buildBackfillGroups` (`:257`–`:292`, `primary_key` and `document`),
`gateway/global_index_lifecycle.go:269` (`:475`) and `:587` (`:611`),
`gateway/global_index.go:556` `appendGlobalIndexPrimaryKey`.

**Opaque bytes.** These need a bytes or document column type, not a typed
scalar.

### DML and write-through-read (about 12 sites)

- `gateway/pgwire_write_general.go:39` `execInsertSelect` (`:90`, `:101`), `:118` `execGeneralDeleteOrUpdate` (`extractPrimaryKeyParam` on `row[0].Bytes`, `:183`–`:329`)
- `gateway/replicated_sql_dml.go:203` `scanReplicatedSQLStatement` (`:301`), `:434` `materializeInsertSelectRow` (`:462`, `:474`)
- `gateway/pgwire_merge.go:1178` `execMergeStandaloneWrite` (`:1205`), `:1333` `materializeMergeSourceStandalone` (`:1370`–`:1442`)
- `gateway/pgwire_ddl.go:479` `execCreateTableAsSelect` (`:516`, `:588`)
- `gateway/pgwire_matviews.go:516` `insertMatViewRows` (`:577`)
- `gateway/executor.go:1598` `captureIndexedMutation`
- `gateway/replicated_participant_page.go:71` `participantPageRow` (`decodeJSONPrimaryKeyCell`)
- `gateway/cluster_fk.go:1305`, `:1335`, `:1354`

**Mixed.** Whole-document columns are opaque JSON and need a document or bytes
type. Rebuilding rows into documents (INSERT ... SELECT, CTAS, matviews)
needs JSON output, which is `AppendJSON` on a typed cell. FK and PK tuple keys
could use typed cells.

### Catalog, system and planning (about 8 sites)

`gateway/tx_ddl.go:2183` `fetchTableDocsForShadowQuery`,
`gateway/pgwire_temp.go:774` `fetchPermanentTableDocs`,
`gateway/schema_ddl_preflight.go:135` `validateReplicatedAlterTypeData`
(`:264`–`:287`), `gateway/pgwire_analyze.go:1112` `analyzeShard`
(`CanonicalScalarJSON` on min/max cells, `:1209`–`:1324`) and `:1896`
`parseAnalyzeUint64Cell`, `gateway/coordinator_query.go:293`
`evalCoordinatorRowsWithStats` (documents plus a source index), `:511`
`materializeCoordinatorRows` (engine to JSON cells, gateway-local), `:659`
`sliceCoordinatorCells`, and `gateway/executor.go:1245` `formatExplainResult`.

**Mostly opaque documents.** ANALYZE and the coordinator index columns could be
typed.

### Outside the cluster grammar (same cell type)

`internal/rf3bench/rf3cluster/workload_ops.go:555`–`:622` decode cells in the
benchmark harness. `integration/pgcompat/pgdiff/wireclient.go` also uses this
cell type. The native client protocol (`remote_server.go`, `remote.go`,
`remote_wire.go`) uses its own JSON cells and `ParseJSONCell`.

## 5. Exchange VBXB path

`internal/exchange/block.go`: magic `VBXB` (`:13`), a columnar block with a
null bitset, uvarint lengths and JSON bytes per column, plus optional LZ4.
`BlockBuilder.AppendRow` is at `:379`, `Bytes` at `:496`,
`BlockDecoder.Open`/`openBlock` at `:612`/`:638` and `Block.NextInto` at `:855`.
`PartitionedBlocks` (`:55`) and `exchange.NewProducer` (`producer.go:34`) feed
it. Producers are `shardservice/execute.go:655` and
`gateway/exchange_producer.go:30`. Consumers are `shardservice/reducer.go:21`
`executeExchangeReduce` (into `distributedagg`) and
`gateway/exchange_grouped.go:279`. The bytes travel as `exchange.Batch.Data`
(`internal/exchange/mailbox.go:89`) through `encodeExchangeBatch` and
`decodeExchangeBatch` (`shardservice/codec.go:1611`, `:1623`).

The block is already columnar, but its values are JSON text. A typed batch
format can replace both the block and the `ResponseRows` grammar.

## 6. Cells interpreted for non-row purposes (opaque payloads in a JSON column)

- `locator`: `execute.go:997`, `replicated_query.go:1418`, and the consumer `global_index_read.go:586`
- `primary_key`, `document`, `before_document`, `after_document`: `execute.go:1040`–`:1146`, consumed by the global index, DML, catalog and coordinator sites above
- `__fts_stats` binary blob: `fts.go:691`, consumed at `distributed_fts.go:948`
- Graph page binary in a single cell: `replicated_graph.go:27`, `:95`, decoded by `graphwalk.DecodePage` at `:45`

Each of these needs an explicit bytes or document column type in the new
format, rather than being forced through JSON validation or typing.

## 7. Tests and vectors to regenerate or update

- `shardservice/testdata/shard_wire_v1_vectors.txt` lines 31–33 (`rows_two_columns`, `rows_empty`, `rows_position`). The check is `TestShardWireV1GoldenVectors` (`golden_vectors_test.go:213`); re-emit them with `SHARDSERVICE_EMIT_GOLDEN=1 ... -run TestEmitGoldenVectors`.
- `shardservice/codec_test.go`: `TestResponseRoundTrip` `:570`, `TestEncodeDeterministic` `:722`, `TestDecodeResponseMalformed` `:1049`, `TestEncodeRejectsInvalid` `:1121`, `TestFrameEncoderArenaReused` `:1536`
- `shardservice/replicated_query_encode_test.go`: `:37`, `:92`, `:156`; benchmarks `:134`, `:248`
- `shardservice/replicated_mux_alloc_test.go:14` `TestDecodeReplicatedSQLResponseIntoZeroAlloc`
- `shardservice/replicated_direct_payload_test.go:13` `TestDirectSQLTargetPayloadMatchesSocketCells`, which asserts JSON size parity
- `shardservice/replicated_wire_test.go`: `:1462` `TestEncodeReplicatedResponseDirectSQLResultMatchesCanonical`, `:1097` `FuzzReplicatedNativeResponseCanonical`, `:1670`
- `shardservice/replicated_mux_test.go:758`
- `shardservice/row_batch_bench_test.go`
- `internal/exchange/block_test.go`: `:1169` `TestBlockBuilderWireCompatibilityAcrossAllStoragePaths`, `:591` `FuzzExchangeBlockCodec`, `:206` `FuzzOpenBlock`, plus the codec benchmarks
- `gateway/client_test.go:122`–`:269` (row-batch limits)
- `gateway/merge_test.go:43` `TestCompareCells`, `:540` `TestClassifyCellFastPath...`
- Other response-kind tests: `shardservice/{server,sql_cursor,fts,rf3_follower_read,hlc_readcut,acceptance,replicated_query,replicated_dispatch,replicated_as_of,position}_test.go`, `gateway/{executor,e2e,client_pool,client_tls,shard_tls_*}_test.go`, and `internal/raftservice/*rf3*_test.go`
