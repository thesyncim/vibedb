"""Run representative allocation tests against the root module's pinned dependencies."""
import json
import subprocess
import sys


PREFIX = "github.com/thesyncim/"
CONTRACTS = (
    ("vibedb", "TestRemoteBindParametersZeroAlloc"),
    ("vibedb/pkg/storeio", "TestMaskProjectInlineZeroAlloc"),
    ("vibedb/pkg/storeio", "TestPageCacheBatchZeroAlloc"),
    ("vibedb/pkg/storeio", "TestGlobalTabletCatalogRewriteZeroAlloc"),
    ("vibedb/pkg/storeio", "TestTxnMarkerCapacityErrorZeroAlloc"),
    ("vibedb/store/durable", "TestPrimaryOverlayWideFoldZeroAlloc"),
    ("vibedb/pkg/storeio", "TestOverflowPageLZ4ZeroAllocWarmEncodeDecode"),
    ("vibedb/store/durable", "TestWideCacheProjectionLifetime"),
    ("vibedb/query", "TestColumnarScratchZeroAlloc"),
    ("vibedb/query", "TestColumnarFallbackZeroAlloc"),
    ("vibecodec/columnbatch", "TestVerifiedStripeLifetime"),
    ("vibecodec/columnbatch", "TestWideEncoderReuse"),
    ("vibedb/pkg/storeio", "TestColumnarPrimaryLeafRoundTripAndZeroAlloc"),
    ("vibedb/store/durable", "TestColumnarOverflowDirectoryAdmission"),
    ("vibedb/store/durable", "TestOverflowLeaseReuse"),
    ("vibedb/store/durable", "TestOverflowLeaseLargeGather"),
    ("vibecodec/columnbatch", "TestWideTemplateReuse"),
    ("vibedb/store/durable", "TestPreparedWideBlockZeroAlloc"),
    ("vibedb/query", "TestDecodeWideStripeChunkWithScratchParityAndZeroAlloc"),
    ("vibedb/sql/driver", "TestDurablePKRangeQueryScanIntoZeroAlloc"),
    ("vibedb/sql/driver", "TestWideCopyPrepareZeroAlloc"),
    ("vibedb/pgwire", "TestBinaryWriteTurnZeroAlloc"),
    ("vibedb/pgwire", "TestReactorZeroAllocStickyAndPartialRead"),
    ("vibedb/pgwire", "TestReactorWaiterHandoffZeroAlloc"),
    ("vibedb/pgwire", "TestReactorWorkerBuffersZeroAlloc"),
    ("vibedb/pgwire", "TestFirstBinaryBindZeroAlloc"),
    ("vibedb/pkg/tableaccess", "TestFirstRowChangeZeroAlloc"),
    ("vibedb/sql/driver", "TestDirectWriteHandoffReusesRequests"),
    ("vibedb/sql/driver", "TestValidationTapeReusesEntriesForLongerScalars"),
    ("vibedb/pkg/storeio", "TestCompactMergeClearBorrowed"),
    ("vibedb/store/durable", "TestFoldCrewChangeVectorGrowth"),
    ("vibekit/reactor", "TestWaiterHandoffZeroAlloc"),
    ("vibedb/sql/driver", "TestExecDirectPGv3Int64Batch"),
    ("vibedb/sql/driver", "TestContendedWriterReusesWaiter"),
    ("vibedb/sql/driver", "TestWriteTurnWaiterReuse"),
    ("vibedb/sql/driver", "TestFilePointUpdateLeaseIsolation"),
    ("vibedb/sql/driver", "TestFilePointUpdateColdBindings"),
    ("vibedb/sql/driver", "TestFilePointUpdateColdTypedWrite"),
    ("vibedb/pkg/stmt", "TestTargetPointZeroAlloc"),
    ("vibedb/pkg/storeio", "TestCompactMergeKeptScratch"),
    ("vibedb/pkg/storeio", "TestCompactMergeFullReplacement"),
    ("vibedb/store/durable", "TestFoldCrewImagesZeroAlloc"),
    ("vibedb/store/durable", "TestFieldDeltaRepeatedKeysZeroAlloc"),
    ("vibedb/store/durable", "TestQueuedFieldDeltaAfterGC"),
    ("vibedb/store/durable", "TestFieldDeltaLongKeyZeroAlloc"),
    ("vibedb/store/durable", "TestFieldDeltaWideBatch"),
    ("vibedb/store/durable", "TestFieldDeltaOversizedWave"),
    ("vibedb/pkg/storeio", "TestCompactStripeHeaderCollision"),
    ("vibedb/pkg/storeio", "TestCompactPrimaryStripeHeaderCacheZeroAllocsAndParity"),
    ("vibedb/pkg/storeio", "TestPackedJournalWorkspace"),
    ("vibedb/store/durable", "TestSyncCheckpointPublicationOwners"),
    ("vibecodec/compactstream", "TestCheckpointDictionaryWorkspace"),
    ("vibecodec/compactstream", "TestCheckpointShapeWorkspace"),
    ("vibecodec/compactstream", "TestShapeFullDirectoryReuse"),
    ("vibecodec/compactstream", "TestStructuralLeaseLifetime"),
    ("vibecodec/compactprimary", "TestUnionClearBorrowed"),
    ("vibedb/store/durable", "TestJournalGroupParkedZeroAlloc"),
    ("vibecodec/columnbatch", "TestColumnBatchZeroAllocs"),
    ("vibecodec/columnbatch", "TestDirectorySparseReads"),
    ("vibedb-corpus/rangeidx", "TestZeroAllocParseAndFormat"),
    ("vibedb-ext/plan", "TestWarmZeroAlloc"),
    ("vibedb-ext/sql", "TestParserOLTPZeroAllocs"),
    ("vibeexpr/pginput", "TestPGInputHotPathsZeroAllocs"),
    ("vibegraph/graphwalk", "TestGraphWalkZeroAllocs"),
    ("vibejson", "TestFieldCursorZeroAlloc"),
    ("vibekit/bytemap", "TestBytesTableZeroAllocsWarm"),
    ("vibekit/holepunch", "TestDiscoverZeroAlloc"),
    ("vibemem/memlife", "TestTieredSlabSteadyStateZeroAllocs"),
    ("vibemem/pagecache", "TestContendedPinAfterGC"),
    ("vibetin/tin", "TestSealedZeroAlloc"),
    ("vibevec/hnsw", "TestZeroAllocSearch"),
)


def check(events, required):
    # go test succeeds when -run matches nothing or a test calls t.Skip.
    missing = set(required)
    skipped = set()
    for event in events:
        if output := event.get("Output"):
            print(output, end="", flush=True)
        if name := event.get("Test"):
            key = event["Package"], name
            if event["Action"] == "pass":
                missing.discard(key)
            elif event["Action"] == "skip":
                skipped.add(key)
    for package, name in sorted(skipped):
        print(f"Skipped allocation contract {package}.{name}", file=sys.stderr)
    for package, name in sorted(missing - skipped):
        print(f"No passing allocation contract for {package}.{name}", file=sys.stderr)
    return not (missing or skipped)


def main(go):
    required = [(PREFIX + pkg, test) for pkg, test in CONTRACTS]
    packages = dict.fromkeys(pkg for pkg, _ in required)
    pattern = "^(" + "|".join(name for _, name in required) + ")$"
    with subprocess.Popen(
        [*go, "test", "-mod=readonly", "-json", "-count=1", "-cpu=1", "-p=2",
         "-run", pattern, *packages], stdout=subprocess.PIPE, text=True,
    ) as proc:
        passed = check(map(json.loads, proc.stdout), required)
    return proc.returncode or int(not passed)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or ["go"]))
