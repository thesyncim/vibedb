package durable

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func freeExtentOf(ref storeio.PageRef) storeio.FreeExtent {
	return storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)}
}

func (c *Table) stageCompactionLeafValue(
	sink *storeio.GenerationMigrationChainedSink, value []byte, gen uint64,
) (storeio.CommonPrimaryLeafValue, error) {
	if len(value) <= c.options.InlineValueBytes {
		return storeio.CommonPrimaryLeafValue{Inline: value}, nil
	}
	head, err := c.stagePrimaryOverflowChainToSink(sink, value, gen)
	if err != nil {
		return storeio.CommonPrimaryLeafValue{}, err
	}
	return storeio.CommonPrimaryLeafValue{Overflow: head}, nil
}

func (c *Table) stageCompactionCatalogAndRouter(
	result *onlineCompactionBuild, sink *storeio.GenerationMigrationChainedSink,
) error {
	var err error
	if c.options.pageCatalog != nil && c.options.pageCatalog.CanonicalSize() != 0 {
		result.catalog, err = storeio.StageCanonicalPageCatalog(sink, c.options.pageCatalog, uint32(c.options.PageSize))
		if err != nil {
			return err
		}
	}
	result.router, err = storeio.BuildResidentPrimaryRouter(c.cache, result.primary, c.primaryCatalogBounds(c.state.Load()))
	return err
}

func (c *Table) buildOnlineCompactionGeneration(
	snapshot *Snapshot,
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
) (onlineCompactionBuild, error) {
	growFn := func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
		return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
	}
	result, sink, err := c.buildOnlineCompactionGenerationStage(snapshot, manifestStore, manifest, growFn)
	if err != nil {
		return result, err
	}
	if err := sink.Sync(); err != nil {
		return result, err
	}
	if result.retirement, err = c.stageOnlineCompactionRetirementList(manifestStore, manifest, sink, result); err != nil {
		return result, err
	}
	return result, nil
}

func (c *Table) buildOnlineCompactionGenerationStage(
	snapshot *Snapshot,
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	growFn storeio.GenerationMigrationStagingGrowFunc,
) (onlineCompactionBuild, *storeio.GenerationMigrationChainedSink, error) {
	var result onlineCompactionBuild
	sink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration,
		uint32(c.options.PageSize), 4<<20, 1,
		make([]byte, max(c.options.MaxPageSize, 512<<10)),
		growFn,
	)
	if err != nil {
		return result, nil, err
	}
	if isCol, err := c.snapshotIsColumnar(snapshot.state); err != nil {
		return result, nil, err
	} else if isCol {
		if len(c.options.indexes) != 0 {
			return result, nil, ErrColumnarLeafMismatch
		}
		result.columnar = true
		result.primary, result.documents, err = c.buildColumnarOnlineCompactionPrimary(snapshot.state, sink)
		if err != nil {
			return result, nil, err
		}
		if err := c.stageCompactionCatalogAndRouter(&result, sink); err != nil {
			return result, nil, err
		}
		return result, sink, nil
	}
	builder, err := storeio.NewPrimaryValueGraphStreamBuilderOptions(
		sink, c.options.skipIndexes, c.options.OpaqueValues,
	)
	if err != nil {
		return result, nil, err
	}
	readRun := func(ref storeio.PageRef, dst []byte) error {
		_, err := c.file.ReadAt(dst, int64(ref.Offset))
		return err
	}
	var exactBuilder *storeio.GenerationMigrationExactRunBuilder
	var exactRuns *storeio.GenerationMigrationExactRunSet
	live := make(map[uint32]uint64)
	if len(c.options.indexes) != 0 {
		exactRuns, err = storeio.NewGenerationMigrationExactRunSet(sink, readRun, uint32(c.options.MaxPageSize))
		if err != nil {
			return result, nil, err
		}
		exactBuilder, err = storeio.NewStreamingGenerationMigrationExactRunBuilder(
			sink, uint32(c.options.MaxPageSize), 4096, 1<<20, exactRuns.Add,
		)
		if err != nil {
			return result, nil, err
		}
	}
	type row struct{ keyAt, keyEnd, valueAt, valueEnd int }
	rows := make([]row, 0, min(256, c.options.MaxBatchDocuments))
	arena := make([]byte, 0, min(4<<20, c.options.MaxDocumentBytes+c.options.MaxKeyBytes))
	records := make([]storeio.CommonPrimaryLeafRecord, cap(rows))
	placements := make([]storeio.PrimaryGraphPlacement, cap(rows))
	exactRecords := make([]storeio.PrimaryGraphRecord, cap(rows))
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		records = records[:len(rows)]
		for index, source := range rows {
			key := arena[source.keyAt:source.keyEnd]
			val, err := c.stageCompactionLeafValue(sink, arena[source.valueAt:source.valueEnd], manifest.TargetGeneration)
			if err != nil {
				return err
			}
			records[index] = storeio.CommonPrimaryLeafRecord{Key: key, Value: val}
		}
		var windowPlacements []storeio.PrimaryGraphPlacement
		if exactBuilder != nil {
			windowPlacements = placements[:len(rows)]
		}
		if err := builder.StageWindow(records, windowPlacements); err != nil {
			return err
		}
		if exactBuilder != nil {
			windowExact := exactRecords[:len(rows)]
			for index, source := range rows {
				windowExact[index] = storeio.BorrowPrimaryGraphRecord(
					arena[source.keyAt:source.keyEnd], arena[source.valueAt:source.valueEnd],
				)
				placement := windowPlacements[index]
				tile := uint32(placement.Bucket)<<2 | uint32(placement.Slot>>6)
				live[tile] |= uint64(1) << uint(placement.Slot&63)
			}
			if err := stagePrimaryExactRunWindow(exactBuilder, windowExact, windowPlacements, c.options.indexes); err != nil {
				return err
			}
		}
		result.documents += uint64(len(rows))
		rows, arena = rows[:0], arena[:0]
		return nil
	}
	_, err = snapshot.RangeRawBuffer(nil, func(key, value []byte) error {
		if len(rows) != 0 && (len(rows) == cap(rows) || len(arena)+len(key)+len(value) > 4<<20) {
			if err := flush(); err != nil {
				return err
			}
		}
		keyAt := len(arena)
		arena = append(arena, key...)
		keyEnd := len(arena)
		valueAt := len(arena)
		arena = append(arena, value...)
		rows = append(rows, row{keyAt, keyEnd, valueAt, len(arena)})
		return nil
	})
	if err != nil {
		return result, nil, err
	}
	if err := flush(); err != nil {
		return result, nil, err
	}
	if result.documents == 0 {
		return result, nil, storeio.ErrInvalidWrite
	}
	result.primary, err = builder.Finish()
	if err != nil {
		return result, nil, err
	}
	if exactBuilder != nil {
		if _, err := exactBuilder.Finish(); err != nil {
			return result, nil, err
		}
		merged, err := exactRuns.Finish()
		if err != nil {
			return result, nil, err
		}
		if merged.Pages == 0 {
			rootPage, err := sink.AllocatePage(storeio.PagePrimaryExactRoot, uint32(c.options.PageSize), 0)
			if err != nil {
				return result, nil, err
			}
			if _, err := storeio.EncodePrimaryExactRootPage(
				rootPage.Bytes(), sink.StoreIdentity(), sink.BuildGeneration(),
				rootPage.Ref().LogicalID, make([]storeio.PrimaryExactRootEntry, len(c.options.indexes)),
			); err != nil {
				return result, nil, err
			}
			if err := rootPage.Stage(); err != nil {
				return result, nil, err
			}
			result.exact = rootPage.Ref()
		} else {
			var liveTileMask [storeio.TermPostingTileChunks]uint64
			result.exact, err = buildPrimaryExactIndexesFromMergedRun(
				sink, readRun, merged, uint32(len(c.options.indexes)),
				uint32(c.options.PageSize), uint32(c.options.MaxPageSize),
				func(tile uint32) *[storeio.TermPostingTileChunks]uint64 {
					bits, ok := live[tile]
					if !ok {
						return nil
					}
					liveTileMask[0] = bits
					return &liveTileMask
				},
			)
			if err != nil {
				return result, nil, err
			}
		}
	}
	if err := c.stageCompactionCatalogAndRouter(&result, sink); err != nil {
		return result, nil, err
	}
	if result.exact != (storeio.PageRef{}) {
		state := c.state.Load()
		target := &fileStoreState{root: state.root, fileEnd: state.fileEnd, freeHead: state.freeHead}
		target.root.Generation++
		target.root.PrimaryRoot = result.primary
		target.root.ExactIndexRoot = result.exact
		result.epoch, err = c.buildPrimaryExactEpoch(target, result.router)
	}
	return result, sink, err
}

// stageOnlineCompactionRetirementList collects everything the install will
// make free and writes it as the migration's retirement list. It runs while
// the build's snapshot still pins the source cut, so every source page it
// reads is intact, and after the target sink is synced, so the target's
// staging extents are final. The list goes into staging extents of its own.
func (c *Table) stageOnlineCompactionRetirementList(
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	sink *storeio.GenerationMigrationChainedSink,
	build onlineCompactionBuild,
) (storeio.GenerationMigrationRetirementListHead, error) {
	sourceState := &fileStoreState{
		root: storeio.StateRoot{
			StoreID:          manifest.StoreID,
			Generation:       manifest.SourceGeneration,
			NextLogicalID:    manifest.SourceNextLogicalID,
			PrimaryRoot:      manifest.SourcePrimaryRoot,
			ExactIndexRoot:   manifest.SourceExactIndexRoot,
			PageCatalogHead:  manifest.SourceCatalogHead,
			PageCatalogBytes: manifest.SourceCatalogBytes,
			IndexCount:       manifest.SourceIndexCount,
		},
		fileEnd: manifest.SourceFileEnd,
	}
	return c.stageOnlineCompactionRetirementListForState(
		manifestStore, manifest, sourceState, sink, build, nil,
		func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
			return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
		},
	)
}

func (c *Table) stageOnlineCompactionRetirementListForState(
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
	source *fileStoreState,
	sink *storeio.GenerationMigrationChainedSink,
	build onlineCompactionBuild,
	extraRetired []storeio.FreeExtent,
	growFn storeio.GenerationMigrationStagingGrowFunc,
) (storeio.GenerationMigrationRetirementListHead, error) {
	var head storeio.GenerationMigrationRetirementListHead
	pageSize := uint32(c.options.PageSize)
	retired := slices.Clone(sink.UnreachableExtents())
	retired = append(retired, extraRetired...)
	visit := func(ref storeio.PageRef) error {
		retired = append(retired, freeExtentOf(ref))
		return nil
	}
	if err := storeio.VisitPrimaryGraphRefs(c.cache, source.root.PrimaryRoot, storeio.GlobalTabletCatalogBounds{
		StoreID: manifest.StoreID, SelectedRootGeneration: source.root.Generation,
		FileEnd: source.fileEnd, NextLogicalID: source.root.NextLogicalID,
	}, visit); err != nil {
		return head, fmt.Errorf("online compaction retirement list: source primary graph: %w", err)
	}
	if source.root.ExactIndexRoot != (storeio.PageRef{}) {
		if err := storeio.VisitPrimaryExactIndexRefs(c.cache, source.root.ExactIndexRoot, storeio.PrimaryExactIndexBounds{
			StoreID: manifest.StoreID, Generation: source.root.Generation,
			FileEnd: source.fileEnd, NextLogicalID: source.root.NextLogicalID,
			AllocationQuantum: pageSize, MaxPageSize: uint32(c.options.MaxPageSize),
			IndexCount: source.root.IndexCount,
		}, visit); err != nil {
			return head, fmt.Errorf("online compaction retirement list: source exact index: %w", err)
		}
	}
	if build.catalog.Head != (storeio.PageRef{}) {
		catalogManifest := manifest
		catalogManifest.SourceCatalogHead = source.root.PageCatalogHead
		catalogManifest.SourceCatalogBytes = source.root.PageCatalogBytes
		extent, ok, err := storeio.GenerationMigrationSourceCatalogExtent(catalogManifest, pageSize)
		if err != nil {
			return head, err
		}
		if ok {
			retired = append(retired, extent)
		}
	}
	staged, err := manifestStore.Load()
	if err != nil {
		return head, err
	}
	pageScratch := make([]byte, pageSize)
	retired, err = storeio.AppendGenerationMigrationChainLinks(retired, c.file, staged, pageScratch)
	if err != nil {
		return head, err
	}
	retired, err = storeio.NormalizeGenerationMigrationRetirements(retired, pageSize)
	if err != nil {
		return head, err
	}
	listSink, err := storeio.NewGenerationMigrationChainedSink(
		c.file, c.storeID, manifest.TargetGeneration, pageSize, 4<<20, 1,
		pageScratch, growFn,
	)
	if err != nil {
		return head, err
	}
	head, err = storeio.WriteGenerationMigrationRetirementList(
		listSink, manifest.MigrationID, pageSize, staged.TargetFileEnd, retired,
	)
	if err != nil {
		return head, err
	}
	return head, listSink.Sync()
}
