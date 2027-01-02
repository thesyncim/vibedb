package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

// A tablet rewrite owns one workspace through staging. Encoded leaves and
// fences outlive individual encode attempts and keep their own storage.
type columnarRewrite struct {
	batches                       [3]columnbatch.Batch
	retired                       [8]storeio.PageRef
	leaves                        [8]storeio.SegmentedTabletRouterLeaf
	stagedLeaves, merged, encoded [8]columnarEncodedLeaf
	builder                       storeio.ColumnarPrimaryLeafBuilder
	wideBuilder                   storeio.ColumnarWideLeafBuilder
	stripeEnc                     columnbatch.StripeEncoder
	keyBlock                      []byte
	stripeBuf                     []byte
	skipBuf                       []byte
	staged                        []byte
	stagedLease                   memlife.SlabLease
	fences                        []byte
	ranges                        []columnarLeafRange
	router                        primaryBatchSplitScratch
	decoded, output               [][]byte
	arena                         []byte
	page                          [storeio.CommonPrimaryLeafMaxExtentBytes]byte
	fit                           columnarFit
}

const (
	// A leaf is full when a payload this large fits.
	columnarLeafFull = storeio.ColumnarPrimaryLeafMaxPayload * 31 / 32
	// columnarLeafTarget aims just below the hard ceiling so the first probe
	// both fits and clears columnarLeafFull without overshooting into retries.
	columnarLeafTarget = storeio.ColumnarPrimaryLeafMaxPayload * 63 / 64
	// columnarLeafTries is how often to try for a fuller one.
	columnarLeafTries = 4
	// columnarFenceArenaBytes bounds the reusable fence byte arena per rewrite.
	columnarFenceArenaBytes = 1024
	// columnarMaxRetainedRanges bounds retained leaf-partition range slices.
	columnarMaxRetainedRanges = 4096
)

// columnarFit is how many rows of the last leaf took how many bytes. It says
// about how many rows the next leaf takes.
type columnarFit struct{ rows, bytes int }

// fill estimates how many of n rows fill a leaf. It says n when that may be
// all of them, so that no leaf with a few rows is split off.
func (f columnarFit) fill(n int) int {
	if f.bytes <= 0 || f.rows <= 0 || n <= 0 {
		return n
	}
	est := int64(f.rows) * int64(columnarLeafTarget) / int64(f.bytes)
	if est+est/16 >= int64(n) {
		return n
	}
	return max(1, int(est))
}

var columnarRewrites scratchlease.Pool[columnarRewrite]

func acquireColumnarRewrite() *columnarRewrite {
	if w := columnarRewrites.Get(); w != nil {
		return w
	}
	return new(columnarRewrite)
}

func (w *columnarRewrite) outputKeys(rows int) [][]byte {
	n := min(rows, columnbatch.MaxBatchRows)
	if cap(w.output) < n {
		w.output = make([][]byte, 0, n)
	}
	return w.output[:0]
}

func (w *columnarRewrite) decode(view *storeio.ColumnarPrimaryLeafView) bool {
	if cap(w.decoded) < view.Len() {
		w.decoded = make([][]byte, 0, view.Len())
	}
	var ok bool
	w.decoded, w.arena, ok = view.DecodeKeysInto(w.decoded, w.arena)
	return ok
}

func (w *columnarRewrite) rangesFor(n int) []columnarLeafRange {
	if cap(w.ranges) < n {
		w.ranges = make([]columnarLeafRange, n)
		return w.ranges
	}
	ranges := w.ranges[:n]
	clear(ranges)
	return ranges
}

// fence computes the shortest separator between prev and next, packing into
// the rewrite's bounded fence arena without reallocating earlier fences.
func (w *columnarRewrite) fence(prev, next []byte) ([]byte, error) {
	if w.fences == nil {
		w.fences = make([]byte, 0, columnarFenceArenaBytes)
	}
	start := len(w.fences)
	fromArena := len(next) <= cap(w.fences)-start
	var dst []byte
	if fromArena {
		dst = w.fences[start : start+len(next)]
	} else {
		dst = make([]byte, len(next))
	}
	fence, err := storeio.ShortestPrimaryFence(dst, prev, next)
	if err != nil {
		return nil, err
	}
	if fromArena {
		end := start + len(fence)
		w.fences = w.fences[:end]
		return w.fences[start:end:end], nil
	}
	return fence, nil
}

// Keep at most one extent of staged images across calls. A split can
// stage more without invalidating the earlier images before commit.
func (w *columnarRewrite) stage(page []byte) []byte {
	if w.staged == nil {
		w.stagedLease = acquireColumnarSlab(storeio.CommonPrimaryLeafMaxExtentBytes)
		w.staged = w.stagedLease.Bytes()[:0]
	}
	start := len(w.staged)
	if len(page) > cap(w.staged)-start {
		return bytes.Clone(page)
	}
	w.staged = append(w.staged, page...)
	return w.staged[start:len(w.staged):len(w.staged)]
}

func (w *columnarRewrite) reset() {
	for i := range w.batches {
		w.batches[i].ResetWorkspace(512<<10, i == 0)
	}
	clear(w.leaves[:])
	clear(w.stagedLeaves[:])
	clear(w.merged[:])
	clear(w.encoded[:])
	clear(w.router.leaves)
	w.stagedLease.Release()
	w.staged = nil
	if w.fences != nil {
		w.fences = w.fences[:0]
	}
	if cap(w.ranges) > columnarMaxRetainedRanges {
		w.ranges = nil
	} else {
		w.ranges = w.ranges[:0]
	}
	// Merge may fill the whole capacity even if the last chunk was empty.
	clear(w.output[:cap(w.output)])
	clear(w.decoded[:cap(w.decoded)])
	w.decoded = w.decoded[:0]
	w.arena = w.arena[:0]
	if cap(w.arena) > 2*storeio.CommonPrimaryLeafMaxExtentBytes {
		w.arena = nil
	}
	w.builder.ResetScratch()
	w.wideBuilder.Reset()
	w.stripeEnc.ResetScratch()
	if cap(w.keyBlock) > 2*storeio.CommonPrimaryLeafMaxExtentBytes {
		w.keyBlock = nil
	} else {
		w.keyBlock = w.keyBlock[:0]
	}
	if cap(w.stripeBuf) > 2*storeio.CommonPrimaryLeafMaxExtentBytes {
		w.stripeBuf = nil
	} else {
		w.stripeBuf = w.stripeBuf[:0]
	}
	if cap(w.skipBuf) > 2*storeio.CommonPrimaryLeafMaxExtentBytes {
		w.skipBuf = nil
	} else {
		w.skipBuf = w.skipBuf[:0]
	}
}

func (w *columnarRewrite) release() {
	w.reset()
	columnarRewrites.Put(w)
}

type columnarLeafRange struct{ start, end int }

func initColumnarUsedLocal(current []structuralLeaf) [storeio.TabletLocalIdentityLocalCount / 64]uint64 {
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	for _, leaf := range current {
		if int(leaf.localID) < storeio.TabletLocalIdentityLocalCount {
			used[leaf.localID>>6] |= uint64(1) << (leaf.localID & 63)
		}
	}
	return used
}

func allocColumnarLocalID(
	tabletID uint32,
	usedLocal *[storeio.TabletLocalIdentityLocalCount / 64]uint64,
) (uint16, storeio.BucketID, error) {
	for wi, word := range usedLocal {
		if word == ^uint64(0) {
			continue
		}
		bit := bits.TrailingZeros64(^word)
		usedLocal[wi] |= uint64(1) << bit
		id := uint32(wi*64 + bit)
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(tabletID, id)
		if !ok {
			return 0, 0, storeio.ErrSegmentedTabletRouterCorrupt
		}
		return uint16(id), storeio.BucketID(bucketU), nil
	}
	return 0, 0, ErrPrimaryMacroSplitRequired
}

func partitionColumnarKeysByFenceInto(dst []columnarLeafRange, current []structuralLeaf, keys [][]byte) []columnarLeafRange {
	kIdx := 0
	nKeys := len(keys)
	for lIdx := range current {
		if kIdx >= nKeys {
			break
		}
		dst[lIdx].start = kIdx
		var nextFence []byte
		if lIdx+1 < len(current) {
			nextFence = current[lIdx+1].fence
		}
		for kIdx < nKeys {
			if nextFence != nil && bytes.Compare(keys[kIdx], nextFence) >= 0 {
				break
			}
			kIdx++
		}
		dst[lIdx].end = kIdx
	}
	return dst
}

func nextColumnarLeafSlot(
	isFirst bool,
	firstBucket storeio.BucketID,
	firstLocalID uint16,
	firstFence []byte,
	prevLastKey, nextFirstKey []byte,
	allocLocalID func() (uint16, storeio.BucketID, error),
	w *columnarRewrite,
) (storeio.BucketID, uint16, []byte, error) {
	if isFirst {
		return firstBucket, firstLocalID, firstFence, nil
	}
	localID, bucket, err := allocLocalID()
	if err != nil {
		return 0, 0, nil, err
	}
	fence, err := w.fence(prevLastKey, nextFirstKey)
	if err != nil {
		return 0, 0, nil, err
	}
	return bucket, localID, fence, nil
}

func mergeAndEncodeColumnarLeaf(
	oldKeys [][]byte,
	oldBatch *columnbatch.Batch,
	newKeys [][]byte,
	newOrder columnarOrder,
	inSrc *columnarRowSource,
	chunkKeys [][]byte,
	chunkBatch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	firstBucket storeio.BucketID,
	firstLocalID uint16,
	firstFence []byte,
	allocLocalID func() (uint16, storeio.BucketID, error),
	w *columnarRewrite,
) ([]columnarEncodedLeaf, int, error) {
	out := w.merged[:0]
	var prevLastBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	var prevLastKey []byte
	inserted := 0

	// flushChunk flushes either a single full leaf (carrying any remainder
	// forward in chunkKeys/chunkBatch when forceAll == false) or all remaining
	// rows (when forceAll == true). Carrying the remainder forward prevents
	// half-empty "runt" leaves whenever a full 64 KiB leaf holds fewer than
	// MaxBatchRows rows.
	flushChunk := func(forceAll bool) error {
		if len(chunkKeys) == 0 {
			return nil
		}
		bucket, localID, fence, err := nextColumnarLeafSlot(
			len(out) == 0, firstBucket, firstLocalID, firstFence,
			prevLastKey, chunkKeys[0], allocLocalID, w,
		)
		if err != nil {
			return err
		}
		if !forceAll {
			enc, consumed, err := encodeOneColumnarLeafFitting(
				chunkKeys, chunkBatch, splitBatch,
				storeID, generation,
				bucket, localID, fence,
				w,
			)
			if err != nil {
				return err
			}
			out = append(out, enc)
			prevLastKey = append(prevLastBuf[:0], chunkKeys[consumed-1]...)
			if consumed == len(chunkKeys) {
				chunkKeys = chunkKeys[:0]
				chunkBatch.ResetSchemaFrom(inSrc.schema)
				return nil
			}
			rem := len(chunkKeys) - consumed
			copy(chunkKeys[:rem], chunkKeys[consumed:])
			chunkKeys = chunkKeys[:rem]
			if err := chunkBatch.SliceRowsInto(splitBatch, consumed, consumed+rem); err != nil {
				return err
			}
			chunkBatch, splitBatch = splitBatch, chunkBatch
			return nil
		}
		encoded, err := encodeColumnarLeavesFitting(
			chunkKeys, chunkBatch, splitBatch,
			storeID, generation,
			bucket, localID, fence,
			allocLocalID, w,
		)
		if err != nil {
			return err
		}
		out = append(out, encoded...)
		// The final flush has no successor that needs a fence.
		chunkKeys = chunkKeys[:0]
		chunkBatch.ResetSchemaFrom(inSrc.schema)
		return nil
	}

	chunkKeys = chunkKeys[:0]
	chunkBatch.ResetSchemaFrom(inSrc.schema)
	i, j := 0, 0
	for i < len(oldKeys) || j < len(newKeys) {
		if chunkBatch.Rows == columnbatch.MaxBatchRows {
			if err := flushChunk(false); err != nil {
				return nil, 0, err
			}
		}
		takeOld := false
		takeNew := false
		if i < len(oldKeys) && j < len(newKeys) {
			cmp := bytes.Compare(oldKeys[i], newKeys[j])
			if cmp < 0 {
				takeOld = true
			} else if cmp > 0 {
				takeNew = true
				inserted++
			} else {
				// Update existing key in place (replacement).
				takeNew = true
				i++
			}
		} else if i < len(oldKeys) {
			takeOld = true
		} else {
			takeNew = true
			inserted++
		}
		if takeOld {
			chunkKeys = append(chunkKeys, oldKeys[i])
			if err := chunkBatch.AppendRowFrom(oldBatch, i); err != nil {
				return nil, 0, err
			}
			i++
		} else if takeNew {
			chunkKeys = append(chunkKeys, newKeys[j])
			if err := inSrc.appendRowTo(chunkBatch, newOrder.row(j)); err != nil {
				return nil, 0, err
			}
			j++
		}
	}
	if err := flushChunk(true); err != nil {
		return nil, 0, err
	}
	return out, inserted, nil
}

// encodeOneColumnarLeafFitting packs a prefix of (keys, batch) that fills it into
// a single <= 64 KiB "VCLF" leaf page and returns the encoded leaf and the number
// of rows consumed.
func encodeOneColumnarLeafFitting(
	keys [][]byte,
	batch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	bucket storeio.BucketID,
	localID uint16,
	fence []byte,
	w *columnarRewrite,
) (columnarEncodedLeaf, int, error) {
	hdr := storeio.CommonPrimaryLeafHeader{
		StoreID:    storeID,
		Generation: generation,
		Bucket:     bucket,
	}
	// The size of each attempt says how many rows the next one takes, so that
	// a leaf after another one usually takes one. count rows fit, over do not.
	// BuildColumnarWideLeafInline leaves w.page untouched when !inlined, and
	// we reject size > ColumnarPrimaryLeafMaxPayload before calling it, so
	// w.page[:pageLen] always preserves the last fitting leaf across overflows.
	count, over := 0, len(keys)+1
	pageLen := 0
	encode := func(rows int) (int, error) {
		view := batch
		if rows < len(keys) {
			view = splitBatch
			if err := batch.SliceRowsInto(splitBatch, 0, rows); err != nil {
				return 0, err
			}
		}
		keyBlock, err := storeio.EncodeColumnarKeyBlockInto(w.keyBlock[:0], keys[:rows])
		if err != nil {
			return 0, err
		}
		w.keyBlock = keyBlock
		stripeData, err := w.stripeEnc.EncodeBatch(w.stripeBuf[:0], view)
		if err != nil {
			return 0, fmt.Errorf("%w: columnar stripe encode: %w", storeio.ErrInvalidWrite, err)
		}
		w.stripeBuf = stripeData
		wb := columnbatch.WideBatch{Cols: view.Cols, Rows: view.Rows}
		skipMeta, err := storeio.BuildColumnarWideSkipMetaInto(w.skipBuf[:0], &wb, nil, &w.wideBuilder)
		if err != nil {
			return 0, err
		}
		w.skipBuf = skipMeta
		size := columnbatch.LeafHeaderBytes + len(keyBlock) + len(stripeData) + len(skipMeta)
		if size > storeio.ColumnarPrimaryLeafMaxPayload {
			return size, storeio.ErrCommonPrimaryLeafFull
		}
		built, inlined, err := storeio.BuildColumnarWideLeafInline(
			w.page[:], hdr, storeio.WideKeys{Data: keyBlock}, stripeData, skipMeta,
			rows, len(view.Cols), &w.wideBuilder,
		)
		if err != nil {
			return size, err
		}
		if !inlined {
			return size, storeio.ErrCommonPrimaryLeafFull
		}
		pageLen = len(built)
		return size, nil
	}
	for try, rows := 1, w.fit.fill(len(keys)); ; try++ {
		size, err := encode(rows)
		switch {
		case err == nil:
			count = rows
			// Avoid poisoning w.fit with small runt leaves whose fixed header
			// overhead inflates bytes-per-row.
			if size >= columnarLeafFull/2 || w.fit.bytes == 0 || rows >= w.fit.rows {
				w.fit = columnarFit{rows, size}
			}
		case errors.Is(err, storeio.ErrCommonPrimaryLeafFull):
			over = rows
			if rows > 1 && size > storeio.ColumnarPrimaryLeafMaxPayload &&
				(w.fit.bytes == 0 || size <= storeio.ColumnarPrimaryLeafMaxPayload*2) {
				w.fit = columnarFit{rows, size}
			}
		default:
			return columnarEncodedLeaf{}, 0, err
		}
		full := err == nil && size > columnarLeafFull && (over <= len(keys) || w.fit.fill(len(keys)) < len(keys))
		if full || over-count == 1 || count != 0 && try >= columnarLeafTries {
			break
		}
		next := (count + over) / 2
		if size != 0 && try < columnarLeafTries {
			next = columnarFit{rows, size}.fill(len(keys))
		}
		rows = min(max(next, count+1), over-1)
	}
	if count == 0 {
		return columnarEncodedLeaf{}, 0, storeio.ErrCommonPrimaryLeafFull
	}
	img := w.stage(w.page[:pageLen])
	return columnarEncodedLeaf{
		bucket:  bucket,
		localID: localID,
		fence:   fence,
		image:   img,
	}, count, nil
}

// encodeColumnarLeavesFitting encodes (keys, batch) into 1 or more <= 64 KiB
// "VCLF" leaf page images. The first leaf inherits firstBucket/firstLocalID/firstFence;
// any split right-hand leaves allocate fresh localIDs and compute shortest fences.
func encodeColumnarLeavesFitting(
	keys [][]byte,
	batch *columnbatch.Batch,
	splitBatch *columnbatch.Batch,
	storeID [16]byte,
	generation uint64,
	firstBucket storeio.BucketID,
	firstLocalID uint16,
	firstFence []byte,
	allocLocalID func() (uint16, storeio.BucketID, error),
	w *columnarRewrite,
) ([]columnarEncodedLeaf, error) {
	if len(keys) == 0 {
		return nil, storeio.ErrCommonPrimaryLeafFull
	}
	// Greedily pack prefixes that fill 64 KiB.
	out := w.encoded[:0]
	var pooledSub *columnbatch.Batch
	defer func() {
		if pooledSub != nil {
			columnbatch.PutBatch(pooledSub)
		}
	}()
	start := 0
	for start < len(keys) {
		var prevKey []byte
		if start > 0 {
			prevKey = keys[start-1]
		}
		bucket, localID, fence, err := nextColumnarLeafSlot(
			len(out) == 0, firstBucket, firstLocalID, firstFence,
			prevKey, keys[start], allocLocalID, w,
		)
		if err != nil {
			return nil, err
		}
		// Copy sub-batch into a single reused pooled view when start > 0 because
		// encodeOneColumnarLeafFitting uses splitBatch as its scratch.
		subBatch := batch
		if start > 0 {
			if pooledSub == nil {
				pooledSub = columnbatch.GetBatch()
			}
			if err := batch.SliceRowsInto(pooledSub, start, len(keys)); err != nil {
				return nil, err
			}
			subBatch = pooledSub
		}
		enc, consumed, encErr := encodeOneColumnarLeafFitting(
			keys[start:], subBatch, splitBatch,
			storeID, generation,
			bucket, localID, fence,
			w,
		)
		if encErr != nil {
			return nil, encErr
		}
		out = append(out, enc)
		start += consumed
	}
	return out, nil
}
