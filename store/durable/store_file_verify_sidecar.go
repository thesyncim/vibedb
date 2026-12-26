package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
)

// initSkipIndexCheck loads the declared skip-index path count from the page
// catalog so every compact primary stripe's summary table is verified during
// walkPrimary.
func (w *verifyWalker) initSkipIndexCheck() {
	if w.root.Options&storeio.StateOptionSkipIndexes == 0 {
		w.skipCountKnown = true
		w.skipIndexCount = 0
		return
	}
	scratch := make([]byte, w.pageSize)
	catalog, err := storeio.OpenStatePageCatalog(w.file, w.root, w.fileEnd, scratch)
	if err != nil {
		w.fail("skip-summary", w.root.PageCatalogHead.Offset,
			w.root.PageCatalogHead.LogicalID, "open page catalog for skip indexes: %v", err)
		return
	}
	w.skipCountKnown = true
	w.skipIndexCount = len(catalog.Definition().SkipPaths)
}

// verifyCompactStripeSummaries proves that a compact primary stripe's
// data-skipping summary count matches the catalog and that every valid
// min/max interval is non-inverted (min <= max).
func (w *verifyWalker) verifyCompactStripeSummaries(
	route storeio.SegmentedTabletRouterRoute,
	stripe *storeio.CompactPrimaryStripeView,
) {
	if stripe == nil {
		return
	}
	count := stripe.SummaryCount()
	if w.skipCountKnown && count != w.skipIndexCount {
		w.fail("skip-summary", route.Ref.Offset, route.Ref.LogicalID,
			"compact stripe summary count %d disagrees with catalog skip-index count %d",
			count, w.skipIndexCount)
	}
	for i := 0; i < count; i++ {
		minimum, maximum, valid := stripe.Summary(i)
		if !valid {
			continue
		}
		if bytes.Compare(minimum, maximum) > 0 {
			w.fail("skip-summary", route.Ref.Offset, route.Ref.LogicalID,
				"compact stripe summary %d has inverted min/max bounds", i)
		}
	}
	if count > 0 {
		w.report.SkipSummariesChecked++
	}
}

// verifyTinSidecar validates an adjacent `<primary>.tin` streaming full-text
// sidecar when present on disk: magic, version, metadata CRC32C, StoreID,
// generation upper bound, stream bounds, and every embedded `tinF` stream's
// header/directory/CRC32C. Missing sidecars are legal (rebuilt on demand) and
// are reported as "absent" without findings.
func (w *verifyWalker) verifyTinSidecar() {
	name := w.file.Name()
	if name == "" {
		return
	}
	sidecarPath := tinSidecarPath(name)
	f, err := os.Open(sidecarPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			w.report.TinSidecarCheck = "absent"
			return
		}
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "open sidecar %q: %v", sidecarPath, err)
		return
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "stat sidecar: %v", err)
		return
	}
	fileSize := info.Size()
	if fileSize < tinSidecarPrefix+tinSidecarCRCSize {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "sidecar truncated (%d bytes)", fileSize)
		return
	}
	var prefix [tinSidecarPrefix]byte
	if _, err := f.ReadAt(prefix[:], 0); err != nil {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "read sidecar prefix: %v", err)
		return
	}
	if string(prefix[0:4]) != tinSidecarMagic {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "invalid sidecar magic %q", string(prefix[0:4]))
		return
	}
	if prefix[4] != tinSidecarVersion {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "unsupported sidecar version %d", prefix[4])
		return
	}
	metaLen := uint64(binary.LittleEndian.Uint32(prefix[5:9]))
	if metaLen < tinSidecarPrefix+16+8+4+4 || int64(metaLen)+tinSidecarCRCSize > fileSize {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "sidecar metadata length %d out of bounds (file=%d)", metaLen, fileSize)
		return
	}
	metaBuf := make([]byte, metaLen+tinSidecarCRCSize)
	if _, err := f.ReadAt(metaBuf, 0); err != nil {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "read sidecar metadata: %v", err)
		return
	}
	gotCRC := crc32.Checksum(metaBuf[:metaLen], tinSidecarCRCTable)
	wantCRC := binary.LittleEndian.Uint32(metaBuf[metaLen:])
	if gotCRC != wantCRC {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "sidecar metadata CRC32C mismatch (got %08x want %08x)", gotCRC, wantCRC)
		return
	}

	pos := tinSidecarPrefix
	var sidecarStoreID [16]byte
	copy(sidecarStoreID[:], metaBuf[pos:pos+16])
	pos += 16
	if sidecarStoreID != w.storeID {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "sidecar StoreID does not match primary store")
		return
	}
	generation := binary.LittleEndian.Uint64(metaBuf[pos : pos+8])
	pos += 8
	if generation > w.root.Generation {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "sidecar generation %d exceeds primary root generation %d", generation, w.root.Generation)
		return
	}
	// Skip liveRows (4 bytes), read declared path count.
	pos += 4
	pathCount := uint64(binary.LittleEndian.Uint32(metaBuf[pos : pos+4]))
	pos += 4
	if pathCount > (metaLen-uint64(pos))/16 {
		w.report.TinSidecarCheck = "corrupt"
		w.fail("tin-sidecar", 0, 0, "sidecar stream table count %d exceeds metadata (remaining=%d)", pathCount, metaLen-uint64(pos))
		return
	}
	tableBytes := pathCount * 16
	tableStart := int(metaLen - tableBytes)
	minStreamOff := metaLen + tinSidecarCRCSize
	for i := uint64(0); i < pathCount; i++ {
		at := tableStart + int(i*16)
		streamOff := binary.LittleEndian.Uint64(metaBuf[at : at+8])
		streamLen := binary.LittleEndian.Uint64(metaBuf[at+8 : at+16])
		if streamOff < minStreamOff || streamLen == 0 || streamOff+streamLen > uint64(fileSize) || streamOff+streamLen < streamOff {
			w.report.TinSidecarCheck = "corrupt"
			w.fail("tin-sidecar", streamOff, 0, "sidecar stream %d bounds [%d, +%d) outside file (%d)", i, streamOff, streamLen, fileSize)
			return
		}
		section := io.NewSectionReader(f, int64(streamOff), int64(streamLen))
		if _, err := tin.OpenSealedAt(section, int64(streamLen)); err != nil {
			w.report.TinSidecarCheck = "corrupt"
			w.fail("tin-sidecar", streamOff, 0, "sidecar stream %d corrupt: %v", i, err)
			return
		}
	}
	w.report.TinSidecarCheck = "checked"
}
