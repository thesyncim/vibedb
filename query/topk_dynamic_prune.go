package query

import (
	"github.com/thesyncim/vibecodec/colview"
	vctopk "github.com/thesyncim/vibecodec/topk"
)

// Type aliases to github.com/thesyncim/vibecodec/topk.
type (
	BlockZoneMap  = vctopk.BlockZoneMap
	ZoneMapIndex  = vctopk.ZoneMapIndex
	TopKStats     = vctopk.TopKStats
	TopKResultRow = vctopk.TopKResultRow
)

// Sentinel errors re-exported from github.com/thesyncim/vibecodec/topk.
var (
	ErrTopKInvalidZoneMap  = vctopk.ErrTopKInvalidZoneMap
	ErrTopKUnsupportedKind = vctopk.ErrTopKUnsupportedKind
	ErrTopKInvalidPayload  = vctopk.ErrTopKInvalidPayload
)

// BuildZoneMapIndex constructs a ZoneMapIndex for col.
func BuildZoneMapIndex(col colview.ColView, blockSize int) (ZoneMapIndex, error) {
	return vctopk.BuildZoneMapIndex(col, blockSize)
}

// BuildZoneMapIndexInto rebuilds dst in place reusing its Blocks slice.
func BuildZoneMapIndexInto(dst *ZoneMapIndex, col colview.ColView, blockSize int) error {
	return vctopk.BuildZoneMapIndexInto(dst, col, blockSize)
}

// DynamicTopKScanner wraps github.com/thesyncim/vibecodec/topk.DynamicTopKScanner
// accepting query.OrderSpec directly (layout-identical to topk.OrderSpec).
type DynamicTopKScanner struct {
	inner vctopk.DynamicTopKScanner
}

func (s *DynamicTopKScanner) Scan(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	return s.inner.Scan(dst, col, zm, k, vctopk.OrderSpec(spec))
}

func (s *DynamicTopKScanner) ScanInt64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	return s.inner.ScanInt64(dst, col, zm, k, vctopk.OrderSpec(spec))
}

func (s *DynamicTopKScanner) ScanFloat64(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	return s.inner.ScanFloat64(dst, col, zm, k, vctopk.OrderSpec(spec))
}

func (s *DynamicTopKScanner) ScanDictText(dst []uint32, col colview.ColView, zm *ZoneMapIndex, k int, spec OrderSpec) ([]uint32, TopKStats, error) {
	return s.inner.ScanDictText(dst, col, zm, k, vctopk.OrderSpec(spec))
}

func (s *DynamicTopKScanner) ScanAndMaterialize(
	rowIDDst []uint32, table colview.TableView, orderCol int, zm *ZoneMapIndex,
	payloadCols []int, payloadDst [][]TopKResultRow, k int, spec OrderSpec,
) ([]uint32, [][]TopKResultRow, TopKStats, error) {
	return s.inner.ScanAndMaterialize(rowIDDst, table, orderCol, zm, payloadCols, payloadDst, k, vctopk.OrderSpec(spec))
}
