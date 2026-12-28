package gateway

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
)

// Re-export the cold statistics vocabulary at the gateway catalog boundary so
// topology publishers do not need to translate identical records.
type GroupStatistics = queryplanner.GroupStatistics
type TupleFrequency = queryplanner.TupleFrequency
type TableStatistics = queryplanner.TableStatistics
type PartitionStatistics = queryplanner.PartitionStatistics
type ColumnStatistics = queryplanner.ColumnStatistics
type ValueFrequency = queryplanner.ValueFrequency
type HistogramBucket = queryplanner.HistogramBucket
type Estimate = queryplanner.Estimate
type TableStatistic = queryplanner.TableStatistic

// ErrInvalidVCS1Bridge indicates malformed inputs when converting between
// gateway statistics and storeio.VCS1StatsView.
var ErrInvalidVCS1Bridge = errors.New("gateway: invalid VCS1 statistics bridge input")

// vcs1BridgeWire constants mirror internal/storeio/vcs1_stats.go VST1 layout.
const (
	vcs1BridgeHdrLen    = 32
	vcs1BridgeDirLen    = 16
	vcs1BridgeColHdrLen = 48
	vcs1BridgeBucketLen = 16
	vcs1BridgeMCVLen    = 16
	vcs1BridgeCorrLen   = 24
	vcs1BridgeCRCLen    = 4
	vcs1BridgeVer       = 1
)

// EncodeVCS1FromTableStatisticsInto encodes gateway/planner TableStatistics into
// a CRC32C-verified storeio.VCS1 block appended to dst so local query.CBOSelectivity
// and distributed gateway costing share one canonical statistics representation.
// A nil colIDs assigns IDs in column order starting at one. Otherwise only
// paths present in colIDs are encoded.
func EncodeVCS1FromTableStatisticsInto(
	dst []byte,
	stats TableStatistics,
	colIDs *bytemap.Table[uint32],
	corrs []storeio.VCS1CorrEntry,
	generation uint64,
) ([]byte, error) {
	rowCount := uint64(0)
	if stats.Rows.Value > 0 && !math.IsNaN(stats.Rows.Value) && !math.IsInf(stats.Rows.Value, 0) {
		rowCount = uint64(math.Round(stats.Rows.Value))
	}

	type colEntry struct {
		id   uint32
		stat ColumnStatistics
	}
	entries := make([]colEntry, 0, len(stats.Columns))
	for i, c := range stats.Columns {
		var id uint32
		if colIDs != nil {
			var ok bool
			id, ok = colIDs.GetString(c.Path)
			if !ok {
				continue
			}
		} else {
			id = uint32(i + 1)
		}
		entries = append(entries, colEntry{id: id, stat: c})
	}
	slices.SortFunc(entries, func(a, b colEntry) int {
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})
	for i := 1; i < len(entries); i++ {
		if entries[i].id == entries[i-1].id {
			return dst, ErrInvalidVCS1Bridge
		}
	}

	normCorrs := make([]storeio.VCS1CorrEntry, len(corrs))
	copy(normCorrs, corrs)
	for i := range normCorrs {
		if normCorrs[i].ColA == normCorrs[i].ColB {
			return dst, ErrInvalidVCS1Bridge
		}
		if normCorrs[i].ColA > normCorrs[i].ColB {
			normCorrs[i].ColA, normCorrs[i].ColB = normCorrs[i].ColB, normCorrs[i].ColA
			normCorrs[i].FDABMilli, normCorrs[i].FDBAMilli = normCorrs[i].FDBAMilli, normCorrs[i].FDABMilli
		}
		if normCorrs[i].CorrMilli < -1000 || normCorrs[i].CorrMilli > 1000 ||
			normCorrs[i].FDABMilli > 1000 || normCorrs[i].FDBAMilli > 1000 {
			return dst, ErrInvalidVCS1Bridge
		}
	}
	slices.SortFunc(normCorrs, func(a, b storeio.VCS1CorrEntry) int {
		if a.ColA != b.ColA {
			if a.ColA < b.ColA {
				return -1
			}
			return 1
		}
		if a.ColB < b.ColB {
			return -1
		}
		if a.ColB > b.ColB {
			return 1
		}
		return 0
	})
	for i := 1; i < len(normCorrs); i++ {
		if normCorrs[i].ColA == normCorrs[i-1].ColA && normCorrs[i].ColB == normCorrs[i-1].ColB {
			return dst, ErrInvalidVCS1Bridge
		}
	}

	dirBuf := make([]byte, len(entries)*vcs1BridgeDirLen)
	var bodyBuf []byte

	for i, ce := range entries {
		col := ce.stat
		kind := inferVCS1Kind(col)
		nullFrac := col.NullFraction
		if nullFrac < 0 || math.IsNaN(nullFrac) {
			nullFrac = 0
		}
		if nullFrac > 1 {
			nullFrac = 1
		}
		nullCount := uint64(math.Round(float64(rowCount) * nullFrac))
		if nullCount > rowCount {
			nullCount = rowCount
		}
		nonNull := rowCount - nullCount

		var ndv uint64
		if col.Distinct.Value > 0 && !math.IsNaN(col.Distinct.Value) {
			ndv = uint64(math.Round(col.Distinct.Value))
		}
		if nonNull > 0 && ndv == 0 {
			ndv = 1
		}
		if ndv > nonNull {
			ndv = nonNull
		}

		// Encode MCV table (capped at VCS1MaxMCV, sum <= nonNull).
		var mcvs []storeio.VCS1MCV
		var mcvSum uint64
		var minKey, maxKey uint64
		hasMinMax := false
		trackKey := func(k uint64) {
			if !hasMinMax {
				minKey, maxKey = k, k
				hasMinMax = true
				return
			}
			if k < minKey {
				minKey = k
			}
			if k > maxKey {
				maxKey = k
			}
		}
		if nonNull > 0 {
			for _, vf := range col.MostCommon {
				if len(mcvs) >= storeio.VCS1MaxMCV || mcvSum >= nonNull {
					break
				}
				if vf.Frequency <= 0 || math.IsNaN(vf.Frequency) {
					continue
				}
				cnt := uint64(math.Round(float64(rowCount) * vf.Frequency))
				if cnt == 0 {
					cnt = 1
				}
				if cnt > nonNull-mcvSum {
					cnt = nonNull - mcvSum
				}
				if cnt == 0 {
					break
				}
				orderKey, mcvKey := encodeVCS1ScalarKeys(kind, vf.Value)
				trackKey(orderKey)
				mcvs = append(mcvs, storeio.VCS1MCV{Key: mcvKey, Count: cnt})
				mcvSum += cnt
			}
		}

		// Encode equi-depth histogram (capped at VCS1MaxBuckets, sum == nonNull).
		var buckets []storeio.VCS1Bucket
		if nonNull > 0 && len(col.Histogram) > 0 {
			srcBuckets := col.Histogram
			if len(srcBuckets) > storeio.VCS1MaxBuckets {
				srcBuckets = srcBuckets[:storeio.VCS1MaxBuckets]
			}
			var prevFreq, prevDist float64
			var prevUpper uint64
			var bSum uint64
			for bi, hb := range srcBuckets {
				uk, _ := encodeVCS1ScalarKeys(kind, hb.Upper)
				if bi > 0 && uk < prevUpper {
					uk = prevUpper
				}
				prevUpper = uk
				deltaF := hb.Frequency - prevFreq
				if deltaF < 0 {
					deltaF = 0
				}
				prevFreq = hb.Frequency
				cnt := uint64(math.Round(float64(nonNull) * deltaF))
				if bi == len(srcBuckets)-1 {
					if bSum < nonNull {
						cnt = nonNull - bSum
					} else {
						cnt = 0
					}
				} else if cnt > nonNull-bSum {
					cnt = nonNull - bSum
				}
				if cnt == 0 {
					continue
				}
				deltaD := hb.Distinct - prevDist
				if deltaD < 1 {
					deltaD = 1
				}
				prevDist = hb.Distinct
				dist := uint64(math.Round(deltaD))
				if dist == 0 {
					dist = 1
				}
				if dist > cnt {
					dist = cnt
				}
				trackKey(uk)
				buckets = append(buckets, storeio.VCS1Bucket{
					Upper:    uk,
					Count:    uint32(cnt),
					Distinct: uint32(dist),
				})
				bSum += cnt
			}
			if len(buckets) > 0 && bSum < nonNull {
				buckets[len(buckets)-1].Count += uint32(nonNull - bSum)
			}
			if len(buckets) > 0 && bSum > nonNull {
				buckets = nil
			}
		}

		var flags uint8
		if hasMinMax && nonNull > 0 {
			flags |= storeio.VCS1FlagHasMinMax
		}
		if len(buckets) > 0 {
			flags |= storeio.VCS1FlagHasHist
		}
		if ndv <= storeio.VCS1ExactNDVCap {
			flags |= storeio.VCS1FlagExactNDV
		}

		avgWidth := uint32(0)
		if col.AvgValueBytes > 0 && !math.IsNaN(col.AvgValueBytes) {
			avgWidth = uint32(math.Round(col.AvgValueBytes))
		}

		colOff := uint32(len(bodyBuf))
		var ch [vcs1BridgeColHdrLen]byte
		binary.LittleEndian.PutUint64(ch[0:8], nonNull)
		binary.LittleEndian.PutUint64(ch[8:16], nullCount)
		binary.LittleEndian.PutUint64(ch[16:24], ndv)
		binary.LittleEndian.PutUint64(ch[24:32], minKey)
		binary.LittleEndian.PutUint64(ch[32:40], maxKey)
		binary.LittleEndian.PutUint32(ch[40:44], avgWidth)
		binary.LittleEndian.PutUint16(ch[44:46], uint16(len(mcvs)))
		bodyBuf = append(bodyBuf, ch[:]...)
		for _, b := range buckets {
			var bb [vcs1BridgeBucketLen]byte
			binary.LittleEndian.PutUint64(bb[0:8], b.Upper)
			binary.LittleEndian.PutUint32(bb[8:12], b.Count)
			binary.LittleEndian.PutUint32(bb[12:16], b.Distinct)
			bodyBuf = append(bodyBuf, bb[:]...)
		}
		for _, m := range mcvs {
			var mb [vcs1BridgeMCVLen]byte
			binary.LittleEndian.PutUint64(mb[0:8], m.Key)
			binary.LittleEndian.PutUint64(mb[8:16], m.Count)
			bodyBuf = append(bodyBuf, mb[:]...)
		}
		colLen := uint32(len(bodyBuf)) - colOff

		d := dirBuf[i*vcs1BridgeDirLen : (i+1)*vcs1BridgeDirLen]
		binary.LittleEndian.PutUint32(d[0:4], ce.id)
		binary.LittleEndian.PutUint32(d[4:8], colOff)
		binary.LittleEndian.PutUint32(d[8:12], colLen)
		d[12] = byte(kind)
		d[13] = flags
		d[14] = uint8(len(buckets))
		d[15] = 0
	}

	corrBytes := len(normCorrs) * vcs1BridgeCorrLen
	total := vcs1BridgeHdrLen + len(dirBuf) + len(bodyBuf) + corrBytes + vcs1BridgeCRCLen
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]

	hdr := dst[start : start+vcs1BridgeHdrLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = 'V', 'S', 'T', '1'
	hdr[4] = vcs1BridgeVer
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(entries)))
	binary.LittleEndian.PutUint64(hdr[8:16], rowCount)
	binary.LittleEndian.PutUint16(hdr[16:18], uint16(len(normCorrs)))
	binary.LittleEndian.PutUint16(hdr[18:20], 0)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(bodyBuf)))
	binary.LittleEndian.PutUint64(hdr[24:32], generation)

	pos := start + vcs1BridgeHdrLen
	pos += copy(dst[pos:], dirBuf)
	pos += copy(dst[pos:], bodyBuf)
	for _, ce := range normCorrs {
		c := dst[pos : pos+vcs1BridgeCorrLen]
		binary.LittleEndian.PutUint32(c[0:4], ce.ColA)
		binary.LittleEndian.PutUint32(c[4:8], ce.ColB)
		binary.LittleEndian.PutUint16(c[8:10], uint16(ce.CorrMilli))
		binary.LittleEndian.PutUint16(c[10:12], ce.FDABMilli)
		binary.LittleEndian.PutUint16(c[12:14], ce.FDBAMilli)
		binary.LittleEndian.PutUint16(c[14:16], ce.Flags)
		binary.LittleEndian.PutUint64(c[16:24], ce.JointNDV)
		pos += vcs1BridgeCorrLen
	}
	crc := storeio.PageChecksum(dst[start:pos])
	binary.LittleEndian.PutUint32(dst[pos:pos+vcs1BridgeCRCLen], crc)
	return dst, nil
}

// EncodeVCS1FromTableStatisticInto bridges a compact runtime TableStatistic
// directly into a CRC32C-verified storeio.VCS1 block.
func EncodeVCS1FromTableStatisticInto(
	dst []byte,
	stat TableStatistic,
	colIDs *bytemap.Table[uint32],
	corrs []storeio.VCS1CorrEntry,
	generation uint64,
) ([]byte, error) {
	paths := stat.AppendColumnPaths(nil)
	ts := TableStatistics{
		Table:    stat.Name(),
		Rows:     stat.Rows(),
		RowBytes: stat.RowBytes(),
		Columns:  make([]ColumnStatistics, 0, len(paths)),
	}
	for _, p := range paths {
		col, ok := stat.Column(p)
		if !ok {
			continue
		}
		cs := ColumnStatistics{
			Path:          p,
			Distinct:      col.Distinct(),
			NullFraction:  col.NullFraction(),
			AvgValueBytes: col.AvgValueBytes(),
		}
		if mc := col.MostCommonCount(); mc > 0 {
			cs.MostCommon = make([]ValueFrequency, 0, mc)
			for i := range mc {
				val, freq, ok := col.MostCommonAt(i)
				if ok {
					cs.MostCommon = append(cs.MostCommon, ValueFrequency{Value: val, Frequency: freq})
				}
			}
		}
		if hc := col.HistogramCount(); hc > 0 {
			cs.Histogram = make([]HistogramBucket, 0, hc)
			for i := range hc {
				upper, freq, dist, ok := col.HistogramAt(i)
				if ok {
					cs.Histogram = append(cs.Histogram, HistogramBucket{Upper: upper, Frequency: freq, Distinct: dist})
				}
			}
		}
		ts.Columns = append(ts.Columns, cs)
	}
	return EncodeVCS1FromTableStatisticsInto(dst, ts, colIDs, corrs, generation)
}

// TableStatisticsFromVCS1 converts a verified storeio.VCS1StatsView back into
// gateway/planner TableStatistics so local VCS1 stats publish losslessly into
// distributed Snapshot catalogs.
func TableStatisticsFromVCS1(
	table string,
	view *storeio.VCS1StatsView,
	colNames map[uint32]string,
) (TableStatistics, error) {
	if view == nil || !view.Verified {
		return TableStatistics{}, ErrInvalidVCS1Bridge
	}
	rowEst := queryplanner.ExactEstimate(float64(view.RowCount))
	cols := make([]ColumnStatistics, 0, view.ColCount)
	var avgRowBytes float64
	for i := range view.ColCount {
		cv := view.ColumnAt(i)
		name := ""
		if colNames != nil {
			name = colNames[cv.ColID]
		}
		if name == "" {
			name = fmt.Sprintf("col_%d", cv.ColID)
		}
		cs := ColumnStatistics{
			Path:          name,
			Distinct:      queryplanner.ExactEstimate(float64(cv.NDV)),
			NullFraction:  cv.NullFraction(),
			AvgValueBytes: float64(cv.AvgWidth),
		}
		avgRowBytes += float64(cv.AvgWidth)
		if cv.MCVCount > 0 && view.RowCount > 0 {
			cs.MostCommon = make([]ValueFrequency, 0, cv.MCVCount)
			for j := range int(cv.MCVCount) {
				m := cv.MCV(j)
				cs.MostCommon = append(cs.MostCommon, ValueFrequency{
					Value:     formatVCS1ScalarKey(cv.Kind, m.Key),
					Frequency: float64(m.Count) / float64(view.RowCount),
				})
			}
		}
		if cv.BucketCount > 0 && cv.NonNullCount > 0 {
			cs.Histogram = make([]HistogramBucket, 0, cv.BucketCount)
			var cumCnt, cumDist uint64
			for j := range int(cv.BucketCount) {
				b := cv.Bucket(j)
				cumCnt += uint64(b.Count)
				cumDist += uint64(b.Distinct)
				cs.Histogram = append(cs.Histogram, HistogramBucket{
					Upper:     formatVCS1ScalarKey(cv.Kind, b.Upper),
					Frequency: float64(cumCnt) / float64(cv.NonNullCount),
					Distinct:  float64(cumDist),
				})
			}
		}
		cols = append(cols, cs)
	}
	return TableStatistics{
		Table:    table,
		Rows:     rowEst,
		RowBytes: queryplanner.ExactEstimate(avgRowBytes),
		Columns:  cols,
	}, nil
}

// UnifiedCBOSelectivityAND evaluates a conjunction of predicates using the
// shared query.CBOSelectivityANDWithFD engine so local and distributed CBO
// share one canonical selectivity and FD-aware model (0 B/op, 0 allocs/op warm).
func UnifiedCBOSelectivityAND(
	view *storeio.VCS1StatsView,
	fds *query.FDGraph,
	tableID uint32,
	preds []query.CBOPredicate,
) float64 {
	return query.CBOSelectivityANDWithFD(view, fds, tableID, preds)
}

func inferVCS1Kind(col ColumnStatistics) storeio.VCS1Kind {
	sample := ""
	if len(col.MostCommon) > 0 {
		sample = col.MostCommon[0].Value
	} else if len(col.Histogram) > 0 {
		sample = col.Histogram[0].Upper
	}
	if sample == "" {
		return storeio.VCS1KindString
	}
	if sample == "true" || sample == "false" {
		return storeio.VCS1KindBool
	}
	if sample[0] == '"' {
		return storeio.VCS1KindString
	}
	if _, err := strconv.ParseInt(sample, 10, 64); err == nil {
		return storeio.VCS1KindInt64
	}
	if _, err := strconv.ParseFloat(sample, 64); err == nil {
		return storeio.VCS1KindFloat64
	}
	return storeio.VCS1KindString
}

func encodeVCS1ScalarKeys(kind storeio.VCS1Kind, canonical string) (orderKey, mcvKey uint64) {
	switch kind {
	case storeio.VCS1KindBool:
		v := canonical == "true"
		k := storeio.VCS1OrderKeyBool(v)
		return k, k
	case storeio.VCS1KindInt64:
		v, err := strconv.ParseInt(canonical, 10, 64)
		if err != nil {
			return storeio.VCS1OrderKeyString(canonical), storeio.VCS1HashString(canonical)
		}
		k := storeio.VCS1OrderKeyInt64(v)
		return k, k
	case storeio.VCS1KindFloat64:
		v, err := strconv.ParseFloat(canonical, 64)
		if err != nil {
			return storeio.VCS1OrderKeyString(canonical), storeio.VCS1HashString(canonical)
		}
		k := storeio.VCS1OrderKeyFloat64(v)
		return k, k
	default:
		var s string
		if len(canonical) >= 2 && canonical[0] == '"' && vibejson.Unmarshal([]byte(canonical), &s) == nil {
			return storeio.VCS1OrderKeyString(s), storeio.VCS1HashString(s)
		}
		return storeio.VCS1OrderKeyString(canonical), storeio.VCS1HashString(canonical)
	}
}

func formatVCS1ScalarKey(kind storeio.VCS1Kind, key uint64) string {
	switch kind {
	case storeio.VCS1KindBool:
		if key != 0 {
			return "true"
		}
		return "false"
	case storeio.VCS1KindInt64:
		return strconv.FormatInt(int64(key^(uint64(1)<<63)), 10)
	case storeio.VCS1KindFloat64:
		bits := key
		if bits&(uint64(1)<<63) != 0 {
			bits ^= uint64(1) << 63
		} else {
			bits = ^bits
		}
		return strconv.FormatFloat(math.Float64frombits(bits), 'g', -1, 64)
	default:
		return strconv.FormatUint(key, 16)
	}
}

// Statistics returns the immutable statistics view for table in this exact
// routing generation (or the CatalogHolder's fresher live ANALYZE overlay).
// Missing statistics are ordinary and report false.
func (s *Snapshot) Statistics(table string) (TableStatistic, bool) {
	if s == nil {
		return TableStatistic{}, false
	}
	if s.liveStatistics != nil {
		if live := s.liveStatistics.Load(); live != nil {
			if stat, ok := live.Table(table); ok {
				if s.statistics == nil || live.Generation() >= s.generation {
					return stat, true
				}
				if _, hasExplicit := s.statistics.Table(table); !hasExplicit {
					return stat, true
				}
			}
		}
	}
	if s.statistics == nil {
		return TableStatistic{}, false
	}
	return s.statistics.Table(table)
}

// StatsEpoch reports the monotonic live-statistics epoch associated with this
// snapshot's CatalogHolder, or 0 for standalone snapshots.
func (s *Snapshot) StatsEpoch() uint64 {
	if s == nil || s.liveStatsEpoch == nil {
		return 0
	}
	return s.liveStatsEpoch.Load()
}

// PlannerStatisticsBytes reports the retained compact statistics directories,
// sparse skew/histogram runs, and interned string arena.
func (s *Snapshot) PlannerStatisticsBytes() uint64 {
	if s == nil {
		return 0
	}
	var total uint64
	if s.statistics != nil {
		total += s.statistics.RetainedBytes()
	}
	if s.liveStatistics != nil {
		if live := s.liveStatistics.Load(); live != nil {
			total += live.RetainedBytes()
		}
	}
	return total
}
