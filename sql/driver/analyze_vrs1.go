package driver

import (
	"bytes"
	"context"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// computeTableStatsFromVRS1 computes full TableStats and a CRC32C-verified VCS1
// binary blob directly from a snapshot-matching TableVRS1Index with zero JSON
// parsing or document scanning.
func computeTableStatsFromVRS1(
	ctx context.Context,
	meta *tableMeta,
	idx *durable.TableVRS1Index,
	selectedColumns ...string,
) (*TableStats, []byte, bool, error) {
	schema, _, colNames, ok := meta.compileVRS1Schema()
	if !ok || idx.Schema() == nil || len(colNames) != idx.Schema().ColumnCount() {
		return nil, nil, false, nil
	}
	rowCount := uint64(idx.RowCount)
	nRows := idx.RowCount

	// Determine target columns in sorted order (matching TableStats.Columns).
	type targetCol struct {
		name string
		ord  int
		kind durable.TypedColumnKind
	}
	var targets []targetCol
	if len(selectedColumns) > 0 {
		var byName bytemap.Table[uint32]
		if len(colNames) > 16 {
			byName.Reserve(len(colNames))
			for i, nm := range colNames {
				byName.PutString(nm, uint32(i))
			}
		}
		var seenInline [2]uint64
		var seenWide []bool
		if len(colNames) > 128 {
			seenWide = make([]bool, len(colNames))
		}
		targets = make([]targetCol, 0, len(selectedColumns))
		for _, sel := range selectedColumns {
			ord := -1
			if len(colNames) <= 16 {
				for i, nm := range colNames {
					if nm == sel {
						ord = i
						break
					}
				}
			} else if idx, ok := byName.GetString(sel); ok {
				ord = int(idx)
			}
			if ord < 0 {
				return nil, nil, false, nil
			}
			if seenWide != nil {
				if seenWide[ord] {
					continue
				}
				seenWide[ord] = true
			} else {
				bit := uint64(1) << (uint(ord) & 63)
				if seenInline[ord>>6]&bit != 0 {
					continue
				}
				seenInline[ord>>6] |= bit
			}
			k, err := schema.ColumnKind(ord)
			if err != nil {
				return nil, nil, false, nil
			}
			targets = append(targets, targetCol{name: sel, ord: ord, kind: k})
		}
	} else {
		targets = make([]targetCol, 0, len(colNames))
		for i, nm := range colNames {
			k, err := schema.ColumnKind(i)
			if err != nil {
				return nil, nil, false, nil
			}
			targets = append(targets, targetCol{name: nm, ord: i, kind: k})
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].name < targets[j].name
	})

	if err := contextCheckpoint(ctx); err != nil {
		return nil, nil, false, err
	}

	fullSample := rowCount <= vcs1FullSampleCap
	var scratch storeio.VRT1StripeScratch
	var intBuf []int64
	var floatBuf []float64
	var boolBuf []bool
	var textBytes []byte
	var textSpans [][]byte
	var uuidBuf [][16]byte
	var nullBuf []byte
	if nRows > 0 {
		nullBuf = make([]byte, (nRows+7)/8)
	}

	colStats := make([]ColumnStats, len(targets))

	var builder storeio.VCS1Builder
	builder.Reset(idx.Identity.Generation, rowCount)

	for ti, tc := range targets {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, nil, false, err
		}
		var spec storeio.VCS1ColSpec
		var nullCount, nonNullCount uint64
		var hasMinMax bool
		var minJSON, maxJSON string
		var colKind storeio.VCS1Kind

		switch tc.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			colKind = storeio.VCS1KindInt64
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				intBuf, nullBuf, err = idx.ProjectInt64ColumnInto(intBuf[:0], nullBuf[:0], tc.ord)
				if err != nil {
					return nil, nil, false, err
				}
				var minV, maxV int64
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := intBuf[r]
					nonNullCount++
					if fullSample {
						spec.AddInt64(v)
					} else {
						spec.HLL.AddUint64(storeio.VCS1OrderKeyInt64(v))
					}
					if !hasMinMax {
						minV, maxV, hasMinMax = v, v, true
					} else {
						if v < minV {
							minV = v
						}
						if v > maxV {
							maxV = v
						}
					}
				}
				if hasMinMax {
					minJSON = strconv.FormatInt(minV, 10)
					maxJSON = strconv.FormatInt(maxV, 10)
				}
			}
		case durable.TypedColFloat64:
			colKind = storeio.VCS1KindFloat64
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				floatBuf, nullBuf, err = idx.ProjectFloat64ColumnInto(floatBuf[:0], nullBuf[:0], tc.ord, &scratch)
				if err != nil {
					return nil, nil, false, err
				}
				var minV, maxV float64
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := floatBuf[r]
					if math.IsNaN(v) {
						nonNullCount++
						spec.AddFloat64(0)
						continue
					}
					nonNullCount++
					if fullSample {
						spec.AddFloat64(v)
					} else {
						spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(v))
					}
					if !hasMinMax {
						minV, maxV, hasMinMax = v, v, true
					} else {
						if v < minV {
							minV = v
						}
						if v > maxV {
							maxV = v
						}
					}
				}
				if hasMinMax {
					minJSON = strconv.FormatFloat(minV, 'g', -1, 64)
					maxJSON = strconv.FormatFloat(maxV, 'g', -1, 64)
				}
			}
		case durable.TypedColBool:
			colKind = storeio.VCS1KindBool
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				boolBuf, nullBuf, err = idx.ProjectBoolColumnInto(boolBuf[:0], nullBuf[:0], tc.ord)
				if err != nil {
					return nil, nil, false, err
				}
				var minV, maxV bool
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := boolBuf[r]
					nonNullCount++
					if fullSample {
						spec.AddBool(v)
					} else {
						spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(v))
					}
					if !hasMinMax {
						minV, maxV, hasMinMax = v, v, true
					} else {
						if !v {
							minV = false
						}
						if v {
							maxV = true
						}
					}
				}
				if hasMinMax {
					if minV {
						minJSON = "true"
					} else {
						minJSON = "false"
					}
					if maxV {
						maxJSON = "true"
					} else {
						maxJSON = "false"
					}
				}
			}
		case durable.TypedColText:
			colKind = storeio.VCS1KindString
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				textBytes, textSpans, nullBuf, err = idx.ProjectTextColumnInto(textBytes[:0], textSpans[:0], nullBuf[:0], tc.ord, &scratch)
				if err != nil {
					return nil, nil, false, err
				}
				var minB, maxB []byte
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := textSpans[r]
					nonNullCount++
					if fullSample {
						spec.AddString(string(v))
					} else {
						hk := storeio.VCS1HashString(string(v))
						spec.HLL.AddHash(vcs1Mix64(hk))
					}
					if !hasMinMax {
						minB = append(minB[:0], v...)
						maxB = append(maxB[:0], v...)
						hasMinMax = true
					} else {
						if bytes.Compare(v, minB) < 0 {
							minB = append(minB[:0], v...)
						}
						if bytes.Compare(v, maxB) > 0 {
							maxB = append(maxB[:0], v...)
						}
					}
				}
				if hasMinMax {
					minJSON = formatJSONString(string(minB))
					maxJSON = formatJSONString(string(maxB))
				}
			}
		case durable.TypedColUUID:
			colKind = storeio.VCS1KindString
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				uuidBuf, nullBuf, err = idx.ProjectUUIDColumnInto(uuidBuf[:0], nullBuf[:0], tc.ord)
				if err != nil {
					return nil, nil, false, err
				}
				var minU, maxU [16]byte
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					u := uuidBuf[r]
					s := formatUUIDBytes(u)
					nonNullCount++
					if fullSample {
						spec.AddString(s)
					} else {
						hk := storeio.VCS1HashString(s)
						spec.HLL.AddHash(vcs1Mix64(hk))
					}
					if !hasMinMax {
						minU, maxU, hasMinMax = u, u, true
					} else {
						if bytes.Compare(u[:], minU[:]) < 0 {
							minU = u
						}
						if bytes.Compare(u[:], maxU[:]) > 0 {
							maxU = u
						}
					}
				}
				if hasMinMax {
					minJSON = formatJSONString(formatUUIDBytes(minU))
					maxJSON = formatJSONString(formatUUIDBytes(maxU))
				}
			}
		default:
			return nil, nil, false, nil
		}

		cs := ColumnStats{
			Name:             tc.name,
			NullCount:        nullCount,
			NonNullCount:     nonNullCount,
			DistinctEstimate: clampHLL(spec.HLL.Estimate(), nonNullCount),
			MinJSON:          minJSON,
			MaxJSON:          maxJSON,
		}
		colStats[ti] = cs
		if fullSample {
			builder.Cols = append(builder.Cols, spec)

		}
	}

	var vcs1Raw []byte
	if fullSample && len(builder.Cols) > 0 {
		if rowCount > 1 && len(builder.Cols) <= vcs1CorrMaxCols {
			builder.Corrs = computeVCS1Correlations(builder.Cols, rowCount)
		}
		encoded, err := builder.AppendInto(nil)
		if err != nil {
			return nil, nil, false, err
		}
		var view storeio.VCS1StatsView
		if err := storeio.OpenVCS1Into(encoded, &view); err != nil {
			return nil, nil, false, err
		}
		vcs1Raw = encoded
		for i := 0; i < view.ColCount; i++ {
			cv := view.ColumnAt(i)
			if int(cv.ColID) < len(colStats) {
				colStats[cv.ColID].DistinctEstimate = cv.NDV
			}
		}
	}

	stats := &TableStats{
		RowCount:        rowCount,
		UpdatedUnixNano: time.Now().UnixNano(),
		Columns:         colStats,
	}
	return stats, vcs1Raw, true, nil
}

func formatUUIDBytes(u [16]byte) string {
	const hex = "0123456789abcdef"
	var buf [36]byte
	buf[8], buf[13], buf[18], buf[23] = '-', '-', '-', '-'
	dst := 0
	for i, b := range u {
		if dst == 8 || dst == 13 || dst == 18 || dst == 23 {
			dst++
		}
		buf[dst] = hex[b>>4]
		buf[dst+1] = hex[b&0x0f]
		dst += 2
		_ = i
	}
	return string(buf[:])
}

func (meta *tableMeta) schemaFieldVCS1Kind(name string) storeio.VCS1Kind {
	if meta == nil || meta.Schema == nil {
		return storeio.VCS1KindString
	}
	target := "/" + name
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path != target {
			continue
		}
		var fold foldBuffer
		sqlType := fold.upper(strings.TrimSpace(f.SQLType))
		switch {
		case strings.HasPrefix(sqlType, "INT"), sqlType == "BIGINT", sqlType == "SMALLINT", sqlType == "SERIAL", sqlType == "BIGSERIAL":
			return storeio.VCS1KindInt64
		case strings.HasPrefix(sqlType, "DOUBLE"), sqlType == "REAL", strings.HasPrefix(sqlType, "FLOAT"):
			return storeio.VCS1KindFloat64
		case sqlType == "BOOLEAN", sqlType == "BOOL":
			return storeio.VCS1KindBool
		default:
			return storeio.VCS1KindString
		}
	}
	return storeio.VCS1KindString
}

// computeVCS1Correlations computes pairwise Pearson correlation (for numeric/bool
// columns) and functional dependency strength over a bounded sample of columns
// that have zero NULLs (so Values[r] aligns row-for-row without extra bitmaps).
func computeVCS1Correlations(cols []storeio.VCS1ColSpec, rowCount uint64) []storeio.VCS1CorrEntry {
	if rowCount < 2 || len(cols) < 2 {
		return nil
	}
	stride := uint64(1)
	if rowCount > vcs1CorrSampleCap {
		stride = rowCount / vcs1CorrSampleCap
		if stride < 1 {
			stride = 1
		}
	}
	var out []storeio.VCS1CorrEntry
	seenA := make(map[uint64]struct{}, 256)
	seenB := make(map[uint64]struct{}, 256)
	seenPair := make(map[[2]uint64]struct{}, 512)

	for i := 0; i < len(cols); i++ {
		ca := &cols[i]
		if ca.NullCount != 0 || uint64(len(ca.Values)) != rowCount {
			continue
		}
		for j := i + 1; j < len(cols); j++ {
			cb := &cols[j]
			if cb.NullCount != 0 || uint64(len(cb.Values)) != rowCount {
				continue
			}
			clear(seenA)
			clear(seenB)
			clear(seenPair)
			keysA := ca.Values
			if len(ca.MCVKeys) == len(ca.Values) {
				keysA = ca.MCVKeys
			}
			keysB := cb.Values
			if len(cb.MCVKeys) == len(cb.Values) {
				keysB = cb.MCVKeys
			}
			numA := ca.Kind != storeio.VCS1KindString
			numB := cb.Kind != storeio.VCS1KindString
			var sumX, sumY, sumXX, sumYY, sumXY float64
			var x0, y0 float64
			var n float64
			pairCapped := false
			for r := uint64(0); r < rowCount; r += stride {
				ka, kb := keysA[r], keysB[r]
				seenA[ka] = struct{}{}
				seenB[kb] = struct{}{}
				if !pairCapped {
					if len(seenPair) >= vcs1CorrPairHashCap {
						pairCapped = true
					} else {
						seenPair[[2]uint64{ka, kb}] = struct{}{}
					}
				}
				if numA && numB {
					if n == 0 {
						x0 = vcs1NumericValue(ca.Kind, ca.Values[r])
						y0 = vcs1NumericValue(cb.Kind, cb.Values[r])
					}
					x := vcs1NumericValue(ca.Kind, ca.Values[r]) - x0
					y := vcs1NumericValue(cb.Kind, cb.Values[r]) - y0
					sumX += x
					sumY += y
					sumXX += x * x
					sumYY += y * y
					sumXY += x * y
				}
				n++
			}
			if n < 2 {
				continue
			}
			var corrMilli int16
			if numA && numB {
				dx := n*sumXX - sumX*sumX
				dy := n*sumYY - sumY*sumY
				if dx > 0 && dy > 0 {
					r := (n*sumXY - sumX*sumY) / math.Sqrt(dx*dy)
					if r > 1 {
						r = 1
					} else if r < -1 {
						r = -1
					}
					corrMilli = int16(math.Round(r * 1000))
				}
			}
			ndvA := uint64(len(seenA))
			ndvB := uint64(len(seenB))
			jointNDV := uint64(len(seenPair))
			if pairCapped {
				jointNDV = max(jointNDV, max(ndvA, ndvB))
			}
			var fdAB, fdBA uint16
			if jointNDV > 0 {
				fdAB = uint16(min(1000, uint64(math.Round(1000*float64(ndvA)/float64(jointNDV)))))
				fdBA = uint16(min(1000, uint64(math.Round(1000*float64(ndvB)/float64(jointNDV)))))
			}
			var flags uint16
			if corrMilli >= 300 || corrMilli <= -300 {
				flags |= storeio.VCS1CorrFlagVCD1
			}
			if fdAB >= 800 || fdBA >= 800 {
				flags |= storeio.VCS1CorrFlagVFD1
			}
			out = append(out, storeio.VCS1CorrEntry{
				ColA:      ca.ColID,
				ColB:      cb.ColID,
				CorrMilli: corrMilli,
				FDABMilli: fdAB,
				FDBAMilli: fdBA,
				Flags:     flags,
				JointNDV:  jointNDV,
			})
		}
	}
	return out
}

func vcs1NumericValue(kind storeio.VCS1Kind, orderKey uint64) float64 {
	switch kind {
	case storeio.VCS1KindInt64:
		return float64(int64(orderKey ^ (1 << 63)))
	case storeio.VCS1KindFloat64:
		var bits uint64
		if orderKey&(1<<63) != 0 {
			bits = orderKey ^ (1 << 63)
		} else {
			bits = ^orderKey
		}
		return math.Float64frombits(bits)
	case storeio.VCS1KindBool:
		return float64(orderKey)
	default:
		return 0
	}
}
