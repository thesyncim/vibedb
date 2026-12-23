package storeio

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
)

// ErrVCS1FooterMismatch reports a corrupt, inconsistent, or mismatched
// VPT2/V2DS footer or VSK1 sidecar during zero-scan ANALYZE.
var ErrVCS1FooterMismatch = errors.New("storeio: VCS1 footer merge mismatch")

// vcs1LeafSample captures one non-all-null leaf's quantile summary entry.
// Strictly pointer-free (noscan).
type vcs1LeafSample struct {
	upper    uint64
	count    uint64
	distinct uint64
}

// VCS1FooterMergeScratch retains reusable scratch buffers so repeated
// zero-scan ANALYZE merges execute cleanly with minimal/zero heap churn.
type VCS1FooterMergeScratch struct {
	samples []vcs1LeafSample
	dirTmp  []byte
	bodyTmp []byte
}

// VCS1FooterMergeResult holds the Castagnoli CRC32C-authenticated VCS1 blob,
// its zero-copy validated view, and accounting proving zero data pages were read.
type VCS1FooterMergeResult struct {
	Raw           []byte
	View          VCS1StatsView
	LeavesMerged  int
	ColsMerged    int
	DataBytesRead uint64 // strictly 0 (zero-scan footer merge guarantee)
	UsedVSK1      bool
}

// MergeVPT2FootersToVCS1 executes zero-scan instant ANALYZE by merging
// per-leaf metadata (zone-map min/max, null counts, exact row counts, optional
// VSK1 distinct counts, and leaf-boundary quantile buckets) directly from ds's
// in-memory footer into a Castagnoli CRC32C-authenticated VCS1StatsView.
//
// Zero data pages are read from ds's underlying io.ReaderAt (DataBytesRead == 0).
// Fails closed with ErrVCS1FooterMismatch on any corrupt or mismatched footer/VSK1.
// Zero unsafe.
func MergeVPT2FootersToVCS1(
	dst []byte,
	ds *VPT2Dataset,
	vsk *VSK1View,
	generation uint64,
	scratch *VCS1FooterMergeScratch,
) (VCS1FooterMergeResult, error) {
	if ds == nil || ds.colCount <= 0 || ds.colCount > vcs1MaxCols ||
		ds.leafCount < 0 || len(ds.dir) != ds.leafCount || len(ds.colKinds) != ds.colCount ||
		len(ds.colZoneIdx) != ds.colCount {
		return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
	}
	if scratch == nil {
		var local VCS1FooterMergeScratch
		scratch = &local
	}

	leafCount := ds.leafCount
	colCount := ds.colCount

	// Validate exact leaf row-count sum and strictly ascending PK directory.
	var rowSum uint64
	for l := range leafCount {
		d := ds.dir[l]
		if d.rowCount == 0 || d.minPK > d.maxPK {
			return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
		}
		if l > 0 && d.minPK <= ds.dir[l-1].maxPK {
			return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
		}
		if ^uint64(0)-rowSum < uint64(d.rowCount) {
			return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
		}
		rowSum += uint64(d.rowCount)
	}
	if rowSum != ds.totalRows {
		return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
	}

	// Validate optional VSK1 sidecar alignment against the VPT2Dataset footer.
	useVSK := vsk != nil
	if useVSK {
		if vsk.NumLeaves() != leafCount || vsk.NumCols() != colCount ||
			uint64(vsk.TotalRows()) != ds.totalRows {
			return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
		}
		for l := range leafCount {
			if uint64(vsk.LeafRowCount(l)) != uint64(ds.dir[l].rowCount) {
				return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
			}
		}
	}

	// Validate zone-map array lengths when any column is zoned.
	if ds.zoneCols < 0 {
		return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
	}
	if ds.zoneCols > 0 {
		needZones := uint64(leafCount) * uint64(ds.zoneCols)
		if uint64(len(ds.zoneFlags)) != needZones || uint64(len(ds.zones)) != needZones*LeafZoneSize {
			return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
		}
	}

	dirTmp := slices.Grow(scratch.dirTmp[:0], colCount*vcs1DirLen)[:0]
	bodyTmp := scratch.bodyTmp[:0]
	samples := scratch.samples[:0]

	for c := range colCount {
		vcsKind, ok := vpk1ToVCS1Kind(ds.colKinds[c])
		if !ok {
			return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
		}
		colOff := uint32(len(bodyTmp))
		var (
			flags        uint8
			nonNullCount uint64
			nullCount    uint64
			minVal       uint64
			maxVal       uint64
			ndv          uint64
			avgWidth     uint32
			bucketCount  uint8
			hist         [VCS1MaxBuckets]VCS1Bucket
		)

		if leafCount == 0 || ds.totalRows == 0 {
			// Empty dataset: valid zero-row column entry.
			flags = VCS1FlagExactNDV
		} else if c == 0 && vcsKind == VCS1KindInt64 {
			// Column 0 is strictly ascending non-null VPK1Int64 primary key.
			nonNullCount = ds.totalRows
			nullCount = 0
			minVal = VCS1OrderKeyInt64(ds.dir[0].minPK)
			maxVal = VCS1OrderKeyInt64(ds.dir[leafCount-1].maxPK)
			ndv = ds.totalRows
			avgWidth = 8
			flags = VCS1FlagHasMinMax | VCS1FlagExactNDV
			samples = slices.Grow(samples[:0], leafCount)[:leafCount]
			for l := range leafCount {
				rc := uint64(ds.dir[l].rowCount)
				samples[l] = vcs1LeafSample{
					upper:    VCS1OrderKeyInt64(ds.dir[l].maxPK),
					count:    rc,
					distinct: rc,
				}
			}
			bucketCount = buildQuantileBuckets(&hist, samples, nonNullCount, true)
			if bucketCount > 0 {
				flags |= VCS1FlagHasHist
			}
		} else if zi := ds.colZoneIdx[c]; zi >= 0 {
			if zi >= ds.zoneCols {
				return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
			}
			isString := vcsKind == VCS1KindString
			zKind := LeafZoneInt
			if isString {
				zKind = LeafZoneBytes
			} else {
				avgWidth = 8
			}
			hasMinMax := false
			allDisjoint := true
			sorted := true
			var prevUpper uint64
			var prevMaxKey uint64
			var unionBloom uint64
			var maxLeafNDV uint64
			var sumLeafNDV uint64

			samples = samples[:0]
			baseIdx := zi
			zoneStride := ds.zoneCols
			for l := range leafCount {
				rc := uint64(ds.dir[l].rowCount)
				zOff := baseIdx * LeafZoneSize
				z, ok := DecodeLeafZone(ds.zones[zOff:zOff+LeafZoneSize], zKind, ds.zoneFlags[baseIdx])
				baseIdx += zoneStride
				if !ok {
					return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
				}

				zAllNull := z.Flags&LeafZoneFlagAllNull != 0
				zHasNull := z.Flags&LeafZoneFlagHasNull != 0
				if useVSK {
					vAllNull := vsk.AllNull(l, c)
					vHasNull := vsk.MayHaveNull(l, c)
					vNDV := uint64(vsk.DistinctCount(l, c))
					if zAllNull && vNDV > 0 {
						return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
					}
					zAllNull = zAllNull || vAllNull
					zHasNull = zHasNull || vHasNull
					if vNDV > maxLeafNDV {
						maxLeafNDV = vNDV
					}
					if ^uint64(0)-sumLeafNDV < vNDV {
						sumLeafNDV = math.MaxUint64
					} else {
						sumLeafNDV += vNDV
					}
				}
				if zAllNull {
					nullCount += rc
					continue
				}

				// Non-all-null leaf: when footer reports presence of NULLs, reserve
				// 1 row as null lower bound while keeping nonNull + null == totalRows.
				leafNonNull := rc
				if zHasNull && rc > 1 {
					nullCount++
					leafNonNull = rc - 1
				}
				nonNullCount += leafNonNull

				var lMin, lMax uint64
				if isString {
					lMin, lMax = z.Min8, z.Max8
				} else {
					lMin, lMax = VCS1OrderKeyInt64(z.Min), VCS1OrderKeyInt64(z.Max)
				}
				if lMin > lMax {
					return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
				}
				if !hasMinMax {
					minVal, maxVal = lMin, lMax
					prevMaxKey = lMax
					hasMinMax = true
				} else {
					if lMin < minVal {
						minVal = lMin
					}
					if lMax > maxVal {
						maxVal = lMax
					}
					if lMin <= prevMaxKey {
						allDisjoint = false
					}
					if lMax > prevMaxKey {
						prevMaxKey = lMax
					}
				}
				if z.Flags&LeafZoneFlagHasBloom != 0 {
					unionBloom |= z.Bloom
				}

				var leafDist uint64
				if useVSK {
					leafDist = uint64(vsk.DistinctCount(l, c))
					if leafDist == 0 {
						leafDist = 1
					}
				} else if z.Flags&LeafZoneFlagConstant != 0 || lMin == lMax {
					leafDist = 1
				} else if z.Flags&LeafZoneFlagHasBloom != 0 {
					leafDist = estimateBloomDistinct(z.Bloom)
				} else {
					leafDist = leafNonNull
				}
				if leafDist > leafNonNull {
					leafDist = leafNonNull
				}
				if len(samples) > 0 && lMax < prevUpper {
					sorted = false
				}
				prevUpper = lMax
				samples = append(samples, vcs1LeafSample{
					upper:    lMax,
					count:    leafNonNull,
					distinct: leafDist,
				})
			}

			if hasMinMax {
				flags |= VCS1FlagHasMinMax
				if minVal == maxVal && !isString {
					ndv = 1
					flags |= VCS1FlagExactNDV
				} else if useVSK {
					if allDisjoint {
						ndv = min(nonNullCount, sumLeafNDV)
						flags |= VCS1FlagExactNDV
					} else {
						// Sound interval [maxLeafNDV, min(nonNullCount, sumLeafNDV)]:
						// use geometric midpoint when disjointness isn't proven.
						upper := min(nonNullCount, sumLeafNDV)
						if maxLeafNDV >= upper {
							ndv = upper
						} else {
							ndv = max(1, min(upper, uint64(math.Sqrt(float64(maxLeafNDV)*float64(upper)))))
						}
					}
				} else if unionBloom != 0 {
					ndv = min(nonNullCount, max(estimateBloomDistinct(unionBloom), uint64(len(samples))))
				} else {
					ndv = nonNullCount
				}
				bucketCount = buildQuantileBuckets(&hist, samples, nonNullCount, sorted)
				if bucketCount > 0 {
					flags |= VCS1FlagHasHist
				}
			} else {
				// Every leaf was all-null.
				ndv = 0
				flags |= VCS1FlagExactNDV
			}
		} else {
			// Unzoned column (e.g., float64/bool or zone disabled): merge exact row/null
			// counts and VSK1 NDV when available.
			if useVSK {
				var maxLeafNDV, sumLeafNDV uint64
				for l := range leafCount {
					rc := uint64(ds.dir[l].rowCount)
					if vsk.AllNull(l, c) {
						nullCount += rc
						continue
					}
					leafNonNull := rc
					if vsk.MayHaveNull(l, c) && rc > 1 {
						nullCount++
						leafNonNull = rc - 1
					}
					nonNullCount += leafNonNull
					vNDV := uint64(vsk.DistinctCount(l, c))
					if vNDV > maxLeafNDV {
						maxLeafNDV = vNDV
					}
					if ^uint64(0)-sumLeafNDV < vNDV {
						sumLeafNDV = math.MaxUint64
					} else {
						sumLeafNDV += vNDV
					}
				}
				ndv = min(nonNullCount, max(maxLeafNDV, sumLeafNDV))
			} else {
				nonNullCount = ds.totalRows
				ndv = ds.totalRows
			}
			if vcsKind == VCS1KindFloat64 {
				avgWidth = 8
			} else if vcsKind == VCS1KindBool {
				avgWidth = 1
			}
		}

		// Encode 48-byte column header + quantile histogram buckets.
		var chdr [vcs1ColHdrLen]byte
		binary.LittleEndian.PutUint64(chdr[0:8], nonNullCount)
		binary.LittleEndian.PutUint64(chdr[8:16], nullCount)
		binary.LittleEndian.PutUint64(chdr[16:24], ndv)
		binary.LittleEndian.PutUint64(chdr[24:32], minVal)
		binary.LittleEndian.PutUint64(chdr[32:40], maxVal)
		binary.LittleEndian.PutUint32(chdr[40:44], avgWidth)
		binary.LittleEndian.PutUint16(chdr[44:46], 0) // mcvCount
		bodyTmp = append(bodyTmp, chdr[:]...)

		var bbuf [vcs1BucketLen]byte
		for bi := range int(bucketCount) {
			binary.LittleEndian.PutUint64(bbuf[0:8], hist[bi].Upper)
			binary.LittleEndian.PutUint32(bbuf[8:12], hist[bi].Count)
			binary.LittleEndian.PutUint32(bbuf[12:16], hist[bi].Distinct)
			bodyTmp = append(bodyTmp, bbuf[:]...)
		}
		colLen := uint32(len(bodyTmp)) - colOff

		var dent [vcs1DirLen]byte
		binary.LittleEndian.PutUint32(dent[0:4], uint32(c))
		binary.LittleEndian.PutUint32(dent[4:8], colOff)
		binary.LittleEndian.PutUint32(dent[8:12], colLen)
		dent[12] = byte(vcsKind)
		dent[13] = flags
		dent[14] = bucketCount
		dirTmp = append(dirTmp, dent[:]...)
	}

	scratch.dirTmp = dirTmp
	scratch.bodyTmp = bodyTmp
	scratch.samples = samples

	payloadLen := uint64(len(bodyTmp))
	total := uint64(vcs1HdrLen) + uint64(len(dirTmp)) + payloadLen + uint64(vcs1CRCLen)
	if total > uint64(vcs1MaxFileLen) {
		return VCS1FooterMergeResult{}, ErrVCS1FooterMismatch
	}

	start := len(dst)
	dst = slices.Grow(dst, int(total))
	var hdr [vcs1HdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vcs1Magic0, vcs1Magic1, vcs1Magic2, vcs1Magic3
	hdr[4] = vcs1Ver
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(colCount))
	binary.LittleEndian.PutUint64(hdr[8:16], ds.totalRows)
	binary.LittleEndian.PutUint16(hdr[16:18], 0) // corrCount
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(payloadLen))
	binary.LittleEndian.PutUint64(hdr[24:32], generation)
	dst = append(dst, hdr[:]...)
	dst = append(dst, dirTmp...)
	dst = append(dst, bodyTmp...)

	crc := PageChecksum(dst[start:])
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	raw := dst[start:]

	var view VCS1StatsView
	if err := OpenVCS1Into(raw, &view); err != nil {
		return VCS1FooterMergeResult{}, err
	}
	return VCS1FooterMergeResult{
		Raw:           raw,
		View:          view,
		LeavesMerged:  leafCount,
		ColsMerged:    colCount,
		DataBytesRead: 0,
		UsedVSK1:      useVSK,
	}, nil
}

// buildQuantileBuckets merges leaf-boundary summaries into up to VCS1MaxBuckets
// equi-depth buckets satisfying VCS1's strict monotonic upper-bound, non-zero
// count/distinct, and exact sum(count) == totalNonNull invariants.
func buildQuantileBuckets(
	hist *[VCS1MaxBuckets]VCS1Bucket,
	samples []vcs1LeafSample,
	totalNonNull uint64,
	sorted bool,
) uint8 {
	m := len(samples)
	if m == 0 || totalNonNull == 0 {
		return 0
	}
	if !sorted && m > 1 {
		slices.SortFunc(samples, func(a, b vcs1LeafSample) int {
			if a.upper < b.upper {
				return -1
			}
			if a.upper > b.upper {
				return 1
			}
			return 0
		})
	}
	nb := min(m, VCS1MaxBuckets)
	// Fast path when every sample maps to its own bucket.
	if m <= VCS1MaxBuckets {
		out := 0
		for i := range m {
			cnt := samples[i].count
			if cnt == 0 {
				continue
			}
			dist := samples[i].distinct
			if dist == 0 {
				dist = 1
			}
			if dist > cnt {
				dist = cnt
			}
			if cnt > math.MaxUint32 {
				cnt = math.MaxUint32
			}
			if dist > math.MaxUint32 {
				dist = math.MaxUint32
			}
			hist[out] = VCS1Bucket{
				Upper:    samples[i].upper,
				Count:    uint32(cnt),
				Distinct: uint32(dist),
			}
			out++
		}
		return uint8(out)
	}

	// Equi-depth merge across m sorted leaf boundaries into <= nb buckets.
	var (
		out      int
		cumCount uint64
		curCount uint64
		curDist  uint64
		curUpper uint64
		nextCut  = totalNonNull / uint64(nb)
	)
	if nextCut == 0 {
		nextCut = 1
	}
	flush := func() {
		if curCount == 0 {
			return
		}
		if curDist == 0 {
			curDist = 1
		}
		if curDist > curCount {
			curDist = curCount
		}
		hist[out] = VCS1Bucket{
			Upper:    curUpper,
			Count:    uint32(curCount),
			Distinct: uint32(curDist),
		}
		out++
		curCount = 0
		curDist = 0
	}
	for i := range m {
		s := samples[i]
		if s.count == 0 {
			continue
		}
		// Prevent uint32 bucket overflow on ultra-skewed datasets.
		if curCount > 0 && curCount+s.count > math.MaxUint32 {
			flush()
		}
		curCount += s.count
		curDist += s.distinct
		curUpper = s.upper
		cumCount += s.count
		remBuckets := nb - out - 1
		if remBuckets > 0 && cumCount >= nextCut && m-1-i >= remBuckets {
			flush()
			remRows := totalNonNull - cumCount
			nextCut = cumCount + max(1, remRows/uint64(remBuckets))
		}
	}
	flush()
	return uint8(out)
}

// estimateBloomDistinct computes the classic occupancy estimate for a 64-bit
// 2-hash LeafZone Bloom filter.
func estimateBloomDistinct(bloom uint64) uint64 {
	setBits := bits.OnesCount64(bloom)
	if setBits == 0 {
		return 0
	}
	if setBits >= 64 {
		return 64
	}
	// k = 2 hashes over m = 64 bits: n ~ -(m/k) * ln(1 - setBits/m).
	est := -32.0 * math.Log(1.0-float64(setBits)/64.0)
	if est < 1 {
		return 1
	}
	return uint64(math.Round(est))
}

func vpk1ToVCS1Kind(k VPK1ColKind) (VCS1Kind, bool) {
	switch k {
	case VPK1Int64:
		return VCS1KindInt64, true
	case VPK1Float64:
		return VCS1KindFloat64, true
	case VPK1String:
		return VCS1KindString, true
	case VPK1Bool:
		return VCS1KindBool, true
	default:
		return 0, false
	}
}
