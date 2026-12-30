package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"sync"
	"weak"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// PointFieldKind identifies a scalar value decoded directly from a compact
// primary leaf stream without rendering the document to JSON.
type PointFieldKind = storeio.CompactPointKind

const (
	PointFieldMissing = storeio.CompactPointMissing
	PointFieldNull    = storeio.CompactPointNull
	PointFieldBool    = storeio.CompactPointBool
	PointFieldInt64   = storeio.CompactPointInt64
	PointFieldString  = storeio.CompactPointString
	PointFieldRaw     = storeio.CompactPointRaw
)

// PointFieldValue holds one projected scalar value owned by PointFieldScratch.
type PointFieldValue = storeio.CompactPointValue

// PointFieldScratch caches template metadata and owns reusable decode storage
// across repeated ProjectPointFields calls.
type PointFieldScratch = storeio.CompactPointScratch

// PointStatus classifies the authoritative outcome of a fast-path point lookup.
type PointStatus uint8

const (
	PointHit PointStatus = iota
	PointAbsent
	PointUnsupported
	PointError
)

// ProjectPointFields looks up keyBytes and decodes ONLY whereKey and projKeys
// directly from the compact primary leaf's column streams without rendering
// untouched columns to JSON. Returns supported=false on any condition that
// requires the full AppendRaw path (dirty overlay, overflow, columnar leaf,
// multi-shape/union leaf, or router transition).
func (c *Table) ProjectPointFields(
	keyBytes []byte,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
) (whereVal PointFieldValue, found, supported bool, err error) {
	whereVal, status, err := c.ProjectPointFieldsStatus(keyBytes, whereKey, projKeys, dst, sc)
	switch status {
	case PointHit:
		return whereVal, true, true, nil
	case PointAbsent:
		return PointFieldValue{}, false, true, nil
	case PointError:
		return PointFieldValue{}, false, false, err
	default:
		return PointFieldValue{}, false, false, nil
	}
}

// ProjectPointFieldsStatus is ProjectPointFields returning an explicit
// four-state PointStatus so callers can short-circuit authoritative misses
// without re-probing storage.
func (c *Table) ProjectPointFieldsStatus(
	keyBytes []byte,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
) (whereVal PointFieldValue, status PointStatus, err error) {
	if c == nil {
		return PointFieldValue{}, PointError, ErrClosed
	}
	if len(keyBytes) == 0 || len(keyBytes) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return PointFieldValue{}, PointAbsent, nil
	}
	var state *fileStoreState
	var generation uint64
	var exit func()
	if !c.packedLogicalCutEnabled() {
		s, epoch, ok := c.enterPhysicalReadEpoch()
		if !ok {
			return PointFieldValue{}, PointUnsupported, nil
		}
		state, generation, exit = s, s.root.Generation, epoch.Exit
	} else {
		v, epoch, ok := c.enterPackedReadEpoch()
		if !ok {
			return PointFieldValue{}, PointUnsupported, nil
		}
		state, generation, exit = v.state, v.generation, epoch.Exit
	}
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		exit()
		return PointFieldValue{}, PointAbsent, nil
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != generation {
		exit()
		return PointFieldValue{}, PointUnsupported, nil
	}
	route, ok := router.Route(keyBytes)
	if !ok {
		exit()
		return PointFieldValue{}, PointError, fmt.Errorf(
			"%w: resident primary route",
			storeio.ErrSegmentedTabletRouterCorrupt,
		)
	}
	if router.Generation() != generation || route.Ref.Generation > generation {
		exit()
		return PointFieldValue{}, PointUnsupported, nil
	}
	overlay := c.overlayAt(state.root.Generation)
	if overlay != nil && overlay.count.Load() != 0 && overlay.directoryReady.Load() {
		var (
			value       []byte
			disposition primaryUnifiedOverlayDisposition
			recGen      uint64
			keyOff      uint32
			valOff      uint32
			stampFolds  uint64
			head        uint32
			stampable   bool
			handled     bool
		)
		if v, d, _, _, rg, ko, vo, idx1, sf, hit := overlay.probeDirectSlot(
			uint32(route.Bucket), route.Hash, keyBytes, generation,
		); hit {
			if whereVal, found, ok := overlay.lookupScalarDeltaFastWithHead(
				idx1, route.Bucket, route.Hash, keyBytes, generation, whereKey, projKeys, dst, sc,
				true, sf, ko,
			); ok {
				exit()
				if found {
					return whereVal, PointHit, nil
				}
				return PointFieldValue{}, PointAbsent, nil
			}
			value, disposition, recGen, keyOff, valOff, stampFolds, head, stampable, handled = v, d, rg, ko, vo, sf, idx1, true, true
		} else if h := overlay.heads[route.Hash&(primaryUnifiedOverlayTable-1)].Load(); h != 0 {
			if whereVal, found, ok := overlay.lookupScalarDeltaFastWithHead(
				h, route.Bucket, route.Hash, keyBytes, generation, whereKey, projKeys, dst, sc,
				false, 0, 0,
			); ok {
				exit()
				if found {
					return whereVal, PointHit, nil
				}
				return PointFieldValue{}, PointAbsent, nil
			}
			value, disposition, _, recGen, keyOff, valOff, stampFolds, stampable = overlay.lookupChainWithMetaHead(
				h, route.Bucket, route.Hash, keyBytes, generation,
			)
			head = h
			handled = true
		}
		if handled {
			if disposition == primaryUnifiedOverlayDeleted {
				exit()
				return PointFieldValue{}, PointAbsent, nil
			} else if disposition == primaryUnifiedOverlayValue {
				if c.options.OpaqueValues || sc == nil || len(projKeys) > len(dst) || len(projKeys) > maxOverlayPointCols {
					exit()
					return PointFieldValue{}, PointUnsupported, nil
				}
				whereVal, whereFound, rawSpans, projOK := projectOverlayPointFieldsWithSpans(
					value, valOff, whereKey, projKeys, dst, sc,
				)
				if projOK && stampable && recGen != 0 && len(projKeys) <= primaryUnifiedOverlayScalarMaxProj {
					overlay.tryStampScalarDelta(
						route.Bucket, route.Hash, keyBytes, recGen, head, keyOff, stampFolds,
						whereKey, whereVal, whereFound, projKeys, dst, rawSpans,
					)
				}
				exit()
				if !projOK {
					return PointFieldValue{}, PointUnsupported, nil
				}
				if !whereFound {
					return PointFieldValue{}, PointAbsent, nil
				}
				return whereVal, PointHit, nil
			}
		}
	}
	leafLease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		exit()
		return PointFieldValue{}, PointUnsupported, nil
	}
	if storeio.PrimaryLeafClassPayload(leafLease.Payload()) == storeio.CommonPrimaryLeafColumnar {
		leafLease.Release()
		exit()
		return PointFieldValue{}, PointUnsupported, nil
	}
	stripe, ok := leafLease.CompactPrimaryStripe(state.root.StoreID, route.Bucket)
	if !ok {
		leafLease.Release()
		exit()
		return PointFieldValue{}, PointError, fmt.Errorf(
			"%w: compact primary leaf",
			storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}
	rank, keyFound := stripe.FindKeyPointScratch(keyBytes, sc)
	if !keyFound {
		leafLease.Release()
		exit()
		return PointFieldValue{}, PointAbsent, nil
	}
	if _, overflow := stripe.OverflowRef(rank); overflow {
		leafLease.Release()
		exit()
		return PointFieldValue{}, PointUnsupported, nil
	}
	hdr := leafLease.Header()
	leafKey := storeio.CompactPointLeafKey{
		StoreID:    hdr.StoreID,
		Generation: hdr.Generation,
		LogicalID:  hdr.LogicalID,
		Bucket:     route.Bucket,
		Offset:     route.Ref.Offset,
		PageSize:   hdr.PageSize,
		PayloadLen: hdr.PayloadLength,
	}
	whereVal, whereFound, projOK := stripe.ProjectPointFieldsWithPage(rank, leafKey, whereKey, projKeys, dst, sc)
	leafLease.Release()
	exit()
	if !projOK {
		return PointFieldValue{}, PointUnsupported, nil
	}
	if !whereFound {
		return PointFieldValue{}, PointAbsent, nil
	}
	return whereVal, PointHit, nil
}

const maxOverlayPointCols = 64

type overlayPointScratchBuf struct {
	buf []byte
}

type overlayPointScratchCache struct {
	buffers sync.Map // weak.Pointer[PointFieldScratch] to *overlayPointScratchBuf
}

var overlayPointBuffers overlayPointScratchCache

func (cache *overlayPointScratchCache) buffer(sc *PointFieldScratch) *overlayPointScratchBuf {
	wp := weak.Make(sc)
	if v, ok := cache.buffers.Load(wp); ok {
		return v.(*overlayPointScratchBuf)
	}
	b := &overlayPointScratchBuf{}
	actual, loaded := cache.buffers.LoadOrStore(wp, b)
	if !loaded {
		runtime.AddCleanup(sc, func(k weak.Pointer[PointFieldScratch]) {
			cache.buffers.Delete(k)
		}, wp)
	}
	return actual.(*overlayPointScratchBuf)
}

func projectOverlayPointFieldsWithSpans(
	doc []byte,
	baseOff uint32,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
) (whereVal PointFieldValue, whereFound bool, rawSpans [4]uint64, supported bool) {
	if sc == nil || len(projKeys) > len(dst) || len(projKeys) > maxOverlayPointCols {
		return PointFieldValue{}, false, rawSpans, false
	}
	n := len(doc)
	if n < 2 || doc[0] != '{' || doc[n-1] != '}' {
		return PointFieldValue{}, false, rawSpans, false
	}
	needWhere := whereKey != ""
	whereFound = !needWhere
	nProj := len(projKeys)
	for j := 0; j < nProj; j++ {
		dst[j] = PointFieldValue{Kind: PointFieldMissing}
	}
	remaining := nProj
	if needWhere {
		remaining++
	}
	var matched uint64
	var whereMatched bool
	var whereSpanStart, whereSpanEnd uint32
	var whereNeedsCopy bool
	var projSpanStart, projSpanEnd [maxOverlayPointCols]uint32
	var projNeedsCopy uint64
	var totalCopyBytes int

	var prevKey []byte
	hasPrev := false
	strictlySorted := true
	keepRaw := sc.KeepRaw

	i := 1
	if i < n && doc[i] == '}' {
		if i+1 != n {
			return PointFieldValue{}, false, rawSpans, false
		}
		return PointFieldValue{}, whereFound, rawSpans, true
	}
	for {
		if i >= n || doc[i] != '"' {
			return PointFieldValue{}, false, rawSpans, false
		}
		kStart := i + 1
		kEnd, kOK := scanOverlayJSONKey(doc, i)
		if !kOK || kEnd >= n || doc[kEnd] != ':' {
			return PointFieldValue{}, false, rawSpans, false
		}
		key := doc[kStart : kEnd-1]
		if hasPrev {
			cmp := bytes.Compare(prevKey, key)
			if cmp > 0 {
				strictlySorted = false
			} else if cmp == 0 && strictlySorted {
				// Duplicate key in canonical sorted object: defer to full decoder.
				return PointFieldValue{}, false, rawSpans, false
			}
		}
		prevKey = key
		hasPrev = true

		vStart := kEnd + 1
		if vStart >= n {
			return PointFieldValue{}, false, rawSpans, false
		}

		// Match key against whereKey and projKeys when still searching.
		hitWhere := false
		var hitProj uint64
		if remaining > 0 || !strictlySorted {
			if needWhere && len(key) == len(whereKey) && (len(key) == 0 || key[0] == whereKey[0]) && string(key) == whereKey {
				if whereMatched {
					return PointFieldValue{}, false, rawSpans, false
				}
				hitWhere = true
			}
			for j := 0; j < nProj; j++ {
				pk := projKeys[j]
				if len(key) == len(pk) && (len(key) == 0 || key[0] == pk[0]) && string(key) == pk {
					bit := uint64(1) << uint(j)
					if matched&bit != 0 {
						return PointFieldValue{}, false, rawSpans, false
					}
					hitProj |= bit
				}
			}
		}

		var vEnd int
		if !hitWhere && hitProj == 0 {
			var skipOK bool
			vEnd, skipOK = skipOverlayJSONValue(doc, vStart)
			if !skipOK {
				return PointFieldValue{}, false, rawSpans, false
			}
		} else {
			val, rawStart, rawEnd, nextPos, needsCopy, decOK := decodeOverlayJSONScalar(doc, vStart, keepRaw)
			if !decOK {
				return PointFieldValue{}, false, rawSpans, false
			}
			vEnd = nextPos
			if hitWhere {
				whereVal = val
				whereMatched = true
				whereFound = true
				remaining--
				if needsCopy {
					whereSpanStart = uint32(rawStart)
					whereSpanEnd = uint32(rawEnd)
					whereNeedsCopy = true
					totalCopyBytes += rawEnd - rawStart
					rawSpans[0] = uint64(baseOff+uint32(rawStart)) | uint64(baseOff+uint32(rawEnd))<<32
				}
			}
			if hitProj != 0 {
				for mask := hitProj; mask != 0; {
					j := bits.TrailingZeros64(mask)
					bit := uint64(1) << uint(j)
					mask &^= bit
					dst[j] = val
					matched |= bit
					remaining--
					if needsCopy {
						projSpanStart[j] = uint32(rawStart)
						projSpanEnd[j] = uint32(rawEnd)
						projNeedsCopy |= bit
						totalCopyBytes += rawEnd - rawStart
						if j < primaryUnifiedOverlayScalarMaxProj {
							rawSpans[j+1] = uint64(baseOff+uint32(rawStart)) | uint64(baseOff+uint32(rawEnd))<<32
						}
					}
				}
			}
		}

		i = vEnd
		if i >= n {
			return PointFieldValue{}, false, rawSpans, false
		}
		if doc[i] == ',' {
			i++
			continue
		}
		if doc[i] == '}' {
			i++
			break
		}
		return PointFieldValue{}, false, rawSpans, false
	}
	if i != n {
		return PointFieldValue{}, false, rawSpans, false
	}
	if !whereFound {
		return PointFieldValue{}, false, rawSpans, true
	}
	if totalCopyBytes == 0 {
		return whereVal, true, rawSpans, true
	}
	// Materialize all String/Raw slices into a single per-scratch buffer before
	// leaving the read epoch so callers never alias overlay.arena.
	sb := overlayPointBuffers.buffer(sc)
	if cap(sb.buf) < totalCopyBytes {
		sb.buf = make([]byte, totalCopyBytes)
	} else {
		sb.buf = sb.buf[:totalCopyBytes]
	}
	off := 0
	if whereNeedsCopy {
		src := doc[whereSpanStart:whereSpanEnd]
		copied := sb.buf[off : off+len(src)]
		copy(copied, src)
		off += len(src)
		if whereVal.Kind == PointFieldString {
			whereVal.Text = copied[1 : len(copied)-1]
		}
		whereVal.Raw = copied
	}
	for mask := projNeedsCopy; mask != 0; {
		j := bits.TrailingZeros64(mask)
		mask &^= uint64(1) << uint(j)
		src := doc[projSpanStart[j]:projSpanEnd[j]]
		copied := sb.buf[off : off+len(src)]
		copy(copied, src)
		off += len(src)
		if dst[j].Kind == PointFieldString {
			dst[j].Text = copied[1 : len(copied)-1]
		}
		dst[j].Raw = copied
	}
	return whereVal, true, rawSpans, true
}

// scanOverlayJSONKey scans a quoted JSON object key rejecting escapes and
// control bytes. Returns the index immediately after the closing '"'.
func scanOverlayJSONKey(src []byte, pos int) (end int, ok bool) {
	i := pos + 1
	for i < len(src) {
		b := src[i]
		if b == '"' {
			return i + 1, true
		}
		if b == '\\' || b < 0x20 {
			return 0, false
		}
		i++
	}
	return 0, false
}

// decodeOverlayJSONScalar parses one JSON value at pos matching
// storeio.parseCompactPointRaw / parseCompactPointScalar semantics.
func decodeOverlayJSONScalar(src []byte, pos int, keepRaw bool) (val PointFieldValue, rawStart, rawEnd, nextPos int, needsCopy, ok bool) {
	n := len(src)
	if pos >= n {
		return PointFieldValue{}, 0, 0, 0, false, false
	}
	switch src[pos] {
	case '"':
		i := pos + 1
		escaped := false
		for i < n {
			b := src[i]
			if b == '"' {
				end := i + 1
				if escaped {
					if !keepRaw {
						return PointFieldValue{}, 0, 0, 0, false, false
					}
					return PointFieldValue{Kind: PointFieldRaw}, pos, end, end, true, true
				}
				return PointFieldValue{Kind: PointFieldString}, pos, end, end, true, true
			}
			if b == '\\' {
				if !keepRaw || i+1 >= n {
					return PointFieldValue{}, 0, 0, 0, false, false
				}
				escaped = true
				i += 2
				continue
			}
			if b < 0x20 {
				return PointFieldValue{}, 0, 0, 0, false, false
			}
			i++
		}
		return PointFieldValue{}, 0, 0, 0, false, false
	case 't':
		if pos+4 <= n && src[pos+1] == 'r' && src[pos+2] == 'u' && src[pos+3] == 'e' {
			return PointFieldValue{Kind: PointFieldBool, BoolVal: true}, 0, 0, pos + 4, false, true
		}
		return PointFieldValue{}, 0, 0, 0, false, false
	case 'f':
		if pos+5 <= n && src[pos+1] == 'a' && src[pos+2] == 'l' && src[pos+3] == 's' && src[pos+4] == 'e' {
			return PointFieldValue{Kind: PointFieldBool, BoolVal: false}, 0, 0, pos + 5, false, true
		}
		return PointFieldValue{}, 0, 0, 0, false, false
	case 'n':
		if pos+4 <= n && src[pos+1] == 'u' && src[pos+2] == 'l' && src[pos+3] == 'l' {
			return PointFieldValue{Kind: PointFieldNull}, 0, 0, pos + 4, false, true
		}
		return PointFieldValue{}, 0, 0, 0, false, false
	case '{', '[':
		if !keepRaw {
			return PointFieldValue{}, 0, 0, 0, false, false
		}
		end, skipOK := skipOverlayJSONValue(src, pos)
		if !skipOK {
			return PointFieldValue{}, 0, 0, 0, false, false
		}
		return PointFieldValue{Kind: PointFieldRaw}, pos, end, end, true, true
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		i := pos
		neg := false
		if src[i] == '-' {
			neg = true
			i++
		}
		if i >= n {
			return PointFieldValue{}, 0, 0, 0, false, false
		}
		digitsStart := i
		var mag uint64
		const (
			maxNeg      = uint64(1) << 63
			maxNegDiv10 = maxNeg / 10
			maxNegMod10 = maxNeg % 10
		)
		overflow := false
		for i < n {
			c := src[i]
			if c < '0' || c > '9' {
				break
			}
			d := uint64(c - '0')
			if !overflow {
				if mag > maxNegDiv10 || (mag == maxNegDiv10 && d > maxNegMod10) {
					overflow = true
				} else {
					mag = mag*10 + d
				}
			}
			i++
		}
		if i == digitsStart {
			return PointFieldValue{}, 0, 0, 0, false, false
		}
		leadingZero := i-digitsStart > 1 && src[digitsStart] == '0'
		isFloat := i < n && (src[i] == '.' || src[i] == 'e' || src[i] == 'E')
		if isFloat || leadingZero || overflow || (neg && mag == 0) || (!neg && mag > math.MaxInt64) {
			if !keepRaw {
				return PointFieldValue{}, 0, 0, 0, false, false
			}
			end, numOK := validateASCIINumber(src, pos)
			if !numOK {
				return PointFieldValue{}, 0, 0, 0, false, false
			}
			return PointFieldValue{Kind: PointFieldRaw}, pos, end, end, true, true
		}
		var v int64
		if neg {
			if mag == maxNeg {
				v = math.MinInt64
			} else {
				v = -int64(mag)
			}
		} else {
			v = int64(mag)
		}
		return PointFieldValue{Kind: PointFieldInt64, IntVal: v}, 0, 0, i, false, true
	default:
		return PointFieldValue{}, 0, 0, 0, false, false
	}
}

// skipOverlayJSONValue skips any compact JSON value starting at pos without
// allocating or parsing numeric values. Uses 8-byte SWAR scanning for strings
// and inline digit skipping for integer numbers.
func skipOverlayJSONValue(src []byte, pos int) (end int, ok bool) {
	n := len(src)
	if pos >= n {
		return 0, false
	}
	switch src[pos] {
	case '"':
		i := pos + 1
		for i+8 <= n {
			w := binary.LittleEndian.Uint64(src[i:])
			// Fast-reject control bytes (< 0x20), '"' (0x22), or '\\' (0x5c).
			hasCtrl := ((w - 0x2020202020202020) & ^w & 0x8080808080808080)
			xq := w ^ 0x2222222222222222
			hasQ := (xq - 0x0101010101010101) & ^xq & 0x8080808080808080
			xb := w ^ 0x5c5c5c5c5c5c5c5c
			hasB := (xb - 0x0101010101010101) & ^xb & 0x8080808080808080
			if (hasCtrl | hasQ | hasB) != 0 {
				break
			}
			i += 8
		}
		for i < n {
			b := src[i]
			if b == '"' {
				return i + 1, true
			}
			if b == '\\' {
				if i+1 >= n {
					return 0, false
				}
				i += 2
				continue
			}
			if b < 0x20 {
				return 0, false
			}
			i++
		}
		return 0, false
	case 't':
		if pos+4 <= n && src[pos+1] == 'r' && src[pos+2] == 'u' && src[pos+3] == 'e' {
			return pos + 4, true
		}
		return 0, false
	case 'f':
		if pos+5 <= n && src[pos+1] == 'a' && src[pos+2] == 'l' && src[pos+3] == 's' && src[pos+4] == 'e' {
			return pos + 5, true
		}
		return 0, false
	case 'n':
		if pos+4 <= n && src[pos+1] == 'u' && src[pos+2] == 'l' && src[pos+3] == 'l' {
			return pos + 4, true
		}
		return 0, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		i := pos
		if src[i] == '-' {
			i++
			if i >= n {
				return 0, false
			}
		}
		if src[i] == '0' {
			i++
		} else if src[i] >= '1' && src[i] <= '9' {
			i++
			for i < n && src[i] >= '0' && src[i] <= '9' {
				i++
			}
		} else {
			return 0, false
		}
		if i < n && (src[i] == '.' || src[i] == 'e' || src[i] == 'E') {
			return validateASCIINumber(src, pos)
		}
		return i, true
	case '{', '[':
		depth := 1
		i := pos + 1
		for i < n {
			switch src[i] {
			case '"':
				i++
				for i < n {
					b := src[i]
					if b == '"' {
						i++
						break
					}
					if b == '\\' {
						if i+1 >= n {
							return 0, false
						}
						i += 2
						continue
					}
					if b < 0x20 {
						return 0, false
					}
					i++
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			}
			i++
		}
		return 0, false
	default:
		return 0, false
	}
}
