package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	analyzeExactScanRowCap      = 8192
	analyzeSampleRowCap         = 2048
	analyzeDistinctSketchCap    = 4096
	analyzeAggColChunk          = 64
	analyzeMaxDiscoveredColumns = 128
	analyzeMaxScalarBytes       = 1024
	analyzeMaxTrackedValues     = 4096
)

// analyzeDistinctSketch retains the smallest distinct hashes for a KMV estimate.
type analyzeDistinctSketch struct {
	hashes   []uint64
	capacity int
	full     bool
}

func newAnalyzeDistinctSketch(capacity int) analyzeDistinctSketch {
	if capacity < 16 {
		capacity = analyzeDistinctSketchCap
	}
	return analyzeDistinctSketch{capacity: capacity}
}

func (s *analyzeDistinctSketch) add(h uint64) {
	if s.capacity == 0 {
		s.capacity = analyzeDistinctSketchCap
	}
	if len(s.hashes) == s.capacity && h >= s.hashes[len(s.hashes)-1] {
		s.full = s.full || h > s.hashes[len(s.hashes)-1]
		return
	}
	i, exists := slices.BinarySearch(s.hashes, h)
	if exists {
		return
	}
	if len(s.hashes) == s.capacity {
		s.full = true
		if i == len(s.hashes) {
			return
		}
		s.hashes = s.hashes[:len(s.hashes)-1]
	}
	s.hashes = append(s.hashes, 0)
	copy(s.hashes[i+1:], s.hashes[i:])
	s.hashes[i] = h
}

func (s *analyzeDistinctSketch) merge(other analyzeDistinctSketch) {
	if len(other.hashes) == 0 && !other.full {
		return
	}
	if s.capacity == 0 {
		s.capacity = max(other.capacity, analyzeDistinctSketchCap)
	}
	out := make([]uint64, 0, min(s.capacity, len(s.hashes)+len(other.hashes)))
	i, j := 0, 0
	full := s.full || other.full
	for i < len(s.hashes) || j < len(other.hashes) {
		var h uint64
		switch {
		case j == len(other.hashes) || (i < len(s.hashes) && s.hashes[i] < other.hashes[j]):
			h = s.hashes[i]
			i++
		case i == len(s.hashes) || other.hashes[j] < s.hashes[i]:
			h = other.hashes[j]
			j++
		default:
			h = s.hashes[i]
			i++
			j++
		}
		if len(out) == s.capacity {
			full = true
			break
		}
		out = append(out, h)
	}
	s.hashes, s.full = out, full
}

func (s analyzeDistinctSketch) estimate(maxRows float64) Estimate {
	if maxRows <= 0 {
		return queryplanner.ExactEstimate(0)
	}
	if !s.full {
		v := min(maxRows, float64(len(s.hashes)))
		return queryplanner.ExactEstimate(v)
	}
	k := float64(len(s.hashes))
	threshold := (float64(s.hashes[len(s.hashes)-1]) + 1) / math.Exp2(64)
	value := min(maxRows, max(k, (k-1)/threshold))
	relative := 3 / math.Sqrt(max(1, k-2))
	return Estimate{
		Value:      value,
		Lower:      max(k, value/(1+relative)),
		Upper:      min(maxRows, value/max(0.01, 1-relative)),
		Confidence: 0.99,
	}
}

type shardColumnAnalysis struct {
	name           string
	hasExactAgg    bool
	exactNonNull   uint64
	scannedNulls   uint64
	scannedNonNull uint64
	valueBytes     uint64
	sketch         analyzeDistinctSketch
	hasMin         bool
	minVal         []byte
	hasMax         bool
	maxVal         []byte
	valueCounts    bytemap.Table[uint64]
	valueMapCapped bool
}

func newShardColumnAnalysis(name string) *shardColumnAnalysis {
	return &shardColumnAnalysis{
		name:        strings.Clone(name),
		sketch:      newAnalyzeDistinctSketch(analyzeDistinctSketchCap),
		valueCounts: *bytemap.NewTable[uint64](32),
	}
}

func (c *shardColumnAnalysis) updateMinMaxBytes(canonical []byte) {
	view := byteview.String(canonical)
	if !c.hasMin {
		c.minVal, c.hasMin = append(c.minVal[:0], canonical...), true
	} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(view, byteview.String(c.minVal)); err == nil && cmp < 0 {
		c.minVal = append(c.minVal[:0], canonical...)
	}
	if !c.hasMax {
		c.maxVal, c.hasMax = append(c.maxVal[:0], canonical...), true
	} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(view, byteview.String(c.maxVal)); err == nil && cmp > 0 {
		c.maxVal = append(c.maxVal[:0], canonical...)
	}
}

func (c *shardColumnAnalysis) observeRawValue(raw []byte, kind byte, scratch []byte) []byte {
	if kind == '0' || len(raw) == 0 {
		c.scannedNulls++
		return scratch
	}
	c.scannedNonNull++
	if kind == '{' || kind == '[' {
		c.valueBytes += uint64(len(raw))
		c.sketch.add(xxhash.Sum64(raw))
		return scratch
	}
	canonicalBytes, err := queryplanner.AppendCanonicalScalarJSON(scratch[:0], raw)
	if err != nil {
		c.valueBytes += uint64(len(raw))
		c.sketch.add(xxhash.Sum64(raw))
		return scratch
	}
	c.valueBytes += uint64(len(canonicalBytes))
	c.sketch.add(xxhash.Sum64(canonicalBytes))
	if len(canonicalBytes) <= analyzeMaxScalarBytes {
		if ptr, exists := c.valueCounts.GetPtr(canonicalBytes); exists {
			*ptr++
		} else if !c.valueMapCapped {
			c.valueCounts.Put(canonicalBytes, 1)
			if c.valueCounts.Len() >= analyzeMaxTrackedValues {
				c.valueMapCapped = true
			}
			c.updateMinMaxBytes(canonicalBytes)
		} else {
			c.updateMinMaxBytes(canonicalBytes)
		}
	}
	return canonicalBytes
}

type shardTableAnalysis struct {
	partition       string
	exactRows       uint64
	scannedRows     uint64
	scannedDocBytes uint64
	census          bool
	colIdx          bytemap.Table[uint32]
	columns         []*shardColumnAnalysis
}

func (a *shardTableAnalysis) column(name string) *shardColumnAnalysis {
	if a == nil {
		return nil
	}
	idx, ok := a.colIdx.GetString(name)
	if !ok {
		return nil
	}
	return a.columns[idx]
}

func (a *shardTableAnalysis) setColumn(ca *shardColumnAnalysis) {
	if idx, ok := a.colIdx.GetString(ca.name); ok {
		a.columns[idx] = ca
		return
	}
	a.colIdx.PutString(ca.name, uint32(len(a.columns)))
	a.columns = append(a.columns, ca)
}

func (e *Executor) execAnalyzeShardSQL(
	ctx context.Context,
	snap *Snapshot,
	placement distribution.TablePlacement,
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	shardIdx int,
	readCut hlc.Timestamp,
	profile Profile,
	sqlText string,
	maxRows uint64,
	maxBytes uint64,
) (*shardservice.ShardResponse, error) {
	shard, ok := manifest.ShardMetadataAt(shardIdx)
	if !ok || shard.LeaderCount == 0 {
		return nil, ErrNoCatalog
	}
	endpoint, ok := manifest.ShardLeaderAt(shardIdx, 0)
	if !ok {
		return nil, ErrNoCatalog
	}
	addr, err := snap.Address(endpoint)
	if err != nil {
		return nil, err
	}
	target := distribution.Target{
		Shard:                shard.ID,
		AllocationGeneration: shard.AllocationGeneration,
		ManifestOrdinal:      shardIdx,
		Endpoint:             endpoint,
		OwnershipEpoch:       shard.Epoch,
		Role:                 distribution.RoleLeader,
	}
	bucketBits, scopes := wholeShardAccessScope(manifest, target, spec.EffectiveBucketBits())
	deadline := max(profile.PerShardDeadline, 15*time.Second)

	req := shardRequestPool.Get().(*shardservice.ShardRequest)
	*req = shardservice.ShardRequest{
		SQL:                  sqlText,
		Distribution:         placement.Distribution,
		Shard:                shard.ID,
		AllocationGeneration: shard.AllocationGeneration,
		RoutingVersion:       manifest.Version(),
		OwnershipEpoch:       shard.Epoch,
		ReadPolicy:           shardservice.ReadStrong,
		ReadCut:              readCut,
		ExecutionMode:        shardservice.ExecutionReadOnly,
		Deadline:             deadline,
		MaxRows:              maxRows,
		MaxResultBytes:       maxBytes,
		BucketBits:           bucketBits,
		AccessScopes:         scopes,
	}
	if auth, ok := serviceauthz.FromContext(ctx); ok {
		req.Authority = auth
	}
	sctx, cancel := tightenTimeout(ctx, deadline)
	resp, err := e.client.Do(sctx, addr, req)
	cancel()
	*req = shardservice.ShardRequest{}
	shardRequestPool.Put(req)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, ErrMalformedRequest
	}
	if resp.Kind == shardservice.ResponseError {
		return nil, shardError(resp)
	}
	e.observeShardTimestamp(resp.ObservedTimestamp())
	return resp, nil
}

func (e *Executor) analyzeShard(
	ctx context.Context,
	snap *Snapshot,
	placement distribution.TablePlacement,
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	shardIdx int,
	readCut hlc.Timestamp,
	profile Profile,
	table string,
	targetCols []string,
	explicitCols bool,
	hasDeclared bool,
) (*shardTableAnalysis, error) {
	shardMeta, ok := manifest.ShardMetadataAt(shardIdx)
	if !ok {
		return nil, ErrNoCatalog
	}
	result := &shardTableAnalysis{
		partition: string(shardMeta.ID),
		columns:   make([]*shardColumnAnalysis, 0, len(targetCols)),
	}
	result.colIdx.Reserve(len(targetCols))
	for _, col := range targetCols {
		result.setColumn(newShardColumnAnalysis(col))
	}

	quotedTable := quoteSQLIdentifier(table)
	maxBytes := uint64(shardservice.MaxReplicatedSQLResultBytes)

	// Pass 1: Exact per-shard row count, exact per-column non-null counts, and
	// exact per-column scalar min/max values in O(1) network rows.
	if len(targetCols) == 0 {
		resp, err := e.execAnalyzeShardSQL(
			ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
			"SELECT COUNT(*) FROM "+quotedTable, 1, maxBytes,
		)
		if err != nil {
			return nil, err
		}
		rows, err := parseAnalyzeUint64Cell(resp, 0, 0)
		if err != nil {
			return nil, err
		}
		result.exactRows = rows
	} else {
		for start := 0; start < len(targetCols); start += analyzeAggColChunk {
			end := min(start+analyzeAggColChunk, len(targetCols))
			chunk := targetCols[start:end]
			var sb strings.Builder
			sb.WriteString("SELECT ")
			includeTotal := start == 0
			if includeTotal {
				sb.WriteString("COUNT(*)")
			}
			for i, col := range chunk {
				if includeTotal || i > 0 {
					sb.WriteString(", ")
				}
				qcol := quoteSQLIdentifier(col)
				sb.WriteString("COUNT(")
				sb.WriteString(qcol)
				sb.WriteString("), MIN(")
				sb.WriteString(qcol)
				sb.WriteString("), MAX(")
				sb.WriteString(qcol)
				sb.WriteByte(')')
			}
			sb.WriteString(" FROM ")
			sb.WriteString(quotedTable)

			resp, err := e.execAnalyzeShardSQL(
				ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
				sb.String(), 1, maxBytes,
			)
			if err != nil {
				return nil, err
			}
			cellIdx := 0
			if includeTotal {
				rows, err := parseAnalyzeUint64Cell(resp, 0, 0)
				if err != nil {
					return nil, err
				}
				result.exactRows = rows
				cellIdx = 1
			}
			if resp.Rows.Len() > 0 {
				for i := range chunk {
					ca := result.columns[start+i]
					ca.hasExactAgg = true
					if cellIdx < resp.Rows.Columns() {
						if nn, err := parseAnalyzeUint64Cell(resp, 0, cellIdx); err == nil {
							ca.exactNonNull = nn
						}
					}
					if value, ok := documentAt(&resp.Rows, 0, cellIdx+1); ok {
						if canon, err := queryplanner.CanonicalScalarJSON(string(value)); err == nil && canon != "null" && len(canon) <= analyzeMaxScalarBytes {
							ca.minVal, ca.hasMin = append(ca.minVal[:0], canon...), true
						}
					}
					if value, ok := documentAt(&resp.Rows, 0, cellIdx+2); ok {
						if canon, err := queryplanner.CanonicalScalarJSON(string(value)); err == nil && canon != "null" && len(canon) <= analyzeMaxScalarBytes {
							ca.maxVal, ca.hasMax = append(ca.maxVal[:0], canon...), true
						}
					}
					cellIdx += 3
				}
			}
		}
	}

	if result.exactRows == 0 {
		result.census = true
		return result, nil
	}

	// Pass 2: Full census scan (when shard fits bounded row/byte cap) or
	// bounded sample scan for KMV distinct sketches, widths, MCVs, and histograms.
	var (
		scanResp     *shardservice.ShardResponse
		projectedDoc bool
		scanErr      error
	)
	if result.exactRows <= analyzeExactScanRowCap {
		scanResp, scanErr = e.execAnalyzeShardSQL(
			ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
			`SELECT "$doc" FROM `+quotedTable,
			max(result.exactRows+1, analyzeExactScanRowCap),
			maxBytes,
		)
		if scanErr == nil {
			result.census = uint64(scanResp.Rows.Len()) >= result.exactRows
		} else if !errors.Is(scanErr, ErrResultLimit) {
			return nil, scanErr
		}
	}
	if scanResp == nil {
		sampleLimit := min(result.exactRows, uint64(analyzeSampleRowCap))
		scanResp, scanErr = e.execAnalyzeShardSQL(
			ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
			fmt.Sprintf(`SELECT "$doc" FROM %s LIMIT %d`, quotedTable, sampleLimit),
			sampleLimit+1,
			maxBytes,
		)
		if scanErr != nil {
			if !errors.Is(scanErr, ErrResultLimit) || len(targetCols) == 0 {
				return nil, scanErr
			}
			// Wide documents exceeded byte cap: project only target columns.
			var proj strings.Builder
			proj.WriteString("SELECT ")
			for i, col := range targetCols {
				if i > 0 {
					proj.WriteString(", ")
				}
				proj.WriteString(quoteSQLIdentifier(col))
			}
			fmt.Fprintf(&proj, " FROM %s LIMIT %d", quotedTable, sampleLimit)
			scanResp, scanErr = e.execAnalyzeShardSQL(
				ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
				proj.String(), sampleLimit+1, maxBytes,
			)
			if scanErr != nil {
				return nil, scanErr
			}
			projectedDoc = true
		}
		result.census = uint64(scanResp.Rows.Len()) >= result.exactRows
	}

	allowDiscovery := !explicitCols && !hasDeclared
	var scratch []byte
	if projectedDoc {
		for row := range scanResp.Rows.Len() {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			result.scannedRows++
			rowBytes := uint64(2)
			for i, col := range targetCols {
				ca := result.columns[i]
				raw, ok := documentAt(&scanResp.Rows, row, i)
				if !ok {
					ca.scannedNulls++
					continue
				}
				rowBytes += uint64(len(col)+len(raw)) + 4
				kind := classifyJSONValueKind(raw)
				scratch = ca.observeRawValue(raw, kind, scratch)
			}
			result.scannedDocBytes += rowBytes
		}
		return result, nil
	}

	// Full JSON document scan: exact physical RowBytes and automatic column discovery.
	seen := make([]uint64, (analyzeMaxDiscoveredColumns+63)/64)

	for row := range scanResp.Rows.Len() {
		if row&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		doc, ok := documentAt(&scanResp.Rows, row, 0)
		if !ok {
			continue
		}
		result.scannedRows++
		result.scannedDocBytes += uint64(len(doc))
		clear(seen)

		scanAnalyzeTopLevelJSONObject(doc, func(key, rawVal []byte, kind byte) {
			idx, ok := result.colIdx.Get(key)
			if !ok {
				if !allowDiscovery || len(result.columns) >= analyzeMaxDiscoveredColumns {
					return
				}
				name := string(key)
				ca := newShardColumnAnalysis(name)
				ca.scannedNulls = result.scannedRows - 1
				idx = uint32(len(result.columns))
				result.colIdx.Put(key, idx)
				result.columns = append(result.columns, ca)
				if int(idx)/64 >= len(seen) {
					seen = append(seen, 0)
				}
			}
			seen[idx>>6] |= 1 << (uint(idx) & 63)
			scratch = result.columns[idx].observeRawValue(rawVal, kind, scratch)
		})

		for i, ca := range result.columns {
			if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
				ca.scannedNulls++
			}
		}
	}
	return result, nil
}

func parseAnalyzeUint64Cell(resp *shardservice.ShardResponse, rowIdx, colIdx int) (uint64, error) {
	if resp == nil || rowIdx >= resp.Rows.Len() || colIdx >= resp.Rows.Columns() {
		return 0, nil
	}
	cell := resp.Rows.Cell(rowIdx, colIdx)
	if cell.IsNull() {
		return 0, nil
	}
	if n, ok := cell.Int64(); ok && n >= 0 {
		return uint64(n), nil
	}
	s := byteview.String(cell.JSON())
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return u, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("gateway: invalid ANALYZE count cell %q", s)
	}
	return uint64(math.Round(f)), nil
}

func classifyJSONValueKind(b []byte) byte {
	i := skipAnalyzeJSONSpace(b, 0)
	if i >= len(b) {
		return '0'
	}
	switch b[i] {
	case '"':
		return '"'
	case '{', '[':
		return b[i]
	case 't':
		return 't'
	case 'f':
		return 'f'
	case 'n':
		return '0'
	default:
		return 'n'
	}
}

func scanAnalyzeTopLevelJSONObject(doc []byte, visit func(key, rawVal []byte, kind byte)) {
	n := len(doc)
	i := skipAnalyzeJSONSpace(doc, 0)
	if i >= n || doc[i] != '{' {
		return
	}
	i = skipAnalyzeJSONSpace(doc, i+1)
	if i >= n || doc[i] == '}' {
		return
	}
	for i < n {
		if doc[i] != '"' {
			return
		}
		keyStart := i + 1
		keyEnd := skipAnalyzeJSONString(doc, i)
		if keyEnd <= keyStart || keyEnd > n {
			return
		}
		keyBytes := doc[keyStart : keyEnd-1]
		if bytes.IndexByte(keyBytes, '\\') >= 0 {
			var unescaped string
			if err := vibejson.Unmarshal(doc[i:keyEnd], &unescaped); err == nil {
				keyBytes = []byte(unescaped)
			}
		}
		i = skipAnalyzeJSONSpace(doc, keyEnd)
		if i >= n || doc[i] != ':' {
			return
		}
		i = skipAnalyzeJSONSpace(doc, i+1)
		if i >= n {
			return
		}
		valStart := i
		valEnd, kind := skipAnalyzeJSONValue(doc, i)
		if valEnd <= valStart || valEnd > n {
			return
		}
		visit(keyBytes, doc[valStart:valEnd], kind)
		i = skipAnalyzeJSONSpace(doc, valEnd)
		if i >= n {
			return
		}
		if doc[i] == ',' {
			i = skipAnalyzeJSONSpace(doc, i+1)
			continue
		}
		return
	}
}

func skipAnalyzeJSONSpace(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func skipAnalyzeJSONString(b []byte, i int) int {
	i++
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1
		}
		if c == '\\' {
			i += 2
			continue
		}
		i++
	}
	return len(b)
}

func skipAnalyzeJSONValue(b []byte, i int) (int, byte) {
	if i >= len(b) {
		return i, 0
	}
	switch b[i] {
	case '"':
		return skipAnalyzeJSONString(b, i), '"'
	case '{', '[':
		kind := b[i]
		depth := 1
		i++
		for i < len(b) && depth > 0 {
			switch b[i] {
			case '"':
				i = skipAnalyzeJSONString(b, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		return i, kind
	case 't':
		if i+4 <= len(b) {
			return i + 4, 't'
		}
		return len(b), 't'
	case 'f':
		if i+5 <= len(b) {
			return i + 5, 'f'
		}
		return len(b), 'f'
	case 'n':
		if i+4 <= len(b) {
			return i + 4, '0'
		}
		return len(b), '0'
	default:
		start := i
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i, 'n'
			}
			i++
		}
		if i > start {
			return i, 'n'
		}
		return i, 0
	}
}
