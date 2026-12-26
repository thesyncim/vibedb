package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
)

const (
	// MaxExactTrieCols is the maximum number of unique leaf JSON paths tracked
	// by one ExactIndexPlan (exact 1:1 with a uint64 dirty-column bitmask).
	MaxExactTrieCols = 64
	// MaxExactTrieDepth caps nested JSON pointer depth to fail closed on
	// pathological inputs without risking unbounded stack recursion.
	MaxExactTrieDepth = 32
	// exactTermVersion matches storeio's canonical exact index term version byte.
	exactTermVersion = byte(storeio.DevelopmentFormatVersion)
	// exactTermTerminator matches storeio's tuple terminator byte.
	exactTermTerminator = byte(0)
)

var (
	// ErrExactPlanInvalidSpec reports a malformed RFC 6901 JSON pointer or nil index.
	ErrExactPlanInvalidSpec = errors.New("durable: invalid exact index pointer spec")
	// ErrExactPlanTooManyCols reports more than 64 unique indexed leaf paths.
	ErrExactPlanTooManyCols = errors.New("durable: exact index plan exceeds 64 unique columns")
	// ErrExactPlanMalformedJSON reports malformed or excessively nested JSON input.
	ErrExactPlanMalformedJSON = errors.New("durable: malformed JSON for exact index extraction")
)

type exactTrieEdge struct {
	tokOff   uint32
	tokLen   uint32
	arrayIdx int32 // >= 0 when token is a canonical non-negative array index, else -1
	child    int32
}

type exactTrieNode struct {
	edgeStart uint32
	edgeCount uint32
	hashOff   uint32 // offset into ExactIndexPlan.edgeHash (0 when hashMask == 0)
	hashMask  uint32 // power-of-2 minus 1 when hash-indexed, else 0
	lenMask   uint64 // bit min(len(tok), 63) for every outgoing edge
	leafCol   int8   // -1 if internal-only, else 0..63
}

type exactDAGNode struct {
	parent int32 // -1 for root (version byte)
	col    uint8 // leaf column appended by this edge
	shared bool  // true if used as a parent or terminal of multiple indexes
	_      [2]byte
}

type exactPlanIndex struct {
	colMask uint64
	arity   uint8
	cols    [store.MaxIndexColumns]uint8
	dagPath [store.MaxIndexColumns]int32
}

// ExactIndexPlan is an immutable, pre-compiled static field-path prefix trie
// and shared-prefix canonical-term DAG covering all exact indexes of a table.
//
// Thread-safety: once compiled by CompileExactIndexPlan, an ExactIndexPlan is
// strictly read-only and safe for concurrent use across writers and readers
// (each caller supplies its own ExactExtractScratch / ExactTermScratch).
// Zero unsafe, zero background goroutines, zero hot-path string/map allocations.
type ExactIndexPlan struct {
	colCount   int
	indexCount int
	flatOnly   bool
	tokenArena []byte
	trieNodes  []exactTrieNode
	trieEdges  []exactTrieEdge
	edgeHash   []int32 // 1-based index into trieEdges (0 = empty)
	dagNodes   []exactDAGNode
	indexes    []exactPlanIndex
}

func exactHashBytes(b []byte) uint32 {
	h := uint32(2166136261)
	for _, c := range b {
		h = (h ^ uint32(c)) * 16777619
	}
	return h
}

func exactHashString(s string) uint32 {
	h := uint32(2166136261)
	for i := range len(s) {
		h = (h ^ uint32(s[i])) * 16777619
	}
	return h
}

func exactTokLenBit(n int) uint64 {
	if n >= 64 {
		return uint64(1) << 63
	}
	return uint64(1) << uint(n)
}

// ExactTypedKind identifies the scalar type stored in an ExactTypedColumn.
type ExactTypedKind uint8

const (
	ExactTypedNull ExactTypedKind = iota
	ExactTypedBool
	ExactTypedInt64
	ExactTypedFloat64
	ExactTypedText
	ExactTypedBytes
)

// ExactTypedColumn carries one pre-extracted flat top-level SQL column value
// for zero-JSON-parse exact-index term encoding.
type ExactTypedColumn struct {
	Name  string
	Kind  ExactTypedKind
	I64   int64
	F64   float64
	Bool  bool
	Text  string
	Bytes []byte
}

// IsFlatOnly reports whether every indexed path in p is a single-segment
// top-level JSON object key eligible for direct typed-column encoding.
func (p *ExactIndexPlan) IsFlatOnly() bool {
	return p != nil && p.flatOnly
}

// TopLevelColID resolves a top-level column name to its compact trie leaf ID
// (0..63). Returns (-1, false) if name is not indexed or p has nested paths.
func (p *ExactIndexPlan) TopLevelColID(name string) (int, bool) {
	if p == nil || !p.flatOnly || len(p.trieNodes) == 0 {
		return -1, false
	}
	root := &p.trieNodes[0]
	if root.lenMask&exactTokLenBit(len(name)) == 0 {
		return -1, false
	}
	if root.hashMask != 0 {
		slot := exactHashString(name) & root.hashMask
		for {
			entry := p.edgeHash[root.hashOff+slot]
			if entry == 0 {
				return -1, false
			}
			e := &p.trieEdges[entry-1]
			tok := p.tokenArena[e.tokOff : e.tokOff+e.tokLen]
			if len(tok) == len(name) && string(tok) == name {
				child := &p.trieNodes[e.child]
				if child.leafCol >= 0 {
					return int(child.leafCol), true
				}
				return -1, false
			}
			slot = (slot + 1) & root.hashMask
		}
	}
	end := root.edgeStart + root.edgeCount
	for ei := root.edgeStart; ei < end; ei++ {
		e := &p.trieEdges[ei]
		tok := p.tokenArena[e.tokOff : e.tokOff+e.tokLen]
		if len(tok) == len(name) && string(tok) == name {
			child := &p.trieNodes[e.child]
			if child.leafCol >= 0 {
				return int(child.leafCol), true
			}
		}
	}
	return -1, false
}

// ColCount returns the number of unique indexed leaf JSON paths (0..64).
func (p *ExactIndexPlan) ColCount() int {
	if p == nil {
		return 0
	}
	return p.colCount
}

// IndexCount returns the number of physical exact indexes compiled into p.
func (p *ExactIndexPlan) IndexCount() int {
	if p == nil {
		return 0
	}
	return p.indexCount
}

// DAGNodeCount returns the number of prefix-shared DAG nodes (excluding root).
func (p *ExactIndexPlan) DAGNodeCount() int {
	if p == nil || len(p.dagNodes) <= 1 {
		return 0
	}
	return len(p.dagNodes) - 1
}

// IndexColMask returns the 64-bit column dependency mask for indexID.
func (p *ExactIndexPlan) IndexColMask(indexID int) uint64 {
	return p.indexes[indexID].colMask
}

// IndexTouched reports whether any column referenced by indexID changed.
// Executes in a single bitwise AND instruction.
func (p *ExactIndexPlan) IndexTouched(indexID int, changedMask uint64) bool {
	return (changedMask & p.indexes[indexID].colMask) != 0
}

type trieBuildNode struct {
	leafCol int8
	edges   []trieBuildEdge
}

type trieBuildEdge struct {
	token    []byte
	arrayIdx int32
	child    int32
}

// CompileExactIndexPlan compiles indexes (supporting top-level and arbitrarily
// nested RFC 6901 pointers with ~0/~1 escapes, up to 64 unique leaf paths)
// into a static flat prefix trie and shared-prefix canonical-term DAG.
func CompileExactIndexPlan(indexes []*store.ExactIndex) (*ExactIndexPlan, error) {
	bNodes := []trieBuildNode{{leafCol: -1}}
	var tokenArena []byte
	colCount := 0
	planIndexes := make([]exactPlanIndex, len(indexes))
	dagNodes := []exactDAGNode{{parent: -1}}

	for idxID, exact := range indexes {
		if exact == nil || exact.N == 0 || int(exact.N) > store.MaxIndexColumns {
			return nil, ErrExactPlanInvalidSpec
		}
		var pi exactPlanIndex
		pi.arity = exact.N
		parentDAG := int32(0)

		for ci := 0; ci < int(exact.N); ci++ {
			spec := exact.Specs[ci]
			toks, err := parseRFC6901Tokens(spec)
			if err != nil {
				return nil, err
			}
			cur := int32(0)
			for _, tok := range toks {
				found := int32(-1)
				for _, e := range bNodes[cur].edges {
					if bytes.Equal(e.token, tok) {
						found = e.child
						break
					}
				}
				if found < 0 {
					child := int32(len(bNodes))
					bNodes = append(bNodes, trieBuildNode{leafCol: -1})
					bNodes[cur].edges = append(bNodes[cur].edges, trieBuildEdge{
						token:    tok,
						arrayIdx: parseCanonicalArrayIndex(tok),
						child:    child,
					})
					found = child
				}
				cur = found
			}
			leaf := bNodes[cur].leafCol
			if leaf < 0 {
				if colCount >= MaxExactTrieCols {
					return nil, ErrExactPlanTooManyCols
				}
				leaf = int8(colCount)
				bNodes[cur].leafCol = leaf
				colCount++
			}
			col := uint8(leaf)
			pi.cols[ci] = col
			pi.colMask |= uint64(1) << uint(col)

			// Intern shared-prefix DAG node (parentDAG, col).
			dagID := int32(-1)
			for d := 1; d < len(dagNodes); d++ {
				if dagNodes[d].parent == parentDAG && dagNodes[d].col == col {
					dagID = int32(d)
					break
				}
			}
			if dagID < 0 {
				dagID = int32(len(dagNodes))
				dagNodes = append(dagNodes, exactDAGNode{parent: parentDAG, col: col})
			}
			pi.dagPath[ci] = dagID
			parentDAG = dagID
		}
		planIndexes[idxID] = pi
	}

	// Mark DAG nodes that are shared across prefixes or duplicate full indexes.
	// Unshared leaf DAG nodes materialize straight into termOut without
	// copying through dagBuf.
	dagNodes[0].shared = true
	for d := 1; d < len(dagNodes); d++ {
		if parent := dagNodes[d].parent; parent >= 0 {
			dagNodes[parent].shared = true
		}
	}
	termUses := make([]uint8, len(dagNodes))
	for i := range planIndexes {
		if n := planIndexes[i].arity; n > 0 {
			id := planIndexes[i].dagPath[n-1]
			if termUses[id] < 2 {
				termUses[id]++
				if termUses[id] >= 2 {
					dagNodes[id].shared = true
				}
			}
		}
	}

	// Flatten trie into contiguous pointer-free node, edge & lookup-hash slices.
	flatNodes := make([]exactTrieNode, len(bNodes))
	totalEdges := 0
	for i := range bNodes {
		totalEdges += len(bNodes[i].edges)
	}
	flatEdges := make([]exactTrieEdge, 0, totalEdges)
	var edgeHash []int32
	for i := range bNodes {
		start := uint32(len(flatEdges))
		var lenMask uint64
		for _, e := range bNodes[i].edges {
			lenMask |= exactTokLenBit(len(e.token))
			off := uint32(len(tokenArena))
			tokenArena = append(tokenArena, e.token...)
			flatEdges = append(flatEdges, exactTrieEdge{
				tokOff:   off,
				tokLen:   uint32(len(e.token)),
				arrayIdx: e.arrayIdx,
				child:    e.child,
			})
		}
		var hashOff, hashMask uint32
		if n := len(bNodes[i].edges); n >= 4 {
			tblSize := 8
			for tblSize < n*2 {
				tblSize <<= 1
			}
			hashOff = uint32(len(edgeHash))
			hashMask = uint32(tblSize - 1)
			edgeHash = append(edgeHash, make([]int32, tblSize)...)
			for k, e := range bNodes[i].edges {
				slot := exactHashBytes(e.token) & hashMask
				for edgeHash[hashOff+slot] != 0 {
					slot = (slot + 1) & hashMask
				}
				edgeHash[hashOff+slot] = int32(start) + int32(k) + 1
			}
		}
		flatNodes[i] = exactTrieNode{
			edgeStart: start,
			edgeCount: uint32(len(bNodes[i].edges)),
			hashOff:   hashOff,
			hashMask:  hashMask,
			lenMask:   lenMask,
			leafCol:   bNodes[i].leafCol,
		}
	}

	flatOnly := len(flatNodes) > 1
	for i := 1; i < len(flatNodes); i++ {
		if flatNodes[i].edgeCount != 0 || flatNodes[i].leafCol < 0 {
			flatOnly = false
			break
		}
	}

	return &ExactIndexPlan{
		colCount:   colCount,
		indexCount: len(indexes),
		flatOnly:   flatOnly,
		tokenArena: tokenArena,
		trieNodes:  flatNodes,
		trieEdges:  flatEdges,
		edgeHash:   edgeHash,
		dagNodes:   dagNodes,
		indexes:    planIndexes,
	}, nil
}

// parseRFC6901Tokens parses an RFC 6901 JSON Pointer into unescaped token byte slices.
func parseRFC6901Tokens(spec string) ([][]byte, error) {
	if len(spec) < 1 || spec[0] != '/' {
		return nil, ErrExactPlanInvalidSpec
	}
	rest := spec[1:]
	if len(rest) == 0 {
		// "/" designates the empty-string key "".
		return [][]byte{{}}, nil
	}
	var toks [][]byte
	for {
		slash := -1
		for i := range len(rest) {
			if rest[i] == '/' {
				slash = i
				break
			}
		}
		var raw string
		last := slash < 0
		if last {
			raw = rest
		} else {
			raw = rest[:slash]
			rest = rest[slash+1:]
		}
		if len(raw) > 0 && bytes.IndexByte([]byte(raw), '~') >= 0 {
			unesc := make([]byte, 0, len(raw))
			for i := 0; i < len(raw); i++ {
				if raw[i] != '~' {
					unesc = append(unesc, raw[i])
					continue
				}
				if i+1 >= len(raw) {
					return nil, ErrExactPlanInvalidSpec
				}
				switch raw[i+1] {
				case '0':
					unesc = append(unesc, '~')
				case '1':
					unesc = append(unesc, '/')
				default:
					return nil, ErrExactPlanInvalidSpec
				}
				i++
			}
			toks = append(toks, unesc)
		} else {
			toks = append(toks, []byte(raw))
		}
		if last {
			break
		}
	}
	if len(toks) > MaxExactTrieDepth {
		return nil, ErrExactPlanInvalidSpec
	}
	return toks, nil
}

func parseCanonicalArrayIndex(tok []byte) int32 {
	if len(tok) == 0 {
		return -1
	}
	if len(tok) == 1 && tok[0] == '0' {
		return 0
	}
	if tok[0] < '1' || tok[0] > '9' {
		return -1
	}
	for i := 1; i < len(tok); i++ {
		if tok[i] < '0' || tok[i] > '9' {
			return -1
		}
	}
	v, err := strconv.Atoi(string(tok))
	if err != nil || v < 0 || v > 1<<20 {
		return -1
	}
	return int32(v)
}

// ExactExtractScratch holds reusable zero-copy extraction state for one goroutine.
type ExactExtractScratch struct {
	vals        [MaxExactTrieCols]vibejson.RawValue
	presentMask uint64
	keyBuf      []byte
}

// RawValue returns the borrowed zero-copy JSON slice extracted for leaf column col.
func (s *ExactExtractScratch) RawValue(col int) vibejson.RawValue {
	return s.vals[col]
}

// PresentMask returns the 64-bit mask of leaf columns present in the last document.
func (s *ExactExtractScratch) PresentMask() uint64 {
	return s.presentMask
}

// ExtractFieldsInto extracts all unique indexed leaf JSON values in a single
// recursive trie pass over raw (supporting top-level and nested paths, RFC 6901
// escapes, JSON-escaped object keys, and canonical array indices).
// Warm calls execute with 0 B/op, 0 allocs/op.
func (p *ExactIndexPlan) ExtractFieldsInto(raw []byte, sc *ExactExtractScratch) (uint64, error) {
	if p == nil || sc == nil {
		return 0, ErrExactPlanInvalidSpec
	}
	sc.presentMask = 0
	if p.colCount == 0 {
		return 0, nil
	}
	pos := skipJSONWS(raw, 0)
	if pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	switch raw[pos] {
	case '{':
		end, err := p.extractObject(raw, pos, 0, 0, sc)
		if err != nil {
			return 0, err
		}
		if skipJSONWS(raw, end) != len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
	case '[':
		end, err := p.extractArray(raw, pos, 0, 0, sc)
		if err != nil {
			return 0, err
		}
		if skipJSONWS(raw, end) != len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
	default:
		// Validate single scalar/malformed root cleanly.
		end, err := skipJSONValue(raw, pos, 0)
		if err != nil || skipJSONWS(raw, end) != len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
	}
	return sc.presentMask, nil
}

func (p *ExactIndexPlan) extractObject(raw []byte, pos int, nodeIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if depth >= MaxExactTrieDepth {
		return 0, ErrExactPlanMalformedJSON
	}
	node := &p.trieNodes[nodeIdx]
	pos++ // skip '{'
	pos = skipJSONWS(raw, pos)
	if pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	if raw[pos] == '}' {
		return pos + 1, nil
	}
	for {
		if pos >= len(raw) || raw[pos] != '"' {
			return 0, ErrExactPlanMalformedJSON
		}
		keyBytes, nextPos, err := readJSONKey(raw, pos, &sc.keyBuf)
		if err != nil {
			return 0, err
		}
		pos = skipJSONWS(raw, nextPos)
		if pos >= len(raw) || raw[pos] != ':' {
			return 0, ErrExactPlanMalformedJSON
		}
		pos = skipJSONWS(raw, pos+1)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}

		// Match keyBytes against current trie node's static outgoing edges.
		childIdx := int32(-1)
		if node.lenMask&exactTokLenBit(len(keyBytes)) != 0 {
			if node.hashMask != 0 {
				slot := exactHashBytes(keyBytes) & node.hashMask
				for {
					entry := p.edgeHash[node.hashOff+slot]
					if entry == 0 {
						break
					}
					e := &p.trieEdges[entry-1]
					tok := p.tokenArena[e.tokOff : e.tokOff+e.tokLen]
					if bytes.Equal(tok, keyBytes) {
						childIdx = e.child
						break
					}
					slot = (slot + 1) & node.hashMask
				}
			} else {
				endEdge := node.edgeStart + node.edgeCount
				for ei := node.edgeStart; ei < endEdge; ei++ {
					e := &p.trieEdges[ei]
					tok := p.tokenArena[e.tokOff : e.tokOff+e.tokLen]
					if bytes.Equal(tok, keyBytes) {
						childIdx = e.child
						break
					}
				}
			}
		}

		if childIdx < 0 {
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
		} else {
			child := &p.trieNodes[childIdx]
			vStart := pos
			if child.edgeCount > 0 && raw[pos] == '{' {
				pos, err = p.extractObject(raw, pos, childIdx, depth+1, sc)
			} else if child.edgeCount > 0 && raw[pos] == '[' {
				pos, err = p.extractArray(raw, pos, childIdx, depth+1, sc)
			} else {
				pos, err = skipJSONValue(raw, pos, depth+1)
			}
			if err != nil {
				return 0, err
			}
			if child.leafCol >= 0 {
				col := uint(child.leafCol)
				sc.vals[col] = vibejson.RawValue{Src: raw[vStart:pos]}
				sc.presentMask |= uint64(1) << col
			}
		}

		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == ',' {
			pos = skipJSONWS(raw, pos+1)
			continue
		}
		if raw[pos] == '}' {
			return pos + 1, nil
		}
		return 0, ErrExactPlanMalformedJSON
	}
}

func (p *ExactIndexPlan) extractArray(raw []byte, pos int, nodeIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if depth >= MaxExactTrieDepth {
		return 0, ErrExactPlanMalformedJSON
	}
	node := &p.trieNodes[nodeIdx]
	pos++ // skip '['
	pos = skipJSONWS(raw, pos)
	if pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	if raw[pos] == ']' {
		return pos + 1, nil
	}
	arrIdx := int32(0)
	endEdge := node.edgeStart + node.edgeCount
	for {
		childIdx := int32(-1)
		for ei := node.edgeStart; ei < endEdge; ei++ {
			if p.trieEdges[ei].arrayIdx == arrIdx {
				childIdx = p.trieEdges[ei].child
				break
			}
		}
		var err error
		if childIdx < 0 {
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
		} else {
			child := &p.trieNodes[childIdx]
			vStart := pos
			if child.edgeCount > 0 && raw[pos] == '{' {
				pos, err = p.extractObject(raw, pos, childIdx, depth+1, sc)
			} else if child.edgeCount > 0 && raw[pos] == '[' {
				pos, err = p.extractArray(raw, pos, childIdx, depth+1, sc)
			} else {
				pos, err = skipJSONValue(raw, pos, depth+1)
			}
			if err != nil {
				return 0, err
			}
			if child.leafCol >= 0 {
				col := uint(child.leafCol)
				sc.vals[col] = vibejson.RawValue{Src: raw[vStart:pos]}
				sc.presentMask |= uint64(1) << col
			}
		}
		arrIdx++
		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == ',' {
			pos = skipJSONWS(raw, pos+1)
			continue
		}
		if raw[pos] == ']' {
			return pos + 1, nil
		}
		return 0, ErrExactPlanMalformedJSON
	}
}

// ComputeChangedMask compares extracted old and new fields and returns the
// 64-bit mask of columns whose presence or raw JSON bytes changed.
func (p *ExactIndexPlan) ComputeChangedMask(oldSc, newSc *ExactExtractScratch) uint64 {
	changed := oldSc.presentMask ^ newSc.presentMask
	both := oldSc.presentMask & newSc.presentMask
	for both != 0 {
		c := bits.TrailingZeros64(both)
		if !bytes.Equal(oldSc.vals[c].Bytes(), newSc.vals[c].Bytes()) {
			changed |= uint64(1) << uint(c)
		}
		both &= both - 1
	}
	return changed
}

// ExactTermScratch holds reusable memoization arenas for shared-prefix DAG
// canonical term encoding (0 B/op, 0 allocs/op warm).
type ExactTermScratch struct {
	compBuf            []byte
	compOff            [MaxExactTrieCols]int32
	compLen            [MaxExactTrieCols]int32
	compValidMask      uint64
	compBadMask        uint64
	compErrMask        uint64
	dagBuf             []byte
	dagOff             []int32
	dagLen             []int32
	dagState           []uint8 // used only when len(dagNodes) > 64
	dagValidMask       uint64  // used when len(dagNodes) <= 64
	dagOverMask        uint64  // used when len(dagNodes) <= 64
	termOut            [storeio.IndexTermMaxKeyBytes]byte
	dagStack           [store.MaxIndexColumns]int32
	extractSc          ExactExtractScratch
	oldExtractSc       ExactExtractScratch
	newExtractSc       ExactExtractScratch
	oldTermSc          *ExactTermScratch
	newTermSc          *ExactTermScratch
	pendingTyped       []ExactTypedColumn
	pendingTypedActive bool
}

func (ts *ExactTermScratch) resetForPlan(p *ExactIndexPlan, presentMask uint64) {
	ts.compBuf = ts.compBuf[:0]
	ts.compValidMask = 0
	ts.compErrMask = 0
	ts.compBadMask = ^presentMask
	nDAG := len(p.dagNodes)
	if cap(ts.dagOff) < nDAG {
		ts.dagOff = make([]int32, nDAG)
		ts.dagLen = make([]int32, nDAG)
	} else {
		ts.dagOff = ts.dagOff[:nDAG]
		ts.dagLen = ts.dagLen[:nDAG]
	}
	if nDAG <= 64 {
		ts.dagValidMask = 1
		ts.dagOverMask = 0
	} else {
		if cap(ts.dagState) < nDAG {
			ts.dagState = make([]uint8, nDAG)
		} else {
			ts.dagState = ts.dagState[:nDAG]
		}
		clear(ts.dagState)
		ts.dagState[0] = 1
	}
	// Root DAG node 0 holds the single version byte.
	if cap(ts.dagBuf) < 1 {
		ts.dagBuf = make([]byte, 1, 64)
	} else {
		ts.dagBuf = ts.dagBuf[:1]
	}
	ts.dagBuf[0] = exactTermVersion
	ts.dagOff[0] = 0
	ts.dagLen[0] = 1
}

func (ts *ExactTermScratch) dagGetState(id int32, small bool) uint8 {
	if small {
		bit := uint64(1) << uint(id)
		if ts.dagValidMask&bit != 0 {
			return 1
		}
		if ts.dagOverMask&bit != 0 {
			return 2
		}
		return 0
	}
	return ts.dagState[id]
}

func (ts *ExactTermScratch) dagSetValid(id int32, small bool) {
	if small {
		ts.dagValidMask |= uint64(1) << uint(id)
	} else {
		ts.dagState[id] = 1
	}
}

func (ts *ExactTermScratch) dagSetOver(id int32, small bool) {
	if small {
		ts.dagOverMask |= uint64(1) << uint(id)
	} else {
		ts.dagState[id] = 2
	}
}

func (ts *ExactTermScratch) encodeComponent(col int, val vibejson.RawValue) bool {
	bit := uint64(1) << uint(col)
	if ts.compValidMask&bit != 0 {
		return true
	}
	if (ts.compBadMask|ts.compErrMask)&bit != 0 {
		return false
	}
	comp, ok := primaryExactComponent(val)
	if !ok {
		ts.compBadMask |= bit
		return false
	}
	start := len(ts.compBuf)
	var encOK bool
	switch comp.Kind {
	case storeio.IndexTermNull:
		ts.compBuf, encOK = orderedkey.AppendNull(ts.compBuf, orderedkey.Ascending)
	case storeio.IndexTermBool:
		switch {
		case bytes.Equal(comp.JSON, []byte("false")):
			ts.compBuf, encOK = orderedkey.AppendBool(ts.compBuf, false, orderedkey.Ascending)
		case bytes.Equal(comp.JSON, []byte("true")):
			ts.compBuf, encOK = orderedkey.AppendBool(ts.compBuf, true, orderedkey.Ascending)
		}
	case storeio.IndexTermNumber:
		ts.compBuf, encOK = orderedkey.AppendNumber(ts.compBuf, comp.JSON, orderedkey.Ascending)
	case storeio.IndexTermString:
		ts.compBuf, encOK = orderedkey.AppendJSONString(ts.compBuf, comp.JSON, orderedkey.Ascending)
	}
	if !encOK || len(ts.compBuf)-start >= storeio.IndexTermMaxKeyBytes {
		ts.compBuf = ts.compBuf[:start]
		ts.compErrMask |= bit
		return false
	}
	ts.compOff[col] = int32(start)
	ts.compLen[col] = int32(len(ts.compBuf) - start)
	ts.compValidMask |= bit
	return true
}

func (p *ExactIndexPlan) materializeDAGTerm(dagID int32, ts *ExactTermScratch) ([]byte, bool, error) {
	node := &p.dagNodes[dagID]
	// Fast path for unshared terminal DAG nodes: write directly into termOut
	// without allocating, appending, or reading back through dagBuf.
	if !node.shared {
		if node.parent == 0 {
			cOff := ts.compOff[node.col]
			cLen := ts.compLen[node.col]
			newLen := 1 + int(cLen)
			if newLen >= storeio.IndexTermMaxKeyBytes {
				return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
			}
			ts.termOut[0] = exactTermVersion
			copy(ts.termOut[1:], ts.compBuf[cOff:cOff+cLen])
			ts.termOut[newLen] = exactTermTerminator
			return ts.termOut[:newLen+1], true, nil
		}
		if err := p.ensureDAGNode(node.parent, ts); err != nil {
			return nil, false, err
		}
		pOff := ts.dagOff[node.parent]
		pLen := ts.dagLen[node.parent]
		cOff := ts.compOff[node.col]
		cLen := ts.compLen[node.col]
		newLen := int(pLen) + int(cLen)
		if newLen >= storeio.IndexTermMaxKeyBytes {
			return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
		}
		copy(ts.termOut[:pLen], ts.dagBuf[pOff:pOff+pLen])
		copy(ts.termOut[pLen:], ts.compBuf[cOff:cOff+cLen])
		ts.termOut[newLen] = exactTermTerminator
		return ts.termOut[:newLen+1], true, nil
	}
	if err := p.ensureDAGNode(dagID, ts); err != nil {
		return nil, false, err
	}
	off := ts.dagOff[dagID]
	ln := ts.dagLen[dagID]
	copy(ts.termOut[:ln], ts.dagBuf[off:off+ln])
	ts.termOut[ln] = exactTermTerminator
	return ts.termOut[:ln+1], true, nil
}

func (p *ExactIndexPlan) ensureDAGNode(dagID int32, ts *ExactTermScratch) error {
	small := len(p.dagNodes) <= 64
	switch ts.dagGetState(dagID, small) {
	case 1:
		return nil
	case 2:
		return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	// Push uncomputed ancestors onto fixed stack (depth <= MaxIndexColumns).
	top := 0
	cur := dagID
	for ts.dagGetState(cur, small) == 0 {
		ts.dagStack[top] = cur
		top++
		cur = p.dagNodes[cur].parent
	}
	if ts.dagGetState(cur, small) == 2 {
		ts.dagSetOver(dagID, small)
		return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	for i := top - 1; i >= 0; i-- {
		id := ts.dagStack[i]
		n := p.dagNodes[id]
		pOff := ts.dagOff[n.parent]
		pLen := ts.dagLen[n.parent]
		cOff := ts.compOff[n.col]
		cLen := ts.compLen[n.col]
		newLen := int(pLen) + int(cLen)
		// Match storeio.AppendIndexTermKey: body length must be < IndexTermMaxKeyBytes
		// so appending the 1-byte terminator stays <= IndexTermMaxKeyBytes.
		if newLen >= storeio.IndexTermMaxKeyBytes {
			ts.dagSetOver(id, small)
			return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
		}
		outStart := len(ts.dagBuf)
		if cap(ts.dagBuf)-outStart < newLen {
			grown := make([]byte, outStart+max(newLen, cap(ts.dagBuf)))
			copy(grown, ts.dagBuf)
			ts.dagBuf = grown[:outStart]
		}
		ts.dagBuf = ts.dagBuf[:outStart+newLen]
		copy(ts.dagBuf[outStart:], ts.dagBuf[pOff:pOff+pLen])
		copy(ts.dagBuf[outStart+int(pLen):], ts.compBuf[cOff:cOff+cLen])
		ts.dagOff[id] = int32(outStart)
		ts.dagLen[id] = int32(newLen)
		ts.dagSetValid(id, small)
	}
	return nil
}

// EncodeIndexTermInto encodes the canonical exact-index term for indexID from
// an already-extracted ExactExtractScratch using component memoization and the
// shared-prefix DAG. Produces byte-for-byte identical output to
// appendPrimaryExactDocumentTerm. Allocates 0 B/op, 0 allocs/op warm.
func (p *ExactIndexPlan) EncodeIndexTermInto(
	indexID int,
	ex *ExactExtractScratch,
	ts *ExactTermScratch,
) ([]byte, bool, error) {
	pi := &p.indexes[indexID]
	n := 0
	for ci := 0; ci < int(pi.arity); ci++ {
		col := int(pi.cols[ci])
		if !ts.encodeComponent(col, ex.vals[col]) {
			if ts.compErrMask&(uint64(1)<<uint(col)) != 0 {
				return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
			}
			break
		}
		n = ci + 1
	}
	if n == 0 {
		return nil, false, nil
	}
	return p.materializeDAGTerm(pi.dagPath[n-1], ts)
}

// prepareTypedComponentsInto populates ts's component memoization arena directly
// from pre-extracted flat SQL columns (zero JSON parsing, 0 B/op warm).
// Returns ok=false if p has nested paths or any indexed column carries an
// unsupported type, NaN/Inf, or invalid UTF-8. Duplicate column names follow
// last-wins semantics matching vibejson.
func (p *ExactIndexPlan) prepareTypedComponentsInto(
	cols []ExactTypedColumn,
	ts *ExactTermScratch,
) (presentMask uint64, ok bool) {
	if p == nil || ts == nil || !p.flatOnly {
		return 0, false
	}
	var lastIdx [MaxExactTrieCols]int32
	var seenMask uint64
	for i := range cols {
		colID, found := p.TopLevelColID(cols[i].Name)
		if !found {
			continue
		}
		bit := uint64(1) << uint(colID)
		seenMask |= bit
		lastIdx[colID] = int32(i)
	}
	ts.resetForPlan(p, seenMask)
	var numBuf [32]byte
	for mask := seenMask; mask != 0; {
		colID := bits.TrailingZeros64(mask)
		mask &= mask - 1
		c := &cols[lastIdx[colID]]
		start := len(ts.compBuf)
		var encOK bool
		switch c.Kind {
		case ExactTypedNull:
			ts.compBuf, encOK = orderedkey.AppendNull(ts.compBuf, orderedkey.Ascending)
		case ExactTypedBool:
			ts.compBuf, encOK = orderedkey.AppendBool(ts.compBuf, c.Bool, orderedkey.Ascending)
		case ExactTypedInt64:
			ts.compBuf = orderedkey.AppendInt64Ascending(ts.compBuf, c.I64)
			encOK = true
		case ExactTypedFloat64:
			if math.IsNaN(c.F64) || math.IsInf(c.F64, 0) {
				ts.compBuf = ts.compBuf[:start]
				return 0, false
			}
			numBytes, fmtOK := vibejsonsimd.AppendFloat64(numBuf[:0], c.F64)
			if !fmtOK {
				ts.compBuf = ts.compBuf[:start]
				return 0, false
			}
			ts.compBuf, encOK = orderedkey.AppendNumber(ts.compBuf, numBytes, orderedkey.Ascending)
		case ExactTypedText:
			ts.compBuf, encOK = orderedkey.AppendStringString(ts.compBuf, c.Text, orderedkey.Ascending)
		case ExactTypedBytes:
			ts.compBuf, encOK = orderedkey.AppendString(ts.compBuf, c.Bytes, orderedkey.Ascending)
		default:
			ts.compBuf = ts.compBuf[:start]
			return 0, false
		}
		if !encOK {
			ts.compBuf = ts.compBuf[:start]
			return 0, false
		}
		compLen := len(ts.compBuf) - start
		bit := uint64(1) << uint(colID)
		if compLen >= storeio.IndexTermMaxKeyBytes {
			ts.compBuf = ts.compBuf[:start]
			ts.compErrMask |= bit
			continue
		}
		ts.compOff[colID] = int32(start)
		ts.compLen[colID] = int32(compLen)
		ts.compValidMask |= bit
	}
	return seenMask, true
}

// encodePreloadedIndexTermInto materializes indexID's canonical term from a
// component arena already filled by prepareTypedComponentsInto.
func (p *ExactIndexPlan) encodePreloadedIndexTermInto(
	indexID int,
	ts *ExactTermScratch,
) ([]byte, bool, error) {
	pi := &p.indexes[indexID]
	n := 0
	for ci := 0; ci < int(pi.arity); ci++ {
		col := int(pi.cols[ci])
		bit := uint64(1) << uint(col)
		if ts.compValidMask&bit != 0 {
			n = ci + 1
			continue
		}
		if ts.compErrMask&bit != 0 {
			return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
		}
		break
	}
	if n == 0 {
		return nil, false, nil
	}
	return p.materializeDAGTerm(pi.dagPath[n-1], ts)
}

// EncodeFromTypedColumnsInto encodes canonical exact-index terms for all
// indexes directly from pre-extracted flat SQL column values through the
// shared-prefix DAG — zero JSON parsing and 0 B/op, 0 allocs/op warm.
//
// Returns ok=false (fail closed) if p is nil, contains any nested JSONB path
// (!p.IsFlatOnly()), or encounters an unsupported column kind, NaN/Inf, or
// invalid UTF-8. Borrowed term slices passed to emit are only valid until the
// next index iteration.
func (p *ExactIndexPlan) EncodeFromTypedColumnsInto(
	cols []ExactTypedColumn,
	sc *ExactTermScratch,
	emit func(indexID int, term []byte) error,
) (ok bool, err error) {
	if p == nil || sc == nil || !p.flatOnly {
		return false, nil
	}
	if _, ok = p.prepareTypedComponentsInto(cols, sc); !ok {
		return false, nil
	}
	for indexID := range p.indexes {
		term, present, encErr := p.encodePreloadedIndexTermInto(indexID, sc)
		if encErr != nil {
			return true, encErr
		}
		if present && emit != nil {
			if emitErr := emit(indexID, term); emitErr != nil {
				return true, emitErr
			}
		}
	}
	return true, nil
}

// PlanMutationInto extracts oldRaw and newRaw in at most one trie pass each,
// skips untouched indexes with a single (changedMask & idx.colMask) == 0 check,
// and emits canonical (indexID, term, add) deltas using shared-prefix DAG
// memoization. When sc.pendingTypedActive is set for a flat-only plan, new-row
// JSON extraction is bypassed entirely in favor of sc.pendingTyped.
// Returns the number of indexes evaluated. Allocates 0 B/op warm.
func (p *ExactIndexPlan) PlanMutationInto(
	oldRaw, newRaw []byte,
	found, deleting bool,
	sc *ExactTermScratch,
	emit func(indexID int, term []byte, add bool) error,
) (evaluated int, err error) {
	if sc.oldTermSc == nil {
		sc.oldTermSc = &ExactTermScratch{}
	}
	if sc.newTermSc == nil {
		sc.newTermSc = &ExactTermScratch{}
	}
	var oldMask, newMask uint64
	if found {
		oldMask, err = p.ExtractFieldsInto(oldRaw, &sc.oldExtractSc)
		if err != nil {
			return 0, err
		}
	}
	newTyped := false
	if !deleting {
		if sc.pendingTypedActive && p.flatOnly {
			if _, ok := p.prepareTypedComponentsInto(sc.pendingTyped, sc.newTermSc); ok {
				newTyped = true
			}
		}
		if !newTyped {
			newMask, err = p.ExtractFieldsInto(newRaw, &sc.newExtractSc)
			if err != nil {
				return 0, err
			}
		}
	}

	var changedMask uint64
	if found && !deleting && !newTyped {
		changedMask = p.ComputeChangedMask(&sc.oldExtractSc, &sc.newExtractSc)
		if changedMask == 0 {
			return 0, nil
		}
	} else {
		changedMask = ^uint64(0)
	}

	if found {
		sc.oldTermSc.resetForPlan(p, oldMask)
	}
	if !deleting && !newTyped {
		sc.newTermSc.resetForPlan(p, newMask)
	}

	for indexID := range p.indexes {
		if (changedMask & p.indexes[indexID].colMask) == 0 {
			continue
		}
		evaluated++
		var oldTerm, newTerm []byte
		var oldPresent, newPresent bool
		if found {
			oldTerm, oldPresent, err = p.EncodeIndexTermInto(indexID, &sc.oldExtractSc, sc.oldTermSc)
			if err != nil {
				return evaluated, err
			}
		}
		if !deleting {
			if newTyped {
				newTerm, newPresent, err = p.encodePreloadedIndexTermInto(indexID, sc.newTermSc)
			} else {
				newTerm, newPresent, err = p.EncodeIndexTermInto(indexID, &sc.newExtractSc, sc.newTermSc)
			}
			if err != nil {
				return evaluated, err
			}
		}
		if oldPresent && newPresent && bytes.Equal(oldTerm, newTerm) {
			continue
		}
		if oldPresent {
			if err := emit(indexID, oldTerm, false); err != nil {
				return evaluated, err
			}
		}
		if newPresent {
			if err := emit(indexID, newTerm, true); err != nil {
				return evaluated, err
			}
		}
	}
	return evaluated, nil
}

// PutWithTypedColumns inserts or replaces key with canonical JSON document src
// while feeding pre-extracted typed SQL columns directly into ExactIndexPlan's
// shared-prefix DAG encoder, bypassing JSON re-parsing on eligible flat-only
// indexed tables. Falls back cleanly to Put on columnar, unindexed, queued,
// nested-JSONB, >64-column, or leaf-split paths.
func (c *Table) PutWithTypedColumns(
	key, src []byte,
	cols []ExactTypedColumn,
) (created bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if len(cols) == 0 || !c.primaryExactReady.Load() || c.isColumnar() ||
		(len(src) > 0 && c.shouldQueuePrimaryMutation(key, src)) {
		return c.Put(key, src)
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	return c.putPrimaryInRAM(key, src, cols)
}

// putPrimaryInRAM stores one row, using the batch lane when the row needs
// overlay space or a leaf split, so that one full leaf doesn't write every
// pending leaf to the file. cols may be empty.
func (c *Table) putPrimaryInRAM(key, src []byte, cols []ExactTypedColumn) (created bool, err error) {
	created, err = c.putPrimaryTyped(key, src, cols, false)
	if err == nil || err != errPrimaryPutPressure && !errors.Is(err, ErrPrimaryLeafSplitRequired) {
		return created, err
	}
	c.writer.Lock()
	created, handled, batchErr := c.putPrimaryViaBatchLocked(key, src)
	c.writer.Unlock()
	if handled {
		return created, batchErr
	}
	return c.putPrimaryWithSplit(key, src)
}

// putPrimaryViaBatchLocked runs one Put through the batch lane, which keeps
// folds and leaf splits in RAM. handled is false when nothing was published
// and the ordinary lane must still decide the outcome, as it does on tables
// without an index, whose leaves the batch lane splits in the file.
func (c *Table) putPrimaryViaBatchLocked(key, src []byte) (created, handled bool, err error) {
	if c.closed || c.PersistenceError() != nil || !c.splitsLeavesInMemory() {
		return false, false, nil
	}
	present, err := c.primaryKeyPresentLocked(key)
	if err != nil {
		return false, true, err
	}
	batch := c.filePrivateWriteBatch()
	defer c.releasePrivateFileWriteBatch(batch)
	if err := batch.appendRecovery(key, src, false); err != nil {
		return false, true, err
	}
	published, _, err := c.applyPrimaryBatch(batch)
	if err != nil && !published && c.PersistenceError() == nil {
		return false, false, nil
	}
	return !present, true, err
}

// DeriveLeafTermsInto extracts and encodes canonical exact-index terms for all
// rows in a leaf batch using one trie pass and shared-prefix DAG memoization
// per row. Allocates 0 B/op, 0 allocs/op warm.
func (p *ExactIndexPlan) DeriveLeafTermsInto(
	docs [][]byte,
	sc *ExactTermScratch,
	emit func(rowIdx, indexID int, term []byte) error,
) error {
	for rowIdx, raw := range docs {
		mask, err := p.ExtractFieldsInto(raw, &sc.extractSc)
		if err != nil {
			return err
		}
		sc.resetForPlan(p, mask)
		for indexID := range p.indexes {
			term, present, err := p.EncodeIndexTermInto(indexID, &sc.extractSc, sc)
			if err != nil {
				return err
			}
			if present {
				if err := emit(rowIdx, indexID, term); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// --- Zero-alloc pure-Go JSON scanning helpers (fail-closed) ---

func skipJSONWS(raw []byte, pos int) int {
	if pos < len(raw) && raw[pos] > ' ' {
		return pos
	}
	for pos < len(raw) {
		switch raw[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func readJSONKey(raw []byte, pos int, keyBuf *[]byte) ([]byte, int, error) {
	if end, ok := scanPlainASCIIStringSWAR(raw, pos); ok {
		return raw[pos+1 : end-1], end, nil
	}
	pos++ // skip opening '"'
	start := pos
	escaped := false
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			if !escaped {
				return raw[start:pos], pos + 1, nil
			}
			out, err := unescapeJSONString(raw[start:pos], keyBuf)
			return out, pos + 1, err
		}
		if c == '\\' {
			escaped = true
			pos += 2
			continue
		}
		if c < 0x20 {
			return nil, 0, ErrExactPlanMalformedJSON
		}
		pos++
	}
	return nil, 0, ErrExactPlanMalformedJSON
}

func unescapeJSONString(src []byte, dst *[]byte) ([]byte, error) {
	out := (*dst)[:0]
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c != '\\' {
			if c < 0x20 {
				return nil, ErrExactPlanMalformedJSON
			}
			out = append(out, c)
			continue
		}
		i++
		if i >= len(src) {
			return nil, ErrExactPlanMalformedJSON
		}
		switch src[i] {
		case '"', '\\', '/':
			out = append(out, src[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+4 >= len(src) {
				return nil, ErrExactPlanMalformedJSON
			}
			r1, ok := exactParseHex4(src[i+1 : i+5])
			if !ok {
				return nil, ErrExactPlanMalformedJSON
			}
			i += 4
			if utf16.IsSurrogate(rune(r1)) {
				if r1 >= 0xdc00 || i+6 >= len(src) || src[i+1] != '\\' || src[i+2] != 'u' {
					return nil, ErrExactPlanMalformedJSON
				}
				r2, ok := exactParseHex4(src[i+3 : i+7])
				if !ok || r2 < 0xdc00 || r2 > 0xdfff {
					return nil, ErrExactPlanMalformedJSON
				}
				i += 6
				out = utf8.AppendRune(out, utf16.DecodeRune(rune(r1), rune(r2)))
			} else {
				out = utf8.AppendRune(out, rune(r1))
			}
		default:
			return nil, ErrExactPlanMalformedJSON
		}
	}
	*dst = out
	return out, nil
}

func exactParseHex4(b []byte) (uint16, bool) {
	var v uint16
	for i := range 4 {
		c := b[i]
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= uint16(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

func skipJSONString(raw []byte, pos int) (int, error) {
	if end, ok := scanPlainASCIIStringSWAR(raw, pos); ok {
		return end, nil
	}
	pos++ // skip opening '"'
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			return pos + 1, nil
		}
		if c == '\\' {
			pos += 2
			continue
		}
		if c < 0x20 {
			return 0, ErrExactPlanMalformedJSON
		}
		pos++
	}
	return 0, ErrExactPlanMalformedJSON
}

func skipJSONValue(raw []byte, pos, depth int) (int, error) {
	if depth >= MaxExactTrieDepth || pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	switch raw[pos] {
	case '"':
		return skipJSONString(raw, pos)
	case '{':
		pos++
		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == '}' {
			return pos + 1, nil
		}
		for {
			if pos >= len(raw) || raw[pos] != '"' {
				return 0, ErrExactPlanMalformedJSON
			}
			var err error
			pos, err = skipJSONString(raw, pos)
			if err != nil {
				return 0, err
			}
			pos = skipJSONWS(raw, pos)
			if pos >= len(raw) || raw[pos] != ':' {
				return 0, ErrExactPlanMalformedJSON
			}
			pos = skipJSONWS(raw, pos+1)
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
			pos = skipJSONWS(raw, pos)
			if pos >= len(raw) {
				return 0, ErrExactPlanMalformedJSON
			}
			if raw[pos] == ',' {
				pos = skipJSONWS(raw, pos+1)
				continue
			}
			if raw[pos] == '}' {
				return pos + 1, nil
			}
			return 0, ErrExactPlanMalformedJSON
		}
	case '[':
		pos++
		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == ']' {
			return pos + 1, nil
		}
		for {
			var err error
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
			pos = skipJSONWS(raw, pos)
			if pos >= len(raw) {
				return 0, ErrExactPlanMalformedJSON
			}
			if raw[pos] == ',' {
				pos = skipJSONWS(raw, pos+1)
				continue
			}
			if raw[pos] == ']' {
				return pos + 1, nil
			}
			return 0, ErrExactPlanMalformedJSON
		}
	case 't':
		if pos+4 <= len(raw) && string(raw[pos:pos+4]) == "true" {
			return pos + 4, nil
		}
		return 0, ErrExactPlanMalformedJSON
	case 'f':
		if pos+5 <= len(raw) && string(raw[pos:pos+5]) == "false" {
			return pos + 5, nil
		}
		return 0, ErrExactPlanMalformedJSON
	case 'n':
		if pos+4 <= len(raw) && string(raw[pos:pos+4]) == "null" {
			return pos + 4, nil
		}
		return 0, ErrExactPlanMalformedJSON
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if raw[pos] == '-' {
			pos++
		}
		for pos < len(raw) && raw[pos] >= '0' && raw[pos] <= '9' {
			pos++
		}
		if pos < len(raw) {
			switch raw[pos] {
			case '-', '+', '.', 'e', 'E':
				for pos < len(raw) {
					switch raw[pos] {
					case '-', '+', '.', 'e', 'E', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
						pos++
					default:
						return pos, nil
					}
				}
			}
		}
		return pos, nil
	default:
		return 0, ErrExactPlanMalformedJSON
	}
}
