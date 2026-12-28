package durable

import (
	"bytes"
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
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
