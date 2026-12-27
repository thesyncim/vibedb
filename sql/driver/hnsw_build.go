//go:build !noext

package driver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

func hnswRBQLists(n int) int {
	if n < 64 {
		return 1
	}
	k := int(math.Sqrt(float64(n)))
	if k < 1 {
		return 1
	}
	if k > 256 {
		return 256
	}
	return k
}

// extractVectorFromJSON extracts a float32 vector from doc at colPtr into dst[:0].
// Returns (vec, true, nil) when present and non-null, (dst[:0], false, nil) when
// absent or null, or an error when malformed.
func extractVectorFromJSON(colPtr vibejson.CompiledPointer, doc []byte, dst []float32, strScratch []byte) ([]float32, []byte, bool, error) {
	val, found, err := colPtr.GetRaw(doc)
	if err != nil {
		return dst[:0], strScratch, false, err
	}
	if !found || val.IsNull() {
		return dst[:0], strScratch, false, nil
	}
	switch val.Kind() {
	case jsondoc.Array:
		vec, err := ext.ParseVectorTextF32(dst[:0], val.Bytes())
		if err != nil {
			return vec[:0], strScratch, false, err
		}
		if len(vec) == 0 {
			return vec[:0], strScratch, false, nil
		}
		return vec, strScratch, true, nil
	case jsondoc.String:
		raw := val.Bytes()
		var text []byte
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' && bytes.IndexByte(raw[1:len(raw)-1], '\\') < 0 {
			text = raw[1 : len(raw)-1]
		} else {
			var decoded string
			if decErr := json.Unmarshal(raw, &decoded); decErr != nil {
				return dst[:0], strScratch, false, decErr
			}
			strScratch = append(strScratch[:0], decoded...)
			text = strScratch
		}
		vec, err := ext.ParseVectorTextF32(dst[:0], text)
		if err != nil {
			return vec[:0], strScratch, false, err
		}
		if len(vec) == 0 {
			return vec[:0], strScratch, false, nil
		}
		return vec, strScratch, true, nil
	default:
		return dst[:0], strScratch, false, fmt.Errorf("vibedb: HNSW vector column must be a vector string or JSON number array, got %v", val.Kind())
	}
}

// HNSW rebuild pipeline bounds. The scan copies rows into one of two
// rotating chunks of at most hnswBuildChunkRows rows / hnswBuildChunkBytes of
// key+document bytes (a single larger row still forms its own chunk), so the
// rebuild holds at most two chunks of raw rows plus one chunk of parsed
// vectors outside the index's own storage, independent of table size.
const (
	hnswBuildChunkRows  = 4096
	hnswBuildChunkBytes = 32 << 20
	hnswExtractBlock    = 16 // rows claimed per extract-worker step
)

// hnswBuildChunk is one batch of scanned rows plus their extracted vectors.
type hnswBuildChunk struct {
	arena  []byte // row r: key = arena[start(r):keyEnd[r]], doc = arena[keyEnd[r]:docEnd[r]]
	keyEnd []int
	docEnd []int

	// Extraction results per row, filled by extract workers.
	vecWorker []int32 // worker arena holding the vector, -1 when the row has none
	vecOff    []int
	vecLen    []int
	rowErr    []error
}

func (c *hnswBuildChunk) reset() {
	c.arena = c.arena[:0]
	c.keyEnd = c.keyEnd[:0]
	c.docEnd = c.docEnd[:0]
}

func (c *hnswBuildChunk) rows() int { return len(c.docEnd) }

func (c *hnswBuildChunk) row(r int) (key, doc []byte) {
	start := 0
	if r > 0 {
		start = c.docEnd[r-1]
	}
	return c.arena[start:c.keyEnd[r]], c.arena[c.keyEnd[r]:c.docEnd[r]]
}

// hnswExtractWorker holds one extract worker's reusable buffers. arena holds
// the worker's vectors for the current chunk; offsets are recorded per row
// because arena may grow while the worker appends.
type hnswExtractWorker struct {
	parse []float32
	str   []byte
	arena []float32
}

// rebuildHNSWEntryLocked rebuilds e from a snapshot of t.
//
// Pipeline: the scan (serial, in key order) copies rows into bounded chunks;
// a processing goroutine extracts each chunk's vectors from JSON with
// GOMAXPROCS workers, then assigns docIDs and the key<->docID map serially in
// scan order (identical to a serial rebuild, including which row's error is
// reported first), then links the chunk into the graph with a parallel
// hnsw.ParallelBuilder. Scanning the next chunk overlaps processing.
func (d *database) rebuildHNSWEntryLocked(e *hnswIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.nextDocID = 0
	e.docIDToKey = make([]string, 1)
	e.keyToDocID = resetSidecarKeyMap(e.keyToDocID, 0)
	e.idx = nil
	e.rbqEx = nil
	e.rbqDirty = false
	e.vvr1 = nil
	e.vvr1DocIDs = nil
	e.vvr1Dirty = false

	if t == nil || t.collection == nil {
		if e.meta.Dim > 0 {
			idx, err := hnsw.New(e.hnswConfig(e.meta.Dim, 0))
			if err != nil {
				return err
			}
			e.idx = idx
		}
		return nil
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()

	estRows := int(snap.Len())
	if estRows < 0 {
		estRows = 0
	}
	e.docIDToKey = make([]string, 1, estRows+1)
	e.keyToDocID = resetSidecarKeyMap(e.keyToDocID, estRows)

	workers := cores.Count()
	b := &hnswRebuild{
		e:       e,
		estRows: estRows,
		dim:     e.meta.Dim,
		workers: make([]hnswExtractWorker, workers),
	}

	free := make(chan *hnswBuildChunk, 2)
	free <- &hnswBuildChunk{}
	free <- &hnswBuildChunk{}
	work := make(chan *hnswBuildChunk, 2)
	var failed atomic.Bool
	var procErr error
	procDone := make(chan struct{})
	go func() {
		defer close(procDone)
		for c := range work {
			if procErr == nil {
				if err := b.processChunk(c); err != nil {
					procErr = err
					failed.Store(true)
				}
			}
			free <- c
		}
	}()

	errStopped := errors.New("hnsw rebuild stopped")
	cur := <-free
	cur.reset()
	scanErr := rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		if failed.Load() {
			return errStopped
		}
		cur.arena = append(cur.arena, key...)
		cur.keyEnd = append(cur.keyEnd, len(cur.arena))
		cur.arena = append(cur.arena, doc...)
		cur.docEnd = append(cur.docEnd, len(cur.arena))
		if cur.rows() >= hnswBuildChunkRows || len(cur.arena) >= hnswBuildChunkBytes {
			work <- cur
			cur = <-free
			cur.reset()
		}
		return nil
	})
	if scanErr == nil && cur.rows() > 0 {
		work <- cur
	}
	close(work)
	<-procDone
	if procErr != nil {
		return procErr
	}
	if scanErr != nil {
		return scanErr
	}

	dim := b.dim
	if e.idx == nil && dim > 0 {
		idx, err := hnsw.New(e.hnswConfig(dim, 0))
		if err != nil {
			return err
		}
		e.idx = idx
	}
	if e.meta.UseVVR1 && dim > 0 && len(b.rbqDocIDs) > 0 {
		maxDeg := min(max(e.meta.M*2, 16), 64)
		lBuild := max(e.meta.EfConstruction, 64)
		vvr, vvrErr := hnsw.BuildVamanaRaBitQ(hnsw.VamanaRaBitQConfig{
			Dim:       dim,
			Metric:    e.metric,
			Bits:      e.meta.RaBitQBits,
			MaxDegree: maxDeg,
			LBuild:    lBuild,
			Alpha:     1.2,
			Seed:      hnsw.DefaultSeed,
		}, b.rbqVecs)
		if vvrErr != nil {
			return vvrErr
		}
		e.vvr1 = vvr
		e.vvr1DocIDs = slices.Clone(b.rbqDocIDs)
		e.vvr1Dirty = false
	} else if e.meta.RaBitQBits > 0 && dim > 0 && len(b.rbqDocIDs) > 0 {
		kLists := hnswRBQLists(len(b.rbqDocIDs))
		rbq, rbqErr := hnsw.BuildIVFRaBitQEx(b.rbqVecs, b.rbqDocIDs, dim, e.meta.RaBitQBits, kLists, 8, e.metric, hnsw.DefaultSeed)
		if rbqErr != nil {
			return rbqErr
		}
		e.rbqEx = rbq
		e.rbqDirty = false
	}
	return nil
}

// hnswRebuild is the state of one rebuildHNSWEntryLocked call, owned by the
// processing goroutine.
type hnswRebuild struct {
	e         *hnswIndexEntry
	estRows   int
	dim       int
	workers   []hnswExtractWorker
	builder   *hnsw.ParallelBuilder
	ids       []uint64
	vecs      [][]float32
	rbqDocIDs []uint64
	rbqVecs   []float32
}

// processChunk extracts c's vectors in parallel, assigns docIDs in row order
// and links the chunk's vectors into the index.
func (b *hnswRebuild) processChunk(c *hnswBuildChunk) error {
	e := b.e
	n := c.rows()
	c.vecWorker = slices.Grow(c.vecWorker[:0], n)[:n]
	c.vecOff = slices.Grow(c.vecOff[:0], n)[:n]
	c.vecLen = slices.Grow(c.vecLen[:0], n)[:n]
	c.rowErr = slices.Grow(c.rowErr[:0], n)[:n]

	var next atomic.Int64
	var wg sync.WaitGroup
	nw := min(len(b.workers), (n+hnswExtractBlock-1)/hnswExtractBlock)
	wg.Add(nw)
	for w := 0; w < nw; w++ {
		go func(w int) {
			defer wg.Done()
			ws := &b.workers[w]
			ws.arena = ws.arena[:0]
			for {
				lo := int(next.Add(hnswExtractBlock)) - hnswExtractBlock
				if lo >= n {
					return
				}
				hi := min(lo+hnswExtractBlock, n)
				for r := lo; r < hi; r++ {
					_, doc := c.row(r)
					vec, strBuf, hasVec, err := extractVectorFromJSON(e.colPtr, doc, ws.parse, ws.str)
					ws.parse = vec
					ws.str = strBuf
					c.rowErr[r] = err
					c.vecWorker[r] = -1
					if err != nil || !hasVec {
						continue
					}
					c.vecWorker[r] = int32(w)
					c.vecOff[r] = len(ws.arena)
					c.vecLen[r] = len(vec)
					ws.arena = append(ws.arena, vec...)
				}
			}
		}(w)
	}
	wg.Wait()

	b.ids = b.ids[:0]
	b.vecs = b.vecs[:0]
	for r := 0; r < n; r++ {
		if err := c.rowErr[r]; err != nil {
			return err
		}
		w := c.vecWorker[r]
		if w < 0 {
			continue
		}
		vec := b.workers[w].arena[c.vecOff[r] : c.vecOff[r]+c.vecLen[r]]
		if b.dim == 0 {
			b.dim = len(vec)
			e.meta.Dim = b.dim
		}
		if e.idx == nil {
			idx, err := hnsw.New(e.hnswConfig(b.dim, b.estRows))
			if err != nil {
				return err
			}
			e.idx = idx
		}
		if len(vec) != b.dim {
			return fmt.Errorf("vibedb: HNSW index %q dimension mismatch: expected %d, got %d", e.meta.Name, b.dim, len(vec))
		}
		key, _ := c.row(r)
		e.nextDocID++
		docID := e.nextDocID
		e.docIDToKey = append(e.docIDToKey, string(key))
		e.keyToDocID.Put(key, docID)
		b.ids = append(b.ids, docID)
		b.vecs = append(b.vecs, vec)
		if e.meta.RaBitQBits > 0 {
			b.rbqDocIDs = append(b.rbqDocIDs, docID)
			b.rbqVecs = append(b.rbqVecs, vec...)
		}
	}
	if len(b.ids) == 0 {
		return nil
	}
	if b.builder == nil {
		b.builder = e.idx.NewParallelBuilder(len(b.workers))
	}
	return b.builder.InsertBatch(b.ids, b.vecs)
}
