package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// widePendingFlushBytes caps buffered pre-encoded wide blocks per partition
// before flushing directly to disk via AppendColumnarWideBlocks so huge
// streaming COPY loads stay bounded in RAM.
const widePendingFlushBytes = 64 << 20

const maxWideCopyWorkers = 8

type widePrepJob struct {
	pb            *widePartitionBuf
	blkIdx        int
	wb            columnbatch.WideBatch
	keys          [][]byte
	keySpans      []wideKeySpan
	keyArena      []byte
	blockBase     uint64
	clusterByCols []int
	skipTextCols  []int
}

type widePrepResult struct {
	blkIdx   int
	prepared durable.PreparedWideBlock
	err      error
}

type widePartitionBuf struct {
	tableName            string
	table                *table
	wb                   columnbatch.WideBatch
	keys                 [][]byte
	keySpans             []wideKeySpan
	keyArena             []byte
	prevKey              []byte
	strictlyAsc          bool
	seenKeys             *bytemap.Set
	hadExisting          bool
	flushCount           int
	needsSeal            bool
	pendingBlocks        []durable.PreparedWideBlock
	pendingBytes         int
	rowsFlushed          uint64
	flushedToDisk        bool
	wideNeedDupChk       bool
	wideBuilder          storeio.ColumnarWideLeafBuilder
	pendingConflictArena []byte
	pendingConflictSpans []wideKeySpan

	// Pipelined async PrepareColumnarWideBlock tracking (guarded by w.resMu).
	nextBlkIdx int
	inFlight   int
	readyPrep  []widePrepResult
	prepErr    error
}

type wideKeySpan struct {
	start, end uint32
}

type wideColumnarCopyWriter struct {
	ctx           context.Context
	db            *database
	tx            *tx
	state         *txTable
	parentName    string
	parentTable   *table
	isPartitioned bool
	pm            *tablePartitionMeta
	limits        durable.Options

	specs          []columnbatch.ColSpec
	colTypes       []columnbatch.ColType
	inputForPhys   []int
	nullable       []bool
	pkPhysIdx      int
	pkType         columnbatch.ColType
	partKeyPhysIdx int
	partKeyType    columnbatch.ColType
	clusterByCols  []int
	skipTextCols   []int

	firstBatch bool
	rowsTotal  int64
	bufIndex   bytemap.Table[uint32]
	bufs       []*widePartitionBuf
	numBuf     [64]byte
	discarded  bool
	flushed    bool

	// Bounded per-COPY worker pool for pipelined PrepareColumnarWideBlock.
	// Strictly stopped and wg.Wait()'d in flushAllLocked and discard().
	poolWorkers int
	jobCh       chan *widePrepJob
	poolWG      sync.WaitGroup
	poolStarted bool
	poolClosed  bool

	resMu     sync.Mutex
	resCond   *sync.Cond
	freeJobs  []*widePrepJob
	firstErr  error
	totFlight int
}

func (s *Session) beginWideColumnarCopyLocked(
	ctx context.Context,
	t *tx,
	layout transactionTableLayout,
	cols []string,
) (*wideColumnarCopyWriter, bool, error) {
	c := s.conn
	db := c.db
	tbl := layout.incarnation
	if tbl == nil || tbl.meta == nil || !tbl.isColumnar() {
		return nil, false, nil
	}
	if len(tbl.columnarCols) == 0 {
		if err := tbl.initColumnarLayout(); err != nil {
			return nil, false, nil
		}
	}
	meta := tbl.meta
	fields := meta.Schema.Fields
	if len(fields) != len(tbl.columnarCols) {
		return nil, false, nil
	}
	for i := range fields {
		if fields[i].GeneratedExpr != "" || fields[i].Identity != "" {
			return nil, false, nil
		}
		if tbl.columnarCols[i].Type == columnbatch.TypeDynamic {
			return nil, false, nil
		}
	}
	if existing := t.tables.get(layout.name); existing != nil && (existing.writes.spill != nil || existing.writes.count() > 0 || existing.copyWide != nil) {
		return nil, false, nil
	}

	var input copyInputColumns
	if !input.init(cols) {
		return nil, false, nil
	}
	pkName := layout.copyPrimaryName()
	nCols := len(tbl.columnarCols)
	inputForPhys := make([]int, nCols)
	nullable := make([]bool, nCols)
	colTypes := make([]columnbatch.ColType, nCols)
	pkPhysIdx := -1
	matched := 0
	for pi, spec := range tbl.columnarCols {
		colTypes[pi] = spec.Type
		inIdx := input.position(spec.Name)
		if inIdx < 0 {
			inputForPhys[pi] = -1
			if spec.Name == pkName || fields[pi].DefaultSQL != "" || fields[pi].Required ||
				(store.SchemaType(fields[pi].Types)&store.SchemaNull) == 0 {
				return nil, false, nil
			}
		} else {
			inputForPhys[pi] = inIdx
			matched++
		}
		if spec.Name == pkName {
			pkPhysIdx = pi
		}
		nullable[pi] = spec.Name != pkName && !fields[pi].Required &&
			(store.SchemaType(fields[pi].Types)&store.SchemaNull) != 0
	}
	if matched != len(cols) || pkPhysIdx < 0 || inputForPhys[pkPhysIdx] < 0 {
		return nil, false, nil
	}

	isPartitioned := meta.Partitioning.isParent()
	partKeyPhysIdx := -1
	var partKeyType columnbatch.ColType
	var pm *tablePartitionMeta
	if isPartitioned {
		pm = meta.Partitioning
		pkc := strings.TrimPrefix(pm.KeyColumn, "/")
		partKeyPhysIdx = findColumnarColIndex(tbl.columnarCols, pkc)
		if partKeyPhysIdx < 0 || inputForPhys[partKeyPhysIdx] < 0 {
			return nil, false, nil
		}
		partKeyType = tbl.columnarCols[partKeyPhysIdx].Type
		if partKeyType != columnbatch.TypeInt64 && partKeyType != columnbatch.TypeBytes {
			return nil, false, nil
		}
	}

	var clusterByCols []int
	var skipTextCols []int
	if pm != nil {
		for _, cn := range pm.ClusterBy {
			if idx := findColumnarColIndex(tbl.columnarCols, cn); idx >= 0 {
				clusterByCols = append(clusterByCols, idx)
			}
		}
		for _, cn := range pm.SkipColumns {
			if idx := findColumnarColIndex(tbl.columnarCols, cn); idx >= 0 {
				if tbl.columnarCols[idx].Type == columnbatch.TypeBytes {
					skipTextCols = append(skipTextCols, idx)
				}
			}
		}
	}
	if len(clusterByCols) == 0 {
		clusterByCols = []int{pkPhysIdx}
	}
	if len(skipTextCols) == 0 {
		for i := range tbl.columnarCols {
			if tbl.columnarCols[i].Type == columnbatch.TypeBytes {
				skipTextCols = append(skipTextCols, i)
			}
		}
	}

	state, err := t.copyTableLocked(layout, false)
	if err != nil {
		return nil, false, err
	}
	ww := &wideColumnarCopyWriter{
		ctx:            ctx,
		db:             db,
		tx:             t,
		state:          state,
		parentName:     layout.name,
		parentTable:    tbl,
		isPartitioned:  isPartitioned,
		pm:             pm,
		limits:         layout.limits,
		specs:          tbl.columnarCols,
		colTypes:       colTypes,
		inputForPhys:   inputForPhys,
		nullable:       nullable,
		pkPhysIdx:      pkPhysIdx,
		pkType:         tbl.columnarCols[pkPhysIdx].Type,
		partKeyPhysIdx: partKeyPhysIdx,
		partKeyType:    partKeyType,
		clusterByCols:  clusterByCols,
		skipTextCols:   skipTextCols,
		firstBatch:     true,
		poolWorkers:    min(max(cores.Count(), 1), maxWideCopyWorkers),
	}
	ww.resCond = sync.NewCond(&ww.resMu)
	state.copyWide = ww
	return ww, true, nil
}

func (w *wideColumnarCopyWriter) getOrCreateBufLocked(partName string) (*widePartitionBuf, error) {
	if idx, ok := w.bufIndex.GetString(partName); ok {
		return w.bufs[idx], nil
	}
	tbl := w.db.tables.get(partName)
	if tbl == nil {
		return nil, fmt.Errorf("%w: partition %q", ErrTableNotFound, partName)
	}
	hadExisting := tbl.collection != nil && !tbl.collection.IsEmpty()
	pb := &widePartitionBuf{
		tableName:   partName,
		table:       tbl,
		strictlyAsc: true,
		hadExisting: hadExisting,
	}
	pb.wb.ResetSchema(w.specs...)
	w.bufIndex.PutString(partName, uint32(len(w.bufs)))
	w.bufs = append(w.bufs, pb)
	return pb, nil
}

func (w *wideColumnarCopyWriter) resolvePartitionKey(cols []CopyColumnBatch, row int) (kNum int64, kStr string, isNum bool, err error) {
	cb := &cols[w.inputForPhys[w.partKeyPhysIdx]]
	if cb.NullCount > 0 && cb.IsNull(row) {
		return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(w.pm.KeyColumn, "/"))
	}
	switch w.partKeyType {
	case columnbatch.TypeInt64:
		return cb.Ints[row], "", true, nil
	case columnbatch.TypeBytes:
		raw := string(cb.BytesAt(row))
		if isTemporalPartitionType(w.pm.KeyType) {
			if n, canon, ok := parseTimestampToNano(raw); ok {
				return n, canon, true, nil
			}
			// Handle short PG offsets like "+00" / "-05" emitted by COPY TEXT/CSV.
			for _, layout := range [...]string{
				"2006-01-02 15:04:05.999999999-07",
				"2006-01-02 15:04:05-07",
			} {
				if parsed, perr := time.Parse(layout, strings.TrimSpace(raw)); perr == nil {
					utc := parsed.UTC()
					return utc.UnixNano(), utc.Format(time.RFC3339Nano), true, nil
				}
			}
			return 0, "", false, fmt.Errorf("vibedb: invalid timestamp partition key %q", raw)
		}
		return 0, raw, false, nil
	default:
		return 0, "", false, errors.New("vibedb: unsupported partition key column type in COPY")
	}
}

func (w *wideColumnarCopyWriter) validateBatchKinds(cols []CopyColumnBatch) error {
	for pi := range w.specs {
		inIdx := w.inputForPhys[pi]
		if inIdx < 0 {
			continue
		}
		if inIdx >= len(cols) {
			return fmt.Errorf("vibedb: COPY batch missing column %q", w.specs[pi].Name)
		}
		cb := &cols[inIdx]
		switch w.colTypes[pi] {
		case columnbatch.TypeInt64:
			if cb.Kind != CopyColumnInt64 {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		case columnbatch.TypeFloat64:
			if cb.Kind != CopyColumnFloat64 && cb.Kind != CopyColumnInt64 {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		case columnbatch.TypeBool:
			if cb.Kind != CopyColumnBool {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		case columnbatch.TypeBytes:
			if cb.Kind != CopyColumnBytes {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		default:
			return fmt.Errorf("vibedb: unsupported columnar COPY column type for %q", w.specs[pi].Name)
		}
	}
	return nil
}

func (w *wideColumnarCopyWriter) encodePK(pb *widePartitionBuf, cols []CopyColumnBatch, row int) (start, end uint32, err error) {
	cb := &cols[w.inputForPhys[w.pkPhysIdx]]
	if cb.NullCount > 0 && cb.IsNull(row) {
		return 0, 0, fmt.Errorf("null value in column %q of relation %q violates not-null constraint", w.specs[w.pkPhysIdx].Name, w.parentName)
	}
	kStart := len(pb.keyArena)
	switch w.pkType {
	case columnbatch.TypeInt64:
		nb := strconv.AppendInt(w.numBuf[:0], cb.Ints[row], 10)
		size, ok := orderedkey.NumberEncodedSize(nb)
		if !ok {
			return 0, 0, errors.New("vibedb: invalid integer primary key")
		}
		if size > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendNumber(pb.keyArena, nb, orderedkey.Ascending)
	case columnbatch.TypeFloat64:
		var f float64
		if cb.Kind == CopyColumnInt64 {
			f = float64(cb.Ints[row])
		} else {
			f = cb.Floats[row]
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, 0, errors.New("vibedb: invalid float primary key")
		}
		nb := pginput.AppendFloat8(w.numBuf[:0], f)
		size, ok := orderedkey.NumberEncodedSize(nb)
		if !ok {
			return 0, 0, errors.New("vibedb: invalid float primary key")
		}
		if size > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendNumber(pb.keyArena, nb, orderedkey.Ascending)
	case columnbatch.TypeBool:
		if w.limits.MaxKeyBytes < 1 {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendBool(pb.keyArena, cb.Bools[row], orderedkey.Ascending)
	case columnbatch.TypeBytes:
		raw := cb.BytesAt(row)
		if len(raw)+2 > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendString(pb.keyArena, raw, orderedkey.Ascending)
		if len(pb.keyArena)-kStart > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
	default:
		return 0, 0, errors.New("vibedb: unsupported primary key type")
	}
	return uint32(kStart), uint32(len(pb.keyArena)), nil
}

func (pb *widePartitionBuf) checkAndRecordKey(kStart, kEnd uint32) error {
	curKey := pb.keyArena[kStart:kEnd]
	if pb.strictlyAsc && len(pb.prevKey) > 0 {
		cmp := bytes.Compare(pb.prevKey, curKey)
		if cmp == 0 {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
		}
		if cmp > 0 {
			pb.strictlyAsc = false
			if pb.seenKeys == nil {
				pb.seenKeys = bytemap.NewSet(max(pb.wb.Rows*2, 1024))
			}
			for _, sp := range pb.keySpans {
				pb.seenKeys.Add(pb.keyArena[sp.start:sp.end])
			}
			if pb.flushCount > 0 {
				pb.wideNeedDupChk = true
			}
			if !pb.seenKeys.Add(curKey) {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
			}
		}
	} else if !pb.strictlyAsc {
		if pb.seenKeys == nil {
			pb.seenKeys = bytemap.NewSet(max(pb.wb.Rows*2, 1024))
		}
		if !pb.seenKeys.Add(curKey) {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
		}
	}
	pb.prevKey = append(pb.prevKey[:0], curKey...)
	pb.keySpans = append(pb.keySpans, wideKeySpan{start: kStart, end: kEnd})
	return nil
}
