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
	"unicode/utf8"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldatetime"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/cores"
	"github.com/thesyncim/vibekit/orderedkey"
)

// widePrepThrottleBytes throttles outstanding preparations. All prepared
// blocks remain private to the transaction until validation at commit.
const widePrepThrottleBytes = 64 << 20

const maxWideCopyWorkers = 8

// A worker either prepares one block or publishes all blocks of one partition.
// Publication starts only after every preparation has returned its output.
type wideCopyTask struct {
	prepare *widePrepJob
	commit  *widePartitionBuf
}

type widePrepJob struct {
	prepared      durable.PreparedWideBlock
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
	pendingBatches       []*columnbatch.Batch
	pendingBatchKeys     [][]byte
	rowsFlushed          uint64
	wideNeedDupChk       bool
	pendingConflictArena []byte
	pendingConflictSpans []wideConflictSpan

	// The dispatcher reserves pendingBlocks in physical key order. Workers
	// return encoded blocks to their slots under resMu. Consumers wait for
	// inFlight == 0 before reading slots or recycling their backing storage.
	blockLease    *[]durable.PreparedWideBlock
	pendingBlocks []durable.PreparedWideBlock
	pendingBytes  int
	inFlight      int
	prepErr       error
	commitErr     error
}

// Conflict keys can span many input batches and exceed 32-bit offsets.
type wideConflictSpan struct {
	start, end int
}

type wideKeySpan struct {
	start, end uint32
}

type wideDynKind uint8

const (
	wideDynNone wideDynKind = iota
	wideDynJSON
	wideDynJSONB
	wideDynArray
)

type wideDynSpec struct {
	kind     wideDynKind
	elemKind arrayElemKind
	boolArr  bool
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
	colTyped       []typedColumn
	dynSpecs       []wideDynSpec
	inputForPhys   []int
	nullable       []bool
	pkPhysIdx      int
	pkType         columnbatch.ColType
	pkPhysIdxs     []int
	pkColKinds     []pkColKind
	pkTypes        []columnbatch.ColType
	partKeyPhysIdx int
	partKeyType    columnbatch.ColType
	clusterByCols  []int
	skipTextCols   []int
	now            time.Time

	firstBatch bool
	rowsTotal  int64
	bufIndex   bytemap.Table[uint32]
	bufs       []*widePartitionBuf
	numBuf     [64]byte
	valBuf     []byte
	dynScratch []byte
	discarded  bool
	flushed    bool

	// Bounded per-COPY worker pool for block preparation and publication.
	// Strictly stopped and wg.Wait()'d in flushAllLocked and discard().
	poolWorkers int
	jobCh       chan wideCopyTask
	poolWG      sync.WaitGroup
	poolStarted bool
	poolClosed  bool

	resMu     sync.Mutex
	resCond   *sync.Cond
	freeJobs  []*widePrepJob
	firstErr  error
	totFlight int
}

func isBoolArraySQLType(sqlType string) bool {
	up := strings.ToUpper(strings.TrimSpace(sqlType))
	if !strings.HasSuffix(up, "[]") {
		return false
	}
	base := strings.TrimSpace(up[:len(up)-2])
	return base == "BOOL" || base == "BOOLEAN"
}

func classifyWideDynCol(f *schemaFieldMeta) (wideDynSpec, bool) {
	if f.ExactNumeric && (store.SchemaType(f.Types)&store.SchemaNumber) != 0 {
		return wideDynSpec{}, false
	}
	if isVectorSQLType(f.SQLType) {
		return wideDynSpec{}, false
	}
	up := strings.ToUpper(strings.TrimSpace(f.SQLType))
	if up == "JSON" {
		return wideDynSpec{kind: wideDynJSON}, true
	}
	if up == "JSONB" {
		return wideDynSpec{kind: wideDynJSONB}, true
	}
	st := store.SchemaType(f.Types) &^ store.SchemaNull
	switch st {
	case store.SchemaArray:
		if strings.TrimSpace(f.SQLType) == "" {
			return wideDynSpec{kind: wideDynArray, elemKind: arrElemAuto}, true
		}
		ek := classifyArraySQLType(f.SQLType)
		ba := isBoolArraySQLType(f.SQLType)
		if ek == arrElemNone && !ba {
			return wideDynSpec{}, false
		}
		return wideDynSpec{
			kind:     wideDynArray,
			elemKind: ek,
			boolArr:  ba,
		}, true
	case store.SchemaObject, store.SchemaObject | store.SchemaArray:
		return wideDynSpec{kind: wideDynJSONB}, true
	default:
		return wideDynSpec{}, false
	}
}

func resolveWideCopyPKs(
	tbl *table,
	layout transactionTableLayout,
	cols []columnbatch.ColSpec,
) (pkPhysIdxs []int, pkColKinds []pkColKind, pkTypes []columnbatch.ColType, ok bool) {
	meta := tbl.meta
	if len(meta.PrimaryKeys) > 1 {
		if len(meta.PrimaryKeys) > compositePKMaxCols {
			return nil, nil, nil, false
		}
		n := len(meta.PrimaryKeys)
		pkPhysIdxs = make([]int, n)
		pkColKinds = make([]pkColKind, n)
		pkTypes = make([]columnbatch.ColType, n)
		for k, ptr := range meta.PrimaryKeys {
			name, okName := unescapeTopLevelPointerKey(ptr)
			if !okName {
				return nil, nil, nil, false
			}
			pi := findColumnarColIndex(cols, name)
			if pi < 0 {
				return nil, nil, nil, false
			}
			kind := resolvePKColKind(tbl, ptr, name)
			ct := cols[pi].Type
			switch kind {
			case pkKindInt64, pkKindInt4, pkKindInt2:
				if ct != columnbatch.TypeInt64 {
					return nil, nil, nil, false
				}
			case pkKindUUID, pkKindText:
				if ct != columnbatch.TypeBytes {
					return nil, nil, nil, false
				}
			case pkKindBool:
				if ct != columnbatch.TypeBool {
					return nil, nil, nil, false
				}
			default:
				return nil, nil, nil, false
			}
			pkPhysIdxs[k] = pi
			pkColKinds[k] = kind
			pkTypes[k] = ct
		}
		return pkPhysIdxs, pkColKinds, pkTypes, true
	}
	pkName := layout.copyPrimaryName()
	pi := findColumnarColIndex(cols, pkName)
	if pi < 0 {
		return nil, nil, nil, false
	}
	return []int{pi}, []pkColKind{resolvePKColKind(tbl, layout.primaryKey, pkName)}, []columnbatch.ColType{cols[pi].Type}, true
}

func columnarSpecsMatch(a, b []columnbatch.ColSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Type != b[i].Type {
			return false
		}
	}
	return true
}

func (db *database) isWideCopyChildEligibleLocked(childName string, parentCols []columnbatch.ColSpec) bool {
	ctbl := db.tables.get(childName)
	if ctbl == nil || ctbl.meta == nil || !ctbl.isColumnar() {
		return false
	}
	if len(ctbl.columnarCols) == 0 {
		if err := ctbl.initColumnarLayout(); err != nil {
			return false
		}
	}
	if !columnarSpecsMatch(parentCols, ctbl.columnarCols) {
		return false
	}
	return ctbl.meta.tableCaps().Has(wideColumnarCopyRequiredCaps)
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
	if existing := t.tables.get(layout.name); existing != nil &&
		(existing.writes.Spill() != nil || existing.writes.count() > 0 ||
			existing.copyWide != nil || existing.copySlab != nil || existing.bulkStream != nil) {
		return nil, false, nil
	}

	var input copyInputColumns
	if !input.init(cols) {
		return nil, false, nil
	}
	pkPhysIdxs, pkColKinds, pkTypes, pkOK := resolveWideCopyPKs(tbl, layout, tbl.columnarCols)
	if !pkOK {
		return nil, false, nil
	}
	nCols := len(tbl.columnarCols)
	isPKCol := make([]bool, nCols)
	for _, pi := range pkPhysIdxs {
		isPKCol[pi] = true
	}
	inputForPhys := make([]int, nCols)
	nullable := make([]bool, nCols)
	colTypes := make([]columnbatch.ColType, nCols)
	colTyped := make([]typedColumn, nCols)
	var dynSpecs []wideDynSpec
	matched := 0
	for pi, spec := range tbl.columnarCols {
		if fields[pi].GeneratedExpr != "" || fields[pi].Identity != "" {
			return nil, false, nil
		}
		colTypes[pi] = spec.Type
		tk, dim := classifyTypedSQLType(fields[pi].SQLType)
		if tk == typedNumeric && dim == 0 {
			tk = typedNone
		}
		if tk == typedOID {
			return nil, false, nil
		}
		colTyped[pi] = typedColumn{key: spec.Name, kind: tk, dim: dim}
		if spec.Type == columnbatch.TypeDynamic {
			ds, okDyn := classifyWideDynCol(&fields[pi])
			if !okDyn {
				return nil, false, nil
			}
			if dynSpecs == nil {
				dynSpecs = make([]wideDynSpec, nCols)
			}
			dynSpecs[pi] = ds
		}
		inIdx := input.position(spec.Name)
		if inIdx < 0 {
			inputForPhys[pi] = -1
			if isPKCol[pi] || fields[pi].DefaultSQL != "" || fields[pi].Required ||
				(store.SchemaType(fields[pi].Types)&store.SchemaNull) == 0 {
				return nil, false, nil
			}
		} else {
			inputForPhys[pi] = inIdx
			matched++
		}
		nullable[pi] = !isPKCol[pi] && !fields[pi].Required &&
			(store.SchemaType(fields[pi].Types)&store.SchemaNull) != 0
	}
	if matched != len(cols) {
		return nil, false, nil
	}
	for _, pi := range pkPhysIdxs {
		if inputForPhys[pi] < 0 {
			return nil, false, nil
		}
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
		for i := range pm.Children {
			if !db.isWideCopyChildEligibleLocked(pm.Children[i].Name, tbl.columnarCols) {
				return nil, false, nil
			}
		}
		if pm.DefaultChild != "" && !db.isWideCopyChildEligibleLocked(pm.DefaultChild, tbl.columnarCols) {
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
	nowTime := time.Now().UTC()
	if clk := c.sqlClock(); clk.Statement != 0 {
		nowTime = time.UnixMicro(clk.Statement).UTC()
	} else if clk.Transaction != 0 {
		nowTime = time.UnixMicro(clk.Transaction).UTC()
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
		colTyped:       colTyped,
		dynSpecs:       dynSpecs,
		inputForPhys:   inputForPhys,
		nullable:       nullable,
		pkPhysIdx:      pkPhysIdxs[0],
		pkType:         pkTypes[0],
		pkPhysIdxs:     pkPhysIdxs,
		pkColKinds:     pkColKinds,
		pkTypes:        pkTypes,
		partKeyPhysIdx: partKeyPhysIdx,
		partKeyType:    partKeyType,
		clusterByCols:  clusterByCols,
		skipTextCols:   skipTextCols,
		now:            nowTime,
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
	if w.isPartitioned && !w.db.isWideCopyChildEligibleLocked(partName, w.specs) {
		return nil, fmt.Errorf("vibedb: partition %q is incompatible with wide columnar COPY", partName)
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
		rawBytes := cb.BytesAt(row)
		if isTemporalPartitionType(w.pm.KeyType) {
			noTZ := w.partKeyPhysIdx >= 0 && w.partKeyPhysIdx < len(w.colTyped) && w.colTyped[w.partKeyPhysIdx].kind == typedTimestamp
			if noTZ {
				out, err := w.canonicalizeWideBytes(&w.colTyped[w.partKeyPhysIdx], rawBytes)
				if err != nil {
					return 0, "", false, err
				}
				if n, canon, ok := parseTimestampToNano(string(out)); ok {
					return n, canon, true, nil
				}
				return 0, "", false, fmt.Errorf("vibedb: invalid timestamp partition key %q", string(rawBytes))
			}
			raw := string(rawBytes)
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
		if w.partKeyPhysIdx >= 0 && w.partKeyPhysIdx < len(w.colTyped) {
			typed := &w.colTyped[w.partKeyPhysIdx]
			if typed.kind == typedUUID || typed.kind == typedBPChar || typed.kind == typedVarchar || typed.kind == typedName {
				var err error
				rawBytes, err = w.canonicalizeWideBytes(typed, rawBytes)
				if err != nil {
					return 0, "", false, err
				}
			}
		}
		return 0, string(rawBytes), false, nil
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
		var want store.SchemaType
		switch w.colTypes[pi] {
		case columnbatch.TypeInt64:
			want = store.SchemaInteger
		case columnbatch.TypeFloat64:
			want = store.SchemaNumber
		case columnbatch.TypeBool:
			want = store.SchemaBool
		case columnbatch.TypeBytes:
			want = store.SchemaString
		case columnbatch.TypeDynamic:
			if cols[inIdx].Kind != CopyColumnBytes {
				return fmt.Errorf("vibedb: unsupported COPY batch kind for dynamic column %q", w.specs[pi].Name)
			}
			continue
		default:
			return fmt.Errorf("vibedb: unsupported columnar COPY column type for %q", w.specs[pi].Name)
		}
		if err := validateCopyColumnKind(w.specs[pi].Name, want, cols[inIdx].Kind); err != nil {
			return err
		}
	}
	return nil
}

func (w *wideColumnarCopyWriter) canonicalizeWideBytes(typed *typedColumn, raw []byte) ([]byte, error) {
	switch typed.kind {
	case typedNone:
		return raw, nil
	case typedVarchar, typedBPChar:
		if !utf8.Valid(raw) {
			return nil, fmt.Errorf("vibedb: invalid UTF-8 in column %q", typed.key)
		}
		return typed.cutText(raw)
	case typedName:
		if !utf8.Valid(raw) {
			return nil, fmt.Errorf("vibedb: invalid UTF-8 in column %q", typed.key)
		}
		return sqlast.TruncatePGNameBytes(raw), nil
	case typedTimestamp, typedTimestampTZ:
		needUTC := typed.kind == typedTimestampTZ
		if sqldatetime.IsCanonicalTimestamptzASCII(raw) {
			return raw, nil
		}
		if len(raw) >= 19 && (!needUTC || (len(raw) > 19 && (raw[len(raw)-1] == 'Z' || bytes.IndexAny(raw[19:], "+-") >= 0))) {
			if out, ok := parseFastCanonicalTimestamp(w.valBuf[:0], raw, needUTC); ok {
				w.valBuf = out
				return out, nil
			}
		}
		out, err := appendCanonicalTypedText(w.valBuf[:0], typed, byteview.String(raw), w.now)
		if err != nil {
			return nil, err
		}
		w.valBuf = out
		return out, nil
	case typedUUID:
		if isCanonicalLowerUUID(raw) {
			return raw, nil
		}
		out, err := appendCanonicalTypedText(w.valBuf[:0], typed, byteview.String(raw), w.now)
		if err != nil {
			return nil, err
		}
		w.valBuf = out
		return out, nil
	case typedDate, typedTime, typedTimeTZ:
		out, err := appendCanonicalDateTime(w.valBuf[:0], typed, string(raw), w.now)
		if err != nil {
			return nil, err
		}
		w.valBuf = out
		return out, nil
	default:
		out, err := appendCanonicalTypedText(w.valBuf[:0], typed, byteview.String(raw), w.now)
		if err != nil {
			return nil, err
		}
		w.valBuf = out
		return out, nil
	}
}

func (w *wideColumnarCopyWriter) encodeCompositePK(pb *widePartitionBuf, cols []CopyColumnBatch, row int) (start, end uint32, err error) {
	kStart := len(pb.keyArena)
	for k, pi := range w.pkPhysIdxs {
		cb := &cols[w.inputForPhys[pi]]
		if cb.NullCount > 0 && cb.IsNull(row) {
			return 0, 0, fmt.Errorf("null value in column %q of relation %q violates not-null constraint", w.specs[pi].Name, w.parentName)
		}
		rem := w.limits.MaxKeyBytes - (len(pb.keyArena) - kStart)
		switch w.pkColKinds[k] {
		case pkKindInt64, pkKindInt4, pkKindInt2:
			v := cb.Ints[row]
			if !pkIntBoundsOK(w.pkColKinds[k], v) {
				return 0, 0, fmt.Errorf("integer out of range in primary key column %q", w.specs[pi].Name)
			}
			var tmp [16]byte
			enc := orderedkey.AppendInt64Ascending(tmp[:0], v)
			if len(enc) > rem {
				return 0, 0, durable.ErrKeyTooLarge
			}
			pb.keyArena = append(pb.keyArena, enc...)
		case pkKindUUID:
			raw := cb.BytesAt(row)
			if rem < 38 {
				return 0, 0, durable.ErrKeyTooLarge
			}
			var ok bool
			pb.keyArena, ok = appendCanonicalUUIDTextOrderedKey(pb.keyArena, raw, rem)
			if !ok {
				return 0, 0, fmt.Errorf("invalid input syntax for type uuid: %q", raw)
			}
		case pkKindText:
			raw := cb.BytesAt(row)
			if pi < len(w.colTyped) {
				raw, err = w.canonicalizeWideBytes(&w.colTyped[pi], raw)
				if err != nil {
					return 0, 0, err
				}
			}
			pb.keyArena, err = appendOrderedCopyPKBytes(pb.keyArena, raw, rem)
			if err != nil {
				return 0, 0, err
			}
		case pkKindBool:
			if rem < 1 {
				return 0, 0, durable.ErrKeyTooLarge
			}
			pb.keyArena, _ = orderedkey.AppendBool(pb.keyArena, cb.Bools[row], orderedkey.Ascending)
		default:
			return 0, 0, errors.New("vibedb: unsupported primary key type")
		}
	}
	return uint32(kStart), uint32(len(pb.keyArena)), nil
}

func (w *wideColumnarCopyWriter) encodePK(pb *widePartitionBuf, cols []CopyColumnBatch, row int) (start, end uint32, err error) {
	if len(w.pkPhysIdxs) > 1 {
		return w.encodeCompositePK(pb, cols, row)
	}
	cb := &cols[w.inputForPhys[w.pkPhysIdx]]
	if cb.NullCount > 0 && cb.IsNull(row) {
		return 0, 0, fmt.Errorf("null value in column %q of relation %q violates not-null constraint", w.specs[w.pkPhysIdx].Name, w.parentName)
	}
	kStart := len(pb.keyArena)
	switch w.pkType {
	case columnbatch.TypeInt64:
		pb.keyArena, err = appendOrderedCopyPKNumber(pb.keyArena, strconv.AppendInt(w.numBuf[:0], cb.Ints[row], 10), w.limits.MaxKeyBytes)
		if err != nil {
			return 0, 0, err
		}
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
		var pkNumBytes []byte
		if w.pkPhysIdx < len(w.colTyped) && w.colTyped[w.pkPhysIdx].kind == typedFloat4 {
			f32, ferr := normalizeFloat4Value(f, &w.colTyped[w.pkPhysIdx])
			if ferr != nil {
				return 0, 0, ferr
			}
			pkNumBytes = pginput.AppendFloat4(w.numBuf[:0], f32)
		} else {
			if f == 0 {
				f = 0
			}
			pkNumBytes = pginput.AppendFloat8(w.numBuf[:0], f)
		}
		pb.keyArena, err = appendOrderedCopyPKNumber(pb.keyArena, pkNumBytes, w.limits.MaxKeyBytes)
		if err != nil {
			return 0, 0, err
		}
	case columnbatch.TypeBool:
		if w.limits.MaxKeyBytes < 1 {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendBool(pb.keyArena, cb.Bools[row], orderedkey.Ascending)
	case columnbatch.TypeBytes:
		raw := cb.BytesAt(row)
		if w.pkPhysIdx < len(w.colTyped) {
			raw, err = w.canonicalizeWideBytes(&w.colTyped[w.pkPhysIdx], raw)
			if err != nil {
				return 0, 0, err
			}
		}
		pb.keyArena, err = appendOrderedCopyPKBytes(pb.keyArena, raw, w.limits.MaxKeyBytes)
		if err != nil {
			return 0, 0, err
		}
	default:
		return 0, 0, errors.New("vibedb: unsupported primary key type")
	}
	return uint32(kStart), uint32(len(pb.keyArena)), nil
}

func (pb *widePartitionBuf) addSeenKey(curKey []byte) error {
	if pb.seenKeys == nil {
		pb.seenKeys = bytemap.NewSet(max(pb.wb.Rows*2, 1024))
	}
	if !pb.seenKeys.Add(curKey) {
		return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
	}
	return nil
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
			if err := pb.addSeenKey(curKey); err != nil {
				return err
			}
		}
	} else if !pb.strictlyAsc {
		if err := pb.addSeenKey(curKey); err != nil {
			return err
		}
	}
	pb.prevKey = append(pb.prevKey[:0], curKey...)
	pb.keySpans = append(pb.keySpans, wideKeySpan{start: kStart, end: kEnd})
	return nil
}
