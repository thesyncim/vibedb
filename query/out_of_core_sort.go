package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
)

// OOCGermanRow pairs a German-style prefix-normalized string key with an int64
// payload value. Comparing Prefix4 resolves ~98% of string compares in 1 CPU
// instruction before touching full UTF-8 bytes.
type OOCGermanRow struct {
	Prefix4 uint32 // big-endian first 4 bytes (zero-padded)
	Key     string
	Val     int64
}

// MakeOOCGermanRow builds an OOCGermanRow computing the normalized big-endian Prefix4.
func MakeOOCGermanRow(key string, val int64) OOCGermanRow {
	var p [4]byte
	copy(p[:], key)
	return OOCGermanRow{
		Prefix4: binary.BigEndian.Uint32(p[:]),
		Key:     key,
		Val:     val,
	}
}

func compareOOCGermanRow(a, b OOCGermanRow) int {
	if a.Prefix4 != b.Prefix4 {
		if a.Prefix4 < b.Prefix4 {
			return -1
		}
		return 1
	}
	if c := bytes.Compare([]byte(a.Key), []byte(b.Key)); c != 0 {
		return c
	}
	if a.Val < b.Val {
		return -1
	}
	if a.Val > b.Val {
		return 1
	}
	return 0
}

func oocEncodeGStrColumnar(dst []byte, rows []OOCGermanRow) []byte {
	n := len(rows)
	strBytes := 0
	for i := range n {
		strBytes += len(rows[i].Key)
	}
	// Layout: len(u32)[n] | prefix4(u32)[n] | val(i64)[n] | strBytes
	need := n*16 + strBytes
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	lOff, pOff, vOff, sOff := 0, n*4, n*8, n*16
	for i := range n {
		binary.LittleEndian.PutUint32(dst[lOff+i*4:], uint32(len(rows[i].Key)))
		binary.LittleEndian.PutUint32(dst[pOff+i*4:], rows[i].Prefix4)
		binary.LittleEndian.PutUint64(dst[vOff+i*8:], uint64(rows[i].Val))
		sOff += copy(dst[sOff:], rows[i].Key)
	}
	return dst
}

func oocDecodeGStrColumnar(src []byte, rows uint32, dst *[]OOCGermanRow) error {
	n := int(rows)
	hdr := uint64(n) * 16
	if hdr > uint64(len(src)) {
		return ErrOOCSpillCorrupt
	}
	out := (*dst)[:0]
	if cap(out) < n {
		out = make([]OOCGermanRow, n)
	} else {
		out = out[:n]
	}
	lOff, pOff, vOff, sOff := 0, n*4, n*8, int(hdr)
	for i := range n {
		sLen := int(binary.LittleEndian.Uint32(src[lOff+i*4:]))
		if sLen < 0 || sOff+sLen > len(src) {
			return ErrOOCSpillCorrupt
		}
		out[i] = OOCGermanRow{
			Prefix4: binary.LittleEndian.Uint32(src[pOff+i*4:]),
			Key:     string(src[sOff : sOff+sLen]),
			Val:     int64(binary.LittleEndian.Uint64(src[vOff+i*8:])),
		}
		sOff += sLen
	}
	if sOff != len(src) {
		return ErrOOCSpillCorrupt
	}
	*dst = out
	return nil
}

// oocLoserTree is a power-of-two Knuth tournament loser tree for O(log k)
// k-way streaming merge (tree[0] holds the current winner index; -1 represents
// an exhausted run that always loses). Zero rebuilds needed on exhaustion.
type oocLoserTree struct {
	tree []int
	less func(i, j int) bool
	k    int
	m    int // smallest power of 2 >= k
}

func newOOCLoserTree(k int, less func(i, j int) bool) oocLoserTree {
	m := 1
	for m < k {
		m <<= 1
	}
	lt := oocLoserTree{
		tree: make([]int, m),
		less: less,
		k:    k,
		m:    m,
	}
	for i := range m {
		lt.tree[i] = -1
	}
	return lt
}

func (lt *oocLoserTree) init(active []bool) {
	if lt.k == 0 {
		lt.tree[0] = -1
		return
	}
	if lt.k == 1 {
		if active[0] {
			lt.tree[0] = 0
		} else {
			lt.tree[0] = -1
		}
		return
	}
	w := make([]int, lt.m*2)
	for i := range lt.m {
		if i < lt.k && active[i] {
			w[lt.m+i] = i
		} else {
			w[lt.m+i] = -1
		}
	}
	for p := lt.m - 1; p >= 1; p-- {
		a, b := w[p*2], w[p*2+1]
		if a == -1 {
			w[p] = b
			lt.tree[p] = -1
		} else if b == -1 {
			w[p] = a
			lt.tree[p] = -1
		} else if lt.less(a, b) {
			w[p] = a
			lt.tree[p] = b
		} else {
			w[p] = b
			lt.tree[p] = a
		}
	}
	lt.tree[0] = w[1]
}

func (lt *oocLoserTree) adjust(s int, isActive bool) {
	winner := -1
	if isActive {
		winner = s
	}
	if lt.k <= 1 {
		lt.tree[0] = winner
		return
	}
	t := (s + lt.m) >> 1
	for t > 0 {
		occ := lt.tree[t]
		if winner == -1 || (occ != -1 && lt.less(occ, winner)) {
			winner, lt.tree[t] = occ, winner
		}
		t >>= 1
	}
	lt.tree[0] = winner
}

func (lt *oocLoserTree) winner() int {
	if len(lt.tree) == 0 {
		return -1
	}
	return lt.tree[0]
}

type oocExternalSortSpec[T any] struct {
	kind         uint8
	blockRows    int
	maxFanIn     int
	fixedRunRows int // >0 for fixed-width rows (ExternalSortInt64)
	initBufCap   int
	rowEstBytes  func(T) int64
	compare      func(a, b T) int
	encode       func(dst []byte, rows []T) []byte
	decode       func(src []byte, count uint32, dst *[]T) error
	mergeLess    func(a, b T) bool
}

func (store *OOCSpillStore) externalSortGeneric(
	spec oocExternalSortSpec[OOCRowKV],
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCRowKV),
) (st OOCExecStats, err error) {
	return externalSortImpl(store, spec, stream, emit)
}

func externalSortImpl[T any](
	store *OOCSpillStore,
	spec oocExternalSortSpec[T],
	stream func(yield func(T) bool) error,
	emit func(T),
) (st OOCExecStats, err error) {
	budget := store.budget
	st.BudgetLimit = budget.Limit()
	rawBefore := store.rawBytes.Load()
	diskBefore := store.storedBytes.Load()
	defer func() {
		st.SpillBytesRaw = store.rawBytes.Load() - rawBefore
		st.SpillBytesDisk = store.storedBytes.Load() - diskBefore
		st.PeakBudgetUsed = budget.Peak()
		st.ActiveFiles = store.Stats().ActiveFiles
	}()

	runLimitBytes := (budget.Limit() * 3) / 4
	if spec.fixedRunRows > 0 {
		runLimitBytes = int64(spec.fixedRunRows) * 16
	}
	if !budget.Reserve(runLimitBytes) {
		return st, ErrOOCBudgetExceeded
	}
	runHeld := true
	releaseRun := func() {
		if runHeld {
			budget.Release(runLimitBytes)
			runHeld = false
		}
	}
	defer releaseRun()

	buf := make([]T, 0, spec.initBufCap)
	var bufBytes int64
	var runs []*OOCSpillFile
	defer func() {
		for _, f := range runs {
			if f != nil {
				_ = f.Remove()
			}
		}
	}()

	var ws oocSpillWriteScratch
	var runRaw []byte
	writeChunked := func(f *OOCSpillFile, rows []T) error {
		for s := 0; s < len(rows); s += spec.blockRows {
			e := min(s+spec.blockRows, len(rows))
			runRaw = spec.encode(runRaw[:0], rows[s:e])
			if err := f.writeBlockScratch(spec.kind, uint32(e-s), runRaw, &ws); err != nil {
				return err
			}
		}
		return nil
	}
	flushRun := func() error {
		if len(buf) == 0 {
			return nil
		}
		budget.RecordSpill()
		st.Spilled = true
		slices.SortFunc(buf, spec.compare)
		f, err := store.CreateFile()
		if err != nil {
			return err
		}
		if err := writeChunked(f, buf); err != nil {
			_ = f.Remove()
			return err
		}
		runs = append(runs, f)
		buf = buf[:0]
		bufBytes = 0
		return nil
	}

	var spErr error
	err = stream(func(row T) bool {
		st.RowsIn++
		if spec.fixedRunRows > 0 {
			buf = append(buf, row)
			if len(buf) >= spec.fixedRunRows {
				if e := flushRun(); e != nil {
					spErr = e
					return false
				}
			}
			return true
		}
		est := spec.rowEstBytes(row)
		if len(buf) > 0 && bufBytes+est > runLimitBytes {
			if e := flushRun(); e != nil {
				spErr = e
				return false
			}
		}
		buf = append(buf, row)
		bufBytes += est
		return true
	})
	if err != nil {
		return st, err
	}
	if spErr != nil {
		return st, spErr
	}

	// Single-run zero-spill fast path.
	if !st.Spilled {
		slices.SortFunc(buf, spec.compare)
		for _, r := range buf {
			emit(r)
			st.RowsOut++
		}
		return st, nil
	}

	if err := flushRun(); err != nil {
		return st, err
	}
	buf = nil
	releaseRun()

	// Multi-pass k-way loser-tree merge strictly within budget.
	maxFanIn := max(2, min(spec.maxFanIn, int(budget.Limit()/oocDefaultBlockBytes)))
	for len(runs) > maxFanIn {
		st.MergePasses++
		group := runs[:maxFanIn]
		runs = runs[maxFanIn:]
		outFile, err := store.CreateFile()
		if err != nil {
			for _, f := range group {
				_ = f.Remove()
			}
			return st, err
		}
		var chunk []T
		var wErr error
		mErr := mergeRunsImpl(store, group, spec.kind, spec.decode, spec.mergeLess, func(r T) {
			if wErr != nil {
				return
			}
			chunk = append(chunk, r)
			if len(chunk) >= spec.blockRows {
				runRaw = spec.encode(runRaw[:0], chunk)
				wErr = outFile.writeBlockScratch(spec.kind, uint32(len(chunk)), runRaw, &ws)
				chunk = chunk[:0]
			}
		})
		for _, f := range group {
			_ = f.Remove()
		}
		if mErr != nil || wErr != nil {
			_ = outFile.Remove()
			if mErr != nil {
				return st, mErr
			}
			return st, wErr
		}
		if len(chunk) > 0 {
			runRaw = spec.encode(runRaw[:0], chunk)
			if err := outFile.writeBlockScratch(spec.kind, uint32(len(chunk)), runRaw, &ws); err != nil {
				_ = outFile.Remove()
				return st, err
			}
		}
		runs = append(runs, outFile)
	}

	st.MergePasses++
	mErr := mergeRunsImpl(store, runs, spec.kind, spec.decode, spec.mergeLess, func(r T) {
		emit(r)
		st.RowsOut++
	})
	for i, f := range runs {
		if f != nil {
			_ = f.Remove()
			runs[i] = nil
		}
	}
	return st, mErr
}

func mergeRunsImpl[T any](
	store *OOCSpillStore,
	runs []*OOCSpillFile,
	kind uint8,
	decode func(src []byte, count uint32, dst *[]T) error,
	less func(a, b T) bool,
	emit func(T),
) error {
	k := len(runs)
	if k == 0 {
		return nil
	}
	type runCursor struct {
		rd   oocBlockReader
		rows []T
		pos  int
		done bool
	}
	mem := min(int64(k)*64<<10, store.budget.Limit())
	if !store.budget.Reserve(mem) {
		return ErrOOCBudgetExceeded
	}
	defer store.budget.Release(mem)

	cursors := make([]runCursor, k)
	active := make([]bool, k)
	refill := func(i int) error {
		c := &cursors[i]
		cnt, data, err := c.rd.ReadNext(kind)
		if errors.Is(err, io.EOF) {
			c.done = true
			active[i] = false
			return nil
		}
		if err != nil {
			return err
		}
		if err := decode(data, cnt, &c.rows); err != nil {
			return err
		}
		c.pos = 0
		active[i] = len(c.rows) > 0
		c.done = !active[i]
		return nil
	}
	for i, f := range runs {
		if err := f.resetReader(&cursors[i].rd); err != nil {
			return err
		}
		if err := refill(i); err != nil {
			return err
		}
	}

	lt := newOOCLoserTree(k, func(i, j int) bool {
		ci, cj := &cursors[i], &cursors[j]
		return less(ci.rows[ci.pos], cj.rows[cj.pos])
	})
	lt.init(active)
	for {
		w := lt.winner()
		if w < 0 {
			return nil
		}
		c := &cursors[w]
		emit(c.rows[c.pos])
		c.pos++
		if c.pos >= len(c.rows) {
			if err := refill(w); err != nil {
				return err
			}
			if c.done {
				lt.adjust(w, false)
				continue
			}
		}
		lt.adjust(w, true)
	}
}

func compareOOCRowKV(a, b OOCRowKV) int {
	if a.Key != b.Key {
		if a.Key < b.Key {
			return -1
		}
		return 1
	}
	if a.Val < b.Val {
		return -1
	}
	if a.Val > b.Val {
		return 1
	}
	return 0
}

// ExternalSortInt64 sorts an arbitrary-size stream of OOCRowKV ascending by
// (Key, Val) strictly inside store.Budget(), using a zero-spill fast path for
// single runs and multi-pass k-way loser-tree merge over VQS1 runs otherwise.
func (store *OOCSpillStore) ExternalSortInt64(
	stream func(yield func(OOCRowKV) bool) error,
	emit func(OOCRowKV),
) (OOCExecStats, error) {
	runRows := max(128, int((store.budget.Limit()*3/4)/16))
	var ks, vs []int64
	return store.externalSortGeneric(oocExternalSortSpec[OOCRowKV]{
		kind:         vqs1KindSortI64,
		blockRows:    4096,
		maxFanIn:     64,
		fixedRunRows: runRows,
		initBufCap:   runRows,
		compare:      compareOOCRowKV,
		mergeLess: func(a, b OOCRowKV) bool {
			if a.Key != b.Key {
				return a.Key < b.Key
			}
			return a.Val < b.Val
		},
		encode: func(dst []byte, rows []OOCRowKV) []byte {
			ks = ks[:0]
			vs = vs[:0]
			for _, r := range rows {
				ks = append(ks, r.Key)
				vs = append(vs, r.Val)
			}
			return oocEncodeKVColumnar(dst, ks, vs)
		},
		decode: func(src []byte, count uint32, dst *[]OOCRowKV) error {
			if err := oocDecodeKVColumnar(src, count, &ks, &vs); err != nil {
				return err
			}
			out := (*dst)[:0]
			if cap(out) < len(ks) {
				out = make([]OOCRowKV, len(ks))
			} else {
				out = out[:len(ks)]
			}
			for i := range ks {
				out[i] = OOCRowKV{Key: ks[i], Val: vs[i]}
			}
			*dst = out
			return nil
		},
	}, stream, emit)
}

// ExternalSortGermanStrings sorts an arbitrary-size stream of prefix-normalized
// German strings strictly inside store.Budget(), using VQS1 runs and a k-way
// loser-tree streaming merge.
func (store *OOCSpillStore) ExternalSortGermanStrings(
	stream func(yield func(OOCGermanRow) bool) error,
	emit func(OOCGermanRow),
) (OOCExecStats, error) {
	return externalSortImpl(store, oocExternalSortSpec[OOCGermanRow]{
		kind:        vqs1KindSortGStr,
		blockRows:   2048,
		maxFanIn:    48,
		initBufCap:  1024,
		rowEstBytes: func(row OOCGermanRow) int64 { return int64(32 + len(row.Key)) },
		compare:     compareOOCGermanRow,
		mergeLess:   func(a, b OOCGermanRow) bool { return compareOOCGermanRow(a, b) < 0 },
		encode:      oocEncodeGStrColumnar,
		decode:      oocDecodeGStrColumnar,
	}, stream, emit)
}
