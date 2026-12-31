package durable

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func columnarBatchTestCols() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeBytes},
		{Name: "seq", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "active", Type: columnbatch.TypeBool},
		{Name: "meta", Type: columnbatch.TypeDynamic},
	}
}

func TestColumnarParentWorkspace(t *testing.T) { checkParentWorkspace(t, columnarBatchTestCols()) }
func TestRowParentWorkspace(t *testing.T)      { checkParentWorkspace(t, nil) }
func checkParentWorkspace(t *testing.T, cols []columnbatch.ColSpec) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "parents")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, Options{Durability: DurabilitySync, ColumnarCols: cols})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	limit := filePrimaryPendingCapacity(c.options)
	initial := cap(c.primaryPendingParents)
	if initial >= limit || initial == 0 {
		t.Fatalf("initial capacity %d, limit %d", initial, limit)
	}
	if got := cap(c.primaryVolatileRetired); got != initial {
		t.Fatalf("initial retirement capacity %d, want %d", got, initial)
	}
	c.primaryVolatileRetired = c.primaryVolatileRetired[:initial]
	c.primaryVolatileRetired[0].Offset = 4096
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(limit); err != nil {
		t.Fatal(err)
	}
	if cap(c.primaryVolatileRetired) < limit || len(c.primaryVolatileRetired) != initial || c.primaryVolatileRetired[0].Offset != 4096 {
		t.Fatal("retirement growth lost retained pages or capacity")
	}
	c.primaryVolatileRetired = c.primaryVolatileRetired[:0]
	if !c.reservePrimaryParents(initial+1) || !c.reservePrimaryParents(limit) {
		t.Fatal("configured batch window unavailable")
	}
	if c.reservePrimaryParents(limit+1) || cap(c.primaryPendingParents) != limit {
		t.Fatal("parent workspace exceeded configured window")
	}
}

func TestColumnarBatchWriteBatchSplitsReadsAndReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "columnar.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:        DurabilitySync,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 64,
		MaxBatchBytes:     1 << 20,
		ColumnarCols:      columnarBatchTestCols(),
	}
	col, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatalf("Create columnar: %v", err)
	}
	if !col.IsColumnar() {
		t.Fatal("IsColumnar() = false, want true")
	}

	// Insert enough rows in batches to force multiple VCLF leaf splits.
	const totalRows = 180
	expected := make(map[string]string, totalRows)
	for base := 0; base < totalRows; base += 30 {
		if err := col.Update(func(b *WriteBatch) error {
			for i := base; i < base+30; i++ {
				k := fmt.Sprintf("k-%04d", i)
				var doc string
				if i%5 == 0 {
					doc = fmt.Sprintf(`{"id":%q,"seq":%d,"score":null,"active":%t,"meta":null}`, k, i, i%2 == 0)
				} else {
					doc = fmt.Sprintf(`{"id":%q,"seq":%d,"score":%.2f,"active":%t,"meta":{"tags":["t%d"]}}`, k, i, float64(i)*1.5, i%2 == 0, i%7)
				}
				expected[k] = doc
				if err := b.Put([]byte(k), []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("Update(%d): %v", base, err)
		}
	}

	// Overwrite every 3rd row and delete every 7th row in chunked Update batches.
	type mut struct {
		del bool
		key string
		doc string
	}
	var mutations []mut
	for i := 0; i < totalRows; i++ {
		k := fmt.Sprintf("k-%04d", i)
		switch {
		case i%7 == 0:
			delete(expected, k)
			mutations = append(mutations, mut{del: true, key: k})
		case i%3 == 0:
			doc := fmt.Sprintf(`{"id":%q,"seq":%d,"score":%.2f,"active":true,"meta":"updated"}`, k, i*10, float64(i)+0.25)
			expected[k] = doc
			mutations = append(mutations, mut{key: k, doc: doc})
		}
	}
	for start := 0; start < len(mutations); start += 50 {
		end := min(start+50, len(mutations))
		if err := col.Update(func(b *WriteBatch) error {
			for _, m := range mutations[start:end] {
				if m.del {
					if err := b.Delete([]byte(m.key)); err != nil {
						return err
					}
				} else {
					if err := b.Put([]byte(m.key), []byte(m.doc)); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("update/delete Update(%d..%d): %v", start, end, err)
		}
	}

	verify := func(t *testing.T, c *Table) {
		t.Helper()
		if !c.IsColumnar() {
			t.Fatal("IsColumnar() = false after open")
		}
		for i := 0; i < totalRows; i++ {
			k := fmt.Sprintf("k-%04d", i)
			want, shouldExist := expected[k]
			exists, err := c.ContainsKey([]byte(k))
			if err != nil {
				t.Fatalf("ContainsKey(%q): %v", k, err)
			}
			if exists != shouldExist {
				t.Fatalf("ContainsKey(%q) = %v, want %v", k, exists, shouldExist)
			}
			raw, found, err := c.AppendRaw(nil, []byte(k))
			if err != nil {
				t.Fatalf("AppendRaw(%q): %v", k, err)
			}
			if found != shouldExist {
				t.Fatalf("AppendRaw(%q) found=%v, want %v", k, found, shouldExist)
			}
			if shouldExist && !jsonEqualBytes(t, raw, []byte(want)) {
				t.Fatalf("AppendRaw(%q) = %s, want %s", k, raw, want)
			}
		}

		// Verify Snapshot RangeRaw yields exact sorted expected keys.
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		defer snap.Close()
		seen := 0
		var prev []byte
		if err := snap.RangeRaw(func(key, value []byte) error {
			if len(prev) > 0 && bytes.Compare(prev, key) >= 0 {
				return fmt.Errorf("out of order key %q after %q", key, prev)
			}
			prev = append(prev[:0], key...)
			want, ok := expected[string(key)]
			if !ok {
				return fmt.Errorf("unexpected key %q in RangeRaw", key)
			}
			if !jsonEqualBytes(t, value, []byte(want)) {
				return fmt.Errorf("RangeRaw(%q) = %s, want %s", key, value, want)
			}
			seen++
			return nil
		}); err != nil {
			t.Fatalf("RangeRaw: %v", err)
		}
		if seen != len(expected) {
			t.Fatalf("RangeRaw count = %d, want %d", seen, len(expected))
		}
	}

	verify(t, col)
	if err := col.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from disk and verify every VCLF leaf decodes cleanly.
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	reopened, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("reopen columnar: %v", err)
	}
	defer reopened.Close()
	verify(t, reopened)
}

func TestColumnarBatchCheckpointGroupAtomicCommitAndReopen(t *testing.T) {
	for _, walBacked := range []bool{false, true} {
		name := "no_wal"
		if walBacked {
			name = "wal_backed"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			sysPath := filepath.Join(dir, "system.vjc")
			userPath := filepath.Join(dir, "user.vjc")

			openCol := func(path string, opaque bool, cols []columnbatch.ColSpec, create bool) (*os.File, *Table) {
				flags := os.O_RDWR
				if create {
					flags |= os.O_CREATE | os.O_EXCL
				}
				f, err := os.OpenFile(path, flags, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				opts := Options{
					Durability:        DurabilitySync,
					OpaqueValues:      opaque,
					MaxKeyBytes:       256,
					MaxDocumentBytes:  64 << 10,
					MaxBatchDocuments: 64,
					MaxBatchBytes:     1 << 20,
					ColumnarCols:      cols,
				}
				if walBacked {
					opts.Durability = DurabilityBufferedVisible
				}
				var c *Table
				if create {
					c, err = Create(f, opts)
				} else {
					c, err = Open(f, opts)
				}
				if err != nil {
					_ = f.Close()
					t.Fatalf("open(%s, create=%t): %v", path, create, err)
				}
				return f, c
			}

			sysF, sysCol := openCol(sysPath, true, nil, true)
			userF, userCol := openCol(userPath, false, columnarBatchTestCols(), true)
			log, err := NewTxnLog(dir, TxnLogOptions{})
			if err != nil {
				t.Fatal(err)
			}
			members := []NamedTable{
				{Name: "system", Table: sysCol},
				{Name: "user", Table: userCol},
			}
			group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
				CheckpointEvery: 4,
				WALBacked:       walBacked,
			})
			if err != nil {
				t.Fatalf("NewCheckpointGroup: %v", err)
			}

			limits := TxnLimits{MaxTables: 4, MaxDocuments: 128, MaxBytes: 4 << 20}
			for i := uint64(1); i <= 10; i++ {
				k := fmt.Sprintf("row-%02d", i)
				doc := fmt.Sprintf(`{"id":%q,"seq":%d,"score":%.1f,"active":true,"meta":{"step":%d}}`, k, i, float64(i)*2.5, i)
				if err := group.UpdateConsecutive(i, i, members, limits, func(db *DatabaseBatch) error {
					sb, err := db.TableHandle(sysCol)
					if err != nil {
						return err
					}
					ub, err := db.TableHandle(userCol)
					if err != nil {
						return err
					}
					if err := sb.Put([]byte("applied"), []byte(fmt.Sprintf("%d", i))); err != nil {
						return err
					}
					return ub.Put([]byte(k), []byte(doc))
				}); err != nil {
					t.Fatalf("group.UpdateConsecutive(%d): %v", i, err)
				}
			}

			if err := group.Close(); err != nil {
				t.Fatal(err)
			}
			if err := userCol.Close(); err != nil {
				t.Fatal(err)
			}
			if err := sysCol.Close(); err != nil {
				t.Fatal(err)
			}
			_ = userF.Close()
			_ = sysF.Close()
			if err := log.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen CheckpointGroup and verify all 10 columnar rows + system state survived.
			sysF2, err := os.OpenFile(sysPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sysF2.Close()
			userF2, err := os.OpenFile(userPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer userF2.Close()
			sysOpts := Options{
				Durability:        DurabilitySync,
				OpaqueValues:      true,
				MaxKeyBytes:       256,
				MaxDocumentBytes:  64 << 10,
				MaxBatchDocuments: 64,
				MaxBatchBytes:     1 << 20,
			}
			userOpts := Options{
				Durability:        DurabilitySync,
				MaxKeyBytes:       256,
				MaxDocumentBytes:  64 << 10,
				MaxBatchDocuments: 64,
				MaxBatchBytes:     1 << 20,
				ColumnarCols:      columnarBatchTestCols(),
			}
			if walBacked {
				sysOpts.Durability = DurabilityBufferedVisible
				userOpts.Durability = DurabilityBufferedVisible
			}
			reqs := []TransactionTableOpen{
				{File: sysF2, Options: sysOpts},
				{File: userF2, Options: userOpts},
			}
			names := []string{"system", "user"}
			var cols []*Table
			var log2 *TxnLog
			var group2 *CheckpointGroup
			if walBacked {
				cols, log2, group2, err = OpenTablesWithWALBackedCheckpointGroup(dir, TxnLogOptions{}, reqs, names, CheckpointGroupOptions{CheckpointEvery: 4})
			} else {
				cols, log2, group2, err = OpenTablesWithCheckpointGroup(dir, TxnLogOptions{}, reqs, names, CheckpointGroupOptions{CheckpointEvery: 4})
			}
			if err != nil {
				t.Fatalf("reopen CheckpointGroup: %v", err)
			}
			defer func() {
				_ = group2.Close()
				for _, c := range cols {
					_ = c.Close()
				}
				_ = log2.Close()
			}()
			sysCol2, userCol2 := cols[0], cols[1]
			if !userCol2.IsColumnar() {
				t.Fatal("reopened user table lost IsColumnar()")
			}

			applied, found, err := sysCol2.AppendRaw(nil, []byte("applied"))
			if err != nil || !found || string(applied) != "10" {
				t.Fatalf("reopened applied = %q found=%t err=%v, want 10", applied, found, err)
			}
			for i := 1; i <= 10; i++ {
				k := fmt.Sprintf("row-%02d", i)
				want := fmt.Sprintf(`{"id":%q,"seq":%d,"score":%.1f,"active":true,"meta":{"step":%d}}`, k, i, float64(i)*2.5, i)
				raw, found, err := userCol2.AppendRaw(nil, []byte(k))
				if err != nil || !found || !jsonEqualBytes(t, raw, []byte(want)) {
					t.Fatalf("reopened %s = %s found=%t err=%v, want %s", k, raw, found, err, want)
				}
			}
		})
	}
}

func jsonEqualBytes(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("unmarshal a=%s: %v", a, err)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("unmarshal b=%s: %v", b, err)
	}
	na, _ := json.Marshal(va)
	nb, _ := json.Marshal(vb)
	return bytes.Equal(na, nb)
}

func TestColumnarMergeParserScratchBoundary(t *testing.T) {
	cols := columnarBatchTestCols()
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(cols...)
	var scratch []byte
	for i, meta := range []string{"null", "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]", "{}"} {
		doc := []byte(fmt.Sprintf(`{"meta":%s,"id":"x\\y","seq":%d,"score":1.5,"active":true}`, meta, i))
		var err error
		scratch, err = appendJSONDocumentToColumnarBatch(b, cols, doc, scratch)
		if err != nil {
			t.Fatal(err)
		}
		if b.Rows != i+1 || string(b.Cols[0].Bytes(i)) != "x\\y" || b.Cols[1].I64[i] != int64(i) || b.Cols[2].F64[i] != 1.5 || !b.Cols[3].Bool(i) {
			t.Fatal("incorrect row", i)
		}
	}
}

func BenchmarkColumnarColdCreate(b *testing.B) {
	dir := b.TempDir()
	opts := Options{Durability: DurabilitySync, ColumnarCols: columnarBatchTestCols()}
	b.ReportAllocs()
	for b.Loop() {
		f, err := os.CreateTemp(dir, "table")
		if err != nil {
			b.Fatal(err)
		}
		c, err := Create(f, opts)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(cap(c.primaryVolatileRetired)), "retire-slots/table")
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
		if err := f.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestColumnarTypedSplitMixedBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "split.vjc")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := Options{Durability: DurabilitySync, MaxBatchDocuments: 128, ColumnarCols: columnarBatchTestCols()}
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ordinary := []byte(`{"id":"long repeated label","seq":42,"score":1.25,"active":true,"meta":{"tags":["x"]}}`)
	special := []byte(`{"id":"escaped\\string\nvalue","seq":-17,"score":null,"active":false,"meta":null}`)
	for start := 0; start < 4096; start += 128 {
		if err := c.Update(func(b *WriteBatch) error {
			for i := start; i < start+128; i++ {
				doc := ordinary
				if i%127 == 0 {
					doc = special
				}
				if err := b.Put([]byte(fmt.Sprintf("%04d", i)), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Both prospective ranges contain new rows. The structural generation
	// must retain the old values until the pending changes publish.
	if err := c.Update(func(b *WriteBatch) error {
		if err := b.Delete([]byte("0000")); err != nil {
			return err
		}
		for _, k := range []string{"0001", "0100a", "3000a"} {
			if err := b.Put([]byte(k), special); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reopened, err := Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, key := range []string{"0000", "0001", "0100a", "0127", "2047", "2048", "3000a", "4064", "4095"} {
		got, found, err := reopened.AppendRaw(nil, []byte(key))
		if err != nil || found != (key != "0000") {
			t.Fatal(key, found, err)
		}
		want := special
		switch key {
		case "2047", "2048", "4095":
			want = ordinary
		}
		if found && !jsonEqualBytes(t, got, want) {
			t.Fatalf("%s: %s", key, got)
		}
	}
}

func TestColumnarOrderedAppendBitmap(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "ordered")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := Options{Durability: DurabilitySync, MaxBatchDocuments: 128, ColumnarCols: []columnbatch.ColSpec{
		{Name: "n", Type: columnbatch.TypeInt64}, {Name: "f", Type: columnbatch.TypeFloat64}, {Name: "flag", Type: columnbatch.TypeBool},
	}}
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { c.Close() }()
	key := func(i int) []byte { return fmt.Appendf(nil, "k%03d", i) }
	doc := func(i int) []byte {
		if i < 63 || i == 65 {
			return []byte(`{"n":null,"f":null,"flag":null}`)
		}
		return fmt.Appendf(nil, `{"n":%d,"f":%d.5,"flag":%t}`, i, i, i%2 == 0)
	}
	write := func(start, end int, invalid bool) error {
		return c.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				if err := b.Put(key(i), doc(i)); err != nil {
					return err
				}
			}
			if invalid {
				return b.Put(key(end), []byte(`{"n":"bad"}`))
			}
			return nil
		})
	}
	if err := write(0, 63, false); err != nil {
		t.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if err := write(63, 63, true); err == nil {
		t.Fatal("accepted invalid single-row append")
	}
	if err := write(63, 66, true); err == nil {
		t.Fatal("accepted invalid tail")
	}
	if found, err := c.ContainsKey(key(63)); err != nil || found {
		t.Fatal("failed tail published", found, err)
	}
	for _, span := range [][2]int{{63, 64}, {64, 65}, {65, 66}, {66, 67}, {67, 130}} {
		if err := write(span[0], span[1], false); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	if err := snap.RangeRaw(func(k, v []byte) error {
		if !bytes.Equal(k, key(n)) || !jsonEqualBytes(t, v, doc(n)) {
			return fmt.Errorf("snapshot row %d: %s %s", n, k, v)
		}
		n++
		return nil
	}); err != nil || n != 63 {
		t.Fatal(n, err)
	}
	snap.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	c = reopened
	for i := range 130 {
		v, ok, err := c.AppendRaw(nil, key(i))
		if err != nil || !ok || !jsonEqualBytes(t, v, doc(i)) {
			t.Fatalf("row %d: %s %v", i, v, err)
		}
	}
}

func TestColumnarPublicationLifetime(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "columnar")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := Options{Durability: DurabilitySync, ColumnarCols: columnarBatchTestCols()}
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	key := []byte("k")
	doc := func(i int) []byte {
		return []byte(fmt.Sprintf(`{"id":"k","seq":%d,"score":null,"active":true,"meta":null}`, i))
	}
	put := func(i int) {
		if err := c.Update(func(b *WriteBatch) error { return b.Put(key, doc(i)) }); err != nil {
			t.Fatal(i, err)
		}
	}
	for i := range 5 {
		put(i)
	}
	if !c.reusableFileState(c.state.Load()) {
		t.Fatal("did not use journal cut")
	}
	first := c.state.Load()
	put(5)
	if first == c.state.Load() {
		t.Fatal("overwrote current cut")
	}
	put(6)
	if first != c.state.Load() {
		t.Fatal("did not reuse displaced slot")
	}
	pinned, epoch, ok := c.enterPhysicalReadEpoch()
	if !ok {
		t.Fatal("epoch entry")
	}
	func() {
		defer epoch.Exit()
		before := *pinned
		for i := 7; i < 11; i++ {
			put(i)
		}
		if *pinned != before {
			t.Fatal("changed epoch-pinned cut")
		}
	}()
	put(11)
	snap, err := c.pinSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer snap.Close()
		before := *snap.state
		for i := 12; i < 16; i++ {
			put(i)
		}
		if *snap.state != before {
			t.Fatal("changed snapshot-pinned cut")
		}
	}()
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		var last uint64
		for {
			select {
			case <-stop:
				return
			default:
			}
			gen := c.Generation()
			if gen < last || c.Len() != 1 {
				t.Error("inconsistent observation")
				return
			}
			last = gen
			if _, found, err := c.AppendRaw(nil, key); err != nil || !found {
				t.Error(found, err)
				return
			}
			_ = c.StateMetrics()
			_, _ = c.DurableImageIdentity()
		}
	}()
	func() {
		defer func() { close(stop); <-done }()
		for i := 16; i < 80; i++ {
			put(i)
		}
	}()
	put(80)
	// Recover the synced journal with the original physical root, before
	// Flush can turn the volatile parent pointers into a new checkpoint.
	crashed := reopenJournalImage(t, opts, captureJournalImage(t, f.Name()))
	if raw, found, err := crashed.AppendRaw(nil, key); err != nil || !found || !jsonEqualBytes(t, raw, doc(80)) {
		t.Fatal(string(raw), found, err)
	}
	gen := c.Generation()
	if err = c.Flush(); err != nil {
		t.Fatal(err)
	}
	if c.DurableGeneration() < gen {
		t.Fatal("checkpoint behind", gen, c.DurableGeneration())
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	raw, found, err := reopened.AppendRaw(nil, key)
	if err != nil || !found || !jsonEqualBytes(t, raw, doc(80)) {
		t.Fatal(string(raw), found, err)
	}
}

// BenchmarkIdleColumnarTables samples live memory with 32 tables open at once.
// Run with -benchtime=1x in a fresh process for comparable RSS deltas.
func BenchmarkIdleColumnarTables(b *testing.B) {
	const count = 32
	opts := Options{Durability: DurabilitySync, ColumnarCols: columnarBatchTestCols()}
	for b.Loop() {
		func() {
			dir := b.TempDir()
			var before, after runtime.MemStats
			debug.FreeOSMemory()
			runtime.ReadMemStats(&before)
			rss := fileStoreScaleProcessUsage().rss
			var reserved int
			for range count {
				f, err := os.CreateTemp(dir, "columnar")
				if err != nil {
					b.Fatal(err)
				}
				defer f.Close()
				c, err := Create(f, opts)
				if err != nil {
					b.Fatal(err)
				}
				defer c.Close()
				reserved += c.reusableBlock.Len()
			}
			debug.FreeOSMemory()
			runtime.ReadMemStats(&after)
			b.ReportMetric(float64(reserved)/count, "writer-block-B/table")
			b.ReportMetric(float64(fileStoreScaleDelta(after.HeapAlloc, before.HeapAlloc))/count, "live-heap-B/table")
			if rss > 0 {
				b.ReportMetric(float64(fileStoreScaleDelta(fileStoreScaleProcessUsage().rss, rss))/count, "rss-B/table")
			}
		}()
	}
}
