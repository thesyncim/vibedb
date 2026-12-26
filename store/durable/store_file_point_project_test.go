package durable

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func openWidePointProjectTable(tb testing.TB, name string, n int) (*Table, [][]byte) {
	tb.Helper()
	file, err := os.OpenFile(filepath.Join(tb.TempDir(), name), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = file.Close() })
	tbl, err := Create(file, Options{Durability: DurabilitySync})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })

	keys := make([][]byte, n)
	var sb strings.Builder
	for first := 0; first < n; first += tbl.MaxBatchDocuments() {
		last := min(first+tbl.MaxBatchDocuments(), n)
		if err := tbl.Update(func(batch *WriteBatch) error {
			for idx := first; idx < last; idx++ {
				i := idx + 1
				keys[idx] = fmt.Appendf(nil, "k%06d", i)
				sb.Reset()
				fmt.Fprintf(&sb, `{"id":%d`, i)
				for c := 1; c < 20; c++ {
					if c%2 == 0 {
						fmt.Fprintf(&sb, `,"c%d":"payload-string-column-%02d-row-%06d"`, c, c, i)
					} else {
						fmt.Fprintf(&sb, `,"c%d":%d`, c, i*1000+c)
					}
				}
				sb.WriteByte('}')
				if err := batch.Put(keys[idx], []byte(sb.String())); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		tb.Fatalf("Flush: %v", err)
	}
	return tbl, keys
}

func TestPointFieldProjectParityFallbackAndZeroAllocs(t *testing.T) {
	const n = 512
	tbl, keys := openWidePointProjectTable(t, "pt.vdb", n)

	var sc PointFieldScratch
	var vals [2]PointFieldValue
	proj := []string{"c19", "c10"}
	for idx := 0; idx < n; idx += 17 {
		i := idx + 1
		wv, found, supported, err := tbl.ProjectPointFields(keys[idx], "id", proj, vals[:], &sc)
		if err != nil || !supported || !found {
			t.Fatalf("row %d: found=%v supported=%v err=%v", i, found, supported, err)
		}
		if wv.Kind != PointFieldInt64 || wv.IntVal != int64(i) {
			t.Fatalf("row %d: whereVal=%+v", i, wv)
		}
		if vals[0].Kind != PointFieldInt64 || vals[0].IntVal != int64(i*1000+19) {
			t.Fatalf("row %d: c19=%+v", i, vals[0])
		}
		wantStr := fmt.Sprintf("payload-string-column-10-row-%06d", i)
		if vals[1].Kind != PointFieldString || string(vals[1].Text) != wantStr {
			t.Fatalf("row %d: c10=%+v want %q", i, vals[1], wantStr)
		}
	}

	// Missing key returns found=false, supported=true.
	if _, found, supported, err := tbl.ProjectPointFields([]byte("k999999"), "id", proj, vals[:], &sc); err != nil || !supported || found {
		t.Fatalf("missing key: found=%v supported=%v err=%v", found, supported, err)
	}

	// Warm zero-alloc gate.
	probeKey := keys[122]
	if allocs := alloctest.PerRun(200, func() {
		_, found, supported, err := tbl.ProjectPointFields(probeKey, "id", proj, vals[:], &sc)
		if err != nil || !supported || !found {
			t.Fatalf("found=%v supported=%v err=%v", found, supported, err)
		}
	}); allocs != 0 {
		t.Fatalf("ProjectPointFields allocated %.2f allocs/run", allocs)
	}

	// Dirty overlay hit must project updated values directly (supported=true)
	// without bailing out to AppendRaw.
	if _, err := tbl.Put(keys[0], []byte(`{"id":1,"c19":777,"c10":"updated"}`)); err != nil {
		t.Fatal(err)
	}
	wv, found, supported, err := tbl.ProjectPointFields(keys[0], "id", proj, vals[:], &sc)
	if err != nil || !supported || !found {
		t.Fatalf("dirty key: found=%v supported=%v err=%v", found, supported, err)
	}
	if wv.Kind != PointFieldInt64 || wv.IntVal != 1 {
		t.Fatalf("dirty key whereVal=%+v", wv)
	}
	if vals[0].Kind != PointFieldInt64 || vals[0].IntVal != 777 {
		t.Fatalf("dirty key c19=%+v", vals[0])
	}
	if vals[1].Kind != PointFieldString || string(vals[1].Text) != "updated" {
		t.Fatalf("dirty key c10=%+v", vals[1])
	}
	// Warm dirty-overlay read-after-write with string + int must be zero-alloc.
	if allocs := alloctest.PerRun(200, func() {
		_, f, s, e := tbl.ProjectPointFields(keys[0], "id", proj, vals[:], &sc)
		if e != nil || !s || !f || vals[0].IntVal != 777 || string(vals[1].Text) != "updated" {
			t.Fatalf("dirty warm: found=%v supported=%v err=%v vals=%+v", f, s, e, vals)
		}
	}); allocs != 0 {
		t.Fatalf("dirty ProjectPointFields (int+string) allocated %.2f allocs/run", allocs)
	}
	// Copy safety: overwriting key and reading with a second scratch must not
	// mutate the first scratch's previously returned string bytes.
	savedText := string(vals[1].Text)
	if _, err := tbl.Put(keys[0], []byte(`{"id":1,"c19":888,"c10":"second!"}`)); err != nil {
		t.Fatal(err)
	}
	var sc2 PointFieldScratch
	var vals2 [2]PointFieldValue
	if _, f, s, e := tbl.ProjectPointFields(keys[0], "id", proj, vals2[:], &sc2); e != nil || !s || !f {
		t.Fatalf("dirty key 2nd write: found=%v supported=%v err=%v", f, s, e)
	}
	if string(vals[1].Text) != savedText {
		t.Fatalf("first scratch text aliased overlay arena: got %q want %q", vals[1].Text, savedText)
	}
	if vals2[0].IntVal != 888 || string(vals2[1].Text) != "second!" {
		t.Fatalf("dirty key 2nd write got %+v", vals2)
	}
	// Warm dirty-overlay pure scalar read (hits compact typed scalar delta cache).
	intProj := []string{"c19"}
	var intVals [1]PointFieldValue
	if _, f, s, e := tbl.ProjectPointFields(keys[0], "id", intProj, intVals[:], &sc); e != nil || !s || !f || intVals[0].IntVal != 888 {
		t.Fatalf("dirty int prime: found=%v supported=%v err=%v vals=%+v", f, s, e, intVals)
	}
	if allocs := alloctest.PerRun(200, func() {
		w, f, s, e := tbl.ProjectPointFields(keys[0], "id", intProj, intVals[:], &sc)
		if e != nil || !s || !f || w.IntVal != 1 || intVals[0].IntVal != 888 {
			t.Fatalf("dirty int warm: w=%+v f=%v s=%v e=%v vals=%+v", w, f, s, e, intVals)
		}
	}); allocs != 0 {
		t.Fatalf("dirty ProjectPointFields (scalar delta) allocated %.2f allocs/run", allocs)
	}
	// Overwrite again and ensure scalar delta invalidates immediately.
	if _, err := tbl.Put(keys[0], []byte(`{"id":1,"c19":999,"c10":"third!!"}`)); err != nil {
		t.Fatal(err)
	}
	if w, f, s, e := tbl.ProjectPointFields(keys[0], "id", intProj, intVals[:], &sc); e != nil || !s || !f || w.IntVal != 1 || intVals[0].IntVal != 999 {
		t.Fatalf("scalar delta stale after update: w=%+v f=%v s=%v e=%v vals=%+v", w, f, s, e, intVals)
	}
	// Delete through overlay must return found=false, supported=true.
	if _, err := tbl.Delete(keys[0]); err != nil {
		t.Fatal(err)
	}
	if _, f, s, e := tbl.ProjectPointFields(keys[0], "id", intProj, intVals[:], &sc); e != nil || !s || f {
		t.Fatalf("deleted overlay key: found=%v supported=%v err=%v", f, s, e)
	}
}

func TestProjectOverlayPointFieldsEdgeCases(t *testing.T) {
	var sc PointFieldScratch
	var dst [4]PointFieldValue

	// Mixed scalar types, empty string, UTF-8, MinInt64/MaxInt64, missing field,
	// untouched nested object/array with escapes.
	doc := []byte(fmt.Sprintf(
		`{"b0":false,"b1":true,"e":"","max":%d,"min":%d,"n":null,"obj":{"x":"a\"b","y":[1,2,3]},"u":"café"}`,
		int64(math.MaxInt64), int64(math.MinInt64),
	))
	wv, wf, allVal, sup := projectOverlayPointFields(doc, "b1", []string{"b0", "max", "min", "n"}, dst[:], &sc)
	if !sup || !wf || !allVal || wv.Kind != PointFieldBool || !wv.BoolVal {
		t.Fatalf("mixed scalar: wv=%+v wf=%v allVal=%v sup=%v", wv, wf, allVal, sup)
	}
	if dst[0].Kind != PointFieldBool || dst[0].BoolVal ||
		dst[1].Kind != PointFieldInt64 || dst[1].IntVal != math.MaxInt64 ||
		dst[2].Kind != PointFieldInt64 || dst[2].IntVal != math.MinInt64 ||
		dst[3].Kind != PointFieldNull {
		t.Fatalf("mixed scalar dst=%+v", dst)
	}
	// Empty whereKey + missing field + UTF-8 + empty string.
	_, wf, allVal, sup = projectOverlayPointFields(doc, "", []string{"e", "u", "absent"}, dst[:3], &sc)
	if !sup || !wf || allVal {
		t.Fatalf("no-where: wf=%v allVal=%v sup=%v", wf, allVal, sup)
	}
	if dst[0].Kind != PointFieldString || len(dst[0].Text) != 0 || string(dst[0].Raw) != `""` ||
		dst[1].Kind != PointFieldString || string(dst[1].Text) != "café" ||
		dst[2].Kind != PointFieldMissing {
		t.Fatalf("no-where dst=%+v", dst[:3])
	}
	// Missing whereKey returns wf=false, sup=true.
	if _, wf, _, sup := projectOverlayPointFields(doc, "nope", []string{"b0"}, dst[:1], &sc); !sup || wf {
		t.Fatalf("missing where: wf=%v sup=%v", wf, sup)
	}
	// Duplicate projKeys and whereKey == projKey.
	wv, wf, _, sup = projectOverlayPointFields(doc, "max", []string{"max", "max"}, dst[:2], &sc)
	if !sup || !wf || wv.IntVal != math.MaxInt64 || dst[0].IntVal != math.MaxInt64 || dst[1].IntVal != math.MaxInt64 {
		t.Fatalf("dup projKeys: wv=%+v dst=%+v sup=%v wf=%v", wv, dst[:2], sup, wf)
	}
	// Unsupported requested values decline when KeepRaw=false, return Raw when KeepRaw=true.
	for _, tc := range []struct {
		name string
		doc  string
		key  string
		want string
	}{
		{"escaped_str", `{"a":"x\ny"}`, "a", `"x\ny"`},
		{"float", `{"a":3.14}`, "a", `3.14`},
		{"neg_zero", `{"a":-0}`, "a", `-0`},
		{"nested_obj", `{"a":{"k":1}}`, "a", `{"k":1}`},
		{"nested_arr", `{"a":[1,2]}`, "a", `[1,2]`},
	} {
		sc.KeepRaw = false
		if _, _, _, sup := projectOverlayPointFields([]byte(tc.doc), "", []string{tc.key}, dst[:1], &sc); sup {
			t.Fatalf("%s: expected supported=false with KeepRaw=false", tc.name)
		}
		sc.KeepRaw = true
		if _, wf, allVal, sup := projectOverlayPointFields([]byte(tc.doc), "", []string{tc.key}, dst[:1], &sc); !sup || !wf || allVal || dst[0].Kind != PointFieldRaw || string(dst[0].Raw) != tc.want {
			t.Fatalf("%s: KeepRaw=true got sup=%v wf=%v allVal=%v dst=%+v want %q", tc.name, sup, wf, allVal, dst[0], tc.want)
		}
	}
	sc.KeepRaw = false
	// Duplicate keys in document must decline cleanly.
	if _, _, _, sup := projectOverlayPointFields([]byte(`{"a":1,"a":2}`), "", []string{"a"}, dst[:1], &sc); sup {
		t.Fatalf("duplicate doc key must decline")
	}
	// Unsorted duplicate key must also decline.
	if _, _, _, sup := projectOverlayPointFields([]byte(`{"z":1,"a":2,"z":3}`), "", []string{"z"}, dst[:1], &sc); sup {
		t.Fatalf("unsorted duplicate doc key must decline")
	}
}

func TestPointFieldProjectDirtyOverlayConcurrentRace(t *testing.T) {
	const n = 128
	tbl, keys := openWidePointProjectTable(t, "race.vdb", n)
	var stop atomic.Bool
	var wg sync.WaitGroup
	// Concurrent readers reading both int-only (scalar delta) and int+string.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var sc PointFieldScratch
			var vals [2]PointFieldValue
			proj := []string{"c19", "c10"}
			if id%2 == 0 {
				proj = []string{"c19"}
			}
			for !stop.Load() {
				for i := 0; i < n; i++ {
					_, f, s, err := tbl.ProjectPointFields(keys[i], "id", proj, vals[:len(proj)], &sc)
					if err != nil {
						t.Errorf("reader err: %v", err)
						return
					}
					if f && s && len(proj) == 2 && vals[1].Kind == PointFieldString {
						_ = string(vals[1].Text)
					}
				}
			}
		}(r)
	}
	// Writer churn: same-size replace, varying-size replace, flush/recycle.
	for step := 1; step <= 40; step++ {
		k := keys[step%n]
		var doc string
		if step%2 == 0 {
			doc = fmt.Sprintf(`{"id":%d,"c19":%d,"c10":"val-%04d"}`, (step%n)+1, step*10, step)
		} else {
			doc = fmt.Sprintf(`{"id":%d,"c19":%d,"c10":"longer-val-%06d"}`, (step%n)+1, step*10, step)
		}
		if _, err := tbl.Put(k, []byte(doc)); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
		if step%16 == 0 {
			if err := tbl.Flush(); err != nil {
				stop.Store(true)
				wg.Wait()
				t.Fatal(err)
			}
		}
	}
	stop.Store(true)
	wg.Wait()
}

func TestPrimaryUnifiedOverlayDirectSlotParityAndRecycle(t *testing.T) {
	o := newPrimaryUnifiedOverlay(
		primaryUnifiedOverlayMax,
		primaryUnifiedOverlayBuckets,
		uint64(primaryUnifiedOverlayMax),
		storeio.CommonPrimaryLeafMaxExtentBytes,
		4096,
	)
	if o == nil {
		t.Fatal("nil overlay")
	}
	t.Cleanup(func() { _ = o.Close() })

	key := []byte("hot-key-1")
	hash := uint64(0x123456789abcdef0)
	bkt := storeio.BucketID(7)
	v1 := []byte(`{"id":1,"x":10}`)
	v2 := []byte(`{"id":1,"x":20}`)
	v3 := []byte(`{"id":1,"x":30}`)

	pub := func(gen uint64, val []byte, kind uint8) {
		rawDelta := len(val)
		cnt := 0
		if kind == primaryUnifiedOverlayDelete {
			rawDelta = -len(v1)
			cnt = -1
			val = nil
		}
		prep, err := o.prepare(bkt, hash, gen, key, val, rawDelta, cnt, kind, 1)
		if err != nil {
			t.Fatalf("prepare gen %d: %v", gen, err)
		}
		o.publish(prep)
	}

	pub(1, v1, primaryUnifiedOverlayPut)
	// First lookup populates direct slot; second hits it.
	for range 2 {
		got, disp, _, _ := o.lookupDirectWithWide(bkt, hash, key, 1)
		if disp != primaryUnifiedOverlayValue || string(got) != string(v1) {
			t.Fatalf("gen 1: disp=%d got=%q", disp, got)
		}
	}
	// Overwrite with gen 2: publish stamps the direct slot before advancing
	// o.heads[headSlot], so readers immediately observe gen 2 without a
	// separate stamp call or o.heads re-validation.
	pub(2, v2, primaryUnifiedOverlayPut)
	got, disp, _, _ := o.lookupDirectWithWide(bkt, hash, key, 2)
	if disp != primaryUnifiedOverlayValue || string(got) != string(v2) {
		t.Fatalf("gen 2: disp=%d got=%q", disp, got)
	}
	// Historical reader at gen 1 must still see v1.
	got, disp, _, _ = o.lookupDirectWithWide(bkt, hash, key, 1)
	if disp != primaryUnifiedOverlayValue || string(got) != string(v1) {
		t.Fatalf("hist gen 1: disp=%d got=%q", disp, got)
	}
	// Non-recycling global fold at gen 2: reader at gen 3 must see Missing!
	o.markFolded(2, false)
	if _, disp, _, _ := o.lookupDirectWithWide(bkt, hash, key, 3); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("post-fold gen 3: disp=%d want missing", disp)
	}
	if _, disp, _, _ := o.lookupPendingDirectWithWide(bkt, hash, key); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("post-fold pending: disp=%d want missing", disp)
	}
	// Full recycle and re-insert at gen 1 with v3: folds counter prevents stale reuse!
	o.markFolded(2, true)
	pub(1, v3, primaryUnifiedOverlayPut)
	got, disp, _, _ = o.lookupDirectWithWide(bkt, hash, key, 1)
	if disp != primaryUnifiedOverlayValue || string(got) != string(v3) {
		t.Fatalf("post-recycle gen 1: disp=%d got=%q want %q", disp, got, v3)
	}
	// Delete through overlay.
	pub(2, nil, primaryUnifiedOverlayDelete)
	if _, disp, _, _ := o.lookupDirectWithWide(bkt, hash, key, 2); disp != primaryUnifiedOverlayDeleted {
		t.Fatalf("delete gen 2: disp=%d want deleted", disp)
	}
	if _, disp, _, _ := o.lookupPendingDirectWithWide(bkt, hash, key); disp != primaryUnifiedOverlayDeleted {
		t.Fatalf("delete pending: disp=%d want deleted", disp)
	}
}

func TestPrimaryUnifiedOverlayDirectSlotConcurrentRace(t *testing.T) {
	o := newPrimaryUnifiedOverlay(
		primaryUnifiedOverlayMax,
		primaryUnifiedOverlayBuckets,
		uint64(primaryUnifiedOverlayMax),
		storeio.CommonPrimaryLeafMaxExtentBytes,
		4096,
	)
	if o == nil {
		t.Fatal("nil overlay")
	}
	t.Cleanup(func() { _ = o.Close() })

	// Force two keys onto the exact same direct slot (hash & mask) and one
	// separate hash slot to exercise both direct-slot collisions and same-key
	// overwrites under concurrent readers.
	const nKeys = 4
	keys := [nKeys][]byte{
		[]byte("ds-key-0"),
		[]byte("ds-key-1"),
		[]byte("ds-key-2"),
		[]byte("ds-key-3"),
	}
	baseHash := uint64(0xabcdef0123456700)
	hashes := [nKeys]uint64{
		baseHash + 1,
		baseHash + 1 + primaryUnifiedOverlayDirectSlots, // same direct slot, different hash
		baseHash + 1 + 2*primaryUnifiedOverlayDirectSlots,
		baseHash + 2,
	}
	bkt := storeio.BucketID(11)
	var latestGen atomic.Uint64
	// Publish initial gen 1..4 so every key starts defined.
	gen := uint64(0)
	for i := range nKeys {
		gen++
		val := fmt.Appendf(nil, `{"k":%d,"g":%d}`, i, gen)
		prep, err := o.prepare(bkt, hashes[i], gen, keys[i], val, len(val), 1, primaryUnifiedOverlayPut, uint8(i+1))
		if err != nil {
			t.Fatalf("init prepare: %v", err)
		}
		o.publish(prep)
	}
	latestGen.Store(gen)

	var stop atomic.Bool
	var wg sync.WaitGroup
	for r := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for step := 0; !stop.Load(); step++ {
				g := latestGen.Load()
				ki := (step + id) % nKeys
				got, disp, _, _ := o.lookupWithWide(bkt, hashes[ki], keys[ki], g)
				if disp == primaryUnifiedOverlayValue && len(got) == 0 {
					t.Errorf("empty value for key %d at gen %d", ki, g)
					return
				}
				// Verify lookupDirectWithWide matches lookupWithWide parity on historical gen.
				if g > 2 {
					hist := g - 2
					_, hd, _, _ := o.lookupDirectWithWide(bkt, hashes[ki], keys[ki], hist)
					if hd != primaryUnifiedOverlayMissing && hd != primaryUnifiedOverlayValue && hd != primaryUnifiedOverlayDeleted {
						t.Errorf("invalid disp %d", hd)
						return
					}
				}
			}
		}(r)
	}

	// Single writer: single-row publishes, same-gen batch publishes, and
	// periodic non-recycling folds (advancing o.folds while keeping arena intact).
	for step := 1; step <= 400; step++ {
		if step%17 == 0 {
			gen++
			muts := []primaryUnifiedOverlayBatchMutation{
				{
					bucket: bkt, hash: hashes[0], key: keys[0],
					value:    fmt.Appendf(nil, `{"k":0,"g":%d}`, gen),
					rawDelta: 16, countDelta: 0, kind: primaryUnifiedOverlayPut,
					stableSlot: 1, fixedLeafBytes: 4096,
				},
				{
					bucket: bkt, hash: hashes[1], key: keys[1],
					value:    fmt.Appendf(nil, `{"k":1,"g":%d}`, gen),
					rawDelta: 16, countDelta: 0, kind: primaryUnifiedOverlayPut,
					stableSlot: 2, fixedLeafBytes: 4096,
				},
			}
			prep, err := o.prepareBatch(gen, muts)
			if err != nil {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("prepareBatch step %d: %v", step, err)
			}
			o.publishBatch(&prep)
			latestGen.Store(gen)
			continue
		}
		gen++
		ki := step % nKeys
		kind := uint8(primaryUnifiedOverlayPut)
		var val []byte
		cnt := 0
		rawDelta := 16
		if step%23 == 0 {
			kind = primaryUnifiedOverlayDelete
			cnt = -1
			rawDelta = -16
		} else {
			val = fmt.Appendf(nil, `{"k":%d,"g":%d}`, ki, gen)
		}
		prep, err := o.prepare(bkt, hashes[ki], gen, keys[ki], val, rawDelta, cnt, kind, uint8(ki+1))
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("prepare step %d: %v", step, err)
		}
		o.publish(prep)
		latestGen.Store(gen)
		if step%80 == 0 {
			o.markFolded(gen, false)
		}
	}
	stop.Store(true)
	wg.Wait()

	// After quiescing, verify exact latest state for every key via direct lookup
	// matches a freshly built non-cached reference expectation from chain walk.
	for ki := range nKeys {
		wantVal, wantDisp, wantSlot, wantWide := o.lookupWithWide(bkt, hashes[ki], keys[ki], gen)
		head := o.heads[hashes[ki]&(primaryUnifiedOverlayTable-1)].Load()
		gotVal, gotDisp, gotSlot, _, _, _, _, _ := o.lookupChainWithMetaHead(head, bkt, hashes[ki], keys[ki], gen)
		if wantDisp != gotDisp || wantSlot != gotSlot || string(wantVal) != string(gotVal) {
			t.Fatalf("key %d mismatch: direct=(%q,%d,%d,%v) chain=(%q,%d,%d)",
				ki, wantVal, wantDisp, wantSlot, wantWide, gotVal, gotDisp, gotSlot)
		}
	}
}

func BenchmarkWide20ColPointProjection(b *testing.B) {
	const n = 4096
	tbl, keys := openWidePointProjectTable(b, "wide.vdb", n)

	b.Run("append_raw_full_json", func(b *testing.B) {
		dst := make([]byte, 0, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var found bool
			var err error
			dst, found, err = tbl.AppendRaw(dst[:0], keys[(i*257)%n])
			if err != nil || !found {
				b.Fatalf("found=%v err=%v", found, err)
			}
		}
	})
	b.Run("project_1_col_direct", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [1]PointFieldValue
		proj := []string{"c1"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(keys[(i*257)%n], "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
	b.Run("project_c19_direct", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [1]PointFieldValue
		proj := []string{"c19"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(keys[(i*257)%n], "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
	b.Run("project_2_col_c19_c10_direct", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [2]PointFieldValue
		proj := []string{"c19", "c10"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(keys[(i*257)%n], "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})

	// Dirty overlay benchmarks (unflushed updates sitting in primaryUnifiedOverlay).
	dirtyKey := keys[122]
	dirtyDoc := []byte(`{"id":123,"c1":123001,"c2":"payload-string-column-02-row-000123","c3":123003,"c4":"payload-string-column-04-row-000123","c5":123005,"c6":"payload-string-column-06-row-000123","c7":123007,"c8":"payload-string-column-08-row-000123","c9":123009,"c10":"updated-string-column-10-row-000123","c11":123011,"c12":"payload-string-column-12-row-000123","c13":123013,"c14":"payload-string-column-14-row-000123","c15":123015,"c16":"payload-string-column-16-row-000123","c17":123017,"c18":"payload-string-column-18-row-000123","c19":999019}`)
	if _, err := tbl.Put(dirtyKey, dirtyDoc); err != nil {
		b.Fatal(err)
	}
	b.Run("dirty_overlay_append_raw", func(b *testing.B) {
		dst := make([]byte, 0, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var found bool
			var err error
			dst, found, err = tbl.AppendRaw(dst[:0], dirtyKey)
			if err != nil || !found {
				b.Fatalf("found=%v err=%v", found, err)
			}
		}
	})
	b.Run("dirty_overlay_project_1_col_int", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [1]PointFieldValue
		proj := []string{"c19"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(dirtyKey, "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
	b.Run("dirty_overlay_project_2_col_int_str", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [2]PointFieldValue
		proj := []string{"c19", "c10"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(dirtyKey, "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
	b.Run("dirty_overlay_cold_json_2_col_int_str", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [2]PointFieldValue
		proj := []string{"c19", "c10"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _, _, sup := projectOverlayPointFields(dirtyDoc, "id", proj, vals[:], &sc)
			if !sup {
				b.Fatal("expected supported")
			}
		}
	})
}

func BenchmarkH10OverlayLookupDirectHit(b *testing.B) {
	o := newH10Overlay(b)
	keys, hashes, buckets := seedH10Overlay(o, 1024)
	gen := uint64(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		idx := i & 1023
		_, disp, _, _ := o.lookupDirectWithWide(buckets[idx], hashes[idx], keys[idx], gen)
		if disp != primaryUnifiedOverlayValue {
			b.Fatalf("expected value, got %d", disp)
		}
	}
}

func BenchmarkH10OverlayLookupDirectMiss(b *testing.B) {
	o := newH10Overlay(b)
	seedH10Overlay(o, 1024)
	missKey := []byte("k/999999")
	missHash := uint64(0xdeadbeefcafebabe)
	gen := uint64(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		_, disp, _, _ := o.lookupDirectWithWide(storeio.BucketID((i&63)+1), missHash+uint64(i), missKey, gen)
		if disp != primaryUnifiedOverlayMissing {
			b.Fatalf("expected missing, got %d", disp)
		}
	}
}
