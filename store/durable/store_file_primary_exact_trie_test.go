package durable

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func liveExactTrieIndexDefs(count int) []store.IndexDefinition {
	all := []store.IndexDefinition{
		{Name: "idx_a", Paths: []string{"/a"}},
		{Name: "idx_ab", Paths: []string{"/a", "/b"}},
		{Name: "idx_abc", Paths: []string{"/a", "/b", "/c"}},
		{Name: "idx_region", Paths: []string{"/meta/region"}},
		{Name: "idx_region_tier", Paths: []string{"/meta/region", "/payload/user/tier"}},
		{Name: "idx_ab_region", Paths: []string{"/a", "/b", "/meta/region"}},
		{Name: "idx_esc", Paths: []string{"/esc/a~1b", "/esc/c~0d"}},
		{Name: "idx_arr", Paths: []string{"/a", "/items/0"}},
	}
	return all[:count]
}

func makeLiveTrieDoc(i int, regionOverride string) []byte {
	regions := [4]string{"us-east-1", "eu-central-1", "ap-south-1", "us-west-2"}
	tiers := [3]string{"free", "pro", "enterprise"}
	reg := regions[i%4]
	if regionOverride != "" {
		reg = regionOverride
	}
	switch i % 6 {
	case 0:
		return fmt.Appendf(nil,
			`{"a":%d,"b":"grp-%d","c":true,"noise":"payload-%d","meta":{"region":%q,"ver":1},"payload":{"user":{"tier":%q,"id":%d}},"esc":{"a/b":"slash-%d","c~d":%d},"items":[%d,%d]}`,
			i%17, i%5, i, reg, tiers[i%3], i*3, i%7, i*11, i%13, i+1)
	case 1:
		return fmt.Appendf(nil,
			`{"a":%d,"b":"grp-%d","meta":{"region":%q},"payload":{"user":{"tier":%q}},"esc":{"c~d":null},"items":[%d]}`,
			i%17, i%5, reg, tiers[i%3], i%13)
	case 2:
		return fmt.Appendf(nil,
			`{"a":100,"b":null,"c":false,"meta":{"region":%q},"payload":{"user":{"tier":"pro"}},"esc":{"a/b":"x\\y","c~d":42},"items":[0]}`,
			reg)
	case 3:
		return fmt.Appendf(nil,
			`{"a":%d,"b":{"nested":1},"c":true,"meta":{"region":%q},"items":[]}`,
			i%9, reg)
	case 4:
		return fmt.Appendf(nil,
			`{"a":%d,"b":"k","c":true,"meta":{"region":%q},"esc":{"a\/b":"escaped-%d","c\u007ed":9},"items":[7,8]}`,
			i%13, reg, i)
	default:
		return fmt.Appendf(nil,
			`{"other":1,"meta":{"region":%q},"payload":{"user":{"tier":"free"}}}`,
			reg)
	}
}

func openLiveTrieTable(tb testing.TB, defs []store.IndexDefinition) (*Table, *os.File, string) {
	tb.Helper()
	dir := tb.TempDir()
	path := filepath.Join(dir, "trie.vdb")
	f, err := os.Create(path)
	if err != nil {
		tb.Fatal(err)
	}
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes:       defs,
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	return c, f, path
}

func primaryExactTestPrefixKeys(
	t testing.TB, collection *Table,
	name string, prefix ...vibejson.Index,
) []string {
	t.Helper()
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	masks, bounded, err := snapshot.AppendIndexPrefixCandidateMasks(nil, name, prefix...)
	if err != nil {
		t.Fatal(err)
	}
	if !bounded {
		t.Fatalf("index %s prefix probe was unexpectedly unbounded", name)
	}
	keys := make([]string, 0, primaryExactMaskRows(masks))
	if err := snapshot.RangeMasksRaw(
		masks, func(key, _ []byte) error {
			keys = append(keys, string(key))
			return nil
		},
	); err != nil {
		t.Fatal(err)
	}
	return keys
}

func verifyAllLiveIndexesAgainstOracle(
	t *testing.T, c *Table, liveDocs map[string][]byte, defs []store.IndexDefinition,
) {
	t.Helper()
	for _, def := range defs {
		idxID, ok := lookupIndexNameID(c.options.indexNameIDs, def.Name)
		if !ok {
			t.Fatalf("missing indexNameIDs entry for %s", def.Name)
		}
		exact := c.options.indexes[idxID]
		expected := make(map[string][]string)
		rawExample := make(map[string]string)
		var compBuf [1]storeio.IndexTermComponent
		var keyBuf [storeio.IndexTermMaxKeyBytes]byte
		// Group keys by canonical leading-column exact term so equivalent JSON
		// spellings (e.g. 100 and 1.0e2) share one expected bucket.
		for k, raw := range liveDocs {
			val, found, err := exact.Paths[0].GetRawTrusted(raw)
			if err != nil {
				t.Fatalf("%s key %s path0: %v", def.Name, k, err)
			}
			if !found {
				continue
			}
			comp, ok := primaryExactComponent(val)
			if !ok {
				continue
			}
			compBuf[0] = comp
			term, termOK := storeio.AppendIndexTermKey(keyBuf[:0], compBuf[:1])
			if !termOK {
				t.Fatalf("%s key %s path0 term overflow", def.Name, k)
			}
			canon := string(term)
			if _, seen := rawExample[canon]; !seen {
				rawExample[canon] = string(val.Bytes())
			}
			expected[canon] = append(expected[canon], k)
		}
		for canon, wantKeys := range expected {
			rawScalar := rawExample[canon]
			slices.Sort(wantKeys)
			needle := primaryExactTestNeedle(t, rawScalar)
			var gotKeys []string
			if len(def.Paths) == 1 {
				gotKeys = primaryExactTestKeys(t, c, def.Name, needle)
			} else {
				gotKeys = primaryExactTestPrefixKeys(t, c, def.Name, needle)
			}
			slices.Sort(gotKeys)
			if !slices.Equal(gotKeys, wantKeys) {
				t.Fatalf("index %s scalar %s: got %d keys (%v), want %d (%v)",
					def.Name, rawScalar, len(gotKeys), gotKeys[:min(len(gotKeys), 5)],
					len(wantKeys), wantKeys[:min(len(wantKeys), 5)])
			}
		}
		// Spot-check full-tuple compound equality for composite indexes.
		if len(def.Paths) >= 2 {
			full := make(map[string][]string)
			for k, raw := range liveDocs {
				var parts []string
				okAll := true
				for _, p := range exact.Paths {
					val, found, err := p.GetRawTrusted(raw)
					if err != nil || !found {
						okAll = false
						break
					}
					if _, scalar := primaryExactComponent(val); !scalar {
						okAll = false
						break
					}
					parts = append(parts, string(val.Bytes()))
				}
				if !okAll {
					continue
				}
				b, _ := json.Marshal(parts)
				full[string(b)] = append(full[string(b)], k)
			}
			checked := 0
			for encoded, wantKeys := range full {
				if checked >= 12 {
					break
				}
				checked++
				var parts []string
				_ = json.Unmarshal([]byte(encoded), &parts)
				vi := make([]vibejson.Index, len(parts))
				for i, p := range parts {
					vi[i] = primaryExactTestNeedle(t, p)
				}
				slices.Sort(wantKeys)
				gotKeys := primaryExactTestKeys(t, c, def.Name, vi...)
				slices.Sort(gotKeys)
				if !slices.Equal(gotKeys, wantKeys) {
					t.Fatalf("compound index %s tuple %v: got %d keys, want %d",
						def.Name, parts, len(gotKeys), len(wantKeys))
				}
			}
		}
	}
}

func TestPrimaryExactTrieLiveLifecycleAndParity(t *testing.T) {
	defs := liveExactTrieIndexDefs(8)
	c, f, path := openLiveTrieTable(t, defs)
	defer f.Close()

	const nRows = 400
	liveDocs := make(map[string][]byte, nRows)
	for i := range nRows {
		k := fmt.Sprintf("row-%05d", i)
		doc := makeLiveTrieDoc(i, "")
		if _, err := c.Put([]byte(k), doc); err != nil {
			t.Fatalf("insert %s: %v", k, err)
		}
		liveDocs[k] = doc
	}
	plan := c.cachedExactIndexPlan()
	if plan == nil {
		t.Fatal("expected compiled ExactIndexPlan for 8 overlapping flat+nested indexes")
	}
	if plan.IndexCount() != 8 {
		t.Fatalf("plan.IndexCount() = %d, want 8", plan.IndexCount())
	}
	if plan.DAGNodeCount() >= 15 {
		t.Fatalf("expected shared-prefix DAG deduplication, got %d nodes", plan.DAGNodeCount())
	}
	verifyAllLiveIndexesAgainstOracle(t, c, liveDocs, defs)

	// Flush so overlay starts empty, then verify unchanged updates emit 0 term records.
	if err := c.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	beforeUnchanged := c.primaryEpoch.termRecordN
	for i := 0; i < nRows; i += 4 {
		k := fmt.Sprintf("row-%05d", i)
		if _, err := c.Put([]byte(k), liveDocs[k]); err != nil {
			t.Fatalf("unchanged put %s: %v", k, err)
		}
	}
	// Scientific notation equivalent of 100 on case 2 rows must also emit 0 term records.
	kSci := "row-00002"
	sciDoc := []byte(`{"a":1.0e2,"b":null,"c":false,"meta":{"region":"ap-south-1"},"payload":{"user":{"tier":"pro"}},"esc":{"a/b":"x\\y","c~d":42},"items":[0]}`)
	if _, err := c.Put([]byte(kSci), sciDoc); err != nil {
		t.Fatalf("equiv numeric put: %v", err)
	}
	liveDocs[kSci] = sciDoc
	if after := c.primaryEpoch.termRecordN; after != beforeUnchanged {
		t.Fatalf("unchanged/equivalent updates emitted %d term records, want 0", after-beforeUnchanged)
	}

	// Partial update modifying only /meta/region: only the 3 indexes containing
	// /meta/region (idx_region, idx_region_tier, idx_ab_region) should emit records
	// (at most 2 records per touched index = 6 per row).
	beforePartial := c.primaryEpoch.termRecordN
	const partialCount = 20
	for i := range partialCount {
		idx := i * 6 // case 0 rows contain all fields including /a, /b, /meta/region
		k := fmt.Sprintf("row-%05d", idx)
		doc := makeLiveTrieDoc(idx, "sa-east-1")
		if _, err := c.Put([]byte(k), doc); err != nil {
			t.Fatalf("partial put %s: %v", k, err)
		}
		liveDocs[k] = doc
	}
	emitted := c.primaryEpoch.termRecordN - beforePartial
	maxExpected := partialCount * 3 * 2
	if emitted == 0 || emitted > maxExpected {
		t.Fatalf("partial /meta/region update emitted %d term records, want (0, %d]", emitted, maxExpected)
	}
	verifyAllLiveIndexesAgainstOracle(t, c, liveDocs, defs)

	// Full updates + deletes.
	for i := 1; i < nRows; i += 7 {
		k := fmt.Sprintf("row-%05d", i)
		doc := makeLiveTrieDoc(i+1000, "ca-central-1")
		if _, err := c.Put([]byte(k), doc); err != nil {
			t.Fatalf("full update %s: %v", k, err)
		}
		liveDocs[k] = doc
	}
	for i := 3; i < nRows; i += 11 {
		k := fmt.Sprintf("row-%05d", i)
		if _, err := c.Delete([]byte(k)); err != nil {
			t.Fatalf("delete %s: %v", k, err)
		}
		delete(liveDocs, k)
	}
	verifyAllLiveIndexesAgainstOracle(t, c, liveDocs, defs)

	// Close & reopen: plan must compile cleanly on the reopened Table.
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("reopen file: %v", err)
	}
	defer reopenedFile.Close()
	c2, err := Open(reopenedFile, Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
	})
	if err != nil {
		t.Fatalf("reopen table: %v", err)
	}
	defer c2.Close()
	verifyAllLiveIndexesAgainstOracle(t, c2, liveDocs, defs)

	// Post-reopen write compiles plan once.
	if _, err := c2.Put([]byte("row-99999"), makeLiveTrieDoc(42, "eu-north-1")); err != nil {
		t.Fatalf("post-reopen put: %v", err)
	}
	liveDocs["row-99999"] = makeLiveTrieDoc(42, "eu-north-1")
	p2 := c2.cachedExactIndexPlan()
	if p2 == nil || p2.IndexCount() != 8 {
		t.Fatalf("post-reopen plan = %v, want 8 indexes", p2)
	}
	verifyAllLiveIndexesAgainstOracle(t, c2, liveDocs, defs)

	// Online CreateIndex must invalidate and recompile plan for 9 indexes.
	tierDef := store.IndexDefinition{Name: "idx_tier", Paths: []string{"/payload/user/tier"}}
	if _, err := c2.CreateIndex(tierDef); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if c2.exactIndexPlanReady {
		t.Fatal("CreateIndex did not invalidate cached exactIndexPlan")
	}
	defs9 := append(slices.Clone(defs), tierDef)
	if _, err := c2.Put([]byte("row-99998"), makeLiveTrieDoc(18, "eu-west-1")); err != nil {
		t.Fatalf("post-create put: %v", err)
	}
	liveDocs["row-99998"] = makeLiveTrieDoc(18, "eu-west-1")
	if got := c2.cachedExactIndexPlan(); got == nil || got.IndexCount() != 9 {
		t.Fatalf("post-CreateIndex plan = %v, want 9 indexes", got)
	}
	verifyAllLiveIndexesAgainstOracle(t, c2, liveDocs, defs9)

	// Online DropIndex must invalidate and recompile plan for remaining 8 indexes.
	if err := c2.DropIndexContext(context.Background(), "idx_abc"); err != nil {
		t.Fatalf("DropIndex: %v", err)
	}
	if c2.exactIndexPlanReady {
		t.Fatal("DropIndex did not invalidate cached exactIndexPlan")
	}
	var defsAfterDrop []store.IndexDefinition
	for _, d := range defs9 {
		if d.Name != "idx_abc" {
			defsAfterDrop = append(defsAfterDrop, d)
		}
	}
	if _, err := c2.Put([]byte("row-99997"), makeLiveTrieDoc(24, "ap-northeast-1")); err != nil {
		t.Fatalf("post-drop put: %v", err)
	}
	liveDocs["row-99997"] = makeLiveTrieDoc(24, "ap-northeast-1")
	if got := c2.cachedExactIndexPlan(); got == nil || got.IndexCount() != 8 {
		t.Fatalf("post-DropIndex plan = %v, want 8 indexes", got)
	}
	verifyAllLiveIndexesAgainstOracle(t, c2, liveDocs, defsAfterDrop)
}

func TestPrimaryExactTrieExceeds64ColsFailsClosed(t *testing.T) {
	// Table catalog caps physical indexes at 64, so use 33 composite 2-column
	// indexes (66 unique leaf paths > MaxExactTrieCols=64).
	defs := make([]store.IndexDefinition, 33)
	for i := range defs {
		defs[i] = store.IndexDefinition{
			Name:  fmt.Sprintf("idx_p%02d", i),
			Paths: []string{fmt.Sprintf("/c%02d", i*2), fmt.Sprintf("/c%02d", i*2+1)},
		}
	}
	c, f, _ := openLiveTrieTable(t, defs)
	defer f.Close()
	defer c.Close()

	if plan := c.cachedExactIndexPlan(); plan != nil {
		t.Fatalf("expected nil plan for 66 unique cols, got %v", plan)
	}
	if !c.exactIndexPlanReady {
		t.Fatal("expected exactIndexPlanReady=true after failing closed")
	}
	for i := range 50 {
		doc := fmt.Appendf(nil, `{"c00":%d,"c01":"a","c64":"g-%d","c65":1}`, i%5, i%3)
		if _, err := c.Put(fmt.Appendf(nil, "k%03d", i), doc); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := len(primaryExactTestKeys(t, c, "idx_p00",
		primaryExactTestNeedle(t, "0"), primaryExactTestNeedle(t, `"a"`))); got != 10 {
		t.Fatalf("idx_p00=(0,a) got %d keys, want 10", got)
	}
	if got := len(primaryExactTestKeys(t, c, "idx_p32",
		primaryExactTestNeedle(t, `"g-1"`), primaryExactTestNeedle(t, "1"))); got != 17 {
		t.Fatalf("idx_p32=(g-1,1) got %d keys, want 17", got)
	}
}

func TestPrimaryExactTrieDeriveContributionParity(t *testing.T) {
	defs := liveExactTrieIndexDefs(8)
	c, f, _ := openLiveTrieTable(t, defs)
	defer f.Close()
	defer c.Close()

	rows := make([]storeio.CommonPrimaryLeafRecord, 256)
	for i := range rows {
		rows[i].Slot = uint8(255 - i)
		rows[i].Value.Inline = makeLiveTrieDoc(i, "")
	}

	// Trie path.
	c.invalidateExactIndexPlanLocked()
	trieLive, trieBy, err := c.derivePublishedContribution(nil, 0, storeio.CommonPrimaryLeafBounds{}, rows, nil)
	if err != nil {
		t.Fatalf("trie derive: %v", err)
	}
	if c.cachedExactIndexPlan() == nil {
		t.Fatal("expected active trie plan")
	}

	// Fallback path on identical rows.
	c.exactIndexPlan = nil
	c.exactIndexPlanReady = true
	c.exactIndexPlanHash = c.options.indexCatalogHash
	refLive, refBy, err := c.derivePublishedContribution(nil, 0, storeio.CommonPrimaryLeafBounds{}, rows, nil)
	if err != nil {
		t.Fatalf("ref derive: %v", err)
	}
	if trieLive != refLive {
		t.Fatalf("live mask mismatch: trie=%v ref=%v", trieLive, refLive)
	}
	if len(trieBy) != len(refBy) {
		t.Fatalf("index count mismatch: trie=%d ref=%d", len(trieBy), len(refBy))
	}
	for idxID := range refBy {
		if len(trieBy[idxID].masks) != len(refBy[idxID].masks) {
			t.Fatalf("index %d distinct terms: trie=%d ref=%d",
				idxID, len(trieBy[idxID].masks), len(refBy[idxID].masks))
		}
		for tid := range refBy[idxID].masks {
			term := refBy[idxID].termBytes(uint16(tid))
			gotMask, ok := trieBy[idxID].lookupBytes(term)
			if !ok {
				t.Fatalf("index %d missing term %x", idxID, term)
			}
			if gotMask != refBy[idxID].masks[tid] {
				t.Fatalf("index %d term %x mask mismatch: got=%v want=%v",
					idxID, term, gotMask, refBy[idxID].masks[tid])
			}
		}
	}
}

func TestPrimaryExactTrieZeroAllocWarmPaths(t *testing.T) {
	defs := liveExactTrieIndexDefs(8)
	c, f, _ := openLiveTrieTable(t, defs)
	defer f.Close()
	defer c.Close()

	// Seed table so primaryEpoch exists and is hydrated.
	if _, err := c.Put([]byte("seed"), makeLiveTrieDoc(0, "")); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	epoch := c.primaryEpoch
	if epoch == nil {
		t.Fatal("expected primaryEpoch")
	}
	oldDoc := makeLiveTrieDoc(0, "us-east-1")
	newDoc := makeLiveTrieDoc(0, "eu-west-1")
	route := storeio.ResidentPrimaryRoute{Bucket: 0}

	// Warm preparePrimaryExactDeltaRaw scratch once.
	warmCall := func(oldRaw, src []byte) {
		prepared := primaryExactPrepared{
			active:         true,
			gen:            epoch.baseGen + 1,
			termLinks:      c.exactTermLinkScratch[:0],
			tileLinks:      c.exactTileLinkScratch[:0],
			termRecordMark: epoch.termRecordN,
			tileRecordMark: epoch.tileRecordN,
		}
		ok, err := c.preparePrimaryExactDeltaRaw(
			epoch, &prepared, route, oldRaw, src, false, true, 0, 0, epoch.baseGen+1,
		)
		c.unwindPrimaryExactPrepared(&prepared)
		if err != nil || !ok {
			t.Fatalf("preparePrimaryExactDeltaRaw ok=%v err=%v", ok, err)
		}
	}
	warmCall(oldDoc, oldDoc)
	warmCall(oldDoc, newDoc)

	if allocs := alloctest.PerRun(100, func() {
		warmCall(oldDoc, oldDoc)
	}); allocs != 0 {
		t.Fatalf("unchanged preparePrimaryExactDeltaRaw allocs = %.2f, want 0", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		warmCall(oldDoc, newDoc)
	}); allocs != 0 {
		t.Fatalf("partial preparePrimaryExactDeltaRaw allocs = %.2f, want 0", allocs)
	}

	// Warm live ExactIndexPlan.DeriveLeafTermsInto scratch once (the trie+DAG
	// extraction/encoding core inside derivePublishedContribution). Note that
	// exactBucketIndexContribution intentionally retains its immutable keyArena
	// contract (reset sets keyArena=nil), so we assert 0.00 allocs/run on the
	// trie/DAG derivation kernel itself.
	plan := c.cachedExactIndexPlan()
	if plan == nil {
		t.Fatal("expected active ExactIndexPlan")
	}
	ts := c.exactTermScratch()
	docs := make([][]byte, 256)
	for i := range docs {
		docs[i] = makeLiveTrieDoc(i, "")
	}
	var sinkBytes int
	deriveTermsOnce := func() {
		sinkBytes = 0
		if err := plan.DeriveLeafTermsInto(docs, ts, func(_, _ int, term []byte) error {
			sinkBytes += len(term)
			return nil
		}); err != nil {
			t.Fatalf("DeriveLeafTermsInto: %v", err)
		}
	}
	deriveTermsOnce()
	if sinkBytes == 0 {
		t.Fatal("expected non-empty derived terms")
	}
	if allocs := alloctest.PerRun(100, deriveTermsOnce); allocs != 0 {
		t.Fatalf("live DeriveLeafTermsInto warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkLiveDurableExactIndexWrites(b *testing.B) {
	for _, idxCount := range []int{1, 4, 8} {
		defs := liveExactTrieIndexDefs(idxCount)
		for _, mode := range []string{"Trie", "Fallback"} {
			b.Run(fmt.Sprintf("Indexes=%d/Mode=%s/Op=Insert", idxCount, mode), func(b *testing.B) {
				c, f, _ := openLiveTrieTable(b, defs)
				defer f.Close()
				defer c.Close()
				if mode == "Fallback" {
					c.exactIndexPlan = nil
					c.exactIndexPlanReady = true
					c.exactIndexPlanHash = c.options.indexCatalogHash
				} else {
					_ = c.cachedExactIndexPlan()
				}
				const pool = 2048
				docs := make([][]byte, pool)
				for i := range pool {
					docs[i] = makeLiveTrieDoc(i, "")
				}
				var keyBuf [16]byte
				copy(keyBuf[:], "ins-000000000000")
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					v := i
					for pos := 15; pos >= 4; pos-- {
						keyBuf[pos] = byte('0' + v%10)
						v /= 10
					}
					if _, err := c.Put(keyBuf[:], docs[i%pool]); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			})

			b.Run(fmt.Sprintf("Indexes=%d/Mode=%s/Op=PartialUpdate", idxCount, mode), func(b *testing.B) {
				c, f, _ := openLiveTrieTable(b, defs)
				defer f.Close()
				defer c.Close()
				const nRows = 1024
				keys := make([][]byte, nRows)
				docsA := make([][]byte, nRows)
				docsB := make([][]byte, nRows)
				for i := range nRows {
					keys[i] = fmt.Appendf(nil, "u-%06d", i)
					// Use case 0 docs so every indexed path is populated.
					docsA[i] = makeLiveTrieDoc(i*6, "us-east-1")
					docsB[i] = makeLiveTrieDoc(i*6, "eu-west-1")
					if _, err := c.Put(keys[i], docsA[i]); err != nil {
						b.Fatal(err)
					}
				}
				if err := c.Flush(); err != nil {
					b.Fatal(err)
				}
				if mode == "Fallback" {
					c.exactIndexPlan = nil
					c.exactIndexPlanReady = true
					c.exactIndexPlanHash = c.options.indexCatalogHash
				} else {
					_ = c.cachedExactIndexPlan()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					slot := i % nRows
					doc := docsB[slot]
					if (i/nRows)&1 == 1 {
						doc = docsA[slot]
					}
					if _, err := c.Put(keys[slot], doc); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			})

			b.Run(fmt.Sprintf("Indexes=%d/Mode=%s/Op=UnchangedUpdate", idxCount, mode), func(b *testing.B) {
				c, f, _ := openLiveTrieTable(b, defs)
				defer f.Close()
				defer c.Close()
				const nRows = 1024
				keys := make([][]byte, nRows)
				docs := make([][]byte, nRows)
				for i := range nRows {
					keys[i] = fmt.Appendf(nil, "s-%06d", i)
					docs[i] = makeLiveTrieDoc(i*6, "us-east-1")
					if _, err := c.Put(keys[i], docs[i]); err != nil {
						b.Fatal(err)
					}
				}
				if err := c.Flush(); err != nil {
					b.Fatal(err)
				}
				if mode == "Fallback" {
					c.exactIndexPlan = nil
					c.exactIndexPlanReady = true
					c.exactIndexPlanHash = c.options.indexCatalogHash
				} else {
					_ = c.cachedExactIndexPlan()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					slot := i % nRows
					if _, err := c.Put(keys[slot], docs[slot]); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			})

			b.Run(fmt.Sprintf("Indexes=%d/Mode=%s/Op=DeriveLeaf256", idxCount, mode), func(b *testing.B) {
				c, f, _ := openLiveTrieTable(b, defs)
				defer f.Close()
				defer c.Close()
				rows := make([]storeio.CommonPrimaryLeafRecord, 256)
				for i := range rows {
					rows[i].Slot = uint8(i)
					rows[i].Value.Inline = makeLiveTrieDoc(i, "")
				}
				if mode == "Fallback" {
					c.exactIndexPlan = nil
					c.exactIndexPlanReady = true
					c.exactIndexPlanHash = c.options.indexCatalogHash
				} else {
					_ = c.cachedExactIndexPlan()
				}
				work := new(structuralPostingScratch)
				dst := make(map[storeio.BucketID]*structuralBucketContribution)
				// Warm slab capacity once before timing.
				live, by, err := c.derivePublishedContribution(nil, 0, storeio.CommonPrimaryLeafBounds{}, rows, work)
				if err != nil {
					b.Fatal(err)
				}
				dst[0] = &structuralBucketContribution{live: live, byIndex: by}
				work.recycle(dst)
				delete(dst, 0)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					live, by, err := c.derivePublishedContribution(nil, 0, storeio.CommonPrimaryLeafBounds{}, rows, work)
					if err != nil {
						b.Fatal(err)
					}
					dst[0] = &structuralBucketContribution{live: live, byIndex: by}
					work.recycle(dst)
					delete(dst, 0)
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "leaves/s")
			})
		}
	}
}
