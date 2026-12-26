package durable

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
)

// Layered durable builds: a sidecar base minus tombstones plus an in-memory
// delta, checked after every mutation against a fresh full build of the same
// snapshot — hits and float scores bit-identical, tie-aware at a top-K cut,
// across two indexes on one table and every operator family.

// layeredDurableQueries spans every operator family over layeredWords.
var layeredDurableQueries = []string{
	`apple`, `gem`, `zzz`, `apple^2`, `apple AND banana`, `apple OR gem`, `apple AND NOT banana`,
	`(apple OR banana) AND NOT (cherry AND date)`, `apple OR (banana AND (cherry OR date))`,
	`(apple^2 OR banana^0.5)^1.5 AND (cherry OR gem^3)`, `apple AND banana AND gem`, `apple OR banana OR cherry`,
	`*`, `* AND NOT apple`, `AT LEAST 2 OF [apple banana cherry gem]`,
	`"apple banana"`, `"apple _ cherry"`, `"apple banana"~2`, `"[apple cherry] banana"`, `"_ _"`,
	`apple NEAR/2 banana`, `apple THEN/1 cherry`, `(apple NEAR/3 banana) WITHIN 3`, `apple BEFORE banana`,
	`(apple NEAR/5 banana) ENCLOSES cherry`, `apple IN FIRST 3 WORDS`, `apple IN LAST 25%`,
	`app*`, `*an*`, `aple~1`, `gen~1`, `MATCHES [ab].*`, `apple TO cherry`, `"app* banana"`,
	`luxury`, `lux*`, `luxury~1`,
}

var layeredWords = []string{"apple", "banana", "cherry", "date", "elder", "fig"}

// layeredBody draws a deterministic body over layeredWords.
func layeredBody(i, v int) string {
	body := fmt.Sprintf("%s %s filler %s", layeredWords[i%6], layeredWords[(i*7+v)%6], layeredWords[(i+v)%6])
	if (i+v)%13 == 0 {
		body += " gem"
	}
	if (i*3+v)%5 == 0 {
		body += " " + layeredWords[(i+2)%6] + " " + layeredWords[(i+3)%6]
	}
	return body
}

func layeredDoc(i, v int) string {
	return fmt.Sprintf(`{"body":%q,"title":%q}`, layeredBody(i, v), layeredBody(i*5+1, v+3))
}

// openLayeredTinDatabase opens (creating on first use) a table with two
// tin indexes, over /body and /title.
func openLayeredTinDatabase(t *testing.T, dir string) (*Database, *Table) {
	t.Helper()
	options := testDatabaseOptions()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := db.Table("docs"); ok {
		return db, c
	}
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
		{Name: "title_tin", Paths: []string{"/title"}, Kind: store.IndexTin},
	}
	c, err := db.CreateTable("docs", options)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return db, c
}

// openReopenedLayeredFixture writes n documents, persists the sidecar at
// Close, and reopens: the first query serves from the sidecar.
func openReopenedLayeredFixture(t *testing.T, dir string, n int) (*Database, *Table) {
	t.Helper()
	db, c := openLayeredTinDatabase(t, dir)
	for i := 0; i < n; i++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", i), layeredDoc(i, 0))
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := snap.TinBuildForPath("/body"); err != nil {
		t.Fatal(err)
	}
	_ = snap.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, c = openLayeredTinDatabase(t, dir)
	t.Cleanup(func() {
		_ = db.Close()
		// Every base file closes by its holders' releases; one Close had
		// to force shut is a leaked reference.
		if open, _, _, forced := tinBaseFileStats(c); open != 0 || forced != 0 {
			t.Errorf("after Close: %d base files open, %d force-closed", open, forced)
		}
	})
	return db, c
}

// waitTinCompactorIdle blocks until the compactor goroutine exits.
func waitTinCompactorIdle(c *Table) {
	s := &c.tinCompactor
	s.mu.Lock()
	for s.running {
		s.idle.Wait()
	}
	s.mu.Unlock()
}

func setTinCompactRows(t *testing.T, rows int) {
	t.Helper()
	tinCompactRowsOverride = rows
	t.Cleanup(func() { tinCompactRowsOverride = 0 })
}

// scoredByKey maps a ranking to keys through keys.
func scoredByKey(keys tinKeySlab, scored []tin.Scored) []TinHit {
	hits := make([]TinHit, 0, len(scored))
	for _, s := range scored {
		hits = append(hits, TinHit{Key: string(keys.at(int(s.Doc))), Score: s.Score})
	}
	return hits
}

// assertTieAwareRanking checks a top-K ranking against the fresh full
// ranking: the same score sequence bit for bit, the same keys above the
// cut's score, and keys at the cut's score drawn from the fresh ties.
func assertTieAwareRanking(t *testing.T, label string, got []TinHit, full []TinHit, k int) {
	t.Helper()
	want := full
	if k > 0 && len(want) > k {
		want = want[:k]
	}
	if len(got) != len(want) {
		t.Fatalf("%s top-%d: %d hits, want %d", label, k, len(got), len(want))
	}
	if len(want) == 0 {
		return
	}
	cut := want[len(want)-1].Score
	gotKeys, wantKeys := map[string]bool{}, map[string]bool{}
	for i := range want {
		if math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
			t.Fatalf("%s top-%d rank %d: score %v, want %v", label, k, i, got[i].Score, want[i].Score)
		}
		if want[i].Score != cut {
			wantKeys[want[i].Key] = true
		}
		if got[i].Score != cut {
			gotKeys[got[i].Key] = true
		}
	}
	if !reflect.DeepEqual(gotKeys, wantKeys) {
		t.Fatalf("%s top-%d: keys above the cut %v, want %v", label, k, gotKeys, wantKeys)
	}
	ties := map[string]bool{}
	for _, h := range full {
		if h.Score == cut {
			ties[h.Key] = true
		}
	}
	for _, h := range got {
		if h.Score == cut && !ties[h.Key] {
			t.Fatalf("%s top-%d: key %q at the cut is not a fresh tie", label, k, h.Key)
		}
	}
}

// assertLayeredDurableParity checks every index of snap's build against a
// fresh full build of the same snapshot: ASTs, match sets, full and cut
// rankings, and pinned SCORE() statistics. With onDisk, every index must
// also serve from disk-backed postings without hydration; without it (an
// old generation whose leaf diff may legitimately decline to a full scan)
// only the results are pinned.
func assertLayeredDurableParity(t *testing.T, c *Table, snap *Snapshot, label string, onDisk ...bool) {
	t.Helper()
	paths, err := compileSnapshotTinPaths(snap)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := buildTinSnapshot(snap, paths)
	if err != nil {
		t.Fatal(err)
	}
	build, err := c.tinBuild(snap)
	if err != nil {
		t.Fatal(err)
	}
	var scratch tin.SealedReadScratch
	var ts tin.TextScratch
	for _, p := range paths {
		freshIx := fresh.indexAt(p.name)
		handle, err := snap.TinBuildForPath(p.path)
		if err != nil {
			t.Fatal(err)
		}
		disk := len(onDisk) == 0 || onDisk[0]
		if disk && !handle.Streams() {
			t.Fatalf("%s %s: build does not stream from disk", label, p.name)
		}
		texts := map[string]string{}
		if err := snap.RangeRaw(func(key, value []byte) error {
			var parser tinRowParser
			return parser.rowTexts([]tinDefSpec{p}, value, func(_ int, text string, ok bool) {
				if ok {
					texts[string(key)] = strings.Clone(text)
				}
			})
		}); err != nil {
			t.Fatal(err)
		}
		for _, input := range layeredDurableQueries {
			ql := fmt.Sprintf("%s %s %q", label, p.name, input)
			qh, errH := handle.ParseTINQL(input)
			qf, errF := freshIx.ParseTINQL(input)
			if (errH == nil) != (errF == nil) {
				t.Fatalf("%s: parse errors build %v, fresh %v", ql, errH, errF)
			}
			if errF != nil {
				continue
			}
			if !reflect.DeepEqual(qh, qf) {
				t.Fatalf("%s: AST %+v, fresh %+v", ql, qh, qf)
			}
			ids, err := handle.Match(qh, &scratch, nil)
			if err != nil {
				t.Fatal(err)
			}
			gotMatch := make([]string, 0, len(ids))
			for _, id := range ids {
				gotMatch = append(gotMatch, string(build.keyAt(uint64(id))))
			}
			var wantMatch []string
			for _, id := range freshIx.Match(qf, nil) {
				wantMatch = append(wantMatch, string(fresh.keyAt(uint64(id))))
			}
			sort.Strings(gotMatch)
			sort.Strings(wantMatch)
			if !slices.Equal(gotMatch, wantMatch) && !(len(gotMatch) == 0 && len(wantMatch) == 0) {
				t.Fatalf("%s: Match %d keys, want %d", ql, len(gotMatch), len(wantMatch))
			}
			full := scoredByKey(fresh.flattenKeys(), freshIx.Score(qf, 0, nil))
			buildFlatKeys := build.flattenKeys()
			for _, k := range []int{0, 1, 3, 10, len(full) + 1} {
				scored, err := handle.Score(qh, k, &scratch, nil)
				if err != nil {
					t.Fatal(err)
				}
				assertTieAwareRanking(t, ql, scoredByKey(buildFlatKeys, scored), full, k)
			}
			st, err := handle.RefreshScoreStats(qh, nil, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			wantSt := freshIx.RefreshScoreStats(qf, nil)
			for _, h := range full[:min(len(full), 5)] {
				g, w := tin.ScoreSingle(texts[h.Key], qh, st, &ts), tin.ScoreSingle(texts[h.Key], qf, wantSt, &ts)
				if math.Float64bits(g) != math.Float64bits(w) || math.Float64bits(g) != math.Float64bits(h.Score) {
					t.Fatalf("%s: ScoreSingle(%q) = %v under build stats, %v fresh, Score %v", ql, h.Key, g, w, h.Score)
				}
			}
		}
		if streaming, hydrated, _ := TinBuildStateForTest(c, snap, p.name); disk && (!streaming || hydrated) {
			t.Fatalf("%s %s: streaming=%v hydrated=%v, want streaming and unhydrated", label, p.name, streaming, hydrated)
		}
	}
}

// layeredMutation applies one random mutation: insert, update, delete, or a
// non-string value in one field.
func layeredMutation(t *testing.T, c *Table, rng *uint64, n *int, step int) {
	t.Helper()
	next := func(m int) int {
		*rng ^= *rng << 13
		*rng ^= *rng >> 7
		*rng ^= *rng << 17
		return int(*rng % uint64(m))
	}
	i := next(*n)
	key := fmt.Sprintf("doc-%05d", i)
	switch next(5) {
	case 0:
		key = fmt.Sprintf("doc-%05d", *n)
		*n = *n + 1
		mustPut(t, c, key, layeredDoc(i, step+1))
	case 1:
		mustPut(t, c, key, layeredDoc(i, step+1))
	case 2:
		if _, err := c.Delete([]byte(key)); err != nil {
			t.Fatal(err)
		}
	case 3:
		mustPut(t, c, key, fmt.Sprintf(`{"body":42,"title":%q}`, layeredBody(i, step+2)))
	case 4:
		mustPut(t, c, key, fmt.Sprintf(`{"body":"luxury %s"}`, layeredBody(i, step+3)))
	}
}

// Given a reopened table serving two tin indexes from its sidecar, when
// random inserts, updates, deletes, and non-string values land one at a time,
// then every generation's build matches a fresh full build bit for bit,
// streams from disk without hydrating, and the table never full-scans;
// older snapshots queried after newer ones (reverse derivation) still match.
func TestDurableTinLayeredRandomizedParity(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprintf("compact=%v", compact), func(t *testing.T) {
			if compact {
				// A step changes up to three leaves of 256 rows, and a build
				// declines past four times this many delta and dead rows.
				setTinCompactRows(t, 400)
			}
			_, c := openReopenedLayeredFixture(t, t.TempDir(), 1500)
			rng, n := uint64(0x5eed|1), 1500
			var snaps []*Snapshot
			defer func() {
				for _, s := range snaps {
					_ = s.Close()
				}
			}()
			for step := 0; step < 14; step++ {
				for m := 0; m < 1+step%3; m++ {
					layeredMutation(t, c, &rng, &n, step)
				}
				snap, err := c.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				snaps = append(snaps, snap)
				assertLayeredDurableParity(t, c, snap, fmt.Sprintf("step %d", step))
				if compact {
					waitTinCompactorIdle(c)
				}
			}
			if c.tinFullBuilds != 0 {
				t.Fatalf("tinFullBuilds = %d, want 0", c.tinFullBuilds)
			}
			for i, snap := range snaps {
				assertLayeredDurableParity(t, c, snap, fmt.Sprintf("revisit %d", i), false)
			}
			runs, errs, err := c.tinCompactStats()
			if errs != 0 {
				t.Fatalf("compaction failed: %v", err)
			}
			if compact && (runs == 0 || c.tinCompactions == 0) {
				t.Fatalf("compactions: runs=%d installed=%d, want some", runs, c.tinCompactions)
			}
		})
	}
}

// Given a reopened table, when writes and queries of every family run,
// then no full scan ever happens: the first build loads the sidecar, every
// later one is a layered leaf diff.
func TestDurableTinLayeredReopenNoFullScan(t *testing.T) {
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	before := c.snapshotFullScanCalls.Load()
	for step := 0; step < 6; step++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", step*97), layeredDoc(step, 9))
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"/body", "/title"} {
			b, err := snap.TinBuildForPath(path)
			if err != nil {
				t.Fatal(err)
			}
			var scratch tin.SealedReadScratch
			for _, input := range layeredDurableQueries {
				q, err := b.ParseTINQL(input)
				if err != nil {
					continue
				}
				if _, err := b.Score(q, 5, &scratch, nil); err != nil {
					t.Fatal(err)
				}
				if _, err := b.Match(q, &scratch, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, name := range []string{"body_tin", "title_tin"} {
			if streaming, hydrated, cached := TinBuildStateForTest(c, snap, name); !cached || !streaming || hydrated {
				t.Fatalf("step %d %s: streaming=%v hydrated=%v cached=%v", step, name, streaming, hydrated, cached)
			}
		}
		_ = snap.Close()
	}
	if got := c.snapshotFullScanCalls.Load(); got != before {
		t.Fatalf("full scans %d, want %d", got, before)
	}
	if c.tinFullBuilds != 0 || c.tinPersistedLoads != 1 || c.tinIncrementalBuilds != 6 {
		t.Fatalf("builds full=%d loads=%d incremental=%d, want 0/1/6", c.tinFullBuilds, c.tinPersistedLoads, c.tinIncrementalBuilds)
	}
}

// Given a reopened table and a snapshot taken before a write, when the
// older snapshot builds first — its router has advanced past it, so it can
// neither match nor diff against the sidecar and full-scans — then the
// current generation still loads the sidecar and serves layered from disk,
// and later generations stay layered.
func TestDurableTinLayeredStaleSnapshotFirstKeepsSidecarBase(t *testing.T) {
	for _, staleFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("staleFirst=%v", staleFirst), func(t *testing.T) {
			_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
			old, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer old.Close()
			mustPut(t, c, "doc-00007", layeredDoc(7, 11))
			stale := func() {
				assertLayeredDurableParity(t, c, old, "stale snapshot", false)
				if c.tinFullBuilds != 1 {
					t.Fatalf("stale snapshot: full builds %d, want 1", c.tinFullBuilds)
				}
			}
			if staleFirst {
				stale()
			}
			for step := 0; step < 3; step++ {
				if step > 0 {
					mustPut(t, c, fmt.Sprintf("doc-%05d", step*311), layeredDoc(step, 12))
				}
				snap, err := c.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				assertLayeredDurableParity(t, c, snap, fmt.Sprintf("current step %d", step))
				_ = snap.Close()
				if step == 0 && !staleFirst {
					stale()
				}
			}
			if c.tinFullBuilds != 1 || c.tinPersistedLoads != 1 || c.tinIncrementalBuilds != 3 {
				t.Fatalf("builds full=%d loads=%d incremental=%d, want 1/1/3", c.tinFullBuilds, c.tinPersistedLoads, c.tinIncrementalBuilds)
			}
		})
	}
}

// Given a reader querying a snapshot older than every later write, when
// more newer generations are built than the cache holds, then the older
// snapshot's build stays cached while it is queried: only its first query
// full-scans.
func TestDurableTinStaleSnapshotBuildSurvivesNewerGenerations(t *testing.T) {
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	old, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	for w := 0; w < 2*maxDurableTinCacheGenerations; w++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", w*131), layeredDoc(w, 13))
		_ = tinSearchKeys(t, c, "apple")
		if _, err := old.TinBuildForPath("/body"); err != nil {
			t.Fatal(err)
		}
		if c.tinFullBuilds != 1 {
			t.Fatalf("write %d: full builds %d, want 1 (the older snapshot's first query)", w, c.tinFullBuilds)
		}
	}
	assertLayeredDurableParity(t, c, old, "older snapshot", false)
}

// Given layered builds, when the durable save runs, then it compacts by
// streaming merge (no hydration), the reopened sidecar matches a fresh build
// under densely remapped ordinals, and a crash at every save stage reopens
// to a correct index.
func TestDurableTinLayeredSaveCrashMatrix(t *testing.T) {
	dir := t.TempDir()
	_, c := openReopenedLayeredFixture(t, dir, 2000)
	stages := []tinSidecarSaveStage{tinSidecarSaveWrite, tinSidecarSaveSync, tinSidecarSaveRename, tinSidecarSaveRenamed}
	images := make(map[tinSidecarSaveStage]string, len(stages))
	for _, stage := range stages {
		images[stage] = t.TempDir()
	}
	var mu sync.Mutex
	captured := map[tinSidecarSaveStage]bool{}
	var captureErr error
	setTinSidecarSaveHook(t, func(stage tinSidecarSaveStage) {
		mu.Lock()
		defer mu.Unlock()
		if image, ok := images[stage]; ok && !captured[stage] && captureErr == nil {
			captureErr = copyTinCrashImage(dir, image)
			captured[stage] = true
		}
	})
	for i := 100; i < 130; i += 7 {
		mustPut(t, c, fmt.Sprintf("doc-%05d", i), layeredDoc(i, 7))
	}
	if _, err := c.Delete([]byte("doc-01451")); err != nil {
		t.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	assertLayeredDurableParity(t, c, snap, "pre-save")
	_ = snap.Close()
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	waitTinSidecarSaverIdle(c)
	setTinSidecarSaveHook(t, nil)
	if saves, errs, err := c.tinSidecarSaveStats(); saves == 0 || errs != 0 {
		t.Fatalf("saves=%d errs=%d err=%v", saves, errs, err)
	}
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	if len(captured) != len(stages) {
		t.Fatalf("captured %d of %d stages", len(captured), len(stages))
	}
	// The installed sidecar serves the saved generation unchanged.
	snap, err = c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	assertLayeredDurableParity(t, c, snap, "post-install")
	_ = snap.Close()
	if c.tinInstalls == 0 {
		t.Fatal("the save did not install its sidecar")
	}
	for _, stage := range stages {
		dbImage, cImage := openLayeredTinDatabase(t, images[stage])
		snapImage, err := cImage.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		assertLayeredDurableParity(t, cImage, snapImage, fmt.Sprintf("crash at save stage %d", stage))
		_ = snapImage.Close()
		if cImage.tinFullBuilds != 0 {
			t.Fatalf("save stage %d image full-scanned", stage)
		}
		if err := dbImage.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Given a layered build past the compaction trigger, when the background
// compaction runs, then at every stage a crash reopens from the durable
// sidecar to a correct index with no scratch base left behind, compaction
// runs concurrently with writes and readers, and parity holds across the
// compaction boundary.
func TestDurableTinLayeredCompactionCrashAndConcurrency(t *testing.T) {
	setTinCompactRows(t, 300)
	dir := t.TempDir()
	_, c := openReopenedLayeredFixture(t, dir, 3000)
	stages := []tinCompactStage{tinCompactCreated, tinCompactWritten, tinCompactInstalled}
	images := make(map[tinCompactStage]string, len(stages))
	for _, stage := range stages {
		images[stage] = t.TempDir()
	}
	var mu sync.Mutex
	captured := map[tinCompactStage]bool{}
	var captureErr error
	tinCompactHook = func(stage tinCompactStage, _ uint64) {
		mu.Lock()
		defer mu.Unlock()
		if image, ok := images[stage]; ok && !captured[stage] && captureErr == nil {
			captureErr = copyTinCrashImage(dir, image)
			captured[stage] = true
		}
	}
	t.Cleanup(func() { tinCompactHook = nil })

	// Readers hammer older snapshots while writes and compactions proceed.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errs := make(chan error, 8)
	old, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var scratch tin.SealedReadScratch
			for {
				select {
				case <-stop:
					return
				default:
				}
				b, err := old.TinBuildForPath("/body")
				if err != nil {
					errs <- err
					return
				}
				q, err := b.ParseTINQL("apple OR gem")
				if err != nil {
					errs <- err
					return
				}
				if _, err := b.Score(q, 5, &scratch, nil); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	rng, n := uint64(0xc0ffee), 3000
	for step := 0; step < 10; step++ {
		layeredMutation(t, c, &rng, &n, step)
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		assertLayeredDurableParity(t, c, snap, fmt.Sprintf("step %d", step))
		_ = snap.Close()
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	waitTinCompactorIdle(c)
	tinCompactHook = nil
	if runs, cerrs, err := c.tinCompactStats(); runs == 0 || cerrs != 0 || c.tinCompactions == 0 {
		t.Fatalf("compactions runs=%d errs=%d installed=%d err=%v", runs, cerrs, c.tinCompactions, err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	assertLayeredDurableParity(t, c, snap, "after compactions")
	_ = snap.Close()
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	for _, stage := range stages {
		if !captured[stage] {
			t.Fatalf("no image for compaction stage %d", stage)
		}
		// The scratch base keeps its name until it is written: a crash
		// before install leaves it (empty at creation, whole once
		// written), and an installed one is already unlinked.
		scratch, _ := filepath.Glob(filepath.Join(images[stage], "*"+tinCompactInfix+"*"))
		switch stage {
		case tinCompactCreated, tinCompactWritten:
			if len(scratch) != 1 {
				t.Fatalf("stage %d image scratch bases %v, want one", stage, scratch)
			}
			fi, err := os.Stat(scratch[0])
			if err != nil {
				t.Fatal(err)
			}
			if written := fi.Size() > 0; written != (stage == tinCompactWritten) {
				t.Fatalf("stage %d image scratch base holds %d bytes", stage, fi.Size())
			}
		case tinCompactInstalled:
			if len(scratch) != 0 {
				t.Fatalf("installed image scratch bases %v, want none", scratch)
			}
		}
		// A scratch base a platform could not unlink survives a crash
		// too: the reopen must remove it, never trust it.
		stray := filepath.Join(images[stage], filepath.Base(c.tinSidecarPath)+tinCompactInfix+"stray")
		if err := os.WriteFile(stray, []byte("not a base"), 0o600); err != nil {
			t.Fatal(err)
		}
		dbImage, cImage := openLayeredTinDatabase(t, images[stage])
		if left, _ := filepath.Glob(filepath.Join(images[stage], "*"+tinCompactInfix+"*")); len(left) != 0 {
			t.Fatalf("stage %d: scratch bases survived the reopen: %v", stage, left)
		}
		snapImage, err := cImage.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		assertLayeredDurableParity(t, cImage, snapImage, fmt.Sprintf("crash at compaction stage %d", stage))
		_ = snapImage.Close()
		if err := dbImage.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Given a table that compacted and saved, when it closes, then neither
// goroutine runs and no temp or scratch file remains; when it is dropped, no
// sidecar file of any kind remains.
func TestDurableTinLayeredCloseAndDropLeaveNothing(t *testing.T) {
	setTinCompactRows(t, 300)
	dir := t.TempDir()
	db, c := openReopenedLayeredFixture(t, dir, 2000)
	rng, n := uint64(0xd0d0), 2000
	for step := 0; step < 6; step++ {
		layeredMutation(t, c, &rng, &n, step)
		_ = tinSearchKeys(t, c, "apple")
	}
	waitTinCompactorIdle(c)
	if c.tinCompactions == 0 {
		t.Fatal("setup: no compaction ran")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*tinCompactor{&c.tinCompactor} {
		s.mu.Lock()
		running, closed := s.running, s.closed
		s.mu.Unlock()
		if running || !closed {
			t.Fatalf("compactor after Close: running=%v closed=%v", running, closed)
		}
	}
	c.tinSaver.mu.Lock()
	saverRunning := c.tinSaver.running
	c.tinSaver.mu.Unlock()
	if saverRunning {
		t.Fatal("saver still running after Close")
	}
	assertNoTinStrays := func(label string, wantSidecar bool) {
		t.Helper()
		matches, err := filepath.Glob(filepath.Join(dir, "*.tin*"))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range matches {
			if filepath.Ext(m) == tinSidecarSuffix && wantSidecar {
				continue
			}
			t.Fatalf("%s: stray file %s", label, m)
		}
	}
	assertNoTinStrays("after Close", true)
	db, _ = openLayeredTinDatabase(t, dir)
	if err := db.DropTable("docs"); err != nil {
		t.Fatal(err)
	}
	assertNoTinStrays("after DropTable", false)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// Given a never-reopened table whose first build is a full heap scan,
// when compaction folds it onto a scratch base, then later generations
// layer over that base (no hydration, no further full scan) and match
// fresh builds, though the synchronous lane rooted nothing yet.
func TestDurableTinLayeredHeapBuildCompacts(t *testing.T) {
	setTinCompactRows(t, 300)
	db, c := openLayeredTinDatabase(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })
	for i := 0; i < 2000; i++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", i), layeredDoc(i, 0))
	}
	_ = tinSearchKeys(t, c, "apple")
	waitTinCompactorIdle(c)
	if c.tinFullBuilds != 1 || c.tinCompactions != 1 {
		t.Fatalf("full=%d compactions=%d, want 1/1", c.tinFullBuilds, c.tinCompactions)
	}
	rng, n := uint64(0xfeed), 2000
	for step := 0; step < 4; step++ {
		layeredMutation(t, c, &rng, &n, step)
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		assertLayeredDurableParity(t, c, snap, fmt.Sprintf("step %d", step))
		_ = snap.Close()
		waitTinCompactorIdle(c)
	}
	if c.tinFullBuilds != 1 {
		t.Fatalf("full builds %d, want 1", c.tinFullBuilds)
	}
}
