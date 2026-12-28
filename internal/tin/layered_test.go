package tin

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// Layered differential: a layered view (sealed base minus tombstones plus
// delta) against a fresh index built from the live documents under the
// same DocIDs. Ordinals are equal on both sides, so every top-K cut —
// ties included — must match bit for bit.

// liveView is the read surface the layered view and a plain reader share.
type liveView interface {
	Match(q Query, scratch *SealedReadScratch, out []DocID) ([]DocID, error)
	Score(q Query, topK int, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error)
	RefreshScoreStats(q Query, st *ScoreStats, scratch *SealedReadScratch) (*ScoreStats, error)
	ParseTINQL(input string) (Query, error)
}

// layeredFields is one multi-index build: per field, the layered view over
// that field's base, all sharing one tombstone set.
type layeredFields struct {
	dead   *Tombstones
	layers []*Layered
	docs   []map[DocID]string // per field: the live documents
}

func freshIndex(docs map[DocID]string) *Index {
	ix := NewIndex()
	ids := make([]DocID, 0, len(docs))
	for id := range docs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		ix.Add(id, docs[id])
	}
	ix.Seal()
	return ix
}

func newLayeredFields(t testing.TB, docs []map[DocID]string) *layeredFields {
	lf := &layeredFields{}
	for _, d := range docs {
		lf.layers = append(lf.layers, NewLayered(sealedReaderOf(t, freshIndex(d))))
		lf.docs = append(lf.docs, copyDocs(d))
	}
	return lf
}

func copyDocs(d map[DocID]string) map[DocID]string {
	c := make(map[DocID]string, len(d))
	for k, v := range d {
		c[k] = v
	}
	return c
}

// deriveTo derives a child of lf whose live documents are target, the way
// a durable leaf diff does: a removed document is killed in every field,
// and every document in touched (a rewritten leaf) is killed and re-added
// whether or not its text changed.
func (lf *layeredFields) deriveTo(target []map[DocID]string, touched map[DocID]bool) *layeredFields {
	c := &layeredFields{dead: lf.dead.Derive()}
	for _, l := range lf.layers {
		c.layers = append(c.layers, l.Derive(c.dead))
	}
	kill := func(ord DocID) {
		for _, l := range c.layers {
			l.Remove(ord)
		}
		TombstoneLayers(c.dead, c.layers, ord)
	}
	all := map[DocID]bool{}
	for f := range target {
		for id := range lf.docs[f] {
			all[id] = true
		}
		for id := range target[f] {
			all[id] = true
		}
	}
	ids := make([]DocID, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		changed := touched[id]
		for f := range target {
			a, okA := lf.docs[f][id]
			b, okB := target[f][id]
			if okA != okB || a != b {
				changed = true
			}
		}
		if !changed {
			continue
		}
		kill(id)
		for f := range target {
			if text, ok := target[f][id]; ok {
				c.layers[f].Add(id, text)
			}
		}
	}
	for _, l := range c.layers {
		l.Freeze()
	}
	for _, d := range target {
		c.docs = append(c.docs, copyDocs(d))
	}
	return c
}

// layeredRNG is a deterministic xorshift.
type layeredRNG uint64

func (r *layeredRNG) next() uint64 {
	x := uint64(*r)
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	*r = layeredRNG(x)
	return x
}

func (r *layeredRNG) intn(n int) int { return int(r.next() % uint64(n)) }

// layeredText draws one document from the canon vocabulary plus a rare
// term and filler, so every operator family has hits.
func layeredText(r *layeredRNG, vocab []string) string {
	var words []string
	for _, w := range vocab {
		if r.intn(3) == 0 {
			continue
		}
		for f := 1 + r.intn(3); f > 0; f-- {
			words = append(words, w)
		}
	}
	for f := r.intn(6); f > 0; f-- {
		words = append(words, "filler")
	}
	if r.intn(20) == 0 {
		words = append(words, "gem")
	}
	if r.intn(40) == 0 {
		words = append(words, "zircon")
	}
	for i := len(words) - 1; i > 0; i-- {
		j := r.intn(i + 1)
		words[i], words[j] = words[j], words[i]
	}
	return strings.Join(words, " ")
}

var layeredVocabs = [][]string{
	{"apple", "banana", "cherry", "date", "elder", "fig"},
	{"apple", "quartz", "cherry", "basalt", "fig", "onyx"},
}

// checkViewParity runs q through every entry point of lv against ix.
func checkViewParity(t *testing.T, label string, ix *Index, lv liveView, q Query, scratch *SealedReadScratch) {
	t.Helper()
	wantM := ix.Match(q, nil)
	gotM, err := lv.Match(q, scratch, nil)
	if err != nil {
		t.Fatalf("%s: Match: %v", label, err)
	}
	if !slices.Equal(gotM, wantM) {
		t.Fatalf("%s: Match %v, want %v", label, gotM, wantM)
	}
	want := ix.Score(q, 0, nil)
	got, _, err := lv.Score(q, 0, scratch, nil)
	if err != nil {
		t.Fatalf("%s: Score: %v", label, err)
	}
	if d := scoredBitsEqual(got, want); d != "" {
		t.Fatalf("%s: Score(0): %s", label, d)
	}
	for _, k := range []int{1, 2, 3, 10, len(want) + 1} {
		got, _, err := lv.Score(q, k, scratch, nil)
		if err != nil {
			t.Fatalf("%s: Score(%d): %v", label, k, err)
		}
		if d := scoredBitsEqual(got, ix.Score(q, k, nil)); d != "" {
			t.Fatalf("%s: Score(%d): %s", label, k, d)
		}
	}
	wantSt := ix.RefreshScoreStats(q, nil)
	gotSt, err := lv.RefreshScoreStats(q, nil, scratch)
	if err != nil {
		t.Fatalf("%s: RefreshScoreStats: %v", label, err)
	}
	if gotSt.nDocs != wantSt.nDocs || math.Float64bits(gotSt.avg) != math.Float64bits(wantSt.avg) ||
		!slices.EqualFunc(gotSt.idfs, wantSt.idfs, func(a, b float64) bool { return math.Float64bits(a) == math.Float64bits(b) }) {
		t.Fatalf("%s: stats %+v, want %+v", label, gotSt, wantSt)
	}
}

// checkLayeredFields checks every field of lf against fresh indexes over
// its live documents: corpus totals and every term's df, every source
// query (AST and results), and every canonical shape.
func checkLayeredFields(t *testing.T, label string, lf *layeredFields, scratch *SealedReadScratch) {
	t.Helper()
	for f, l := range lf.layers {
		ix := freshIndex(lf.docs[f])
		flabel := fmt.Sprintf("%s field%d", label, f)
		checkLayeredStats(t, flabel, ix, l)
		for _, input := range sourceQueries {
			qi, errI := ix.ParseTINQL(input)
			ql, errL := l.ParseTINQL(input)
			if (errI == nil) != (errL == nil) {
				t.Fatalf("%s %q: parse errors fresh %v, layered %v", flabel, input, errI, errL)
			}
			if errI != nil {
				continue
			}
			if !reflect.DeepEqual(qi, ql) {
				t.Fatalf("%s %q: layered AST %+v, fresh %+v", flabel, input, ql, qi)
			}
			checkViewParity(t, flabel+" "+input, ix, l, qi, scratch)
		}
		for _, sh := range canonShapes(t) {
			checkViewParity(t, flabel+" canon "+sh.name, ix, l, sh.q, scratch)
		}
	}
}

// checkLayeredStats pins N, tokens, and the df of every term either layer
// or the fresh index knows — terms whose every posting is dead and terms
// only the delta holds included.
func checkLayeredStats(t *testing.T, label string, ix *Index, l *Layered) {
	t.Helper()
	n, tokens := l.corpus()
	if n != ix.nDocs || tokens != ix.tokens {
		t.Fatalf("%s: corpus (%d, %d), want (%d, %d)", label, n, tokens, ix.nDocs, ix.tokens)
	}
	terms := map[uint64]bool{}
	for _, h := range l.base.termHashes {
		terms[h] = true
	}
	if l.delta != nil {
		l.delta.dict.ForEach(func(h uint64, _ spellSpan) {
			terms[h] = true
		})
	}
	ix.dict.ForEach(func(h uint64, _ spellSpan) {
		terms[h] = true
	})
	var rs SealedReadScratch
	for h := range terms {
		got, err := l.liveDF(h, &rs)
		if err != nil {
			t.Fatal(err)
		}
		if want := ix.termDocCount(h); got != want {
			t.Fatalf("%s: df(%x) = %d, want %d", label, h, got, want)
		}
		posted, err := l.livePosted(h, &rs)
		if err != nil {
			t.Fatal(err)
		}
		if posted != ix.posted(h) {
			t.Fatalf("%s: posted(%x) = %v, want %v", label, h, posted, ix.posted(h))
		}
	}
}

// TestLayeredRandomizedParity interleaves inserts, updates, deletes, and
// non-string values (a field losing its text while the row lives) across
// two indexes sharing one tombstone set, derives every step from a
// randomly chosen earlier step (forward and reverse derivation, branching
// chains), and checks every step against fresh builds. The merged stream
// of every step, dense-remapped, must equal a fresh build too.
func TestLayeredRandomizedParity(t *testing.T) {
	for _, seed := range []uint64{0x1a7e, 0xbeef} {
		r := layeredRNG(seed)
		docs := make([]map[DocID]string, len(layeredVocabs))
		for f := range docs {
			docs[f] = map[DocID]string{}
		}
		next := DocID(0)
		for i := 0; i < 400; i++ {
			for f, v := range layeredVocabs {
				if r.intn(8) != 0 {
					docs[f][next] = layeredText(&r, v)
				}
			}
			next++
		}
		root := newLayeredFields(t, docs)
		steps := []*layeredFields{root}
		var scratch SealedReadScratch
		for step := 0; step < 12; step++ {
			parent := steps[r.intn(len(steps))]
			target := make([]map[DocID]string, len(docs))
			for f := range target {
				target[f] = copyDocs(steps[len(steps)-1].docs[f])
			}
			touched := map[DocID]bool{}
			for op := 0; op < 25; op++ {
				switch r.intn(4) {
				case 0: // insert
					for f, v := range layeredVocabs {
						if r.intn(4) != 0 {
							target[f][next] = layeredText(&r, v)
						}
					}
					touched[next] = true
					next++
				case 1: // update
					id := DocID(r.intn(int(next)))
					for f, v := range layeredVocabs {
						if _, ok := target[f][id]; ok || r.intn(2) == 0 {
							target[f][id] = layeredText(&r, v)
						}
					}
					touched[id] = true
				case 2: // delete
					id := DocID(r.intn(int(next)))
					for f := range target {
						delete(target[f], id)
					}
				case 3: // non-string value in one field: that field drops the row
					id := DocID(r.intn(int(next)))
					delete(target[r.intn(len(target))], id)
					touched[id] = true
				}
			}
			// A rewritten leaf re-indexes unchanged neighbours too.
			base := DocID(r.intn(int(next)))
			for id := base; id < base+16; id++ {
				touched[id] = true
			}
			child := parent.deriveTo(target, touched)
			steps = append(steps, child)
			label := fmt.Sprintf("seed=%x step=%d", seed, step)
			checkLayeredFields(t, label, child, &scratch)
			checkLayeredStream(t, label, child)
		}
		// Old views stay exact after newer ones exist.
		for i, s := range steps {
			checkLayeredFields(t, fmt.Sprintf("seed=%x revisit=%d", seed, i), s, &scratch)
		}
	}
}

// checkLayeredStream writes every field's live view as one stream under a
// dense remap and checks the reopened stream against a fresh build over
// the remapped documents.
func checkLayeredStream(t *testing.T, label string, lf *layeredFields) {
	t.Helper()
	live := map[DocID]bool{}
	for _, d := range lf.docs {
		for id := range d {
			live[id] = true
		}
	}
	order := make([]DocID, 0, len(live))
	for id := range live {
		order = append(order, id)
	}
	slices.Sort(order)
	rank := make(map[DocID]DocID, len(order))
	for i, id := range order {
		rank[id] = DocID(i)
	}
	remap := func(id DocID) DocID { return rank[id] }
	for f, l := range lf.layers {
		var buf bytes.Buffer
		if _, err := WriteLayeredStream(l, remap, &buf); err != nil {
			t.Fatalf("%s field%d: WriteLayeredStream: %v", label, f, err)
		}
		sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("%s field%d: open merged stream: %v", label, f, err)
		}
		remapped := make(map[DocID]string, len(lf.docs[f]))
		for id, text := range lf.docs[f] {
			remapped[rank[id]] = text
		}
		ix := freshIndex(remapped)
		if sr.Docs() != uint64(ix.nDocs) || sr.Tokens() != ix.tokens || len(sr.dict.Hashes) != ix.dict.Len() {
			t.Fatalf("%s field%d: merged stream docs=%d tokens=%d dict=%d, fresh %d %d %d", label, f,
				sr.Docs(), sr.Tokens(), len(sr.dict.Hashes), ix.nDocs, ix.tokens, ix.dict.Len())
		}
		for _, input := range sourceQueries {
			qi, errI := ix.ParseTINQL(input)
			qs, errS := sr.ParseTINQL(input)
			if (errI == nil) != (errS == nil) || (errI == nil && !reflect.DeepEqual(qi, qs)) {
				t.Fatalf("%s field%d %q: merged stream parse %+v %v, fresh %+v %v", label, f, input, qs, errS, qi, errI)
			}
			if errI == nil {
				checkViewParity(t, fmt.Sprintf("%s field%d merged %q", label, f, input), ix, sr, qi, nil)
			}
		}
		// The merged stream is a valid base for further layering: rewrite
		// its first document, add one past its last ordinal, and the new
		// view matches a fresh build of the edited corpus.
		if len(remapped) == 0 {
			continue
		}
		next := NewLayered(sr).Derive(new(Tombstones).Derive())
		dead := next.dead
		first, last := DocID(math.MaxUint32), DocID(0)
		for id := range remapped {
			first, last = min(first, id), max(last, id)
		}
		TombstoneLayers(dead, []*Layered{next}, first)
		next.Add(first, "apple rewritten banana")
		next.Add(last+1, "gem gem apple")
		next.Freeze()
		edited := maps.Clone(remapped)
		edited[first] = "apple rewritten banana"
		edited[last+1] = "gem gem apple"
		want := freshIndex(edited)
		for _, input := range sourceQueries {
			qi, errI := want.ParseTINQL(input)
			qs, errS := next.ParseTINQL(input)
			if (errI == nil) != (errS == nil) || (errI == nil && !reflect.DeepEqual(qi, qs)) {
				t.Fatalf("%s field%d %q: layered over merged parse %+v %v, fresh %+v %v", label, f, input, qs, errS, qi, errI)
			}
			if errI == nil {
				checkViewParity(t, fmt.Sprintf("%s field%d layered over merged %q", label, f, input), want, next, qi, nil)
			}
		}
	}
}

// TestLayeredDeadSkippedBeforePush tombstones the documents that would win
// every top-K: if a pruned kernel pushed a dead document before dropping
// it, the dead scores would set the threshold, every live block would
// look cold, and the live top-K would come back empty or wrong.
func TestLayeredDeadSkippedBeforePush(t *testing.T) {
	// The dead winners share block 0 with the best live documents; every
	// later block holds only long documents, whose bounds the live top-K
	// threshold beats, so pruning skips them.
	docs := map[DocID]string{}
	for i := 0; i < 2000; i++ {
		switch {
		case i < 8:
			docs[DocID(i)] = "apple apple apple apple apple banana banana banana"
		case i < 100:
			docs[DocID(i)] = "apple banana " + strings.Repeat("filler ", 1+i%3)
		default:
			docs[DocID(i)] = "apple banana " + strings.Repeat("filler ", 30+i%9)
		}
	}
	lf := newLayeredFields(t, []map[DocID]string{docs})
	target := copyDocs(docs)
	for i := 0; i < 8; i++ {
		delete(target, DocID(i))
	}
	child := lf.deriveTo([]map[DocID]string{target}, nil)
	ix := freshIndex(target)
	l := child.layers[0]
	var scratch SealedReadScratch
	for _, input := range []string{`apple`, `apple OR banana`, `apple AND banana`, `apple^2 OR banana`} {
		q, err := l.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range []int{1, 5, 10} {
			got, st, err := l.Score(q, k, &scratch, nil)
			if err != nil {
				t.Fatal(err)
			}
			if d := scoredBitsEqual(got, ix.Score(q, k, nil)); d != "" {
				t.Fatalf("%q top-%d: %s", input, k, d)
			}
			if q.Op != OpAnd && st.BlocksSkipped == 0 {
				t.Fatalf("%q top-%d: no block skipped; the test must exercise pruning", input, k)
			}
		}
	}
}

// TestLayeredBlockBoundsUnderTombstones kills, per block, the document
// carrying the block's max tf and the one carrying its min length: the
// headers' bounds stay valid upper bounds and every cut stays exact.
func TestLayeredBlockBoundsUnderTombstones(t *testing.T) {
	r := layeredRNG(0xb10c)
	docs := map[DocID]string{}
	for i := 0; i < 1024; i++ {
		var sb strings.Builder
		for w := r.intn(4); w >= 0; w-- {
			sb.WriteString("apple ")
		}
		for w := r.intn(12); w >= 0; w-- {
			sb.WriteString("filler ")
		}
		if r.intn(3) == 0 {
			sb.WriteString("banana")
		}
		docs[DocID(i)] = sb.String()
	}
	// Per 128-row block of apple: the max-tf and the min-length document.
	ix := freshIndex(docs)
	target := copyDocs(docs)
	p := ix.postingsOf(mustHash(t, "apple"))
	var ids []DocID
	ids = ix.appendList(ids, p)
	for b := 0; b < len(ids); b += sealedBlockRows {
		end := min(b+sealedBlockRows, len(ids))
		maxDoc, minDoc := ids[b], ids[b]
		for _, id := range ids[b:end] {
			if strings.Count(docs[id], "apple") > strings.Count(docs[maxDoc], "apple") {
				maxDoc = id
			}
			if len(docs[id]) < len(docs[minDoc]) {
				minDoc = id
			}
		}
		delete(target, maxDoc)
		delete(target, minDoc)
	}
	lf := newLayeredFields(t, []map[DocID]string{docs})
	child := lf.deriveTo([]map[DocID]string{target}, nil)
	fresh := freshIndex(target)
	var scratch SealedReadScratch
	for _, input := range []string{`apple`, `apple OR banana`, `apple AND banana`, `apple^3 OR banana^0.5`} {
		q, err := fresh.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		checkViewParity(t, input, fresh, child.layers[0], q, &scratch)
	}
}

// TestLayeredMemoInheritance pins the df memo across derivations: a child
// inherits its parent's exact entries as stale and advances them by its
// own newly dead ordinals, landing on the fresh df.
func TestLayeredMemoInheritance(t *testing.T) {
	r := layeredRNG(0x3e30)
	docs := map[DocID]string{}
	for i := 0; i < 600; i++ {
		docs[DocID(i)] = layeredText(&r, layeredVocabs[0])
	}
	lf := newLayeredFields(t, []map[DocID]string{docs})
	apple := mustHash(t, "apple")
	cur := lf
	var rs SealedReadScratch
	for step := 0; step < 6; step++ {
		target := copyDocs(cur.docs[0])
		for i := 0; i < 40; i++ {
			delete(target, DocID(r.intn(600)))
		}
		child := cur.deriveTo([]map[DocID]string{target}, nil)
		l := child.layers[0]
		if step > 0 {
			l.memo.mu.RLock()
			e, ok := l.memo.m.Get(apple)
			l.memo.mu.RUnlock()
			if !ok || !e.stale {
				t.Fatalf("step %d: apple memo entry %+v ok=%v, want an inherited stale entry", step, e, ok)
			}
		}
		got, err := l.liveDF(apple, &rs)
		if err != nil {
			t.Fatal(err)
		}
		if want := freshIndex(target).termDocCount(apple); got != want {
			t.Fatalf("step %d: df %d, want %d", step, got, want)
		}
		l.memo.mu.RLock()
		e, _ := l.memo.m.Get(apple)
		l.memo.mu.RUnlock()
		if e.stale {
			t.Fatalf("step %d: memo entry still stale after a lookup", step)
		}
		cur = child
	}
}

// TestLayeredExpansionPlacement checks wildcard, regex, fuzzy, and range
// expansion when the matching terms live only in the base, only in the
// delta, in both, or only in dead documents.
func TestLayeredExpansionPlacement(t *testing.T) {
	docs := map[DocID]string{}
	for i := 0; i < 50; i++ {
		docs[DocID(i)] = "common filler"
	}
	docs[1] = "common basealpha"
	docs[2] = "common bothalpha"
	docs[3] = "common deadalpha deadbeta"
	lf := newLayeredFields(t, []map[DocID]string{docs})
	target := copyDocs(docs)
	delete(target, 3)
	target[60] = "common deltaalpha bothalpha"
	child := lf.deriveTo([]map[DocID]string{target}, nil)
	ix := freshIndex(target)
	var scratch SealedReadScratch
	for _, input := range []string{
		`*alpha`, `d*`, `deadbeta`, `MATCHES .*alpha`, `deadalpha~1`, `deltaalpha~1`, `basealphx~1`,
		`basealpha TO deltaalpha`, `a TO z`, `"common *alpha"`, `deadb*`,
	} {
		qi, errI := ix.ParseTINQL(input)
		ql, errL := child.layers[0].ParseTINQL(input)
		if (errI == nil) != (errL == nil) || (errI == nil && !reflect.DeepEqual(qi, ql)) {
			t.Fatalf("%q: layered %+v %v, fresh %+v %v", input, ql, errL, qi, errI)
		}
		if errI == nil {
			checkViewParity(t, input, ix, child.layers[0], qi, &scratch)
		}
	}
}

// TestLayeredConcurrentReaders queries several generations of one chain
// concurrently, old ones included, under -race.
func TestLayeredConcurrentReaders(t *testing.T) {
	r := layeredRNG(0xc0c0)
	docs := map[DocID]string{}
	for i := 0; i < 500; i++ {
		docs[DocID(i)] = layeredText(&r, layeredVocabs[0])
	}
	cur := newLayeredFields(t, []map[DocID]string{docs})
	views := []*layeredFields{cur}
	for step := 0; step < 4; step++ {
		target := copyDocs(cur.docs[0])
		for i := 0; i < 30; i++ {
			id := DocID(r.intn(520))
			if r.intn(2) == 0 {
				delete(target, id)
			} else {
				target[id] = layeredText(&r, layeredVocabs[0])
			}
		}
		cur = cur.deriveTo([]map[DocID]string{target}, nil)
		views = append(views, cur)
	}
	inputs := []string{`apple`, `apple OR gem`, `apple AND banana`, `"apple banana"`, `app*`, `apple NEAR/2 cherry`}
	type want struct {
		q      Query
		scores []Scored
	}
	wants := make([][]want, len(views))
	for i, v := range views {
		ix := freshIndex(v.docs[0])
		for _, input := range inputs {
			q, err := ix.ParseTINQL(input)
			if err != nil {
				t.Fatal(err)
			}
			wants[i] = append(wants[i], want{q: q, scores: ix.Score(q, 5, nil)})
		}
	}
	var wg sync.WaitGroup
	errs := make(chan string, 64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			var scratch SealedReadScratch
			for it := 0; it < 20; it++ {
				vi := (g + it) % len(views)
				for qi, input := range inputs {
					q, err := views[vi].layers[0].ParseTINQL(input)
					if err != nil || !reflect.DeepEqual(q, wants[vi][qi].q) {
						errs <- fmt.Sprintf("view %d %q: parse %v", vi, input, err)
						return
					}
					got, _, err := views[vi].layers[0].Score(q, 5, &scratch, nil)
					if err != nil {
						errs <- err.Error()
						return
					}
					if d := scoredBitsEqual(got, wants[vi][qi].scores); d != "" {
						errs <- fmt.Sprintf("view %d %q: %s", vi, input, d)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}

// TestLayeredWarmZeroAlloc pins the warm layered budget: term, all-term
// AND and OR, and phrase top-K, and Match over a nested boolean, allocate
// nothing with caller-owned scratch once warm.
func TestLayeredWarmZeroAlloc(t *testing.T) {
	r := layeredRNG(0xa110)
	docs := map[DocID]string{}
	for i := 0; i < 800; i++ {
		docs[DocID(i)] = layeredText(&r, layeredVocabs[0])
	}
	lf := newLayeredFields(t, []map[DocID]string{docs})
	target := copyDocs(docs)
	for i := 0; i < 80; i++ {
		id := DocID(r.intn(820))
		if r.intn(2) == 0 {
			delete(target, id)
		} else {
			target[id] = layeredText(&r, layeredVocabs[0])
		}
	}
	l := lf.deriveTo([]map[DocID]string{target}, nil).layers[0]
	if l.DeadDocs() == 0 || l.DeltaDocs() == 0 {
		t.Fatalf("need both layers: dead=%d delta=%d", l.DeadDocs(), l.DeltaDocs())
	}
	var scratch SealedReadScratch
	var out []Scored
	for _, input := range []string{`apple`, `apple AND banana AND gem`, `apple OR banana OR cherry`, `"apple banana"`} {
		q, err := l.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		out, _, _ = l.Score(q, 10, &scratch, out[:0])
		if n := testing.AllocsPerRun(20, func() { out, _, _ = l.Score(q, 10, &scratch, out[:0]) }); n != 0 {
			t.Errorf("Score(%q, 10): %v allocs/op, want 0", input, n)
		}
	}
	var ids []DocID
	for _, input := range []string{`apple`, `apple AND banana`, `apple OR gem`, `"apple banana"`, `(apple OR banana) AND NOT (cherry AND date)`, `*`} {
		q, err := l.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		ids, _ = l.Match(q, &scratch, ids[:0])
		if n := testing.AllocsPerRun(20, func() { ids, _ = l.Match(q, &scratch, ids[:0]) }); n != 0 {
			t.Errorf("Match(%q): %v allocs/op, want 0", input, n)
		}
	}
	var st ScoreStats
	for _, input := range []string{`apple`, `(apple OR banana) AND NOT gem`} {
		q, _ := l.ParseTINQL(input)
		_, _ = l.RefreshScoreStats(q, &st, &scratch)
		if n := testing.AllocsPerRun(20, func() { _, _ = l.RefreshScoreStats(q, &st, &scratch) }); n != 0 {
			t.Errorf("RefreshScoreStats(%q): %v allocs/op, want 0", input, n)
		}
	}
	// Generic shapes: boolean ones are allocation-free like the kernels.
	// Span operators allocate their span lists in the generic evaluator,
	// which the layered top-K runs once over the base and once over the
	// delta before merging: bounded by three base evaluations.
	for _, input := range []string{`(apple OR banana) AND NOT (cherry AND date)`, `AT LEAST 2 OF [apple banana cherry]`} {
		q, _ := l.ParseTINQL(input)
		out, _, _ = l.Score(q, 10, &scratch, out[:0])
		if n := testing.AllocsPerRun(20, func() { out, _, _ = l.Score(q, 10, &scratch, out[:0]) }); n != 0 {
			t.Errorf("generic Score(%q): %v allocs/op, want 0", input, n)
		}
	}
	for _, input := range []string{`apple NEAR/2 banana`, `"apple banana"~2`, `apple IN FIRST 3 WORDS`} {
		q, _ := l.ParseTINQL(input)
		qb, _ := l.Base().ParseTINQL(input)
		out, _, _ = l.Score(q, 10, &scratch, out[:0])
		layered := testing.AllocsPerRun(20, func() { out, _, _ = l.Score(q, 10, &scratch, out[:0]) })
		out, _, _ = l.Base().Score(qb, 10, &scratch, out[:0])
		base := testing.AllocsPerRun(20, func() { out, _, _ = l.Base().Score(qb, 10, &scratch, out[:0]) })
		if layered > 3*base {
			t.Errorf("span Score(%q): layered %v allocs/op, base reader %v", input, layered, base)
		}
	}
}

// TestLayeredCorruptBaseFailsClosed corrupts one base block a layered
// query must read: every entry point returns the error, never a partial
// or base-skipping result.
func TestLayeredCorruptBaseFailsClosed(t *testing.T) {
	texts := sourceCorpus(300, 0xbad1)
	ix := buildSourceIndex(texts, canonIDs(len(texts), func(i int) DocID { return DocID(i) }), true)
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()
	sr, err := OpenSealedAt(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	entry, _ := sr.findTerm(mustHash(t, "banana"))
	_, hdrs, _, _ := sr.readBlockHeaders(entry, nil, nil)
	b[entry.termMetaOff+uint64(entry.nBlocks)*streamBlkHdrSize+uint64(hdrs[0].payloadRelOff)] ^= 0x10
	resignStreamCRC(b)
	sr, err = OpenSealedAt(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	l := NewLayered(sr)
	dead := (*Tombstones)(nil).Derive()
	c := l.Derive(dead)
	TombstoneLayers(dead, []*Layered{c}, 3)
	c.Add(3, "banana apple")
	c.Freeze()
	q := Query{Op: OpAnd, Kids: []Query{cT(t, "apple"), cT(t, "banana")}}
	if _, err := c.Match(q, nil, nil); err == nil {
		t.Fatal("Match succeeded over a corrupt base block")
	}
	if _, _, err := c.Score(q, 5, nil, nil); err == nil {
		t.Fatal("Score succeeded over a corrupt base block")
	}
	if _, err := c.RefreshScoreStats(cT(t, "banana"), nil, nil); err == nil {
		t.Fatal("RefreshScoreStats succeeded over a corrupt base block")
	}
}

// TestLayeredDeriveCopiesDeltaAndMemo pins what one derivation copies: a
// new delta Index (its own document, length, posting-directory, and
// dictionary tables, so the child's writes never reach the parent) whose
// sealed posting lists are the parent's own, and the parent's exact df memo
// entries, each marked stale for the child to advance.
func TestLayeredDeriveCopiesDeltaAndMemo(t *testing.T) {
	r := layeredRNG(0xc0b1)
	docs := map[DocID]string{}
	for i := 0; i < 400; i++ {
		docs[DocID(i)] = layeredText(&r, layeredVocabs[0])
	}
	lf := newLayeredFields(t, []map[DocID]string{docs})
	target := copyDocs(docs)
	for i := 0; i < 40; i++ {
		target[DocID(r.intn(420))] = layeredText(&r, layeredVocabs[0])
	}
	parent := lf.deriveTo([]map[DocID]string{target}, nil).layers[0]
	if parent.DeltaDocs() == 0 || parent.DeadDocs() == 0 {
		t.Fatalf("need both layers: dead=%d delta=%d", parent.DeadDocs(), parent.DeltaDocs())
	}
	for _, input := range []string{`apple`, `banana`, `apple AND gem`} {
		q, err := parent.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := parent.Score(q, 5, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	exact := 0
	parent.memo.m.ForEach(func(_ uint64, e dfEntry) {
		if !e.stale {
			exact++
		}
	})
	if exact == 0 {
		t.Fatal("setup: the parent resolved no df memo entry")
	}

	child := parent.Derive(parent.dead.Derive())
	if child.delta == parent.delta || child.base != parent.base {
		t.Fatal("the child must copy the delta and share the base")
	}
	parent.delta.postIdx.ForEach(func(h uint64, idx uint32) {
		cidx, ok := child.delta.postIdx.Get(h)
		if !ok {
			t.Fatal("the child's posting directory lost a term")
		}
		if p := parent.delta.postHdrs[idx].sealed; p == nil || child.delta.postHdrs[cidx].sealed != p {
			t.Fatal("a sealed posting list was copied rather than shared")
		}
	})
	if child.memo.m.Len() != exact {
		t.Fatalf("child memo holds %d entries, want the parent's %d exact ones", child.memo.m.Len(), exact)
	}
	child.memo.m.ForEach(func(term uint64, e dfEntry) {
		pe, _ := parent.memo.m.Get(term)
		if !e.stale || pe.dead != e.dead {
			t.Fatalf("child memo entry %x = %+v, want the parent's count marked stale", term, e)
		}
	})
	parentDocs, parentLen := parent.DeltaDocs(), parent.delta.dict.Len()
	child.Add(DocID(5000), "zzyzx quokka apple")
	child.Freeze()
	if parent.DeltaDocs() != parentDocs || parent.delta.dict.Len() != parentLen {
		t.Fatal("a write to the child's delta reached the parent")
	}
}
