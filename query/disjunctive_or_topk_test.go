package query

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pgfts"
)

// naiveDisjunctiveCorpus is the reference recency-walk + correlated EXISTS
// evaluator used for exact parity tests and apples-to-apples benchmarks.
type naiveDisjunctiveCorpus struct {
	cfg           pgfts.Config
	rankedEnts    []DisjunctiveEntityInput
	entTitleTSV   []pgfts.TSVector
	entMembers    [][]uint32 // rankedEnt index -> profile indices
	profNameTSV   []pgfts.TSVector
	profAccountID []uint32
}

func buildNaiveDisjunctiveCorpus(
	cfg pgfts.Config,
	entities []DisjunctiveEntityInput,
	profiles []DisjunctiveProfileInput,
	memberships []DisjunctiveMembershipInput,
) *naiveDisjunctiveCorpus {
	nEnt := len(entities)
	order := make([]int, nEnt)
	keys := make([]int64, nEnt)
	valids := make([]bool, nEnt)
	for i := range nEnt {
		order[i] = i
		keys[i], valids[i] = DisjunctiveSortKey(
			entities[i].LastEventAt, entities[i].LastEventValid,
			entities[i].CreatedAt, entities[i].CreatedValid,
		)
	}
	slices.SortFunc(order, func(a, b int) int {
		if DisjunctiveOutranks(keys[a], valids[a], entities[a].EntityID, keys[b], valids[b], entities[b].EntityID) {
			return -1
		}
		if DisjunctiveOutranks(keys[b], valids[b], entities[b].EntityID, keys[a], valids[a], entities[a].EntityID) {
			return 1
		}
		return 0
	})
	rankedEnts := make([]DisjunctiveEntityInput, nEnt)
	entTitleTSV := make([]pgfts.TSVector, nEnt)
	idToRank := make(map[uint32]uint32, nEnt)
	for r, orig := range order {
		rankedEnts[r] = entities[orig]
		idToRank[entities[orig].EntityID] = uint32(r)
		if len(entities[orig].Title) > 0 {
			pgfts.ToTSVectorInto(&entTitleTSV[r], cfg, entities[orig].Title)
		}
	}
	acctToProf := make(map[uint32]uint32, len(profiles))
	profNameTSV := make([]pgfts.TSVector, len(profiles))
	profAccountID := make([]uint32, len(profiles))
	for pi, p := range profiles {
		acctToProf[p.AccountID] = uint32(pi)
		profAccountID[pi] = p.AccountID
		if len(p.Name) > 0 {
			pgfts.ToTSVectorInto(&profNameTSV[pi], cfg, p.Name)
		}
	}
	entMembers := make([][]uint32, nEnt)
	for _, m := range memberships {
		r, okE := idToRank[m.EntityID]
		pi, okP := acctToProf[m.AccountID]
		if okE && okP {
			entMembers[r] = append(entMembers[r], pi)
		}
	}
	return &naiveDisjunctiveCorpus{
		cfg:           cfg,
		rankedEnts:    rankedEnts,
		entTitleTSV:   entTitleTSV,
		entMembers:    entMembers,
		profNameTSV:   profNameTSV,
		profAccountID: profAccountID,
	}
}

func naiveTSVMatches(v *pgfts.TSVector, terms []DisjunctiveTerm, mode DisjunctiveTermMode) bool {
	if len(v.Entries) == 0 || len(terms) == 0 {
		return false
	}
	matchTerm := func(t DisjunctiveTerm) bool {
		for i := range v.Entries {
			ent := v.Entries[i]
			lex := v.Arena[ent.ArenaOff : ent.ArenaOff+ent.ArenaLen]
			if t.Prefix {
				if bytes.HasPrefix(lex, t.Bytes) {
					return true
				}
			} else if bytes.Equal(lex, t.Bytes) {
				return true
			}
		}
		return false
	}
	if mode == DisjunctiveTermAND && len(terms) > 1 {
		for _, t := range terms {
			if !matchTerm(t) {
				return false
			}
		}
		return true
	}
	for _, t := range terms {
		if matchTerm(t) {
			return true
		}
	}
	return false
}

func (n *naiveDisjunctiveCorpus) searchRecencyWalk(q DisjunctiveQuery, dst []DisjunctiveResult) []DisjunctiveResult {
	dst = dst[:0]
	if q.Limit <= 0 || q.Offset < 0 {
		return dst
	}
	skipped := 0
	for r := range len(n.rankedEnts) {
		e := n.rankedEnts[r]
		if e.TenantID != q.TenantID {
			continue
		}
		if (e.ResidualFlags&q.RequiredFlags) != q.RequiredFlags || (e.ResidualFlags&q.ForbiddenFlags) != 0 {
			continue
		}
		if q.ResidualFn != nil && !q.ResidualFn(e.EntityID) {
			continue
		}
		matched := naiveTSVMatches(&n.entTitleTSV[r], q.Terms, q.Mode)
		if !matched {
			// Correlated EXISTS (SELECT 1 FROM memberships m JOIN profiles p ...).
			for _, pi := range n.entMembers[r] {
				if naiveTSVMatches(&n.profNameTSV[pi], q.Terms, q.Mode) {
					matched = true
					break
				}
			}
		}
		if !matched {
			continue
		}
		if skipped < q.Offset {
			skipped++
			continue
		}
		k, v := DisjunctiveSortKey(e.LastEventAt, e.LastEventValid, e.CreatedAt, e.CreatedValid)
		dst = append(dst, DisjunctiveResult{
			EntityID:  e.EntityID,
			SortKey:   k,
			SortValid: v,
			Rank:      uint32(r),
		})
		if len(dst) == q.Limit {
			break
		}
	}
	return dst
}

func makeDisjunctiveTestData(nEnt, nProf, tenants int, seed uint64) ([]DisjunctiveEntityInput, []DisjunctiveProfileInput, []DisjunctiveMembershipInput) {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	commonWords := []string{"alpha", "beta", "gamma", "delta", "project", "status", "update", "review"}
	mediumWords := make([]string, 200)
	for i := range mediumWords {
		mediumWords[i] = fmt.Sprintf("med%03d", i)
	}
	rareWords := make([]string, 2000)
	for i := range rareWords {
		rareWords[i] = fmt.Sprintf("rare%04d", i)
	}

	profiles := make([]DisjunctiveProfileInput, nProf)
	for i := range nProf {
		cw := commonWords[rng.IntN(len(commonWords))]
		mw := mediumWords[rng.IntN(len(mediumWords))]
		name := fmt.Sprintf("%s %s user%d", cw, mw, i)
		if i%500 == 0 && i/500 < len(rareWords) {
			name += " " + rareWords[i/500]
		}
		profiles[i] = DisjunctiveProfileInput{
			AccountID: uint32(10000 + i),
			Name:      name,
		}
	}

	entities := make([]DisjunctiveEntityInput, nEnt)
	memberships := make([]DisjunctiveMembershipInput, 0, nEnt*3)
	for i := range nEnt {
		eid := uint32(1 + i)
		tid := uint32(1 + rng.IntN(tenants))
		// Mix valid timestamps, NULL last_event_at, and both NULL for NULLS LAST parity.
		var le, cr int64
		var leV, crV bool
		switch i % 20 {
		case 0:
			// Both NULL -> sorts strictly last.
			leV, crV = false, false
		case 1:
			// Only created_at non-NULL.
			cr = int64(rng.IntN(100_000))
			crV = true
		case 2:
			// Only last_event_at non-NULL.
			le = int64(rng.IntN(100_000))
			leV = true
		default:
			cr = int64(rng.IntN(50_000))
			le = int64(rng.IntN(100_000))
			// Include intentional ties (dividing by 4).
			cr = (cr / 4) * 4
			le = (le / 4) * 4
			crV, leV = true, true
		}
		cw := commonWords[rng.IntN(len(commonWords))]
		mw := mediumWords[rng.IntN(len(mediumWords))]
		title := fmt.Sprintf("%s %s item%d", cw, mw, i%1000)
		// Place rare terms near the tail of recency so naive recency-walk must scan deeply.
		if i == nEnt-17 || i == nEnt-503 || i == 12 {
			title += " rare0001"
		}
		if i%1000 == 77 {
			title += " rare0007"
		}
		if i%333 == 0 {
			title += " " + rareWords[rng.IntN(20)]
		}
		entities[i] = DisjunctiveEntityInput{
			EntityID:       eid,
			TenantID:       tid,
			LastEventAt:    le,
			LastEventValid: leV,
			CreatedAt:      cr,
			CreatedValid:   crV,
			ResidualFlags:  uint64(i % 8),
			Title:          title,
		}
		nMem := 1 + rng.IntN(4)
		for range nMem {
			pIdx := rng.IntN(nProf)
			memberships = append(memberships, DisjunctiveMembershipInput{
				EntityID:  eid,
				AccountID: profiles[pIdx].AccountID,
			})
		}
	}
	return entities, profiles, memberships
}

func TestDisjunctiveORTopKParity(t *testing.T) {
	entities, profiles, memberships := makeDisjunctiveTestData(4000, 800, 5, 42)
	// Inject explicit edge cases:
	// - entity matching BOTH branches AND multiple matching profiles
	// - entity with NULL last_event_at and non-NULL created_at
	// - entity with both NULL timestamps
	// - exact timestamp tie between two entities
	entities = append(entities,
		DisjunctiveEntityInput{
			EntityID: 90001, TenantID: 1, LastEventAt: 200_000, LastEventValid: true,
			CreatedAt: 100_000, CreatedValid: true, ResidualFlags: 3, Title: "dupanchor specialtok",
		},
		DisjunctiveEntityInput{
			EntityID: 90002, TenantID: 1, LastEventAt: 200_000, LastEventValid: true,
			CreatedAt: 199_999, CreatedValid: true, ResidualFlags: 3, Title: "dupanchor specialtok",
		},
		DisjunctiveEntityInput{
			EntityID: 90003, TenantID: 1, LastEventAt: 0, LastEventValid: false,
			CreatedAt: 199_500, CreatedValid: true, ResidualFlags: 1, Title: "nullfallback",
		},
		DisjunctiveEntityInput{
			EntityID: 90004, TenantID: 1, LastEventAt: 0, LastEventValid: false,
			CreatedAt: 0, CreatedValid: false, ResidualFlags: 1, Title: "bothnulltok",
		},
	)
	profiles = append(profiles,
		DisjunctiveProfileInput{AccountID: 99001, Name: "dupanchor specialtok"},
		DisjunctiveProfileInput{AccountID: 99002, Name: "dupanchor bothnulltok"},
	)
	memberships = append(memberships,
		DisjunctiveMembershipInput{EntityID: 90001, AccountID: 99001},
		DisjunctiveMembershipInput{EntityID: 90001, AccountID: 99002},
		DisjunctiveMembershipInput{EntityID: 90004, AccountID: 99002},
		// Duplicate membership edge must deduplicate cleanly.
		DisjunctiveMembershipInput{EntityID: 90001, AccountID: 99001},
	)

	idx, err := BuildDisjunctiveORTopKIndex(pgfts.ConfigSimple, entities, profiles, memberships)
	if err != nil {
		t.Fatal(err)
	}
	naive := buildNaiveDisjunctiveCorpus(pgfts.ConfigSimple, entities, profiles, memberships)
	var sc DisjunctiveScratch
	var got, want []DisjunctiveResult

	cases := []struct {
		name string
		q    DisjunctiveQuery
	}{
		{"common_or", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}}, Limit: 25, Offset: 0}},
		{"common_or_offset", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}}, Limit: 20, Offset: 35}},
		{"medium_or", DisjunctiveQuery{TenantID: 2, Terms: []DisjunctiveTerm{{Bytes: []byte("med017")}}, Limit: 15, Offset: 5}},
		{"rare_or", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("rare0001")}}, Limit: 10, Offset: 0}},
		{"empty_miss", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("nonexistentxyz")}}, Limit: 10, Offset: 0}},
		{"dup_tie_order", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("dupanchor")}}, Limit: 10, Offset: 0}},
		{"null_fallback", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("nullfallback")}}, Limit: 10, Offset: 0}},
		{"both_null_last", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("bothnulltok")}}, Limit: 10, Offset: 0}},
		{"residual_flags", DisjunctiveQuery{TenantID: 1, RequiredFlags: 1, ForbiddenFlags: 4, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}}, Limit: 20, Offset: 3}},
		{"prefix_narrow", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("med01"), Prefix: true}}, Limit: 25, Offset: 4}},
		{"prefix_wide", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("med"), Prefix: true}}, Limit: 30, Offset: 10}},
		{"multi_or", DisjunctiveQuery{TenantID: 3, Terms: []DisjunctiveTerm{{Bytes: []byte("med003")}, {Bytes: []byte("med004")}, {Bytes: []byte("rare0007")}}, Mode: DisjunctiveTermOR, Limit: 20, Offset: 0}},
		{"multi_and", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("dupanchor")}, {Bytes: []byte("specialtok")}}, Mode: DisjunctiveTermAND, Limit: 10, Offset: 0}},
		{"multi_and_common", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}, {Bytes: []byte("med005")}}, Mode: DisjunctiveTermAND, Limit: 15, Offset: 2}},
		{"multi_and_prefix", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("dup"), Prefix: true}, {Bytes: []byte("spec"), Prefix: true}}, Mode: DisjunctiveTermAND, Limit: 10, Offset: 0}},
		{"offset_past_end", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("rare0001")}}, Limit: 10, Offset: 500}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got = idx.SearchTopKInto(tc.q, got[:0], &sc)
			want = naive.searchRecencyWalk(tc.q, want[:0])
			if !slices.Equal(got, want) {
				t.Fatalf("mismatch:\ngot  (%d): %+v\nwant (%d): %+v", len(got), got, len(want), want)
			}
		})
	}

	// Verify SearchTextTopKInto tokenization + prefixLast parity.
	txtGot := idx.SearchTextTopKInto(1, "DupAnchor SpecialTok", DisjunctiveTermAND, true, 0, 0, nil, 10, 0, got[:0], &sc)
	txtWant := naive.searchRecencyWalk(DisjunctiveQuery{
		TenantID: 1,
		Terms: []DisjunctiveTerm{
			{Bytes: []byte("dupanchor")},
			{Bytes: []byte("specialtok"), Prefix: true},
		},
		Mode:  DisjunctiveTermAND,
		Limit: 10,
	}, want[:0])
	if !slices.Equal(txtGot, txtWant) {
		t.Fatalf("SearchTextTopKInto mismatch:\ngot:  %+v\nwant: %+v", txtGot, txtWant)
	}
}

func TestDisjunctiveORTopKZeroAllocsWarm(t *testing.T) {
	entities, profiles, memberships := makeDisjunctiveTestData(4000, 800, 5, 7)
	idx, err := BuildDisjunctiveORTopKIndex(pgfts.ConfigSimple, entities, profiles, memberships)
	if err != nil {
		t.Fatal(err)
	}
	var sc DisjunctiveScratch
	dst := make([]DisjunctiveResult, 0, 32)
	queries := []struct {
		name string
		q    DisjunctiveQuery
	}{
		{"exact_rare", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("rare0001")}}, Limit: 20}},
		{"exact_common", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}}, Limit: 20}},
		{"prefix_narrow", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("med01"), Prefix: true}}, Limit: 20}},
		{"multi_and", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}, {Bytes: []byte("med005")}}, Mode: DisjunctiveTermAND, Limit: 20}},
	}
	for _, tc := range queries {
		for range 5 {
			dst = idx.SearchTopKInto(tc.q, dst[:0], &sc)
		}
		allocs := alloctest.PerRun(100, func() {
			dst = idx.SearchTopKInto(tc.q, dst[:0], &sc)
		})
		if allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
	for range 5 {
		dst = idx.SearchTextTopKInto(1, "alpha med005", DisjunctiveTermOR, false, 0, 0, nil, 20, 0, dst[:0], &sc)
	}
	if allocs := alloctest.PerRun(100, func() {
		dst = idx.SearchTextTopKInto(1, "alpha med005", DisjunctiveTermOR, false, 0, 0, nil, 20, 0, dst[:0], &sc)
	}); allocs != 0 {
		t.Fatalf("SearchTextTopKInto warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkDisjunctiveORTopK200k(b *testing.B) {
	const (
		nEnt    = 200_000
		nProf   = 40_000
		tenants = 20
	)
	entities, profiles, memberships := makeDisjunctiveTestData(nEnt, nProf, tenants, 2026)
	// Guarantee a rare match on tenant 1 deep in the corpus, a medium match, and a common match.
	entities[nEnt-1].TenantID = 1
	entities[nEnt-1].LastEventAt = 1
	entities[nEnt-1].LastEventValid = true
	entities[nEnt-1].Title = "raretailneedle"
	profiles[nProf-1].Name = "raretailneedle"
	memberships = append(memberships, DisjunctiveMembershipInput{
		EntityID:  entities[nEnt-1].EntityID,
		AccountID: profiles[nProf-1].AccountID,
	})

	idx, err := BuildDisjunctiveORTopKIndex(pgfts.ConfigSimple, entities, profiles, memberships)
	if err != nil {
		b.Fatal(err)
	}
	naive := buildNaiveDisjunctiveCorpus(pgfts.ConfigSimple, entities, profiles, memberships)

	var sc DisjunctiveScratch
	dst := make([]DisjunctiveResult, 0, 30)

	cases := []struct {
		name string
		q    DisjunctiveQuery
	}{
		{"rare", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("raretailneedle")}}, Limit: 25}},
		{"medium", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("med017")}}, Limit: 25}},
		{"common", DisjunctiveQuery{TenantID: 1, Terms: []DisjunctiveTerm{{Bytes: []byte("alpha")}}, Limit: 25}},
	}
	for _, tc := range cases {
		// Sanity parity check before timing.
		got := idx.SearchTopKInto(tc.q, dst[:0], &sc)
		want := naive.searchRecencyWalk(tc.q, nil)
		if !slices.Equal(got, want) {
			b.Fatalf("%s parity mismatch: got %d want %d", tc.name, len(got), len(want))
		}
		b.Run("index_anchored/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst = idx.SearchTopKInto(tc.q, dst[:0], &sc)
			}
		})
		b.Run("recency_walk_exists/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst = naive.searchRecencyWalk(tc.q, dst[:0])
			}
		})
	}
}
