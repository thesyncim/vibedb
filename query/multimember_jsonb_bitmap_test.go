package query

import (
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/jsonb"
)

func evalMultiMemberRef(entities []MultiMemberEntity, links []MultiMemberLink, q MultiMemberQuery) []MultiMemberRow {
	if q.Limit <= 0 {
		return nil
	}
	// Deduplicate required members.
	var dedup []string
	for _, m := range q.Members {
		if !slices.Contains(dedup, m) {
			dedup = append(dedup, m)
		}
	}
	having := q.HavingCount
	if having == 0 {
		having = len(dedup)
	}
	if having < 0 || having > len(dedup) {
		return nil
	}

	var memberCounts map[uint64]int
	if len(dedup) > 0 {
		req := make(map[string]struct{}, len(dedup))
		for _, m := range dedup {
			req[m] = struct{}{}
		}
		type edge struct {
			eid  uint64
			acct string
		}
		seen := make(map[edge]struct{})
		memberCounts = make(map[uint64]int)
		for i := range links {
			l := links[i]
			if _, ok := req[l.AccountID]; !ok {
				continue
			}
			k := edge{eid: l.EntityID, acct: l.AccountID}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			memberCounts[l.EntityID]++
		}
	}

	var needle jsonb.Value
	hasNeedle := len(q.ContainsJSON) != 0
	if hasNeedle {
		b, err := jsonb.Encode(nil, q.ContainsJSON)
		if err != nil {
			panic(err)
		}
		needle = jsonb.Value(b)
	}

	var matches []MultiMemberRow
	var rowBuf []byte
	for i := range entities {
		e := &entities[i]
		if e.TenantID != q.TenantID || e.Kind != q.Kind {
			continue
		}
		if len(dedup) > 0 && memberCounts[e.EntityID] < having {
			continue
		}
		var err error
		rowBuf, err = jsonb.Encode(rowBuf[:0], e.AttrsJSON)
		if err != nil {
			panic(err)
		}
		v := jsonb.Value(rowBuf)
		if hasNeedle && !jsonb.Contains(v, needle) {
			continue
		}
		ok := true
		for _, hk := range q.HasKeys {
			if !v.Exists([]byte(hk)) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		for _, nk := range q.NotHasKeys {
			if v.Exists([]byte(nk)) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		var ts int64
		if !e.TimestampNull {
			ts = e.Timestamp
		}
		matches = append(matches, MultiMemberRow{
			EntityID:      e.EntityID,
			Timestamp:     ts,
			TimestampNull: e.TimestampNull,
		})
	}
	slices.SortFunc(matches, func(a, b MultiMemberRow) int {
		if betterMMRow(a, b) {
			return -1
		}
		if betterMMRow(b, a) {
			return 1
		}
		return 0
	})
	if len(matches) > q.Limit {
		matches = matches[:q.Limit]
	}
	return matches
}

func TestMultiMemberJSONBBitmapParity(t *testing.T) {
	entities := []MultiMemberEntity{
		{EntityID: 101, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2}`), Timestamp: 500},
		{EntityID: 102, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2.0,"suppressed_reason":null}`), Timestamp: 900},
		{EntityID: 103, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2.00,"suppressed_reason":"muted"}`), Timestamp: 800},
		{EntityID: 104, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2e0,"meta":{"env":"prod"}}`), Timestamp: 500},
		{EntityID: 105, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2,"tags":["alpha","beta"]}`), TimestampNull: true},
		{EntityID: 106, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2,"zero":-0.0}`), Timestamp: 0},
		{EntityID: 107, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2,"zero":0}`), Timestamp: -50},
		{EntityID: 108, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"std","tier":2}`), Timestamp: 1000},
		{EntityID: 109, TenantID: "t2", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2}`), Timestamp: 1000},
		{EntityID: 110, TenantID: "t1", Kind: "direct", AttrsJSON: []byte(`{"category":"vip","tier":2}`), Timestamp: 1000},
		{EntityID: 111, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`["suppressed_reason","other"]`), Timestamp: 750},
		{EntityID: 112, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`"suppressed_reason"`), Timestamp: 700},
		{EntityID: 113, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2,"tags":["alpha","gamma"],"meta":{"env":"prod","region":"eu"}}`), Timestamp: 600},
		{EntityID: 114, TenantID: "t1", Kind: "group", AttrsJSON: []byte(`{"category":"vip","tier":2,"note":null}`), TimestampNull: true},
	}
	links := []MultiMemberLink{
		{EntityID: 101, AccountID: "u1"}, {EntityID: 101, AccountID: "u2"}, {EntityID: 101, AccountID: "u1"}, // duplicate link
		{EntityID: 102, AccountID: "u1"}, {EntityID: 102, AccountID: "u2"},
		{EntityID: 103, AccountID: "u1"}, {EntityID: 103, AccountID: "u2"},
		{EntityID: 104, AccountID: "u1"}, {EntityID: 104, AccountID: "u2"}, {EntityID: 104, AccountID: "u3"},
		{EntityID: 105, AccountID: "u1"}, {EntityID: 105, AccountID: "u2"},
		{EntityID: 106, AccountID: "u1"}, {EntityID: 106, AccountID: "u2"},
		{EntityID: 107, AccountID: "u1"}, {EntityID: 107, AccountID: "u2"},
		{EntityID: 111, AccountID: "u1"},
		{EntityID: 112, AccountID: "u1"},
		{EntityID: 113, AccountID: "u1"}, {EntityID: 113, AccountID: "u2"}, {EntityID: 113, AccountID: "u3"},
		{EntityID: 114, AccountID: "u1"}, {EntityID: 114, AccountID: "u2"},
		{EntityID: 9999, AccountID: "u1"}, // dangling link must be ignored
	}

	// Add 8-member entity.
	entities = append(entities, MultiMemberEntity{
		EntityID: 200, TenantID: "t1", Kind: "group",
		AttrsJSON: []byte(`{"category":"vip","tier":2}`), Timestamp: 650,
	})
	for m := 1; m <= 8; m++ {
		links = append(links, MultiMemberLink{EntityID: 200, AccountID: fmt.Sprintf("u%d", m)})
	}

	idx, err := BuildMultiMemberIndex(entities, links)
	if err != nil {
		t.Fatalf("BuildMultiMemberIndex: %v", err)
	}
	var sc MultiMemberScratch
	got := make([]MultiMemberRow, 0, 32)

	cases := []struct {
		name string
		q    MultiMemberQuery
	}{
		{
			name: "null_vs_absent_and_canonical_num",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":2}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"u1", "u2"},
				Limit:        20,
			},
		},
		{
			name: "contains_null_key_value",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"note":null}`),
				Limit:        10,
			},
		},
		{
			name: "contains_neg_zero_equals_zero",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"zero":0}`),
				Limit:        10,
			},
		},
		{
			name: "array_and_string_exists_negation",
			q: MultiMemberQuery{
				TenantID:   "t1",
				Kind:       "group",
				NotHasKeys: []string{"suppressed_reason"},
				Members:    []string{"u1"},
				Limit:      20,
			},
		},
		{
			name: "nested_object_contains",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"meta":{"env":"prod"}}`),
				Limit:        10,
			},
		},
		{
			name: "array_contains_subset",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"tags":["alpha","gamma"]}`),
				Limit:        10,
			},
		},
		{
			name: "empty_object_contains",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Limit:        20,
			},
		},
		{
			name: "duplicate_member_in_query",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":2}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"u1", "u1", "u2"},
				Limit:        20,
			},
		},
		{
			name: "eight_members",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":2}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"u1", "u2", "u3", "u4", "u5", "u6", "u7", "u8"},
				Limit:        5,
			},
		},
		{
			name: "partial_having_2_of_3",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":2}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"u1", "u2", "u3"},
				HavingCount:  2,
				Limit:        10,
			},
		},
		{
			name: "missing_tenant_empty",
			q: MultiMemberQuery{
				TenantID: "missing",
				Kind:     "group",
				Limit:    10,
			},
		},
		{
			name: "missing_member_empty",
			q: MultiMemberQuery{
				TenantID: "t1",
				Kind:     "group",
				Members:  []string{"u1", "no_such_user"},
				Limit:    10,
			},
		},
		{
			name: "impossible_having_empty",
			q: MultiMemberQuery{
				TenantID:    "t1",
				Kind:        "group",
				Members:     []string{"u1", "u2"},
				HavingCount: 3,
				Limit:       10,
			},
		},
		{
			name: "limit_zero_empty",
			q: MultiMemberQuery{
				TenantID: "t1",
				Kind:     "group",
				Limit:    0,
			},
		},
		{
			name: "limit_truncates_with_tie_break",
			q: MultiMemberQuery{
				TenantID:     "t1",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":2}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"u1", "u2"},
				Limit:        3,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := evalMultiMemberRef(entities, links, tc.q)
			var err error
			got, err = idx.QueryInto(got[:0], tc.q, &sc)
			if err != nil {
				t.Fatalf("QueryInto error: %v", err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("mismatch:\n got=%+v\nwant=%+v", got, want)
			}
			if tc.name == "null_vs_absent_and_canonical_num" {
				// Entities 102 (suppressed_reason:null) and 103 (suppressed_reason:"muted") must be excluded!
				for _, r := range got {
					if r.EntityID == 102 || r.EntityID == 103 {
						t.Fatalf("suppressed entity %d leaked into result", r.EntityID)
					}
				}
				if sc.Stats.JSONBVerified != 0 {
					t.Fatalf("expected 0 JSONB row verifications on exact flat scalar query, got %d", sc.Stats.JSONBVerified)
				}
			}
		})
	}
}

func makeMultiMemberDataset(numEntities, numLinks int) ([]MultiMemberEntity, []MultiMemberLink) {
	rng := rand.New(rand.NewPCG(0x13579BDF, 0x2468ACE0))
	tenants := []string{"t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9"}
	kinds := []string{"group", "direct", "topic", "feed"}
	cats := []string{"vip", "std", "trial", "archive", "bot"}

	entities := make([]MultiMemberEntity, numEntities)
	for i := range numEntities {
		cat := cats[i%len(cats)]
		if i%10 == 0 {
			cat = "vip"
		}
		tier := 1 + ((i / 10) % 4)
		var attrs string
		switch (i / 7) % 20 {
		case 0:
			attrs = fmt.Sprintf(`{"category":"%s","tier":%d,"suppressed_reason":"muted"}`, cat, tier)
		case 1:
			attrs = fmt.Sprintf(`{"category":"%s","tier":%d,"suppressed_reason":null}`, cat, tier)
		default:
			attrs = fmt.Sprintf(`{"category":"%s","tier":%d}`, cat, tier)
		}
		tsNull := i%17 == 0
		var ts int64
		if !tsNull {
			ts = int64(rng.IntN(1_000_000))
		}
		entities[i] = MultiMemberEntity{
			EntityID:      uint64(i + 1),
			TenantID:      tenants[i%len(tenants)],
			Kind:          kinds[rng.IntN(len(kinds))],
			AttrsJSON:     []byte(attrs),
			Timestamp:     ts,
			TimestampNull: tsNull,
		}
	}

	const numAccounts = 2000
	accts := make([]string, numAccounts)
	for i := range numAccounts {
		accts[i] = fmt.Sprintf("acct_%04d", i)
	}
	links := make([]MultiMemberLink, 0, numLinks)
	// Ensure some entities match multi-member queries across chunks.
	for i := 0; i < numEntities; i += 200 {
		for m := range 8 {
			links = append(links, MultiMemberLink{
				EntityID:  uint64(i + 1),
				AccountID: accts[m],
			})
		}
	}
	for len(links) < numLinks {
		eid := uint64(1 + rng.IntN(numEntities))
		acct := accts[rng.IntN(numAccounts)]
		links = append(links, MultiMemberLink{EntityID: eid, AccountID: acct})
	}
	return entities, links
}

func isRaceBuild() bool {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "-race" && s.Value == "true" {
				return true
			}
		}
	}
	return false
}

func TestMultiMemberJSONBBitmapMultiChunkParityAndZeroAllocs(t *testing.T) {
	entities, links := makeMultiMemberDataset(75_000, 300_000) // spans 2 chunks (>65536)
	idx, err := BuildMultiMemberIndex(entities, links)
	if err != nil {
		t.Fatalf("BuildMultiMemberIndex: %v", err)
	}
	var sc MultiMemberScratch
	dst := make([]MultiMemberRow, 0, 50)

	queries := []struct {
		name string
		q    MultiMemberQuery
	}{
		{
			name: "sparse_2member",
			q: MultiMemberQuery{
				TenantID:     "t0",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":1}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"acct_0000", "acct_0001"},
				Limit:        25,
			},
		},
		{
			name: "sparse_4member",
			q: MultiMemberQuery{
				TenantID:     "t0",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":1}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"acct_0000", "acct_0001", "acct_0002", "acct_0003"},
				Limit:        25,
			},
		},
		{
			name: "dense_no_member",
			q: MultiMemberQuery{
				TenantID:     "t0",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":1}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Limit:        25,
			},
		},
		{
			name: "partial_having_2of3",
			q: MultiMemberQuery{
				TenantID:     "t0",
				Kind:         "group",
				ContainsJSON: []byte(`{"category":"vip","tier":1}`),
				NotHasKeys:   []string{"suppressed_reason"},
				Members:      []string{"acct_0000", "acct_0001", "acct_0002"},
				HavingCount:  2,
				Limit:        25,
			},
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			want := evalMultiMemberRef(entities, links, tc.q)
			var qErr error
			dst, qErr = idx.QueryInto(dst[:0], tc.q, &sc)
			if qErr != nil {
				t.Fatalf("QueryInto: %v", qErr)
			}
			if !slices.Equal(dst, want) {
				t.Fatalf("parity mismatch: got %d rows want %d rows\n got=%+v\nwant=%+v", len(dst), len(want), dst, want)
			}
			if !isRaceBuild() {
				allocs := alloctest.PerRun(50, func() {
					var e error
					dst, e = idx.QueryInto(dst[:0], tc.q, &sc)
					if e != nil {
						t.Fatal(e)
					}
				})
				if allocs != 0 {
					t.Fatalf("warm QueryInto allocs = %v, want 0", allocs)
				}
			}
		})
	}
}

func BenchmarkMultiMemberJSONBBitmap200k1M(b *testing.B) {
	entities, links := makeMultiMemberDataset(200_000, 1_000_000)
	idx, err := BuildMultiMemberIndex(entities, links)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("index EstimatedBytes = %.2f MiB (%.1f B/entity)", float64(idx.EstimatedBytes())/(1<<20), float64(idx.EstimatedBytes())/float64(len(entities)))

	q2 := MultiMemberQuery{
		TenantID:     "t0",
		Kind:         "group",
		ContainsJSON: []byte(`{"category":"vip","tier":1}`),
		NotHasKeys:   []string{"suppressed_reason"},
		Members:      []string{"acct_0000", "acct_0001"},
		Limit:        25,
	}
	q4 := MultiMemberQuery{
		TenantID:     "t0",
		Kind:         "group",
		ContainsJSON: []byte(`{"category":"vip","tier":1}`),
		NotHasKeys:   []string{"suppressed_reason"},
		Members:      []string{"acct_0000", "acct_0001", "acct_0002", "acct_0003"},
		Limit:        25,
	}
	qDense := MultiMemberQuery{
		TenantID:     "t0",
		Kind:         "group",
		ContainsJSON: []byte(`{"category":"vip","tier":1}`),
		NotHasKeys:   []string{"suppressed_reason"},
		Limit:        25,
	}

	var sc MultiMemberScratch
	dst := make([]MultiMemberRow, 0, 50)

	b.Run("bitmap_2member", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, err = idx.QueryInto(dst[:0], q2, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ref_2member", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = evalMultiMemberRef(entities, links, q2)
		}
	})
	b.Run("bitmap_4member", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, err = idx.QueryInto(dst[:0], q4, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ref_4member", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = evalMultiMemberRef(entities, links, q4)
		}
	})
	b.Run("bitmap_dense_nomember", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, err = idx.QueryInto(dst[:0], qDense, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ref_dense_nomember", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_ = evalMultiMemberRef(entities, links, qDense)
		}
	})
}

func BenchmarkBuildMultiMemberIndex(b *testing.B) {
	entities, links := makeMultiMemberDataset(10_000, 30_000)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		idx, err := BuildMultiMemberIndex(entities, links)
		if err != nil {
			b.Fatal(err)
		}
		if idx.NumEntities() != len(entities) {
			b.Fatal("unexpected entity count")
		}
	}
}

func TestMultiMemberBufferOverwriteNoAliasing(t *testing.T) {
	rawA := []byte(`{"category":"vip","tier":1,"tags":["alpha","beta"]}`)
	rawB := []byte(`{"category":"std","tier":2,"tags":["gamma"]}`)
	entities := []MultiMemberEntity{
		{EntityID: 1, TenantID: "t0", Kind: "group", AttrsJSON: rawA, Timestamp: 100},
		{EntityID: 2, TenantID: "t0", Kind: "group", AttrsJSON: rawB, Timestamp: 200},
	}
	links := []MultiMemberLink{
		{EntityID: 1, AccountID: "a1"},
		{EntityID: 2, AccountID: "a2"},
	}
	idx, err := BuildMultiMemberIndex(entities, links)
	if err != nil {
		t.Fatal(err)
	}
	// Overwrite source JSON buffers after index build to prove zero aliasing.
	for i := range rawA {
		rawA[i] = 'X'
	}
	for i := range rawB {
		rawB[i] = 'Y'
	}
	var sc MultiMemberScratch
	dst := make([]MultiMemberRow, 0, 4)
	q := MultiMemberQuery{
		TenantID:     "t0",
		Kind:         "group",
		ContainsJSON: []byte(`{"category":"vip","tier":1,"tags":["alpha"]}`),
		Members:      []string{"a1"},
		Limit:        10,
	}
	dst, err = idx.QueryInto(dst[:0], q, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if len(dst) != 1 || dst[0].EntityID != 1 {
		t.Fatalf("after source buffer overwrite got %+v, want [{EntityID:1}]", dst)
	}
	// Mutate query ContainsJSON after first call and ensure scratch reset handles reuse.
	for i := range q.ContainsJSON {
		q.ContainsJSON[i] = 'Z'
	}
	q2 := MultiMemberQuery{
		TenantID:     "t0",
		Kind:         "group",
		ContainsJSON: []byte(`{"category":"std","tier":2}`),
		Members:      []string{"a2"},
		Limit:        10,
	}
	dst, err = idx.QueryInto(dst[:0], q2, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if len(dst) != 1 || dst[0].EntityID != 2 {
		t.Fatalf("second query after overwrite got %+v, want [{EntityID:2}]", dst)
	}
}
