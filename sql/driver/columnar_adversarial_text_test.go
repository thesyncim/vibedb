package driver_test

import (
	"database/sql"
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

func TestColumnarAdversarialTemplateEdgeCases(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE tpl_adv (
			id BIGINT PRIMARY KEY,
			url TEXT,
			ovlp TEXT,
			suf_lt TEXT,
			suf_ge TEXT,
			big TEXT,
			tag TEXT,
			blob TEXT
		)
	`)

	padSamples := []string{
		"https://api.example.com/v2/items/999999/detail",
		"https://api.example.com/v2/items/1000000/detail",
		"https://api.example.com/v2/items/000000/detail",
		"https://api.example.com/v2/items/000001/detail",
		"https://api.example.com/v2/items/000999/detail",
		"https://api.example.com/v2/items/-1/detail",
		"https://api.example.com/v2/items/-100/detail",
		"https://api.example.com/v2/items/-9223372036854775808/detail",
		"https://api.example.com/v2/items/0/detail",
		"https://api.example.com/v2/items/9/detail",
		"https://api.example.com/v2/items/10/detail",
		"",
	}
	bigVals := []int64{
		0, 1, 9, 10, 99, 100, 999999, 1000000,
		999999999999999999, 1000000000000000000, 9223372036854775807,
	}

	const totalRows = 1200
	const chunk = 200
	for start := 1; start <= totalRows; start += chunk {
		end := min(start+chunk-1, totalRows)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO tpl_adv (id, url, ovlp, suf_lt, suf_ge, big, tag, blob) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			if id%19 == 0 {
				fmt.Fprintf(&sb, "(%d, NULL, NULL, NULL, NULL, NULL, NULL, NULL)", id)
				continue
			}
			var url string
			if id <= len(padSamples) {
				url = padSamples[id-1]
			} else {
				url = fmt.Sprintf("https://api.example.com/v2/items/%d/detail", id%500)
			}
			var ovlp string
			if id%2 == 0 {
				ovlp = fmt.Sprintf("pfx-a/%d/b", id%80)
			} else {
				ovlp = fmt.Sprintf("pfx-a0/%d/b", id%80)
			}
			sufLT := fmt.Sprintf("https://svc.io/r/%d-end", id%120)
			sufGE := fmt.Sprintf("https://svc.io/r/%dzend", id%120)
			var big string
			if id%11 == 0 {
				big = fmt.Sprintf("https://big.io/id/%d/ok", bigVals[id%len(bigVals)])
			} else {
				big = fmt.Sprintf("https://big.io/id/%d/ok", id*13)
			}
			tag := fmt.Sprintf("grp-%02d", id%8)
			blob := strings.Repeat(fmt.Sprintf("blk_%03d_", id%17), 6)
			fmt.Fprintf(&sb, "(%d,'%s','%s','%s','%s','%s','%s','%s')",
				id, url, ovlp, sufLT, sufGE, big, tag, blob)
		}
		stmt := sb.String()
		for _, db := range []*sql.DB{docDB, colDB} {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("insert %d..%d: %v", start, end, err)
			}
		}
	}

	queries := []struct {
		q       string
		ordered bool
	}{
		// Range bounds including empty remainder, < '0', > '9' against EncTemplate.
		{`SELECT id, url FROM tpl_adv WHERE url > 'https://api.example.com/v2/items/' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url < 'https://api.example.com/v2/items/foo' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url >= 'https://api.example.com/v2/items/-1/detail' AND url <= 'https://api.example.com/v2/items/1000000/detail' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url < 'https://api.example.com/v2/items/000001/detail' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url > 'https://api.example.com/v2/items/999999/detail' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url = 'https://api.example.com/v2/items/1000000/detail' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url = 'https://api.example.com/v2/items/-9223372036854775808/detail' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url = '' ORDER BY id`, true},
		{`SELECT id, url FROM tpl_adv WHERE url IS NULL ORDER BY id`, true},
		// Overlapping prefixes.
		{`SELECT id, ovlp FROM tpl_adv WHERE ovlp >= 'pfx-a/' AND ovlp < 'pfx-a0/' ORDER BY id`, true},
		{`SELECT id, ovlp FROM tpl_adv WHERE ovlp >= 'pfx-a0/' ORDER BY id`, true},
		// Suffix < '0' vs >= '0'.
		{`SELECT id, suf_lt FROM tpl_adv WHERE suf_lt >= 'https://svc.io/r/10-end' AND suf_lt <= 'https://svc.io/r/1-end' ORDER BY id`, true},
		{`SELECT id, suf_lt FROM tpl_adv WHERE suf_lt < 'https://svc.io/r/10-end' ORDER BY id`, true},
		{`SELECT id, suf_ge FROM tpl_adv WHERE suf_ge >= 'https://svc.io/r/10zend' AND suf_ge <= 'https://svc.io/r/1zend' ORDER BY id`, true},
		{`SELECT id, suf_ge FROM tpl_adv WHERE suf_ge < 'https://svc.io/r/10zend' ORDER BY id`, true},
		// 19-digit canonical ints & empty/non-digit remainders.
		{`SELECT id, big FROM tpl_adv WHERE big > 'https://big.io/id/' ORDER BY id`, true},
		{`SELECT id, big FROM tpl_adv WHERE big < 'https://big.io/id/foo' ORDER BY id`, true},
		{`SELECT id, big FROM tpl_adv WHERE big >= 'https://big.io/id/-1/ok' ORDER BY id`, true},
		{`SELECT id, big FROM tpl_adv WHERE big >= 'https://big.io/id/9223372036854775807/ok' ORDER BY id`, true},
		{`SELECT id, big FROM tpl_adv WHERE big = 'https://big.io/id/1000000000000000000/ok' ORDER BY id`, true},
		// Aggregates & ORDER BY across mixed EncTemplate + EncDict + EncLZ4.
		{`SELECT MIN(url), MAX(url), COUNT(DISTINCT url) FROM tpl_adv`, false},
		{`SELECT MIN(suf_lt), MAX(suf_lt), MIN(suf_ge), MAX(suf_ge) FROM tpl_adv`, false},
		{`SELECT MIN(big), MAX(big), COUNT(DISTINCT big) FROM tpl_adv`, false},
		{`SELECT tag, COUNT(*), MIN(url), MAX(big) FROM tpl_adv GROUP BY tag ORDER BY tag`, true},
		{`SELECT id, big, tag FROM tpl_adv ORDER BY big ASC, id ASC LIMIT 30`, true},
		{`SELECT id, big, tag FROM tpl_adv ORDER BY big DESC, id ASC LIMIT 30`, true},
	}

	for _, tc := range queries {
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered)
	}

	// Mutate with UPDATE + DELETE and re-check parity.
	muts := []string{
		`DELETE FROM tpl_adv WHERE id IN (1, 2, 8, 19)`,
		`UPDATE tpl_adv SET url = 'https://api.example.com/v2/items/9999999/detail', big = 'https://big.io/id/0/ok' WHERE id = 10`,
		`UPDATE tpl_adv SET big = NULL WHERE id = 11`,
	}
	for _, m := range muts {
		for _, db := range []*sql.DB{docDB, colDB} {
			if _, err := db.Exec(m); err != nil {
				t.Fatalf("mut %s: %v", m, err)
			}
		}
	}
	for _, tc := range queries {
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered)
	}
}

func TestColumnarAdversarialUUIDDigitsOnlyAndMixedCase(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE uuids_adv (
			id BIGINT PRIMARY KEY,
			u_upper_dig TEXT,
			u_mix_dig TEXT,
			u_intra TEXT
		)
	`)
	const (
		digits0 = "00000000-0000-0000-0000-000000000000"
		digits9 = "99999999-9999-4999-8999-999999999999"
		lower   = "550e8400-e29b-41d4-a716-446655440000"
		upper   = "550E8400-E29B-41D4-A716-446655440000"
		intra   = "550e8400-E29B-41d4-A716-446655440000"
	)
	var sb strings.Builder
	sb.WriteString(`INSERT INTO uuids_adv (id, u_upper_dig, u_mix_dig, u_intra) VALUES `)
	for id := 1; id <= 1000; id++ {
		if id > 1 {
			sb.WriteByte(',')
		}
		if id%17 == 0 {
			fmt.Fprintf(&sb, "(%d, NULL, NULL, NULL)", id)
			continue
		}
		var u1, u2, u3 string
		switch id % 4 {
		case 0:
			u1 = digits0
			u2 = digits0
			u3 = intra
		case 1:
			u1 = digits9
			u2 = lower
			u3 = lower
		case 2:
			u1 = upper
			u2 = upper
			u3 = upper
		default:
			u1 = fmt.Sprintf("%08X-E29B-41D4-A716-%012X", id%20+1, id)
			u2 = fmt.Sprintf("%08x-e29b-41d4-a716-%012x", id%20+1, id)
			u3 = digits0
		}
		fmt.Fprintf(&sb, "(%d,'%s','%s','%s')", id, u1, u2, u3)
	}
	for _, db := range []*sql.DB{docDB, colDB} {
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	queries := []struct {
		q       string
		ordered bool
	}{
		{fmt.Sprintf(`SELECT id, u_upper_dig FROM uuids_adv WHERE u_upper_dig = '%s' ORDER BY id`, digits0), true},
		{fmt.Sprintf(`SELECT id, u_upper_dig FROM uuids_adv WHERE u_upper_dig IN ('%s', '%s') ORDER BY id`, digits0, upper), true},
		{fmt.Sprintf(`SELECT id, u_upper_dig FROM uuids_adv WHERE u_upper_dig = '%s' ORDER BY id`, lower), true},
		{fmt.Sprintf(`SELECT id, u_mix_dig FROM uuids_adv WHERE u_mix_dig = '%s' ORDER BY id`, digits0), true},
		{fmt.Sprintf(`SELECT id, u_mix_dig FROM uuids_adv WHERE u_mix_dig = '%s' ORDER BY id`, upper), true},
		{fmt.Sprintf(`SELECT id, u_mix_dig FROM uuids_adv WHERE u_mix_dig = '%s' ORDER BY id`, lower), true},
		{fmt.Sprintf(`SELECT id, u_mix_dig FROM uuids_adv WHERE u_mix_dig >= '%s' AND u_mix_dig <= '%s' ORDER BY id`, upper, lower), true},
		{fmt.Sprintf(`SELECT id, u_intra FROM uuids_adv WHERE u_intra = '%s' ORDER BY id`, intra), true},
		{`SELECT COUNT(DISTINCT u_upper_dig), COUNT(DISTINCT u_mix_dig), COUNT(DISTINCT u_intra) FROM uuids_adv`, false},
		{`SELECT u_mix_dig, COUNT(*) FROM uuids_adv GROUP BY u_mix_dig ORDER BY u_mix_dig`, true},
		{`SELECT id, u_mix_dig FROM uuids_adv ORDER BY u_mix_dig, id LIMIT 50`, true},
		{`SELECT id, u_upper_dig FROM uuids_adv ORDER BY u_upper_dig DESC, id LIMIT 50`, true},
	}
	for _, tc := range queries {
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered)
	}
}

func TestColumnarAdversarialLikeAndJSONBArrayParity(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE rich (
			id BIGINT PRIMARY KEY,
			txt TEXT,
			meta JSONB,
			tags TEXT[],
			nums BIGINT[]
		)
	`)

	corpus := []string{
		"",
		"100% done",
		"100X done",
		"a_b",
		"axb",
		"a%b",
		`a\b`,
		"café résumé",
		"日本語テスト",
		"Straße",
		"STRASSE",
		"ababab",
		"prefix_middle_suffix",
		"https://api.example.com/v2/items/42/detail",
	}
	rng := rand.New(rand.NewSource(1337))
	var sb strings.Builder
	sb.WriteString(`INSERT INTO rich (id, txt, meta, tags, nums) VALUES `)
	for id := 1; id <= 600; id++ {
		if id > 1 {
			sb.WriteByte(',')
		}
		if id%13 == 0 {
			fmt.Fprintf(&sb, "(%d, NULL, NULL, NULL, NULL)", id)
			continue
		}
		txt := strings.ReplaceAll(corpus[id%len(corpus)], "'", "''")
		tier := []string{"free", "pro", "enterprise"}[id%3]
		score := rng.Intn(100)
		var metaSQL, tagsSQL, numsSQL string
		switch id % 5 {
		case 0:
			metaSQL = `'{}'`
			tagsSQL = `ARRAY[]::TEXT[]`
			numsSQL = `ARRAY[]::BIGINT[]`
		case 1:
			metaSQL = fmt.Sprintf(`'{"tier":"%s","score":%d,"nested":{"ok":true}}'`, tier, score)
			tagsSQL = fmt.Sprintf(`ARRAY['%s','alpha']`, tier)
			numsSQL = fmt.Sprintf(`ARRAY[%d,%d]::BIGINT[]`, id%10, score)
		case 2:
			metaSQL = fmt.Sprintf(`'{"tier":"%s","score":%d,"flag":false}'`, tier, score)
			tagsSQL = `ARRAY['beta', NULL, 'gamma']`
			numsSQL = fmt.Sprintf(`ARRAY[%d, NULL, 99]::BIGINT[]`, -id%7)
		default:
			metaSQL = fmt.Sprintf(`'{"tier":"%s","score":%d}'`, tier, score)
			tagsSQL = fmt.Sprintf(`ARRAY['%s','v%d']`, tier, id%4)
			numsSQL = fmt.Sprintf(`ARRAY[%d]::BIGINT[]`, id%50)
		}
		fmt.Fprintf(&sb, "(%d, '%s', %s, %s, %s)", id, txt, metaSQL, tagsSQL, numsSQL)
	}
	for _, db := range []*sql.DB{docDB, colDB} {
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	queries := []struct {
		q       string
		ordered bool
	}{
		{`SELECT id, txt FROM rich WHERE txt LIKE '' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '%' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '_' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '100\% done' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE 'a\_b' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE 'a\%b' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE 'a\\b' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '%ab%ab%' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE 'prefix%' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '%suffix' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '%middle%' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt LIKE '%本語%' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt ILIKE 'strasse' ORDER BY id`, true},
		{`SELECT id, txt FROM rich WHERE txt ILIKE 'caf%' ORDER BY id`, true},
		{`SELECT id, meta->>'tier', (meta->>'score')::BIGINT FROM rich WHERE meta->>'tier' = 'pro' ORDER BY id`, true},
		{`SELECT meta->>'tier', COUNT(*) FROM rich GROUP BY meta->>'tier' ORDER BY meta->>'tier'`, true},
		{`SELECT id, tags FROM rich WHERE tags IS NOT NULL ORDER BY id LIMIT 40`, true},
		{`SELECT id, nums FROM rich WHERE nums IS NOT NULL ORDER BY id LIMIT 40`, true},
		{`SELECT COUNT(*) FROM rich WHERE meta IS NULL`, false},
	}
	for _, tc := range queries {
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered)
	}
}
