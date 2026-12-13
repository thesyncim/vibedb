package main

import (
	"context"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// sampler draws query parameters from the live PostgreSQL data. Every query
// gets its own RNG derived from (seed, query name), so adding or reordering
// queries never changes another query's parameters, and both engines receive
// the identical parameter list. Parameters are always int64 or string; the
// query text casts them (for example $1::date, $1::vector), so neither
// driver infers a different type.
type sampler struct {
	ctx    context.Context
	conn   *pgx.Conn
	seed   uint64
	n      int
	rng    *rand.Rand
	bounds map[string][2]int64
}

func newSampler(ctx context.Context, conn *pgx.Conn, seed uint64, n int) *sampler {
	return &sampler{ctx: ctx, conn: conn, seed: seed, n: n, bounds: map[string][2]int64{}}
}

func (s *sampler) forQuery(name string) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	s.rng = rand.New(rand.NewPCG(s.seed, h.Sum64()))
}

// rows runs a sampling query on PostgreSQL and normalises every value to
// int64 or string.
func (s *sampler) rows(sql string, args ...any) ([][]any, error) {
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Minute)
	defer cancel()
	rs, err := s.conn.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out [][]any
	for rs.Next() {
		vals, err := rs.Values()
		if err != nil {
			return nil, err
		}
		for i, v := range vals {
			vals[i] = paramValue(v)
		}
		out = append(out, vals)
	}
	return out, rs.Err()
}

func paramValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case string:
		return x
	case []byte:
		return string(x)
	case time.Time:
		return x.UTC().Format("2006-01-02")
	default:
		return canonValue(x)
	}
}

// pool samples n tuples from a deterministic candidate pool (the SQL must
// have a total ORDER BY). Distinct picks are preferred when the pool allows.
func (s *sampler) pool(sql string, args ...any) ([][]any, error) {
	all, err := s.rows(sql, args...)
	if err != nil {
		return nil, err
	}
	if len(all) == 0 {
		return nil, fmt.Errorf("sampling pool is empty: %s", oneLine(sql))
	}
	if len(all) <= s.n {
		out := make([][]any, s.n)
		for i := range out {
			out[i] = all[i%len(all)]
		}
		return out, nil
	}
	perm := s.rng.Perm(len(all))
	out := make([][]any, s.n)
	for i := range out {
		out[i] = all[perm[i]]
	}
	return out, nil
}

// probe samples n tuples by drawing uniform keys between min(pk) and max(pk)
// and running probeSQL, whose $1 is the drawn key and which must return the
// first qualifying row at or after it (ORDER BY pk LIMIT 1).
func (s *sampler) probe(table, pk, probeSQL string) ([][]any, error) {
	key := table + "." + pk
	b, ok := s.bounds[key]
	if !ok {
		r, err := s.rows(fmt.Sprintf("SELECT min(%s)::bigint, max(%s)::bigint FROM %s", pk, pk, table))
		if err != nil {
			return nil, err
		}
		if len(r) == 0 || r[0][0] == nil {
			return nil, fmt.Errorf("%s is empty", table)
		}
		lo, err1 := asInt64(r[0][0])
		hi, err2 := asInt64(r[0][1])
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("%s bounds: %v %v", key, err1, err2)
		}
		b = [2]int64{lo, hi}
		s.bounds[key] = b
	}
	var out [][]any
	for attempt := 0; len(out) < s.n && attempt < s.n*8; attempt++ {
		k := b[0] + s.rng.Int64N(b[1]-b[0]+1)
		r, err := s.rows(probeSQL, k)
		if err != nil {
			return nil, err
		}
		if len(r) > 0 {
			out = append(out, r[0])
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("probe found no rows: %s", oneLine(probeSQL))
	}
	for i, base := 0, len(out); len(out) < s.n; i++ {
		out = append(out, out[i%base])
	}
	return out, nil
}

// tablesample returns n tuples from a REPEATABLE block sample, which is
// deterministic for a given seed and physical table. cols must form a total
// order so the pool order is stable.
func (s *sampler) tablesample(table, cols, where string, percent float64) ([][]any, error) {
	if where == "" {
		where = "true"
	}
	sql := fmt.Sprintf("SELECT %s FROM %s TABLESAMPLE SYSTEM (%g) REPEATABLE (%d) WHERE %s ORDER BY %s",
		cols, table, percent, s.seed%1_000_000, where, cols)
	return s.pool(sql)
}

func (s *sampler) none() [][]any {
	out := make([][]any, s.n)
	for i := range out {
		out[i] = []any{}
	}
	return out
}

// substring picks a lower-case run of 6-8 letters from the start of the
// longest word in text, for LIKE/ILIKE search terms. Long words are the
// selective ones a user types; short common words such as "decreto" match
// most rows and turn the query into a scan in any engine.
func (s *sampler) substring(text string) string {
	words := strings.FieldsFunc(text, func(r rune) bool { return !unicode.IsLetter(r) })
	longest := ""
	for _, w := range words {
		if utf8.RuneCountInString(w) > utf8.RuneCountInString(longest) {
			longest = w
		}
	}
	if longest == "" {
		return strings.ToLower(text)
	}
	w := []rune(strings.ToLower(longest))
	n := min(len(w), 6+s.rng.IntN(3))
	return string(w[:n])
}

// typo replaces one interior letter, turning a vocabulary word into a
// plausible misspelling for trigram similarity search.
func (s *sampler) typo(word string) string {
	r := []rune(word)
	if len(r) < 4 {
		return word
	}
	i := 1 + s.rng.IntN(len(r)-2)
	r[i] = rune('a' + s.rng.IntN(26))
	return string(r)
}

// asInt64 accepts an integer delivered either as a number or as text: an
// engine that describes a bigint result column as text still yields usable
// bounds.
func asInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case string:
		return strconv.ParseInt(x, 10, 64)
	}
	return 0, fmt.Errorf("not an integer: %T %v", v, v)
}

func oneLine(sql string) string {
	return strings.Join(strings.Fields(sql), " ")
}
