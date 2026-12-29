package sql

import (
	"errors"
	"fmt"
	goast "go/ast"
	goparser "go/parser"
	gotoken "go/token"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// printIgnored names the fields a round trip cannot keep and nothing may read
// for meaning: source offsets. Every other field must survive.
var printIgnored = map[string]bool{
	"Pos": true, "End": true, "EndPos": true, "NamePos": true,
	"PartitionPos": true, "OrderPos": true, "ExclusionPos": true,
	"ColumnPos": true, "HintPos": true, "TargetPos": true,
	"DefinitionPos": true, "MutationStart": true, "MutationEnd": true,
}

// treeDiff compares two syntax trees and describes the first difference. It
// also requires both trees to share the same nodes: a CTE reference must reach
// its own definition, and an expression evaluated once must stay one node.
type treeDiff struct {
	pairs map[uintptr]uintptr
}

func diffTrees(a, b any) string {
	d := treeDiff{pairs: map[uintptr]uintptr{}}
	return d.diff("", reflect.ValueOf(a), reflect.ValueOf(b))
}

func (d *treeDiff) diff(at string, a, b reflect.Value) string {
	switch a.Kind() {
	case reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			if a.IsNil() != b.IsNil() {
				return fmt.Sprintf("%s: nil %v and %v", at, a.IsNil(), b.IsNil())
			}
			return ""
		}
		if seen, ok := d.pairs[a.Pointer()]; ok {
			if seen != b.Pointer() {
				return at + ": shares a node in only one tree"
			}
			return ""
		}
		d.pairs[a.Pointer()] = b.Pointer()
		return d.diff(at, a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			name := a.Type().Field(i).Name
			if printIgnored[name] {
				continue
			}
			if diff := d.diff(at+"."+name, a.Field(i), b.Field(i)); diff != "" {
				return diff
			}
		}
		return ""
	case reflect.Slice:
		if a.Len() != b.Len() {
			return fmt.Sprintf("%s: length %d and %d", at, a.Len(), b.Len())
		}
		for i := range a.Len() {
			if diff := d.diff(at+"["+strconv.Itoa(i)+"]", a.Index(i), b.Index(i)); diff != "" {
				return diff
			}
		}
		return ""
	default:
		if !a.Equal(b) {
			return fmt.Sprintf("%s: %v and %v", at, a, b)
		}
		return ""
	}
}

// checkPrint proves one statement's round trip and answers the refusal when
// the printer has no text for the tree.
func checkPrint(t testing.TB, stmt *SelectStmt, src string, mutated bool) *UnprintableError {
	t.Helper()
	printed, err := AppendSelect(nil, stmt)
	if err != nil {
		var refused *UnprintableError
		if !errors.As(err, &refused) {
			t.Fatalf("AppendSelect returned %T, want *UnprintableError\nsource  %s", err, src)
		}
		return refused
	}
	var p Parser
	var again SelectStmt
	if err := p.Parse(&again, string(printed)); err != nil {
		if mutated {
			return nil // an error for the reader, never another query
		}
		t.Errorf("printed query does not parse: %v\nsource  %s\nprinted %s", err, src, printed)
		return nil
	}
	if diff := diffTrees(stmt, &again); diff != "" {
		t.Errorf("printed query has another tree at %s\nsource  %s\nprinted %s", diff, src, printed)
		return nil
	}
	if second, err := AppendSelect(nil, &again); err != nil || string(second) != string(printed) {
		t.Errorf("printing is not stable (%v)\nsource  %s\nfirst   %s\nsecond  %s", err, src, printed, second)
	}
	return nil
}

// queryCorpus collects every string in the repository's tests that parses as a
// query, with the queries of the SQL logic tests.
func queryCorpus(t testing.TB) []string {
	t.Helper()
	seen := map[string]bool{}
	var p Parser
	var stmt Statement
	add := func(src string) {
		if len(src) < 5 || len(src) > 1<<16 || seen[src] {
			return
		}
		if p.ParseStatement(&stmt, src) == nil && stmt.Select != nil {
			seen[src] = true
		}
	}
	root := ".."
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := entry.Name()
		if entry.IsDir() {
			if path != root && strings.HasPrefix(name, ".") {
				return filepath.SkipDir
			}
			return nil
		}
		switch filepath.Ext(name) {
		case ".go":
			if !strings.HasSuffix(name, "_test.go") {
				return nil
			}
			file, err := goparser.ParseFile(gotoken.NewFileSet(), path, nil, goparser.SkipObjectResolution)
			if err != nil {
				return err
			}
			goast.Inspect(file, func(node goast.Node) bool {
				expr, ok := node.(goast.Expr)
				if !ok {
					return true
				}
				text, ok := constantString(expr)
				if ok {
					add(text)
					for part := range strings.SplitSeq(text, ";") {
						add(strings.TrimSpace(part))
					}
				}
				return !ok
			})
		case ".test":
			text, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for block := range strings.SplitSeq(string(text), "\n\n") {
				_, query, _ := strings.Cut(block, "\n")
				query, _, _ = strings.Cut(query, "\n----")
				add(strings.TrimSpace(query))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	corpus := make([]string, 0, len(seen))
	for src := range seen {
		corpus = append(corpus, src)
	}
	slices.Sort(corpus)
	return corpus
}

func constantString(expr goast.Expr) (string, bool) {
	switch expr := expr.(type) {
	case *goast.BasicLit:
		if expr.Kind != gotoken.STRING {
			return "", false
		}
		text, err := strconv.Unquote(expr.Value)
		return text, err == nil
	case *goast.BinaryExpr:
		left, ok := constantString(expr.X)
		if !ok || expr.Op != gotoken.ADD {
			return "", false
		}
		right, ok := constantString(expr.Y)
		return left + right, ok
	}
	return "", false
}

func TestPrintRoundTripsTheTestCorpus(t *testing.T) {
	corpus := queryCorpus(t)
	if len(corpus) < 5000 {
		t.Fatalf("collected only %d queries", len(corpus))
	}
	tokens := make([][]string, len(corpus))
	for i, src := range corpus {
		var p Parser
		var stmt Statement
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatal(err)
		}
		if err := checkPrint(t, stmt.Select, src, false); err != nil {
			t.Errorf("%v: %s", err, src)
		}
		if len(src) < 500 {
			tokens[i] = tokenTexts(src)
		}
	}

	// Splice pieces of those queries into each other: the shapes nobody
	// thought to write.
	random := rand.New(rand.NewPCG(1, 2))
	parsed := 0
	for range 50_000 {
		query := slices.Clone(tokens[random.IntN(len(tokens))])
		for range 1 + random.IntN(3) {
			donor := tokens[random.IntN(len(tokens))]
			if len(query) == 0 || len(donor) == 0 {
				break
			}
			from, to := balancedRun(random, query)
			piece := slices.Clone(query[from:to])
			switch random.IntN(5) {
			case 0:
				piece = nil
			case 1:
				piece = append(append([]string{"("}, piece...), ")")
			case 2:
				piece = append(piece, piece...)
			default:
				start, end := balancedRun(random, donor)
				piece = donor[start:end]
			}
			query = slices.Replace(query, from, to, piece...)
		}
		src := strings.Join(query, " ")
		var p Parser
		var stmt SelectStmt
		if strings.Contains(src, "000") || p.Parse(&stmt, src) != nil {
			continue // a long generate_series costs more than it finds
		}
		parsed++
		checkPrint(t, &stmt, src, true)
	}
	if parsed < 1000 {
		t.Errorf("only %d spliced queries parsed", parsed)
	}
}

func tokenTexts(src string) []string {
	lx := lexer{src: src}
	var texts []string
	for {
		tok := lx.next()
		if tok.kind == tokEOF || tok.kind == tokError {
			return texts
		}
		texts = append(texts, src[tok.pos:lx.pos])
	}
}

// balancedRun picks a run of tokens that closes the brackets it opens.
func balancedRun(random *rand.Rand, tokens []string) (from, to int) {
	from = random.IntN(len(tokens))
	length, depth := 1+random.IntN(12), 0
	for to = from; to < len(tokens) && (to-from < length || depth > 0); to++ {
		switch tokens[to] {
		case "(", "[":
			depth++
		case ")", "]":
			if depth--; depth < 0 {
				return from, max(to, from+1)
			}
		}
	}
	return from, to
}

// FuzzPrintSelect checks that whatever parses either prints as the same tree
// or is refused.
func FuzzPrintSelect(f *testing.F) {
	for _, src := range []string{
		`SELECT a - (b - c), -a::int8, (-a)::text, a || (b || 'it''s') FROM t`,
		`SELECT * FROM t WHERE (a OR b) AND NOT (c = 1 OR d IS NULL) AND e BETWEEN ? AND ?`,
		`SELECT "a""b", t."$doc", t['x y'][0] FROM "T" AS t WHERE (a, b) >= (?, ?)`,
		`SELECT a.id."$doc", t.a."$doc", t.a."$doc".b, t.a[0]."$doc", t."$doc"."$doc", t.a['$doc'] FROM t`,
		`SELECT DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00', int2 '7', TRUE::text, NULL::int4`,
		`WITH RECURSIVE r (n) AS (SELECT a FROM t UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r`,
		`SELECT DISTINCT ON (a, upper(b)) a, upper(b) AS u FROM t ORDER BY a DESC LIMIT ? OFFSET ?`,
		`SELECT g, count(DISTINCT a) FILTER (WHERE a > 1) FROM t GROUP BY g HAVING count(DISTINCT a) IN (1, 0 + 1)`,
		`SELECT sum(a) OVER w FROM t WINDOW w AS (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)`,
		`(SELECT a FROM t LIMIT 1) UNION (VALUES (1), (NULL)) ORDER BY 1`,
		`SELECT o.id, x.n FROM o LEFT JOIN LATERAL (SELECT o.*, count(*) AS n FROM i WHERE i.o = o.id) x ON true`,
		`SELECT"".""FROM"0"A`,
	} {
		f.Add(src)
	}
	f.Fuzz(func(t *testing.T, src string) {
		var p Parser
		var stmt SelectStmt
		if p.Parse(&stmt, src) == nil {
			checkPrint(t, &stmt, src, true)
		}
	})
}

// A tree that no source text produced must not print as another query.
func TestPrintRefusesWhatItCannotSpell(t *testing.T) {
	parse := func(src string) *SelectStmt {
		stmt := new(SelectStmt)
		if err := new(Parser).Parse(stmt, src); err != nil {
			t.Fatal(err)
		}
		return stmt
	}
	params := parse(`SELECT a FROM t WHERE a = ? AND b = ?`)
	kids := params.Where.Kids
	kids[0], kids[1] = kids[1], kids[0]

	hidden := parse(`SELECT o.a FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.a = o.a)`)
	hidden.Where.Subquery.From[0].Alias = "o"

	number := parse(`SELECT a FROM t WHERE a = 1`)
	number.Where.Value.Text = "1 OR TRUE"

	unknown := parse(`SELECT a FROM t WHERE a = 1`)
	unknown.Where.Kind = 250

	for name, stmt := range map[string]*SelectStmt{
		"placeholders out of order": params,
		"an outer name hidden":      hidden,
		"a number that is not one":  number,
		"an unknown node":           unknown,
	} {
		var unprintable *UnprintableError
		if text, err := AppendSelect(nil, stmt); !errors.As(err, &unprintable) || len(text) != 0 {
			t.Errorf("%s printed %q, %v", name, text, err)
		}
	}

	// A stored table inside a query whose WITH has the same name stays stored.
	captured := parse(`WITH t AS (SELECT 1 AS a) SELECT d.a FROM (SELECT a FROM public.t) d, t`)
	if err := checkPrint(t, captured, "captured", false); err != nil {
		t.Error(err)
	}
}

func TestPrintRoundTripsEmptyQuotedPathIdentifiers(t *testing.T) {
	for _, src := range []string{
		`SELECT"".""FROM"0"A`,
		`SELECT ""."" FROM "0" A`,
		`SELECT "" FROM t`,
		`SELECT a."" FROM "0" A`,
		`SELECT A.b."" FROM "0" A`,
		`SELECT A."$doc".b."" FROM "0" A`,
		`SELECT A.b->>'' FROM "0" A`,
		`SELECT A[''][''] FROM "0" A`,
	} {
		var p Parser
		var stmt SelectStmt
		if err := p.Parse(&stmt, src); err != nil {
			t.Errorf("Parse(%s) failed: %v", src, err)
			continue
		}
		if err := checkPrint(t, &stmt, src, false); err != nil {
			t.Errorf("%s unprintable: %v", src, err)
		}
	}
}

func TestPrintRoundTripsGroupByOrdinalNullAndParenthesizedUnnest(t *testing.T) {
	for _, src := range []string{
		`SELECT * FROM items GROUP BY 1 , NULL`,
		`SELECT a , b , ord FROM UNNEST ( ( ARRAY [ 'x' , 'y' , 'z' ] ) , ARRAY [ 1 , 2 ] ) WITH ORDINALITY AS u ( a , b , ord )`,
	} {
		var p Parser
		var stmt SelectStmt
		if err := p.Parse(&stmt, src); err != nil {
			t.Errorf("Parse(%s) failed: %v", src, err)
			continue
		}
		if err := checkPrint(t, &stmt, src, false); err != nil {
			t.Errorf("%s unprintable: %v", src, err)
		}
	}
}

func TestPrintRoundTripsInListWithComputedAndNull(t *testing.T) {
	for _, src := range []string{
		`SELECT count(*), sum(id) FROM items WHERE val IN (-3, 7, 60, NULL, 7 - 3, 7, 60, NULL, 7)`,
		`SELECT count ( * ) , sum ( id ) FROM items WHERE val IN ( -3 , 7 , 60 , NULL , 7 -3 , 7 , 60 , NULL , 7 )`,
	} {
		var p Parser
		var stmt SelectStmt
		if err := p.Parse(&stmt, src); err != nil {
			t.Errorf("Parse(%s) failed: %v", src, err)
			continue
		}
		if err := checkPrint(t, &stmt, src, false); err != nil {
			t.Errorf("%s unprintable: %v", src, err)
		}
	}
}
