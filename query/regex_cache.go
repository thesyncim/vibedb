package query

import (
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
)

// pgRegexpCache caches compiled Go RE2 regular expressions keyed by
// (pattern, flags) so prepared predicates, joins, and scalar REGEXP_*
// functions never recompile or allocate per row on warm cache hits.
// When the cache reaches maxCachedRegexps, it clears and starts fresh to bound memory.
const maxCachedRegexps = 4096

type pgRegexpKey struct {
	pat   string
	flags string
}

// compiledPGRegexp holds a compiled RE2 regular expression along with static
// anchor metadata derived once from its parsed syntax tree.
type compiledPGRegexp struct {
	re *regexp.Regexp
	// hasLeftAnchor reports whether the pattern uses an assertion whose truth
	// depends on text preceding the match offset (^, \A, (?m)^, \b, \B).
	// When false, matching on s[pos:] is equivalent to matching in s at pos.
	hasLeftAnchor bool
	// beginTextOnly reports whether every match is unconditionally anchored to
	// offset 0 (\A or non-multiline ^), so the regex can match at most once.
	beginTextOnly bool
}

var (
	pgRegexpCacheMu sync.RWMutex
	pgRegexpCache   = make(map[pgRegexpKey]*compiledPGRegexp)
)

// regexFlags answers the cache flags for a ~ / ~* (and negated) operator.
func regexFlags(insensitive bool) string {
	if insensitive {
		return "i"
	}
	return ""
}

func cachedPGRegexp(pat, flags string) (*regexp.Regexp, error) {
	cr, err := cachedCompiledPGRegexp(pat, flags)
	if err != nil {
		return nil, err
	}
	return cr.re, nil
}

func cachedCompiledPGRegexp(pat, flags string) (*compiledPGRegexp, error) {
	key := pgRegexpKey{pat: pat, flags: flags}
	pgRegexpCacheMu.RLock()
	cr := pgRegexpCache[key]
	pgRegexpCacheMu.RUnlock()
	if cr != nil {
		return cr, nil
	}
	prefix := ""
	if strings.ContainsRune(flags, 'i') {
		prefix += "(?i)"
	}
	if strings.ContainsRune(flags, 'm') || strings.ContainsRune(flags, 'n') {
		prefix += "(?m)"
	}
	if strings.ContainsRune(flags, 's') {
		prefix += "(?s)"
	}
	expr := prefix + pat
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, err
	}
	var hasLeftAnchor, beginTextOnly bool
	if ast, parseErr := syntax.Parse(expr, syntax.Perl); parseErr == nil {
		ast = ast.Simplify()
		hasLeftAnchor = syntaxHasLeftContextAssertion(ast)
		beginTextOnly = syntaxIsBeginTextAnchored(ast)
	} else {
		hasLeftAnchor = true
	}
	cr = &compiledPGRegexp{
		re:            re,
		hasLeftAnchor: hasLeftAnchor,
		beginTextOnly: beginTextOnly,
	}
	ownedKey := pgRegexpKey{pat: strings.Clone(pat), flags: strings.Clone(flags)}
	pgRegexpCacheMu.Lock()
	if existing := pgRegexpCache[ownedKey]; existing != nil {
		pgRegexpCacheMu.Unlock()
		return existing, nil
	}
	if len(pgRegexpCache) >= maxCachedRegexps {
		clear(pgRegexpCache)
	}
	pgRegexpCache[ownedKey] = cr
	pgRegexpCacheMu.Unlock()
	return cr, nil
}

func syntaxHasLeftContextAssertion(re *syntax.Regexp) bool {
	if re == nil {
		return false
	}
	switch re.Op {
	case syntax.OpBeginLine, syntax.OpBeginText, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return true
	}
	for _, sub := range re.Sub {
		if syntaxHasLeftContextAssertion(sub) {
			return true
		}
	}
	return false
}

func syntaxIsBeginTextAnchored(re *syntax.Regexp) bool {
	if re == nil {
		return false
	}
	switch re.Op {
	case syntax.OpBeginText:
		return true
	case syntax.OpCapture, syntax.OpConcat:
		return len(re.Sub) > 0 && syntaxIsBeginTextAnchored(re.Sub[0])
	case syntax.OpAlternate:
		if len(re.Sub) == 0 {
			return false
		}
		for _, sub := range re.Sub {
			if !syntaxIsBeginTextAnchored(sub) {
				return false
			}
		}
		return true
	default:
		return false
	}
}
