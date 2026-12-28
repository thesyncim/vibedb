package pgdiff

import (
	"slices"
	"strings"
)

// MinimizeHistory applies Zeller's delta-debugging (ddmin) algorithm to shrink
// history into a minimal subsequence for which reproduces(candidate) still
// returns true. It is deterministic and terminates in O(n^2) oracle checks in
// the worst case, usually far fewer for small SQL reproducers.
func MinimizeHistory(history []string, reproduces func(candidate []string) bool) []string {
	cur := slices.Clone(history)
	if len(cur) == 0 {
		return cur
	}
	// If even empty history reproduces the bug, return empty immediately.
	if reproduces(nil) {
		return nil
	}

	n := 2
	for len(cur) > 0 {
		chunkSize := (len(cur) + n - 1) / n
		if chunkSize < 1 {
			break
		}
		reduced := false

		// Try removing each chunk (complement test).
		for start := 0; start < len(cur); start += chunkSize {
			end := min(start+chunkSize, len(cur))
			if start == 0 && end == len(cur) {
				continue
			}
			candidate := make([]string, 0, len(cur)-(end-start))
			candidate = append(candidate, cur[:start]...)
			candidate = append(candidate, cur[end:]...)
			if reproduces(candidate) {
				cur = candidate
				if n > 2 {
					n--
				}
				reduced = true
				break
			}
		}
		if reduced {
			continue
		}
		if n >= len(cur) {
			break
		}
		n = min(n*2, len(cur))
	}

	// Final greedy single-statement pass guarantees 1-minimality.
	for i := len(cur) - 1; i >= 0; i-- {
		candidate := make([]string, 0, len(cur)-1)
		candidate = append(candidate, cur[:i]...)
		candidate = append(candidate, cur[i+1:]...)
		if reproduces(candidate) {
			cur = candidate
		}
	}
	return cur
}

// ShrinkQuery applies semantics-preserving-free clause simplifications (dropping
// ORDER BY, LIMIT/OFFSET, or redundant AND conjuncts inside WHERE) whenever the
// reproduces callback confirms the simplified query still triggers the bug.
func ShrinkQuery(sql string, reproduces func(candidate string) bool) string {
	cur := strings.TrimSpace(sql)
	if cur == "" {
		return cur
	}

	// Try dropping trailing ORDER BY / LIMIT / OFFSET clauses.
	for _, kw := range []string{" OFFSET ", " LIMIT ", " ORDER BY "} {
		if idx := lastTopLevelKeyword(cur, kw); idx > 0 {
			cand := strings.TrimSpace(cur[:idx])
			if cand != "" && reproduces(cand) {
				cur = cand
			}
		}
	}

	// Try dropping WHERE clause completely.
	if idx := lastTopLevelKeyword(cur, " WHERE "); idx > 0 {
		prefix := cur[:idx]
		rest := cur[idx+len(" WHERE "):]
		tail := ""
		for _, kw := range []string{" GROUP BY ", " HAVING ", " ORDER BY ", " LIMIT ", " OFFSET "} {
			if tIdx := firstTopLevelKeyword(rest, kw); tIdx >= 0 {
				tail = rest[tIdx:]
				rest = rest[:tIdx]
				break
			}
		}
		withoutWhere := strings.TrimSpace(prefix + tail)
		if withoutWhere != "" && reproduces(withoutWhere) {
			return withoutWhere
		}
		// Try shrinking individual top-level AND conjuncts.
		parts := splitTopLevelAND(rest)
		if len(parts) > 1 {
			kept := slices.Clone(parts)
			for i := len(kept) - 1; i >= 0 && len(kept) > 1; i-- {
				candParts := append(slices.Clone(kept[:i]), kept[i+1:]...)
				cand := strings.TrimSpace(prefix + " WHERE " + strings.Join(candParts, " AND ") + tail)
				if reproduces(cand) {
					kept = candParts
				}
			}
			cur = strings.TrimSpace(prefix + " WHERE " + strings.Join(kept, " AND ") + tail)
		}
	}

	return cur
}

func lastTopLevelKeyword(s, upperKW string) int {
	upper := strings.ToUpper(s)
	depth := 0
	inStr := false
	last := -1
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inStr && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && strings.HasPrefix(upper[i:], upperKW) {
			last = i
		}
	}
	return last
}

func firstTopLevelKeyword(s, upperKW string) int {
	upper := strings.ToUpper(s)
	depth := 0
	inStr := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inStr && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && strings.HasPrefix(upper[i:], upperKW) {
			return i
		}
	}
	return -1
}

func splitTopLevelAND(expr string) []string {
	upper := strings.ToUpper(expr)
	depth := 0
	inStr := false
	start := 0
	var out []string
	for i := 0; i < len(expr); i++ {
		ch := expr[i]
		if ch == '\'' {
			if inStr && i+1 < len(expr) && expr[i+1] == '\'' {
				i++
				continue
			}
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth == 0 && strings.HasPrefix(upper[i:], " AND ") {
			out = append(out, strings.TrimSpace(expr[start:i]))
			start = i + len(" AND ")
			i = start - 1
		}
	}
	out = append(out, strings.TrimSpace(expr[start:]))
	return out
}
