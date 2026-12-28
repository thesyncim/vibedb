package driver

import (
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
)

const maxDriverNumberedParams = 65535

var errDriverMixedPlaceholders = errors.New(
	"vibedb: a statement may use '?' placeholders or $n numbered parameters, not both",
)

// rewriteDriverNumberedParameters translates PostgreSQL-style numbered
// parameters ($1, $2, ...) into positional '?' placeholders while preserving
// byte offsets (replacing "$12" with "?  ") so parse errors point at the
// caller's original byte position.
//
// Allocation is lazy: statements with no $n parameter (including statements
// containing "$doc", string literals with '$', comments, or dollar-quoted
// strings) return src unchanged with order == nil and zero allocations.
//
// When $n parameters appear, order[i] holds the 1-based $n parameter number
// corresponding to the i-th rewritten '?' placeholder, and highest is the
// maximum $n referenced.
func rewriteDriverNumberedParameters(src string) (string, []int, int, error) {
	return rewriteNumberedSlots(src, true)
}

// EXECUTE USING has a known argument count and may reference a subset.
// Standalone prepared SQL still requires a dense list of inputs.
func rewriteNumberedSlots(src string, dense bool) (string, []int, int, error) {
	if !strings.ContainsRune(src, '$') {
		return src, nil, 0, nil
	}
	var order []int
	highest := 0
	sawQuestion := false
	var out []byte
	copied := 0
	i := 0
	for i < len(src) {
		switch src[i] {
		case '\'':
			escaped := i > 0 && (src[i-1] == 'e' || src[i-1] == 'E') &&
				(i == 1 || !isNumberedParamIdentByte(src[i-2]))
			i = skipNumberedParamSingleQuoted(src, i, escaped)
		case '"':
			i = skipNumberedParamDoubleQuoted(src, i)
		case '-':
			if i+1 < len(src) && src[i+1] == '-' {
				if nl := strings.IndexByte(src[i+2:], '\n'); nl >= 0 {
					i = i + 2 + nl + 1
				} else {
					i = len(src)
				}
				continue
			}
			i++
		case '/':
			if i+1 < len(src) && src[i+1] == '*' {
				depth := 1
				i += 2
				for i+1 < len(src) && depth > 0 {
					if src[i] == '/' && src[i+1] == '*' {
						depth++
						i += 2
					} else if src[i] == '*' && src[i+1] == '/' {
						depth--
						i += 2
					} else {
						i++
					}
				}
				if depth > 0 {
					i = len(src)
				}
				continue
			}
			i++
		case '?':
			if i+1 < len(src) && (src[i+1] == '|' || src[i+1] == '&') {
				i += 2
				continue
			}
			sawQuestion = true
			i++
		case '$':
			if i > 0 && isNumberedParamIdentByte(src[i-1]) {
				i++
				continue
			}
			if end, ok := skipNumberedParamDollarQuoted(src, i); ok {
				i = end
				continue
			}
			start := i
			i++
			for i < len(src) && src[i] >= '0' && src[i] <= '9' {
				i++
			}
			digits := src[start+1 : i]
			if digits == "" {
				continue
			}
			// Reject trailing identifier characters immediately after $n (e.g. $1abc),
			// matching PostgreSQL's lexer instead of turning "$1abc" into "? abc".
			if i < len(src) && isNumberedParamIdentByte(src[i]) {
				end := i
				for end < len(src) && isNumberedParamIdentByte(src[end]) {
					end++
				}
				return "", nil, 0, fmt.Errorf("vibedb: %q is not a valid parameter token", src[start:end])
			}
			n, err := strconv.Atoi(digits)
			if err != nil || n < 1 {
				return "", nil, 0, fmt.Errorf("vibedb: $%s is not a valid parameter number", digits)
			}
			if n > maxDriverNumberedParams {
				return "", nil, 0, fmt.Errorf(
					"vibedb: $%s exceeds maximum parameter number %d",
					digits, maxDriverNumberedParams,
				)
			}
			if out == nil {
				out = make([]byte, 0, len(src))
			}
			out = append(out, src[copied:start]...)
			out = append(out, '?')
			for range i - start - 1 {
				out = append(out, ' ')
			}
			copied = i
			order = append(order, n)
			if n > highest {
				highest = n
			}
		default:
			i++
		}
	}
	if order == nil {
		return src, nil, 0, nil
	}
	if sawQuestion {
		return "", nil, 0, errDriverMixedPlaceholders
	}
	if dense {
		var seenBuf [64]bool
		var seen []bool
		if highest <= len(seenBuf) {
			seen = seenBuf[:highest]
		} else {
			seen = make([]bool, highest)
		}
		for _, n := range order {
			seen[n-1] = true
		}
		for i, present := range seen {
			if !present {
				return "", nil, 0, fmt.Errorf(
					"vibedb: numbered parameter $%d is missing (gaps in $1..$%d are not allowed)",
					i+1, highest,
				)
			}
		}
	}
	out = append(out, src[copied:]...)
	return string(out), order, highest, nil
}

func isNumberedParamIdentByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9') || b == '_' || b == '$'
}

func isNumberedParamTagStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func isNumberedParamTagPart(b byte) bool {
	return isNumberedParamTagStart(b) || (b >= '0' && b <= '9')
}

func skipNumberedParamSingleQuoted(src string, start int, escape bool) int {
	i := start + 1
	for i < len(src) {
		ch := src[i]
		if escape && ch == '\\' {
			i += 2
			if i > len(src) {
				return len(src)
			}
			continue
		}
		if ch == '\'' {
			if i+1 < len(src) && src[i+1] == '\'' {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return len(src)
}

func skipNumberedParamDoubleQuoted(src string, start int) int {
	i := start + 1
	for i < len(src) {
		if src[i] == '"' {
			if i+1 < len(src) && src[i+1] == '"' {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return len(src)
}

// skipNumberedParamDollarQuoted recognizes PostgreSQL dollar-quoted string
// literals ($$...$$ or $tag$...$tag$). A tag starts with an ASCII letter or
// underscore so $1 is never mistaken for a dollar-quote opener.
func skipNumberedParamDollarQuoted(src string, start int) (int, bool) {
	if start >= len(src) || src[start] != '$' {
		return start, false
	}
	i := start + 1
	if i < len(src) && src[i] == '$' {
		i++
	} else if i < len(src) && isNumberedParamTagStart(src[i]) {
		i++
		for i < len(src) && isNumberedParamTagPart(src[i]) {
			i++
		}
		if i >= len(src) || src[i] != '$' {
			return start, false
		}
		i++
	} else {
		return start, false
	}
	tag := src[start:i]
	if closeOff := strings.Index(src[i:], tag); closeOff >= 0 {
		return i + closeOff + len(tag), true
	}
	return len(src), true
}

func formatCanonicalTimestampUTC(ts time.Time) string {
	return sqlast.FormatCanonicalTimestamptzUTC(ts)
}

func normalizeDriverParamValue(v any) any {
	if ts, ok := v.(time.Time); ok {
		return formatCanonicalTimestampUTC(ts)
	}
	return v
}

func (s *stmt) buildInputParamMetadata() error {
	if s == nil || len(s.paramOrder) == 0 || s.paramInputs <= 0 {
		return nil
	}
	n := s.paramInputs
	kinds := make([]ParamKind, n)
	seenKind := make([]bool, n)
	for i := range kinds {
		kinds[i] = ParamScalar
	}
	for slot, paramNum := range s.paramOrder {
		if paramNum < 1 || paramNum > n {
			return fmt.Errorf("vibedb: parameter $%d exceeds input count %d", paramNum, n)
		}
		idx := paramNum - 1
		if slot < len(s.paramKinds) {
			kind := s.paramKinds[slot]
			if seenKind[idx] && kinds[idx] != kind {
				return fmt.Errorf(
					"vibedb: parameter $%d cannot be used as both a JSON document and a scalar",
					paramNum,
				)
			}
			kinds[idx] = kind
			seenKind[idx] = true
		}
	}
	s.inputParamKinds = kinds

	if s.paramTypes != nil {
		types := make([]ParamType, n)
		var typePositions []int
		var typeTargetDefaults []bool
		if s.paramTypePositions != nil {
			typePositions = make([]int, n)
		}
		if s.paramTypeTargetDefaults != nil {
			typeTargetDefaults = make([]bool, n)
		}
		for slot, paramNum := range s.paramOrder {
			if slot >= len(s.paramTypes) {
				continue
			}
			inferred := s.paramTypes[slot]
			if inferred == ParamTypeUnspecified {
				continue
			}
			idx := paramNum - 1
			slotTargetDefault := slot < len(s.paramTypeTargetDefaults) && s.paramTypeTargetDefaults[slot]
			existing := types[idx]
			existingTargetDefault := typeTargetDefaults != nil && typeTargetDefaults[idx]
			switch {
			case existing == ParamTypeUnspecified:
				types[idx] = inferred
				if typeTargetDefaults != nil {
					typeTargetDefaults[idx] = slotTargetDefault
				}
			case existing == inferred:
				if typeTargetDefaults != nil && !slotTargetDefault {
					typeTargetDefaults[idx] = false
				}
			case existingTargetDefault && !slotTargetDefault:
				types[idx] = inferred
				typeTargetDefaults[idx] = false
			case !existingTargetDefault && slotTargetDefault:
				// Concrete inferred type dominates target-list default.
			default:
				return fmt.Errorf(
					"vibedb: parameter $%d cannot be both %s and %s",
					paramNum, existing, inferred,
				)
			}
			if typePositions != nil && slot < len(s.paramTypePositions) && s.paramTypePositions[slot] != 0 {
				encoded := s.paramTypePositions[slot]
				if typePositions[idx] == 0 || encoded < typePositions[idx] {
					typePositions[idx] = encoded
				}
			}
		}
		s.inputParamTypes = types
		s.inputParamTypePositions = typePositions
		s.inputParamTypeTargetDefaults = typeTargetDefaults
	}

	if s.paramPositions != nil {
		positions := make([]int, n)
		for slot, paramNum := range s.paramOrder {
			if slot < len(s.paramPositions) && s.paramPositions[slot] != 0 {
				idx := paramNum - 1
				encoded := s.paramPositions[slot]
				if positions[idx] == 0 || encoded < positions[idx] {
					positions[idx] = encoded
				}
			}
		}
		s.inputParamPositions = positions
	}
	return nil
}

func (c *conn) bindNamedValues(args []sqldriver.NamedValue, order []int, expectedInputs int) ([]any, error) {
	if len(args) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(args))
	}
	if len(order) == 0 {
		return c.values(args)
	}
	for i, arg := range args {
		if arg.Name != "" {
			return nil, errors.New("vibedb: named parameters are not supported; use '?' or '$n'")
		}
		if arg.Ordinal != i+1 {
			return nil, errors.New(
				"vibedb: argument ordinals must be contiguous and ordered from one",
			)
		}
	}
	if cap(c.args) < len(order) {
		c.args = make([]any, len(order))
	} else if len(c.args) > len(order) {
		clear(c.args[len(order):])
	}
	c.args = c.args[:len(order)]
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(args) {
			clear(c.args)
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(args))
		}
		c.args[i] = normalizeDriverParamValue(args[paramNum-1].Value)
	}
	return c.args, nil
}

func (c *conn) bindPositionalValues(args []sqldriver.Value, order []int, expectedInputs int) ([]any, error) {
	if len(args) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(args))
	}
	if len(order) == 0 {
		return c.positionalValues(args), nil
	}
	if cap(c.args) < len(order) {
		c.args = make([]any, len(order))
	} else if len(c.args) > len(order) {
		clear(c.args[len(order):])
	}
	c.args = c.args[:len(order)]
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(args) {
			clear(c.args)
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(args))
		}
		c.args[i] = normalizeDriverParamValue(args[paramNum-1])
	}
	return c.args, nil
}

func expandNamedValuesForOrder(args []sqldriver.NamedValue, order []int, expectedInputs int) ([]sqldriver.NamedValue, error) {
	if len(args) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(args))
	}
	if len(order) == 0 {
		return args, nil
	}
	for i, arg := range args {
		if arg.Name != "" {
			return nil, errors.New("vibedb: named parameters are not supported; use '?' or '$n'")
		}
		if arg.Ordinal != i+1 {
			return nil, errors.New(
				"vibedb: argument ordinals must be contiguous and ordered from one",
			)
		}
	}
	expanded := make([]sqldriver.NamedValue, len(order))
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(args) {
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(args))
		}
		expanded[i] = sqldriver.NamedValue{
			Ordinal: i + 1,
			Value:   normalizeDriverParamValue(args[paramNum-1].Value),
		}
	}
	return expanded, nil
}
