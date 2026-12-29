package sql

import "math/bits"

// maxJSONDepth bounds '@>' and bare JSON document needle nesting.
const maxJSONDepth = 1000

func (p *Parser) advanceCancelCheck(i, nextCheck int) (int, error) {
	if p.cancel != nil && i >= nextCheck {
		if err := p.checkCancellation(); err != nil {
			return 0, err
		}
		return i + parserCancelByteInterval, nil
	}
	return nextCheck, nil
}

func (p *Parser) scanJSONValue(from int) (string, int, int, error) {
	return p.scanJSONValueMode(from, false, "expected a JSON document after '@>'")
}

func (p *Parser) scanJSONDocument(from int) (string, int, int, error) {
	return p.scanJSONValueMode(from, true, "expected a JSON document")
}

func (p *Parser) scanJSONValueMode(from int, containerOnly bool, emptyMsg string) (text string, start, end int, err error) {
	src := p.lx.src
	i := from
	nextCheck := i
	for i < len(src) && isJSONSpace(src[i]) {
		if nextCheck, err = p.advanceCancelCheck(i, nextCheck); err != nil {
			return "", i, 0, err
		}
		i++
	}
	if i >= len(src) {
		return "", i, 0, p.errAt(i, emptyMsg)
	}
	start = i
	switch src[i] {
	case '{', '[':
		end, err = p.scanJSONContainer(i)
	case '"':
		if containerOnly {
			return "", start, 0, p.errAt(start, "expected a JSON object or array")
		}
		end, err = p.scanJSONString(i)
	default:
		if containerOnly {
			return "", start, 0, p.errAt(start, "expected a JSON object or array")
		}
		end, err = p.scanJSONScalar(i)
		if err == nil && end == start {
			err = p.errAt(start, emptyMsg)
		}
	}
	if err != nil {
		return "", start, 0, err
	}
	return src[start:end], start, end, nil
}

// scanJSONContainer returns the offset just past a balanced object or array,
// honoring strings so a brace inside one does not disturb the balance.
func (p *Parser) scanJSONContainer(i int) (int, error) {
	src := p.lx.src
	start := i
	depth := 0
	nextCheck := i
	var err error
	for i < len(src) {
		if nextCheck, err = p.advanceCancelCheck(i, nextCheck); err != nil {
			return 0, err
		}
		switch src[i] {
		case '{', '[':
			depth++
			i++
			if depth > maxJSONDepth {
				return 0, p.errAt(i, "JSON document after '@>' nests too deeply")
			}
		case '}', ']':
			depth--
			i++
			if depth == 0 {
				return i, nil
			}
		case '"':
			end, err := p.scanJSONString(i)
			if err != nil {
				return 0, err
			}
			i = end
		default:
			i++
		}
	}
	return 0, p.errAt(start, "unterminated JSON document after '@>'")
}

// scanJSONString returns the offset just past a JSON string, honoring backslash
// escapes so an escaped quote does not close it early.
func (p *Parser) scanJSONString(i int) (int, error) {
	const (
		lo     = 0x0101010101010101
		hi     = 0x8080808080808080
		mask7F = 0x7f7f7f7f7f7f7f7f
	)
	src := p.lx.src
	n := len(src)
	start := i
	i++ // opening quote
	nextCheck := i
	var err error
	for n-i >= 8 {
		if nextCheck, err = p.advanceCancelCheck(i, nextCheck); err != nil {
			return 0, err
		}
		b := src[i : i+8]
		w := uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
			uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
		xq := w ^ ('"' * lo)
		xb := w ^ ('\\' * lo)
		hit := (^(((xq & mask7F) + mask7F) | xq) | ^(((xb & mask7F) + mask7F) | xb)) & hi
		if hit != 0 {
			i += bits.TrailingZeros64(hit) / 8
			if src[i] == '\\' {
				i += 2
				continue
			}
			return i + 1, nil
		}
		i += 8
	}
	for i < n {
		if nextCheck, err = p.advanceCancelCheck(i, nextCheck); err != nil {
			return 0, err
		}
		switch src[i] {
		case '\\':
			i += 2
		case '"':
			return i + 1, nil
		default:
			i++
		}
	}
	return 0, p.errAt(start, "unterminated JSON string after '@>'")
}

// scanJSONScalar returns the offset just past a JSON scalar run.
func (p *Parser) scanJSONScalar(i int) (int, error) {
	src := p.lx.src
	nextCheck := i
	var err error
	for i < len(src) {
		if nextCheck, err = p.advanceCancelCheck(i, nextCheck); err != nil {
			return 0, err
		}
		c := src[i]
		if isJSONSpace(c) || c == ',' || c == ')' || c == ']' || c == '}' {
			break
		}
		i++
	}
	return i, nil
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
