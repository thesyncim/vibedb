// Package pgdump implements a zero-allocation streaming PostgreSQL 16/17
// pg_dump SQL splitter, COPY ... FROM stdin TSV decoder, and high-throughput
// importer for both embedded VibeDB (*sql.DB) and live pgwire TCP servers.
package pgdump

import (
	"bytes"
	"errors"
	"fmt"
)

// CopyField represents one decoded field from a PostgreSQL COPY text row.
// When IsNull is false, Data slices either directly into the input line (when
// no backslash escapes were present) or into CopyRowScratch.Arena.
type CopyField struct {
	Data   []byte
	IsNull bool
}

// CopyRowScratch holds caller-owned reusable storage for zero-allocation
// DecodeCopyRow calls.
type CopyRowScratch struct {
	Fields []CopyField
	Arena  []byte
}

// Reset clears the decoded field list and scratch arena while retaining their
// backing capacities for reuse.
func (s *CopyRowScratch) Reset() {
	s.Fields = s.Fields[:0]
	s.Arena = s.Arena[:0]
}

// IsCopyTerminator reports whether line is the PostgreSQL COPY FROM stdin
// end-of-data marker `\.` (with optional trailing `\n` or `\r\n`).
func IsCopyTerminator(line []byte) bool {
	if len(line) > 0 && line[len(line)-1] == '\n' {
		line = line[:len(line)-1]
	}
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return len(line) == 2 && line[0] == '\\' && line[1] == '.'
}

// DecodeCopyRow decodes one PostgreSQL COPY TEXT-format (tab-separated) row
// into dst with zero heap allocations once dst's backing slices are warm.
//
// Standard PostgreSQL text-format escape rules apply:
//   - exact `\N` decodes as SQL NULL (IsNull = true)
//   - `\b`, `\f`, `\n`, `\r`, `\t`, `\v`, `\\` decode to their control/literal bytes
//   - `\0`..`\7` (1 to 3 octal digits) and `\xHH` (1 to 2 hex digits) decode to raw bytes
//   - any other `\c` decodes to `c`
func DecodeCopyRow(line []byte, dst *CopyRowScratch) error {
	if dst == nil {
		return errors.New("pgdump: nil CopyRowScratch")
	}
	if len(line) > 0 && line[len(line)-1] == '\n' {
		line = line[:len(line)-1]
	}
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}

	// Unescaping never expands a field beyond its raw byte length. Pre-sizing
	// Arena to len(line) once prevents any mid-row reallocation that would
	// invalidate earlier escaped field slices in the same row, while remaining
	// 0 B/op, 0 allocs/op on all subsequent rows of equal or smaller width.
	if cap(dst.Arena) < len(line) {
		dst.Arena = make([]byte, 0, len(line))
	}
	dst.Fields = dst.Fields[:0]
	dst.Arena = dst.Arena[:0]

	n := len(line)
	start := 0
	for {
		rel, isSlash := findTabOrSlash(line[start:])
		var end int
		hasSlash := false
		if rel < 0 {
			end = n
		} else if !isSlash {
			end = start + rel
		} else {
			hasSlash = true
			if nextTab := bytes.IndexByte(line[start+rel+1:], '\t'); nextTab < 0 {
				end = n
			} else {
				end = start + rel + 1 + nextTab
			}
		}
		raw := line[start:end]
		if !hasSlash {
			dst.Fields = append(dst.Fields, CopyField{Data: raw})
		} else if len(raw) == 2 && raw[0] == '\\' && raw[1] == 'N' {
			dst.Fields = append(dst.Fields, CopyField{IsNull: true})
		} else {
			aStart := len(dst.Arena)
			for i := 0; i < len(raw); i++ {
				if raw[i] != '\\' {
					next := bytes.IndexByte(raw[i:], '\\')
					if next < 0 {
						dst.Arena = append(dst.Arena, raw[i:]...)
						break
					}
					dst.Arena = append(dst.Arena, raw[i:i+next]...)
					i += next
				}
				if i+1 >= len(raw) {
					return errors.New("pgdump: trailing backslash in COPY text field")
				}
				i++
				esc := raw[i]
				switch esc {
				case 'b':
					dst.Arena = append(dst.Arena, '\b')
				case 'f':
					dst.Arena = append(dst.Arena, '\f')
				case 'n':
					dst.Arena = append(dst.Arena, '\n')
				case 'r':
					dst.Arena = append(dst.Arena, '\r')
				case 't':
					dst.Arena = append(dst.Arena, '\t')
				case 'v':
					dst.Arena = append(dst.Arena, '\v')
				case '\\':
					dst.Arena = append(dst.Arena, '\\')
				case '0', '1', '2', '3', '4', '5', '6', '7':
					v := int(esc - '0')
					for k := 0; k < 2 && i+1 < len(raw); k++ {
						d := raw[i+1]
						if d < '0' || d > '7' {
							break
						}
						v = v*8 + int(d-'0')
						i++
					}
					dst.Arena = append(dst.Arena, byte(v&0xff))
				case 'x':
					if i+1 < len(raw) {
						if h1, ok := fromHexDigit(raw[i+1]); ok {
							i++
							v := h1
							if i+1 < len(raw) {
								if h2, ok := fromHexDigit(raw[i+1]); ok {
									i++
									v = v*16 + h2
								}
							}
							dst.Arena = append(dst.Arena, byte(v))
							continue
						}
					}
					dst.Arena = append(dst.Arena, 'x')
				default:
					dst.Arena = append(dst.Arena, esc)
				}
			}
			dst.Fields = append(dst.Fields, CopyField{Data: dst.Arena[aStart:]})
		}
		if end == n {
			break
		}
		start = end + 1
	}
	return nil
}

func fromHexDigit(b byte) (int, bool) {
	switch {
	case b >= '0' && b <= '9':
		return int(b - '0'), true
	case b >= 'a' && b <= 'f':
		return int(b-'a') + 10, true
	case b >= 'A' && b <= 'F':
		return int(b-'A') + 10, true
	default:
		return 0, false
	}
}

// AppendPGArrayToJSON converts a PostgreSQL text array literal (`{}`,
// `{a,b}`, `{"direito civil","art. 1.º, \"caput\""}`, `{NULL,a}`, `{{a,b}}`)
// into a canonical JSON array appended to dst with zero allocations when dst
// has sufficient capacity.
func AppendPGArrayToJSON(dst, src []byte) ([]byte, error) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return dst, fmt.Errorf("pgdump: invalid PostgreSQL array literal %q", src)
	}
	start := len(dst)
	dst = append(dst, '[')
	inner := src[1 : len(src)-1]
	allSpace := true
	for _, b := range inner {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			allSpace = false
			break
		}
	}
	if allSpace {
		return append(dst, ']'), nil
	}
	first := true
	for i := 0; i < len(inner); {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
			i++
		}
		if i >= len(inner) {
			return dst[:start], fmt.Errorf("pgdump: trailing comma in PostgreSQL array literal")
		}
		if inner[i] == '{' {
			depth := 0
			inQuote := false
			subStart := i
			for i < len(inner) {
				c := inner[i]
				if inQuote {
					if c == '\\' && i+1 < len(inner) {
						i += 2
						continue
					}
					if c == '"' {
						inQuote = false
					}
					i++
					continue
				}
				if c == '"' {
					inQuote = true
				} else if c == '{' {
					depth++
				} else if c == '}' {
					depth--
					if depth == 0 {
						i++
						break
					}
				}
				i++
			}
			if depth != 0 {
				return dst[:start], fmt.Errorf("pgdump: unterminated nested array literal")
			}
			var err error
			dst, err = AppendPGArrayToJSON(dst, inner[subStart:i])
			if err != nil {
				return dst[:start], err
			}
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], fmt.Errorf("pgdump: expected ',' after nested array element")
				}
				i++
				if i == len(inner) {
					return dst[:start], fmt.Errorf("pgdump: trailing comma in PostgreSQL array literal")
				}
			}
			continue
		}
		if inner[i] == '"' {
			i++
			dst = append(dst, '"')
			closed := false
			for i < len(inner) {
				if run := findJSONEscape(inner[i:]); run < 0 {
					return dst[:start], fmt.Errorf("pgdump: unterminated quoted element in PostgreSQL array literal")
				} else if run > 0 {
					dst = append(dst, inner[i:i+run]...)
					i += run
				}
				c := inner[i]
				if c == '\\' && i+1 < len(inner) {
					i++
					dst = appendJSONEscapedByte(dst, inner[i])
					i++
					continue
				}
				if c == '"' {
					if i+1 < len(inner) && inner[i+1] == '"' {
						dst = appendJSONEscapedByte(dst, '"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				dst = appendJSONEscapedByte(dst, c)
				i++
			}
			if !closed {
				return dst[:start], fmt.Errorf("pgdump: unterminated quoted element in PostgreSQL array literal")
			}
			dst = append(dst, '"')
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], fmt.Errorf("pgdump: expected ',' after quoted array element")
				}
				i++
				if i == len(inner) {
					return dst[:start], fmt.Errorf("pgdump: trailing comma in PostgreSQL array literal")
				}
			}
			continue
		}
		elemStart := i
		for i < len(inner) && inner[i] != ',' {
			if inner[i] == '\\' && i+1 < len(inner) {
				i += 2
				continue
			}
			i++
		}
		rawElem := inner[elemStart:i]
		for len(rawElem) > 0 && (rawElem[0] == ' ' || rawElem[0] == '\t' || rawElem[0] == '\r' || rawElem[0] == '\n') {
			rawElem = rawElem[1:]
		}
		for len(rawElem) > 0 && (rawElem[len(rawElem)-1] == ' ' || rawElem[len(rawElem)-1] == '\t' || rawElem[len(rawElem)-1] == '\r' || rawElem[len(rawElem)-1] == '\n') {
			rawElem = rawElem[:len(rawElem)-1]
		}
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return dst[:start], fmt.Errorf("pgdump: trailing comma in PostgreSQL array literal")
			}
		}
		if len(rawElem) == 0 {
			return dst[:start], fmt.Errorf("pgdump: empty unquoted element in PostgreSQL array literal")
		}
		if len(rawElem) == 4 &&
			(rawElem[0]|0x20) == 'n' && (rawElem[1]|0x20) == 'u' &&
			(rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 'l' {
			dst = append(dst, "null"...)
			continue
		}
		dst = append(dst, '"')
		for j := 0; j < len(rawElem); j++ {
			if rawElem[j] != '\\' {
				if run := findJSONEscape(rawElem[j:]); run < 0 {
					dst = append(dst, rawElem[j:]...)
					break
				} else if run > 0 {
					dst = append(dst, rawElem[j:j+run]...)
					j += run
				}
			}
			if rawElem[j] == '\\' && j+1 < len(rawElem) {
				j++
			}
			dst = appendJSONEscapedByte(dst, rawElem[j])
		}
		dst = append(dst, '"')
	}
	return append(dst, ']'), nil
}

func appendJSONEscapedByte(dst []byte, c byte) []byte {
	switch c {
	case '"':
		return append(dst, '\\', '"')
	case '\\':
		return append(dst, '\\', '\\')
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		if c < 0x20 {
			const hex = "0123456789abcdef"
			return append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0x0f])
		}
		return append(dst, c)
	}
}
