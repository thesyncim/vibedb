package pgfts

import (
	"fmt"
	"strconv"
)

// --- PostgreSQL Text Input / Output (ParseTSVectorInto, FormatTSVectorAppend) ---

// ParseTSVectorInto parses a PostgreSQL tsvector literal (such as
// "'cat':1A,3B 'fat':2" or "a:1 b:2") into dst. Warm calls reusing dst
// execute with 0 B/op, 0 allocs/op.
func ParseTSVectorInto(dst *TSVector, pgText string) error {
	if dst == nil {
		return fmt.Errorf("pgfts: nil destination TSVector")
	}
	dst.resetInput()
	if err := dst.parseLiteral(pgText); err != nil {
		return err
	}
	dst.finalize()
	return nil
}

func (v *TSVector) parseLiteral(pgText string) error {
	i, n := 0, len(pgText)
	for i < n {
		for i < n && isASCIIWS(pgText[i]) {
			i++
		}
		if i >= n {
			break
		}

		lexOff := uint32(len(v.rawArena))
		if pgText[i] == '\'' {
			i++ // opening quote
			closed := false
			for i < n {
				c := pgText[i]
				if c == '\'' {
					if i+1 < n && pgText[i+1] == '\'' {
						v.rawArena = append(v.rawArena, '\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				if c == '\\' {
					if i+1 >= n {
						return fmt.Errorf("pgfts: trailing backslash in tsvector at byte %d", i)
					}
					v.rawArena = append(v.rawArena, pgText[i+1])
					i += 2
					continue
				}
				v.rawArena = append(v.rawArena, c)
				i++
			}
			if !closed {
				return fmt.Errorf("pgfts: unclosed quote in tsvector")
			}
			if uint32(len(v.rawArena)) == lexOff {
				return fmt.Errorf("pgfts: empty lexeme in tsvector")
			}
		} else {
			for i < n && !isASCIIWS(pgText[i]) && pgText[i] != ':' {
				c := pgText[i]
				if c == '\'' {
					return fmt.Errorf("pgfts: unexpected quote in tsvector at byte %d", i)
				}
				if c == '\\' {
					if i+1 >= n {
						return fmt.Errorf("pgfts: trailing backslash in tsvector at byte %d", i)
					}
					v.rawArena = append(v.rawArena, pgText[i+1])
					i += 2
					continue
				}
				v.rawArena = append(v.rawArena, c)
				i++
			}
			if uint32(len(v.rawArena)) == lexOff {
				return fmt.Errorf("pgfts: syntax error in tsvector at byte %d", i)
			}
		}
		lexLen := uint32(len(v.rawArena)) - lexOff

		if i < n && pgText[i] == ':' {
			i++ // ':'
			posCount := 0
			for {
				if i >= n || pgText[i] < '0' || pgText[i] > '9' {
					return fmt.Errorf("pgfts: expected integer position in tsvector at byte %d", i)
				}
				var val uint32
				for i < n && pgText[i] >= '0' && pgText[i] <= '9' {
					if val <= uint32(MaxPosition) {
						val = val*10 + uint32(pgText[i]-'0')
					}
					i++
				}
				if val == 0 {
					return fmt.Errorf("pgfts: position 0 is invalid in tsvector")
				}
				if val > uint32(MaxPosition) {
					val = uint32(MaxPosition)
				}
				w := WeightD
				if i < n && !isASCIIWS(pgText[i]) && pgText[i] != ',' {
					var err error
					w, err = ParseWeight(pgText[i])
					if err != nil {
						return fmt.Errorf("pgfts: invalid weight in tsvector at byte %d: %w", i, err)
					}
					i++
				}
				v.rawToks = append(v.rawToks, rawLexPos{
					off:    lexOff,
					length: lexLen,
					pos:    MakePosEntry(uint16(val), w),
				})
				posCount++
				if i < n && pgText[i] == ',' {
					i++
					continue
				}
				if i < n && !isASCIIWS(pgText[i]) {
					return fmt.Errorf("pgfts: unexpected byte %q in tsvector position list at byte %d", pgText[i], i)
				}
				break
			}
			if posCount == 0 {
				return fmt.Errorf("pgfts: empty position list in tsvector")
			}
		} else {
			v.rawToks = append(v.rawToks, rawLexPos{
				off:    lexOff,
				length: lexLen,
				pos:    0,
			})
		}
	}

	return nil
}

// FormatTSVectorAppend appends the canonical PostgreSQL text representation of v
// (e.g. "'cat':1A,3B 'fat':2") to dst and returns the extended slice.
// Warm calls with sufficient dst capacity execute with 0 B/op, 0 allocs/op.
func FormatTSVectorAppend(dst []byte, v *TSVector) []byte {
	if v == nil || len(v.Entries) == 0 {
		return dst
	}
	for i, e := range v.Entries {
		if i > 0 {
			dst = append(dst, ' ')
		}
		dst = appendPGQuotedLexeme(dst, v.Arena[e.ArenaOff:e.ArenaOff+e.ArenaLen])
		if e.PosLen > 0 {
			dst = append(dst, ':')
			positions := v.Positions[e.PosOff : e.PosOff+e.PosLen]
			for j, p := range positions {
				if j > 0 {
					dst = append(dst, ',')
				}
				dst = strconv.AppendUint(dst, uint64(p.Pos()), 10)
				if w := p.Weight(); w != WeightD {
					dst = append(dst, w.Byte())
				}
			}
		}
	}
	return dst
}

// String returns the canonical PostgreSQL text representation of v.
func (v *TSVector) String() string {
	if v == nil || len(v.Entries) == 0 {
		return ""
	}
	buf := make([]byte, 0, len(v.Arena)+len(v.Entries)*4+len(v.Positions)*4)
	return string(FormatTSVectorAppend(buf, v))
}

func appendPGQuotedLexeme(dst, lex []byte) []byte {
	dst = append(dst, '\'')
	for _, b := range lex {
		switch b {
		case '\'':
			dst = append(dst, '\'', '\'')
		case '\\':
			dst = append(dst, '\\', '\\')
		default:
			dst = append(dst, b)
		}
	}
	return append(dst, '\'')
}
