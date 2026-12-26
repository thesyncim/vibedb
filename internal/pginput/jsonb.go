package pginput

import "strings"

// JSONBScalars checks the additional restrictions imposed by PostgreSQL
// jsonb on an already syntactically valid JSON document in a UTF-8 database.
// Inspect string escapes without unescaping keys or allocating a parse tree.
func JSONBScalars(s string, check func() error) (bool, error) {
	quoted := false
	for i, checkpoint := 0, 0; i < len(s); {
		if check != nil && i >= checkpoint {
			if err := check(); err != nil {
				return false, err
			}
			checkpoint = i + 4096
		}
		end := len(s)
		if check != nil && checkpoint < end {
			end = checkpoint
		}
		if quoted {
			rel := findQuoteOrSlash(s[i:end])
			if rel < 0 {
				i = end
				continue
			}
			i += rel
			c := s[i]
			i++
			if c == '"' {
				quoted = false
				continue
			}
			if i == len(s) {
				return false, nil
			}
			if s[i] != 'u' {
				i++
				continue
			}
			value := unicodeEscape(s[i:])
			if value <= 0 || value >= 0xdc00 && value <= 0xdfff {
				return false, nil
			}
			i += 5
			if value >= 0xd800 && value <= 0xdbff {
				if !strings.HasPrefix(s[i:], `\u`) {
					return false, nil
				}
				low := unicodeEscape(s[i+1:])
				if low < 0xdc00 || low > 0xdfff {
					return false, nil
				}
				i += 6
			}
			continue
		}
		rel := findJSONBOutsideSpecial(s[i:end])
		if rel < 0 {
			i = end
			continue
		}
		i += rel
		c := s[i]
		i++
		if c == '"' {
			quoted = true
			continue
		}
		start := i - 1
		if check == nil {
			for i < len(s) && (s[i]-'0' <= 9 || s[i] == '.' || s[i] == '-' || s[i] == '+' || s[i] == 'E' || s[i] == 'e') {
				i++
			}
		} else {
			for i < len(s) && (s[i]-'0' <= 9 || s[i] == '.' || s[i] == '-' || s[i] == '+' || s[i] == 'E' || s[i] == 'e') {
				if i%4096 == 0 {
					if err := check(); err != nil {
						return false, err
					}
				}
				i++
			}
		}
		if ok, err := numericJSON(s[start:i], check); !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

func unicodeEscape(s string) int {
	if len(s) < 5 {
		return -1
	}
	_ = s[4]
	d0, d1, d2, d3 := hexValue[s[1]]-1, hexValue[s[2]]-1, hexValue[s[3]]-1, hexValue[s[4]]-1
	if (d0 | d1 | d2 | d3) > 15 {
		return -1
	}
	return int(d0)<<12 | int(d1)<<8 | int(d2)<<4 | int(d3)
}
