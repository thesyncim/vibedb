package tableaccess

import "bytes"

// topField finds the last top-level member of doc named name and returns
// its value bytes. Stored documents were validated when written, so it
// scans structure without validating it again: one pass over the bytes,
// skipping string contents with IndexByte and containers by depth. It
// reports ok=false when doc is not an object it can scan this way (a key
// written with escapes, or malformed bytes); the caller then uses the
// validating path.
func topField(doc []byte, name string) (val []byte, found, ok bool) {
	if len(doc) == 0 {
		return nil, false, false
	}
	i := 0
	if doc[0] != '{' {
		i = skipWS(doc, 0)
		if i >= len(doc) || doc[i] != '{' {
			return nil, false, false
		}
	}
	i = skipWS(doc, i+1)
	if i < len(doc) && doc[i] == '}' {
		return nil, false, true
	}
	for i < len(doc) {
		if doc[i] != '"' {
			return nil, false, false
		}
		// Keys are short: a byte loop beats IndexByte's call and setup.
		j := i + 1
		for j < len(doc) && doc[j] != '"' && doc[j] != '\\' {
			j++
		}
		if j >= len(doc) || doc[j] != '"' {
			return nil, false, false // escaped or unterminated key
		}
		key := doc[i+1 : j]
		i = skipWS(doc, j+1)
		if i >= len(doc) || doc[i] != ':' {
			return nil, false, false
		}
		i = skipWS(doc, i+1)
		start := i
		i = skipValue(doc, i)
		if i < 0 {
			return nil, false, false
		}
		if string(key) == name {
			val, found = doc[start:i], true
		}
		i = skipWS(doc, i)
		if i >= len(doc) {
			return nil, false, false
		}
		if doc[i] == '}' {
			return val, found, true
		}
		if doc[i] != ',' {
			return nil, false, false
		}
		i = skipWS(doc, i+1)
	}
	return nil, false, false
}

const maxMultiProject = 16

// topFieldsInto finds the last top-level occurrence of every projected column
// in a single pass over doc. It reports ok=false when doc has an escaped key,
// is not an object, or is malformed; the caller then uses the validating path.
// Entries in ends remain 0 for absent columns (start/end are stored as pos+1,
// or ends[j] = valEnd and present bit in a uint16 mask).
func topFieldsInto(doc []byte, p *Pushdown, starts, ends *[maxMultiProject]int) (present uint16, ok bool) {
	i := 0
	if len(doc) == 0 {
		return 0, false
	}
	if doc[0] != '{' {
		i = skipWS(doc, 0)
		if i >= len(doc) || doc[i] != '{' {
			return 0, false
		}
	}
	i = skipWS(doc, i+1)
	if i < len(doc) && doc[i] == '}' {
		return 0, true
	}
	proj := p.project
	cols := p.columns
	for i < len(doc) {
		if doc[i] != '"' {
			return 0, false
		}
		j := i + 1
		for j < len(doc) && doc[j] != '"' && doc[j] != '\\' {
			j++
		}
		if j >= len(doc) || doc[j] != '"' {
			return 0, false
		}
		key := doc[i+1 : j]
		i = skipWS(doc, j+1)
		if i >= len(doc) || doc[i] != ':' {
			return 0, false
		}
		i = skipWS(doc, i+1)
		start := i
		i = skipValue(doc, i)
		if i < 0 {
			return 0, false
		}
		for k, c := range proj {
			if string(key) == cols[c].name {
				starts[k] = start
				ends[k] = i
				present |= 1 << uint(k)
			}
		}
		i = skipWS(doc, i)
		if i >= len(doc) {
			return 0, false
		}
		if doc[i] == '}' {
			return present, true
		}
		if doc[i] != ',' {
			return 0, false
		}
		i = skipWS(doc, i+1)
	}
	return 0, false
}

func skipWS(b []byte, i int) int {
	for i < len(b) && b[i] <= ' ' && (b[i] == ' ' || b[i] == '\n' || b[i] == '\t' || b[i] == '\r') {
		i++
	}
	return i
}

// skipString returns the index after the string whose opening quote is at i.
func skipString(b []byte, i int) int {
	i++
	// Short strings without escapes end in the first few bytes.
	for k := i; k < len(b) && k < i+16; k++ {
		switch b[k] {
		case '"':
			return k + 1
		case '\\':
			goto slow
		}
	}
slow:
	for {
		j := bytes.IndexByte(b[i:], '"')
		if j < 0 {
			return -1
		}
		i += j
		// An odd run of backslashes escapes the quote.
		k := i - 1
		for k >= 0 && b[k] == '\\' {
			k--
		}
		if (i-1-k)%2 == 0 {
			return i + 1
		}
		i++
	}
}

// skipValue returns the index after the value starting at i, or -1.
func skipValue(b []byte, i int) int {
	if i >= len(b) {
		return -1
	}
	switch b[i] {
	case '"':
		return skipString(b, i)
	case '{', '[':
		depth := 0
		for i < len(b) {
			switch b[i] {
			case '"':
				if i = skipString(b, i); i < 0 {
					return -1
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return -1
	default:
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\n', '\t', '\r':
				return i
			}
			i++
		}
		return i
	}
}
