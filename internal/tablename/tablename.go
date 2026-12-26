// Package tablename owns the reversible mapping between logical database
// table names and portable on-disk filenames.
package tablename

import (
	"strings"
	"unicode/utf8"
)

const hexDigits = "0123456789abcdef"

const (
	FilePrefix    = "c-"
	PrimarySuffix = ".vjc"
	JournalSuffix = ".rjournal"
	// MaxComponentBytes is the portable filename-component byte bound used by
	// both the catalog codec and the standalone-file preflight.
	MaxComponentBytes = 255
	// MaxNameBytes keeps the complete paired journal filename within the
	// portable 255-byte component bound:
	//
	//   len("c-") + 2*120 + len(".vjc") + len(".rjournal") == 255
	MaxNameBytes = 120
)

// Valid reports whether name has one canonical reversible file encoding.
// NUL is excluded so memory and durable catalogs share one logical namespace.
// Names are application strings rather than path fragments, so separators,
// reserved device spellings, trailing dots/spaces, and distinct Unicode forms
// are all legal and remain distinct after encoding.
func Valid(name string) bool {
	return name != "" && len(name) <= MaxNameBytes && utf8.ValidString(name) &&
		!strings.ContainsRune(name, 0)
}

// Encode returns name's portable primary filename.
func Encode(name string) (string, bool) {
	if !Valid(name) {
		return "", false
	}
	var buf [MaxComponentBytes]byte
	n := copy(buf[:], FilePrefix)
	for i := range len(name) {
		c := name[i]
		buf[n] = hexDigits[c>>4]
		buf[n+1] = hexDigits[c&0x0f]
		n += 2
	}
	n += copy(buf[n:], PrimarySuffix)
	return string(buf[:n]), true
}

func fromHexLower(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	default:
		return 0, false
	}
}

func fromHexAny(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func lowerASCII(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

func hasPrefixFold(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := range len(prefix) {
		if lowerASCII(s[i]) != prefix[i] {
			return false
		}
	}
	return true
}

func hasSuffixFold(s, suffix string) bool {
	if len(s) < len(suffix) {
		return false
	}
	off := len(s) - len(suffix)
	for i := range len(suffix) {
		if lowerASCII(s[off+i]) != suffix[i] {
			return false
		}
	}
	return true
}

// Decode reverses an Encode filename. It accepts only the canonical lowercase
// spelling. Directory catalogs must additionally reject [PrimaryCaseAlias]
// before ignoring unknown files: on a case-insensitive filesystem an alias can
// address the canonical path even though Decode correctly refuses its spelling.
func Decode(filename string) (string, bool) {
	if !strings.HasPrefix(filename, FilePrefix) ||
		!strings.HasSuffix(filename, PrimarySuffix) {
		return "", false
	}
	encoded := filename[len(FilePrefix) : len(filename)-len(PrimarySuffix)]
	if encoded == "" || len(encoded)&1 != 0 || len(encoded) > MaxNameBytes*2 {
		return "", false
	}
	var raw [MaxNameBytes]byte
	n := len(encoded) / 2
	for i := range n {
		hi, ok1 := fromHexLower(encoded[i*2])
		lo, ok2 := fromHexLower(encoded[i*2+1])
		if !ok1 || !ok2 {
			return "", false
		}
		raw[i] = hi<<4 | lo
	}
	if !utf8.Valid(raw[:n]) {
		return "", false
	}
	for _, b := range raw[:n] {
		if b == 0 {
			return "", false
		}
	}
	return string(raw[:n]), true
}

// DecodeJournal reverses the canonical journal filename paired with an
// encoded primary. It rejects arbitrary files that merely share the journal
// suffix, so startup cleanup never treats an unrelated sidecar as engine data.
func DecodeJournal(filename string) (string, bool) {
	if !strings.HasSuffix(filename, JournalSuffix) {
		return "", false
	}
	return Decode(filename[:len(filename)-len(JournalSuffix)])
}

func isCanonicalAlias(filename string) bool {
	if !hasPrefixFold(filename, FilePrefix) || !hasSuffixFold(filename, PrimarySuffix) {
		return false
	}
	if strings.HasPrefix(filename, FilePrefix) && strings.HasSuffix(filename, PrimarySuffix) {
		encoded := filename[len(FilePrefix) : len(filename)-len(PrimarySuffix)]
		hasUpper := false
		for i := range len(encoded) {
			if encoded[i] >= 'A' && encoded[i] <= 'F' {
				hasUpper = true
				break
			}
		}
		if !hasUpper {
			return false
		}
	}
	encoded := filename[len(FilePrefix) : len(filename)-len(PrimarySuffix)]
	if encoded == "" || len(encoded)&1 != 0 || len(encoded) > MaxNameBytes*2 {
		return false
	}
	var raw [MaxNameBytes]byte
	n := len(encoded) / 2
	for i := range n {
		hi, ok1 := fromHexAny(encoded[i*2])
		lo, ok2 := fromHexAny(encoded[i*2+1])
		if !ok1 || !ok2 {
			return false
		}
		b := hi<<4 | lo
		if b == 0 {
			return false
		}
		raw[i] = b
	}
	return utf8.Valid(raw[:n])
}

// PrimaryCaseAlias reports a non-canonical case spelling which folds to one
// valid encoded primary filename.
func PrimaryCaseAlias(filename string) bool {
	return isCanonicalAlias(filename)
}

// JournalCaseAlias is the journal counterpart to [PrimaryCaseAlias].
func JournalCaseAlias(filename string) bool {
	if !hasSuffixFold(filename, JournalSuffix) {
		return false
	}
	base := filename[:len(filename)-len(JournalSuffix)]
	if strings.HasSuffix(filename, JournalSuffix) {
		return isCanonicalAlias(base)
	}
	if _, ok := Decode(base); ok {
		return true
	}
	return isCanonicalAlias(base)
}
