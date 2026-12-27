package manifest

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/textscan"
)

// ParseManifestJSON strictly decodes a GenerationManifest from JSON, rejecting
// duplicate keys, case-variant schema keys, unknown fields, trailing data,
// invalid schema fields, or a mismatched ManifestSHA256 digest.
func ParseManifestJSON(data []byte) (*GenerationManifest, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty manifest json", ErrCorruptManifest)
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("%w: manifest json contains invalid UTF-8", ErrCorruptManifest)
	}
	if err := validateStrictManifestJSON(data); err != nil {
		return nil, err
	}

	var m GenerationManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: decode manifest json: %w", ErrCorruptManifest, err)
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	m.normalizeTables()
	return &m, nil
}

// Strict exact-case field allowlists for manifest JSON objects. Go's stdlib
// encoding/json matches struct fields case-insensitively and overwrites
// duplicate keys; this token pass enforces exact canonical keys and uniqueness
// using register bitmasks and zero map allocations.
type strictObjectKind uint8

const (
	strictObjArtifact strictObjectKind = iota
	strictObjDelta
	strictObjSidecar
	strictObjLexStats
	strictObjRollback
)

const (
	strictFieldScalar uint8 = iota + 1
	strictFieldArtifact
	strictFieldArtifactOpt
	strictFieldLexStats
	strictFieldDeltas
	strictFieldSidecars
	strictFieldFreshness
	strictFieldRollbackOpt
)

func validateStrictManifestJSON(data []byte) error {
	sc := jsonScanner{data: data}
	sc.skipWS()
	if !sc.consume('{') {
		return fmt.Errorf("%w: manifest json must be an object", ErrCorruptManifest)
	}
	var seen uint16
	var keyBuf [128]byte
	sc.skipWS()
	if sc.consume('}') {
		sc.skipWS()
		if sc.pos != len(sc.data) {
			return fmt.Errorf("%w: unexpected trailing data after manifest json", ErrCorruptManifest)
		}
		return nil
	}
	for {
		sc.skipWS()
		keyBytes, err := sc.scanString(keyBuf[:], "manifest field key")
		if err != nil {
			return err
		}
		kind, bit, allowed := topManifestFieldSpecBytes(keyBytes)
		if !allowed {
			return fmt.Errorf("%w: unknown or non-canonical manifest field %q", ErrCorruptManifest, keyBytes)
		}
		if seen&bit != 0 {
			return fmt.Errorf("%w: duplicate manifest field %q", ErrCorruptManifest, keyBytes)
		}
		seen |= bit
		sc.skipWS()
		if !sc.consume(':') {
			return fmt.Errorf("%w: expected ':' after manifest field %q", ErrCorruptManifest, keyBytes)
		}
		sc.skipWS()
		switch kind {
		case strictFieldScalar:
			if err := sc.scanScalar(keyBytes); err != nil {
				return err
			}
		case strictFieldArtifact:
			if err := sc.scanStrictObject(strictObjArtifact, false, keyBuf[:]); err != nil {
				return err
			}
		case strictFieldArtifactOpt:
			if err := sc.scanStrictObject(strictObjArtifact, true, keyBuf[:]); err != nil {
				return err
			}
		case strictFieldLexStats:
			if err := sc.scanStrictObject(strictObjLexStats, false, keyBuf[:]); err != nil {
				return err
			}
		case strictFieldDeltas:
			if err := sc.scanStrictObjectArray(strictObjDelta, keyBuf[:]); err != nil {
				return err
			}
		case strictFieldSidecars:
			if err := sc.scanStrictObjectArray(strictObjSidecar, keyBuf[:]); err != nil {
				return err
			}
		case strictFieldFreshness:
			if err := sc.scanStrictMapObject(keyBuf[:]); err != nil {
				return err
			}
		case strictFieldRollbackOpt:
			if err := sc.scanStrictObject(strictObjRollback, true, keyBuf[:]); err != nil {
				return err
			}
		}
		sc.skipWS()
		if sc.consume(',') {
			continue
		}
		if sc.consume('}') {
			break
		}
		return fmt.Errorf("%w: expected ',' or '}' in manifest object", ErrCorruptManifest)
	}
	sc.skipWS()
	if sc.pos != len(sc.data) {
		return fmt.Errorf("%w: unexpected trailing data after manifest json", ErrCorruptManifest)
	}
	return nil
}

func topManifestFieldSpecBytes(key []byte) (kind uint8, bit uint16, allowed bool) {
	switch len(key) {
	case 3:
		if key[0] == 'g' && key[1] == 'e' && key[2] == 'n' {
			return strictFieldScalar, 1 << 1, true
		}
	case 4:
		if key[0] == 'b' && key[1] == 'a' && key[2] == 's' && key[3] == 'e' {
			return strictFieldArtifact, 1 << 3, true
		}
	case 6:
		if string(key) == "deltas" {
			return strictFieldDeltas, 1 << 4, true
		}
	case 8:
		switch string(key) {
		case "sidecars":
			return strictFieldSidecars, 1 << 5, true
		case "lexstats":
			return strictFieldLexStats, 1 << 7, true
		case "rollback":
			return strictFieldRollbackOpt, 1 << 9, true
		}
	case 9:
		if string(key) == "freshness" {
			return strictFieldFreshness, 1 << 8, true
		}
	case 13:
		if string(key) == "shadow_bitmap" {
			return strictFieldArtifactOpt, 1 << 6, true
		}
	case 14:
		if string(key) == "schema_version" {
			return strictFieldScalar, 1 << 0, true
		}
	case 15:
		if string(key) == "manifest_sha256" {
			return strictFieldScalar, 1 << 10, true
		}
	case 17:
		if string(key) == "published_at_unix" {
			return strictFieldScalar, 1 << 2, true
		}
	}
	return 0, 0, false
}

func strictObjectFieldBitBytes(kind strictObjectKind, key []byte) (uint8, bool) {
	switch kind {
	case strictObjArtifact:
		switch string(key) {
		case "id":
			return 1 << 0, true
		case "path":
			return 1 << 1, true
		case "sha256":
			return 1 << 2, true
		case "size_bytes":
			return 1 << 3, true
		}
	case strictObjDelta:
		switch string(key) {
		case "id":
			return 1 << 0, true
		case "path":
			return 1 << 1, true
		case "sha256":
			return 1 << 2, true
		case "size_bytes":
			return 1 << 3, true
		case "source_tag":
			return 1 << 4, true
		case "seq_from":
			return 1 << 5, true
		case "seq_to":
			return 1 << 6, true
		}
	case strictObjSidecar:
		switch string(key) {
		case "name":
			return 1 << 0, true
		case "path":
			return 1 << 1, true
		case "sha256":
			return 1 << 2, true
		case "size_bytes":
			return 1 << 3, true
		case "schema_tag":
			return 1 << 4, true
		}
	case strictObjLexStats:
		switch string(key) {
		case "doc_count":
			return 1 << 0, true
		case "total_tokens":
			return 1 << 1, true
		case "avg_doc_len":
			return 1 << 2, true
		case "vocab_size":
			return 1 << 3, true
		}
	case strictObjRollback:
		switch string(key) {
		case "rollback_of":
			return 1 << 0, true
		case "target_manifest_sha256":
			return 1 << 1, true
		}
	}
	return 0, false
}

type jsonScanner struct {
	data []byte
	pos  int
}

func (s *jsonScanner) skipWS() {
	d := s.data
	i := s.pos
	for i < len(d) {
		c := d[i]
		if c != ' ' && c != '\n' && c != '\r' && c != '\t' {
			break
		}
		i++
	}
	s.pos = i
}

func (s *jsonScanner) consume(b byte) bool {
	if s.pos < len(s.data) && s.data[s.pos] == b {
		s.pos++
		return true
	}
	return false
}

func (s *jsonScanner) consumeLiteral(lit string) bool {
	if s.pos+len(lit) > len(s.data) {
		return false
	}
	for i := 0; i < len(lit); i++ {
		if s.data[s.pos+i] != lit[i] {
			return false
		}
	}
	s.pos += len(lit)
	return true
}

func (s *jsonScanner) scanString(scratch []byte, field string) ([]byte, error) {
	if !s.consume('"') {
		return nil, fmt.Errorf("%w: expected string for %s", ErrCorruptManifest, field)
	}
	start := s.pos
	d := s.data
	hasEscape := false
	for s.pos < len(d) {
		run := textscan.FindJSONEscape(d[s.pos:])
		if run < 0 {
			s.pos = len(d)
			break
		}
		s.pos += run
		c := d[s.pos]
		if c == '"' {
			raw := d[start:s.pos]
			s.pos++
			if !hasEscape {
				return raw, nil
			}
			// Unescape into scratch (falling back to heap only for unusually long escaped strings).
			return unescapeJSONString(raw, scratch)
		}
		if c < 0x20 {
			return nil, fmt.Errorf("%w: unescaped control character in %s", ErrCorruptManifest, field)
		}
		// The remaining case from FindJSONEscape is a backslash.
		hasEscape = true
		s.pos++
		if s.pos >= len(d) {
			return nil, fmt.Errorf("%w: truncated escape in %s", ErrCorruptManifest, field)
		}
		esc := d[s.pos]
		switch esc {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			s.pos++
		case 'u':
			if s.pos+5 > len(d) {
				return nil, fmt.Errorf("%w: truncated unicode escape in %s", ErrCorruptManifest, field)
			}
			if textscan.Hex4(d[s.pos+1], d[s.pos+2], d[s.pos+3], d[s.pos+4]) < 0 {
				return nil, fmt.Errorf("%w: invalid unicode escape in %s", ErrCorruptManifest, field)
			}
			s.pos += 5
		default:
			return nil, fmt.Errorf("%w: invalid escape character in %s", ErrCorruptManifest, field)
		}
	}
	return nil, fmt.Errorf("%w: unterminated string in %s", ErrCorruptManifest, field)
}

func unescapeJSONString(raw, scratch []byte) ([]byte, error) {
	out := scratch[:0]
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c != '\\' {
			out = append(out, c)
			continue
		}
		i++
		switch raw[i] {
		case '"', '\\', '/':
			out = append(out, raw[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			r := textscan.Hex4(raw[i+1], raw[i+2], raw[i+3], raw[i+4])
			if r < 0 {
				return nil, fmt.Errorf("%w: invalid unicode escape", ErrCorruptManifest)
			}
			i += 4
			if r >= 0xD800 && r <= 0xDBFF && i+6 < len(raw) && raw[i+1] == '\\' && raw[i+2] == 'u' {
				r2 := textscan.Hex4(raw[i+3], raw[i+4], raw[i+5], raw[i+6])
				if r2 >= 0xDC00 && r2 <= 0xDFFF {
					r = 0x10000 + ((r-0xD800)<<10 | (r2 - 0xDC00))
					i += 6
				} else {
					r = utf8.RuneError
				}
			} else if r >= 0xD800 && r <= 0xDFFF {
				r = utf8.RuneError
			}
			out = utf8.AppendRune(out, rune(r))
		}
	}
	return out, nil
}

func (s *jsonScanner) scanNumber(field []byte) error {
	d := s.data
	if s.pos < len(d) && d[s.pos] == '-' {
		s.pos++
	}
	if s.pos >= len(d) {
		return fmt.Errorf("%w: invalid number in %s", ErrCorruptManifest, field)
	}
	if d[s.pos] == '0' {
		s.pos++
	} else if d[s.pos] >= '1' && d[s.pos] <= '9' {
		for s.pos < len(d) && d[s.pos] >= '0' && d[s.pos] <= '9' {
			s.pos++
		}
	} else {
		return fmt.Errorf("%w: invalid number in %s", ErrCorruptManifest, field)
	}
	if s.pos < len(d) && d[s.pos] == '.' {
		s.pos++
		if s.pos >= len(d) || d[s.pos] < '0' || d[s.pos] > '9' {
			return fmt.Errorf("%w: invalid fraction in %s", ErrCorruptManifest, field)
		}
		for s.pos < len(d) && d[s.pos] >= '0' && d[s.pos] <= '9' {
			s.pos++
		}
	}
	if s.pos < len(d) && (d[s.pos] == 'e' || d[s.pos] == 'E') {
		s.pos++
		if s.pos < len(d) && (d[s.pos] == '+' || d[s.pos] == '-') {
			s.pos++
		}
		if s.pos >= len(d) || d[s.pos] < '0' || d[s.pos] > '9' {
			return fmt.Errorf("%w: invalid exponent in %s", ErrCorruptManifest, field)
		}
		for s.pos < len(d) && d[s.pos] >= '0' && d[s.pos] <= '9' {
			s.pos++
		}
	}
	return nil
}

func (s *jsonScanner) scanScalar(field []byte) error {
	if s.pos >= len(s.data) {
		return fmt.Errorf("%w: unexpected EOF reading %s", ErrCorruptManifest, field)
	}
	switch s.data[s.pos] {
	case '"':
		var buf [64]byte
		if _, err := s.scanString(buf[:], "scalar value"); err != nil {
			return fmt.Errorf("%w (field %s)", err, field)
		}
		return nil
	case 't':
		if !s.consumeLiteral("true") {
			return fmt.Errorf("%w: invalid literal in %s", ErrCorruptManifest, field)
		}
		return nil
	case 'f':
		if !s.consumeLiteral("false") {
			return fmt.Errorf("%w: invalid literal in %s", ErrCorruptManifest, field)
		}
		return nil
	case 'n':
		if !s.consumeLiteral("null") {
			return fmt.Errorf("%w: invalid literal in %s", ErrCorruptManifest, field)
		}
		return nil
	case '{', '[':
		return fmt.Errorf("%w: unexpected container for scalar field %q", ErrCorruptManifest, field)
	default:
		return s.scanNumber(field)
	}
}

func (s *jsonScanner) scanStrictObject(kind strictObjectKind, allowNull bool, keyBuf []byte) error {
	if allowNull && s.consumeLiteral("null") {
		return nil
	}
	if !s.consume('{') {
		return fmt.Errorf("%w: expected object", ErrCorruptManifest)
	}
	var seen uint8
	s.skipWS()
	if s.consume('}') {
		return nil
	}
	for {
		s.skipWS()
		keyBytes, err := s.scanString(keyBuf, "object key")
		if err != nil {
			return err
		}
		bit, allowed := strictObjectFieldBitBytes(kind, keyBytes)
		if !allowed {
			return fmt.Errorf("%w: unknown or non-canonical field %q", ErrCorruptManifest, keyBytes)
		}
		if seen&bit != 0 {
			return fmt.Errorf("%w: duplicate field %q", ErrCorruptManifest, keyBytes)
		}
		seen |= bit
		s.skipWS()
		if !s.consume(':') {
			return fmt.Errorf("%w: expected ':' after field %q", ErrCorruptManifest, keyBytes)
		}
		s.skipWS()
		if err := s.scanScalar(keyBytes); err != nil {
			return err
		}
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume('}') {
			return nil
		}
		return fmt.Errorf("%w: expected ',' or '}' in object", ErrCorruptManifest)
	}
}

func (s *jsonScanner) scanStrictObjectArray(kind strictObjectKind, keyBuf []byte) error {
	if s.consumeLiteral("null") {
		return nil
	}
	if !s.consume('[') {
		return fmt.Errorf("%w: expected array", ErrCorruptManifest)
	}
	s.skipWS()
	if s.consume(']') {
		return nil
	}
	for {
		s.skipWS()
		if err := s.scanStrictObject(kind, false, keyBuf); err != nil {
			return err
		}
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume(']') {
			return nil
		}
		return fmt.Errorf("%w: expected ',' or ']' in array", ErrCorruptManifest)
	}
}

func (s *jsonScanner) scanStrictMapObject(keyBuf []byte) error {
	if s.consumeLiteral("null") {
		return nil
	}
	if !s.consume('{') {
		return fmt.Errorf("%w: expected map object", ErrCorruptManifest)
	}
	s.skipWS()
	if s.consume('}') {
		return nil
	}
	var seen bytemap.Set
	for {
		s.skipWS()
		keyBytes, err := s.scanString(keyBuf, "map key")
		if err != nil {
			return err
		}
		if !seen.Add(keyBytes) {
			return fmt.Errorf("%w: duplicate key %q in map object", ErrCorruptManifest, keyBytes)
		}
		s.skipWS()
		if !s.consume(':') {
			return fmt.Errorf("%w: expected ':' after map key %q", ErrCorruptManifest, keyBytes)
		}
		s.skipWS()
		if err := s.scanScalar(keyBytes); err != nil {
			return err
		}
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume('}') {
			return nil
		}
		return fmt.Errorf("%w: expected ',' or '}' in map object", ErrCorruptManifest)
	}
}
