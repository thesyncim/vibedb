package manifest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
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
	if m, ok, err := parseStrictManifestFast(data); err != nil {
		return nil, err
	} else if ok {
		if err := m.Validate(); err != nil {
			return nil, err
		}
		m.normalizeTables()
		return m, nil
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

// parseStrictManifestFast decodes canonical escape-free manifests in a single
// pass without encoding/json reflection, sharing one backing string copy for
// all parsed string fields. Returns (nil, false, nil) when any field requires
// escaping, non-canonical syntax, or unusual types so the caller falls back to
// validateStrictManifestJSON + json.Unmarshal.
func parseStrictManifestFast(data []byte) (*GenerationManifest, bool, error) {
	sc := jsonScanner{data: data}
	sc.skipWS()
	if !sc.consume('{') {
		return nil, false, nil
	}
	rawStr := string(data)
	var m GenerationManifest
	var seen uint16
	sc.skipWS()
	if sc.consume('}') {
		sc.skipWS()
		if sc.pos != len(sc.data) {
			return nil, false, fmt.Errorf("%w: unexpected trailing data after manifest json", ErrCorruptManifest)
		}
		return &m, true, nil
	}
	for {
		sc.skipWS()
		kStart, kEnd, esc, err := sc.scanStringSpan("manifest field key")
		if err != nil {
			return nil, false, nil
		}
		if esc {
			return nil, false, nil
		}
		keyBytes := data[kStart:kEnd]
		kind, bit, allowed := topManifestFieldSpecBytes(keyBytes)
		if !allowed || seen&bit != 0 {
			return nil, false, nil
		}
		seen |= bit
		sc.skipWS()
		if !sc.consume(':') {
			return nil, false, nil
		}
		sc.skipWS()
		switch kind {
		case strictFieldScalar:
			switch string(keyBytes) {
			case "schema_version":
				v, ok := sc.parseInt64()
				if !ok || int64(int(v)) != v {
					return nil, false, nil
				}
				m.SchemaVersion = int(v)
			case "gen":
				v, ok := sc.parseUint64()
				if !ok {
					return nil, false, nil
				}
				m.Gen = v
			case "published_at_unix":
				v, ok := sc.parseInt64()
				if !ok {
					return nil, false, nil
				}
				m.PublishedAtUnix = v
			case "manifest_sha256":
				s, e, hasEsc, err := sc.scanStringSpan("manifest_sha256")
				if err != nil || hasEsc {
					return nil, false, nil
				}
				m.ManifestSHA256 = rawStr[s:e]
			default:
				return nil, false, nil
			}
		case strictFieldArtifact:
			a, ok := sc.parseArtifactFast(rawStr, false)
			if !ok {
				return nil, false, nil
			}
			m.Base = a
		case strictFieldArtifactOpt:
			if sc.consumeLiteral("null") {
				continue
			}
			a, ok := sc.parseArtifactFast(rawStr, false)
			if !ok {
				return nil, false, nil
			}
			m.ShadowBitmap = &a
		case strictFieldLexStats:
			ls, ok := sc.parseLexStatsFast()
			if !ok {
				return nil, false, nil
			}
			m.LexStats = ls
		case strictFieldDeltas:
			deltas, ok := sc.parseDeltasFast(rawStr)
			if !ok {
				return nil, false, nil
			}
			m.Deltas = deltas
		case strictFieldSidecars:
			sidecars, ok := sc.parseSidecarsFast(rawStr)
			if !ok {
				return nil, false, nil
			}
			m.Sidecars = sidecars
		case strictFieldFreshness:
			freshness, ok := sc.parseFreshnessFast(rawStr)
			if !ok {
				return nil, false, nil
			}
			m.Freshness = freshness
		case strictFieldRollbackOpt:
			if sc.consumeLiteral("null") {
				continue
			}
			rb, ok := sc.parseRollbackFast(rawStr)
			if !ok {
				return nil, false, nil
			}
			m.Rollback = &rb
		default:
			return nil, false, nil
		}
		sc.skipWS()
		if sc.consume(',') {
			continue
		}
		if sc.consume('}') {
			break
		}
		return nil, false, nil
	}
	sc.skipWS()
	if sc.pos != len(sc.data) {
		return nil, false, fmt.Errorf("%w: unexpected trailing data after manifest json", ErrCorruptManifest)
	}
	return &m, true, nil
}

func (s *jsonScanner) scanStringSpan(field string) (start, end int, hasEscape bool, err error) {
	if !s.consume('"') {
		return 0, 0, false, fmt.Errorf("%w: expected string for %s", ErrCorruptManifest, field)
	}
	start = s.pos
	d := s.data
	for s.pos < len(d) {
		run := textscan.FindJSONEscape(d[s.pos:])
		if run < 0 {
			s.pos = len(d)
			break
		}
		s.pos += run
		c := d[s.pos]
		if c == '"' {
			end = s.pos
			s.pos++
			return start, end, hasEscape, nil
		}
		if c < 0x20 {
			return 0, 0, false, fmt.Errorf("%w: unescaped control character in %s", ErrCorruptManifest, field)
		}
		return 0, 0, true, nil
	}
	return 0, 0, false, fmt.Errorf("%w: unterminated string in %s", ErrCorruptManifest, field)
}

func (s *jsonScanner) parseUint64() (uint64, bool) {
	d := s.data
	if s.pos >= len(d) {
		return 0, false
	}
	c := d[s.pos]
	if c == '0' {
		s.pos++
		if s.pos < len(d) && (d[s.pos] >= '0' && d[s.pos] <= '9' || d[s.pos] == '.' || d[s.pos] == 'e' || d[s.pos] == 'E') {
			return 0, false
		}
		return 0, true
	}
	if c < '1' || c > '9' {
		return 0, false
	}
	var v uint64
	for s.pos < len(d) {
		ch := d[s.pos]
		if ch < '0' || ch > '9' {
			if ch == '.' || ch == 'e' || ch == 'E' {
				return 0, false
			}
			return v, true
		}
		digit := uint64(ch - '0')
		if v > (^uint64(0)-digit)/10 {
			return 0, false
		}
		v = v*10 + digit
		s.pos++
	}
	return v, true
}

func (s *jsonScanner) parseInt64() (int64, bool) {
	neg := false
	if s.pos < len(s.data) && s.data[s.pos] == '-' {
		neg = true
		s.pos++
	}
	u, ok := s.parseUint64()
	if !ok {
		return 0, false
	}
	if neg {
		if u > 1<<63 {
			return 0, false
		}
		if u == 1<<63 {
			return -1 << 63, true
		}
		return -int64(u), true
	}
	if u > 1<<63-1 {
		return 0, false
	}
	return int64(u), true
}

func (s *jsonScanner) parseArtifactFast(rawStr string, allowNull bool) (ArtifactRef, bool) {
	var a ArtifactRef
	if allowNull && s.consumeLiteral("null") {
		return a, true
	}
	if !s.consume('{') {
		return a, false
	}
	var seen uint8
	s.skipWS()
	if s.consume('}') {
		return a, true
	}
	for {
		s.skipWS()
		ks, ke, esc, err := s.scanStringSpan("artifact field")
		if err != nil || esc {
			return a, false
		}
		key := s.data[ks:ke]
		var bit uint8
		switch string(key) {
		case "id":
			bit = 1 << 0
		case "path":
			bit = 1 << 1
		case "sha256":
			bit = 1 << 2
		case "size_bytes":
			bit = 1 << 3
		default:
			return a, false
		}
		if seen&bit != 0 {
			return a, false
		}
		seen |= bit
		s.skipWS()
		if !s.consume(':') {
			return a, false
		}
		sc := s
		sc.skipWS()
		if bit == 1<<3 {
			v, ok := sc.parseInt64()
			if !ok {
				return a, false
			}
			a.SizeBytes = v
		} else {
			vs, ve, vEsc, err := sc.scanStringSpan("artifact value")
			if err != nil || vEsc {
				return a, false
			}
			switch bit {
			case 1 << 0:
				a.ID = rawStr[vs:ve]
			case 1 << 1:
				a.Path = rawStr[vs:ve]
			case 1 << 2:
				a.SHA256 = rawStr[vs:ve]
			}
		}
		s = sc
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume('}') {
			return a, true
		}
		return a, false
	}
}

func (s *jsonScanner) parseLexStatsFast() (LexStats, bool) {
	var ls LexStats
	if !s.consume('{') {
		return ls, false
	}
	var seen uint8
	s.skipWS()
	if s.consume('}') {
		return ls, true
	}
	for {
		s.skipWS()
		ks, ke, esc, err := s.scanStringSpan("lexstats field")
		if err != nil || esc {
			return ls, false
		}
		key := s.data[ks:ke]
		var bit uint8
		switch string(key) {
		case "doc_count":
			bit = 1 << 0
		case "total_tokens":
			bit = 1 << 1
		case "avg_doc_len":
			bit = 1 << 2
		case "vocab_size":
			bit = 1 << 3
		default:
			return ls, false
		}
		if seen&bit != 0 {
			return ls, false
		}
		seen |= bit
		s.skipWS()
		if !s.consume(':') {
			return ls, false
		}
		s.skipWS()
		if bit == 1<<2 {
			fStart := s.pos
			if err := s.scanNumber(key); err != nil {
				return ls, false
			}
			f, err := strconv.ParseFloat(string(s.data[fStart:s.pos]), 64)
			if err != nil {
				return ls, false
			}
			ls.AvgDocLen = f
		} else {
			v, ok := s.parseUint64()
			if !ok {
				return ls, false
			}
			switch bit {
			case 1 << 0:
				ls.DocCount = v
			case 1 << 1:
				ls.TotalTokens = v
			case 1 << 3:
				ls.VocabSize = v
			}
		}
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume('}') {
			return ls, true
		}
		return ls, false
	}
}

func (s *jsonScanner) parseDeltasFast(rawStr string) ([]DeltaRef, bool) {
	if s.consumeLiteral("null") {
		return nil, true
	}
	if !s.consume('[') {
		return nil, false
	}
	s.skipWS()
	if s.consume(']') {
		return []DeltaRef{}, true
	}
	out := make([]DeltaRef, 0, 16)
	for {
		s.skipWS()
		if !s.consume('{') {
			return nil, false
		}
		var d DeltaRef
		var seen uint8
		s.skipWS()
		if !s.consume('}') {
			for {
				s.skipWS()
				ks, ke, esc, err := s.scanStringSpan("delta field")
				if err != nil || esc {
					return nil, false
				}
				var bit uint8
				switch string(s.data[ks:ke]) {
				case "id":
					bit = 1 << 0
				case "path":
					bit = 1 << 1
				case "sha256":
					bit = 1 << 2
				case "size_bytes":
					bit = 1 << 3
				case "source_tag":
					bit = 1 << 4
				case "seq_from":
					bit = 1 << 5
				case "seq_to":
					bit = 1 << 6
				default:
					return nil, false
				}
				if seen&bit != 0 {
					return nil, false
				}
				seen |= bit
				s.skipWS()
				if !s.consume(':') {
					return nil, false
				}
				s.skipWS()
				switch bit {
				case 1 << 3:
					v, ok := s.parseInt64()
					if !ok {
						return nil, false
					}
					d.SizeBytes = v
				case 1 << 5:
					v, ok := s.parseUint64()
					if !ok {
						return nil, false
					}
					d.SeqFrom = v
				case 1 << 6:
					v, ok := s.parseUint64()
					if !ok {
						return nil, false
					}
					d.SeqTo = v
				default:
					vs, ve, vEsc, err := s.scanStringSpan("delta value")
					if err != nil || vEsc {
						return nil, false
					}
					switch bit {
					case 1 << 0:
						d.ID = rawStr[vs:ve]
					case 1 << 1:
						d.Path = rawStr[vs:ve]
					case 1 << 2:
						d.SHA256 = rawStr[vs:ve]
					case 1 << 4:
						d.SourceTag = rawStr[vs:ve]
					}
				}
				s.skipWS()
				if s.consume(',') {
					continue
				}
				if s.consume('}') {
					break
				}
				return nil, false
			}
		}
		out = append(out, d)
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume(']') {
			return out, true
		}
		return nil, false
	}
}

func (s *jsonScanner) parseSidecarsFast(rawStr string) ([]SidecarRef, bool) {
	if s.consumeLiteral("null") {
		return nil, true
	}
	if !s.consume('[') {
		return nil, false
	}
	s.skipWS()
	if s.consume(']') {
		return []SidecarRef{}, true
	}
	out := make([]SidecarRef, 0, 4)
	for {
		s.skipWS()
		if !s.consume('{') {
			return nil, false
		}
		var sc SidecarRef
		var seen uint8
		s.skipWS()
		if !s.consume('}') {
			for {
				s.skipWS()
				ks, ke, esc, err := s.scanStringSpan("sidecar field")
				if err != nil || esc {
					return nil, false
				}
				var bit uint8
				switch string(s.data[ks:ke]) {
				case "name":
					bit = 1 << 0
				case "path":
					bit = 1 << 1
				case "sha256":
					bit = 1 << 2
				case "size_bytes":
					bit = 1 << 3
				case "schema_tag":
					bit = 1 << 4
				default:
					return nil, false
				}
				if seen&bit != 0 {
					return nil, false
				}
				seen |= bit
				s.skipWS()
				if !s.consume(':') {
					return nil, false
				}
				s.skipWS()
				if bit == 1<<3 {
					v, ok := s.parseInt64()
					if !ok {
						return nil, false
					}
					sc.SizeBytes = v
				} else {
					vs, ve, vEsc, err := s.scanStringSpan("sidecar value")
					if err != nil || vEsc {
						return nil, false
					}
					switch bit {
					case 1 << 0:
						sc.Name = rawStr[vs:ve]
					case 1 << 1:
						sc.Path = rawStr[vs:ve]
					case 1 << 2:
						sc.SHA256 = rawStr[vs:ve]
					case 1 << 4:
						sc.SchemaTag = rawStr[vs:ve]
					}
				}
				s.skipWS()
				if s.consume(',') {
					continue
				}
				if s.consume('}') {
					break
				}
				return nil, false
			}
		}
		out = append(out, sc)
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume(']') {
			return out, true
		}
		return nil, false
	}
}

func (s *jsonScanner) parseFreshnessFast(rawStr string) (map[string]int64, bool) {
	if s.consumeLiteral("null") {
		return nil, true
	}
	if !s.consume('{') {
		return nil, false
	}
	s.skipWS()
	out := make(map[string]int64)
	if s.consume('}') {
		return out, true
	}
	for {
		s.skipWS()
		ks, ke, esc, err := s.scanStringSpan("freshness key")
		if err != nil || esc {
			return nil, false
		}
		k := rawStr[ks:ke]
		if _, dup := out[k]; dup {
			return nil, false
		}
		s.skipWS()
		if !s.consume(':') {
			return nil, false
		}
		s.skipWS()
		v, ok := s.parseInt64()
		if !ok {
			return nil, false
		}
		out[k] = v
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume('}') {
			return out, true
		}
		return nil, false
	}
}

func (s *jsonScanner) parseRollbackFast(rawStr string) (RollbackMeta, bool) {
	var rb RollbackMeta
	if !s.consume('{') {
		return rb, false
	}
	var seen uint8
	s.skipWS()
	if s.consume('}') {
		return rb, true
	}
	for {
		s.skipWS()
		ks, ke, esc, err := s.scanStringSpan("rollback field")
		if err != nil || esc {
			return rb, false
		}
		var bit uint8
		switch string(s.data[ks:ke]) {
		case "rollback_of":
			bit = 1 << 0
		case "target_manifest_sha256":
			bit = 1 << 1
		default:
			return rb, false
		}
		if seen&bit != 0 {
			return rb, false
		}
		seen |= bit
		s.skipWS()
		if !s.consume(':') {
			return rb, false
		}
		s.skipWS()
		if bit == 1<<0 {
			v, ok := s.parseUint64()
			if !ok {
				return rb, false
			}
			rb.RollbackOf = v
		} else {
			vs, ve, vEsc, err := s.scanStringSpan("target_manifest_sha256")
			if err != nil || vEsc {
				return rb, false
			}
			rb.TargetManifestSHA256 = rawStr[vs:ve]
		}
		s.skipWS()
		if s.consume(',') {
			continue
		}
		if s.consume('}') {
			return rb, true
		}
		return rb, false
	}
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
	var seenBuf [16][]byte
	seenKeys := seenBuf[:0]
	var seenSet bytemap.Set
	useSet := false
	for {
		s.skipWS()
		keyBytes, err := s.scanString(keyBuf, "map key")
		if err != nil {
			return err
		}
		if !useSet {
			inData := len(keyBytes) == 0 || (len(s.data) > 0 && keyBytes[0] == s.data[s.pos-len(keyBytes)-1] && bytes.Equal(keyBytes, s.data[s.pos-len(keyBytes)-1:s.pos-1]))
			if !inData || len(seenKeys) >= len(seenBuf) {
				useSet = true
				for _, prev := range seenKeys {
					seenSet.Add(prev)
				}
			}
		}
		if useSet {
			if !seenSet.Add(keyBytes) {
				return fmt.Errorf("%w: duplicate key %q in map object", ErrCorruptManifest, keyBytes)
			}
		} else {
			for _, prev := range seenKeys {
				if bytes.Equal(prev, keyBytes) {
					return fmt.Errorf("%w: duplicate key %q in map object", ErrCorruptManifest, keyBytes)
				}
			}
			seenKeys = append(seenKeys, keyBytes)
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
