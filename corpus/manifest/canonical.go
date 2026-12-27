package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
)

// manifestBody mirrors GenerationManifest without ManifestSHA256 so the
// canonical digest covers every semantic field deterministically.
type manifestBody struct {
	SchemaVersion   int              `json:"schema_version"`
	Gen             uint64           `json:"gen"`
	PublishedAtUnix int64            `json:"published_at_unix"`
	Base            ArtifactRef      `json:"base"`
	Deltas          []DeltaRef       `json:"deltas"`
	Sidecars        []SidecarRef     `json:"sidecars"`
	ShadowBitmap    *ArtifactRef     `json:"shadow_bitmap,omitempty"`
	LexStats        LexStats         `json:"lexstats"`
	Freshness       map[string]int64 `json:"freshness"`
	Rollback        *RollbackMeta    `json:"rollback,omitempty"`
}

var canonicalJSONBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 8192)
		return &b
	},
}

func sumCanonicalBodySHA256(m *GenerationManifest) ([sha256.Size]byte, error) {
	bp := canonicalJSONBufPool.Get().(*[]byte)
	raw, ok := appendCanonicalBodyJSON((*bp)[:0], m)
	if ok {
		sum := sha256.Sum256(raw)
		if cap(raw) <= 64*1024 {
			*bp = raw[:0]
			canonicalJSONBufPool.Put(bp)
		}
		return sum, nil
	}
	if cap(*bp) <= 64*1024 {
		*bp = (*bp)[:0]
		canonicalJSONBufPool.Put(bp)
	}
	fallback, err := m.canonicalBodyJSON()
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(fallback), nil
}

// ComputeManifestSHA256 computes the canonical lowercase 64-hex SHA-256 digest
// over the manifest body without ManifestSHA256 itself.
func (m *GenerationManifest) ComputeManifestSHA256() (string, error) {
	if m == nil {
		return "", fmt.Errorf("%w: nil manifest", ErrInvalidManifest)
	}
	if err := m.LexStats.Validate(); err != nil {
		return "", err
	}
	sum, err := sumCanonicalBodySHA256(m)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(sum[:]), nil
}

func appendSafeJSONString(dst []byte, s string) ([]byte, bool) {
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return nil, false
		}
		dst = append(dst, c)
	}
	return append(dst, '"'), true
}

func appendArtifactJSON(dst []byte, a ArtifactRef) ([]byte, bool) {
	var ok bool
	dst = append(dst, `{"id":`...)
	if dst, ok = appendSafeJSONString(dst, a.ID); !ok {
		return nil, false
	}
	dst = append(dst, `,"path":`...)
	if dst, ok = appendSafeJSONString(dst, a.Path); !ok {
		return nil, false
	}
	dst = append(dst, `,"sha256":`...)
	if dst, ok = appendSafeJSONString(dst, a.SHA256); !ok {
		return nil, false
	}
	dst = append(dst, `,"size_bytes":`...)
	dst = strconv.AppendInt(dst, a.SizeBytes, 10)
	return append(dst, '}'), true
}

// appendCanonicalBodyJSON encodes m.canonicalBody() directly into dst with
// byte-for-byte parity to encoding/json.Marshal. It returns (nil, false) for
// strings needing escaping/UTF-8 handling, floats outside encoding/json's 'f'
// range, or freshness maps larger than 32 entries so the caller falls back to
// json.Marshal.
func appendCanonicalBodyJSON(dst []byte, m *GenerationManifest) ([]byte, bool) {
	var ok bool
	dst = append(dst, `{"schema_version":`...)
	dst = strconv.AppendInt(dst, int64(m.SchemaVersion), 10)
	dst = append(dst, `,"gen":`...)
	dst = strconv.AppendUint(dst, m.Gen, 10)
	dst = append(dst, `,"published_at_unix":`...)
	dst = strconv.AppendInt(dst, m.PublishedAtUnix, 10)
	dst = append(dst, `,"base":`...)
	if dst, ok = appendArtifactJSON(dst, m.Base); !ok {
		return nil, false
	}
	dst = append(dst, `,"deltas":[`...)
	for i := range m.Deltas {
		if i > 0 {
			dst = append(dst, ',')
		}
		d := &m.Deltas[i]
		dst = append(dst, `{"id":`...)
		if dst, ok = appendSafeJSONString(dst, d.ID); !ok {
			return nil, false
		}
		dst = append(dst, `,"path":`...)
		if dst, ok = appendSafeJSONString(dst, d.Path); !ok {
			return nil, false
		}
		dst = append(dst, `,"sha256":`...)
		if dst, ok = appendSafeJSONString(dst, d.SHA256); !ok {
			return nil, false
		}
		dst = append(dst, `,"size_bytes":`...)
		dst = strconv.AppendInt(dst, d.SizeBytes, 10)
		dst = append(dst, `,"source_tag":`...)
		if dst, ok = appendSafeJSONString(dst, d.SourceTag); !ok {
			return nil, false
		}
		dst = append(dst, `,"seq_from":`...)
		dst = strconv.AppendUint(dst, d.SeqFrom, 10)
		dst = append(dst, `,"seq_to":`...)
		dst = strconv.AppendUint(dst, d.SeqTo, 10)
		dst = append(dst, '}')
	}
	dst = append(dst, `],"sidecars":[`...)
	for i := range m.Sidecars {
		if i > 0 {
			dst = append(dst, ',')
		}
		sc := &m.Sidecars[i]
		dst = append(dst, `{"name":`...)
		if dst, ok = appendSafeJSONString(dst, sc.Name); !ok {
			return nil, false
		}
		dst = append(dst, `,"path":`...)
		if dst, ok = appendSafeJSONString(dst, sc.Path); !ok {
			return nil, false
		}
		dst = append(dst, `,"sha256":`...)
		if dst, ok = appendSafeJSONString(dst, sc.SHA256); !ok {
			return nil, false
		}
		dst = append(dst, `,"size_bytes":`...)
		dst = strconv.AppendInt(dst, sc.SizeBytes, 10)
		dst = append(dst, `,"schema_tag":`...)
		if dst, ok = appendSafeJSONString(dst, sc.SchemaTag); !ok {
			return nil, false
		}
		dst = append(dst, '}')
	}
	dst = append(dst, ']')
	if m.ShadowBitmap != nil {
		dst = append(dst, `,"shadow_bitmap":`...)
		if dst, ok = appendArtifactJSON(dst, *m.ShadowBitmap); !ok {
			return nil, false
		}
	}
	dst = append(dst, `,"lexstats":{"doc_count":`...)
	dst = strconv.AppendUint(dst, m.LexStats.DocCount, 10)
	dst = append(dst, `,"total_tokens":`...)
	dst = strconv.AppendUint(dst, m.LexStats.TotalTokens, 10)
	dst = append(dst, `,"avg_doc_len":`...)
	f := m.LexStats.AvgDocLen
	if f == 0 {
		dst = append(dst, '0')
	} else {
		abs := math.Abs(f)
		if abs < 1e-6 || abs >= 1e21 {
			return nil, false
		}
		dst = strconv.AppendFloat(dst, f, 'f', -1, 64)
	}
	dst = append(dst, `,"vocab_size":`...)
	dst = strconv.AppendUint(dst, m.LexStats.VocabSize, 10)
	dst = append(dst, `},"freshness":{`...)
	if n := len(m.Freshness); n > 0 {
		var keyBuf [32]string
		if n > len(keyBuf) {
			return nil, false
		}
		keys := keyBuf[:0]
		for k := range m.Freshness {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for i, k := range keys {
			if i > 0 {
				dst = append(dst, ',')
			}
			if dst, ok = appendSafeJSONString(dst, k); !ok {
				return nil, false
			}
			dst = append(dst, ':')
			dst = strconv.AppendInt(dst, m.Freshness[k], 10)
		}
	}
	dst = append(dst, '}')
	if rb := m.Rollback; rb != nil {
		dst = append(dst, `,"rollback":{"rollback_of":`...)
		dst = strconv.AppendUint(dst, rb.RollbackOf, 10)
		dst = append(dst, `,"target_manifest_sha256":`...)
		if dst, ok = appendSafeJSONString(dst, rb.TargetManifestSHA256); !ok {
			return nil, false
		}
		dst = append(dst, '}')
	}
	return append(dst, '}'), true
}

func (m *GenerationManifest) canonicalBody() manifestBody {
	norm := *m
	norm.normalizeTables()
	return manifestBody{
		SchemaVersion:   norm.SchemaVersion,
		Gen:             norm.Gen,
		PublishedAtUnix: norm.PublishedAtUnix,
		Base:            norm.Base,
		Deltas:          norm.Deltas,
		Sidecars:        norm.Sidecars,
		ShadowBitmap:    norm.ShadowBitmap,
		LexStats:        norm.LexStats,
		Freshness:       norm.Freshness,
		Rollback:        norm.Rollback,
	}
}

func (m *GenerationManifest) canonicalBodyJSON() ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil manifest", ErrInvalidManifest)
	}
	if err := m.LexStats.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(m.canonicalBody())
	if err != nil {
		return nil, fmt.Errorf("%w: marshal canonical manifest body: %w", ErrInvalidManifest, err)
	}
	return raw, nil
}

// MarshalCanonical validates m and encodes it as deterministic formatted JSON
// terminated by a newline.
func (m *GenerationManifest) MarshalCanonical() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	norm := *m
	body := m.canonicalBody()
	norm.Deltas = body.Deltas
	norm.Sidecars = body.Sidecars
	norm.Freshness = body.Freshness
	norm.LexStats = body.LexStats
	raw, err := json.MarshalIndent(&norm, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("%w: marshal manifest: %w", ErrInvalidManifest, err)
	}
	return append(raw, '\n'), nil
}
