package manifest

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	// SchemaVersion is the only manifest schema version produced and accepted
	// by this package.
	SchemaVersion = 1

	// CurrentFilename is the atomic generation pointer file inside the manifest
	// directory. Its content is the canonical base-10 generation number followed
	// by a single newline ("\n").
	CurrentFilename = "CURRENT"

	// ManifestPrefix and ManifestSuffix delimit committed generation manifest
	// filenames of the form MANIFEST-<gen>.json.
	ManifestPrefix = "MANIFEST-"
	ManifestSuffix = ".json"

	// LockFilename is the exclusive directory lock file managed by Manager.
	LockFilename = ".manifest.lock"

	// GenHWMFilename is the generation high-water-mark file. Its content uses
	// the CURRENT pointer format and records the highest generation number ever
	// made visible through CURRENT, so a generation number is never reused and
	// CURRENT is never accepted behind it.
	GenHWMFilename = "GEN_HWM"

	// StagingDirname is the reserved subdirectory containing staged candidate
	// manifests awaiting a promotion decision. Crash recovery never touches it.
	StagingDirname = "staging"

	// PinsDirname is the reserved subdirectory containing cross-process reader
	// pin files and the pin registry lock.
	PinsDirname = "pins"

	// TempPrefix marks temporary staging files written prior to atomic rename
	// and swept during Open crash recovery.
	TempPrefix = ".tmp-"

	// DefaultMaxManifestBytes bounds manifest JSON reads during Open and Verify
	// so corrupt or oversized files cannot exhaust process memory.
	DefaultMaxManifestBytes int64 = 16 << 20

	// MaxAllowedManifestBytes is the maximum permitted WithMaxManifestBytes
	// limit, avoiding int64 arithmetic overflow on bounded reads.
	MaxAllowedManifestBytes int64 = 64 << 20

	maxCurrentFileBytes int64 = 128
	sha256HexLen              = sha256.Size * 2
)

// ArtifactRef pins an immutable relative file inside the manifest directory by
// logical identifier, clean relative path, exact byte length, and lowercase
// SHA-256 hex digest.
type ArtifactRef struct {
	ID        string `json:"id"`
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// DeltaRef pins an incremental delta artifact scoped to a logical SourceTag
// covering the inclusive sequence interval [SeqFrom, SeqTo]. Within a single
// GenerationManifest, deltas sharing a SourceTag must appear in strictly
// increasing, non-overlapping sequence order (next.SeqFrom > prev.SeqTo).
type DeltaRef struct {
	ID        string `json:"id"`
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
	SourceTag string `json:"source_tag"`
	SeqFrom   uint64 `json:"seq_from"`
	SeqTo     uint64 `json:"seq_to"`
}

// SidecarRef pins an opaque caller-defined sidecar artifact (such as a fixed-
// width record table, dictionary, or auxiliary index) by unique Name and
// caller-defined SchemaTag.
type SidecarRef struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
	SchemaTag string `json:"schema_tag"`
}

// LexStats stores opaque aggregate lexical statistics captured for a generation.
type LexStats struct {
	DocCount    uint64  `json:"doc_count"`
	TotalTokens uint64  `json:"total_tokens"`
	AvgDocLen   float64 `json:"avg_doc_len"`
	VocabSize   uint64  `json:"vocab_size"`
}

// GenerationManifest is the immutable on-disk manifest for a single corpus
// generation stored at MANIFEST-<gen>.json.
type GenerationManifest struct {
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
	ManifestSHA256  string           `json:"manifest_sha256"`
}

// RollbackMeta marks a generation as a roll-forward republication of an earlier
// generation's immutable closure. Rollback never moves CURRENT backward: the
// rolled-back content is published under a fresh generation number that
// references the same base, deltas, sidecars, and shadow bitmap as RollbackOf.
type RollbackMeta struct {
	// RollbackOf is the earlier generation whose closure is republished
	// (1 <= RollbackOf < Gen).
	RollbackOf uint64 `json:"rollback_of"`
	// TargetManifestSHA256 is the canonical ManifestSHA256 of generation
	// RollbackOf at the time the rollback was planned.
	TargetManifestSHA256 string `json:"target_manifest_sha256"`
}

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

// ManifestFilename returns the canonical filename for generation gen
// ("MANIFEST-<gen>.json").
func ManifestFilename(gen uint64) string {
	return ManifestPrefix + strconv.FormatUint(gen, 10) + ManifestSuffix
}

// ParseManifestFilename parses a canonical "MANIFEST-<gen>.json" filename and
// returns its generation number (>= 1). Non-canonical names (such as leading
// zeros, sign prefixes, or generation 0) return (0, false).
func ParseManifestFilename(name string) (uint64, bool) {
	if !strings.HasPrefix(name, ManifestPrefix) || !strings.HasSuffix(name, ManifestSuffix) {
		return 0, false
	}
	raw := name[len(ManifestPrefix) : len(name)-len(ManifestSuffix)]
	if raw == "" || raw[0] == '0' {
		return 0, false
	}
	gen, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || gen == 0 {
		return 0, false
	}
	if ManifestFilename(gen) != name {
		return 0, false
	}
	return gen, true
}

// ShadowBitmapSHA256 returns the pinned shadow deletion bitmap SHA-256 digest,
// or an empty string if no shadow bitmap is attached.
func (m *GenerationManifest) ShadowBitmapSHA256() string {
	if m == nil || m.ShadowBitmap == nil {
		return ""
	}
	return m.ShadowBitmap.SHA256
}

// Sidecar looks up a pinned sidecar by Name.
func (m *GenerationManifest) Sidecar(name string) (SidecarRef, bool) {
	if m == nil || name == "" {
		return SidecarRef{}, false
	}
	for _, sc := range m.Sidecars {
		if sc.Name == name {
			return sc, true
		}
	}
	return SidecarRef{}, false
}

// Clone returns a deep copy of m so callers cannot mutate shared internal state.
func (m *GenerationManifest) Clone() *GenerationManifest {
	if m == nil {
		return nil
	}
	cp := *m
	if m.Deltas != nil {
		cp.Deltas = make([]DeltaRef, len(m.Deltas))
		copy(cp.Deltas, m.Deltas)
	}
	if m.Sidecars != nil {
		cp.Sidecars = make([]SidecarRef, len(m.Sidecars))
		copy(cp.Sidecars, m.Sidecars)
	}
	if m.ShadowBitmap != nil {
		sb := *m.ShadowBitmap
		cp.ShadowBitmap = &sb
	}
	if m.Freshness != nil {
		cp.Freshness = make(map[string]int64, len(m.Freshness))
		maps.Copy(cp.Freshness, m.Freshness)
	}
	if m.Rollback != nil {
		rb := *m.Rollback
		cp.Rollback = &rb
	}
	return &cp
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

// Validate verifies all structural, UTF-8, path-safety, delta-ordering,
// internal artifact consistency, lexical-stat, freshness, and ManifestSHA256
// invariants of m without accessing the filesystem.
func (m *GenerationManifest) Validate() error {
	if err := m.validateBody(); err != nil {
		return err
	}
	if err := ValidateSHA256(m.ManifestSHA256); err != nil {
		return fmt.Errorf("%w: manifest_sha256: %w", ErrInvalidManifest, err)
	}
	sum, err := sumCanonicalBodySHA256(m)
	if err != nil {
		return err
	}
	var want [sha256HexLen]byte
	hex.Encode(want[:], sum[:])
	if subtle.ConstantTimeCompare([]byte(m.ManifestSHA256), want[:]) != 1 {
		return fmt.Errorf("%w: manifest_sha256 mismatch: got %s, want %s",
			ErrChecksumMismatch, m.ManifestSHA256, string(want[:]))
	}
	return nil
}

func (m *GenerationManifest) validateBody() error {
	if m == nil {
		return fmt.Errorf("%w: nil manifest", ErrInvalidManifest)
	}
	if m.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: got %d, want %d", ErrUnsupportedVersion, m.SchemaVersion, SchemaVersion)
	}
	if m.Gen == 0 {
		return fmt.Errorf("%w: gen must be >= 1", ErrInvalidManifest)
	}
	if m.PublishedAtUnix < 0 {
		return fmt.Errorf("%w: published_at_unix must be >= 0, got %d", ErrInvalidManifest, m.PublishedAtUnix)
	}
	if err := m.Base.Validate(); err != nil {
		return fmt.Errorf("base artifact: %w", err)
	}

	const (
		seenDeltaBit uint8 = 1 << iota
		seenSidecarBit
	)
	var seenNames bytemap.Table[uint8]
	var lastSeqBySource bytemap.Table[uint64]
	if n := max(len(m.Deltas), len(m.Sidecars)); n > 0 {
		seenNames.Reserve(n)
	}
	if len(m.Deltas) > 0 {
		lastSeqBySource.Reserve(len(m.Deltas))
	}
	for i, d := range m.Deltas {
		if err := d.Validate(); err != nil {
			return fmt.Errorf("delta[%d]: %w", i, err)
		}
		if flags, _ := seenNames.GetString(d.ID); flags&seenDeltaBit != 0 {
			return fmt.Errorf("%w: duplicate delta id %q", ErrInvalidManifest, d.ID)
		} else {
			seenNames.PutString(d.ID, flags|seenDeltaBit)
		}
		if prevTo, seen := lastSeqBySource.GetString(d.SourceTag); seen && d.SeqFrom <= prevTo {
			return fmt.Errorf("%w: source %q delta %q seq_from %d <= previous seq_to %d",
				ErrInvalidDeltaOrder, d.SourceTag, d.ID, d.SeqFrom, prevTo)
		}
		lastSeqBySource.PutString(d.SourceTag, d.SeqTo)
	}

	for i, sc := range m.Sidecars {
		if err := sc.Validate(); err != nil {
			return fmt.Errorf("sidecar[%d]: %w", i, err)
		}
		if flags, _ := seenNames.GetString(sc.Name); flags&seenSidecarBit != 0 {
			return fmt.Errorf("%w: duplicate sidecar name %q", ErrInvalidManifest, sc.Name)
		} else {
			seenNames.PutString(sc.Name, flags|seenSidecarBit)
		}
	}

	if m.ShadowBitmap != nil {
		if err := m.ShadowBitmap.Validate(); err != nil {
			return fmt.Errorf("shadow_bitmap: %w", err)
		}
	}

	// Enforce internal path consistency and reject case-folding collisions within the manifest.
	// A single table stores exact paths (tagged with pathExactBit) and folded
	// aliases (without pathExactBit) so lowercase ASCII paths do one lookup and
	// one insert without allocating role strings.
	const pathExactBit uint32 = 1 << 31
	type pathMeta struct {
		path      string
		sha256    string
		sizeBytes int64
	}
	nRefs := 1 + len(m.Deltas) + len(m.Sidecars)
	if m.ShadowBitmap != nil {
		nRefs++
	}
	var metaBuf [32]pathMeta
	var metas []pathMeta
	var pathTable bytemap.Table[uint32]
	if nRefs <= len(metaBuf) {
		metas = metaBuf[:0]
	} else {
		metas = make([]pathMeta, 0, nRefs)
	}
	if nRefs > 0 {
		pathTable.Reserve(nRefs)
	}
	var foldBuf [128]byte
	checkPath := func(path, sha string, size int64) error {
		idx := uint32(len(metas))
		metas = append(metas, pathMeta{path: path, sha256: sha, sizeBytes: size})
		if prevVal, ok := pathTable.GetString(path); ok {
			prev := metas[prevVal&^pathExactBit]
			if prevVal&pathExactBit != 0 {
				if prev.sizeBytes != size || prev.sha256 != sha {
					return fmt.Errorf("%w: conflicting refs for path %q within generation %d",
						ErrImmutableArtifactConflict, path, m.Gen)
				}
			} else if prev.path != path {
				return fmt.Errorf("%w: case-folding path collision between %q and %q",
					ErrInvalidManifest, prev.path, path)
			}
		} else {
			pathTable.PutString(path, idx|pathExactBit)
		}
		foldedBytes, foldedStr := foldPathKey(foldBuf[:], path)
		if foldedStr == path {
			return nil
		}
		var prevVal uint32
		var ok bool
		if foldedStr != "" {
			prevVal, ok = pathTable.GetString(foldedStr)
		} else {
			prevVal, ok = pathTable.Get(foldedBytes)
		}
		if ok {
			prev := metas[prevVal&^pathExactBit]
			if prev.path != path {
				return fmt.Errorf("%w: case-folding path collision between %q and %q",
					ErrInvalidManifest, prev.path, path)
			}
			return nil
		}
		if foldedStr != "" {
			pathTable.PutString(foldedStr, idx)
		} else {
			pathTable.Put(foldedBytes, idx)
		}
		return nil
	}
	if err := checkPath(m.Base.Path, m.Base.SHA256, m.Base.SizeBytes); err != nil {
		return err
	}
	for i := range m.Deltas {
		d := &m.Deltas[i]
		if err := checkPath(d.Path, d.SHA256, d.SizeBytes); err != nil {
			return err
		}
	}
	for i := range m.Sidecars {
		sc := &m.Sidecars[i]
		if err := checkPath(sc.Path, sc.SHA256, sc.SizeBytes); err != nil {
			return err
		}
	}
	if m.ShadowBitmap != nil {
		if err := checkPath(m.ShadowBitmap.Path, m.ShadowBitmap.SHA256, m.ShadowBitmap.SizeBytes); err != nil {
			return err
		}
	}

	if err := m.LexStats.Validate(); err != nil {
		return fmt.Errorf("lexstats: %w", err)
	}

	for src, ts := range m.Freshness {
		if err := validateIdentifier("freshness source", src); err != nil {
			return err
		}
		if ts < 0 {
			return fmt.Errorf("%w: freshness[%q] must be >= 0, got %d", ErrInvalidManifest, src, ts)
		}
	}

	if rb := m.Rollback; rb != nil {
		if rb.RollbackOf == 0 || rb.RollbackOf >= m.Gen {
			return fmt.Errorf("%w: rollback_of %d must be in [1, %d)", ErrInvalidRollback, rb.RollbackOf, m.Gen)
		}
		if err := ValidateSHA256(rb.TargetManifestSHA256); err != nil {
			return fmt.Errorf("%w: target_manifest_sha256: %w", ErrInvalidRollback, err)
		}
	}
	return nil
}

func validateFileMeta(idField, id, relPath, digest string, size int64) error {
	if err := validateIdentifier(idField, id); err != nil {
		return err
	}
	if err := ValidateRelativePath(relPath); err != nil {
		return err
	}
	if err := ValidateSHA256(digest); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidManifest, err)
	}
	if size < 0 {
		return fmt.Errorf("%w: size_bytes must be >= 0, got %d", ErrInvalidManifest, size)
	}
	return nil
}

// Validate checks an ArtifactRef's identifier, clean relative path, SHA-256 hex
// format, and non-negative byte size.
func (a ArtifactRef) Validate() error {
	return validateFileMeta("artifact id", a.ID, a.Path, a.SHA256, a.SizeBytes)
}

// Validate checks a DeltaRef's identifier, path, SHA-256 hex format, byte size,
// SourceTag, and sequence interval bounds (SeqFrom <= SeqTo).
func (d DeltaRef) Validate() error {
	if err := validateFileMeta("delta id", d.ID, d.Path, d.SHA256, d.SizeBytes); err != nil {
		return err
	}
	if err := validateIdentifier("source_tag", d.SourceTag); err != nil {
		return err
	}
	if d.SeqFrom > d.SeqTo {
		return fmt.Errorf("%w: delta %q seq_from %d > seq_to %d",
			ErrInvalidDeltaOrder, d.ID, d.SeqFrom, d.SeqTo)
	}
	return nil
}

// Validate checks a SidecarRef's Name, path, SHA-256 hex format, byte size, and
// SchemaTag UTF-8 and control-character hygiene.
func (s SidecarRef) Validate() error {
	if err := validateFileMeta("sidecar name", s.Name, s.Path, s.SHA256, s.SizeBytes); err != nil {
		return err
	}
	if !utf8.ValidString(s.SchemaTag) {
		return fmt.Errorf("%w: schema_tag contains invalid UTF-8", ErrInvalidManifest)
	}
	if hasControlChar(s.SchemaTag) {
		return fmt.Errorf("%w: schema_tag contains control characters", ErrInvalidManifest)
	}
	return nil
}

// Validate checks aggregate lexical stats for finite, non-negative AvgDocLen.
func (l LexStats) Validate() error {
	if math.IsNaN(l.AvgDocLen) || math.IsInf(l.AvgDocLen, 0) || l.AvgDocLen < 0 {
		return fmt.Errorf("%w: avg_doc_len must be finite and >= 0, got %v", ErrInvalidManifest, l.AvgDocLen)
	}
	return nil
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
		if c == '\\' {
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
				for k := 1; k <= 4; k++ {
					if _, ok := hexNibble(d[s.pos+k]); !ok {
						return nil, fmt.Errorf("%w: invalid unicode escape in %s", ErrCorruptManifest, field)
					}
				}
				s.pos += 5
			default:
				return nil, fmt.Errorf("%w: invalid escape character in %s", ErrCorruptManifest, field)
			}
			continue
		}
		s.pos++
	}
	return nil, fmt.Errorf("%w: unterminated string in %s", ErrCorruptManifest, field)
}

func hexNibble(c byte) (byte, bool) {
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

func parseHex4(b []byte) (rune, bool) {
	var r rune
	for i := 0; i < 4; i++ {
		v, ok := hexNibble(b[i])
		if !ok {
			return 0, false
		}
		r = (r << 4) | rune(v)
	}
	return r, true
}

func unescapeJSONString(raw, scratch []byte) ([]byte, error) {
	out := scratch[:0]
	var utfBuf [utf8.UTFMax]byte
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
			r, ok := parseHex4(raw[i+1 : i+5])
			if !ok {
				return nil, fmt.Errorf("%w: invalid unicode escape", ErrCorruptManifest)
			}
			i += 4
			if r >= 0xD800 && r <= 0xDBFF && i+6 < len(raw) && raw[i+1] == '\\' && raw[i+2] == 'u' {
				r2, ok2 := parseHex4(raw[i+3 : i+7])
				if ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
					r = 0x10000 + ((r-0xD800)<<10 | (r2 - 0xDC00))
					i += 6
				} else {
					r = utf8.RuneError
				}
			} else if r >= 0xD800 && r <= 0xDFFF {
				r = utf8.RuneError
			}
			n := utf8.EncodeRune(utfBuf[:], r)
			out = append(out, utfBuf[:n]...)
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

func (m *GenerationManifest) normalizeTables() {
	if m.Deltas == nil {
		m.Deltas = []DeltaRef{}
	}
	if m.Sidecars == nil {
		m.Sidecars = []SidecarRef{}
	}
	if m.Freshness == nil {
		m.Freshness = map[string]int64{}
	}
	if m.LexStats.AvgDocLen == 0 {
		m.LexStats.AvgDocLen = 0
	}
}

func manifestsEqual(a, b *GenerationManifest) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.SchemaVersion != b.SchemaVersion ||
		a.Gen != b.Gen ||
		a.PublishedAtUnix != b.PublishedAtUnix ||
		a.Base != b.Base ||
		a.LexStats != b.LexStats ||
		a.ManifestSHA256 != b.ManifestSHA256 {
		return false
	}
	if (a.ShadowBitmap == nil) != (b.ShadowBitmap == nil) {
		return false
	}
	if a.ShadowBitmap != nil && *a.ShadowBitmap != *b.ShadowBitmap {
		return false
	}
	if (a.Rollback == nil) != (b.Rollback == nil) {
		return false
	}
	if a.Rollback != nil && *a.Rollback != *b.Rollback {
		return false
	}
	if len(a.Deltas) != len(b.Deltas) {
		return false
	}
	for i := range a.Deltas {
		if a.Deltas[i] != b.Deltas[i] {
			return false
		}
	}
	if len(a.Sidecars) != len(b.Sidecars) {
		return false
	}
	for i := range a.Sidecars {
		if a.Sidecars[i] != b.Sidecars[i] {
			return false
		}
	}
	return maps.Equal(a.Freshness, b.Freshness)
}

// ValidateSHA256 verifies that digest is a lowercase 64-character hex string.
func ValidateSHA256(digest string) error {
	if len(digest) != sha256HexLen {
		return fmt.Errorf("invalid sha256 length %d (want %d)", len(digest), sha256HexLen)
	}
	for i := range len(digest) {
		c := digest[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("sha256 must be lowercase hex, invalid byte %q at %d", c, i)
		}
	}
	return nil
}

// ValidateRelativePath verifies that p is a clean, portable relative file path
// strictly inside the manifest directory: valid UTF-8, no absolute paths, no
// "..", no ".", no backslashes, no drive/volume specifiers, no control
// characters, no hidden dotfiles/temp names, no reserved manifest control
// filenames or reserved staging/pin subdirectories, and no Windows reserved
// device names.
func ValidateRelativePath(p string) error {
	if p == "" {
		return fmt.Errorf("%w: empty path", ErrUnsafePath)
	}
	if !utf8.ValidString(p) {
		return fmt.Errorf("%w: path contains invalid UTF-8", ErrUnsafePath)
	}
	if hasControlChar(p) {
		return fmt.Errorf("%w: path %q contains control characters", ErrUnsafePath, p)
	}
	if strings.ContainsRune(p, '\\') || strings.ContainsRune(p, ':') {
		return fmt.Errorf("%w: path %q contains forbidden separator or drive specifier", ErrUnsafePath, p)
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("%w: path %q must be relative without leading or trailing slash", ErrUnsafePath, p)
	}
	if !fs.ValidPath(p) || !filepath.IsLocal(p) || path.Clean(p) != p {
		return fmt.Errorf("%w: path %q is not a clean local relative path", ErrUnsafePath, p)
	}

	rest := p
	for i := 0; ; i++ {
		var seg string
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			seg = rest[:slash]
			rest = rest[slash+1:]
		} else {
			seg = rest
			rest = ""
		}
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: path %q contains invalid segment %q", ErrUnsafePath, p, seg)
		}
		if seg[0] == '.' {
			return fmt.Errorf("%w: path %q contains hidden or temporary segment %q", ErrUnsafePath, p, seg)
		}
		if strings.HasSuffix(seg, " ") || strings.HasSuffix(seg, ".") {
			return fmt.Errorf("%w: path %q has trailing space or dot in segment %q", ErrUnsafePath, p, seg)
		}
		if isWindowsReservedName(seg) {
			return fmt.Errorf("%w: path %q uses reserved device name %q", ErrUnsafePath, p, seg)
		}
		if i == 0 && isReservedControlName(seg) {
			return fmt.Errorf("%w: path %q collides with reserved manifest control file", ErrUnsafePath, p)
		}
		if rest == "" {
			break
		}
	}
	return nil
}

func validateIdentifier(field, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("%w: %s contains invalid UTF-8", ErrInvalidManifest, field)
	}
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%w: %s must be non-empty", ErrInvalidManifest, field)
	}
	if hasControlChar(value) {
		return fmt.Errorf("%w: %s contains control characters", ErrInvalidManifest, field)
	}
	return nil
}

func hasControlChar(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func toLowerASCIIByte(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c | 0x20
	}
	return c
}

// foldPathKey lowercases s for case-folding collision checks without allocating
// when s is ASCII and fits in buf. When foldedStr is non-empty, callers should
// use foldedStr; otherwise they should use foldedBytes.
func foldPathKey(buf []byte, s string) (foldedBytes []byte, foldedStr string) {
	hasUpper := false
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return nil, strings.ToLower(s)
		}
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
		}
	}
	if !hasUpper {
		return nil, s
	}
	if len(s) <= len(buf) {
		for i := range len(s) {
			buf[i] = toLowerASCIIByte(s[i])
		}
		return buf[:len(s)], ""
	}
	return nil, strings.ToLower(s)
}

func eqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if toLowerASCIIByte(a[i]) != toLowerASCIIByte(b[i]) {
			return false
		}
	}
	return true
}

func hasPrefixFoldASCII(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	return eqFoldASCII(s[:len(prefix)], prefix)
}

func hasSuffixFoldASCII(s, suffix string) bool {
	if len(s) < len(suffix) {
		return false
	}
	return eqFoldASCII(s[len(s)-len(suffix):], suffix)
}

func isReservedControlName(name string) bool {
	if eqFoldASCII(name, CurrentFilename) || eqFoldASCII(name, LockFilename) || eqFoldASCII(name, GenHWMFilename) ||
		eqFoldASCII(name, StagingDirname) || eqFoldASCII(name, PinsDirname) {
		return true
	}
	if hasPrefixFoldASCII(name, ManifestPrefix) {
		return true
	}
	if hasSuffixFoldASCII(name, ".tmp") {
		return true
	}
	return false
}

func isWindowsReservedName(seg string) bool {
	stem := seg
	if dot := strings.IndexByte(stem, '.'); dot >= 0 {
		stem = stem[:dot]
	}
	switch len(stem) {
	case 3:
		b0, b1, b2 := toLowerASCIIByte(stem[0]), toLowerASCIIByte(stem[1]), toLowerASCIIByte(stem[2])
		return (b0 == 'c' && b1 == 'o' && b2 == 'n') ||
			(b0 == 'p' && b1 == 'r' && b2 == 'n') ||
			(b0 == 'a' && b1 == 'u' && b2 == 'x') ||
			(b0 == 'n' && b1 == 'u' && b2 == 'l')
	case 4:
		b3 := stem[3]
		if b3 < '1' || b3 > '9' {
			return false
		}
		b0, b1, b2 := toLowerASCIIByte(stem[0]), toLowerASCIIByte(stem[1]), toLowerASCIIByte(stem[2])
		return (b0 == 'c' && b1 == 'o' && b2 == 'm') ||
			(b0 == 'l' && b1 == 'p' && b2 == 't')
	default:
		return false
	}
}

type fileRef struct {
	role      string
	path      string
	sha256    string
	sizeBytes int64
}

func (m *GenerationManifest) allFileRefs() []fileRef {
	n := 1 + len(m.Deltas) + len(m.Sidecars)
	if m.ShadowBitmap != nil {
		n++
	}
	refs := make([]fileRef, 0, n)
	refs = append(refs, fileRef{role: "base", path: m.Base.Path, sha256: m.Base.SHA256, sizeBytes: m.Base.SizeBytes})
	for _, d := range m.Deltas {
		refs = append(refs, fileRef{role: "delta:" + d.ID, path: d.Path, sha256: d.SHA256, sizeBytes: d.SizeBytes})
	}
	for _, sc := range m.Sidecars {
		refs = append(refs, fileRef{role: "sidecar:" + sc.Name, path: sc.Path, sha256: sc.SHA256, sizeBytes: sc.SizeBytes})
	}
	if m.ShadowBitmap != nil {
		refs = append(refs, fileRef{role: "shadow_bitmap", path: m.ShadowBitmap.Path, sha256: m.ShadowBitmap.SHA256, sizeBytes: m.ShadowBitmap.SizeBytes})
	}
	return refs
}

// HashFile computes the lowercase SHA-256 hex digest and exact byte size of a
// regular file at filePath, refusing symlinks and non-regular files.
func HashFile(filePath string) (sha256Hex string, sizeBytes int64, err error) {
	if filePath == "" {
		return "", 0, fmt.Errorf("%w: empty file path", ErrUnsafePath)
	}
	clean := filepath.Clean(filePath)
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)
	if base == "" || base == "." || base == ".." || strings.ContainsAny(base, `/\`) {
		return "", 0, fmt.Errorf("%w: invalid filename %q", ErrUnsafePath, filePath)
	}
	root, dirFile, err := openExistingRoot(dir)
	if err != nil {
		return "", 0, err
	}
	defer func() {
		_ = dirFile.Close()
		_ = root.Close()
	}()
	return hashRegularInRoot(root, dirFile, base)
}

// NewArtifactRef hashes a staged relative file inside dir and builds an
// ArtifactRef ready for inclusion in a GenerationManifest.
func NewArtifactRef(dir, id, relPath string) (ArtifactRef, error) {
	digest, size, err := hashRelativeInDir(dir, relPath)
	if err != nil {
		return ArtifactRef{}, err
	}
	ref := ArtifactRef{ID: id, Path: relPath, SHA256: digest, SizeBytes: size}
	if err := ref.Validate(); err != nil {
		return ArtifactRef{}, err
	}
	return ref, nil
}

// NewDeltaRef hashes a staged relative delta file inside dir and builds a
// DeltaRef ready for inclusion in a GenerationManifest.
func NewDeltaRef(dir, id, relPath, sourceTag string, seqFrom, seqTo uint64) (DeltaRef, error) {
	digest, size, err := hashRelativeInDir(dir, relPath)
	if err != nil {
		return DeltaRef{}, err
	}
	ref := DeltaRef{
		ID:        id,
		Path:      relPath,
		SHA256:    digest,
		SizeBytes: size,
		SourceTag: sourceTag,
		SeqFrom:   seqFrom,
		SeqTo:     seqTo,
	}
	if err := ref.Validate(); err != nil {
		return DeltaRef{}, err
	}
	return ref, nil
}

// NewSidecarRef hashes a staged relative sidecar file inside dir and builds a
// SidecarRef ready for inclusion in a GenerationManifest.
func NewSidecarRef(dir, name, relPath, schemaTag string) (SidecarRef, error) {
	digest, size, err := hashRelativeInDir(dir, relPath)
	if err != nil {
		return SidecarRef{}, err
	}
	ref := SidecarRef{Name: name, Path: relPath, SHA256: digest, SizeBytes: size, SchemaTag: schemaTag}
	if err := ref.Validate(); err != nil {
		return SidecarRef{}, err
	}
	return ref, nil
}

func hashRelativeInDir(dir, relPath string) (string, int64, error) {
	if dir == "" {
		return "", 0, fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
	}
	if err := ValidateRelativePath(relPath); err != nil {
		return "", 0, err
	}
	root, dirFile, err := openExistingRoot(dir)
	if err != nil {
		return "", 0, err
	}
	defer func() {
		_ = dirFile.Close()
		_ = root.Close()
	}()
	return hashRegularInRoot(root, dirFile, relPath)
}

func openExistingRoot(dir string) (*os.Root, *os.File, error) {
	clean := filepath.Clean(dir)
	info, err := os.Lstat(clean)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("%w: directory %q: %w", ErrMissingArtifact, dir, err)
		}
		return nil, nil, fmt.Errorf("manifest: lstat %q: %w", dir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, nil, fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, dir)
	}
	root, err := os.OpenRoot(clean)
	if err != nil {
		return nil, nil, fmt.Errorf("manifest: open root %q: %w", dir, err)
	}
	dirFile, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		return nil, nil, fmt.Errorf("manifest: open root dir %q: %w", dir, err)
	}
	openedInfo, err := dirFile.Stat()
	if err != nil || !openedInfo.IsDir() || !os.SameFile(info, openedInfo) {
		_ = dirFile.Close()
		_ = root.Close()
		return nil, nil, fmt.Errorf("%w: directory %q changed during open", ErrUnsafePath, dir)
	}
	return root, dirFile, nil
}
