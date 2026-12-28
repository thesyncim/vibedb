package manifest

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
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
	cp.Deltas = slices.Clone(m.Deltas)
	cp.Sidecars = slices.Clone(m.Sidecars)
	if m.ShadowBitmap != nil {
		sb := *m.ShadowBitmap
		cp.ShadowBitmap = &sb
	}
	cp.Freshness = maps.Clone(m.Freshness)
	if m.Rollback != nil {
		rb := *m.Rollback
		cp.Rollback = &rb
	}
	return &cp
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
		inlineValidateLimit = 32
	)
	useMaps := len(m.Deltas) > inlineValidateLimit || len(m.Sidecars) > inlineValidateLimit
	var seenNames bytemap.Table[uint8]
	var lastSeqBySource bytemap.Table[uint64]
	type sourceSeq struct {
		tag string
		to  uint64
	}
	var seqBuf [inlineValidateLimit]sourceSeq
	seqs := seqBuf[:0]
	if useMaps {
		if n := max(len(m.Deltas), len(m.Sidecars)); n > 0 {
			seenNames.Reserve(n)
		}
		if len(m.Deltas) > 0 {
			lastSeqBySource.Reserve(len(m.Deltas))
		}
	}
	for i, d := range m.Deltas {
		if err := d.Validate(); err != nil {
			return fmt.Errorf("delta[%d]: %w", i, err)
		}
		if useMaps {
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
		} else {
			for j := range i {
				if m.Deltas[j].ID == d.ID {
					return fmt.Errorf("%w: duplicate delta id %q", ErrInvalidManifest, d.ID)
				}
			}
			found := false
			for j := range seqs {
				if seqs[j].tag == d.SourceTag {
					if d.SeqFrom <= seqs[j].to {
						return fmt.Errorf("%w: source %q delta %q seq_from %d <= previous seq_to %d",
							ErrInvalidDeltaOrder, d.SourceTag, d.ID, d.SeqFrom, seqs[j].to)
					}
					seqs[j].to = d.SeqTo
					found = true
					break
				}
			}
			if !found {
				seqs = append(seqs, sourceSeq{tag: d.SourceTag, to: d.SeqTo})
			}
		}
	}

	for i, sc := range m.Sidecars {
		if err := sc.Validate(); err != nil {
			return fmt.Errorf("sidecar[%d]: %w", i, err)
		}
		if useMaps {
			if flags, _ := seenNames.GetString(sc.Name); flags&seenSidecarBit != 0 {
				return fmt.Errorf("%w: duplicate sidecar name %q", ErrInvalidManifest, sc.Name)
			} else {
				seenNames.PutString(sc.Name, flags|seenSidecarBit)
			}
		} else {
			for j := range i {
				if m.Sidecars[j].Name == sc.Name {
					return fmt.Errorf("%w: duplicate sidecar name %q", ErrInvalidManifest, sc.Name)
				}
			}
		}
	}

	if m.ShadowBitmap != nil {
		if err := m.ShadowBitmap.Validate(); err != nil {
			return fmt.Errorf("shadow_bitmap: %w", err)
		}
	}

	// Enforce internal path consistency and reject case-folding collisions within the manifest.
	// Up to inlineValidateLimit refs are checked directly against the stack slice with zero heap
	// allocations; larger manifests use a single bytemap storing exact paths (tagged with
	// pathExactBit) and folded aliases (without pathExactBit).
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
	var metaBuf [inlineValidateLimit]pathMeta
	var metas []pathMeta
	var pathTable bytemap.Table[uint32]
	usePathTable := nRefs > len(metaBuf)
	if !usePathTable {
		metas = metaBuf[:0]
	} else {
		metas = make([]pathMeta, 0, nRefs)
		pathTable.Reserve(nRefs)
	}
	var foldBuf [128]byte
	var foldBufB [128]byte
	checkPath := func(path, sha string, size int64) error {
		if !usePathTable {
			asciiPath := isASCIIString(path)
			for i := range metas {
				prev := metas[i]
				if prev.path == path {
					if prev.sizeBytes != size || prev.sha256 != sha {
						return fmt.Errorf("%w: conflicting refs for path %q within generation %d",
							ErrImmutableArtifactConflict, path, m.Gen)
					}
					continue
				}
				if asciiPath && isASCIIString(prev.path) {
					if eqFoldASCII(prev.path, path) {
						return fmt.Errorf("%w: case-folding path collision between %q and %q",
							ErrInvalidManifest, prev.path, path)
					}
					continue
				}
				ab, as := foldPathKey(foldBuf[:], prev.path)
				bb, bs := foldPathKey(foldBufB[:], path)
				var eq bool
				if as != "" && bs != "" {
					eq = as == bs
				} else if as != "" {
					eq = as == string(bb)
				} else if bs != "" {
					eq = string(ab) == bs
				} else {
					eq = bytes.Equal(ab, bb)
				}
				if eq {
					return fmt.Errorf("%w: case-folding path collision between %q and %q",
						ErrInvalidManifest, prev.path, path)
				}
			}
			metas = append(metas, pathMeta{path: path, sha256: sha, sizeBytes: size})
			return nil
		}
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

func isASCIIString(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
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
	return slices.Equal(a.Deltas, b.Deltas) && slices.Equal(a.Sidecars, b.Sidecars) && maps.Equal(a.Freshness, b.Freshness)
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
