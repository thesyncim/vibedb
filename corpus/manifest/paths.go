package manifest

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/textscan"
)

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
			buf[i] = textscan.Lower(s[i])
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
		if textscan.Lower(a[i]) != textscan.Lower(b[i]) {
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
		b0, b1, b2 := textscan.Lower(stem[0]), textscan.Lower(stem[1]), textscan.Lower(stem[2])
		return (b0 == 'c' && b1 == 'o' && b2 == 'n') ||
			(b0 == 'p' && b1 == 'r' && b2 == 'n') ||
			(b0 == 'a' && b1 == 'u' && b2 == 'x') ||
			(b0 == 'n' && b1 == 'u' && b2 == 'l')
	case 4:
		b3 := stem[3]
		if b3 < '1' || b3 > '9' {
			return false
		}
		b0, b1, b2 := textscan.Lower(stem[0]), textscan.Lower(stem[1]), textscan.Lower(stem[2])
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
