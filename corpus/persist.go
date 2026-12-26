package corpus

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

const (
	manifestFormatVersion   = 1
	manifestFormatVersionV2 = 2
	manifestFilename        = "manifest.json"

	denseFilename   = "dense.vhnsw"
	sparseFilename  = "sparse.vspv"
	colbertFilename = "colbert.vcolb"
	textFilename    = "text.vtin"
	rangeFilename   = "range.vrng"

	denseV2Filename    = "dense.vhnsw2"
	sparseV2Filename   = "sparse.vspv2"
	colbertV2Filename  = "colbert.vcolb2"
	textStreamFilename = "text.tinf"

	sidecarFormatV1   = "v1"
	sidecarFormatV2   = "v2"
	sidecarFormatTinF = "tinf"
)

var reservedCorpusFiles = []string{
	manifestFilename,
	denseFilename,
	sparseFilename,
	colbertFilename,
	textFilename,
	rangeFilename,
	denseV2Filename,
	sparseV2Filename,
	colbertV2Filename,
	textStreamFilename,
}

type sidecarManifestEntry struct {
	File   string `json:"file"`
	Format string `json:"format,omitempty"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type corpusManifest struct {
	Version         int                   `json:"version"`
	Generation      uint64                `json:"generation"`
	HasGraph        bool                  `json:"has_graph,omitempty"`
	GraphGeneration uint64                `json:"graph_generation,omitempty"`
	Dense           *sidecarManifestEntry `json:"dense,omitempty"`
	Sparse          *sidecarManifestEntry `json:"sparse,omitempty"`
	ColBERT         *sidecarManifestEntry `json:"colbert,omitempty"`
	Text            *sidecarManifestEntry `json:"text,omitempty"`
	Range           *sidecarManifestEntry `json:"range,omitempty"`
}

// SaveDir persists all retrieval sidecars of s into dir using legacy v1 atomic
// sidecar files and writes manifest.json last with per-sidecar byte sizes and
// SHA-256 checksums.
//
// SaveDir refuses to overwrite an existing corpus or dirty directory: if
// manifest.json or any known sidecar file already exists in dir, SaveDir fails
// immediately with ErrDirNotEmpty before mutating any file so mixed-generation
// directories cannot be produced.
//
// SaveDir records the attached graph generation (if any) in manifest.json so
// OpenDir can validate opts.Graph; graph files themselves are persisted and
// opened independently.
func (s *Snapshot) SaveDir(dir string) error {
	return s.SaveDirWithOptions(dir, SaveOptions{})
}

// SaveDirWithOptions persists all retrieval sidecars of s into dir. When
// opts.SealedV2 is true, dense, sparse, and ColBERT indexes are sealed into
// 64 KiB-aligned mmap-backed v2 containers (VHNSW002, VSPV002, VCOLB002) and
// full-text indexes are written as streaming tinF files under manifest version 2.
func (s *Snapshot) SaveDirWithOptions(dir string, opts SaveOptions) error {
	if !s.enter() {
		return ErrSnapshotClosed
	}
	defer s.Release()

	if dir == "" {
		return fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
	}

	// Validate all sidecar concrete types and sealed-v2 preconditions BEFORE
	// creating dir or writing any file so unsupported snapshots fail cleanly
	// without leaving a partial directory behind.
	var (
		denseIdx  *hnsw.Index
		sparseIdx *sparsevec.SparseIndex
		colIdx    *colbert.Index
		textIdx   *tin.Index
	)
	if s.engine.Dense != nil {
		var ok bool
		denseIdx, ok = s.engine.Dense.(*hnsw.Index)
		if !ok {
			return fmt.Errorf("%w: dense sidecar is already sealed and cannot be re-saved from Snapshot", ErrInvalidConfig)
		}
	}
	if s.engine.Sparse != nil {
		var ok bool
		sparseIdx, ok = s.engine.Sparse.(*sparsevec.SparseIndex)
		if !ok {
			return fmt.Errorf("%w: sparse sidecar is already sealed and cannot be re-saved from Snapshot", ErrInvalidConfig)
		}
	}
	if s.engine.ColBERT != nil {
		var ok bool
		colIdx, ok = s.engine.ColBERT.(*colbert.Index)
		if !ok {
			return fmt.Errorf("%w: colbert sidecar is already sealed and cannot be re-saved from Snapshot", ErrInvalidConfig)
		}
	}
	if s.engine.Text != nil {
		var ok bool
		textIdx, ok = s.engine.Text.(*tin.Index)
		if !ok {
			return fmt.Errorf("%w: text sidecar is already sealed and cannot be re-saved from Snapshot", ErrInvalidConfig)
		}
		if opts.SealedV2 && textIdx.Analyzer() != tin.AnalyzerDefault {
			return fmt.Errorf("%w: sealed v2 text stream requires default analyzer", ErrInvalidConfig)
		}
	}

	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("corpus: create directory %q: %w", dir, err)
	}
	for _, name := range reservedCorpusFiles {
		p := filepath.Join(dir, name)
		_, err := os.Stat(p)
		if err == nil {
			return fmt.Errorf("%w: %s already exists", ErrDirNotEmpty, name)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("corpus: stat %q: %w", p, err)
		}
	}

	version := manifestFormatVersion
	if opts.SealedV2 {
		version = manifestFormatVersionV2
	}
	manifest := corpusManifest{
		Version:    version,
		Generation: s.generation,
	}
	if s.graph != nil {
		manifest.HasGraph = true
		manifest.GraphGeneration = s.graph.Generation()
	}

	if denseIdx != nil {
		if opts.SealedV2 {
			p := filepath.Join(dir, denseV2Filename)
			sealOpts := []hnsw.SealV2Option{hnsw.WithSealGeneration(s.generation)}
			if opts.HasTierACount {
				sealOpts = append(sealOpts, hnsw.WithSealTierACount(opts.TierACount))
			}
			if err := hnsw.SealV2(p, denseIdx, sealOpts...); err != nil {
				return fmt.Errorf("corpus: seal dense v2 sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, denseV2Filename)
			if err != nil {
				return fmt.Errorf("corpus: checksum dense v2 sidecar: %w", err)
			}
			entry.Format = sidecarFormatV2
			manifest.Dense = entry
		} else {
			p := filepath.Join(dir, denseFilename)
			if err := denseIdx.SaveToFile(p); err != nil {
				return fmt.Errorf("corpus: save dense sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, denseFilename)
			if err != nil {
				return fmt.Errorf("corpus: checksum dense sidecar: %w", err)
			}
			manifest.Dense = entry
		}
	}
	if sparseIdx != nil {
		if opts.SealedV2 {
			p := filepath.Join(dir, sparseV2Filename)
			sealOpts := []sparsevec.SealV2Option{sparsevec.WithSealGeneration(s.generation)}
			if opts.HasTierACount {
				sealOpts = append(sealOpts, sparsevec.WithSealTierACount(opts.TierACount))
			}
			if err := sparsevec.SealV2(p, sparseIdx, sealOpts...); err != nil {
				return fmt.Errorf("corpus: seal sparse v2 sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, sparseV2Filename)
			if err != nil {
				return fmt.Errorf("corpus: checksum sparse v2 sidecar: %w", err)
			}
			entry.Format = sidecarFormatV2
			manifest.Sparse = entry
		} else {
			p := filepath.Join(dir, sparseFilename)
			if err := sparseIdx.Save(p); err != nil {
				return fmt.Errorf("corpus: save sparse sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, sparseFilename)
			if err != nil {
				return fmt.Errorf("corpus: checksum sparse sidecar: %w", err)
			}
			manifest.Sparse = entry
		}
	}
	if colIdx != nil {
		if opts.SealedV2 {
			p := filepath.Join(dir, colbertV2Filename)
			sealOpts := []colbert.SealV2Option{colbert.WithSealGeneration(s.generation)}
			if opts.HasTierACount {
				sealOpts = append(sealOpts, colbert.WithSealTierACount(opts.TierACount))
			}
			if err := colbert.SealV2(p, colIdx, sealOpts...); err != nil {
				return fmt.Errorf("corpus: seal colbert v2 sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, colbertV2Filename)
			if err != nil {
				return fmt.Errorf("corpus: checksum colbert v2 sidecar: %w", err)
			}
			entry.Format = sidecarFormatV2
			manifest.ColBERT = entry
		} else {
			p := filepath.Join(dir, colbertFilename)
			if err := colIdx.Save(p); err != nil {
				return fmt.Errorf("corpus: save colbert sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, colbertFilename)
			if err != nil {
				return fmt.Errorf("corpus: checksum colbert sidecar: %w", err)
			}
			manifest.ColBERT = entry
		}
	}
	if textIdx != nil {
		if opts.SealedV2 {
			p := filepath.Join(dir, textStreamFilename)
			if err := writeStreamAtomic(p, func(w io.Writer) error {
				bw := bufio.NewWriterSize(w, 64<<10)
				if _, err := tin.WriteSealedStream(textIdx, bw); err != nil {
					return err
				}
				return bw.Flush()
			}); err != nil {
				return fmt.Errorf("corpus: save sealed text stream: %w", err)
			}
			entry, err := hashSidecarFile(p, textStreamFilename)
			if err != nil {
				return fmt.Errorf("corpus: checksum sealed text stream: %w", err)
			}
			entry.Format = sidecarFormatTinF
			manifest.Text = entry
		} else {
			data, err := textIdx.MarshalSnapshot()
			if err != nil {
				return fmt.Errorf("corpus: marshal text sidecar: %w", err)
			}
			p := filepath.Join(dir, textFilename)
			if err := writeFileAtomic(p, data); err != nil {
				return fmt.Errorf("corpus: save text sidecar: %w", err)
			}
			entry, err := hashSidecarFile(p, textFilename)
			if err != nil {
				return fmt.Errorf("corpus: checksum text sidecar: %w", err)
			}
			manifest.Text = entry
		}
	}
	if s.rangeIdx != nil {
		p := filepath.Join(dir, rangeFilename)
		if err := s.rangeIdx.SaveToFile(p); err != nil {
			return fmt.Errorf("corpus: save range sidecar: %w", err)
		}
		entry, err := hashSidecarFile(p, rangeFilename)
		if err != nil {
			return fmt.Errorf("corpus: checksum range sidecar: %w", err)
		}
		manifest.Range = entry
	}

	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("corpus: marshal manifest: %w", err)
	}
	raw = append(raw, '\n')
	if err := writeFileAtomic(filepath.Join(dir, manifestFilename), raw); err != nil {
		return fmt.Errorf("corpus: save manifest: %w", err)
	}
	return nil
}

// OpenDir loads a persisted corpus directory written by Snapshot.SaveDir or
// Snapshot.SaveDirWithOptions into an immutable Snapshot, verifying every
// declared sidecar's allowlisted filename, byte size, and SHA-256 digest
// before loading. Both legacy v1 sidecars and 64 KiB-aligned sealed v2 mmap
// sidecars (VHNSW002, VSPV002, VCOLB002, tinF) are supported cleanly.
//
// If OpenDir returns an error, any already-opened internal sidecar resources
// are unwound and closed, while caller-supplied opts.Graph and opts.Closers
// remain caller-owned (not closed). On success, ownership transfers to the
// returned Snapshot.
func OpenDir(dir string, opts OpenOptions) (*Snapshot, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
	}
	raw, err := os.ReadFile(filepath.Join(dir, manifestFilename))
	if err != nil {
		return nil, fmt.Errorf("corpus: read manifest: %w", err)
	}
	var manifest corpusManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCorruptManifest, err)
	}
	if manifest.Version != manifestFormatVersion && manifest.Version != manifestFormatVersionV2 {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptManifest, manifest.Version)
	}
	if opts.Graph != nil {
		wantGraphGen := manifest.Generation
		if manifest.HasGraph {
			wantGraphGen = manifest.GraphGeneration
		}
		if opts.Graph.Generation() != wantGraphGen {
			return nil, fmt.Errorf("%w: graph generation %d != expected %d",
				ErrInvalidConfig, opts.Graph.Generation(), wantGraphGen)
		}
	}

	var (
		denseSidecar  hybrid.DenseSearcher
		sparseSidecar hybrid.SparseSearcher
		colSidecar    hybrid.ColBERTReranker
		textSidecar   hybrid.TextSearcher
	)
	var rng *rangeidx.RangeIndex
	var openedClosers []io.Closer
	unwind := true
	defer func() {
		if !unwind {
			return
		}
		for i := len(openedClosers) - 1; i >= 0; i-- {
			_ = openedClosers[i].Close()
		}
	}()

	if manifest.Dense != nil {
		isV2, err := resolveSidecarIsV2(manifest.Version, manifest.Dense, denseFilename, denseV2Filename)
		if err != nil {
			return nil, err
		}
		if isV2 {
			p, err := verifyManifestSidecar(dir, manifest.Dense, denseV2Filename)
			if err != nil {
				return nil, err
			}
			idx, err := hnsw.OpenSealedV2(
				p,
				hnsw.WithVerifyFullSHA256(opts.VerifyFullSHA256),
				hnsw.WithPrewarm(opts.Prewarm),
				hnsw.WithMlock(opts.Mlock),
				hnsw.WithExpectedGeneration(manifest.Generation),
			)
			if err != nil {
				return nil, fmt.Errorf("%w: open dense v2 sidecar: %w", ErrCorruptManifest, err)
			}
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
			denseSidecar = idx
		} else {
			p, err := verifyManifestSidecar(dir, manifest.Dense, denseFilename)
			if err != nil {
				return nil, err
			}
			idx, err := hnsw.LoadFromFile(p)
			if err != nil {
				return nil, fmt.Errorf("%w: open dense sidecar: %w", ErrCorruptManifest, err)
			}
			denseSidecar = idx
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
		}
	}
	if manifest.Sparse != nil {
		isV2, err := resolveSidecarIsV2(manifest.Version, manifest.Sparse, sparseFilename, sparseV2Filename)
		if err != nil {
			return nil, err
		}
		if isV2 {
			p, err := verifyManifestSidecar(dir, manifest.Sparse, sparseV2Filename)
			if err != nil {
				return nil, err
			}
			idx, err := sparsevec.OpenSealedV2(
				p,
				sparsevec.WithVerifyFullSHA256(opts.VerifyFullSHA256),
				sparsevec.WithPrewarm(opts.Prewarm),
				sparsevec.WithMlock(opts.Mlock),
				sparsevec.WithExpectedGeneration(manifest.Generation),
			)
			if err != nil {
				return nil, fmt.Errorf("%w: open sparse v2 sidecar: %w", ErrCorruptManifest, err)
			}
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
			sparseSidecar = idx
		} else {
			p, err := verifyManifestSidecar(dir, manifest.Sparse, sparseFilename)
			if err != nil {
				return nil, err
			}
			idx, err := sparsevec.Open(p)
			if err != nil {
				return nil, fmt.Errorf("%w: open sparse sidecar: %w", ErrCorruptManifest, err)
			}
			sparseSidecar = idx
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
		}
	}
	if manifest.ColBERT != nil {
		isV2, err := resolveSidecarIsV2(manifest.Version, manifest.ColBERT, colbertFilename, colbertV2Filename)
		if err != nil {
			return nil, err
		}
		if isV2 {
			p, err := verifyManifestSidecar(dir, manifest.ColBERT, colbertV2Filename)
			if err != nil {
				return nil, err
			}
			idx, err := colbert.OpenSealedV2(
				p,
				colbert.WithVerifyFullSHA256(opts.VerifyFullSHA256),
				colbert.WithPrewarm(opts.Prewarm),
				colbert.WithMlock(opts.Mlock),
				colbert.WithExpectedGeneration(manifest.Generation),
			)
			if err != nil {
				return nil, fmt.Errorf("%w: open colbert v2 sidecar: %w", ErrCorruptManifest, err)
			}
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
			colSidecar = hybrid.NewSealedColBERTAdapter(idx)
		} else {
			p, err := verifyManifestSidecar(dir, manifest.ColBERT, colbertFilename)
			if err != nil {
				return nil, err
			}
			idx, err := colbert.Open(p)
			if err != nil {
				return nil, fmt.Errorf("%w: open colbert sidecar: %w", ErrCorruptManifest, err)
			}
			colSidecar = idx
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
		}
	}
	if manifest.Text != nil {
		isStream, err := resolveTextSidecarIsStream(manifest.Version, manifest.Text)
		if err != nil {
			return nil, err
		}
		if isStream {
			p, err := verifyManifestSidecar(dir, manifest.Text, textStreamFilename)
			if err != nil {
				return nil, err
			}
			f, err := os.Open(p)
			if err != nil {
				return nil, fmt.Errorf("%w: open text stream sidecar: %w", ErrCorruptManifest, err)
			}
			openedClosers = append(openedClosers, f)
			sr, err := tin.OpenSealedAt(f, manifest.Text.Size)
			if err != nil {
				return nil, fmt.Errorf("%w: open text stream sidecar: %w", ErrCorruptManifest, err)
			}
			textSidecar = tin.NewLayered(sr)
		} else {
			p, err := verifyManifestSidecar(dir, manifest.Text, textFilename)
			if err != nil {
				return nil, err
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return nil, fmt.Errorf("%w: read text sidecar: %w", ErrCorruptManifest, err)
			}
			idx, err := tin.UnmarshalSnapshot(data)
			if err != nil {
				return nil, fmt.Errorf("%w: open text sidecar: %w", ErrCorruptManifest, err)
			}
			textSidecar = idx
			if c := maybePtrCloser(idx); c != nil {
				openedClosers = append(openedClosers, c)
			}
		}
	}
	if manifest.Range != nil {
		p, err := verifyManifestSidecar(dir, manifest.Range, rangeFilename)
		if err != nil {
			return nil, err
		}
		idx, err := rangeidx.OpenRangeIndex(p)
		if err != nil {
			return nil, fmt.Errorf("%w: open range sidecar: %w", ErrCorruptManifest, err)
		}
		rng = idx
		if c := maybePtrCloser(idx); c != nil {
			openedClosers = append(openedClosers, c)
		}
	}

	eng := hybrid.NewEngine(denseSidecar, sparseSidecar, textSidecar, colSidecar)
	unwind = false
	return newSnapshot(manifest.Generation, eng, rng, opts.Graph, opts.Closers, opts.OnRelease, openedClosers), nil
}

func resolveSidecarIsV2(manifestVersion int, entry *sidecarManifestEntry, v1Name, v2Name string) (bool, error) {
	switch entry.Format {
	case sidecarFormatV2:
		return true, nil
	case sidecarFormatV1:
		return false, nil
	case "":
		if entry.File == v1Name {
			return false, nil
		}
		if manifestVersion == manifestFormatVersionV2 && entry.File == v2Name {
			return true, nil
		}
		return false, fmt.Errorf("%w: unexpected sidecar filename %q", ErrCorruptManifest, entry.File)
	default:
		return false, fmt.Errorf("%w: unsupported sidecar format %q", ErrCorruptManifest, entry.Format)
	}
}

func resolveTextSidecarIsStream(manifestVersion int, entry *sidecarManifestEntry) (bool, error) {
	switch entry.Format {
	case sidecarFormatTinF:
		return true, nil
	case sidecarFormatV1:
		return false, nil
	case "":
		if entry.File == textFilename {
			return false, nil
		}
		if manifestVersion == manifestFormatVersionV2 && entry.File == textStreamFilename {
			return true, nil
		}
		return false, fmt.Errorf("%w: unexpected text sidecar filename %q", ErrCorruptManifest, entry.File)
	default:
		return false, fmt.Errorf("%w: unsupported text sidecar format %q", ErrCorruptManifest, entry.Format)
	}
}

func validateManifestFile(name, expected string) error {
	if !filepath.IsLocal(name) || name != expected {
		return fmt.Errorf("%w: unexpected sidecar filename %q (want %q)", ErrCorruptManifest, name, expected)
	}
	return nil
}

func verifyManifestSidecar(dir string, entry *sidecarManifestEntry, expectedName string) (string, error) {
	if err := validateManifestFile(entry.File, expectedName); err != nil {
		return "", err
	}
	if entry.Size < 0 || len(entry.SHA256) != sha256.Size*2 {
		return "", fmt.Errorf("%w: invalid manifest metadata for %q", ErrCorruptManifest, expectedName)
	}
	p := filepath.Join(dir, expectedName)
	actual, err := hashSidecarFileChecked(p, expectedName, entry.Size)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrCorruptManifest, err)
	}
	if actual.Size != entry.Size {
		return "", fmt.Errorf("%w: %s size mismatch: got %d, want %d",
			ErrCorruptManifest, expectedName, actual.Size, entry.Size)
	}
	if actual.SHA256 != entry.SHA256 {
		return "", fmt.Errorf("%w: %s checksum mismatch", ErrCorruptManifest, expectedName)
	}
	return p, nil
}

func hashSidecarFile(path, name string) (*sidecarManifestEntry, error) {
	return hashSidecarFileChecked(path, name, -1)
}

func hashSidecarFileChecked(path, name string, expectedSize int64) (*sidecarManifestEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q is not a regular file", name)
	}
	if expectedSize >= 0 && info.Size() != expectedSize {
		return nil, fmt.Errorf("%s size mismatch: got %d, want %d", name, info.Size(), expectedSize)
	}

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return nil, err
	}
	return &sidecarManifestEntry{
		File:   name,
		Size:   n,
		SHA256: hex.EncodeToString(h.Sum(nil)),
	}, nil
}

func writeFileAtomic(path string, data []byte) error {
	return writeStreamAtomic(path, func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	})
}

func writeStreamAtomic(path string, writeFn func(io.Writer) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".corpus-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeFn(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false

	if runtime.GOOS != "windows" {
		d, err := os.Open(dir)
		if err != nil {
			return err
		}
		syncErr := d.Sync()
		closeErr := d.Close()
		if syncErr != nil {
			return syncErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
