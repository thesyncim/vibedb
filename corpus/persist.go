package corpus

import (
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
	manifestFormatVersion = 1
	manifestFilename      = "manifest.json"
	denseFilename         = "dense.vhnsw"
	sparseFilename        = "sparse.vspv"
	colbertFilename       = "colbert.vcolb"
	textFilename          = "text.vtin"
	rangeFilename         = "range.vrng"
)

var reservedCorpusFiles = []string{
	manifestFilename,
	denseFilename,
	sparseFilename,
	colbertFilename,
	textFilename,
	rangeFilename,
}

type sidecarManifestEntry struct {
	File   string `json:"file"`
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

// SaveDir persists all retrieval sidecars of s into dir using atomic file writes
// and writes manifest.json last with per-sidecar byte sizes and SHA-256 checksums.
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
	if !s.enter() {
		return ErrSnapshotClosed
	}
	defer s.Release()

	if dir == "" {
		return fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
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

	manifest := corpusManifest{
		Version:    manifestFormatVersion,
		Generation: s.generation,
	}
	if s.graph != nil {
		manifest.HasGraph = true
		manifest.GraphGeneration = s.graph.Generation()
	}

	if s.engine.Dense != nil {
		p := filepath.Join(dir, denseFilename)
		if err := s.engine.Dense.SaveToFile(p); err != nil {
			return fmt.Errorf("corpus: save dense sidecar: %w", err)
		}
		entry, err := hashSidecarFile(p, denseFilename)
		if err != nil {
			return fmt.Errorf("corpus: checksum dense sidecar: %w", err)
		}
		manifest.Dense = entry
	}
	if s.engine.Sparse != nil {
		p := filepath.Join(dir, sparseFilename)
		if err := s.engine.Sparse.Save(p); err != nil {
			return fmt.Errorf("corpus: save sparse sidecar: %w", err)
		}
		entry, err := hashSidecarFile(p, sparseFilename)
		if err != nil {
			return fmt.Errorf("corpus: checksum sparse sidecar: %w", err)
		}
		manifest.Sparse = entry
	}
	if s.engine.ColBERT != nil {
		p := filepath.Join(dir, colbertFilename)
		if err := s.engine.ColBERT.Save(p); err != nil {
			return fmt.Errorf("corpus: save colbert sidecar: %w", err)
		}
		entry, err := hashSidecarFile(p, colbertFilename)
		if err != nil {
			return fmt.Errorf("corpus: checksum colbert sidecar: %w", err)
		}
		manifest.ColBERT = entry
	}
	if s.engine.Text != nil {
		data, err := s.engine.Text.MarshalSnapshot()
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

// OpenDir loads a persisted corpus directory written by Snapshot.SaveDir into an
// immutable Snapshot, verifying every declared sidecar's allowlisted filename,
// byte size, and SHA-256 digest before loading.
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
	if manifest.Version != manifestFormatVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptManifest, manifest.Version)
	}
	if opts.Graph != nil {
		wantGraphGen := manifest.Generation
		if manifest.HasGraph {
			wantGraphGen = manifest.GraphGeneration
		}
		if opts.Graph.Generation() != wantGraphGen {
			return nil, fmt.Errorf("%w: graph generation %d != expected %d",
				ErrCorruptManifest, opts.Graph.Generation(), wantGraphGen)
		}
	}

	var eng hybrid.Engine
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
		p, err := verifyManifestSidecar(dir, manifest.Dense, denseFilename)
		if err != nil {
			return nil, err
		}
		idx, err := hnsw.LoadFromFile(p)
		if err != nil {
			return nil, fmt.Errorf("%w: open dense sidecar: %w", ErrCorruptManifest, err)
		}
		eng.Dense = idx
		if c := maybeCloser(idx); c != nil {
			openedClosers = append(openedClosers, c)
		}
	}
	if manifest.Sparse != nil {
		p, err := verifyManifestSidecar(dir, manifest.Sparse, sparseFilename)
		if err != nil {
			return nil, err
		}
		idx, err := sparsevec.Open(p)
		if err != nil {
			return nil, fmt.Errorf("%w: open sparse sidecar: %w", ErrCorruptManifest, err)
		}
		eng.Sparse = idx
		if c := maybeCloser(idx); c != nil {
			openedClosers = append(openedClosers, c)
		}
	}
	if manifest.ColBERT != nil {
		p, err := verifyManifestSidecar(dir, manifest.ColBERT, colbertFilename)
		if err != nil {
			return nil, err
		}
		idx, err := colbert.Open(p)
		if err != nil {
			return nil, fmt.Errorf("%w: open colbert sidecar: %w", ErrCorruptManifest, err)
		}
		eng.ColBERT = idx
		if c := maybeCloser(idx); c != nil {
			openedClosers = append(openedClosers, c)
		}
	}
	if manifest.Text != nil {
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
		eng.Text = idx
		if c := maybeCloser(idx); c != nil {
			openedClosers = append(openedClosers, c)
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
		if c := maybeCloser(idx); c != nil {
			openedClosers = append(openedClosers, c)
		}
	}

	unwind = false
	return newSnapshot(manifest.Generation, eng, rng, opts.Graph, opts.Closers, opts.OnRelease, openedClosers), nil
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
	actual, err := hashSidecarFile(p, expectedName)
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
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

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

	if _, err := tmp.Write(data); err != nil {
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
