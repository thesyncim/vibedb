package compact

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/corpus/manifest"
	"github.com/thesyncim/vibedb/corpus/recfile"
)

const (
	// DefaultArtifactDir is the subdirectory of the manifest directory that
	// receives compaction artifacts.
	DefaultArtifactDir = "compact"

	// TempPrefix marks temporary files written while staging artifacts.
	TempPrefix = ".tmp-compact-"

	// Sidecar names and schema tags used in candidate manifests.
	StatsSidecarName        = "lexstats"
	StatsSidecarSchemaTag   = "VLXS0001"
	RemapSidecarName        = "ordinal-remap"
	GraveyardSidecarName    = "graveyard"
	GraveyardSidecarSchema  = "VREC0001:graveyard:v1"
	spaceFactorNumerator    = 6 // free space must be at least 6/5 = 1.2x the output
	spaceFactorDenominator  = 5
	planDigestNameHexLength = 16
)

// freeBytesFunc is replaced only by white-box tests.
var freeBytesFunc = freeBytes

// Preflight checks that the filesystem containing dir has room for a
// compaction: at least 1.2 times estimatedOutputBytes plus reserveBytes must
// be available. reserveBytes is headroom that must stay free afterwards for
// writes that may never fail for lack of space. On platforms where free space
// cannot be measured the check is skipped.
func Preflight(dir string, estimatedOutputBytes, reserveBytes uint64) error {
	free, known, err := freeBytesFunc(dir)
	if err != nil {
		return fmt.Errorf("compact: measure free space in %q: %w", dir, err)
	}
	if !known {
		return nil
	}
	need := estimatedOutputBytes / spaceFactorDenominator * spaceFactorNumerator
	if rem := estimatedOutputBytes % spaceFactorDenominator; rem != 0 {
		need += (rem*spaceFactorNumerator + spaceFactorDenominator - 1) / spaceFactorDenominator
	}
	if need < estimatedOutputBytes || need > math.MaxUint64-reserveBytes {
		return fmt.Errorf("%w: required size overflows", ErrInsufficientSpace)
	}
	need += reserveBytes
	if free < need {
		return fmt.Errorf("%w: %d bytes free in %q, need %d (1.2 x %d output + %d reserve)",
			ErrInsufficientSpace, free, dir, need, estimatedOutputBytes, reserveBytes)
	}
	return nil
}

// StageOptions configures StageBaseCompaction and StageDeltaCompaction.
type StageOptions struct {
	// ArtifactDir is the clean relative subdirectory of the manifest directory
	// that receives the artifacts (default DefaultArtifactDir).
	ArtifactDir string
	// ReserveBytes is free space that must remain after the output is written.
	ReserveBytes uint64
	// ExtraSidecars are added to the candidate manifest. A base compaction
	// changes every ordinal, so it carries over no sidecar of the parent
	// generation on its own; list here the ones that are valid for the
	// candidate.
	ExtraSidecars []manifest.SidecarRef
}

// StagedCompaction describes a staged compaction candidate.
type StagedCompaction struct {
	// Candidate is the staged candidate manifest. It is NOT published: promote
	// it with Manager.PublishStaged only after it passed the equivalence gate.
	Candidate *manifest.StagedCandidate
	// Artifacts lists the relative paths written (or reused) for the candidate.
	Artifacts []string
	// OutputBytes is the total size of those artifacts.
	OutputBytes uint64
}

func (o StageOptions) artifactDir() (string, error) {
	dir := o.ArtifactDir
	if dir == "" {
		dir = DefaultArtifactDir
	}
	if err := manifest.ValidateRelativePath(dir + "/artifact"); err != nil {
		return "", fmt.Errorf("%w: artifact directory %q: %w", ErrInvalidOptions, dir, err)
	}
	return dir, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
}

func tempPath(dir string) (string, error) {
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", fmt.Errorf("compact: generate temp suffix: %w", err)
	}
	return filepath.Join(dir, TempPrefix+hex.EncodeToString(rnd[:])), nil
}

// publishTemp atomically gives the fully synced temporary file tmp its final
// name without ever replacing an existing file. An existing file with the
// same content is kept (an earlier, interrupted run already produced it); one
// with different content fails with ErrArtifactConflict.
func publishTemp(tmp, final string) error {
	defer func() { _ = os.Remove(tmp) }()
	err := os.Link(tmp, final)
	if errors.Is(err, os.ErrExist) {
		info, lerr := os.Lstat(final)
		if lerr != nil {
			return lerr
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %q is not a regular file", ErrArtifactConflict, final)
		}
		want, wantSize, herr := manifest.HashFile(tmp)
		if herr != nil {
			return herr
		}
		if info.Size() != wantSize {
			return fmt.Errorf("%w: %q", ErrArtifactConflict, final)
		}
		got, gotSize, herr := manifest.HashFile(final)
		if herr != nil {
			return herr
		}
		if gotSize != wantSize || got != want {
			return fmt.Errorf("%w: %q", ErrArtifactConflict, final)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("compact: publish %q: %w", final, err)
	}
	return syncDir(filepath.Dir(final))
}

// writeArtifact writes data to final through a temporary file and a full sync.
func writeArtifact(final string, data []byte) error {
	tmp, err := tempPath(filepath.Dir(final))
	if err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("compact: create temp file: %w", err)
	}
	_, werr := f.Write(data)
	// On darwin File.Sync issues F_FULLFSYNC, flushing the drive write cache.
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("compact: write %q: %w", final, err)
	}
	return publishTemp(tmp, final)
}

// writeRecordArtifact writes a record file produced by write to final.
func writeRecordArtifact(final string, write func(tmp string) error) error {
	tmp, err := tempPath(filepath.Dir(final))
	if err != nil {
		return err
	}
	if err := write(tmp); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("compact: write %q: %w", final, err)
	}
	return publishTemp(tmp, final)
}

func saturatingAdd64(a, b uint64) uint64 {
	sum, carry := bits.Add64(a, b, 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return sum
}

func recordFileBytes(records, recordSize uint64) uint64 {
	hi, lo := bits.Mul64(records, recordSize)
	if hi != 0 {
		return math.MaxUint64
	}
	return saturatingAdd64(recfile.HeaderSize, lo)
}

// SweepOrphanTemps removes temporary staging files in dir that are older than
// olderThan and returns how many were removed. A temporary file can belong to
// a staging call that is still running in another process, so the age gate
// must exceed the longest expected staging time, and only the process that
// owns the manifest directory's writer lock should sweep.
func SweepOrphanTemps(dir string, olderThan time.Duration) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	removed := 0
	cutoff := time.Now().Add(-olderThan)
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), TempPrefix) {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || info.ModTime().After(cutoff) {
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
		removed++
	}
	if removed > 0 {
		if err := syncDir(dir); err != nil {
			return removed, err
		}
	}
	return removed, nil
}

type stager struct {
	mgr       *manifest.Manager
	parent    *manifest.GenerationManifest
	relDir    string
	absDir    string
	artifacts []string
	bytes     uint64
}

func newStager(mgr *manifest.Manager, opts StageOptions, estimate uint64) (*stager, error) {
	if mgr == nil {
		return nil, fmt.Errorf("%w: nil manifest manager", ErrInvalidOptions)
	}
	relDir, err := opts.artifactDir()
	if err != nil {
		return nil, err
	}
	parent, err := mgr.Latest()
	if err != nil {
		return nil, fmt.Errorf("compact: read parent generation: %w", err)
	}
	if parent.Gen == math.MaxUint64 {
		return nil, fmt.Errorf("%w: generation counter exhausted", ErrInvalidOptions)
	}
	absDir := filepath.Join(mgr.Dir(), filepath.FromSlash(relDir))
	if err := os.MkdirAll(absDir, 0o750); err != nil {
		return nil, fmt.Errorf("compact: create artifact directory: %w", err)
	}
	if err := Preflight(absDir, estimate, opts.ReserveBytes); err != nil {
		return nil, err
	}
	return &stager{mgr: mgr, parent: parent, relDir: relDir, absDir: absDir}, nil
}

func (s *stager) rel(name string) string { return path.Join(s.relDir, name) }

func (s *stager) abs(name string) string { return filepath.Join(s.absDir, name) }

func (s *stager) note(name string) error {
	info, err := os.Lstat(s.abs(name))
	if err != nil {
		return err
	}
	s.artifacts = append(s.artifacts, s.rel(name))
	s.bytes += uint64(info.Size())
	return nil
}

func (s *stager) image(name string, data []byte) error {
	if err := writeArtifact(s.abs(name), data); err != nil {
		return err
	}
	return s.note(name)
}

func (s *stager) records(name string, write func(tmp string) error) error {
	if err := writeRecordArtifact(s.abs(name), write); err != nil {
		return err
	}
	return s.note(name)
}

func (s *stager) stage(cand manifest.GenerationManifest) (*StagedCompaction, error) {
	staged, err := s.mgr.StageCandidate(cand)
	if err != nil {
		return nil, fmt.Errorf("compact: stage candidate manifest: %w", err)
	}
	return &StagedCompaction{Candidate: staged, Artifacts: s.artifacts, OutputBytes: s.bytes}, nil
}

func nameSuffix(planDigest string) (string, error) {
	if len(planDigest) < planDigestNameHexLength {
		return "", fmt.Errorf("%w: result carries no plan digest", ErrInvalidOptions)
	}
	return planDigest[:planDigestNameHexLength], nil
}

// StageBaseCompaction durably writes the artifacts of a base compaction into
// the manifest directory and stages a candidate manifest for generation
// CurrentGen()+1, which res.BaseGen must equal.
//
// The sequence is: free-space preflight (1.2 times the output plus
// opts.ReserveBytes), then each artifact through a temporary file, a full
// sync, and an exclusive link to its final name, then Manager.StageCandidate.
// Artifact names derive from the plan digest, so repeating an interrupted call
// reuses what was already written, and a name collision with different content
// fails with ErrArtifactConflict.
//
// The candidate references the compacted base, no deltas, the lexical
// statistics, the ordinal remap, and the graveyard. It is never published
// here: the caller runs VerifyCompactionEquivalence on the staged artifacts
// and only then calls Manager.PublishStaged.
func StageBaseCompaction(mgr *manifest.Manager, res *BaseResult, opts StageOptions) (*StagedCompaction, error) {
	if res == nil || res.Remap == nil {
		return nil, fmt.Errorf("%w: nil base compaction result", ErrInvalidOptions)
	}
	suffix, err := nameSuffix(res.PlanDigest)
	if err != nil {
		return nil, err
	}
	estimate := saturatingAdd64(
		saturatingAdd64(uint64(len(res.Segment)), uint64(len(res.Stats))),
		saturatingAdd64(
			recordFileBytes(saturatingAdd64(uint64(res.Remap.Len()), 1), RemapRecordSize),
			recordFileBytes(uint64(len(res.Graveyard)), 8),
		),
	)
	s, err := newStager(mgr, opts, estimate)
	if err != nil {
		return nil, err
	}
	if res.BaseGen != s.parent.Gen+1 {
		return nil, fmt.Errorf("%w: compacted base is generation %d, the next generation is %d",
			ErrInvalidOptions, res.BaseGen, s.parent.Gen+1)
	}
	gen := strconv.FormatUint(res.BaseGen, 10)
	baseName := "base-" + gen + "-" + suffix + ".vdelta"
	statsName := "lexstats-" + gen + "-" + suffix + ".vlxs"
	remapName := "remap-" + strconv.FormatUint(res.SourceBaseGen, 10) + "-" + gen + "-" + suffix + ".vrec"
	graveName := "graveyard-" + gen + "-" + suffix + ".vrec"

	if err := s.image(baseName, res.Segment); err != nil {
		return nil, err
	}
	if err := s.image(statsName, res.Stats); err != nil {
		return nil, err
	}
	if err := s.records(remapName, res.Remap.WriteFile); err != nil {
		return nil, err
	}
	if err := s.records(graveName, func(tmp string) error { return WriteGraveyardFile(tmp, res.Graveyard) }); err != nil {
		return nil, err
	}

	dir := mgr.Dir()
	base, err := manifest.NewArtifactRef(dir, "base-"+gen, s.rel(baseName))
	if err != nil {
		return nil, err
	}
	stats, err := manifest.NewSidecarRef(dir, StatsSidecarName, s.rel(statsName), StatsSidecarSchemaTag)
	if err != nil {
		return nil, err
	}
	remap, err := manifest.NewSidecarRef(dir, RemapSidecarName, s.rel(remapName),
		RemapSidecarSchemaTag(res.SourceBaseGen, res.BaseGen))
	if err != nil {
		return nil, err
	}
	grave, err := manifest.NewSidecarRef(dir, GraveyardSidecarName, s.rel(graveName), GraveyardSidecarSchema)
	if err != nil {
		return nil, err
	}
	return s.stage(manifest.GenerationManifest{
		Gen:      res.BaseGen,
		Base:     base,
		Sidecars: append([]manifest.SidecarRef{stats, remap, grave}, opts.ExtraSidecars...),
		LexStats: manifest.LexStats{
			DocCount:    res.StatsSummary.DocCount,
			TotalTokens: res.StatsSummary.TotalTokens,
			AvgDocLen:   res.StatsSummary.AvgDocLen,
			VocabSize:   res.StatsSummary.VocabSize,
		},
		Freshness: maps.Clone(s.parent.Freshness),
	})
}

// StageDeltaCompaction durably writes the artifacts of a delta compaction and
// stages a candidate manifest for generation CurrentGen()+1 in which the
// merged segment replaces every delta of the current generation.
//
// The current generation's deltas must be exactly the res.MergedSegments
// segments that were merged and must share one source tag; the merged delta
// covers their combined sequence interval. The base, the shadow bitmap, and
// every sidecar except the lexical statistics are carried over unchanged,
// because a delta compaction changes no ordinal.
//
// Preflight, atomic writes, resumption, and the rule that nothing is published
// here are as in StageBaseCompaction.
func StageDeltaCompaction(mgr *manifest.Manager, res *DeltaResult, opts StageOptions) (*StagedCompaction, error) {
	if res == nil {
		return nil, fmt.Errorf("%w: nil delta compaction result", ErrInvalidOptions)
	}
	suffix, err := nameSuffix(res.PlanDigest)
	if err != nil {
		return nil, err
	}
	s, err := newStager(mgr, opts, uint64(len(res.Segment))+uint64(len(res.Stats)))
	if err != nil {
		return nil, err
	}
	parent := s.parent
	if len(parent.Deltas) == 0 || len(parent.Deltas) != res.MergedSegments {
		return nil, fmt.Errorf("%w: the current generation has %d deltas, the result merged %d segments",
			ErrInvalidOptions, len(parent.Deltas), res.MergedSegments)
	}
	first, last := parent.Deltas[0], parent.Deltas[len(parent.Deltas)-1]
	for _, d := range parent.Deltas {
		if d.SourceTag != first.SourceTag {
			return nil, fmt.Errorf("%w: the current generation mixes delta source tags %q and %q",
				ErrInvalidOptions, first.SourceTag, d.SourceTag)
		}
	}
	id := strconv.FormatUint(res.BaseGen, 10) + "-" + strconv.FormatUint(res.DeltaSeq, 10)
	deltaName := "delta-" + id + "-" + suffix + ".vdelta"
	statsName := "lexstats-" + id + "-" + suffix + ".vlxs"
	if err := s.image(deltaName, res.Segment); err != nil {
		return nil, err
	}
	if err := s.image(statsName, res.Stats); err != nil {
		return nil, err
	}

	dir := mgr.Dir()
	merged, err := manifest.NewDeltaRef(dir, "compacted-"+id, s.rel(deltaName), first.SourceTag, first.SeqFrom, last.SeqTo)
	if err != nil {
		return nil, err
	}
	stats, err := manifest.NewSidecarRef(dir, StatsSidecarName, s.rel(statsName), StatsSidecarSchemaTag)
	if err != nil {
		return nil, err
	}
	sidecars := []manifest.SidecarRef{stats}
	for _, sc := range parent.Sidecars {
		if sc.Name != StatsSidecarName {
			sidecars = append(sidecars, sc)
		}
	}
	return s.stage(manifest.GenerationManifest{
		Gen:          parent.Gen + 1,
		Base:         parent.Base,
		Deltas:       []manifest.DeltaRef{merged},
		Sidecars:     append(sidecars, opts.ExtraSidecars...),
		ShadowBitmap: parent.ShadowBitmap,
		LexStats: manifest.LexStats{
			DocCount:    res.StatsSummary.DocCount,
			TotalTokens: res.StatsSummary.TotalTokens,
			AvgDocLen:   res.StatsSummary.AvgDocLen,
			VocabSize:   res.StatsSummary.VocabSize,
		},
		Freshness: maps.Clone(parent.Freshness),
	})
}
