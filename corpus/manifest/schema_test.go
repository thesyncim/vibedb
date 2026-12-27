package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestCanonicalManifestGoldenSHA256(t *testing.T) {
	t.Parallel()

	m := GenerationManifest{
		SchemaVersion:   SchemaVersion,
		Gen:             7,
		PublishedAtUnix: 1734172800,
		Base: ArtifactRef{
			ID:        "base-007",
			Path:      "base-007.seg",
			SHA256:    "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
			SizeBytes: 5,
		},
		Deltas: []DeltaRef{
			{
				ID:        "d-a-1",
				Path:      "deltas/a-1.bin",
				SHA256:    "486ea46224d1bb4fb680f34f7c9ad96a8f24ec88be73ea8e5a6c65260e9cb8a7",
				SizeBytes: 5,
				SourceTag: "feed-a",
				SeqFrom:   1,
				SeqTo:     10,
			},
		},
		Sidecars: []SidecarRef{
			{
				Name:      "records",
				Path:      "sidecars/records.vrec",
				SHA256:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
				SizeBytes: 0,
				SchemaTag: "VREC0001:v1",
			},
		},
		ShadowBitmap: &ArtifactRef{
			ID:        "shadow-007",
			Path:      "shadow-007.roar",
			SHA256:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			SizeBytes: 0,
		},
		LexStats: LexStats{
			DocCount:    1000,
			TotalTokens: 250000,
			AvgDocLen:   250.0,
			VocabSize:   12345,
		},
		Freshness: map[string]int64{
			"feed-b": 1734172750,
			"feed-a": 1734172700,
		},
	}

	got, err := m.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("ComputeManifestSHA256: %v", err)
	}
	// Frozen golden SHA-256 over the canonical manifest body bytes
	// (sorted freshness keys, deterministic field order, no ManifestSHA256).
	const wantGoldenSHA256 = "05ebec5e52e9936f90c4d488c574a6d0857abc4ca13bfec45285f6ce2b4e4305"
	if got != wantGoldenSHA256 {
		t.Fatalf("golden canonical SHA-256 drift:\ngot:  %s\nwant: %s", got, wantGoldenSHA256)
	}
	m.ManifestSHA256 = got
	raw, err := m.MarshalCanonical()
	if err != nil {
		t.Fatalf("MarshalCanonical: %v", err)
	}
	parsed, err := ParseManifestJSON(raw)
	if err != nil {
		t.Fatalf("ParseManifestJSON: %v", err)
	}
	if !manifestsEqual(parsed, &m) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", parsed, &m)
	}
}

func TestSchemaValidationDeltaOrderingAndUTF8(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	base := stageBase(t, dir, "base", "base.bin", []byte("base"))
	d1 := stageDelta(t, dir, "d1", "d1.bin", "feed-1", 1, 10, []byte("d1"))
	d2 := stageDelta(t, dir, "d2", "d2.bin", "feed-1", 10, 20, []byte("d2"))
	d3 := stageDelta(t, dir, "d3", "d3.bin", "feed-1", 11, 20, []byte("d3"))
	sc := stageSidecar(t, dir, "meta", "meta.vrec", "VREC0001", []byte("meta"))

	cases := []struct {
		name     string
		manifest GenerationManifest
		wantErr  error
	}{
		{
			name:     "unsupported schema version 2",
			manifest: GenerationManifest{SchemaVersion: 2, Gen: 1, Base: base},
			wantErr:  ErrUnsupportedVersion,
		},
		{
			name:     "negative published_at_unix",
			manifest: GenerationManifest{Gen: 1, PublishedAtUnix: -5, Base: base},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "overlapping deltas same source",
			manifest: GenerationManifest{Gen: 1, Base: base, Deltas: []DeltaRef{d1, d2}},
			wantErr:  ErrInvalidDeltaOrder,
		},
		{
			name:     "out-of-order deltas same source",
			manifest: GenerationManifest{Gen: 1, Base: base, Deltas: []DeltaRef{d3, d1}},
			wantErr:  ErrInvalidDeltaOrder,
		},
		{
			name: "inverted delta range SeqFrom > SeqTo",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Deltas: []DeltaRef{{
					ID: "inv", Path: "d1.bin", SHA256: d1.SHA256, SizeBytes: d1.SizeBytes,
					SourceTag: "feed-1", SeqFrom: 12, SeqTo: 10,
				}},
			},
			wantErr: ErrInvalidDeltaOrder,
		},
		{
			name: "duplicate delta id",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Deltas: []DeltaRef{
					d1,
					{
						ID: d1.ID, Path: d3.Path, SHA256: d3.SHA256, SizeBytes: d3.SizeBytes,
						SourceTag: "feed-2", SeqFrom: 1, SeqTo: 5,
					},
				},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "duplicate sidecar name",
			manifest: GenerationManifest{
				Gen:      1,
				Base:     base,
				Sidecars: []SidecarRef{sc, sc},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 sidecar names collapse guard",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{
					{Name: "\xff", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes},
					{Name: "\xfe", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes},
				},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 freshness keys collapse guard",
			manifest: GenerationManifest{
				Gen:       1,
				Base:      base,
				Freshness: map[string]int64{"\xff": 1, "\xfe": 2},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 base id",
			manifest: GenerationManifest{
				Gen:  1,
				Base: ArtifactRef{ID: "bad\xffid", Path: base.Path, SHA256: base.SHA256, SizeBytes: base.SizeBytes},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 schema_tag",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "meta", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes,
					SchemaTag: "v1\xff",
				}},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "sidecar control char in schema_tag",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "bad", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes,
					SchemaTag: "v1\x00bad",
				}},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "uppercase hex sha256",
			manifest: GenerationManifest{
				Gen: 1,
				Base: ArtifactRef{
					ID: "base", Path: base.Path, SHA256: strings.ToUpper(base.SHA256), SizeBytes: base.SizeBytes,
				},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name:     "negative size_bytes",
			manifest: GenerationManifest{Gen: 1, Base: ArtifactRef{ID: "base", Path: base.Path, SHA256: base.SHA256, SizeBytes: -1}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "lexstats NaN avg_doc_len",
			manifest: GenerationManifest{Gen: 1, Base: base, LexStats: LexStats{AvgDocLen: math.NaN()}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "lexstats +Inf avg_doc_len",
			manifest: GenerationManifest{Gen: 1, Base: base, LexStats: LexStats{AvgDocLen: math.Inf(1)}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "lexstats negative avg_doc_len",
			manifest: GenerationManifest{Gen: 1, Base: base, LexStats: LexStats{AvgDocLen: -0.5}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "freshness empty source key",
			manifest: GenerationManifest{Gen: 1, Base: base, Freshness: map[string]int64{"": 100}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "freshness negative timestamp",
			manifest: GenerationManifest{Gen: 1, Base: base, Freshness: map[string]int64{"feed-1": -1}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name: "intra-manifest conflicting refs for same path",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "conflict", Path: base.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes,
				}},
			},
			wantErr: ErrImmutableArtifactConflict,
		},
		{
			name: "intra-manifest case-folding path collision",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "casefold", Path: "BASE.bin", SHA256: base.SHA256, SizeBytes: base.SizeBytes,
				}},
			},
			wantErr: ErrInvalidManifest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := m.Publish(tc.manifest); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Publish(%s) = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	// Negative zero AvgDocLen must canonicalize identically to +0.0.
	negZero := GenerationManifest{
		SchemaVersion:   SchemaVersion,
		Gen:             1,
		PublishedAtUnix: 100,
		Base:            base,
		LexStats:        LexStats{AvgDocLen: math.Copysign(0, -1)},
	}
	posZero := negZero
	posZero.LexStats.AvgDocLen = 0
	s1, err := negZero.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("negZero hash: %v", err)
	}
	s2, err := posZero.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("posZero hash: %v", err)
	}
	if s1 != s2 {
		t.Fatalf("negative zero hash %s != positive zero hash %s", s1, s2)
	}

	for _, bad := range []string{
		"MANIFEST-0.json", "MANIFEST-01.json", "MANIFEST-+1.json",
		"MANIFEST-abc.json", "MANIFEST-.json", "manifest-1.json", "MANIFEST-1.json.bak",
	} {
		if g, ok := ParseManifestFilename(bad); ok {
			t.Fatalf("ParseManifestFilename(%q) = (%d, true), want false", bad, g)
		}
	}
	if g, ok := ParseManifestFilename("MANIFEST-42.json"); !ok || g != 42 {
		t.Fatalf("ParseManifestFilename(MANIFEST-42.json) = (%d, %v), want (42, true)", g, ok)
	}
}

func TestImmutabilityAcrossGenerationsAndCaseFoldSafety(t *testing.T) {
	t.Parallel()

	t.Run("overwriting live artifact path rejected on Publish", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		b1 := stageBase(t, dir, "b1", "base.bin", []byte("version one payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatalf("Publish(1): %v", err)
		}
		// Overwrite base.bin with different content (same length!) and attempt Publish(2).
		b2 := stageBase(t, dir, "b2", "base.bin", []byte("version two payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, ErrImmutableArtifactConflict) {
			t.Fatalf("Publish(2) mutated live path = %v, want ErrImmutableArtifactConflict", err)
		}
	})

	t.Run("case-folding path collision across live generations rejected on Publish", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		b1 := stageBase(t, dir, "b1", "Seg.bin", []byte("segment payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatalf("Publish(1): %v", err)
		}
		// Stage lowercase seg.bin (on case-sensitive FS this creates a second file; on APFS it's the same file).
		b2 := stageBase(t, dir, "b2", "seg.bin", []byte("segment payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, ErrInvalidManifest) {
			t.Fatalf("Publish(2) case-folding collision = %v, want ErrInvalidManifest", err)
		}
	})

	t.Run("GC os.SameFile protects aliased live artifact (case-insensitive or hardlink)", func(t *testing.T) {
		dir := t.TempDir()
		// Create a directory with Gen 1 referencing Seg.bin and Gen 2 referencing seg-live.bin
		// aliased to the SAME underlying inode (hardlink works identically on Linux, macOS, and Windows!).
		sha, sz := stageFile(t, dir, "seg-live.bin", []byte("shared inode bytes"))
		if err := os.Link(filepath.Join(dir, "seg-live.bin"), filepath.Join(dir, "Seg.bin")); err != nil {
			t.Fatalf("os.Link: %v", err)
		}

		writeRawManifest := func(gen uint64, path string) {
			gm := GenerationManifest{
				SchemaVersion:   SchemaVersion,
				Gen:             gen,
				PublishedAtUnix: 1700000000 + int64(gen),
				Base:            ArtifactRef{ID: fmt.Sprintf("b%d", gen), Path: path, SHA256: sha, SizeBytes: sz},
			}
			digest, err := gm.ComputeManifestSHA256()
			if err != nil {
				t.Fatal(err)
			}
			gm.ManifestSHA256 = digest
			raw, err := gm.MarshalCanonical()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, ManifestFilename(gen)), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeRawManifest(1, "Seg.bin")
		writeRawManifest(2, "seg-live.bin")
		if err := os.WriteFile(filepath.Join(dir, CurrentFilename), []byte("2\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		rep, err := m.CollectGarbage(1)
		if err != nil {
			t.Fatalf("CollectGarbage(1): %v", err)
		}
		if !slices.Equal(rep.RemovedGenerations, []uint64{1}) {
			t.Fatalf("RemovedGenerations = %v, want [1]", rep.RemovedGenerations)
		}
		if len(rep.RemovedArtifacts) != 0 {
			t.Fatalf("GC unlinked aliased live file: RemovedArtifacts = %v", rep.RemovedArtifacts)
		}
		if err := m.Verify(2); err != nil {
			t.Fatalf("Verify(2) after GC: %v", err)
		}
	})

	t.Run("GC os.SameFile protects Seg.bin vs seg.bin on case-insensitive FS", func(t *testing.T) {
		dir := t.TempDir()
		sha, sz := stageFile(t, dir, "Seg.bin", []byte("case-insensitive payload"))
		// Detect whether temp dir filesystem is case-insensitive.
		infoUpper, err1 := os.Lstat(filepath.Join(dir, "Seg.bin"))
		infoLower, err2 := os.Lstat(filepath.Join(dir, "seg.bin"))
		if err1 != nil || err2 != nil || !os.SameFile(infoUpper, infoLower) {
			t.Skip("filesystem is case-sensitive; covered by hardlink os.SameFile test")
		}

		writeRawManifest := func(gen uint64, path string) {
			gm := GenerationManifest{
				SchemaVersion:   SchemaVersion,
				Gen:             gen,
				PublishedAtUnix: 1700000000 + int64(gen),
				Base:            ArtifactRef{ID: fmt.Sprintf("b%d", gen), Path: path, SHA256: sha, SizeBytes: sz},
			}
			digest, err := gm.ComputeManifestSHA256()
			if err != nil {
				t.Fatal(err)
			}
			gm.ManifestSHA256 = digest
			raw, err := gm.MarshalCanonical()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, ManifestFilename(gen)), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeRawManifest(1, "Seg.bin")
		writeRawManifest(2, "seg.bin")
		if err := os.WriteFile(filepath.Join(dir, CurrentFilename), []byte("2\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		rep, err := m.CollectGarbage(1)
		if err != nil {
			t.Fatalf("CollectGarbage(1): %v", err)
		}
		if len(rep.RemovedArtifacts) != 0 {
			t.Fatalf("GC deleted case-folded live artifact: %v", rep.RemovedArtifacts)
		}
		if err := m.Verify(2); err != nil {
			t.Fatalf("Verify(2) after case-folded GC: %v", err)
		}
	})
}

func TestPathValidationSecurity(t *testing.T) {
	t.Parallel()

	badPaths := []string{
		"", ".", "..", "../escape.bin", "sub/../../escape.bin", "sub/../ok.bin",
		"./ok.bin", "a//b.bin", "a/", "/etc/passwd", `a\b.bin`, "C:foo.bin", `C:\foo.bin`,
		".hidden", ".tmp-123", "sub/.hidden", "CURRENT", "current",
		"MANIFEST-1.json", "manifest-99.json", ".manifest.lock", "partial.tmp",
		"CON", "nul.bin", "COM1.dat", "sub/LPT9",
		"bad\x00name.bin", "bad\nname.bin", "bad\xffutf8.bin", "trailing ", "trailing.",
	}
	for _, p := range badPaths {
		if err := ValidateRelativePath(p); !errors.Is(err, ErrUnsafePath) {
			t.Errorf("ValidateRelativePath(%q) = %v, want ErrUnsafePath", p, err)
		}
	}

	goodPaths := []string{
		"base-001.bin",
		"deltas/feed-a/seg-001.delta",
		"sidecars/records.vrec",
		"manifest_notes.dat",
	}
	for _, p := range goodPaths {
		if err := ValidateRelativePath(p); err != nil {
			t.Errorf("ValidateRelativePath(%q) unexpected err: %v", p, err)
		}
	}

	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "asdir"), 0o750); err != nil {
		t.Fatalf("mkdir asdir: %v", err)
	}
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()
	_, err := m.Publish(GenerationManifest{
		Gen: 1,
		Base: ArtifactRef{
			ID: "dir-artifact", Path: "asdir", SHA256: strings.Repeat("a", 64), SizeBytes: 0,
		},
	})
	if !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("Publish directory as artifact = %v, want ErrUnsafePath", err)
	}
}

func TestAppendCanonicalBodyJSONMatchesMarshal(t *testing.T) {
	digest := strings.Repeat("b", 64)
	cases := []struct {
		name   string
		m      *GenerationManifest
		wantOK bool
	}{
		{
			name: "empty_tables",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           1,
				Base:          ArtifactRef{ID: "base", Path: "base/b.bin", SHA256: digest, SizeBytes: 12},
			},
			wantOK: true,
		},
		{
			name: "full_manifest_unsorted_freshness",
			m: &GenerationManifest{
				SchemaVersion:   SchemaVersion,
				Gen:             7,
				PublishedAtUnix: 1700000000,
				Base:            ArtifactRef{ID: "base-0", Path: "base/b.bin", SHA256: digest, SizeBytes: 4096},
				Deltas: []DeltaRef{
					{ID: "d-1", Path: "deltas/d1.vdelta", SHA256: digest, SizeBytes: 100, SourceTag: "src-a", SeqFrom: 1, SeqTo: 5},
					{ID: "d-2", Path: "deltas/d2.vdelta", SHA256: digest, SizeBytes: 200, SourceTag: "src-b", SeqFrom: 10, SeqTo: 12},
				},
				Sidecars: []SidecarRef{
					{Name: "lex", Path: "sidecars/lex.vlxs", SHA256: digest, SizeBytes: 512, SchemaTag: "v1"},
				},
				ShadowBitmap: &ArtifactRef{ID: "sh-1", Path: "shadow/s.bin", SHA256: digest, SizeBytes: 64},
				LexStats:     LexStats{DocCount: 42, TotalTokens: 999, AvgDocLen: 23.785714285714285, VocabSize: 300},
				Freshness:    map[string]int64{"z": 3, "a": 1, "m": 2},
				Rollback:     &RollbackMeta{RollbackOf: 3, TargetManifestSHA256: digest},
			},
			wantOK: true,
		},
		{
			name: "neg_zero_float",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           2,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: math.Copysign(0, -1)},
			},
			wantOK: true,
		},
		{
			name: "boundary_floats_fast_low",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           3,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e-6},
			},
			wantOK: true,
		},
		{
			name: "boundary_floats_fast_high",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           4,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e20},
			},
			wantOK: true,
		},
		{
			name: "fallback_tiny_float",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           5,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e-7},
			},
			wantOK: false,
		},
		{
			name: "fallback_huge_float",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           6,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e21},
			},
			wantOK: false,
		},
		{
			name: "fallback_html_escape",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           8,
				Base:          ArtifactRef{ID: "base<1>", Path: "b", SHA256: digest},
			},
			wantOK: false,
		},
		{
			name: "fallback_non_ascii_key",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           9,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				Freshness:     map[string]int64{"\xff": 1},
			},
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf [2048]byte
			got, ok := appendCanonicalBodyJSON(buf[:0], tc.m)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			want, err := json.Marshal(tc.m.canonicalBody())
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			if ok && string(got) != string(want) {
				t.Fatalf("mismatch:\ngot:  %s\nwant: %s", got, want)
			}
		})
	}
}
