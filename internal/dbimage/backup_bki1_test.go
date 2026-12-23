package dbimage

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/backupimage"
)

func makeBenchDBImageBytes(rows int) []byte {
	var buf bytes.Buffer
	buf.Grow(rows * 120)
	countries := []string{"US", "DE", "FR", "BR", "JP", "GB"}
	currencies := []string{"USD", "EUR", "EUR", "BRL", "JPY", "GBP"}
	for i := range rows {
		fmt.Fprintf(&buf, `{"id":%d,"country":"%s","currency":"%s","tier":"enterprise","status":"ok","amount":%d,"note":"standard order payload"}`+"\n",
			i, countries[i%len(countries)], currencies[i%len(currencies)], 100+(i%500))
	}
	return buf.Bytes()
}

func TestBKI1PackRestoreFailClosedAndZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"compressible_json", makeBenchDBImageBytes(4096)},
		{"random_incompressible", func() []byte {
			b := make([]byte, 128<<10+37)
			_, _ = rand.Read(b)
			return b
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := filepath.Join(dir, tc.name+".db")
			bki := filepath.Join(dir, tc.name+".bki1")
			dst := filepath.Join(dir, tc.name+".restored")
			if err := os.WriteFile(src, tc.data, 0o600); err != nil {
				t.Fatal(err)
			}
			wantSum := sha256.Sum256(tc.data)
			stats, gotSum, err := PackBKI1(src, bki, backupimage.Options{})
			if err != nil {
				t.Fatalf("PackBKI1: %v", err)
			}
			if gotSum != wantSum {
				t.Fatal("pack digest mismatch")
			}
			if tc.name == "compressible_json" && stats.Ratio() < 5 {
				t.Fatalf("expected >=5x ratio on compressible JSON, got %.2fx", stats.Ratio())
			}
			rStats, rSum, err := RestoreBKI1(bki, dst, wantSum)
			if err != nil {
				t.Fatalf("RestoreBKI1: %v", err)
			}
			if rSum != wantSum || rStats.RawBytes != uint64(len(tc.data)) {
				t.Fatalf("restore mismatch: sumOK=%v raw=%d want=%d", rSum == wantSum, rStats.RawBytes, len(tc.data))
			}
			got, err := os.ReadFile(dst)
			if err != nil || !bytes.Equal(got, tc.data) {
				t.Fatal("restored bytes mismatch")
			}

			// File.PackBKI1 + File.InstallFromBKI1
			img := File{Path: src, Digest: wantSum}
			bki2 := filepath.Join(dir, tc.name+".file.bki1")
			dst2 := filepath.Join(dir, tc.name+".file.restored")
			if _, err := img.PackBKI1(bki2, backupimage.Options{}); err != nil {
				t.Fatalf("File.PackBKI1: %v", err)
			}
			if _, err := img.InstallFromBKI1(bki2, dst2, nil); err != nil {
				t.Fatalf("File.InstallFromBKI1: %v", err)
			}
			// Idempotent reuse when dst matches.
			if _, err := img.InstallFromBKI1(bki2, dst2, nil); err != nil {
				t.Fatalf("File.InstallFromBKI1 reuse: %v", err)
			}
			// Conflicting dst must be refused.
			if err := os.WriteFile(dst2, []byte("conflict"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := img.InstallFromBKI1(bki2, dst2, nil); err == nil {
				t.Fatal("expected conflicting destination refusal")
			}
		})
	}

	// Fail-closed corruption, truncation, trailing bytes, digest mismatch, symlink.
	src := filepath.Join(dir, "fc.db")
	bki := filepath.Join(dir, "fc.bki1")
	dst := filepath.Join(dir, "fc.restored")
	raw := makeBenchDBImageBytes(2048)
	if err := os.WriteFile(src, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	_, sum, err := PackBKI1(src, bki, backupimage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	goodArchive, err := os.ReadFile(bki)
	if err != nil {
		t.Fatal(err)
	}
	sentinel := []byte("keep-intact")
	if err := os.WriteFile(dst, sentinel, 0o600); err != nil {
		t.Fatal(err)
	}

	badFlip := append([]byte(nil), goodArchive...)
	badFlip[len(badFlip)/2] ^= 0xff
	for name, payload := range map[string][]byte{
		"bitflip":  badFlip,
		"trunc":    goodArchive[:len(goodArchive)-5],
		"trailing": append(append([]byte(nil), goodArchive...), 0x42),
	} {
		bp := filepath.Join(dir, name+".bki1")
		if err := os.WriteFile(bp, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := RestoreBKI1(bp, dst, sum); err == nil {
			t.Fatalf("%s: expected fail-closed error", name)
		}
		if got, _ := os.ReadFile(dst); !bytes.Equal(got, sentinel) {
			t.Fatalf("%s: modified existing destination on failure", name)
		}
	}
	badSum := sum
	badSum[0] ^= 1
	if _, _, err := RestoreBKI1(bki, dst, badSum); err == nil {
		t.Fatal("expected digest mismatch error")
	}
	if got, _ := os.ReadFile(dst); !bytes.Equal(got, sentinel) {
		t.Fatal("digest mismatch modified destination")
	}
	if runtime.GOOS != "windows" {
		link := filepath.Join(dir, "link.db")
		if err := os.Symlink(src, link); err == nil {
			if _, _, err := StreamBKI1(io.Discard, link, backupimage.Options{}); err == nil {
				t.Fatal("expected symlink refusal")
			}
		}
	}

	// Zero-alloc warm gate on PackBKI1Into / UnpackBKI1Into.
	packed := make([]byte, 0, len(raw)+4096)
	out := make([]byte, 0, len(raw))
	packed, _, err = PackBKI1Into(packed[:0], raw)
	if err != nil {
		t.Fatal(err)
	}
	out, _, err = UnpackBKI1Into(out[:0], packed)
	if err != nil || !bytes.Equal(out, raw) {
		t.Fatal("UnpackBKI1Into parity failed")
	}
	if a := testing.AllocsPerRun(50, func() {
		var e error
		packed, _, e = PackBKI1Into(packed[:0], raw)
		if e != nil {
			t.Fatal(e)
		}
		out, _, e = UnpackBKI1Into(out[:0], packed)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("warm PackBKI1Into+UnpackBKI1Into allocs = %.2f, want 0", a)
	}
}

func BenchmarkDBImageBKI1(b *testing.B) {
	raw := makeBenchDBImageBytes(16384)
	packed := make([]byte, 0, len(raw)+4096)
	var stats backupimage.StreamStats
	var err error
	packed, stats, err = PackBKI1Into(packed[:0], raw)
	if err != nil {
		b.Fatal(err)
	}
	out := make([]byte, 0, len(raw))

	b.Run("raw_copy", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		b.ReportMetric(1.0, "ratio")
		b.ReportAllocs()
		for b.Loop() {
			out = append(out[:0], raw...)
		}
	})
	b.Run("bki1_pack", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		for b.Loop() {
			var e error
			packed, _, e = PackBKI1Into(packed[:0], raw)
			if e != nil {
				b.Fatal(e)
			}
		}
		b.ReportMetric(stats.Ratio(), "ratio")
		b.ReportMetric(float64(len(packed)), "stored_B")
	})
	b.Run("bki1_unpack", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		for b.Loop() {
			var e error
			out, _, e = UnpackBKI1Into(out[:0], packed)
			if e != nil {
				b.Fatal(e)
			}
		}
		b.ReportMetric(stats.Ratio(), "ratio")
	})
}
