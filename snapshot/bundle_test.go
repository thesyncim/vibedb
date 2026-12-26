package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestSnapshotBundle(t *testing.T) {
	src := t.TempDir()
	body := bytes.Repeat([]byte{77}, snapshotBlock+1)
	sum := sha256.Sum256(body)
	empty := sha256.Sum256(nil)
	for h, b := range map[[32]byte][]byte{sum: body, empty: nil} {
		if err := os.WriteFile(filepath.Join(src, blobName(h)), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(snapshotManifest{1, manifestFiles{{"data.vdb", sum}, {"x.vjc", sum}, {"y.vjc", empty}}})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	id := hex.EncodeToString(digest[:])
	if err = publishSnapshot(src, id, raw); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	if err = serveBundle(t.Context(), w, src); err != nil {
		t.Fatal(err)
	}
	valid := w.Body.Bytes()
	if len(valid) != 68+len(raw)+16+len(body) {
		t.Fatal("expected one copy of each unique object")
	}
	check := func(t *testing.T, b []byte, fence func(string) error) {
		t.Helper()
		root := t.TempDir()
		if _, err := receiveBundle(t.Context(), bytes.NewReader(b), root, filepath.Join(root, ".incoming"), fence); err == nil {
			t.Fatal("invalid bundle published")
		}
		if _, err := os.Stat(filepath.Join(root, "CURRENT")); !os.IsNotExist(err) {
			t.Fatal("head advanced", err)
		}
	}
	check(t, valid[:len(valid)-1], nil)
	check(t, append(bytes.Clone(valid), 0), nil)
	check(t, valid, func(string) error { return errors.New("lost ownership") })
	for _, i := range []int{0, 64, 68, 68 + len(raw), len(valid) - 1} {
		corrupt := bytes.Clone(valid)
		if i == 64 {
			binary.LittleEndian.PutUint32(corrupt[64:], manifestLimit+1)
		} else {
			corrupt[i] ^= 1
		}
		check(t, corrupt, nil)
	}
	for _, legacy := range []bool{false, true} {
		var requests atomic.Int32
		handler := Handler(src, "key")
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if legacy {
				r.URL.RawQuery = ""
			}
			handler.ServeHTTP(w, r)
		}))
		peer := snapshotPeer{ts.URL, "key", ts.Client()}
		root := t.TempDir()
		got, err := peer.pull(t.Context(), root)
		ts.Close()
		if err != nil || got != id {
			t.Fatal(got, err)
		}
		if (requests.Load() == 1) == legacy {
			t.Fatalf("legacy=%v requests=%d", legacy, requests.Load())
		}
	}
}

func TestSnapshotBundleResume(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	id := snapshotTestVersion(t, src, []byte("verified"))
	rec := httptest.NewRecorder()
	if err := serveBundle(t.Context(), rec, src); err != nil {
		t.Fatal(err)
	}
	if _, err := receiveBundle(t.Context(), rec.Body, dst, filepath.Join(dst, ".incoming"), func(string) error { return errors.New("lost lease") }); err == nil {
		t.Fatal("unexpected success")
	}
	var downloads atomic.Int32
	handler := Handler(src, "key")
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if filepath.Ext(r.URL.Path) == ".blob" || r.URL.RawQuery != "" {
			downloads.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer ts.Close()
	p := snapshotPeer{ts.URL, "key", ts.Client()}
	if got, err := p.pull(t.Context(), dst); err != nil || got != id || downloads.Load() != 0 {
		t.Fatal(got, err, downloads.Load())
	}
}

func TestManifestFilesJSONCompat(t *testing.T) {
	s1 := sha256.Sum256([]byte("one"))
	s2 := sha256.Sum256([]byte("two"))
	s3 := sha256.Sum256([]byte("three"))

	type legacy struct {
		Version int
		Files   map[string][32]byte
	}
	for _, tc := range []struct {
		name string
		m    snapshotManifest
		leg  legacy
	}{
		{"nil", snapshotManifest{Version: 1}, legacy{Version: 1}},
		{"empty", snapshotManifest{Version: 2, Files: newManifestFiles()}, legacy{Version: 2, Files: map[string][32]byte{}}},
		{"sorted-and-html", func() snapshotManifest {
			var f manifestFiles
			f.Set("z.vjc", s1)
			f.Set("a<b&c>.vjc", s2)
			f.Set("data.vdb", s3)
			return snapshotManifest{Version: 2, Files: f}
		}(), legacy{Version: 2, Files: map[string][32]byte{"z.vjc": s1, "a<b&c>.vjc": s2, "data.vdb": s3}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.m)
			if err != nil {
				t.Fatal(err)
			}
			want, err := json.Marshal(tc.leg)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("marshal mismatch:\n got=%s\nwant=%s", got, want)
			}
			var decoded snapshotManifest
			if err := json.Unmarshal(got, &decoded); err != nil {
				t.Fatal(err)
			}
			reencoded, err := json.Marshal(decoded)
			if err != nil || !bytes.Equal(reencoded, want) {
				t.Fatalf("roundtrip mismatch: err=%v got=%s want=%s", err, reencoded, want)
			}
		})
	}

	// Duplicate keys follow encoding/json last-wins semantics.
	dupJSON, err := json.Marshal(s1)
	if err != nil {
		t.Fatal(err)
	}
	dupJSON2, err := json.Marshal(s2)
	if err != nil {
		t.Fatal(err)
	}
	var dup manifestFiles
	if err := json.Unmarshal([]byte(`{"data.vdb":`+string(dupJSON)+`,"data.vdb":`+string(dupJSON2)+`}`), &dup); err != nil {
		t.Fatal(err)
	}
	if len(dup) != 1 || dup.Hash("data.vdb") != s2 {
		t.Fatalf("dup last-wins failed: %+v", dup)
	}
}
