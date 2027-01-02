package snapshot

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestPortableSnapshotRefusesTinIndex(t *testing.T) {
	s := vibedb.OpenMemory()
	defer s.Close()
	execSQL(t, s, "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
	execSQL(t, s, "CREATE INDEX docs_body_tin ON docs (body) USING tin")
	_, err := (Source{DB: struct{ vibedb.DB }{s}}).Save(t.Context(), t.TempDir())
	if err == nil || !strings.Contains(err.Error(), `unsupported snapshot index "docs_body_tin"`) {
		t.Fatalf("Save error = %v, want unsupported snapshot index refusal", err)
	}
}

func TestManifestFilesRejectsInvalidHashes(t *testing.T) {
	validHash := "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31]"
	cases := []struct {
		name string
		raw  string
		ok   bool
	}{
		{"valid_32_bytes", `{"data.vdb":` + validHash + `}`, true},
		{"short_array", `{"data.vdb":[1,2,3]}`, false},
		{"long_array", `{"data.vdb":[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32]}`, false},
		{"null_hash", `{"data.vdb":null}`, false},
		{"byte_overflow", `{"data.vdb":[256,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31]}`, false},
		{"negative_byte", `{"data.vdb":[-1,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31]}`, false},
		{"base64_string", `{"data.vdb":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mf manifestFiles
			err := json.Unmarshal([]byte(tc.raw), &mf)
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("expected error for %s, got nil", tc.raw)
			}
		})
	}
}

func TestWALOpenVerifiedClosesFileOnError(t *testing.T) {
	root := t.TempDir()
	var sum [32]byte
	id := hex.EncodeToString(sum[:])
	bad := make([]byte, walHeader+sha256.Size+1)
	if err := os.WriteFile(filepath.Join(root, id+".wal"), bad, 0600); err != nil {
		t.Fatal(err)
	}
	var l walLog
	applied := Position{Base: id, End: int64(len(bad)), Digest: [32]byte{1}}
	if err := l.openVerified(root, id, applied, nil); err == nil {
		t.Fatal("expected error for mismatched applied trailer")
	}
	if l.f != nil {
		_ = l.f.Close()
		t.Fatal("openVerified leaked file handle on error")
	}
}
