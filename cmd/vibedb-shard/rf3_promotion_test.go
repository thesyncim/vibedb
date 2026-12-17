package main

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
)

func TestRF3PromotionRequiresMatchingActiveJob(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, dbimage.Directory), 0700); err != nil {
		t.Fatal(err)
	}
	job := dbimage.Job{Root: root, ID: strings.Repeat("a", 64), Phase: "active", Online: "base", Schemas: []string{"orders"}, Completed: 3}
	manifest := rf3Manifest{promotionManifest: filepath.Join(root, "node-1", "serve-rf3.vibejson"), promotionJobID: job.ID, promotionBase: job.Online}
	if err := os.Mkdir(filepath.Dir(manifest.promotionManifest), 0700); err != nil {
		t.Fatal(err)
	}
	raw := []byte("preflight manifest")
	manifest.Digest = sha256.Sum256(raw)
	if err := os.WriteFile(manifest.promotionManifest, raw, 0600); err != nil {
		t.Fatal(err)
	}
	check := func(j dbimage.Job, want bool) {
		t.Helper()
		raw, err := j.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(root, dbimage.Directory, "job"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		if err = checkRF3Activation(manifest); (err == nil) != want {
			t.Fatalf("job %+v, want admission %v, got %v", j, want, err)
		}
	}
	check(job, true)
	changed := job
	changed.Phase = "prepared"
	check(changed, false)
	changed = job
	changed.ID = strings.Repeat("b", 64)
	check(changed, false)
	changed = job
	changed.Online = "unrelated"
	check(changed, false)
	changed = job
	changed.Completed--
	check(changed, false)
	changed = job
	changed.Pending = "tail"
	check(changed, false)
	if err := os.WriteFile(manifest.promotionManifest, []byte("replaced manifest"), 0600); err != nil {
		t.Fatal(err)
	}
	check(job, false)
}
