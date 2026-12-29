package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPromotionFenceRetryChecksEnvelope(t *testing.T) {
	const promotionMarker = "VIBEDB-PROMOTED-1 "
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	job := strings.Repeat("a", 64)
	header := []byte(promotionMarker + job + "\n")
	valid := append(header, sqldriver.WrapCatalogEnvelope([]byte("{}"))...)
	stage := func(map[string]sqldriver.ImageTable, sqldriver.ImageProcedures, map[string]string) error {
		t.Fatal("restaged retired source")
		return nil
	}
	write := func(raw []byte) {
		t.Helper()
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(valid)
	if err := sqldriver.WithLocalImage(path, job, stage); err != nil {
		t.Fatal(err)
	}
	for _, other := range []string{"", strings.Repeat("b", 64)} {
		if err := sqldriver.WithLocalImage(path, other, stage); !errors.Is(err, ErrDirectWriteFenced) || !strings.Contains(err.Error(), job) {
			t.Fatalf("other job: %v", err)
		}
	}
	damaged := append([]byte(nil), valid...)
	damaged[len(damaged)-1] ^= 1
	for _, raw := range [][]byte{header, damaged, append(append([]byte(nil), header...), valid...)} {
		write(raw)
		if err := sqldriver.WithLocalImage(path, job, stage); !errors.Is(err, sqldriver.ErrCatalogCorrupt) {
			t.Fatalf("retry: %v", err)
		}
		if _, err := sqldriver.UnwrapCatalogEnvelope(raw); !errors.Is(err, sqldriver.ErrCatalogCorrupt) {
			t.Fatalf("unwrap: %v", err)
		}
	}
}
