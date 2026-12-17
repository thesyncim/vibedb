package dbimage

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sampleJob(root string) Job {
	return Job{ID: strings.Repeat("b", 64), Root: root, Phase: "prepared", Schemas: []string{"orders & items"}, Procedures: json.RawMessage(`{"guard":{"body":"SELECT 1","name":"guard"}}`)}
}

func TestPromotionJobCodec(t *testing.T) {
	j := sampleJob(t.TempDir())
	dir := filepath.Join(j.Root, Directory)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "job")
	for _, procs := range []json.RawMessage{nil, j.Procedures} {
		j.Procedures = procs
		payload, err := json.Marshal(j)
		if err != nil {
			t.Fatal(err)
		}
		expected := append(fmt.Appendf(nil, "%x\n", sha256.Sum256(payload)), payload...)
		enc, err := j.Encode()
		if err != nil || !bytes.Equal(expected, enc) {
			t.Fatalf("incompatible frame: %v", err)
		}
		if err := os.WriteFile(path, enc, 0600); err != nil {
			t.Fatal(err)
		}
		got, err := ReadJob(j.Root)
		if err != nil || !bytes.Equal(got.Procedures, procs) {
			t.Fatal(got, err)
		}
		enc[0] ^= 1
		if err := os.WriteFile(path, enc, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadJob(j.Root); err == nil {
			t.Fatal("corrupt job accepted")
		}
	}
}

func BenchmarkPromotionJobCodec(b *testing.B) {
	j := sampleJob(b.TempDir())
	dir := filepath.Join(j.Root, Directory)
	if err := os.Mkdir(dir, 0700); err != nil {
		b.Fatal(err)
	}
	enc, err := j.Encode()
	if err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "job"), enc, 0600); err != nil {
		b.Fatal(err)
	}
	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := j.Encode(); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("read", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ReadJob(j.Root); err != nil {
				b.Fatal(err)
			}
		}
	})
}
