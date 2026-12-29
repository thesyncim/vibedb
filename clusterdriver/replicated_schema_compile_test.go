package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

func BenchmarkReplicatedChildSchemaCompile(b *testing.B) {
	for _, tc := range []struct {
		name, ddl string
		indexes   []string
	}{
		{"pair", "CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER)", nil},
		{"indexed", "CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER, email TEXT, label TEXT, rank INTEGER, a TEXT, b TEXT, c TEXT)", []string{"CREATE INDEX i1 ON t (n)", "CREATE INDEX i2 ON t (email, label)"}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := ValidateReplicatedChildSchemaDefinition("t", []string{"/id"}, tc.ddl, tc.indexes, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func writeReplicatedRelationFrame(
	h interface{ Write([]byte) (int, error) }, value []byte,
) {
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(value)
}

func TestReplicatedSchemaDigestCanonicalFrame(t *testing.T) {
	meta := &schemaMeta{Root: 32, Fields: []schemaFieldMeta{
		{Path: "/id", Types: 8, Required: true},
		{Path: "/nested/" + strings.Repeat("x", 160), Types: 4},
	}}
	frame := []byte("vibedb/sql/declared-schema-definition/v1\x00")
	frame = binary.LittleEndian.AppendUint16(frame, meta.Root)
	frame = binary.LittleEndian.AppendUint64(frame, uint64(len(meta.Fields)))
	for _, field := range meta.Fields {
		frame = binary.LittleEndian.AppendUint64(frame, uint64(len(field.Path)))
		frame = append(frame, field.Path...)
		frame = binary.LittleEndian.AppendUint16(frame, field.Types)
		if field.Required {
			frame = append(frame, 1)
		} else {
			frame = append(frame, 0)
		}
	}
	want := sha256.Sum256(frame)
	for range 4 {
		before := slices.Clone(meta.Fields)
		if got := meta.ReplicatedDigest(); got != want || !slices.Equal(meta.Fields, before) {
			t.Fatalf("digest %x, want %x, fields %v", got, want, meta.Fields)
		}
		slices.Reverse(meta.Fields)
	}
}

func TestReplicatedChildSchemaRepeatedIdentifiers(t *testing.T) {
	const ddl = "CREATE TABLE t (id TEXT PRIMARY KEY, label TEXT)"
	indexes := []string{`CREATE INDEX "a""1" ON t (id)`, `CREATE INDEX "a""2" ON t (label)`}
	if err := ValidateReplicatedChildSchemaDefinition("t", []string{"/id"}, ddl, indexes, nil); err != nil {
		t.Fatal(err)
	}
	if err := ValidateReplicatedChildSchemaDefinition("t", []string{"/id"}, ddl, append(indexes, indexes[0]), nil); err == nil {
		t.Fatal("accepted duplicate quoted index")
	}
}

func BenchmarkReplicatedSchemaDigest(b *testing.B) {
	meta := &schemaMeta{Root: 32, Fields: []schemaFieldMeta{{Path: "/id", Types: 8, Required: true}, {Path: "/n", Types: 4}}}
	b.ReportAllocs()
	for b.Loop() {
		meta.ReplicatedDigest()
	}
}
