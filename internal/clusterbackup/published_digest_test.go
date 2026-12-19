package clusterbackup

import "testing"

func BenchmarkPublishedDigest(b *testing.B) {
	r := BackupRepository{records: make(map[[32]byte]backupRecord)}
	for i := byte(1); i <= 16; i++ {
		r.records[[32]byte{i}] = backupRecord{certificate: Certificate{Operation: [32]byte{i}}}
	}
	b.ReportAllocs()
	for b.Loop() {
		if digest, found, err := r.PublishedDigest([32]byte{16}); err != nil || !found || digest[0] != 16 {
			b.Fatal(err)
		}
	}
}

func TestPublishedDigestRequiresUniqueOperation(t *testing.T) {
	id := [32]byte{1}
	r := BackupRepository{records: make(map[[32]byte]backupRecord)}
	if _, found, err := r.PublishedDigest(id); found || err != nil {
		t.Fatalf("absent operation: found=%t err=%v", found, err)
	}
	for i := byte(1); i < 3; i++ {
		r.records[[32]byte{i}] = backupRecord{certificate: Certificate{Operation: id}}
	}
	if _, found, err := r.PublishedDigest(id); found || err != ErrCertificate {
		t.Fatalf("ambiguous operation: found=%t err=%v", found, err)
	}
	r.failed = true
	if _, found, err := r.PublishedDigest(id); found || err != ErrRepository {
		t.Fatalf("failed repository: found=%t err=%v", found, err)
	}
}
