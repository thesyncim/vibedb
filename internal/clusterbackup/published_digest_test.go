package clusterbackup

import "testing"

func BenchmarkPublishedDigest(b *testing.B) {
	var r BackupRepository
	defer r.recordIdx.Close()
	for i := byte(1); i <= 16; i++ {
		d := [32]byte{i}
		r.recordPutLocked(d, backupRecord{certificate: Certificate{Digest: d, Operation: d}})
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
	var r BackupRepository
	defer r.recordIdx.Close()
	if _, found, err := r.PublishedDigest(id); found || err != nil {
		t.Fatalf("absent operation: found=%t err=%v", found, err)
	}
	for i := byte(1); i < 3; i++ {
		d := [32]byte{i}
		r.recordPutLocked(d, backupRecord{certificate: Certificate{Digest: d, Operation: id}})
	}
	if _, found, err := r.PublishedDigest(id); found || err != ErrCertificate {
		t.Fatalf("ambiguous operation: found=%t err=%v", found, err)
	}
	r.failed = true
	if _, found, err := r.PublishedDigest(id); found || err != ErrRepository {
		t.Fatalf("failed repository: found=%t err=%v", found, err)
	}
}
