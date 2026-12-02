package durable

import (
	"bytes"
	"errors"
	"testing"
)

// recordingReadAdmission records every length it is offered and refuses
// lengths above limit.
type recordingReadAdmission struct {
	limit   int
	offered []int
}

func (admission *recordingReadAdmission) AdmitRead(valueBytes int) bool {
	admission.offered = append(admission.offered, valueBytes)
	return valueBytes <= admission.limit
}

func assertAdmittedRead(
	t *testing.T, collection *Collection, key, want []byte, found bool,
) {
	t.Helper()
	prefix := []byte("caller-prefix:")
	admit := &recordingReadAdmission{limit: len(want)}
	got, ok, err := collection.AppendRawAdmitted(prefix, key, admit)
	if err != nil || ok != found || !bytes.HasPrefix(got, prefix) ||
		!bytes.Equal(got[len(prefix):], want) {
		t.Fatalf("key %q admitted read = %q,%v,%v want %q,%v", key, got, ok, err, want, found)
	}
	if !found {
		if len(admit.offered) != 0 {
			t.Fatalf("key %q: a missing key consulted admission %v", key, admit.offered)
		}
		return
	}
	// The admitted length is exactly the copied length, offered once.
	if len(admit.offered) != 1 || admit.offered[0] != len(want) {
		t.Fatalf("key %q: offered %v, copied %d", key, admit.offered, len(want))
	}
	// A refusal one byte short copies nothing and leaves dst unchanged.
	refuse := &recordingReadAdmission{limit: len(want) - 1}
	got, ok, err = collection.AppendRawAdmitted(prefix, key, refuse)
	if !errors.Is(err, ErrReadNotAdmitted) || ok || !bytes.Equal(got, prefix) {
		t.Fatalf("key %q refused read = %q,%v,%v", key, got, ok, err)
	}
	// A refusal is not a storage failure: the next read still succeeds.
	got, ok, err = collection.AppendRaw(nil, key)
	if err != nil || !ok || !bytes.Equal(got, want) {
		t.Fatalf("key %q read after refusal = %q,%v,%v", key, got, ok, err)
	}
}

func TestAppendRawAdmittedChargesExactInlineAndOverflowLengthsBeforeCopy(t *testing.T) {
	fixture := newContainsKeyFixture(t, testFileStoreOptions())
	assertAdmittedRead(t, fixture.collection, fixture.inlineKey, fixture.inline, true)
	assertAdmittedRead(t, fixture.collection, fixture.overflowKey, fixture.overflow, true)
	assertAdmittedRead(t, fixture.collection, fixture.missingKey, nil, false)
}

func TestAppendRawAdmittedChargesOverlayValuesBeforeCopy(t *testing.T) {
	built, keys, _ := buildFilePrimaryCorpus(t, 1_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(t, built, options, "primary-overlay-admission.vibe")
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	key := []byte(keys[500])
	value := canonicalDocs(t, [][]byte{[]byte(`{"overlay":"admitted","id":500}`)})[0]
	if _, err := collection.Put(key, value); err != nil {
		t.Fatal(err)
	}
	if !collection.primaryUnifiedOverlay.hasPending() {
		t.Fatal("put did not publish an overlay record")
	}
	assertAdmittedRead(t, collection, key, value, true)
	// Base rows read through the routed leaf are admitted the same way.
	base, ok, err := collection.AppendRaw(nil, []byte(keys[10]))
	if err != nil || !ok {
		t.Fatalf("base read = %v,%v", ok, err)
	}
	assertAdmittedRead(t, collection, []byte(keys[10]), base, true)
}

func TestAppendRawAdmittedWithPresizedDestinationDoesNotAllocate(t *testing.T) {
	fixture := newContainsKeyFixture(t, testFileStoreOptions())
	admit := &countingReadAdmission{}
	dst := make([]byte, 0, len(fixture.overflow))
	for _, key := range [][]byte{fixture.inlineKey, fixture.missingKey} {
		if _, _, err := fixture.collection.AppendRawAdmitted(dst, key, admit); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range [][]byte{fixture.inlineKey, fixture.missingKey} {
		allocs := testing.AllocsPerRun(200, func() {
			if _, _, err := fixture.collection.AppendRawAdmitted(dst, key, admit); err != nil {
				t.Fatal(err)
			}
		})
		base := testing.AllocsPerRun(200, func() {
			if _, _, err := fixture.collection.AppendRaw(dst, key); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != base {
			t.Fatalf("key %q: admitted read allocs=%.1f, unadmitted=%.1f", key, allocs, base)
		}
	}
}

type countingReadAdmission struct{ calls int }

func (admission *countingReadAdmission) AdmitRead(int) bool {
	admission.calls++
	return true
}

// BenchmarkAppendRawAdmission compares the unadmitted read with the admitted
// one a ReadPoint source performs: the admitted inline read adds the
// copy-free length pass over the row's streams.
func BenchmarkAppendRawAdmission(b *testing.B) {
	fixture := newContainsKeyFixture(b, testFileStoreOptions())
	admit := &countingReadAdmission{}
	dst := make([]byte, 0, len(fixture.overflow))
	for _, value := range []struct {
		name string
		key  []byte
	}{{"inline", fixture.inlineKey}, {"overflow", fixture.overflowKey}} {
		b.Run(value.name+"/raw", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if _, _, err := fixture.collection.AppendRaw(dst, value.key); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(value.name+"/admitted", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if _, _, err := fixture.collection.AppendRawAdmitted(dst, value.key, admit); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
