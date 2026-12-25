package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// TestAppendRawAdmittedSizesEveryInlineStreamKind writes corpora whose
// compact stripes select each value stream codec (dictionary, front-coded,
// FOR, delta, date, prefix integer, rank-affine, alphabet, mixed shapes) and
// checks that every admitted read offers exactly the bytes it then returns.
// The default inline bound decodes through the charged fixed scratch; a
// larger bound uses the copy-free length pass. Neither copies before the
// admission: a refusal leaves dst unchanged.
func TestAppendRawAdmittedSizesEveryInlineStreamKind(t *testing.T) {
	corpora := map[string]func(row int) string{
		"dictionary": func(row int) string {
			return fmt.Sprintf(`{"color":%q,"size":%q}`, []string{"red", "green", "blue"}[row%3], []string{"s", "m"}[row%2])
		},
		"front-coded": func(row int) string {
			return fmt.Sprintf(`{"path":"/srv/data/tenant-%06d/object-%06d"}`, row/4, row)
		},
		"for":   func(row int) string { return fmt.Sprintf(`{"n":%d}`, 1_000_000+(row*7919)%977) },
		"delta": func(row int) string { return fmt.Sprintf(`{"seq":%d}`, 5_000_000+row*row) },
		"date": func(row int) string {
			return fmt.Sprintf(`{"day":"2026-%02d-%02d"}`, 1+row%12, 1+row%28)
		},
		"prefix-integer": func(row int) string { return fmt.Sprintf(`{"code":"ORD-%07d"}`, row*13) },
		"rank-affine":    func(row int) string { return fmt.Sprintf(`{"id":%d}`, 1000+3*row) },
		"alphabet": func(row int) string {
			const letters = "ACGT"
			var b strings.Builder
			for i := 0; i < 24; i++ {
				b.WriteByte(letters[(row*31+i*7)%4])
			}
			return fmt.Sprintf(`{"dna":%q}`, b.String())
		},
		"mixed-shapes": func(row int) string {
			raw := fmt.Sprintf(`{"id":%d,"name":"item-%d"`, row, row)
			if row%3 == 0 {
				raw += `,"flag":true`
			}
			if row%7 == 0 {
				raw += fmt.Sprintf(`,"nested":{"a":[%d,%d],"b":"é"}`, row, row+1)
			}
			return raw + "}"
		},
	}
	for _, inline := range []int{ReadAdmissionScratchBytes, 4 * ReadAdmissionScratchBytes} {
		for name, value := range corpora {
			t.Run(fmt.Sprintf("inline-%d/%s", inline, name), func(t *testing.T) {
				options := testFileStoreOptions()
				options.InlineValueBytes = inline
				file, err := os.CreateTemp(t.TempDir(), "admission-*")
				if err != nil {
					t.Fatal(err)
				}
				defer file.Close()
				collection, err := Create(file, options)
				if err != nil {
					t.Fatal(err)
				}
				defer collection.Close()
				const rows = 256
				for row := 0; row < rows; row++ {
					doc := canonicalContainsKeyDocument([]byte(value(row)))
					if _, err := collection.Put(fmt.Appendf(nil, "row-%04d", row), doc); err != nil {
						t.Fatal(err)
					}
				}
				prefix := []byte("p:")
				for row := 0; row < rows; row++ {
					key := fmt.Appendf(nil, "row-%04d", row)
					want, ok, err := collection.AppendRaw(nil, key)
					if err != nil || !ok {
						t.Fatalf("row %d raw=%v,%v", row, ok, err)
					}
					admit := &recordingReadAdmission{limit: len(want)}
					got, ok, err := collection.AppendRawAdmitted(prefix, key, admit)
					if err != nil || !ok || !bytes.Equal(got[len(prefix):], want) ||
						len(admit.offered) != 1 || admit.offered[0] != len(want) {
						t.Fatalf("row %d admitted=%q,%v,%v offered=%v want %d",
							row, got, ok, err, admit.offered, len(want))
					}
					refuse := &recordingReadAdmission{limit: len(want) - 1}
					got, _, err = collection.AppendRawAdmitted(prefix, key, refuse)
					if !errors.Is(err, ErrReadNotAdmitted) || !bytes.Equal(got, prefix) {
						t.Fatalf("row %d refused=%q,%v", row, got, err)
					}
				}
			})
		}
	}
}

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
	t *testing.T, collection *Table, key, want []byte, found bool,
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
		allocs := alloctest.PerRun(200, func() {
			if _, _, err := fixture.collection.AppendRawAdmitted(dst, key, admit); err != nil {
				t.Fatal(err)
			}
		})
		base := alloctest.PerRun(200, func() {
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
		// A ReadPoint source passes no destination: the response is a fresh
		// detached allocation.
		b.Run(value.name+"/nil-dst/raw", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if _, _, err := fixture.collection.AppendRaw(nil, value.key); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(value.name+"/nil-dst/admitted", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if _, _, err := fixture.collection.AppendRawAdmitted(nil, value.key, admit); err != nil {
					b.Fatal(err)
				}
			}
		})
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
