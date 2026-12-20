package clusterversion

import (
	"errors"
	"testing"
)

func TestCheckFormatReadableWindow(t *testing.T) {
	if err := CheckFormatReadable(FormatV1_0); err != nil {
		t.Fatalf("FormatV1_0 refused: %v", err)
	}
	if err := CheckFormatReadable(FormatV1_1); err != nil {
		t.Fatalf("FormatV1_1 refused: %v", err)
	}
	if err := CheckFormatReadable(Version{Major: 1, Minor: 2}); !errors.Is(err, ErrFormatTooNew) {
		t.Fatalf("future minor version err = %v, want ErrFormatTooNew", err)
	}
	if err := CheckFormatReadable(Version{Major: 2, Minor: 0}); !errors.Is(err, ErrFormatTooNew) {
		t.Fatalf("future major version err = %v, want ErrFormatTooNew", err)
	}
	if err := CheckFormatReadable(Version{}); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("zero version err = %v, want ErrInvalidVersion", err)
	}
}

func TestFormatMigrationRegistryMonotonicForward(t *testing.T) {
	type doc struct {
		log []string
	}
	var reg FormatMigrationRegistry[*doc]
	v1_2 := Version{Major: 1, Minor: 2}
	if err := reg.Register(FormatV1_1, FormatV1_0, func(*doc) error { return nil }); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("downgrade step err = %v, want ErrInvalidVersion", err)
	}
	if err := reg.Register(FormatV1_0, FormatV1_1, func(d *doc) error {
		d.log = append(d.log, "1.0->1.1")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(FormatV1_1, v1_2, func(d *doc) error {
		d.log = append(d.log, "1.1->1.2")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	d := &doc{}
	final, steps, err := reg.Migrate(d, FormatV1_0, v1_2)
	if err != nil || final != v1_2 || steps != 2 || len(d.log) != 2 || d.log[0] != "1.0->1.1" || d.log[1] != "1.1->1.2" {
		t.Fatalf("Migrate(1.0->1.2) = (%v, %d, %v, %q)", final, steps, err, d.log)
	}
	// No-op when already at target.
	final, steps, err = reg.Migrate(d, v1_2, v1_2)
	if err != nil || final != v1_2 || steps != 0 {
		t.Fatalf("no-op Migrate = (%v, %d, %v)", final, steps, err)
	}
	// Downgrade fails closed.
	if _, _, err := reg.Migrate(d, v1_2, FormatV1_0); !errors.Is(err, ErrVersionDowngrade) {
		t.Fatalf("downgrade Migrate err = %v, want ErrVersionDowngrade", err)
	}
	// Missing intermediate step fails closed.
	if at, n, err := reg.Migrate(d, FormatV1_0, Version{Major: 1, Minor: 3}); !errors.Is(err, ErrFormatMigrationMissing) || at != FormatV1_0 || n != 0 || len(d.log) != 2 {
		t.Fatalf("missing step Migrate err = %v, want ErrFormatMigrationMissing", err)
	}
}

func BenchmarkFormatMigration(b *testing.B) {
	var reg FormatMigrationRegistry[*int]
	if err := reg.Register(FormatV1_0, FormatV1_1, func(v *int) error { *v++; return nil }); err != nil {
		b.Fatal(err)
	}
	var value int
	b.ReportAllocs()
	for b.Loop() {
		if _, n, err := reg.Migrate(&value, FormatV1_0, FormatV1_1); err != nil || n != 1 {
			b.Fatal(n, err)
		}
	}
}
