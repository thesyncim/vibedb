package tin

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestPatternExpansionLimitPreventsUnboundedWildcardAndRegex(t *testing.T) {
	ix := NewIndex()
	var buf bytes.Buffer
	for i := 0; i <= MaxPatternExpansionTerms+10; i++ {
		if i > 0 {
			buf.WriteByte(' ')
		}
		fmt.Fprintf(&buf, "tok%05d", i)
	}
	ix.Add(1, buf.String())

	// Narrow wildcard matching <= MaxPatternExpansionTerms succeeds.
	if _, err := ix.ParseTINQL("tok000*"); err != nil {
		t.Fatalf("narrow wildcard failed unexpectedly: %v", err)
	}
	// Over-broad wildcard exceeding MaxPatternExpansionTerms fails closed.
	if _, err := ix.ParseTINQL("tok*"); !errors.Is(err, ErrPatternExpansionLimit) {
		t.Fatalf("broad wildcard err = %v, want ErrPatternExpansionLimit", err)
	}
	// Over-broad regex exceeding MaxPatternExpansionTerms fails closed.
	if _, err := ix.ParseTINQL("MATCHES tok.*"); !errors.Is(err, ErrPatternExpansionLimit) {
		t.Fatalf("broad regex err = %v, want ErrPatternExpansionLimit", err)
	}

	// Same bound must hold on SealedReader.
	var stream bytes.Buffer
	if _, err := WriteSealedStream(ix, &stream); err != nil {
		t.Fatalf("WriteSealedStream: %v", err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(stream.Bytes()), int64(stream.Len()))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}
	if _, err := sr.ParseTINQL("tok000*"); err != nil {
		t.Fatalf("sealed narrow wildcard failed unexpectedly: %v", err)
	}
	if _, err := sr.ParseTINQL("tok*"); !errors.Is(err, ErrPatternExpansionLimit) {
		t.Fatalf("sealed broad wildcard err = %v, want ErrPatternExpansionLimit", err)
	}
	if _, err := sr.ParseTINQL("MATCHES tok.*"); !errors.Is(err, ErrPatternExpansionLimit) {
		t.Fatalf("sealed broad regex err = %v, want ErrPatternExpansionLimit", err)
	}

	// Same bound must hold on Layered (both from base and across base+delta).
	l := NewLayered(sr)
	if _, err := l.ParseTINQL("tok000*"); err != nil {
		t.Fatalf("layered narrow wildcard failed unexpectedly: %v", err)
	}
	if _, err := l.ParseTINQL("tok*"); !errors.Is(err, ErrPatternExpansionLimit) {
		t.Fatalf("layered broad wildcard err = %v, want ErrPatternExpansionLimit", err)
	}
	if _, err := l.ParseTINQL("MATCHES tok.*"); !errors.Is(err, ErrPatternExpansionLimit) {
		t.Fatalf("layered broad regex err = %v, want ErrPatternExpansionLimit", err)
	}
}
