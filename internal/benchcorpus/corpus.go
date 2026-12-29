// Package benchcorpus re-exports github.com/thesyncim/vibedb-ext/benchcorpus
// for repository callers.
package benchcorpus

import ext "github.com/thesyncim/vibedb-ext/benchcorpus"

// Document is one deterministic key and JSON body.
type Document = ext.Document

// Key returns the fixed-width lexical key for ordinal i.
func Key(i int) string { return ext.Key(i) }

// Corpus returns n deterministic documents.
func Corpus(n int, highCardinality bool) []Document { return ext.Corpus(n, highCardinality) }

// Generate visits n deterministic documents without retaining the corpus.
func Generate(n int, highCardinality bool, visit func(Document) error) error {
	return ext.Generate(n, highCardinality, visit)
}
