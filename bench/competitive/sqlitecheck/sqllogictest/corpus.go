package sqllogictest

import (
	"embed"
	"io/fs"
	"sort"
)

// EmbeddedCorpus contains VibeDB's built-in ground-truth SQLLogicTest suite.
//
//go:embed testdata/*.test
var EmbeddedCorpus embed.FS

// EmbeddedFiles returns the sorted list of embedded .test file paths inside
// EmbeddedCorpus.
func EmbeddedFiles() ([]string, error) {
	matches, err := fs.Glob(EmbeddedCorpus, "testdata/*.test")
	if err != nil {
		return nil, err
	}
	sort.Strings(matches)
	return matches, nil
}
