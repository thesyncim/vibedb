//go:build !unix

package lexstats

import (
	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func openMmapNoFollow(path string) (*storeio.MmapRegion, func() error, error) {
	region, err := storeio.OpenMmapReadOnly(path)
	if err != nil {
		return nil, nil, storeErrors.MapStoreIOErr(err)
	}
	return region, nil, nil
}

func madviseSequential([]byte) {}

func madviseRandom([]byte) {}

var syncDirFunc = corpusio.SyncDir
