//go:build !unix

package lexstats

import (
	"os"
	"runtime"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func openMmapNoFollow(path string) (*storeio.MmapRegion, func() error, error) {
	region, err := storeio.OpenMmapReadOnly(path)
	if err != nil {
		return nil, nil, mapStoreIOErr(err)
	}
	return region, nil, nil
}

func madviseSequential([]byte) {}

func madviseRandom([]byte) {}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
