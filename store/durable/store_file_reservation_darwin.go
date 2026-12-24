//go:build darwin

package durable

import (
	"math"

	"github.com/thesyncim/vibedb/internal/pageio"
	"golang.org/x/sys/unix"
)

// APFS can retain a large speculative allocation beyond EOF after a sequence
// of extending writes. A same-size truncate leaves it in place. A real shrink
// releases it. Temporarily add one unreferenced page so the shrink never
// touches any byte of the original file, including either recovery root.
// Interruption can leave at most one extra page beyond the original EOF.
func (c *Table) releaseExcessReservation() error {
	if c.file == nil || c.options.PhysicalCapacityBytes != 0 ||
		c.options.MaterializationDamageGranule != 0 ||
		c.exactRootRecoveryFloor.Load() != 0 || c.syncDeferral.Deferred() {
		return nil
	}
	fd := int(c.file.Fd())
	var st unix.Stat_t
	page := int64(c.options.PageSize)
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		page <= 0 || st.Size <= 0 || st.Size%page != 0 || st.Size > math.MaxInt64-page ||
		st.Blocks-st.Size/512 < tailReclaimMinBytes/512 {
		return nil
	}
	var fs unix.Statfs_t
	if unix.Fstatfs(fd, &fs) != nil || string(fs.Fstypename[:5]) != "apfs\x00" {
		return nil
	}
	var limit unix.Rlimit
	if unix.Getrlimit(unix.RLIMIT_FSIZE, &limit) != nil ||
		uint64(st.Size+page) > limit.Cur {
		return nil
	}
	if err := c.file.Truncate(st.Size + page); err != nil {
		// Releasing unused space is optional until we have changed EOF.
		return nil
	}
	if err := c.file.Truncate(st.Size); err != nil {
		return err
	}
	return pageio.DataSync(c.file)
}
