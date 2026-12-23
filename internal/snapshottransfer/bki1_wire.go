package snapshottransfer

import (
	"context"
	"io"

	"github.com/thesyncim/vibedb/internal/backupimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
)

// ExportPublishedArtifactBKI1 streams a published snapshot artifact from r into
// w framed as a CRC32C-authenticated BKI1 stream using bounded O(chunkSize) RAM.
// It never buffers the whole artifact in memory.
func ExportPublishedArtifactBKI1(
	ctx context.Context,
	r *Repository,
	d Descriptor,
	w io.Writer,
	opts backupimage.Options,
) (backupimage.StreamStats, error) {
	if r == nil || w == nil || !d.Valid() {
		return backupimage.StreamStats{}, ErrDescriptor
	}
	art, err := r.OpenPublished(d, 0)
	if err != nil {
		return backupimage.StreamStats{}, err
	}
	defer art.Close()

	sw, err := backupimage.NewStreamWriter(w, opts)
	if err != nil {
		return backupimage.StreamStats{}, err
	}
	buf := imageblock.Borrow()
	defer buf.Release()

	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return backupimage.StreamStats{}, err
			}
		}
		n, readErr := art.Read(buf[:])
		if n > 0 {
			if _, err := sw.Write(buf[:n]); err != nil {
				return backupimage.StreamStats{}, err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return backupimage.StreamStats{}, readErr
		}
	}
	if err := sw.Close(); err != nil {
		return backupimage.StreamStats{}, err
	}
	return sw.Stats(), nil
}

// PackArtifactStreamBKI1Into encodes a raw snapshot artifact buffer into a
// BKI1 stream appended to dst using the shared pooled 64 KiB codec.
// Zero allocations warm when dst has sufficient capacity.
func PackArtifactStreamBKI1Into(dst, raw []byte) ([]byte, backupimage.StreamStats, error) {
	c := imageblock.BorrowBKI1Codec()
	defer c.Release()
	return c.EncodeAllInto(dst, raw)
}

// UnpackArtifactStreamBKI1Into validates and decodes a BKI1 stream appended to
// dst using the shared pooled 64 KiB codec. Zero allocations warm.
func UnpackArtifactStreamBKI1Into(dst, framed []byte) ([]byte, backupimage.StreamStats, error) {
	c := imageblock.BorrowBKI1Codec()
	defer c.Release()
	return c.DecodeAllInto(dst, framed)
}
