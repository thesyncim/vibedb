package imageblock

import (
	"github.com/thesyncim/vibedb/internal/backupimage"
	"github.com/thesyncim/vibedb/internal/scratchlease"
)

// BKI1Codec pools a reusable 64 KiB BKI1 LZ4+CRC32C codec matching Size so
// dbimage, snapshottransfer, and backup callers reuse one bounded pool instead
// of allocating separate compressor scratch buffers.
type BKI1Codec struct {
	codec *backupimage.Codec
}

var bki1CodecPool scratchlease.Pool[BKI1Codec]

// BorrowBKI1Codec returns a pooled 64 KiB BKI1 codec. Call Release when done.
func BorrowBKI1Codec() *BKI1Codec {
	if c := bki1CodecPool.Get(); c != nil && c.codec != nil {
		return c
	}
	codec, err := backupimage.NewCodec(backupimage.Options{ChunkBytes: Size})
	if err != nil {
		panic(err)
	}
	return &BKI1Codec{codec: codec}
}

// Release returns c to the shared codec pool.
func (c *BKI1Codec) Release() {
	if c == nil || c.codec == nil {
		return
	}
	bki1CodecPool.Put(c)
}

// EncodeAllInto encodes src into a complete CRC32C-authenticated BKI1 stream
// appended to dst. Zero allocations warm when dst has sufficient capacity.
func (c *BKI1Codec) EncodeAllInto(dst, src []byte) ([]byte, backupimage.StreamStats, error) {
	return c.codec.EncodeAllInto(dst, src)
}

// DecodeAllInto validates and decodes a complete BKI1 stream into dst.
// Zero allocations warm when dst has sufficient capacity.
func (c *BKI1Codec) DecodeAllInto(dst, src []byte) ([]byte, backupimage.StreamStats, error) {
	return c.codec.DecodeAllInto(dst, src)
}

// EncodeChunkInto frames one chunk (1..Size bytes) with LZ4 (when strictly
// smaller) and Castagnoli CRC32C into dst. Zero allocations warm.
func (c *BKI1Codec) EncodeChunkInto(dst, raw []byte) ([]byte, bool, error) {
	return c.codec.EncodeChunkInto(dst, raw)
}
