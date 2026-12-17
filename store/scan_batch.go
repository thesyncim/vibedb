package store

import "hash/maphash"

// ScanBatch builds a transient, unkeyed relation for synchronous SQL scans.
// Its zero value is empty. It is single-owner and must not be copied after use.
// Reset invalidates all views. Unlike Builder it never publishes a Table,
// constructs a key directory, or copies a completed batch into mapped storage.
type ScanBatch struct {
	docs   Segment
	chunks storeChunkVector
	state  State
}

// Append copies and indexes one document. The returned logical size charges
// the source, structural tape, row header and amortized chunk metadata.
func (b *ScanBatch) Append(doc []byte) (int64, error) {
	i, err := b.docs.Append(doc)
	if err != nil {
		return 0, err
	}
	return int64(len(doc)) + 16*int64(len(b.docs.docs[i].Entries)) + 64, nil
}

// Unkeyed scans carry empty keys. No lookup can resolve an empty key.
var unkeyedScanSpans [MaxChunkDocuments]chunkKeySpan

// Snapshot borrows this batch for scanning, without synthesizing primary keys.
// All rows have the empty key in Range. Key lookups always miss. The caller
// must finish using the view before the next Append or Reset.
func (b *ScanBatch) Snapshot() Snapshot {
	if b.state.seed == (maphash.Seed{}) {
		b.state.seed = maphash.MakeSeed()
		b.state.StateOptions.ChunkDocuments = MaxChunkDocuments
	}
	n := len(b.docs.docs)
	if b.state.Count != n {
		count := uint32((n + MaxChunkDocuments - 1) / MaxChunkDocuments)
		for b.chunks.Count < count {
			b.chunks.appendTransient(&Chunk{keySpans: unkeyedScanSpans[:]})
		}
		for id := uint32(0); id < count; id++ {
			chunk := b.chunks.Get(id)
			start := int(id) * MaxChunkDocuments
			end := min(n, start+MaxChunkDocuments)
			chunk.Docs.docs = b.docs.docs[start:end:end]
			chunk.Count = uint8(end - start)
			chunk.Live = uint64(1)<<chunk.Count - 1
			for i := range chunk.Count {
				chunk.Ord[i] = i
			}
		}
		b.state.Chunks = b.chunks
		b.state.Chunks.Count = count
		b.state.Count = n
		b.state.ChunkCount = count
	}
	return Snapshot{state: &b.state}
}

// Reset clears indexed documents and retains scratch storage for reuse.
func (b *ScanBatch) Reset() {
	for i := uint32(0); i < b.state.ChunkCount; i++ {
		b.chunks.Get(i).Docs.docs = nil
	}
	b.docs.Reset()
	b.state.Count = 0
	b.state.ChunkCount = 0
	b.state.Chunks = storeChunkVector{}
}
