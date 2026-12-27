package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibejson"
)

// pitrWALCursorDoc is the archiver's durable cursor: NextIndex is the first
// Raft index of each group not yet archived, valid through ArchivedThroughLSN.
// Segments after ArchivedThroughLSN are scanned on startup.
type pitrWALCursorDoc struct {
	Version            int               `json:"version"`
	NextIndex          map[string]uint64 `json:"next_index"`
	ArchivedThroughLSN uint64            `json:"archived_through_lsn"`
	UpdatedAt          int64             `json:"updated_at_unix_nano"`
}

// Only the wire document needs string keys. While archiving, keep one
// pointer-free next index per group and update it under the archiver lock.
type pitrCursorTable struct {
	next bytemap.Table[uint64]
}

func (c *pitrCursorTable) advanceString(key string, next uint64) bool {
	if next == 0 {
		return false
	}
	// The slot is borrowed only until the next table mutation.
	if slot, ok := c.next.GetPtrString(key); ok {
		if next <= *slot {
			return false
		}
		*slot = next
	} else {
		c.next.PutString(key, next)
	}
	return true
}

func loadPITRWALCursors(ctx context.Context, store pitr.ObjectStore) (pitrCursorTable, error) {
	var cursors pitrCursorTable
	var through uint64
	raw, err := store.Get(ctx, pitrWALCursorObjectKey)
	switch {
	case err == nil:
		var doc pitrWALCursorDoc
		if err := vibejson.Unmarshal(raw, &doc); err != nil || doc.Version != pitrCursorDocVersion || doc.NextIndex == nil {
			return pitrCursorTable{}, fmt.Errorf("%w: undecodable archive cursor %q", pitr.ErrCorrupted, pitrWALCursorObjectKey)
		}
		cursors.next.Reserve(len(doc.NextIndex))
		for k, v := range doc.NextIndex {
			cursors.next.PutString(k, v)
		}
		through = doc.ArchivedThroughLSN
	case !errors.Is(err, pitr.ErrNotFound):
		return pitrCursorTable{}, fmt.Errorf("pitr: read wal cursor state: %w", err)
	}

	// One flush writes several segments before the cursor document; a crash
	// between them leaves archived segments the document does not cover.
	walObjs, err := store.List(ctx, pitrWALSegmentListPrefix)
	if err != nil {
		return pitrCursorTable{}, fmt.Errorf("pitr: list wal segments for cursor recovery: %w", err)
	}
	dec := pitr.NewSegmentDecoder()
	for _, obj := range walObjs {
		if _, last, _, ok := pitr.ParseWALSegmentObjectKey(obj.Key); ok && last <= through {
			continue
		}
		segBytes, err := store.Get(ctx, obj.Key)
		if err != nil {
			return pitrCursorTable{}, fmt.Errorf("pitr: read wal segment %q for cursor recovery: %w", obj.Key, err)
		}
		if _, _, err := dec.Decode(segBytes, func(rec pitr.WALRecord) error {
			if rec.LSN <= through {
				return nil
			}
			advancePITRCursor(&cursors, rec)
			return nil
		}); err != nil {
			return pitrCursorTable{}, fmt.Errorf("pitr: decode wal segment %q for cursor recovery: %w", obj.Key, err)
		}
	}
	return cursors, nil
}

// advancePITRCursor moves the cursor past an archived entry or gap record.
func advancePITRCursor(cursors *pitrCursorTable, rec pitr.WALRecord) {
	switch rec.Kind {
	case pitr.RecordPut:
		if group, idx, ok := pitr.ParseEntryKey(rec.Key); ok {
			cursors.advanceString(group, idx+1)
		}
	case pitr.RecordGap:
		if group, _, to, err := pitr.DecodeGapRecord(rec); err == nil {
			cursors.advanceString(group, to+1)
		}
	}
}

func (a *pitrShardArchiver) persistCursorsLocked(ctx context.Context) error {
	doc := pitrWALCursorDoc{
		Version:            pitrCursorDocVersion,
		NextIndex:          make(map[string]uint64, a.cursors.next.Len()),
		ArchivedThroughLSN: a.nextLSN - 1,
		UpdatedAt:          a.now().UnixNano(),
	}
	a.cursors.next.Iterate(func(key []byte, next uint64) bool {
		doc.NextIndex[string(key)] = next
		return true
	})
	raw, err := vibejson.Marshal(&doc)
	if err != nil {
		return fmt.Errorf("pitr: marshal wal cursors: %w", err)
	}
	if err := a.store.Put(ctx, pitrWALCursorObjectKey, raw); err != nil {
		return fmt.Errorf("pitr: persist wal cursors: %w", err)
	}
	return nil
}
