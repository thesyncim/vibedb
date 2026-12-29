package storeio

import (
	"bytes"
	"fmt"

	vibejson "github.com/thesyncim/vibejson"
)

// PrimaryValueGraphStreamBuilder is the bounded mixed inline/overflow graph
// emitter used by online compaction. Each StageWindow consumes borrowed rows
// synchronously and optionally returns their exact posting-stable placements.
type PrimaryValueGraphStreamBuilder struct {
	primaryTabletStream
	planner *PrimaryValueLeafWindowPlanner
}

func NewPrimaryValueGraphStreamBuilder(
	sink PrimaryGraphBuildSink, summaries []vibejson.CompiledPointer,
) (*PrimaryValueGraphStreamBuilder, error) {
	return NewPrimaryValueGraphStreamBuilderOptions(sink, summaries, false)
}

// NewPrimaryValueGraphStreamBuilderOptions preserves the table's opaque
// value contract while retaining the same bounded streaming graph build.
func NewPrimaryValueGraphStreamBuilderOptions(
	sink PrimaryGraphBuildSink, summaries []vibejson.CompiledPointer, opaque bool,
) (*PrimaryValueGraphStreamBuilder, error) {
	planner, err := NewPrimaryValueLeafWindowPlannerOptions(summaries, opaque)
	if err != nil {
		return nil, err
	}
	st, err := newPrimaryTabletStream(sink)
	if err != nil {
		return nil, err
	}
	return &PrimaryValueGraphStreamBuilder{primaryTabletStream: st, planner: planner}, nil
}

func (b *PrimaryValueGraphStreamBuilder) StageWindow(
	records []CommonPrimaryLeafRecord, placements []PrimaryGraphPlacement,
) error {
	if b == nil || b.finished || len(records) == 0 ||
		placements != nil && len(placements) != len(records) {
		return fmt.Errorf("%w: primary value stream window", ErrInvalidWrite)
	}
	for consumed := 0; consumed < len(records); {
		end := min(consumed+CommonPrimaryLeafWideSlots, len(records))
		window := records[consumed:end]
		if b.lastKeyLen != 0 && bytes.Compare(b.lastKey[:b.lastKeyLen], window[0].Key) >= 0 {
			return fmt.Errorf("%w: primary value stream order", ErrInvalidWrite)
		}
		for rank := range window {
			window[rank].Slot = uint8(rank)
		}
		emission, err := b.planner.Stage(
			b.sink, b.tabletID, b.localID, window, CommonPrimaryLeafMaxExtentBytes,
		)
		if err != nil {
			return err
		}
		if placements != nil {
			for rank := 0; rank < emission.Count; rank++ {
				placements[consumed+rank] = PrimaryGraphPlacement{Bucket: emission.Bucket, Slot: uint8(rank)}
			}
		}
		if err := b.recordEmission(emission); err != nil {
			return err
		}
		consumed += emission.Count
	}
	return nil
}
