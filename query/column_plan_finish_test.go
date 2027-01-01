package query

import (
	"slices"
	"testing"
)

func TestColPlanFinishTrimsScratchIndependently(t *testing.T) {
	blk := &colBlock{}
	w := &colWorker{block: blk}
	p := &colPlan{
		block:  blk,
		crew:   []*colWorker{w},
		active: []*colWorker{w},
	}
	p.barrier.active = p.active
	p.run.used = 1024

	// Oversized distScratch must be dropped without discarding block or crew.
	p.distScratch.parts = [][][]int64{{make([]int64, 0, (colPlanKeepBytes/8)+1)}}
	p.finish()
	if p.block == nil || len(p.crew) != 1 {
		t.Fatalf("finish dropped block/crew for distScratch overflow: block=%v crew=%d", p.block, len(p.crew))
	}
	if p.distScratch.bytes() != 0 {
		t.Fatalf("finish kept oversized distScratch: %d bytes", p.distScratch.bytes())
	}

	// Oversized grpScratch must be dropped without discarding block or crew.
	pg := &colGrouping{}
	pg.aggs = []colAgg{{acc: make([]int64, 0, (colPlanKeepBytes/8)+1)}}
	p.grpScratch.partGroups = []*colGrouping{pg}
	p.finish()
	if p.block == nil || len(p.crew) != 1 {
		t.Fatalf("finish dropped block/crew for grpScratch overflow: block=%v crew=%d", p.block, len(p.crew))
	}
	if p.grpScratch.bytes() != 0 {
		t.Fatalf("finish kept oversized grpScratch: %d bytes", p.grpScratch.bytes())
	}

	// Oversized plan run state must release block, crew, and barrier references.
	p.run.used = colPlanKeepBytes + 1
	p.finish()
	if p.block != nil || p.crew != nil || p.active != nil || p.barrier.active != nil {
		t.Fatalf("finish kept plan state after run overflow: block=%v crew=%v active=%v barrier=%v",
			p.block, p.crew, p.active, p.barrier.active)
	}
}

func TestColSortRankTextsAndDictParity(t *testing.T) {
	vals := []string{
		"",
		"\x00",
		"\x00\x00",
		"a",
		"a\x00",
		"a\x00x",
		"ab",
		"api-00.prod.example.com",
		"api-04.prod.example.com",
		"api-04.prod.example.io",
		"edge-03.cdn.example.io",
		"svc-01.edge.example.net",
		"web-02.internal.example.org",
	}
	// Permute codes deterministically so rank must reorder them.
	order := []int{12, 5, 0, 9, 2, 10, 4, 8, 1, 11, 7, 3, 6}
	dict := make([]colString, len(vals))
	var texts colTexts
	for i, s := range vals {
		dict[i] = colString{text: []byte(s)}
		texts.id(colString{text: []byte(s)})
	}
	codes := make([]int64, len(order))
	for i, idx := range order {
		codes[i] = int64(idx)
	}

	var sDict, sText colSort
	kDict := colSortKey{
		vec: colVec{ints: codes, dict: dict},
		typ: colType{kind: colText},
	}
	kText := colSortKey{
		vec:   colVec{ints: codes},
		texts: &texts,
		typ:   colType{kind: colText},
	}
	if !sDict.rank(&kDict, len(codes)) {
		t.Fatal("dict rank returned false")
	}
	if !sText.rank(&kText, len(codes)) {
		t.Fatal("texts rank returned false")
	}
	if !slices.Equal(sDict.codes[:len(codes)], sText.codes[:len(codes)]) {
		t.Fatalf("rank mismatch:\n dict=%v\ntext=%v", sDict.codes[:len(codes)], sText.codes[:len(codes)])
	}
	for i, idx := range order {
		if got := sText.codes[i]; got != int64(idx) {
			t.Fatalf("row %d (%q): got rank %d, want %d", i, vals[idx], got, idx)
		}
	}
}
