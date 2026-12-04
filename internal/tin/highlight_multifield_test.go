package tin

import (
	"strings"
	"testing"
)

func TestHighlightAndSnippetsPreserveCaseAndAccents(t *testing.T) {
	ix := NewIndex()
	text := "The Café in Zürich serves Distributed Consensus espresso and strong distributed transactions."
	ix.Add(1, text)

	q, err := ix.ParseTINQL("cafe zurich distributed AND NOT espresso")
	if err != nil {
		t.Fatalf("ParseTINQL: %v", err)
	}
	got := Highlight(text, q, HighlightOptions{OpenTag: "<b>", CloseTag: "</b>"})
	want := "The <b>Café</b> in <b>Zürich</b> serves <b>Distributed</b> Consensus espresso and strong <b>distributed</b> transactions."
	if got != want {
		t.Fatalf("Highlight =\n  %q\nwant:\n  %q", got, want)
	}

	snippets := ExtractSnippets(text, q, HighlightOptions{
		OpenTag:      "<mark>",
		CloseTag:     "</mark>",
		MaxBytes:     48,
		ContextBytes: 10,
		MaxSnippets:  2,
	})
	if len(snippets) == 0 {
		t.Fatal("expected at least one snippet")
	}
	foundMatch := false
	for _, sn := range snippets {
		if strings.Contains(sn.Text, "<mark>") && strings.Contains(sn.Text, "</mark>") {
			foundMatch = true
		}
		if sn.MatchHits <= 0 {
			t.Fatalf("snippet %+v has non-positive MatchHits", sn)
		}
	}
	if !foundMatch {
		t.Fatalf("no snippet contained highlight tags: %+v", snippets)
	}
}

func TestMultiFieldIndexWeightedRanking(t *testing.T) {
	mf, err := NewMultiFieldIndex(
		FieldSpec{Name: "title", Weight: 4.0},
		FieldSpec{Name: "body", Weight: 1.0},
	)
	if err != nil {
		t.Fatalf("NewMultiFieldIndex: %v", err)
	}
	mf.Add(1, map[string]string{
		"title": "Introduction to Databases",
		"body":  "consensus raft raft storage engine",
	})
	mf.Add(2, map[string]string{
		"title": "Raft Consensus Guide",
		"body":  "A concise overview of distributed systems.",
	})

	hits, err := mf.ScoreTINQL("raft", 5, nil)
	if err != nil {
		t.Fatalf("ScoreTINQL: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("len(hits) = %d, want 2", len(hits))
	}
	// Doc 2 matches "raft" in the 4x-weighted title, so it must outrank Doc 1.
	if hits[0].Doc != 2 {
		t.Fatalf("top hit = doc %d (score=%v), want doc 2 over doc 1 (hits=%+v)", hits[0].Doc, hits[0].Score, hits)
	}

	// Dynamic per-query field weight override flips ranking toward body.
	hitsBody, err := mf.ScoreTINQL("raft", 5, map[string]float64{"title": 0.2, "body": 5.0})
	if err != nil {
		t.Fatalf("ScoreTINQL body override: %v", err)
	}
	if len(hitsBody) != 2 || hitsBody[0].Doc != 1 {
		t.Fatalf("body-weighted top hit = %+v, want doc 1 first", hitsBody)
	}
}
