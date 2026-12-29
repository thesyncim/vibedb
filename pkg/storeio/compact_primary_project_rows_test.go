package storeio

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestExtractRowColumns reads chosen rows, some of them twice, from leaves of
// one to many shapes.
func TestExtractRowColumns(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 9))
	fields := []string{"id", "at", "word", "n"}
	var sc MaskProjectScratch
	counted := 0
	for round := range 200 {
		// A leaf of a few unlike rows keeps them as whole documents.
		rows, shapes := 30+random.IntN(220), 1+random.IntN(4)
		keys, docs := make([]string, rows), make([]string, rows)
		ats, words, ns := make([]int64, rows), make([]string, rows), make([]int64, rows)
		at := int64(1700000000000)
		step := 1 + random.Int64N(5000)
		for i := range rows {
			at += random.Int64N(step) - step/3
			ats[i], words[i], ns[i] = at, "", int64(random.IntN(9))*7-20
			for range random.IntN(12) {
				words[i] += string(rune('a' + random.IntN(20)))
			}
			keys[i] = fmt.Sprintf("row-%06d", i*3)
			// A member that some rows lack makes a shape.
			extra := ""
			for shape := range random.IntN(shapes) {
				extra += fmt.Sprintf(`"x%d":%d,`, shape, i)
			}
			docs[i] = fmt.Sprintf(`{"at":%d,%s"id":"name-%05d","n":%d,"word":%q}`,
				ats[i], extra, i*i%30011, ns[i], words[i])
		}
		view := buildTestCompactStripe(t, keys, docs)
		var ranks []int
		one := 1 + random.IntN(20)
		for rank := range rows {
			if random.IntN(one) == 0 {
				ranks = append(ranks, rank)
				if random.IntN(6) == 0 {
					ranks = append(ranks, rank)
				}
			}
		}
		if len(ranks) == 0 {
			ranks = append(ranks, random.IntN(rows))
		}
		got, ok, err := view.ExtractRowColumns(ranks, fields, &sc)
		if err != nil || !ok || got != len(ranks) {
			t.Fatalf("round %d: %d rows of %d, projected %v, %v", round, got, len(ranks), ok, err)
		}
		for i, rank := range ranks {
			if id := fmt.Sprintf("name-%05d", rank*rank%30011); string(sc.Col(0, i).Text) != id ||
				sc.Col(1, i).IntVal != ats[rank] || string(sc.Col(2, i).Text) != words[rank] ||
				sc.Col(3, i).IntVal != ns[rank] {
				t.Fatalf("round %d: row %d is %s, got %+v %+v %+v %+v", round, rank, docs[rank],
					sc.Col(0, i), sc.Col(1, i), sc.Col(2, i), sc.Col(3, i))
			}
		}
		if view.shapeCount == 1 {
			continue
		}
		sc.shapes, sc.ordinals = sc.shapes[:0], sc.ordinals[:0]
		if !view.countShapeOrdinals(&sc) {
			continue
		}
		counted++
		var shapesOf, ordinals []int
		for _, rank := range ranks {
			shape := view.rowShape(rank)
			shapesOf, ordinals = append(shapesOf, shape), append(ordinals, view.shapeOrdinal(rank, shape))
		}
		if !slices.Equal(sc.shapes, shapesOf) || !slices.Equal(sc.ordinals, ordinals) {
			t.Fatalf("round %d: shapes %v and ordinals %v, want %v and %v",
				round, sc.shapes, sc.ordinals, shapesOf, ordinals)
		}
	}
	if counted < 50 {
		t.Fatalf("counted the shapes of only %d leaves", counted)
	}
}

// TestExtractMaskColumnsBounds compares the rows between two keys with those a
// plain comparison picks, with few and many rows selected.
func TestExtractMaskColumnsBounds(t *testing.T) {
	random := rand.New(rand.NewPCG(4, 1))
	var sc MaskProjectScratch
	for round := range 400 {
		rows := 1 + random.IntN(250)
		keys, docs := make([]string, rows), make([]string, rows)
		for i := range rows {
			keys[i] = fmt.Sprintf("row-%06d", i*3)
			docs[i] = fmt.Sprintf(`{"id":%d,"word":"w%d"}`, i, i%7)
		}
		view := buildTestCompactStripe(t, keys, docs)
		var lower, upper []byte
		if random.IntN(3) != 0 {
			lower = fmt.Appendf(nil, "row-%06d", random.IntN(rows*3+3))
		}
		if random.IntN(3) != 0 {
			upper = fmt.Appendf(nil, "row-%06d", random.IntN(rows*3+3))
		}
		exclusive := random.IntN(2) == 0
		var selected [4]uint64
		var want []int64
		one := 1 + random.IntN(12)
		for i, key := range keys {
			if random.IntN(one) != 0 {
				continue
			}
			selected[i>>6] |= 1 << (i & 63)
			if (len(lower) == 0 || key > string(lower) || !exclusive && key == string(lower)) &&
				(len(upper) == 0 || key < string(upper)) {
				want = append(want, int64(i))
			}
		}
		for _, skipKeys := range []bool{false, true} {
			got, ok, err := view.ExtractMaskColumnsSkipKeys(
				selected, []string{"id"}, lower, upper, exclusive, skipKeys, &sc)
			if err != nil || !ok || got != len(want) {
				t.Fatalf("round %d: %d rows, want %d, projected %v, %v", round, got, len(want), ok, err)
			}
			for i, id := range want {
				if sc.Col(0, i).IntVal != id || int64(sc.Slot(i)) != id || !skipKeys && string(sc.Key(i)) != keys[id] {
					t.Fatalf("round %d: row %d is %+v, want %d", round, i, sc.Col(0, i), id)
				}
			}
		}
	}
}
