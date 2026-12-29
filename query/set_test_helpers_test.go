package query

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibejson"
)

const setTestMissing = "<missing>"

func buildSetTestSpool(t testing.TB, rows [][]string) relationSpool {
	t.Helper()
	columns := 0
	if len(rows) != 0 {
		columns = len(rows[0])
	}
	return buildSetTestSpoolColumns(t, rows, columns)
}

func buildSetTestSpoolColumns(
	t testing.TB,
	rows [][]string,
	columns int,
) relationSpool {
	t.Helper()
	payload := int64(0)
	for row := range rows {
		if len(rows[row]) != columns {
			t.Fatalf("row %d has %d columns, want %d", row, len(rows[row]), columns)
		}
		for column := range rows[row] {
			payload = saturatedBytes(
				payload,
				int64(relationCellOwnedBytes(setTestCell(rows[row][column]))),
			)
		}
	}
	var spool relationSpool
	if err := spool.begin(len(rows), columns, payload); err != nil {
		t.Fatal(err)
	}
	for row := range rows {
		for column := range rows[row] {
			owned, err := spool.ownCell(setTestCell(rows[row][column]), nil)
			if err != nil {
				t.Fatal(err)
			}
			spool.columns[column].cells[row] = owned
		}
	}
	if spool.dataBytes() != spool.plannedData {
		t.Fatalf("test spool data = %d, planned %d", spool.dataBytes(), spool.plannedData)
	}
	return spool
}

func setTestCell(src string) Cell {
	if src == setTestMissing {
		return Cell{kind: TypeNull, flag: cellMissing, raw: nullBytes}
	}
	var decoded []byte
	return cellFromScalar(classifyRawInto(
		vibejson.RawValue{Src: []byte(src)}, &decoded,
	))
}

func (spool *relationSpool) testRows() [][]string {
	rows := make([][]string, spool.rows)
	for row := 0; row < spool.rows; row++ {
		rows[row] = make([]string, len(spool.columns))
		for column := range spool.columns {
			value := spool.scalarAt(column, row)
			if value.kind == kindNull && value.raw == nil {
				rows[row][column] = setTestMissing
				continue
			}
			rows[row][column] = string(value.raw)
		}
	}
	return rows
}

func assertSetRows(t testing.TB, spool *relationSpool, want [][]string) {
	t.Helper()
	got := spool.testRows()
	if !equalSetTestRows(got, want) {
		t.Fatalf("set rows = %v, want %v", got, want)
	}
}

func equalSetTestRows(left, right [][]string) bool {
	if len(left) != len(right) {
		return false
	}
	for row := range left {
		if !slices.Equal(left[row], right[row]) {
			return false
		}
	}
	return true
}

func (spool *relationSpool) testRow(row int) []string {
	result := make([]string, len(spool.columns))
	for column := range spool.columns {
		value := spool.scalarAt(column, row)
		if value.kind == kindNull && value.raw == nil {
			result[column] = setTestMissing
		} else {
			result[column] = string(value.raw)
		}
	}
	return result
}

type setTreeTestSource struct {
	rows    [][]Cell
	columns int
	onCell  func(row, column int)
}

func (s *setTreeTestSource) Rows() int { return len(s.rows) }

func (s *setTreeTestSource) Columns() int {
	if s.columns != 0 || len(s.rows) == 0 {
		return s.columns
	}
	return len(s.rows[0])
}

func (s *setTreeTestSource) Cell(row, column int) Cell {
	if s.onCell != nil {
		s.onCell(row, column)
	}
	return s.rows[row][column]
}

type setTreeTestProgram struct {
	sources []SetTreeSource
	calls   int
	errAt   int
	err     error
}

func (p *setTreeTestProgram) Leaf(source int, _ *CancelFlag) (SetTreeSource, error) {
	p.calls++
	if p.err != nil && source == p.errAt {
		return nil, p.err
	}
	if source < 0 || source >= len(p.sources) {
		return nil, fmt.Errorf("test source %d is out of range", source)
	}
	return p.sources[source], nil
}

func setTreeTestJSONCell(src string) Cell {
	if src == "<missing>" {
		return Cell{kind: TypeNull, flag: cellMissing, raw: nullBytes}
	}
	var decoded []byte
	return cellFromScalar(classifyRawInto(
		vibejson.RawValue{Src: []byte(src)}, &decoded,
	))
}

func setTreeTestSourceRows(rows ...[]string) *setTreeTestSource {
	source := &setTreeTestSource{rows: make([][]Cell, len(rows))}
	for row := range rows {
		source.rows[row] = make([]Cell, len(rows[row]))
		for column, value := range rows[row] {
			source.rows[row][column] = setTreeTestJSONCell(value)
		}
	}
	return source
}

func setTreeResultJSON(result SetTreeResult) [][]string {
	rows := make([][]string, result.Rows())
	for row := range rows {
		rows[row] = make([]string, result.Columns())
		for column := range rows[row] {
			if result.Missing(row, column) {
				rows[row][column] = "<missing>"
				continue
			}
			rows[row][column] = string(result.Cell(row, column).JSON())
		}
	}
	return rows
}
