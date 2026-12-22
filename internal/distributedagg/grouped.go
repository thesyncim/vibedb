package distributedagg

import (
	"fmt"
	"math"
	"math/big"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
)

type outputArena struct {
	chunks  [][]byte
	current []byte
	// rational holds an integer sum printed at a display scale.
	rational big.Rat
}

func (a *outputArena) reserve(need int) int {
	if cap(a.current)-len(a.current) < need {
		size := max(256, 2*cap(a.current))
		if size > 64<<10 {
			size = 64 << 10
		}
		if size < need {
			size = need
		}
		a.current = make([]byte, 0, size)
		a.chunks = append(a.chunks, a.current)
	}
	return len(a.current)
}

func (a *outputArena) appendCount(value *exactCount) []byte {
	need := 21
	if value.wide != nil {
		need = value.wide.BitLen()/3 + 2
	}
	start := a.reserve(need)
	a.current = value.appendTo(a.current)
	return a.current[start:len(a.current):len(a.current)]
}

func (a *outputArena) appendSumInteger(value *exactSum) []byte {
	need := 21
	if value.wide != nil {
		need = value.wide.integer.BitLen()/3 + 3
	}
	start := a.reserve(need)
	a.current = value.appendIntegerTo(a.current)
	return a.current[start:len(a.current):len(a.current)]
}

func (a *outputArena) appendFloat8(value *float8Sum) []byte {
	start := a.reserve(24) // the longest shortest-form double, -2.2250738585072014e-308
	a.current = value.appendTo(a.current)
	return a.current[start:len(a.current):len(a.current)]
}

func (a *outputArena) appendRat(value *exactSum, maxBytes uint64) ([]byte, error) {
	start := a.reserve(64 + int(value.dscale))
	var err error
	a.current, err = value.appendDecimalTo(a.current, &a.rational, maxBytes)
	if err != nil {
		return nil, err
	}
	return a.current[start:len(a.current):len(a.current)], nil
}

// own copies what cell borrows.
func (a *outputArena) own(cell *queryengine.Cell) queryengine.Cell {
	a.reserve(int(queryengine.OwnedCellBytes(*cell)))
	var out queryengine.Cell
	out, a.current = queryengine.OwnCellInto(a.current, *cell)
	return out
}

func (a *outputArena) appendBytes(value []byte) []byte {
	start := a.reserve(len(value))
	a.current = append(a.current, value...)
	return a.current[start:len(a.current):len(a.current)]
}

// Merger is a dense columnar grouped final-aggregation state. It retains one
// packed copy per distinct group key and one accumulator per aggregate column.
type Merger struct {
	kinds     []Kind
	groupKeys []uint16
	cells     [][]queryengine.Cell // of key columns, as they first came
	counts    [][]exactCount
	sums      [][]exactSum
	floatSums [][]float8Sum
	extrema   [][]extreme

	groups        groupTable
	numberScratch []byte
	input         [][]queryengine.Cell // the columns Add is reading
	inputBuf      [8][]queryengine.Cell
	oneTag        [4][1]uint8
	oneNum        [4][1]int64
	oneTxt        [4][1][]byte
	owned         outputArena
	output        outputArena
	retained      uint64
	maxBytes      uint64
}

// NewMerger validates program and reserves only fixed per-column directories;
// group payloads grow lazily under maxBytes.
func NewMerger(kinds []Kind, groupKeys []uint16, maxBytes uint64) (*Merger, error) {
	if len(kinds) == 0 || len(groupKeys) == 0 || maxBytes == 0 {
		return nil, fmt.Errorf("%w: grouped program has no columns, keys, or memory bound", ErrAggregate)
	}
	var seenBuf [32]bool
	seen := seenBuf[:0]
	if len(kinds) <= len(seenBuf) {
		seen = seenBuf[:len(kinds)]
	} else {
		seen = make([]bool, len(kinds))
	}
	for _, column := range groupKeys {
		if int(column) >= len(kinds) || seen[column] || kinds[column] != None {
			return nil, fmt.Errorf("%w: grouped key program is invalid", ErrAggregate)
		}
		seen[column] = true
	}
	for column, kind := range kinds {
		if !kind.Valid() || (kind == None && !seen[column]) {
			return nil, fmt.Errorf("%w: grouped projection column %d is invalid", ErrAggregate, column)
		}
	}
	return &Merger{
		kinds: append([]Kind(nil), kinds...), groupKeys: append([]uint16(nil), groupKeys...),
		groups:   newGroupTable(len(groupKeys)),
		maxBytes: maxBytes, cells: make([][]queryengine.Cell, len(kinds)), counts: make([][]exactCount, len(kinds)),
		sums: make([][]exactSum, len(kinds)), floatSums: make([][]float8Sum, len(kinds)),
		extrema: make([][]extreme, len(kinds)),
	}, nil
}

// Reserve pre-sizes the merger's group table and columnar accumulator slices
// for up to groupsHint distinct groups, clamped to the merger's maxBytes
// admission budget so callers cannot over-allocate before admission checks.
func (m *Merger) Reserve(groupsHint int) {
	if m == nil || groupsHint <= 0 || m.groups.n != 0 {
		return
	}
	perGroupMin := uint64(96 + len(m.kinds)*192)
	maxGroups := m.maxBytes / perGroupMin
	if maxGroups == 0 {
		return
	}
	const (
		reserveCap      = 1 << 20
		maxReserveCells = 4 << 20
	)
	hintCap := min(reserveCap, max(1, maxReserveCells/len(m.kinds)))
	if uint64(groupsHint) > maxGroups {
		groupsHint = int(min(maxGroups, uint64(hintCap)))
	}
	if groupsHint > hintCap {
		groupsHint = hintCap
	}
	if groupsHint <= 0 {
		return
	}
	m.groups.reserve(groupsHint)
	for column, kind := range m.kinds {
		if kind == None && cap(m.cells[column]) < groupsHint {
			m.cells[column] = make([]queryengine.Cell, 0, groupsHint)
		}
		switch kind {
		case Count:
			if cap(m.counts[column]) < groupsHint {
				m.counts[column] = make([]exactCount, 0, groupsHint)
			}
		case Sum:
			if cap(m.sums[column]) < groupsHint {
				m.sums[column] = make([]exactSum, 0, groupsHint)
			}
		case SumFloat8:
			if cap(m.floatSums[column]) < groupsHint {
				m.floatSums[column] = make([]float8Sum, 0, groupsHint)
			}
		case Min, Max, MinText, MaxText, MinTimeTZ, MaxTimeTZ, MinInterval, MaxInterval:
			if cap(m.extrema[column]) < groupsHint {
				m.extrema[column] = make([]extreme, 0, groupsHint)
			}
		}
	}
}

// Add consumes every row of rows, and names the row that failed. All retained
// keys and extrema are copied into packed arenas before Add returns.
func (m *Merger) Add(rows *colwire.Rows) (int, error) {
	if rows.Len() == 0 {
		return 0, nil
	}
	if m == nil || rows.Columns() != len(m.kinds) {
		return 0, fmt.Errorf("%w: grouped row width is invalid", ErrAggregate)
	}
	if m.input == nil && len(m.kinds) <= len(m.inputBuf) {
		m.input = m.inputBuf[:0]
	} else {
		m.input = m.input[:0]
	}
	for column := range m.kinds {
		m.input = append(m.input, rows.Column(column))
	}
	defer clear(m.input)
	n, err := rows.Len(), error(nil)
	skipHash := m.groups.n == 0 && n == 1 && len(m.groups.slots) == 0 && len(m.groupKeys) <= 4
	if !skipHash {
		m.groups.begin(n)
	}
	for k, column := range m.groupKeys {
		if skipHash {
			page := &m.groups.page[k]
			page.tags, page.nums, page.texts = m.oneTag[k][:1], m.oneNum[k][:1], m.oneTxt[k][:0]
			cell := &m.input[column][0]
			if v, ok := cell.Int64(); ok {
				page.tags[0], page.nums[0] = tagNumber, v
			} else if !m.groups.loadCell(page, 0, cell) {
				n, err = 0, fmt.Errorf("%w: group key column %d is not valid JSON", ErrAggregate, column)
			}
			continue
		}
		if read := m.groups.load(k, m.input[column][:n]); read < n {
			n, err = read, fmt.Errorf("%w: group key column %d is not valid JSON", ErrAggregate, column)
		}
	}
	if found, failed := m.groups.find(n, m.addGroup); failed != nil {
		n, err = found, failed
	}
	if skipHash {
		for k := range m.groupKeys {
			m.groups.page[k] = keyValues{}
			m.oneTxt[k][0] = nil
		}
	}
	for column := range m.kinds {
		if read, failed := m.addColumn(column, m.groups.ids[:n]); failed != nil {
			n, err = read, failed
		}
	}
	if err != nil {
		return n, err
	}
	return 0, nil
}

// extend adds zero states up to n groups.
func extend[T any](states []T, n int) []T { return append(states, make([]T, n-len(states))...) }

// addColumn adds one column to the states of the rows' groups. It stops at the
// first row that fails.
func (m *Merger) addColumn(column int, ids []uint32) (int, error) {
	cells := m.input[column][:len(ids)]
	switch kind := m.kinds[column]; kind {
	case None:
	case Count:
		m.counts[column] = extend(m.counts[column], m.groups.n)
		states := m.counts[column]
		for row, id := range ids {
			state := &states[id]
			if value, ok := nativeInt(&cells[row]); ok && value >= 0 && state.wide == nil && ^uint64(0)-state.small >= uint64(value) {
				state.small += uint64(value)
				continue
			}
			previous := state.retainedBytes()
			if err := addCount(state, &cells[row], m.maxBytes); err != nil {
				return row, err
			}
			if err := m.growState(previous, state.retainedBytes()); err != nil {
				return row, err
			}
		}
	case SumFloat8:
		m.floatSums[column] = extend(m.floatSums[column], m.groups.n)
		for row, id := range ids {
			if err := m.floatSums[column][id].add(&cells[row]); err != nil {
				return row, err
			}
		}
	case Sum:
		m.sums[column] = extend(m.sums[column], m.groups.n)
		states := m.sums[column]
		for row, id := range ids {
			state := &states[id]
			if value, ok := nativeInt(&cells[row]); ok && state.addSmall(value, 0) {
				continue
			}
			previous := state.retainedBytes()
			var err error
			m.numberScratch, err = state.add(&cells[row], m.maxBytes, m.numberScratch[:0])
			if err != nil {
				return row, err
			}
			if err := m.growState(previous, state.retainedBytes()); err != nil {
				return row, err
			}
		}
	case Min, Max, MinText, MaxText, MinTimeTZ, MaxTimeTZ, MinInterval, MaxInterval:
		m.extrema[column] = extend(m.extrema[column], m.groups.n)
		_, maximum, order := kind.Extreme()
		for row, id := range ids {
			if err := m.addExtreme(&m.extrema[column][id], &cells[row], maximum, order); err != nil {
				return row, err
			}
		}
	default:
		return 0, fmt.Errorf("%w: aggregate kind %d has no grouped combiner", ErrAggregate, kind)
	}
	return len(ids), nil
}

// addGroup makes room for the group that the page's row starts, and gives it
// copies of its key.
func (m *Merger) addGroup(row int) error {
	size := uint64(96 + len(m.kinds)*192)
	for k, column := range m.groupKeys {
		size += uint64(queryengine.OwnedCellBytes(m.input[column][row])) + 16
		if page := &m.groups.page[k]; hasText(page.tags[row]) {
			size += uint64(page.nums[row])
		}
	}
	if err := m.charge(size); err != nil {
		return err
	}
	for k, column := range m.groupKeys {
		cell := m.owned.own(&m.input[column][row])
		m.cells[column] = append(m.cells[column], cell)
		if page := &m.groups.page[k]; hasText(page.tags[row]) {
			if text, ok := cell.TextBytes(); ok {
				page.texts[row] = text
			} else {
				page.texts[row] = m.owned.appendBytes(page.texts[row])
			}
		}
	}
	return nil
}

func (m *Merger) addExtreme(state *extreme, cell *queryengine.Cell, maximum bool, order queryengine.ExtremeOrder) error {
	if cell.IsNull() {
		return nil
	}
	in, scratch, err := parseExtreme(cell, order, m.numberScratch)
	m.numberScratch = scratch
	if err != nil {
		return err
	}
	if !state.replaces(in, maximum, order) {
		return nil
	}
	if err := m.charge(uint64(int(queryengine.OwnedCellBytes(*cell)) + len(in.text))); err != nil {
		return err
	}
	state.cell, state.number, state.short, state.set = m.owned.own(cell), nil, in.short, true
	if in.spelling != nil {
		if state.number = trimJSONSpace(state.cell.Payload()); state.number == nil {
			state.number = in.spelling // written for this cell alone
		}
	}
	state.text = nil
	if order.Textual() {
		state.text = m.owned.appendBytes(in.text)
	}
	return nil
}

func (m *Merger) growState(previous, current uint64) error {
	if current <= previous {
		return nil
	}
	return m.charge(current - previous)
}

func (m *Merger) charge(n uint64) error {
	if ^uint64(0)-m.retained < n {
		return fmt.Errorf("%w: grouped state byte accounting overflow", ErrLimit)
	}
	m.retained += n
	if m.retained > m.maxBytes {
		return fmt.Errorf("%w: grouped state %d bytes exceeds %d-byte cap", ErrLimit, m.retained, m.maxBytes)
	}
	return nil
}

// Finish returns one row per group, in the order the groups first came. The
// rows borrow the merger's memory, which nothing writes again.
func (m *Merger) Finish() (colwire.Rows, error) {
	if m == nil {
		return colwire.Rows{}, fmt.Errorf("%w: nil grouped merger", ErrAggregate)
	}
	groups := m.groups.n
	if groups == 0 {
		return colwire.NewRows(len(m.kinds), 0), nil
	}
	var rows colwire.Rows
	var outputBytes uint64
	for column, kind := range m.kinds {
		cells := m.cells[column]
		if kind != None {
			cells = make([]queryengine.Cell, groups)
			for i := range cells {
				cells[i] = queryengine.NullCell()
			}
		}
		for group := range cells {
			cell := &cells[group]
			var err error
			switch kind {
			case None:
			case Count:
				state := &m.counts[column][group]
				if state.wide == nil && state.small <= math.MaxInt64 {
					*cell = queryengine.Int64Cell(int64(state.small))
				} else {
					*cell, err = queryengine.ParseJSONCell(m.output.appendCount(state))
				}
			case SumFloat8:
				if state := &m.floatSums[column][group]; state.set {
					*cell, err = queryengine.ParseJSONCell(m.output.appendFloat8(state))
				}
			case Sum:
				switch state := &m.sums[column][group]; {
				case !state.set:
				case state.wide == nil && state.dscale == 0:
					*cell = queryengine.Int64Cell(state.small)
				case !state.isFraction() && state.dscale == 0:
					*cell, err = queryengine.ParseJSONCell(m.output.appendSumInteger(state))
				default:
					var spelling []byte
					if spelling, err = m.output.appendRat(state, m.maxBytes); err == nil {
						*cell, err = queryengine.ParseJSONCell(spelling)
					}
				}
			default:
				if state := &m.extrema[column][group]; state.set {
					*cell = state.cell
				}
			}
			if err != nil {
				return colwire.Rows{}, err
			}
			outputBytes += uint64(queryengine.CellPayloadSize(cell))
			if m.retained > m.maxBytes || outputBytes > m.maxBytes-m.retained {
				return colwire.Rows{}, fmt.Errorf("%w: grouped output %d bytes exceeds %d-byte cap", ErrLimit, outputBytes, m.maxBytes)
			}
		}
		rows.SetColumn(column, cells)
	}
	return rows, nil
}
