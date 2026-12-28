package sql

// Keep the SQL spelling and default output label together. The printer and
// wire protocol need both without allocating a name for every result column.
type functionName struct {
	sql   string
	label string
}

var aggregateNames = [...]functionName{
	AggCount:     {"COUNT", "count"},
	AggSum:       {"SUM", "sum"},
	AggAvg:       {"AVG", "avg"},
	AggMin:       {"MIN", "min"},
	AggMax:       {"MAX", "max"},
	AggStringAgg: {"STRING_AGG", "string_agg"},
	AggArrayAgg:  {"ARRAY_AGG", "array_agg"},
	AggJsonAgg:   {"JSON_AGG", "json_agg"},
	AggBoolAnd:   {"BOOL_AND", "bool_and"},
	AggBoolOr:    {"BOOL_OR", "bool_or"},
}

// String answers the aggregate's SQL spelling, or "" for AggNone.
func (k AggKind) String() string {
	if int(k) >= len(aggregateNames) {
		return ""
	}
	return aggregateNames[k].sql
}

// OutputName returns the default PostgreSQL result column name.
func (k AggKind) OutputName() string {
	if int(k) >= len(aggregateNames) {
		return ""
	}
	return aggregateNames[k].label
}

var windowNames = [...]functionName{
	WindowRowNumber:   {"ROW_NUMBER", "row_number"},
	WindowRank:        {"RANK", "rank"},
	WindowDenseRank:   {"DENSE_RANK", "dense_rank"},
	WindowLag:         {"LAG", "lag"},
	WindowLead:        {"LEAD", "lead"},
	WindowCount:       {"COUNT", "count"},
	WindowSum:         {"SUM", "sum"},
	WindowAvg:         {"AVG", "avg"},
	WindowMin:         {"MIN", "min"},
	WindowMax:         {"MAX", "max"},
	WindowNTile:       {"NTILE", "ntile"},
	WindowPercentRank: {"PERCENT_RANK", "percent_rank"},
	WindowCumeDist:    {"CUME_DIST", "cume_dist"},
	WindowFirstValue:  {"FIRST_VALUE", "first_value"},
	WindowLastValue:   {"LAST_VALUE", "last_value"},
	WindowNthValue:    {"NTH_VALUE", "nth_value"},
}

// String answers the canonical SQL spelling of k.
func (k WindowFunctionKind) String() string {
	if int(k) >= len(windowNames) {
		return ""
	}
	return windowNames[k].sql
}

// OutputName returns the default PostgreSQL result column name.
func (k WindowFunctionKind) OutputName() string {
	if int(k) >= len(windowNames) {
		return ""
	}
	return windowNames[k].label
}
