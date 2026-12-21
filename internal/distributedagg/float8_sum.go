package distributedagg

import (
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/exchange"
	queryengine "github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// float8Sum is a SUM over float8 partials. PostgreSQL combines parallel
// float8 sums by float8pl, in double precision, so the merge adds doubles
// rather than exact decimals: shards summing 0.1 and 0.2 merge to
// 0.30000000000000004, as one PostgreSQL node answers.
type float8Sum struct {
	value float64
	set   bool
}

func (s *float8Sum) add(cell exchange.Cell) error {
	if cell.Null {
		return nil
	}
	f, err := strconv.ParseFloat(byteview.String(trimJSONSpace(cell.Bytes)), 64)
	if err != nil && !math.IsInf(f, 0) {
		return fmt.Errorf("%w: float8 SUM state is not a number", ErrAggregate)
	}
	if !s.set {
		s.value, s.set = f, true
		return nil
	}
	sum := s.value + f
	if math.IsInf(sum, 0) && !math.IsInf(s.value, 0) && !math.IsInf(f, 0) {
		return queryengine.ErrFloat8Overflow
	}
	s.value = sum
	return nil
}

// appendTo spells the sum as a shard spells a float8 cell.
func (s *float8Sum) appendTo(dst []byte) []byte {
	return strconv.AppendFloat(dst, s.value, 'g', -1, 64)
}
