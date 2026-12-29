package snapshotmodel

import (
	"errors"
	"math"
	"strconv"
)

var errHLCLogicalOverflow = errors.New("logical counter overflow")

// hlcTimestamp is a model-local hybrid logical clock timestamp matching
// internal/hlc.Timestamp semantics without coupling snapshotmodel tests to hlc.
type hlcTimestamp struct {
	WallTime int64
	Logical  int32
}

func (t hlcTimestamp) Less(other hlcTimestamp) bool {
	return t.WallTime < other.WallTime || (t.WallTime == other.WallTime && t.Logical < other.Logical)
}

func (t hlcTimestamp) IsEmpty() bool {
	return t.WallTime == 0 && t.Logical == 0
}

func (t hlcTimestamp) Prev() hlcTimestamp {
	if t.WallTime == 0 && t.Logical == 0 {
		return hlcTimestamp{}
	}
	if t.Logical > 0 {
		return hlcTimestamp{WallTime: t.WallTime, Logical: t.Logical - 1}
	}
	if t.Logical == 0 {
		if t.WallTime > math.MinInt64 {
			return hlcTimestamp{WallTime: t.WallTime - 1, Logical: math.MaxInt32}
		}
		return hlcTimestamp{WallTime: math.MinInt64, Logical: 0}
	}
	if t.Logical > math.MinInt32 {
		return hlcTimestamp{WallTime: t.WallTime, Logical: t.Logical - 1}
	}
	if t.WallTime > math.MinInt64 {
		return hlcTimestamp{WallTime: t.WallTime - 1, Logical: math.MaxInt32}
	}
	return hlcTimestamp{WallTime: math.MinInt64, Logical: math.MinInt32}
}

func (t hlcTimestamp) Add(wallDelta int64, logicalDelta int32) hlcTimestamp {
	wall := t.WallTime + wallDelta
	if wallDelta > 0 && t.WallTime > math.MaxInt64-wallDelta {
		wall = math.MaxInt64
	} else if wallDelta < 0 && t.WallTime < math.MinInt64-wallDelta {
		wall = math.MinInt64
	}
	sum := int64(t.Logical) + int64(logicalDelta)
	if sum > math.MaxInt32 {
		sum = math.MaxInt32
	} else if sum < math.MinInt32 {
		sum = math.MinInt32
	}
	return hlcTimestamp{WallTime: wall, Logical: int32(sum)}
}

func (t hlcTimestamp) String() string {
	var buf [32]byte
	b := strconv.AppendInt(buf[:0], t.WallTime, 10)
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(t.Logical), 10)
	return string(b)
}

// hlcClock is a single-threaded hybrid logical clock matching
// internal/hlc.NewClock(phys, 0) for the deterministic snapshotmodel simulator.
type hlcClock struct {
	phys    func() int64
	wall    int64
	logical int32
}

func newHLCClock(phys func() int64) *hlcClock {
	return &hlcClock{phys: phys}
}

func (c *hlcClock) Now() hlcTimestamp {
	pt := c.phys()
	if pt > c.wall {
		c.wall = pt
		c.logical = 0
	} else if c.logical < 0 {
		c.logical = 0
	} else if c.logical < math.MaxInt32 {
		c.logical++
	} else if c.wall < math.MaxInt64 {
		c.wall++
		c.logical = 0
	} else {
		c.wall = math.MaxInt64
		c.logical = math.MaxInt32
	}
	return hlcTimestamp{WallTime: c.wall, Logical: c.logical}
}

func (c *hlcClock) Update(remote hlcTimestamp) (hlcTimestamp, error) {
	pt := c.phys()
	var (
		newW int64
		newL int32
		err  error
	)
	switch {
	case pt > c.wall && pt > remote.WallTime:
		newW, newL = pt, 0
	case c.wall > remote.WallTime:
		newW, newL, err = advanceHLCLogical(c.wall, c.logical)
	case remote.WallTime > c.wall:
		newW, newL, err = advanceHLCLogical(remote.WallTime, remote.Logical)
	default:
		maxL := c.logical
		if remote.Logical >= maxL {
			maxL = remote.Logical
		}
		newW, newL, err = advanceHLCLogical(c.wall, maxL)
	}
	if err != nil {
		return hlcTimestamp{}, err
	}
	c.wall, c.logical = newW, newL
	return hlcTimestamp{WallTime: newW, Logical: newL}, nil
}

func advanceHLCLogical(wall int64, logical int32) (int64, int32, error) {
	if logical < 0 {
		return wall, 0, nil
	}
	if logical < math.MaxInt32 {
		return wall, logical + 1, nil
	}
	if wall == math.MaxInt64 {
		return 0, 0, errHLCLogicalOverflow
	}
	return wall + 1, 0, nil
}
