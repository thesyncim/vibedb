package gateway

import queryplanner "github.com/thesyncim/vibedb/planner"

// Re-export the cold statistics vocabulary at the gateway catalog boundary so
// topology publishers do not need to translate identical records.
type GroupStatistics = queryplanner.GroupStatistics
type TupleFrequency = queryplanner.TupleFrequency
type TableStatistics = queryplanner.TableStatistics
type PartitionStatistics = queryplanner.PartitionStatistics
type ColumnStatistics = queryplanner.ColumnStatistics
type ValueFrequency = queryplanner.ValueFrequency
type HistogramBucket = queryplanner.HistogramBucket
type Estimate = queryplanner.Estimate
type TableStatistic = queryplanner.TableStatistic

// Statistics returns the immutable statistics view for table in this exact
// routing generation (or the CatalogHolder's fresher live ANALYZE overlay).
// Missing statistics are ordinary and report false.
func (s *Snapshot) Statistics(table string) (TableStatistic, bool) {
	if s == nil {
		return TableStatistic{}, false
	}
	if s.liveStatistics != nil {
		if live := s.liveStatistics.Load(); live != nil {
			if stat, ok := live.Table(table); ok {
				if s.statistics == nil || live.Generation() >= s.generation {
					return stat, true
				}
				if _, hasExplicit := s.statistics.Table(table); !hasExplicit {
					return stat, true
				}
			}
		}
	}
	if s.statistics == nil {
		return TableStatistic{}, false
	}
	return s.statistics.Table(table)
}

// StatsEpoch reports the monotonic live-statistics epoch associated with this
// snapshot's CatalogHolder, or 0 for standalone snapshots.
func (s *Snapshot) StatsEpoch() uint64 {
	if s == nil || s.liveStatsEpoch == nil {
		return 0
	}
	return s.liveStatsEpoch.Load()
}

// PlannerStatisticsBytes reports the retained compact statistics directories,
// sparse skew/histogram runs, and interned string arena.
func (s *Snapshot) PlannerStatisticsBytes() uint64 {
	if s == nil {
		return 0
	}
	var total uint64
	if s.statistics != nil {
		total += s.statistics.RetainedBytes()
	}
	if s.liveStatistics != nil {
		if live := s.liveStatistics.Load(); live != nil {
			total += live.RetainedBytes()
		}
	}
	return total
}
