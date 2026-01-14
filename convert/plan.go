// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package convert

import (
	"cmp"
	"log/slog"
	"slices"
	"time"

	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
	"github.com/thanos-io/thanos/pkg/block/metadata"
)

const (
	DefaultPartitionLookback = 24 * time.Hour
	DefaultPartitionMaxSteps = 0
)

type Step struct {
	Date      util.Date
	Partition *util.Partition
	Sources   []metadata.Meta
}

func (s Step) String() string {
	if s.Partition != nil {
		return s.Partition.String()
	}
	return s.Date.String()
}

type Plan struct {
	Steps []Step
}

type Planner struct {
	logger *slog.Logger
	// Do not create parquet blocks that are younger then this.
	notAfter time.Time

	// Maximum number of steps to plan for historical conversions
	historicalMaxSteps int

	// Duration of each partition (sub-daily granularity)
	partitionDuration time.Duration

	// Maximum number of partition steps per planning cycle
	partitionMaxSteps int

	// How far back from notAfter to look for data to partition
	partitionLookback time.Duration
}

func NewPlanner(logger *slog.Logger, notAfter time.Time, historicalMaxSteps int, partitionDuration time.Duration, partitionMaxSteps int, partitionLookback time.Duration) Planner {
	if partitionLookback == 0 {
		partitionLookback = DefaultPartitionLookback
	}
	return Planner{
		logger:             logger,
		notAfter:           notAfter,
		historicalMaxSteps: historicalMaxSteps,
		partitionDuration:  partitionDuration,
		partitionMaxSteps:  partitionMaxSteps,
		partitionLookback:  partitionLookback,
	}
}

// PlanPartitions plans partitions for recent data only (within lookback window).
// Partitions are for fresh data where daily blocks aren't ready yet.
// Older days should use daily block conversion (PlanHistorical) instead.
//
// The 24h window is measured backwards from notAfter:
//   - lookbackCutoff = notAfter - 24h
//   - Only days that overlap with [lookbackCutoff, notAfter] get partitions
func (p Planner) PlanPartitions(tsdbMetas map[string]metadata.Meta, parquetMetas map[string]schema.Meta) Plan {
	logger := p.logger.With(slog.String("component", "PlanPartitions"))
	lookbackCutoff := p.notAfter.Add(-p.partitionLookback)

	logger.Debug("planning partitions",
		slog.String("notAfter", p.notAfter.Format(time.RFC3339)),
		slog.String("lookbackCutoff", lookbackCutoff.Format(time.RFC3339)),
		slog.String("partitionLookback", p.partitionLookback.String()),
		slog.String("partitionDuration", p.partitionDuration.String()),
		slog.Int("tsdb_blocks_count", len(tsdbMetas)),
		slog.Int("parquet_blocks_count", len(parquetMetas)),
	)

	// Find all days that have daily parquet blocks
	daysWithDailyBlocks := make(map[string]struct{})
	for name, pq := range parquetMetas {
		if schema.IsPartition(name) {
			continue
		}
		for _, date := range util.SplitIntoDates(pq.Mint, pq.Maxt) {
			daysWithDailyBlocks[date.String()] = struct{}{}
			logger.Debug("day has daily block",
				slog.String("day", date.String()),
				slog.String("block_name", name),
			)
		}
	}

	logger.Debug("days with daily blocks",
		slog.Int("count", len(daysWithDailyBlocks)),
	)

	// Find TSDB blocks that cover days within the partition window and don't have daily blocks
	dayToBlocks := make(map[string]map[string]metadata.Meta)
	for ulid, tsdb := range tsdbMetas {
		for _, date := range util.SplitIntoDates(tsdb.MinTime, tsdb.MaxTime) {
			dayStr := date.String()

			// Check if this day overlaps with the lookback window [lookbackCutoff, notAfter]
			// Day range is [date.MinT, date.MaxT)
			dayStart := time.UnixMilli(date.MinT())
			dayEnd := time.UnixMilli(date.MaxT())

			// Day overlaps with window if: dayEnd > lookbackCutoff AND dayStart < notAfter
			if !dayEnd.After(lookbackCutoff) || !dayStart.Before(p.notAfter) {
				logger.Debug("skipping day (outside 24h window)",
					slog.String("day", dayStr),
					slog.String("dayStart", dayStart.Format(time.RFC3339)),
					slog.String("dayEnd", dayEnd.Format(time.RFC3339)),
					slog.String("ulid", ulid),
				)
				continue
			}

			// Skip days that already have daily blocks
			if _, hasDailyBlock := daysWithDailyBlocks[dayStr]; hasDailyBlock {
				logger.Debug("skipping day with daily block",
					slog.String("day", dayStr),
					slog.String("ulid", ulid),
				)
				continue
			}

			if dayToBlocks[dayStr] == nil {
				dayToBlocks[dayStr] = make(map[string]metadata.Meta)
			}
			dayToBlocks[dayStr][ulid] = tsdb
		}
	}

	logger.Debug("days eligible for partition conversion",
		slog.Int("count", len(dayToBlocks)),
	)

	// Plan partitions for each eligible day
	steps := make([]Step, 0)
	for dayStr, blocks := range dayToBlocks {
		date, err := util.DateFromString(dayStr)
		if err != nil {
			logger.Warn("failed to parse date",
				slog.String("day", dayStr),
				slog.Any("error", err),
			)
			continue
		}

		logger.Debug("planning partitions for day",
			slog.String("day", dayStr),
			slog.Int("blocks", len(blocks)),
		)

		daySteps := p.planDayPartitions(blocks, parquetMetas, date)
		logger.Debug("day partition plan result",
			slog.String("day", dayStr),
			slog.Int("steps", len(daySteps)),
		)
		steps = append(steps, daySteps...)
	}

	if len(steps) == 0 {
		logger.Debug("no partitions to convert")
		return Plan{Steps: nil}
	}

	// Sort steps, most recent first
	slices.SortFunc(steps, func(a, b Step) int {
		aTime := a.Partition.MinT()
		bTime := b.Partition.MinT()
		return cmp.Compare(bTime, aTime)
	})

	// Limit number of steps per plan
	if p.partitionMaxSteps > 0 && len(steps) > p.partitionMaxSteps {
		logger.Debug("limiting partition plan",
			slog.Int("total_eligible", len(steps)),
			slog.Int("partition_max_steps", p.partitionMaxSteps),
		)
		steps = steps[:p.partitionMaxSteps]
	}

	logger.Debug("final partition plan",
		slog.Int("total_steps", len(steps)),
	)

	return Plan{Steps: steps}
}

// PlanHistorical returns daily conversion steps for days that are fully in the past.
// A day is considered "historical" (ready for daily conversion) when its end time (24:00)
// is before notAfter. This ensures we don't create daily blocks for incomplete days.
func (p Planner) PlanHistorical(
	tsdbMetas map[string]metadata.Meta,
	parquetMetas map[string]schema.Meta,
	minOffset time.Duration,
	maxOffset time.Duration,
) Plan {
	logger := p.logger.With(slog.String("component", "PlanHistorical"))
	logger.Debug("planning historical",
		slog.String("notAfter", p.notAfter.Format(time.RFC3339)),
		slog.Int("historicalMaxSteps", p.historicalMaxSteps),
		slog.Int("tsdb_blocks_count", len(tsdbMetas)),
		slog.Int("parquet_blocks_count", len(parquetMetas)),
	)

	// Filter blocks to only include those for days that are fully before notAfter
	// A day is "historical" if its MaxT (end of day, 24:00) is before notAfter
	historicalBlocks := make(map[string]metadata.Meta)
	for ulid, tsdb := range tsdbMetas {
		for _, date := range util.SplitIntoDates(tsdb.MinTime, tsdb.MaxTime) {
			// Check if this day's end (MaxT) is before notAfter
			// MaxT returns the start of the next day in milliseconds
			dayEnd := time.UnixMilli(date.MaxT())
			if dayEnd.Before(p.notAfter) {
				historicalBlocks[ulid] = tsdb
				logger.Debug("block eligible for historical conversion",
					slog.String("ulid", ulid),
					slog.String("day", date.String()),
					slog.String("day_end", dayEnd.Format(time.RFC3339)),
				)
			} else {
				logger.Debug("block NOT eligible (day not complete)",
					slog.String("ulid", ulid),
					slog.String("day", date.String()),
					slog.String("day_end", dayEnd.Format(time.RFC3339)),
					slog.String("notAfter", p.notAfter.Format(time.RFC3339)),
				)
			}
		}
	}

	if len(historicalBlocks) == 0 {
		logger.Debug("no historical blocks found")
		return Plan{Steps: nil}
	}

	logger.Debug("found historical blocks",
		slog.Int("count", len(historicalBlocks)),
	)

	return p.planDaily(historicalBlocks, parquetMetas, minOffset, maxOffset)
}

func (p Planner) planDaily(tsdbMetas map[string]metadata.Meta, parquetMetas map[string]schema.Meta, minOffset time.Duration, maxOffset time.Duration) Plan {
	var (
		windowActive bool
		winStartDay  time.Time
		winEndDay    time.Time
	)

	if minOffset != 0 || maxOffset != 0 {
		windowActive = true
		now := time.Now()

		if minOffset != 0 {
			t := now.Add(minOffset).UTC()
			winStartDay = util.NewDate(t.Year(), t.Month(), t.Day()).ToTime()
		}

		if maxOffset != 0 {
			t := now.Add(maxOffset).UTC()
			dateTime := util.NewDate(t.Year(), t.Month(), t.Day()).ToTime()
			winEndDay = dateTime.AddDate(0, 0, 1)
		}
	}

	// Make a list of days covered by TSDB blocks.
	tsdbDates := map[util.Date][]metadata.Meta{}
	for _, tsdb := range tsdbMetas {
		for _, partialDate := range util.SplitIntoDates(tsdb.MinTime, tsdb.MaxTime) {
			if windowActive {
				pt := partialDate.ToTime()
				if pt.Before(winStartDay) || !pt.Before(winEndDay) {
					continue
				}
			}
			tsdbDates[partialDate] = append(tsdbDates[partialDate], tsdb)
		}
	}

	// Make a list of days covered by parquet blocks (daily only, not partitions).
	pqDates := map[util.Date]struct{}{}
	for name, pq := range parquetMetas {
		// Skip partitions - we only want daily blocks
		if schema.IsPartition(name) {
			continue
		}
		for _, partialDate := range util.SplitIntoDates(pq.Mint, pq.Maxt) {
			if windowActive {
				pt := partialDate.ToTime()
				if pt.Before(winStartDay) || !pt.Before(winEndDay) {
					continue
				}
			}

			pqDates[partialDate] = struct{}{}
		}
	}

	// Find TSDB dates not covered by parquet dates.
	steps := make([]Step, 0, len(tsdbDates))
	for date, metas := range tsdbDates {
		if !date.ToTime().Before(p.notAfter) {
			// Ignore TSDB blocks that are for dates excluded from conversions.
			continue
		}

		if _, ok := pqDates[date]; ok {
			// This date is already covered by a parquet block.
			continue
		}

		// Sort our tsdb block metas from oldest to the newest.
		slices.SortFunc(metas, func(a, b metadata.Meta) int {
			return cmp.Compare(a.MinTime, b.MinTime)
		})

		steps = append(steps, Step{
			Date:      date,
			Partition: nil, // nil indicates daily conversion
			Sources:   metas,
		})
	}

	// Sort our days, most recent first.
	slices.SortFunc(steps, func(a, b Step) int {
		return cmp.Compare(b.Date.MinT(), a.Date.MinT())
	})

	// Restrict our plan to have only up to historicalMaxSteps number of steps.
	// But allow more steps if they come from TSDB blocks that are already on the plan.
	steps = limitSteps(steps, p.historicalMaxSteps)

	return Plan{Steps: steps}
}

func (p Planner) planDayPartitions(tsdbMetas map[string]metadata.Meta, parquetMetas map[string]schema.Meta, day util.Date) []Step {
	logger := p.logger.With(slog.String("component", "planDayPartitions"))
	dayStart, dayEnd := day.MinT(), day.MaxT()
	partitions := util.SplitIntoPartitions(dayStart, dayEnd, p.partitionDuration)

	logger.Debug("planning day partitions",
		slog.String("day", day.String()),
		slog.String("day_start", time.UnixMilli(dayStart).UTC().Format(time.RFC3339)),
		slog.String("day_end", time.UnixMilli(dayEnd).UTC().Format(time.RFC3339)),
		slog.String("partitionDuration", p.partitionDuration.String()),
		slog.Int("num_partitions", len(partitions)),
		slog.Int("num_tsdb_blocks", len(tsdbMetas)),
		slog.Int("num_parquet_blocks", len(parquetMetas)),
		slog.String("notAfter", p.notAfter.Format(time.RFC3339)),
	)

	// Log all partitions for the day
	for i, partition := range partitions {
		logger.Debug("day partition",
			slog.Int("index", i),
			slog.String("partition", partition.String()),
			slog.String("start", partition.Start().Format(time.RFC3339)),
			slog.String("end", partition.End().Format(time.RFC3339)),
			slog.Int64("minT", partition.MinT()),
			slog.Int64("maxT", partition.MaxT()),
		)
	}

	// Track existing parquet partitions by their directory name
	existingPartitions := make(map[string]struct{})
	for name := range parquetMetas {
		existingPartitions[name] = struct{}{}
	}

	logger.Debug("existing parquet partitions",
		slog.Int("count", len(existingPartitions)),
	)
	for name := range existingPartitions {
		logger.Debug("existing parquet partition",
			slog.String("name", name),
		)
	}

	steps := make([]Step, 0)

	for _, partition := range partitions {
		partitionEndBeforeNotAfter := partition.End().Before(p.notAfter)

		logger.Debug("evaluating partition",
			slog.String("partition", partition.String()),
			slog.String("partition_end", partition.End().Format(time.RFC3339)),
			slog.String("notAfter", p.notAfter.Format(time.RFC3339)),
			slog.Bool("end_before_notAfter", partitionEndBeforeNotAfter),
		)

		// Check if this partition is too recent (within grace period)
		// We check the end time to ensure the entire partition period has passed
		if !partitionEndBeforeNotAfter {
			logger.Debug("partition SKIPPED: too recent (end >= notAfter)",
				slog.String("partition", partition.String()),
				slog.String("partition_end", partition.End().Format(time.RFC3339)),
				slog.String("notAfter", p.notAfter.Format(time.RFC3339)),
			)
			continue
		}

		// Generate expected partition directory name
		partitionName, err := schema.BlockNameForPartition(partition, "")
		if err != nil {
			logger.Warn("partition SKIPPED: failed to generate name",
				slog.String("partition", partition.String()),
				slog.Any("error", err),
			)
			continue // Skip invalid partitions
		}

		logger.Debug("generated partition name",
			slog.String("partition", partition.String()),
			slog.String("name", partitionName),
		)

		// Skip if this partition is already converted
		if _, exists := existingPartitions[partitionName]; exists {
			logger.Debug("partition SKIPPED: already exists",
				slog.String("partition", partition.String()),
				slog.String("name", partitionName),
			)
			continue
		}

		// Find TSDB blocks that overlap with this partition
		var partitionBlocks []metadata.Meta
		for ulid, tsdb := range tsdbMetas {
			// Check if block overlaps with partition
			overlaps := tsdb.MaxTime > partition.MinT() && tsdb.MinTime < partition.MaxT()
			logger.Debug("block overlap check",
				slog.String("partition", partition.String()),
				slog.String("ulid", ulid),
				slog.String("block_minTime", time.UnixMilli(tsdb.MinTime).UTC().Format(time.RFC3339)),
				slog.String("block_maxTime", time.UnixMilli(tsdb.MaxTime).UTC().Format(time.RFC3339)),
				slog.Int64("partition_minT", partition.MinT()),
				slog.Int64("partition_maxT", partition.MaxT()),
				slog.Bool("overlaps", overlaps),
			)
			if overlaps {
				partitionBlocks = append(partitionBlocks, tsdb)
			}
		}

		// Skip empty partitions
		if len(partitionBlocks) == 0 {
			logger.Debug("partition SKIPPED: no overlapping blocks",
				slog.String("partition", partition.String()),
			)
			continue
		}

		// Sort blocks from oldest to newest
		slices.SortFunc(partitionBlocks, func(a, b metadata.Meta) int {
			return cmp.Compare(a.MinTime, b.MinTime)
		})

		logger.Debug("partition ELIGIBLE for conversion",
			slog.String("partition", partition.String()),
			slog.Int("num_overlapping_blocks", len(partitionBlocks)),
		)

		steps = append(steps, Step{
			Date:      day,
			Partition: &partition,
			Sources:   partitionBlocks,
		})
	}

	logger.Debug("plan result",
		slog.Int("total_steps", len(steps)),
	)

	return steps
}

// Limit the plan to specified max number of days.
// This is a soft limit, final plan might have more days if it makes sense.
func limitSteps(steps []Step, limit int) []Step {
	if len(steps) <= limit {
		// Plan is <= the limit, return it as is.
		return steps
	}

	metas := MergeMetas(steps[:limit])
	for i := limit; i < len(steps); i++ {
		// Loop over all excess days and check if they would require a new block.
		// If yes then exclude them from the plan.
		// If no then keep them on the plan.
		var newBlock bool
		for _, meta := range steps[i].Sources {
			if !slices.ContainsFunc(metas, func(m metadata.Meta) bool {
				return meta.ULID == m.ULID
			}) {
				newBlock = true
			}
		}
		if newBlock {
			break
		}
		limit = i + 1
	}

	return steps[:limit]
}

// Merge TSDB block metas from all steps into a single slice.
func MergeMetas(steps []Step) (metas []metadata.Meta) {
	for _, step := range steps {
		for _, m := range step.Sources {
			if !slices.ContainsFunc(metas, func(meta metadata.Meta) bool {
				return meta.ULID == m.ULID
			}) {
				metas = append(metas, m)
			}
		}
	}
	return metas
}
