// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package db

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/alecthomas/units"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"github.com/thanos-io/thanos-parquet-gateway/internal/downsample"
	"github.com/thanos-io/thanos-parquet-gateway/internal/limits"
	"github.com/thanos-io/thanos-parquet-gateway/internal/tracing"
	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
	"github.com/thanos-io/thanos-parquet-gateway/internal/warnings"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
)

// DB is a horizontal partitioning of multiple non-overlapping blocks that are
// aligned to 24h and span exactly 24h.
type DB struct {
	syncer    syncer
	extLabels labels.Labels
	log       *slog.Logger
}

type syncer interface {
	Blocks() []*Block
}

type dbConfig struct {
	extLabels labels.Labels
}

type DBOption func(*dbConfig)

func ExternalLabels(extlabels labels.Labels) DBOption {
	return func(cfg *dbConfig) {
		cfg.extLabels = extlabels
	}
}

func NewDB(syncer syncer, logger *slog.Logger, opts ...DBOption) *DB {
	cfg := dbConfig{extLabels: labels.EmptyLabels()}
	for _, o := range opts {
		o(&cfg)
	}
	return &DB{syncer: syncer, extLabels: cfg.extLabels, log: logger}
}

func (db *DB) Timerange() (int64, int64) {
	blocks := db.syncer.Blocks()

	mint := int64(math.MaxInt64)
	maxt := int64(math.MinInt64)

	for _, blk := range blocks {
		bmint, bmaxt := blk.Timerange()
		mint = min(mint, bmint)
		maxt = max(maxt, bmaxt)
	}
	return mint, maxt
}

func (db *DB) Extlabels() labels.Labels {
	return db.extLabels
}

type queryableConfig struct {
	replicaLabelsNames    []string
	selectChunkBytesQuota *limits.Quota
	selectRowCountQuota   *limits.Quota

	selectChunkPartitionMaxRange       uint64
	selectChunkPartitionMaxGap         uint64
	selectChunkPartitionMaxConcurrency int
}

type QueryableOption func(*queryableConfig)

func DropReplicaLabels(s ...string) QueryableOption {
	return func(cfg *queryableConfig) {
		cfg.replicaLabelsNames = append(cfg.replicaLabelsNames, s...)
	}
}

func SelectChunkBytesQuota(maxBytes units.Base2Bytes) QueryableOption {
	return func(cfg *queryableConfig) {
		cfg.selectChunkBytesQuota = limits.NewQuota(int64(maxBytes))
	}
}

func SelectRowCountQuota(maxRows int64) QueryableOption {
	return func(cfg *queryableConfig) {
		cfg.selectRowCountQuota = limits.NewQuota(int64(maxRows))
	}
}

func SelectChunkPartitionMaxRange(maxRange units.Base2Bytes) QueryableOption {
	return func(cfg *queryableConfig) {
		cfg.selectChunkPartitionMaxRange = uint64(maxRange)
	}
}

func SelectChunkPartitionMaxGap(maxGap units.Base2Bytes) QueryableOption {
	return func(cfg *queryableConfig) {
		cfg.selectChunkPartitionMaxGap = uint64(maxGap)
	}
}

func SelectChunkPartitionMaxConcurrency(n int) QueryableOption {
	return func(cfg *queryableConfig) {
		cfg.selectChunkPartitionMaxConcurrency = n
	}
}

// Queryable returns a DBQueryable (which implements both storage.Queryable and storage.ChunkQueryable)
// that drops replica labels at runtime. Replica labels are labels that identify a replica,
// i.e. one member of an HA pair of Prometheus servers. Thanos might request at query time
// to drop those labels so that we can deduplicate results into one view.
// Common replica labels are 'prometheus', 'host', etc.
// It also enforces various quotas over its lifetime.
func (db *DB) Queryable(opts ...QueryableOption) *DBQueryable {
	cfg := queryableConfig{
		selectChunkBytesQuota:              limits.UnlimitedQuota(),
		selectRowCountQuota:                limits.UnlimitedQuota(),
		selectChunkPartitionMaxRange:       math.MaxUint64,
		selectChunkPartitionMaxGap:         math.MaxUint64,
		selectChunkPartitionMaxConcurrency: 0,
	}
	for i := range opts {
		opts[i](&cfg)
	}

	return &DBQueryable{
		blocks:                             db.syncer.Blocks(),
		log:                                db.log,
		extLabels:                          db.extLabels,
		replicaLabelNames:                  cfg.replicaLabelsNames,
		selectChunkBytesQuota:              cfg.selectChunkBytesQuota,
		selectRowCountQuota:                cfg.selectRowCountQuota,
		selectChunkPartitionMaxRange:       cfg.selectChunkPartitionMaxRange,
		selectChunkPartitionMaxGap:         cfg.selectChunkPartitionMaxGap,
		selectChunkPartitionMaxConcurrency: cfg.selectChunkPartitionMaxConcurrency,
	}
}

type DBQueryable struct {
	blocks []*Block
	log    *slog.Logger

	// extLabels are added to all series in the result set overriding any internal labels.
	extLabels labels.Labels

	// replicaLabelNames are names of labels that identify replicas, they are dropped
	// after extLabels were applied.
	replicaLabelNames []string

	// selectChunkBytesQuota is the limit of bytes that "Select" calls can fetch from chunk columns.
	selectChunkBytesQuota *limits.Quota

	// selectRowCountQuota is the limit of rows that "Select" calls can touch.
	selectRowCountQuota *limits.Quota

	// selectChunkPartitionMaxRange is the maximum range of chunk pages that get coalesced into a
	// range that is concurrently scheduled to be fetched from object storage.
	selectChunkPartitionMaxRange uint64

	// selectChunkPartitionMaxGap is the maximum gap that we tolerate when coalescing nearby pages into ranges.
	selectChunkPartitionMaxGap uint64

	// selectChunkPartitionMaxConcurrency is the maximum amount of parallel object storage requests we run per select.
	selectChunkPartitionMaxConcurrency int
}

func (db *DBQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	bs := make([]*Block, 0, len(db.blocks))

	for _, blk := range db.blocks {
		bmint, bmaxt := blk.Timerange()
		if !util.Intersects(mint, maxt, bmint, bmaxt) {
			continue
		}
		bs = append(bs, blk)
	}

	// Filter out partition blocks if a daily block exists for the same date.
	// This prevents duplicate data when both partitions and daily blocks exist
	// during the transition period (after daily conversion, before partition cleanup).
	bs = filterOverlappingPartitions(bs, db.log)

	// Store candidate blocks - resolution selection will happen in selectFn/selectChunksFn
	// where we have access to the step hint from storage.SelectHints
	return &DBQuerier{
		mint:                               mint,
		maxt:                               maxt,
		candidateBlocks:                    bs,
		log:                                db.log,
		extLabels:                          db.extLabels,
		replicaLabelNames:                  db.replicaLabelNames,
		selectChunkBytesQuota:              db.selectChunkBytesQuota,
		selectRowCountQuota:                db.selectRowCountQuota,
		selectChunkPartitionMaxRange:       db.selectChunkPartitionMaxRange,
		selectChunkPartitionMaxGap:         db.selectChunkPartitionMaxGap,
		selectChunkPartitionMaxConcurrency: db.selectChunkPartitionMaxConcurrency,
	}, nil
}

type DBQuerier struct {
	mint, maxt int64

	// candidateBlocks are blocks that intersect with the query time range
	// Resolution selection happens lazily in selectFn/selectChunksFn using step hints
	candidateBlocks []*Block
	log             *slog.Logger

	// Parameters needed to create BlockQueriers
	extLabels                          labels.Labels
	replicaLabelNames                  []string
	selectChunkBytesQuota              *limits.Quota
	selectRowCountQuota                *limits.Quota
	selectChunkPartitionMaxRange       uint64
	selectChunkPartitionMaxGap         uint64
	selectChunkPartitionMaxConcurrency int
}

var _ storage.Querier = &DBQuerier{}

func (q DBQuerier) Close() error {
	// No resources to clean up - BlockQueriers are created on-demand in select functions
	return nil
}

// createBlockQueriers creates BlockQueriers from the candidate blocks after resolution selection.
// stepMillis=0 means use raw resolution (for label queries without step hints).
func (q DBQuerier) createBlockQueriers(blocks []*Block, stepMillis int64) ([]*BlockQuerier, error) {
	// Select best resolution blocks based on step
	selectedBlocks := selectBestResolutionBlocks(blocks, q.mint, q.maxt, stepMillis, q.log)

	// We can honor projections if all blocks that participate in the query
	// are at least V2. We introduced a labels-hash column in V2 which is
	// required to be able to still horizontally join series.
	honorProjections := !slices.ContainsFunc(selectedBlocks, func(blk *Block) bool {
		return blk.Meta().Version < schema.V2
	})

	qs := make([]*BlockQuerier, 0, len(selectedBlocks))
	for _, blk := range selectedBlocks {
		bmint, bmaxt := blk.Timerange()

		blockType := blockTypeFromTimeRange(bmint, bmaxt)
		q.log.Debug("querying block",
			slog.String("block_name", blk.Meta().Name),
			slog.String("block_type", blockType),
			slog.String("block_resolution", blk.Meta().Resolution.String()),
			slog.String("block_mint", time.UnixMilli(bmint).UTC().Format(time.RFC3339)),
			slog.String("block_maxt", time.UnixMilli(bmaxt).UTC().Format(time.RFC3339)),
			slog.String("block_duration", (time.Duration(bmaxt-bmint)*time.Millisecond).String()),
		)

		start, end := util.Intersection(q.mint, q.maxt, bmint, bmaxt)
		querier, err := blk.Queryable(
			q.extLabels,
			q.replicaLabelNames,
			q.selectChunkBytesQuota,
			q.selectRowCountQuota,
			q.selectChunkPartitionMaxRange,
			q.selectChunkPartitionMaxGap,
			q.selectChunkPartitionMaxConcurrency,
			honorProjections,
		).Querier(start, end)
		if err != nil {
			return nil, fmt.Errorf("unable to get block querier: %w", err)
		}
		qs = append(qs, querier.(*BlockQuerier))
	}
	return qs, nil
}

func (q DBQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	// For label queries, use raw resolution (stepMillis=0)
	blocks, err := q.createBlockQueriers(q.candidateBlocks, 0)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		for _, blk := range blocks {
			_ = blk.Close()
		}
	}()

	var annos annotations.Annotations

	var mu sync.Mutex
	g, ctx := errgroup.WithContext(ctx)

	res := make([]string, 0)
	for _, blk := range blocks {
		g.Go(func() error {
			lvals, lannos, err := blk.LabelValues(ctx, name, hints, matchers...)
			if err != nil {
				return fmt.Errorf("unable to query label values for block: %w", err)
			}
			annos = annos.Merge(lannos)
			mu.Lock()
			res = append(res, lvals...)
			mu.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, fmt.Errorf("unable to query label values: %w", err)
	}

	limit := hints.Limit

	res = util.SortUnique(res)
	if limit > 0 && len(res) > limit {
		res = res[:limit]
		annos = annos.Add(warnings.ErrorTruncatedResponse)
	}
	return res, annos, nil
}

func (q DBQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	// For label queries, use raw resolution (stepMillis=0)
	blocks, err := q.createBlockQueriers(q.candidateBlocks, 0)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		for _, blk := range blocks {
			_ = blk.Close()
		}
	}()

	var annos annotations.Annotations

	var mu sync.Mutex
	g, ctx := errgroup.WithContext(ctx)

	res := make([]string, 0)
	for _, blk := range blocks {
		g.Go(func() error {
			lnames, lannos, err := blk.LabelNames(ctx, hints, matchers...)
			if err != nil {
				return fmt.Errorf("unable to query label names for block: %w", err)
			}
			annos = annos.Merge(lannos)
			mu.Lock()
			res = append(res, lnames...)
			mu.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, fmt.Errorf("unable to query label names: %w", err)
	}

	limit := hints.Limit

	res = util.SortUnique(res)
	if limit > 0 && len(res) > limit {
		res = res[:limit]
		annos = annos.Add(warnings.ErrorTruncatedResponse)
	}
	return res, annos, nil
}

func (q DBQuerier) Select(ctx context.Context, sorted bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	return newLazySeriesSet(ctx, q.selectFn, sorted, hints, matchers...)
}

func (q DBQuerier) selectFn(ctx context.Context, sorted bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	ctx, span := tracing.Tracer().Start(ctx, "Select DB")
	defer span.End()

	span.SetAttributes(attribute.Bool("sorted", sorted))
	span.SetAttributes(attribute.StringSlice("matchers", matchersToStringSlice(matchers)))

	// Extract step from hints for resolution selection
	var stepMillis int64
	if hints != nil && hints.Step > 0 {
		stepMillis = hints.Step
	}

	// Create BlockQueriers using step-based resolution selection
	blocks, err := q.createBlockQueriers(q.candidateBlocks, stepMillis)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	defer func() {
		for _, blk := range blocks {
			_ = blk.Close()
		}
	}()

	span.SetAttributes(attribute.Int("block.shards", len(blocks)))

	// If we need to merge multiple series sets vertically we need them sorted
	sorted = sorted || len(blocks) > 1

	sss := make([]storage.SeriesSet, 0, len(blocks))
	for _, blk := range blocks {
		sss = append(sss, blk.Select(ctx, sorted, hints, matchers...))
	}

	if len(sss) == 0 {
		return storage.EmptySeriesSet()
	}
	return storage.NewMergeSeriesSet(sss, hints.Limit, storage.ChainedSeriesMerge)
}

func (db *DBQueryable) ChunkQuerier(mint, maxt int64) (storage.ChunkQuerier, error) {
	q, err := db.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return &DBChunkQuerier{DBQuerier: q.(*DBQuerier)}, nil
}

type DBChunkQuerier struct {
	*DBQuerier
}

var _ storage.ChunkQuerier = &DBChunkQuerier{}

func (q *DBChunkQuerier) Select(ctx context.Context, sorted bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.ChunkSeriesSet {
	return newLazyChunkSeriesSet(ctx, q.selectChunksFn, sorted, hints, matchers...)
}

func (q *DBChunkQuerier) selectChunksFn(ctx context.Context, sorted bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.ChunkSeriesSet {
	ctx, span := tracing.Tracer().Start(ctx, "ChunkSelect DB")
	defer span.End()

	span.SetAttributes(attribute.Bool("sorted", sorted))
	span.SetAttributes(attribute.StringSlice("matchers", matchersToStringSlice(matchers)))

	// Extract step from hints for resolution selection
	var stepMillis int64
	if hints != nil && hints.Step > 0 {
		stepMillis = hints.Step
	}

	// Create BlockQueriers using step-based resolution selection
	blocks, err := q.createBlockQueriers(q.candidateBlocks, stepMillis)
	if err != nil {
		return storage.ErrChunkSeriesSet(err)
	}
	defer func() {
		for _, blk := range blocks {
			_ = blk.Close()
		}
	}()

	span.SetAttributes(attribute.Int("block.shards", len(blocks)))

	// If we need to merge multiple series sets vertically we need them sorted
	sorted = sorted || len(blocks) > 1

	sss := make([]storage.ChunkSeriesSet, 0, len(blocks))
	for _, blk := range blocks {
		bcq := &BlockChunkQuerier{*blk}
		sss = append(sss, bcq.Select(ctx, sorted, hints, matchers...))
	}

	if len(sss) == 0 {
		return storage.EmptyChunkSeriesSet()
	}
	if len(sss) == 1 {
		return sss[0]
	}
	return storage.NewMergeChunkSeriesSet(sss, hints.Limit, storage.NewConcatenatingChunkSeriesMerger())
}

// filterOverlappingPartitions removes partition blocks if a daily block exists for the same date.
// This ensures we prefer daily blocks over partitions to avoid reading duplicate data.
//
// Example: If we have blocks [2025/12/02, 2025/12/02/parts/00-02, 2025/12/02/parts/02-04],
// only 2025/12/02 is kept because it covers the full day.
func filterOverlappingPartitions(blocks []*Block, log *slog.Logger) []*Block {
	// Build set of daily block dates
	dailyBlocks := make(map[string]struct{})
	for _, blk := range blocks {
		name := blk.Meta().Name
		if !schema.IsPartition(name) {
			dailyBlocks[name] = struct{}{}
		}
	}

	// If no daily blocks, return all blocks unchanged
	if len(dailyBlocks) == 0 {
		return blocks
	}

	// Filter out partitions that have a corresponding daily block
	result := make([]*Block, 0, len(blocks))
	for _, blk := range blocks {
		name := blk.Meta().Name
		if schema.IsPartition(name) {
			dailyName := schema.DailyBlockNameForPartition(name)
			if _, hasDailyBlock := dailyBlocks[dailyName]; hasDailyBlock {
				log.Debug("Skipping partition block, daily block exists",
					slog.String("partition", name),
					slog.String("daily", dailyName),
				)
				continue
			}
		}
		result = append(result, blk)
	}

	return result
}

// blockTypeFromTimeRange determines the block type based on its time range.
// Daily blocks span 24 hours, partition blocks span 8 hours.
func blockTypeFromTimeRange(mint, maxt int64) string {
	duration := time.Duration(maxt-mint) * time.Millisecond
	switch {
	case duration >= 24*time.Hour:
		return "daily"
	case duration >= 8*time.Hour:
		return "partition"
	default:
		return "unknown"
	}
}

// blockKey uniquely identifies a block by name and resolution
type blockKey struct {
	name       string
	resolution downsample.Resolution
}

// selectBestResolutionBlocks chooses the best resolution blocks for the given query parameters.
// It uses a step-based algorithm to determine the maximum acceptable source resolution,
// then selects blocks starting from the coarsest acceptable resolution and recursively
// fills time gaps with finer resolutions.
//
// Algorithm:
// 1. Calculate maxSourceResolution = stepMillis / 5 (Thanos rule of thumb)
// 2. Find the highest (coarsest) resolution where resolution <= maxSourceResolution
// 3. Select blocks with that resolution for the entire time range
// 4. For any time gaps not covered, recursively try finer resolutions
// 5. Return mixed-resolution results for complete coverage
//
// Examples:
// - step=300s (5m) → maxSourceResolution=60s → selects raw (0 <= 60s)
// - step=3600s (1h) → maxSourceResolution=720s → selects 5m (300s <= 720s)
// - step=21600s (6h) → maxSourceResolution=4320s → selects 1h (3600s <= 4320s)
//
// If stepMillis is 0, raw resolution is preferred (used for label queries without step hints).
func selectBestResolutionBlocks(blocks []*Block, mint, maxt int64, stepMillis int64, log *slog.Logger) []*Block {
	// Calculate max acceptable source resolution based on step
	var maxSourceResolution int64
	var targetResolution downsample.Resolution

	if stepMillis == 0 {
		// No step hint available (e.g., LabelValues/LabelNames queries)
		// Prefer raw resolution for best accuracy
		maxSourceResolution = 0
		targetResolution = downsample.ResolutionRaw
	} else {
		// Use Thanos rule of thumb: step / 5
		maxSourceResolution = stepMillis / 5

		// Find the highest (coarsest) resolution that doesn't exceed the limit
		// Iterate from coarsest to finest: 1h → 5m → raw
		if int64(downsample.Resolution1h) <= maxSourceResolution {
			targetResolution = downsample.Resolution1h
		} else if int64(downsample.Resolution5m) <= maxSourceResolution {
			targetResolution = downsample.Resolution5m
		} else {
			targetResolution = downsample.ResolutionRaw
		}
	}

	log.Debug("selecting blocks by resolution",
		slog.Int64("step_millis", stepMillis),
		slog.Int64("max_source_resolution_millis", maxSourceResolution),
		slog.String("target_resolution", targetResolution.String()),
		slog.Int("blocks", len(blocks)),
	)

	// Group blocks by their base name (date/partition path) and resolution
	blocksByKey := make(map[blockKey]*Block)
	baseNames := make(map[string]struct{})

	for _, blk := range blocks {
		name := blk.Meta().Name
		key := blockKey{name: name, resolution: blk.Meta().Resolution}
		log.Debug("adding block",
			slog.String("name", name),
			slog.String("key", fmt.Sprintf("%+v", key)),
		)
		blocksByKey[key] = blk
		baseNames[name] = struct{}{}
	}

	// For each base name, select blocks using the resolution selection algorithm
	result := make([]*Block, 0, len(baseNames))
	for baseName := range baseNames {
		log.Debug("considering block basename",
			slog.String("baseName", baseName),
		)
		bmint, bmaxt := getBlockTimeRange(baseName, blocks)

		// Only include blocks that intersect with the query time range
		if !util.Intersects(mint, maxt, bmint, bmaxt) {
			continue
		}

		// Try to find blocks in resolution preference order: target → finer → coarser
		selected := selectBlockForBaseName(baseName, targetResolution, blocksByKey, log)
		if selected != nil {
			log.Debug("selected",
				slog.String("name", selected.meta.Name),
				slog.String("resolution", selected.meta.Resolution.String()),
			)
			result = append(result, selected)
		}
	}

	return result
}

// getBlockTimeRange finds the time range for blocks with the given base name
func getBlockTimeRange(baseName string, blocks []*Block) (int64, int64) {
	for _, blk := range blocks {
		if blk.Meta().Name == baseName {
			return blk.Timerange()
		}
	}
	return 0, 0
}

// selectBlockForBaseName selects the best resolution block for a given base name.
// Preference order: target resolution → finer (better quality) → coarser (fallback)
func selectBlockForBaseName(baseName string, targetResolution downsample.Resolution, blocksByKey map[blockKey]*Block, log *slog.Logger) *Block {
	// Define resolution order from finest to coarsest
	resolutionOrder := []downsample.Resolution{
		downsample.ResolutionRaw,
		downsample.Resolution5m,
		downsample.Resolution1h,
	}

	// Try target resolution first
	if blk, exists := blocksByKey[blockKey{name: baseName, resolution: targetResolution}]; exists {
		log.Debug("selected target resolution",
			slog.String("base_name", baseName),
			slog.String("resolution", targetResolution.String()),
		)
		return blk
	}

	// Find the target index
	targetIdx := -1
	for i, res := range resolutionOrder {
		if res == targetResolution {
			targetIdx = i
			break
		}
	}

	// Try finer resolutions (better quality fallback) - resolutions before target in the list
	if targetIdx > 0 {
		for i := targetIdx - 1; i >= 0; i-- {
			res := resolutionOrder[i]
			if blk, exists := blocksByKey[blockKey{name: baseName, resolution: res}]; exists {
				log.Debug("selected finer resolution (fallback)",
					slog.String("base_name", baseName),
					slog.String("target", targetResolution.String()),
					slog.String("selected", res.String()),
				)
				return blk
			}
		}
	}

	// Try coarser resolutions (last resort) - resolutions after target in the list
	if targetIdx >= 0 && targetIdx < len(resolutionOrder)-1 {
		for i := targetIdx + 1; i < len(resolutionOrder); i++ {
			res := resolutionOrder[i]
			if blk, exists := blocksByKey[blockKey{name: baseName, resolution: res}]; exists {
				log.Debug("selected coarser resolution (fallback)",
					slog.String("base_name", baseName),
					slog.String("target", targetResolution.String()),
					slog.String("selected", res.String()),
				)
				return blk
			}
		}
	}

	log.Debug("no blocks found for base name",
		slog.String("base_name", baseName),
	)
	return nil
}
