// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package search_test

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/thanos-io/objstore/providers/filesystem"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/compact/downsample"

	"github.com/thanos-io/thanos-parquet-gateway/convert"
	"github.com/thanos-io/thanos-parquet-gateway/db"
	utildownsample "github.com/thanos-io/thanos-parquet-gateway/internal/downsample"
	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
	"github.com/thanos-io/thanos-parquet-gateway/locate"
)

var (
	testOpts = promql.EngineOpts{
		Timeout:                  1 * time.Hour,
		MaxSamples:               1e10,
		EnableNegativeOffset:     true,
		EnableAtModifier:         true,
		NoStepSubqueryIntervalFn: func(_ int64) int64 { return 30 * time.Second.Milliseconds() },
		LookbackDelta:            5 * time.Minute,
	}
)

// TestSelectDownsampled tests querying downsampled parquet blocks with actual
// downsampled data created using Thanos downsample.
func TestSelectDownsampled(t *testing.T) {
	tests := []struct {
		name         string
		seriesCount  int
		samplesCount int
		resolution   int64
		matchers     []*labels.Matcher
		wantSeries   int
	}{
		{
			name:         "5m downsampled - basic query",
			seriesCount:  2,
			samplesCount: 300,
			resolution:   downsample.ResLevel1,
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "__name__", "test_metric.*"),
			},
			wantSeries: 2,
		},
		{
			name:         "5m downsampled - filtered by label",
			seriesCount:  3,
			samplesCount: 300,
			resolution:   downsample.ResLevel1,
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "label1", "value_0"),
			},
			wantSeries: 1,
		},
		{
			name:         "1h downsampled - basic query",
			seriesCount:  2,
			samplesCount: 1440,
			resolution:   downsample.ResLevel2,
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "__name__", "test_metric.*"),
			},
			wantSeries: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// Create downsampled block
			downsampledBlock, cleanup := createDownsampledBlock(t, tt.seriesCount, tt.samplesCount, tt.resolution)
			t.Cleanup(cleanup)

			// Convert to parquet
			database := downsampledBlockToParquetDB(t, downsampledBlock)

			// Query the database
			qry, err := database.Queryable().Querier(math.MinInt64, math.MaxInt64)
			if err != nil {
				t.Fatalf("unable to construct querier: %s", err)
			}

			ss := qry.Select(ctx, false, &storage.SelectHints{}, tt.matchers...)

			series := 0
			for ss.Next() {
				series++
				s := ss.At()

				// Verify we have chunks
				iter := s.Iterator(nil)
				sampleCount := 0
				for iter.Next() == chunkenc.ValFloat {
					sampleCount++
				}
				if err := iter.Err(); err != nil {
					t.Fatalf("error iterating samples: %s", err)
				}
				if sampleCount == 0 {
					t.Errorf("series %s has no samples", s.Labels())
				}
			}
			if err := ss.Err(); err != nil {
				t.Fatalf("error selecting series: %s", err)
			}

			if series != tt.wantSeries {
				t.Errorf("expected %d series, got %d", tt.wantSeries, series)
			}
		})
	}
}

// TestDownsampledWithPromQL tests PromQL queries against downsampled data
func TestDownsampledWithPromQL(t *testing.T) {
	engine := promql.NewEngine(testOpts)
	t.Cleanup(func() { engine.Close() })

	tests := []struct {
		name         string
		seriesCount  int
		samplesCount int
		resolution   int64
		query        string
		queryTime    time.Time
	}{
		{
			name:         "sum aggregation on 5m downsampled",
			seriesCount:  2,
			samplesCount: 300,
			resolution:   downsample.ResLevel1,
			query:        `sum(test_metric_0)`,
			// Query at the start of the data range
			queryTime: time.Date(2024, 1, 1, 0, 5, 0, 0, time.UTC),
		},
		{
			name:         "avg on 1h downsampled",
			seriesCount:  2,
			samplesCount: 1440,
			resolution:   downsample.ResLevel2,
			query:        `avg(test_metric_0 or test_metric_1)`,
			// Query at 1 hour mark
			queryTime: time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// Create downsampled block
			downsampledBlock, cleanup := createDownsampledBlock(t, tt.seriesCount, tt.samplesCount, tt.resolution)
			t.Cleanup(cleanup)

			// Convert to parquet
			database := downsampledBlockToParquetDB(t, downsampledBlock)

			// Execute query on downsampled data
			q, err := engine.NewInstantQuery(ctx, database.Queryable(), nil, tt.query, tt.queryTime)
			if err != nil {
				t.Fatalf("error creating query: %v", err)
			}
			defer q.Close()

			result := q.Exec(ctx)
			if result.Err != nil {
				t.Fatalf("error executing query: %v", result.Err)
			}

			// Verify we got results
			vec, err := result.Vector()
			if err != nil {
				t.Fatalf("result was not a vector: %v", err)
			}

			if len(vec) == 0 || len(vec) != 1 {
				t.Error("expected query to return results, got empty vector")
			}

			// Results should be finite
			for _, sample := range vec {
				if math.IsNaN(sample.F) || math.IsInf(sample.F, 0) {
					t.Errorf("unexpected NaN or Inf in result: %v", sample)
				}
			}
		})
	}
}

// TestRawResolutionViaPromQL tests raw resolution blocks work correctly
func TestRawResolutionViaPromQL(t *testing.T) {
	engine := promql.NewEngine(testOpts)
	t.Cleanup(func() { engine.Close() })

	ctx := context.Background()

	// Load test data via promqltest
	// See https://pkg.go.dev/github.com/prometheus/prometheus@v0.309.1/promql/promqltest#section-readme
	// and https://github.com/prometheus/prometheus/blob/main/docs/configuration/unit_testing_rules.md#series
	testStorage := promqltest.LoadedStorage(t, `load 5m
		http_requests{job="api-server", instance="0"} 0+10x100
		http_requests{job="api-server", instance="1"} 0+20x100`)
	t.Cleanup(func() { testStorage.Close() })

	// Convert to parquet with raw resolution
	database := storageToParquetDB(t, testStorage)

	query := `sum(http_requests)`
	queryTime := time.Unix(3000, 0)

	q, err := engine.NewInstantQuery(ctx, database.Queryable(), nil, query, queryTime)
	if err != nil {
		t.Fatalf("error creating query: %v", err)
	}
	defer q.Close()

	result := q.Exec(ctx)
	if result.Err != nil {
		t.Fatalf("error executing query: %v", result.Err)
	}

	vec, err := result.Vector()
	if err != nil {
		t.Fatalf("result was not a vector: %v", err)
	}

	if len(vec) == 0 || len(vec) != 1 {
		t.Error("expected query to return results, got empty vector")
	}

	res := vec[0].F
	expected := 300.0 // At time 3000s, instance 0 has 100 and instance 1 has 200
	if res != expected {
		t.Errorf("expected result %f, got %v", expected, res)
	}
}

// createDownsampledBlock creates a raw TSDB block and downsamples it.
// Returns the downsampled block ready for testing.
func createDownsampledBlock(t *testing.T, seriesCount, samplesPerSeries int, resolution int64) (*tsdb.Block, func()) {
	t.Helper()
	ctx := context.Background()
	tempDir := t.TempDir()

	dbDir := filepath.Join(tempDir, "raw-db")
	db, err := tsdb.Open(dbDir, nil, nil, tsdb.DefaultOptions(), nil)
	if err != nil {
		t.Fatalf("failed to open TSDB: %v", err)
	}

	app := db.Appender(ctx)
	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

	for i := range seriesCount {
		lbls := labels.FromStrings(
			"__name__", fmt.Sprintf("test_metric_%d", i),
			"label1", fmt.Sprintf("value_%d", i),
			"label2", fmt.Sprintf("value_%d", i),
		)

		// Add samples at 1-minute intervals
		for j := range samplesPerSeries {
			timestamp := baseTime + int64(j*60*1000) // 1 minute intervals
			value := float64(100 + (i % 2 * 100))    // Alternating values: 100, 200, 100, 200...

			if _, err := app.Append(0, lbls, timestamp, value); err != nil {
				t.Fatalf("failed to append sample: %v", err)
			}
		}
	}

	if err := app.Commit(); err != nil {
		t.Fatalf("failed to commit samples: %v", err)
	}

	if err := db.Compact(ctx); err != nil {
		t.Fatalf("failed to compact: %v", err)
	}

	blocks := db.Blocks()
	if len(blocks) == 0 {
		if err := db.Close(); err != nil {
			t.Fatalf("failed to close db: %v", err)
		}

		db, err = tsdb.Open(dbDir, nil, nil, tsdb.DefaultOptions(), nil)
		if err != nil {
			t.Fatalf("failed to reopen TSDB: %v", err)
		}

		blocks = db.Blocks()
		if len(blocks) == 0 {
			t.Fatal("no blocks created after compaction and reopen")
		}
	}

	rawBlock := blocks[0]

	rawMeta := &metadata.Meta{
		BlockMeta: rawBlock.Meta(),
		Thanos: metadata.Thanos{
			Downsample: metadata.ThanosDownsample{
				Resolution: downsample.ResLevel0, // Raw resolution
			},
		},
	}

	downsampledDir := filepath.Join(tempDir, "downsampled")
	if err := os.MkdirAll(downsampledDir, 0755); err != nil {
		t.Fatalf("failed to create downsampled directory: %v", err)
	}

	logger := log.NewNopLogger()
	downsampledID, err := downsample.Downsample(
		ctx,
		logger,
		rawMeta,
		rawBlock,
		downsampledDir,
		resolution,
	)
	if err != nil {
		t.Fatalf("failed to downsample block: %v", err)
	}

	downsampledBlockPath := filepath.Join(downsampledDir, downsampledID.String())
	downsampledBlock, err := tsdb.OpenBlock(nil, downsampledBlockPath, downsample.NewPool(), nil)
	if err != nil {
		t.Fatalf("failed to open downsampled block: %v", err)
	}

	cleanup := func() {
		if err := downsampledBlock.Close(); err != nil {
			t.Logf("error closing downsampled block: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Logf("error closing db: %v", err)
		}
	}

	return downsampledBlock, cleanup
}

// downsampledBlockToParquetDB converts a downsampled TSDB block to a parquet DB
func downsampledBlockToParquetDB(t *testing.T, block *tsdb.Block) *db.DB {
	t.Helper()
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	bkt, err := filesystem.NewBucket(t.TempDir())
	if err != nil {
		t.Fatalf("unable to create bucket: %s", err)
	}

	blockMeta := block.Meta()
	ts := time.UnixMilli(blockMeta.MinTime).UTC()
	day := util.NewDate(ts.Year(), ts.Month(), ts.Day())

	// Read the downsampled resolution from the block
	downsampledMeta, err := metadata.ReadFromDir(block.Dir())
	if err != nil {
		t.Fatalf("failed to read downsampled metadata: %v", err)
	}

	// Map Thanos resolution to internal resolution
	var resolution utildownsample.Resolution
	switch downsampledMeta.Thanos.Downsample.Resolution {
	case downsample.ResLevel0:
		resolution = utildownsample.ResolutionRaw
	case downsample.ResLevel1:
		resolution = utildownsample.Resolution5m
	case downsample.ResLevel2:
		resolution = utildownsample.Resolution1h
	default:
		t.Fatalf("unknown resolution: %d", downsampledMeta.Thanos.Downsample.Resolution)
	}

	// Convert to parquet
	if err := convert.ConvertTSDBBlock(ctx, logger, "", bkt, day, nil, []convert.Convertible{block}, convert.Resolution(resolution)); err != nil {
		t.Fatalf("failed to convert block: %v", err)
	}

	// Discover blocks
	discoverer := locate.NewDiscoverer(bkt, logger)
	if err := discoverer.Discover(ctx, resolution); err != nil {
		t.Fatalf("failed to discover: %v", err)
	}

	// Sync discovered blocks
	syncer := locate.NewSyncer(bkt, locate.SyncerLogger(logger), locate.BlockOptions(locate.LabelFilesDir(t.TempDir())))
	if err := syncer.Sync(ctx, discoverer.Metas()); err != nil {
		t.Fatalf("failed to sync: %v", err)
	}

	return db.NewDB(syncer, logger)
}

// storageToParquetDB converts a test storage to a DB with raw resolution blocks
func storageToParquetDB(tb testing.TB, st *teststorage.TestStorage) *db.DB {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	bkt, err := filesystem.NewBucket(tb.TempDir())
	if err != nil {
		tb.Fatalf("unable to create bucket: %s", err)
	}

	h := st.DB.Head()
	ts := time.UnixMilli(h.MinTime()).UTC()
	day := util.NewDate(ts.Year(), ts.Month(), ts.Day())

	// Convert with raw resolution (default)
	if err := convert.ConvertTSDBBlock(ctx, logger, "", bkt, day, nil, []convert.Convertible{&convert.HeadBlock{Head: h}}); err != nil {
		tb.Fatal(err)
	}

	// Discover blocks with raw resolution
	discoverer := locate.NewDiscoverer(bkt, logger)
	if err := discoverer.Discover(ctx, utildownsample.ResolutionRaw); err != nil {
		tb.Fatal(err)
	}

	// Sync discovered blocks
	syncer := locate.NewSyncer(bkt, locate.SyncerLogger(logger), locate.BlockOptions(locate.LabelFilesDir(tb.TempDir())))
	if err := syncer.Sync(ctx, discoverer.Metas()); err != nil {
		tb.Fatal(err)
	}

	return db.NewDB(syncer, logger)
}
