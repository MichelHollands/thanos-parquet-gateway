// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package locate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"

	"github.com/thanos-io/thanos-parquet-gateway/convert"
	"github.com/thanos-io/thanos-parquet-gateway/internal/downsample"
	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
	"github.com/thanos-io/thanos-parquet-gateway/proto/metapb"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestDiscoverer(t *testing.T) {
	t.Run("Discoverer discovers newly uploaded blocks", func(tt *testing.T) {
		ctx := tt.Context()
		bkt, err := filesystem.NewBucket(tt.TempDir())
		if err != nil {
			tt.Fatalf("unable to create bucket: %s", err)
		}
		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
		discoverer := NewDiscoverer(bkt, logger)

		d := util.NewDate(1970, time.January, 1)
		if err := createBlockForDay(ctx, tt, bkt, d); err != nil {
			tt.Fatalf("unable to create block for day: %s", err)
		}

		if err := discoverer.Discover(ctx, downsample.ResolutionRaw); err != nil {
			tt.Fatalf("unable to discover tsdb metas: %s", err)
		}

		metas := discoverer.Metas()
		if expect, got := []string{"1970/01/01@raw"}, slices.Sorted(maps.Keys(metas)); !slices.Equal(got, expect) {
			tt.Errorf("expected: %+v, got: %+v", expect, got)
		}

		// Add another block
		d = util.NewDate(1970, time.January, 2)
		if err := createBlockForDay(ctx, tt, bkt, d); err != nil {
			tt.Fatalf("unable to create block for day: %s", err)
		}

		if err := discoverer.Discover(ctx, downsample.ResolutionRaw); err != nil {
			tt.Fatalf("unable to discover tsdb metas: %s", err)
		}

		metas = discoverer.Metas()
		if expect, got := []string{"1970/01/01@raw", "1970/01/02@raw"}, slices.Sorted(maps.Keys(metas)); !slices.Equal(got, expect) {
			tt.Errorf("expected: %+v, got: %+v", expect, got)
		}
	})
}

func TestTSDBDiscoverer(t *testing.T) {
	t.Run("Discoverer skips blocks that are not matching", func(tt *testing.T) {
		ctx := tt.Context()
		bkt, err := filesystem.NewBucket(tt.TempDir())
		if err != nil {
			tt.Fatalf("unable to create bucket: %s", err)
		}

		for _, m := range []metadata.Meta{
			{
				BlockMeta: tsdb.BlockMeta{
					ULID: ulid.MustParse("01JS0DPYGA1HPW5RBZ1KBXCNXK"),
				},
				Thanos: metadata.Thanos{
					Labels: map[string]string{
						"foo": "bar",
					},
				},
			},
			{
				BlockMeta: tsdb.BlockMeta{
					ULID: ulid.MustParse("01JT0DPYGA1HPW5RBZ1KBXCNXK"),
				},
				Thanos: metadata.Thanos{
					Labels: map[string]string{
						"foo": "not-bar",
					},
				},
			},
		} {
			buf := bytes.NewBuffer(nil)
			if err := json.NewEncoder(buf).Encode(m); err != nil {
				tt.Fatalf("unable to encode meta file: %s", err)
			}
			if err := bkt.Upload(ctx, filepath.Join(m.ULID.String(), metadata.MetaFilename), buf); err != nil {
				tt.Fatalf("unable to upload meta file: %s", err)
			}
		}

		discoverer := NewTSDBDiscoverer(bkt, TSDBMatchExternalLabels(labels.MustNewMatcher(labels.MatchNotEqual, "foo", "bar")))
		if err := discoverer.Discover(ctx); err != nil {
			tt.Fatalf("unable to discover tsdb metas: %s", err)
		}

		metas := discoverer.Metas()
		if expect, got := []string{"01JT0DPYGA1HPW5RBZ1KBXCNXK"}, slices.Collect(maps.Keys(metas)); !slices.Equal(got, expect) {
			tt.Errorf("expected: %+v, got: %+v", expect, got)
		}
	})
	t.Run("Discoverer skips blocks with deletion markers", func(tt *testing.T) {
		ctx := tt.Context()
		bkt, err := filesystem.NewBucket(tt.TempDir())
		if err != nil {
			tt.Fatalf("unable to create bucket: %s", err)
		}

		meta := metadata.Meta{
			BlockMeta: tsdb.BlockMeta{
				ULID: ulid.MustParse("01JS0DPYGA1HPW5RBZ1KBXCNXK"),
			},
			Thanos: metadata.Thanos{
				Labels: map[string]string{
					"foo": "bar",
				},
			},
		}
		buf := bytes.NewBuffer(nil)
		if err := json.NewEncoder(buf).Encode(meta); err != nil {
			tt.Fatalf("unable to encode meta file: %s", err)
		}
		if err := bkt.Upload(ctx, filepath.Join(meta.ULID.String(), metadata.MetaFilename), buf); err != nil {
			tt.Fatalf("unable to upload meta file: %s", err)
		}

		buf.Reset()
		if err := bkt.Upload(ctx, filepath.Join(meta.ULID.String(), metadata.DeletionMarkFilename), buf); err != nil {
			tt.Fatalf("unable to upload deletion file: %s", err)
		}

		discoverer := NewTSDBDiscoverer(bkt)
		if err := discoverer.Discover(ctx); err != nil {
			tt.Fatalf("unable to discover tsdb metas: %s", err)
		}

		metas := discoverer.Metas()
		if got := slices.Collect(maps.Keys(metas)); len(got) != 0 {
			tt.Errorf("expected empty slice, got: %+v", got)
		}
	})
	t.Run("Discoverer forgets blocks that are no longer there", func(tt *testing.T) {
		ctx := tt.Context()
		bkt, err := filesystem.NewBucket(tt.TempDir())
		if err != nil {
			tt.Fatalf("unable to create bucket: %s", err)
		}

		meta := metadata.Meta{
			BlockMeta: tsdb.BlockMeta{
				ULID: ulid.MustParse("01JS0DPYGA1HPW5RBZ1KBXCNXK"),
			},
		}
		buf := bytes.NewBuffer(nil)
		if err := json.NewEncoder(buf).Encode(meta); err != nil {
			tt.Fatalf("unable to encode meta file: %s", err)
		}
		if err := bkt.Upload(ctx, filepath.Join(meta.ULID.String(), metadata.MetaFilename), buf); err != nil {
			tt.Fatalf("unable to upload meta file: %s", err)
		}

		discoverer := NewTSDBDiscoverer(bkt)
		if err := discoverer.Discover(ctx); err != nil {
			tt.Fatalf("unable to discover tsdb metas: %s", err)
		}

		metas := discoverer.Metas()
		if expect, got := []string{"01JS0DPYGA1HPW5RBZ1KBXCNXK"}, slices.Collect(maps.Keys(metas)); !slices.Equal(got, expect) {
			tt.Errorf("expected: %+v, got: %+v", expect, got)
		}

		// delete the block
		if err := bkt.Delete(ctx, meta.BlockMeta.ULID.String()); err != nil {
			tt.Fatalf("unable to delete block: %s", err)
		}
		if err := discoverer.Discover(ctx); err != nil {
			tt.Fatalf("unable to discover tsdb metas: %s", err)
		}

		metas = discoverer.Metas()
		if got := slices.Collect(maps.Keys(metas)); len(got) != 0 {
			tt.Errorf("expected empty slice, got: %+v", got)
		}

	})
}

func TestDiscoverer_MultipleResolutions(t *testing.T) {
	t.Run("Discover returns blocks for different resolutions of same date", func(tt *testing.T) {
		ctx := tt.Context()
		bkt, err := filesystem.NewBucket(tt.TempDir())
		if err != nil {
			tt.Fatalf("unable to create bucket: %s", err)
		}

		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
		d := util.NewDate(1970, time.January, 1)

		// Create raw resolution block
		if err := createBlockForDayWithResolution(ctx, tt, bkt, d, downsample.ResolutionRaw); err != nil {
			tt.Fatalf("unable to create raw block for day: %s", err)
		}

		// Now manually copy the raw block's files and create a 1h meta to simulate
		// a 1h resolution block for the same date
		blockName := "1970/01/01"

		// Copy shard files from raw to 1h
		rawShardFile := schema.LabelsPfileNameForShard(blockName, 0, downsample.ResolutionRaw)
		onehShardFile := schema.LabelsPfileNameForShard(blockName, 0, downsample.Resolution1h)

		data, err := bkt.Get(ctx, rawShardFile)
		if err != nil {
			tt.Fatalf("unable to read raw shard file: %s", err)
		}
		shardData, err := io.ReadAll(data)
		data.Close()
		if err != nil {
			tt.Fatalf("unable to read shard data: %s", err)
		}

		if err := bkt.Upload(ctx, onehShardFile, bytes.NewReader(shardData)); err != nil {
			tt.Fatalf("unable to upload 1h shard file: %s", err)
		}

		// Read and modify the meta file for 1h resolution
		rawMetaFile := schema.MetaFileNameForBlock(blockName, downsample.ResolutionRaw)
		metaData, err := bkt.Get(ctx, rawMetaFile)
		if err != nil {
			tt.Fatalf("unable to read raw meta file: %s", err)
		}
		metaBytes, err := io.ReadAll(metaData)
		metaData.Close()
		if err != nil {
			tt.Fatalf("unable to read meta data: %s", err)
		}

		var meta metapb.Metadata
		if err := proto.Unmarshal(metaBytes, &meta); err != nil {
			tt.Fatalf("unable to decode meta: %s", err)
		}

		// Write 1h meta file (just copy the raw meta, both will have the same data
		// but different meta file names which is what matters for discovery)
		onehMetaFile := schema.MetaFileNameForBlock(blockName, downsample.Resolution1h)
		if err := bkt.Upload(ctx, onehMetaFile, bytes.NewReader(metaBytes)); err != nil {
			tt.Fatalf("unable to upload 1h meta file: %s", err)
		}

		// Verify both meta files exist
		exists, err := bkt.Exists(ctx, rawMetaFile)
		if err != nil || !exists {
			tt.Fatalf("raw meta file doesn't exist: %v", err)
		}
		exists, err = bkt.Exists(ctx, onehMetaFile)
		if err != nil || !exists {
			tt.Fatalf("1h meta file doesn't exist: %v", err)
		}

		// Now discover both resolutions using DiscoverAll
		discoverer := NewDiscoverer(bkt, logger)
		tt.Logf("Discovering all resolutions...")
		if err := discoverer.DiscoverAll(ctx); err != nil {
			tt.Fatalf("unable to discover all blocks: %s", err)
		}

		metas := discoverer.Metas()
		tt.Logf("After DiscoverAll: %+v", slices.Sorted(maps.Keys(metas)))

		// Verify both blocks were discovered
		expectedKeys := []string{"1970/01/01@1h", "1970/01/01@raw"}
		got := slices.Sorted(maps.Keys(metas))

		if !slices.Equal(got, expectedKeys) {
			tt.Errorf("expected: %+v, got: %+v", expectedKeys, got)
		}

		// Verify both blocks have the correct resolution
		rawKey := "1970/01/01@raw"
		onehKey := "1970/01/01@1h"

		rawMeta, ok := metas[rawKey]
		if !ok {
			tt.Fatalf("raw block not found in metas")
		}
		if rawMeta.Resolution != downsample.ResolutionRaw {
			tt.Errorf("expected raw resolution, got: %s", rawMeta.Resolution.String())
		}

		onehMeta, ok := metas[onehKey]
		if !ok {
			tt.Fatalf("1h block not found in metas")
		}
		if onehMeta.Resolution != downsample.Resolution1h {
			tt.Errorf("expected 1h resolution, got: %s", onehMeta.Resolution.String())
		}
	})
}

func TestDiscoverer_PartitionBlocks(t *testing.T) {
	tests := []struct {
		name         string
		dailyDates   []util.Date
		partitions   []util.Partition
		expectedKeys []string
	}{
		{
			name:       "discovers partition blocks",
			dailyDates: nil,
			partitions: []util.Partition{
				util.NewPartition(time.Date(2025, 1, 19, 0, 0, 0, 0, time.UTC), 2*time.Hour),
			},
			expectedKeys: []string{"2025/01/19/parts/00-02@raw"},
		},
		{
			name:       "discovers mixed daily and partition blocks",
			dailyDates: []util.Date{util.NewDate(2025, time.January, 18)},
			partitions: []util.Partition{
				util.NewPartition(time.Date(2025, 1, 19, 0, 0, 0, 0, time.UTC), 2*time.Hour),
				util.NewPartition(time.Date(2025, 1, 19, 2, 0, 0, 0, time.UTC), 2*time.Hour),
			},
			expectedKeys: []string{"2025/01/18@raw", "2025/01/19/parts/00-02@raw", "2025/01/19/parts/02-04@raw"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(tt *testing.T) {
			ctx := tt.Context()
			bkt, err := filesystem.NewBucket(tt.TempDir())
			if err != nil {
				tt.Fatalf("unable to create bucket: %s", err)
			}
			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
			discoverer := NewDiscoverer(bkt, logger)
			for _, d := range tc.dailyDates {
				if err := createBlockForDay(ctx, tt, bkt, d); err != nil {
					tt.Fatalf("unable to create block for day: %s", err)
				}
			}

			// Create partition blocks
			for _, p := range tc.partitions {
				if err := createBlockForPartition(ctx, tt, bkt, p); err != nil {
					tt.Fatalf("unable to create block for partition: %s", err)
				}
			}

			if err := discoverer.Discover(ctx, downsample.ResolutionRaw); err != nil {
				tt.Fatalf("unable to discover metas: %s", err)
			}

			metas := discoverer.Metas()
			got := slices.Sorted(maps.Keys(metas))
			if !slices.Equal(got, tc.expectedKeys) {
				tt.Errorf("expected: %+v, got: %+v", tc.expectedKeys, got)
			}
		})
	}
}

func createBlockForPartition(ctx context.Context, t *testing.T, bkt objstore.Bucket, partition util.Partition) error {
	st := teststorage.New(t)
	t.Cleanup(func() { _ = st.Close() })

	app := st.Appender(ctx)
	// Add a sample in the middle of the partition
	midTime := partition.MinT() + (partition.MaxT()-partition.MinT())/2
	app.Append(0, labels.FromStrings("foo", "bar"), midTime, 1)
	if err := app.Commit(); err != nil {
		return fmt.Errorf("unable to commit samples: %s", err)
	}

	h := st.Head()
	day := util.NewDate(partition.Start().Year(), partition.Start().Month(), partition.Start().Day())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := convert.ConvertTSDBBlock(ctx, logger, "", bkt, day, &partition, []convert.Convertible{&convert.HeadBlock{Head: h}}); err != nil {
		return fmt.Errorf("unable to convert partition: %s", err)
	}
	return nil
}

func createBlockForDay(ctx context.Context, t *testing.T, bkt objstore.Bucket, d util.Date) error {
	return createBlockForDayWithResolution(ctx, t, bkt, d, downsample.ResolutionRaw)
}

func createBlockForDayWithResolution(ctx context.Context, t *testing.T, bkt objstore.Bucket, d util.Date, resolution downsample.Resolution) error {
	st := teststorage.New(t)
	t.Cleanup(func() { _ = st.Close() })

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	app := st.Appender(ctx)
	app.Append(0, labels.FromStrings("foo", "bar"), d.MinT(), 1)
	if err := app.Commit(); err != nil {
		return fmt.Errorf("unable to commit samples: %s", err)
	}

	h := st.Head()
	opts := []convert.ConvertOption{convert.Resolution(resolution)}
	if err := convert.ConvertTSDBBlock(ctx, logger, "", bkt, d, nil, []convert.Convertible{&convert.HeadBlock{Head: h}}, opts...); err != nil {
		return fmt.Errorf("unable to convert blocks: %s", err)
	}
	return nil
}
