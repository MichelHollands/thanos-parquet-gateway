// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package locate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"github.com/alecthomas/units"
	"github.com/efficientgo/core/errcapture"
	"github.com/parquet-go/parquet-go"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"github.com/thanos-io/objstore"

	"github.com/thanos-io/thanos-parquet-gateway/db"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
)

type Syncer struct {
	bkt objstore.Bucket
	log *slog.Logger

	blockOpts     []BlockOption
	metaFilter    MetaFilter
	concurrency   int
	labelFilesDir string

	mu     sync.Mutex
	blocks map[string]*db.Block

	cached []*db.Block
}

type SyncerOption func(*syncerConfig)

type syncerConfig struct {
	log           *slog.Logger
	blockOpts     []BlockOption
	metaFilter    MetaFilter
	concurrency   int
	labelFilesDir string
}

func BlockOptions(opts ...BlockOption) SyncerOption {
	return func(cfg *syncerConfig) {
		cfg.blockOpts = opts
	}
}

func FilterMetas(f MetaFilter) SyncerOption {
	return func(cfg *syncerConfig) {
		cfg.metaFilter = f
	}
}

func BlockConcurrency(c int) SyncerOption {
	return func(cfg *syncerConfig) {
		cfg.concurrency = c
	}
}

func SyncerLabelFilesDir(d string) SyncerOption {
	return func(cfg *syncerConfig) {
		cfg.labelFilesDir = d
	}
}

func SyncerLogger(l *slog.Logger) SyncerOption {
	return func(cfg *syncerConfig) {
		cfg.log = l
	}
}

type BlockOption func(*blockConfig)

type blockConfig struct {
	readBufferSize units.Base2Bytes
	labelFilesDir  string
}

func ReadBufferSize(sz units.Base2Bytes) BlockOption {
	return func(cfg *blockConfig) {
		cfg.readBufferSize = sz
	}
}

func LabelFilesDir(d string) BlockOption {
	return func(cfg *blockConfig) {
		cfg.labelFilesDir = d
	}
}

func NewSyncer(bkt objstore.Bucket, opts ...SyncerOption) *Syncer {
	cfg := syncerConfig{
		metaFilter:    AllMetasMetaFilter,
		concurrency:   1,
		labelFilesDir: os.TempDir(),
	}

	for _, o := range opts {
		o(&cfg)
	}

	return &Syncer{
		bkt:           bkt,
		log:           cfg.log,
		blocks:        make(map[string]*db.Block),
		blockOpts:     cfg.blockOpts,
		metaFilter:    cfg.metaFilter,
		concurrency:   cfg.concurrency,
		labelFilesDir: cfg.labelFilesDir,
	}
}

func (s *Syncer) Blocks() []*db.Block {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.log.Debug("Blocks in Syncer", slog.Int("totalBlocks", len(s.blocks)))

	return s.filterBlocks(s.cached)
}

func (s *Syncer) Sync(ctx context.Context, metas map[string]schema.Meta) error {
	type blockOrError struct {
		blk *db.Block
		err error
	}

	s.log.Debug("Metas discovered", slog.Int("totalMetas", len(metas)))
	for k, v := range metas {
		s.log.Debug("Meta discovered",
			slog.String("key name", k),
			slog.String("name", v.Name),
			slog.Int64("mint", v.Mint),
			slog.Int64("maxt", v.Maxt),
			slog.String("resolution", v.Resolution.String()),
		)
	}

	blkC := make(chan blockOrError)
	go func() {
		defer close(blkC)

		workerC := make(chan schema.Meta, s.concurrency)
		go func() {
			defer close(workerC)

			for k, v := range s.filterMetas(metas) {
				if _, ok := s.blocks[k]; ok {
					continue
				}
				workerC <- v
			}
		}()

		var wg sync.WaitGroup
		defer wg.Wait()

		for range s.concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for m := range workerC {
					blk, err := newBlockForMeta(ctx, s.bkt, m, s.blockOpts...)
					if err != nil {
						blkC <- blockOrError{err: fmt.Errorf("unable to read block %q: %w", m.Name, err)}
					} else {
						blkC <- blockOrError{blk: blk}
					}
				}
			}()
		}
	}()

	blocks := make(map[string]*db.Block, 0)
	for b := range blkC {
		if b.err != nil {
			return fmt.Errorf("unable to read block: %w", b.err)
		}
		blocks[b.blk.Meta().Name] = b.blk
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	dailyBlocks := make(map[string]struct{})
	for name := range metas {
		if !schema.IsPartition(name) {
			dailyBlocks[name] = struct{}{}
		}
	}

	// Find blocks to remove:
	// 1. Blocks no longer in metas (deleted from bucket)
	// 2. Partition blocks where a daily block now exists (superseded)
	blocksToRemove := make(map[string]*db.Block)
	for name, blk := range s.blocks {
		// Check if block was removed from bucket
		if _, inMetas := metas[name]; !inMetas {
			blocksToRemove[name] = blk
			continue
		}
		// Check if partition is superseded by a daily block
		if schema.IsPartition(name) {
			dailyName := schema.DailyBlockNameForPartition(name)
			if _, hasDaily := dailyBlocks[dailyName]; hasDaily {
				blocksToRemove[name] = blk
				s.log.Info("Partition superseded by daily block", slog.String("partition", name), slog.String("daily", dailyName))
			}
		}
	}

	// Delete label files from disk and remove blocks from map
	for name, blk := range blocksToRemove {
		s.deleteBlockFiles(blk)
		delete(s.blocks, name)
	}

	// add new blocks that we just loaded
	maps.Copy(s.blocks, blocks)
	s.log.Info("Sync completed", slog.Int("totalBlocks", len(s.blocks)), slog.Int("removedBlocks", len(blocksToRemove)), slog.Int("addedBlocks", len(blocks)))

	s.cached = slices.Collect(maps.Values(s.blocks))
	sort.Slice(s.cached, func(i, j int) bool {
		ls, _ := s.cached[i].Timerange()
		rs, _ := s.cached[j].Timerange()
		return ls < rs
	})

	if len(s.cached) != 0 {
		syncMinTime.WithLabelValues(whatSyncer).Set(float64(s.cached[0].Meta().Mint))
		syncMaxTime.WithLabelValues(whatSyncer).Set(float64(s.cached[len(s.cached)-1].Meta().Maxt))
	}
	syncLastSuccessfulTime.WithLabelValues(whatSyncer).SetToCurrentTime()

	return nil
}

func (s *Syncer) filterMetas(metas map[string]schema.Meta) map[string]schema.Meta {
	return s.metaFilter.filterMetas(metas)
}

func (s *Syncer) filterBlocks(blks []*db.Block) []*db.Block {
	return s.metaFilter.filterBlocks(blks)
}

func (s *Syncer) deleteBlockFiles(blk *db.Block) {
	meta := blk.Meta()
	for i := range int(meta.Shards) {
		labelFile := filepath.Join(s.labelFilesDir, url.PathEscape(schema.LabelsPfileNameForShard(meta.Name, i, meta.Resolution)))

		if err := os.Remove(labelFile); err != nil && !os.IsNotExist(err) {
			s.log.Warn("Failed to delete stale label file", slog.String("file", labelFile), slog.Any("error", err))
		} else if err == nil {
			s.log.Debug("Deleted stale label file", slog.String("block", meta.Name), slog.String("file", labelFile))
		}
	}
}

func newBlockForMeta(ctx context.Context, bkt objstore.Bucket, m schema.Meta, opts ...BlockOption) (*db.Block, error) {
	cfg := blockConfig{
		readBufferSize: 8 * units.MiB,
		labelFilesDir:  os.TempDir(),
	}
	for _, o := range opts {
		o(&cfg)
	}

	shards, err := readShards(ctx, bkt, m, cfg)
	if err != nil {
		return nil, fmt.Errorf("unable to read shards: %w", err)
	}

	return db.NewBlock(m, shards...), nil
}

func readShards(ctx context.Context, bkt objstore.Bucket, m schema.Meta, cfg blockConfig) ([]*db.Shard, error) {
	shards := make([]*db.Shard, 0, m.Shards)
	for i := range int(m.Shards) {
		shard, err := readShard(ctx, bkt, m, i, cfg)
		if err != nil {
			return nil, fmt.Errorf("unable to read shard %d: %w", i, err)
		}
		shards = append(shards, shard)
	}
	return shards, nil
}

func bucketReaderFromContext(bkt objstore.Bucket, name string) func(context.Context) io.ReaderAt {
	return func(ctx context.Context) io.ReaderAt {
		return newBucketReaderAt(ctx, bkt, name)
	}
}

func readShard(ctx context.Context, bkt objstore.Bucket, m schema.Meta, i int, cfg blockConfig) (s *db.Shard, err error) {
	chunkspfile := schema.ChunksPfileNameForShard(m.Name, i, m.Resolution)
	attrs, err := bkt.Attributes(ctx, chunkspfile)
	if err != nil {
		return nil, fmt.Errorf("unable to attr chunks parquet file %q: %w", chunkspfile, err)
	}

	bktRdrAtFromCtx := bucketReaderFromContext(bkt, chunkspfile)

	chunkspf, err := parquet.OpenFile(bktRdrAtFromCtx(ctx), attrs.Size,
		parquet.FileReadMode(parquet.ReadModeAsync),
		parquet.ReadBufferSize(int(cfg.readBufferSize)),
		parquet.SkipMagicBytes(true),
		parquet.SkipBloomFilters(true),
		parquet.OptimisticRead(true),
	)
	if err != nil {
		return nil, fmt.Errorf("unable to open chunks parquet file %q: %w", chunkspfile, err)
	}

	labelspfile := schema.LabelsPfileNameForShard(m.Name, i, m.Resolution)
	labelspfilePath := filepath.Join(cfg.labelFilesDir, url.PathEscape(labelspfile))

	// If we were not able to read the file for any reason we delete it and retry.
	// This is also executed on paths that have nothing to do with the file, i.e. loading
	// its content from object storage, but just makes sure that we dont forget cleanup.
	defer func() {
		if err != nil {
			if cerr := os.RemoveAll(labelspfilePath); cerr != nil {
				err = errors.Join(err, fmt.Errorf("unable to remove labels parquet file %q: %w", labelspfilePath, cerr))
			}
		}
	}()

	// if the file was corrupted on its way to disk we remove it and will retry downloading it next try
	if stat, err := os.Stat(labelspfilePath); err != nil {
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("unable to stat label parquet file %q from disk: %w", labelspfile, err)
			// file didn't exist - we need to download and save it to disk
		}
	} else {
		f, err := fileutil.OpenMmapFileWithSize(labelspfilePath, int(stat.Size()))
		if err != nil {
			return nil, fmt.Errorf("unable to mmap label parquet file %q: %w", labelspfile, err)
		}
		labelspf, err := parquet.OpenFile(bytes.NewReader(f.Bytes()), stat.Size())
		if err != nil {
			syncCorruptedLabelFile.Add(1)
			rerr := fmt.Errorf("unable to read label parquet file %q: %w", labelspfile, err)
			if cerr := f.Close(); cerr != nil {
				return nil, errors.Join(rerr, fmt.Errorf("unable to close memory mapped parquet file %q: %w", labelspfile, cerr))
			}
			return nil, rerr
		}
		return db.NewShard(m, chunkspf, labelspf, bktRdrAtFromCtx), nil
	}
	rdr, err := bkt.Get(ctx, labelspfile)
	if err != nil {
		return nil, fmt.Errorf("unable to get %q: %w", labelspfile, err)
	}
	defer errcapture.Do(&err, rdr.Close, "labels parquet file close")

	f, err := os.Create(labelspfilePath)
	if err != nil {
		return nil, fmt.Errorf("unable to create label parquet file %q on disk: %w", labelspfile, err)
	}
	defer errcapture.Do(&err, f.Close, "labels parquet file close")

	n, err := io.Copy(f, rdr)
	if err != nil {
		return nil, fmt.Errorf("unable to copy label parquet file %q to disk: %w", labelspfile, err)
	}
	if err := f.Sync(); err != nil {
		return nil, fmt.Errorf("unable to close label parquet file %q: %w", labelspfile, err)
	}

	mf, err := fileutil.OpenMmapFileWithSize(labelspfilePath, int(n))
	if err != nil {
		return nil, fmt.Errorf("unable to mmap label parquet file %q: %w", labelspfile, err)
	}
	labelspf, err := parquet.OpenFile(bytes.NewReader(mf.Bytes()), int64(n))
	if err != nil {
		syncCorruptedLabelFile.Add(1)
		rerr := fmt.Errorf("unable to read label parquet file %q: %w", labelspfile, err)
		if cerr := f.Close(); cerr != nil {
			return nil, errors.Join(rerr, fmt.Errorf("unable to close memory mapped parquet file %q: %w", labelspfile, cerr))
		}
		return nil, rerr
	}
	return db.NewShard(m, chunkspf, labelspf, bktRdrAtFromCtx), nil
}
