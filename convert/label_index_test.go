// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package convert

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/units"
	"github.com/go-kit/log"
	"github.com/parquet-go/parquet-go"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/thanos-io/objstore/providers/filesystem"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/compact/downsample"

	utildownsample "github.com/thanos-io/thanos-parquet-gateway/internal/downsample"
	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
)
// createTestSeriesWithVariedLabels creates 30 series with different label combinations:
// - First 10 series: all labels (a-j)
// - Second 10 series: odd labels (a, c, e, g, i)
// - Last 10 series: even labels (b, d, f, h, j)
func createTestSeriesWithVariedLabels(t *testing.T, app storage.Appender, baseTime int64) {
	t.Helper()

	for i := 0; i < 30; i++ {
		// All series have __name__
		lblsSlice := []string{"__name__", fmt.Sprintf("metric_%d", i)}

		// First 10 series: all labels present
		if i < 10 {
			lblsSlice = append(lblsSlice,
				"label_a", fmt.Sprintf("value_a_%d", i),
				"label_b", fmt.Sprintf("value_b_%d", i),
				"label_c", fmt.Sprintf("value_c_%d", i),
				"label_d", fmt.Sprintf("value_d_%d", i),
				"label_e", fmt.Sprintf("value_e_%d", i),
				"label_f", fmt.Sprintf("value_f_%d", i),
				"label_g", fmt.Sprintf("value_g_%d", i),
				"label_h", fmt.Sprintf("value_h_%d", i),
				"label_i", fmt.Sprintf("value_i_%d", i),
				"label_j", fmt.Sprintf("value_j_%d", i),
			)
		} else if i < 20 {
			// Second 10 series: only some labels (a, c, e, g, i)
			lblsSlice = append(lblsSlice,
				"label_a", fmt.Sprintf("value_a_%d", i),
				"label_c", fmt.Sprintf("value_c_%d", i),
				"label_e", fmt.Sprintf("value_e_%d", i),
				"label_g", fmt.Sprintf("value_g_%d", i),
				"label_i", fmt.Sprintf("value_i_%d", i),
			)
		} else {
			// Last 10 series: different subset (b, d, f, h, j)
			lblsSlice = append(lblsSlice,
				"label_b", fmt.Sprintf("value_b_%d", i),
				"label_d", fmt.Sprintf("value_d_%d", i),
				"label_f", fmt.Sprintf("value_f_%d", i),
				"label_h", fmt.Sprintf("value_h_%d", i),
				"label_j", fmt.Sprintf("value_j_%d", i),
			)
		}

		lbls := labels.FromStrings(lblsSlice...)

		for j := 0; j < 10; j++ {
			_, err := app.Append(0, lbls, baseTime+int64(j*60000), float64(j))
			if err != nil {
				t.Fatalf("failed to append: %v", err)
			}
		}
	}
}

// createAndCompactTSDB creates a TSDB database, adds test series, and compacts it.
func createAndCompactTSDB(t *testing.T, tempDir string, baseTime int64) (*tsdb.DB, *tsdb.Block) {
	t.Helper()
	ctx := context.Background()

	dbDir := filepath.Join(tempDir, "raw-db")
	db, err := tsdb.Open(dbDir, nil, nil, tsdb.DefaultOptions(), nil)
	if err != nil {
		t.Fatalf("failed to open TSDB: %v", err)
	}

	app := db.Appender(ctx)
	createTestSeriesWithVariedLabels(t, app, baseTime)

	if err := app.Commit(); err != nil {
		t.Fatalf("failed to commit: %v", err)
	}

	// Force head compaction
	if err := db.CompactHead(tsdb.NewRangeHead(db.Head(), baseTime, baseTime+600000)); err != nil {
		t.Fatalf("failed to compact head: %v", err)
	}

	if err := db.Compact(ctx); err != nil {
		t.Fatalf("failed to compact: %v", err)
	}

	blocks := db.Blocks()
	if len(blocks) == 0 {
		t.Logf("No blocks after compact, closing and reopening DB")
		// Sometimes blocks need a reopen
		if err := db.Close(); err != nil {
			t.Fatalf("failed to close db: %v", err)
		}
		db, err = tsdb.Open(dbDir, nil, nil, tsdb.DefaultOptions(), nil)
		if err != nil {
			t.Fatalf("failed to reopen TSDB: %v", err)
		}
		blocks = db.Blocks()
		if len(blocks) == 0 {
			t.Fatal("no blocks created")
		}
	}

	return db, blocks[0]
}

// findLabelFile walks the bucket directory and finds a label parquet file.
func findLabelFile(t *testing.T, bucketPath string) string {
	t.Helper()

	t.Logf("Bucket path: %s", bucketPath)

	var labelFilesFound []string
	err := filepath.Walk(bucketPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && filepath.Ext(path) == ".parquet" {
			relPath, err := filepath.Rel(bucketPath, path)
			if err != nil {
				return err
			}
			t.Logf("Found parquet file: %s", relPath)
			if strings.Contains(filepath.Base(path), "labels") {
				labelFilesFound = append(labelFilesFound, relPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed to walk bucket: %v", err)
	}

	if len(labelFilesFound) == 0 {
		t.Fatal("no label files found in bucket")
	}

	labelFile := labelFilesFound[0]
	t.Logf("Using label file: %s", labelFile)
	return labelFile
}

// validateLabelIndexes reads a label parquet file and validates all indexes are non-negative and valid.
func validateLabelIndexes(t *testing.T, ctx context.Context, bkt *filesystem.Bucket, labelFile string, expectedSeriesCount int) {
	t.Helper()

	reader, err := bkt.Get(ctx, labelFile)
	if err != nil {
		t.Fatalf("failed to open label file %s: %v", labelFile, err)
	}

	data, err := io.ReadAll(reader)
	reader.Close()
	if err != nil {
		t.Fatalf("failed to read label file: %v", err)
	}

	pf, err := parquet.OpenFile(io.NewSectionReader(&bytesReaderAt{data}, 0, int64(len(data))), int64(len(data)))
	if err != nil {
		t.Fatalf("failed to open parquet file: %v", err)
	}

	// Find the label index column
	labelIndexCol, ok := pf.Schema().Lookup(schema.LabelIndexColumn)
	if !ok {
		t.Fatalf("label index column not found in schema")
	}

	// Read all rows and check label indexes
	rows := pf.RowGroups()
	negativeCount := 0
	totalIndexes := 0
	seriesCount := 0

	for rgIdx, rg := range rows {
		chunk := rg.ColumnChunks()[labelIndexCol.ColumnIndex]
		pages := chunk.Pages()

		for {
			page, err := pages.ReadPage()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("failed to read page: %v", err)
			}

			values := make([]parquet.Value, page.NumValues())
			_, err = page.Values().ReadValues(values)
			if err != nil && err != io.EOF {
				t.Fatalf("failed to read values: %v", err)
			}

			// Decode each index array and verify all indexes are non-negative and valid
			for valIdx, val := range values {
				if val.IsNull() {
					continue
				}

				seriesCount++
				indexBytes := val.ByteArray()
				indexes, err := decodeLabelColumnIndexHelper(indexBytes)
				if err != nil {
					t.Fatalf("failed to decode label index in row group %d, value %d: %v", rgIdx, valIdx, err)
				}

				// Log the first few series of each type to verify correctness
				if seriesCount <= 3 || seriesCount == 11 || seriesCount == 21 {
					t.Logf("Series %d indexes: %v (count: %d)", seriesCount, indexes, len(indexes))
				}

				// Verify all indexes are non-negative and sorted
				for i, idx := range indexes {
					totalIndexes++
					if idx < 0 {
						negativeCount++
						t.Errorf("Found negative label index %d in series %d (row group %d, value %d). This indicates a bug in the write path.", idx, seriesCount, rgIdx, valIdx)
					}
					// Verify indexes are sorted
					if i > 0 && idx <= indexes[i-1] {
						t.Errorf("Series %d: indexes not sorted at position %d: %v", seriesCount, i, indexes)
					}
					// Verify index is within reasonable bounds (0-11 for label columns)
					if idx > 11 {
						t.Errorf("Series %d: index %d is too large, expected 0-11", seriesCount, idx)
					}
				}
			}
		}
	}

	t.Logf("Validated %d label indexes across %d series, found %d negative indexes", totalIndexes, seriesCount, negativeCount)

	if negativeCount > 0 {
		t.Fatalf("Found %d negative label indexes, expected 0", negativeCount)
	}

	if seriesCount != expectedSeriesCount {
		t.Errorf("Expected %d series, got %d", expectedSeriesCount, seriesCount)
	}
}
// TestLabelIndexesAreNonNegative verifies that the label column indexes stored in
// ___cf_meta_index are always >= 0 for downsampled blocks.
func TestLabelIndexesAreNonNegative(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

	// Create and compact TSDB
	db, rawBlock := createAndCompactTSDB(t, tempDir, baseTime)
	rawMeta := &metadata.Meta{
		BlockMeta: rawBlock.Meta(),
		Thanos: metadata.Thanos{
			Downsample: metadata.ThanosDownsample{
				Resolution: downsample.ResLevel0, // Raw resolution
			},
		},
	}

	// Downsample the block
	downsampleDir := filepath.Join(tempDir, "downsampled")
	if err := os.MkdirAll(downsampleDir, 0755); err != nil {
		t.Fatalf("failed to create downsample dir: %v", err)
	}

	logger := log.NewNopLogger()
	downsampledID, err := downsample.Downsample(
		ctx,
		logger,
		rawMeta,
		rawBlock,
		downsampleDir,
		downsample.ResLevel1,
	)
	if err != nil {
		t.Fatalf("failed to downsample: %v", err)
	}

	downsampledBlockPath := filepath.Join(downsampleDir, downsampledID.String())
	downsampledBlock, err := tsdb.OpenBlock(nil, downsampledBlockPath, downsample.NewPool(), nil)
	if err != nil {
		t.Fatalf("failed to open downsampled block: %v", err)
	}
	defer downsampledBlock.Close()

	// Convert to parquet
	bkt, err := filesystem.NewBucket(filepath.Join(tempDir, "bucket"))
	if err != nil {
		t.Fatalf("failed to create bucket: %v", err)
	}

	slogger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	day := util.NewDate(2024, time.January, 1)

	err = ConvertTSDBBlock(
		ctx,
		slogger,
		"",
		bkt,
		day,
		nil,
		[]Convertible{downsampledBlock},
		EncodingConcurrency(1),
		WriteConcurrency(1),
		RowGroupSize(1_000_000),
		RowGroupCount(6),
		LabelPageBufferSize(256*units.KiB),
		ChunkPageBufferSize(2*units.MiB),
		Resolution(utildownsample.Resolution5m),
	)
	if err != nil {
		t.Fatalf("failed to convert: %v", err)
	}

	db.Close()

	// Find and validate label indexes
	bucketPath := filepath.Join(tempDir, "bucket")
	labelFile := findLabelFile(t, bucketPath)
	validateLabelIndexes(t, ctx, bkt, labelFile, 30)
}

// TestLabelIndexesAreNonNegativeRegular verifies that the label column indexes stored in
// ___cf_meta_index are always >= 0 for regular (non-downsampled) blocks.
func TestLabelIndexesAreNonNegativeRegular(t *testing.T) {
	ctx := context.Background()
	tempDir := t.TempDir()
	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

	// Create and compact TSDB
	db, rawBlock := createAndCompactTSDB(t, tempDir, baseTime)

	// Convert to parquet (no downsampling)
	bkt, err := filesystem.NewBucket(filepath.Join(tempDir, "bucket"))
	if err != nil {
		t.Fatalf("failed to create bucket: %v", err)
	}

	slogger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	day := util.NewDate(2024, time.January, 1)

	err = ConvertTSDBBlock(
		ctx,
		slogger,
		"",
		bkt,
		day,
		nil,
		[]Convertible{rawBlock},
		EncodingConcurrency(1),
		WriteConcurrency(1),
		RowGroupSize(1_000_000),
		RowGroupCount(6),
		LabelPageBufferSize(256*units.KiB),
		ChunkPageBufferSize(2*units.MiB),
	)
	if err != nil {
		t.Fatalf("failed to convert: %v", err)
	}

	db.Close()

	// Find and validate label indexes
	bucketPath := filepath.Join(tempDir, "bucket")
	labelFile := findLabelFile(t, bucketPath)
	validateLabelIndexes(t, ctx, bkt, labelFile, 30)
}

// decodeLabelColumnIndexHelper decodes the label column index from bytes
func decodeLabelColumnIndexHelper(b []byte) ([]int, error) {
	if len(b) == 0 {
		return nil, nil
	}

	buf := make([]byte, len(b))
	copy(buf, b)

	// Read length
	length, n := binary.Varint(buf)
	if n <= 0 {
		return nil, fmt.Errorf("failed to read length")
	}
	buf = buf[n:]

	// Read indexes
	result := make([]int, 0, length)
	for i := int64(0); i < length; i++ {
		val, n := binary.Varint(buf)
		if n <= 0 {
			return nil, fmt.Errorf("failed to read index %d", i)
		}
		result = append(result, int(val))
		buf = buf[n:]
	}

	return result, nil
}

// bytesReaderAt implements io.ReaderAt for a byte slice
type bytesReaderAt struct {
	data []byte
}

func (b *bytesReaderAt) ReadAt(p []byte, off int64) (n int, err error) {
	if off >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n = copy(p, b.data[off:])
	if n < len(p) {
		err = io.EOF
	}
	return n, err
}
