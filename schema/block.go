// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package schema

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/thanos-io/thanos-parquet-gateway/internal/downsample"
	"github.com/thanos-io/thanos-parquet-gateway/internal/util"
)

const (
	MetaFile   = "meta.pb"
	dateFormat = "%04d/%02d/%02d"
)

type Meta struct {
	Version        int
	Name           string
	Mint, Maxt     int64
	Shards         int64
	ColumnsForName map[string][]string
}

func SplitBlockPath(p string) (string, string, bool) {
	parts := strings.Split(p, "/")
	if len(parts) < 4 {
		return "", "", false
	}
	// Validate date parts.
	if _, err := strconv.Atoi(parts[0]); err != nil {
		return "", "", false
	}
	if _, err := strconv.Atoi(parts[1]); err != nil {
		return "", "", false
	}
	if _, err := strconv.Atoi(parts[2]); err != nil {
		return "", "", false
	}

	// Hashed form: yyyy/mm/dd/<hash>/<file>
	if len(parts) >= 5 {
		return filepath.Join(parts[0], parts[1], parts[2], parts[3]), parts[len(parts)-1], true
	}

	// Plain form: yyyy/mm/dd/<file>
	return filepath.Join(parts[0], parts[1], parts[2]), parts[3], true
}

func DayFromBlockName(blk string) (time.Time, error) {
	var (
		year, month, day int
	)
	n, err := fmt.Sscanf(blk, dateFormat, &year, &month, &day)
	if err != nil {
		return time.Time{}, fmt.Errorf("unable to read timestamp from block name: %w", err)
	}
	if n != 3 {
		return time.Time{}, fmt.Errorf("unexpected number of date atoms parsed: %d != 3", n)
	}

	return time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC), nil
}

func BlockNameForDay(d util.Date, externalLabelValue string) string {
	year, month, day := d.ToTime().Date()
	if externalLabelValue == "" {
		return fmt.Sprintf(dateFormat, year, int(month), day)
	}
	return fmt.Sprintf(dateFormat, year, int(month), day) + "/" + externalLabelValue
}

func LabelsPfileNameForShard(name string, shard int, resolution downsample.Resolution) string {
	switch resolution {
	case downsample.Resolution5m:
		return fmt.Sprintf("%s/5m.%d.%s", name, shard, "labels.parquet")
	case downsample.Resolution1h:
		return fmt.Sprintf("%s/1h.%d.%s", name, shard, "labels.parquet")
	}

	return fmt.Sprintf("%s/%d.%s", name, shard, "labels.parquet")
}
func ChunksPfileNameForShard(name string, shard int, resolution downsample.Resolution) string {
	switch resolution {
	case downsample.Resolution5m:
		return fmt.Sprintf("%s/5m.%d.%s", name, shard, "chunks.parquet")
	case downsample.Resolution1h:
		return fmt.Sprintf("%s/1h.%d.%s", name, shard, "chunks.parquet")
	}

	return fmt.Sprintf("%s/%d.%s", name, shard, "chunks.parquet")
}

func MetaFileNameForBlock(name string, resolution downsample.Resolution) string {
	switch resolution {
	case downsample.Resolution5m:
		return fmt.Sprintf("%s/5m.%s", name, MetaFile)
	case downsample.Resolution1h:
		return fmt.Sprintf("%s/1h.%s", name, MetaFile)
	}

	return fmt.Sprintf("%s/%s", name, MetaFile)
}

func MetafileForResolution(resolution downsample.Resolution) (string, error) {
	switch resolution {
	case downsample.ResolutionRaw:
		return MetaFile, nil
	case downsample.Resolution5m:
		return "5m." + MetaFile, nil
	case downsample.Resolution1h:
		return "1h." + MetaFile, nil
	default:
		return "", fmt.Errorf("unknown resolution %d", resolution)
	}
}
