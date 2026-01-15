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
	Resolution     downsample.Resolution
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

	// Check for "parts" directory (partition format: yyyy/mm/dd/parts/HH-HH/<file>)
	if len(parts) >= 6 && parts[3] == "parts" && isHourRangeFormat(parts[4]) {
		return filepath.Join(parts[0], parts[1], parts[2], parts[3], parts[4]), parts[5], true
	}

	// Daily format: yyyy/mm/dd/<file>
	return filepath.Join(parts[0], parts[1], parts[2]), parts[3], true
}

// isHourRangeFormat checks if a string matches the HH-HH partition format
// Examples: "00-02", "08-16", "22-24"
func isHourRangeFormat(s string) bool {
	if len(s) != 5 || s[2] != '-' {
		return false
	}
	// Check start hour (00-23)
	startHour, err := strconv.Atoi(s[:2])
	if err != nil || startHour < 0 || startHour > 23 {
		return false
	}
	// Check end hour (01-24)
	endHour, err := strconv.Atoi(s[3:])
	if err != nil || endHour < 1 || endHour > 24 {
		return false
	}
	// End must be greater than start
	return endHour > startHour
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

func BlockNameForPartition(partition util.Partition, externalLabelValue string) (string, error) {
	baseName := partition.String()
	if externalLabelValue == "" {
		return baseName, nil
	}
	return baseName + "/" + externalLabelValue, nil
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

// IsPartition returns true if the block name represents a partition block (sub-daily).
// Partition blocks have the format: yyyy/mm/dd/parts/HH-HH
// Daily blocks have the format: yyyy/mm/dd
func IsPartition(name string) bool {
	parts := strings.Split(name, "/")
	// Partition format: yyyy/mm/dd/parts/HH-HH (5 parts)
	// Daily format: yyyy/mm/dd (3 parts)
	return len(parts) >= 5 && parts[3] == "parts" && isHourRangeFormat(parts[4])
}

// DailyBlockNameForPartition returns the daily block name that would cover the same date.
// For "2025/12/02/parts/08-10" returns "2025/12/02"
func DailyBlockNameForPartition(name string) string {
	parts := strings.Split(name, "/")
	if len(parts) >= 3 {
		return filepath.Join(parts[0], parts[1], parts[2])
	}
	return name
}
