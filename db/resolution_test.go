// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package db

import (
	"fmt"
	"log/slog"
	"os"
	"testing"

	"github.com/thanos-io/thanos-parquet-gateway/internal/downsample"
	"github.com/thanos-io/thanos-parquet-gateway/schema"
)

func TestSelectBestResolutionBlocks_StepBased(t *testing.T) {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	tests := []struct {
		name             string
		stepMillis       int64
		mint             int64                              // Query time range start
		maxt             int64                              // Query time range end
		availableBlocks  map[string][]downsample.Resolution // baseName -> resolutions
		expectedSelected map[string]downsample.Resolution   // baseName -> expected resolution
	}{
		{
			name:       "step=300s (5m) should select raw (0ms <= 60s)",
			stepMillis: 300000, // 5 minutes
			mint:       0,
			maxt:       86400000, // 1 day
			// maxSourceResolution = 300000 / 5 = 60000ms (60s)
			// Should select: raw (0 <= 60000)
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw, downsample.Resolution5m, downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.ResolutionRaw,
			},
		},
		{
			name:       "step=3600s (1h) should select 5m (300s <= 720s)",
			stepMillis: 3600000, // 1 hour
			mint:       0,
			maxt:       86400000, // 1 day
			// maxSourceResolution = 3600000 / 5 = 720000ms (720s = 12m)
			// Should select: 5m (300000ms <= 720000ms)
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/02": {downsample.ResolutionRaw, downsample.Resolution5m, downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/02": downsample.Resolution5m,
			},
		},
		{
			name:       "step=21600s (6h) should select 1h (3600s <= 4320s)",
			stepMillis: 21600000, // 6 hours
			mint:       0,
			maxt:       86400000, // 1 day
			// maxSourceResolution = 21600000 / 5 = 4320000ms (4320s = 72m)
			// Should select: 1h (3600000ms <= 4320000ms)
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw, downsample.Resolution5m, downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.Resolution1h,
			},
		},
		{
			name:       "raw not available, fallback to 5m",
			stepMillis: 300000, // wants raw
			mint:       0,
			maxt:       86400000,
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.Resolution5m, downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.Resolution5m, // fallback to finer available
			},
		},
		{
			name:       "5m not available, fallback to raw",
			stepMillis: 3600000, // wants 5m
			mint:       0,
			maxt:       86400000,
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw, downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.ResolutionRaw, // fallback to finer
			},
		},
		{
			name:       "1h not available, fallback to 5m then raw",
			stepMillis: 21600000, // 6 hours - wants 1h
			mint:       0,
			maxt:       86400000,
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw, downsample.Resolution5m},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.Resolution5m, // fallback to finer
			},
		},
		{
			name:       "multiple dates with different resolutions",
			stepMillis: 3600000, // wants 5m
			mint:       0,
			maxt:       259200000, // 3 days
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw, downsample.Resolution5m, downsample.Resolution1h},
				"2024/01/02": {downsample.ResolutionRaw, downsample.Resolution1h}, // missing 5m
				"2024/01/03": {downsample.Resolution5m, downsample.Resolution1h},  // missing raw
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.Resolution5m,  // exact match
				"2024/01/02": downsample.ResolutionRaw, // fallback to raw
				"2024/01/03": downsample.Resolution5m,  // exact match
			},
		},
		{
			name:       "only coarsest resolution available",
			stepMillis: 300000, // wants raw
			mint:       0,
			maxt:       86400000,
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.Resolution1h, // only option
			},
		},
		{
			name:       "time range filtering - blocks outside range excluded",
			stepMillis: 3600000,   // default step for other tests
			mint:       86400001,  // Just after day 1 ends
			maxt:       172799999, // Just before day 3 starts
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.Resolution5m}, // Day 1 - outside range
				"2024/01/02": {downsample.Resolution5m}, // Day 2 - in range
				"2024/01/03": {downsample.Resolution5m}, // Day 3 - outside range
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/02": downsample.Resolution5m, // Only day 2 should be selected
			},
		},
		{
			name:       "time range filtering - partial overlap included",
			stepMillis: 3600000,
			mint:       43200000,  // 12 hours into day 1
			maxt:       129600000, // 12 hours into day 2
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw}, // Partially overlaps
				"2024/01/02": {downsample.ResolutionRaw}, // Partially overlaps
				"2024/01/03": {downsample.ResolutionRaw}, // Outside range
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.ResolutionRaw,
				"2024/01/02": downsample.ResolutionRaw,
			},
		},
		{
			name:       "step=0 should prefer raw resolution",
			stepMillis: 0, // No step hint (e.g., label queries)
			mint:       0,
			maxt:       86400000,
			availableBlocks: map[string][]downsample.Resolution{
				"2024/01/01": {downsample.ResolutionRaw, downsample.Resolution5m, downsample.Resolution1h},
			},
			expectedSelected: map[string]downsample.Resolution{
				"2024/01/01": downsample.ResolutionRaw,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create mock blocks with proper time ranges
			blocks := createMockBlocksWithTimeRanges(tt.availableBlocks)

			// Run selection with step
			selected := selectBestResolutionBlocks(blocks, tt.mint, tt.maxt, tt.stepMillis, log)

			// Verify results
			if len(selected) != len(tt.expectedSelected) {
				t.Errorf("expected %d blocks, got %d", len(tt.expectedSelected), len(selected))
			}

			selectedMap := make(map[string]downsample.Resolution)
			for _, blk := range selected {
				selectedMap[blk.Meta().Name] = blk.Meta().Resolution
			}

			for baseName, expectedRes := range tt.expectedSelected {
				actualRes, found := selectedMap[baseName]
				if !found {
					t.Errorf("expected block %s not found in results", baseName)
					continue
				}
				if actualRes != expectedRes {
					t.Errorf("block %s: expected resolution %s, got %s",
						baseName, expectedRes, actualRes)
				}
			}
		})
	}
}

func TestCreateBlockQueriers_TimeIntersection(t *testing.T) {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	// Create blocks spanning different days
	// Day 1: 0 - 86399999ms (Jan 1, maxt exclusive means up to but not including 86400000)
	// Day 2: 86400000 - 172799999ms (Jan 2)
	// Day 3: 172800000 - 259199999ms (Jan 3)
	const millisPerDay = int64(24 * 60 * 60 * 1000)

	blocks := []*Block{
		{meta: schema.Meta{
			Name:       "2024/01/01",
			Resolution: downsample.ResolutionRaw,
			Version:    schema.V2,
			Mint:       0,
			Maxt:       millisPerDay - 1, // Last millisecond of day 1
		}},
		{meta: schema.Meta{
			Name:       "2024/01/02",
			Resolution: downsample.ResolutionRaw,
			Version:    schema.V2,
			Mint:       millisPerDay,
			Maxt:       2*millisPerDay - 1, // Last millisecond of day 2
		}},
		{meta: schema.Meta{
			Name:       "2024/01/03",
			Resolution: downsample.ResolutionRaw,
			Version:    schema.V2,
			Mint:       2 * millisPerDay,
			Maxt:       3*millisPerDay - 1, // Last millisecond of day 3
		}},
	}

	tests := []struct {
		name          string
		queryMint     int64
		queryMaxt     int64
		stepMillis    int64
		expectedCount int
		expectedNames []string
	}{
		{
			name:          "query only day 2, should get 1 block",
			queryMint:     millisPerDay,
			queryMaxt:     2*millisPerDay - 1,
			stepMillis:    60000, // 1 minute step
			expectedCount: 1,
			expectedNames: []string{"2024/01/02"},
		},
		{
			name:          "query spans day 1 and 2, should get 2 blocks",
			queryMint:     millisPerDay / 2,                  // middle of day 1
			queryMaxt:     millisPerDay + (millisPerDay / 2), // middle of day 2
			stepMillis:    60000,
			expectedCount: 2,
			expectedNames: []string{"2024/01/01", "2024/01/02"},
		},
		{
			name:          "query all 3 days, should get 3 blocks",
			queryMint:     0,
			queryMaxt:     3*millisPerDay - 1,
			stepMillis:    60000,
			expectedCount: 3,
			expectedNames: []string{"2024/01/01", "2024/01/02", "2024/01/03"},
		},
		{
			name:          "query before all blocks, should get 0 blocks",
			queryMint:     -2 * millisPerDay,
			queryMaxt:     -1,
			stepMillis:    60000,
			expectedCount: 0,
			expectedNames: []string{},
		},
		{
			name:          "query after all blocks, should get 0 blocks",
			queryMint:     4 * millisPerDay,
			queryMaxt:     5*millisPerDay - 1,
			stepMillis:    60000,
			expectedCount: 0,
			expectedNames: []string{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// selectBestResolutionBlocks does the primary time filtering
			selectedBlocks := selectBestResolutionBlocks(blocks, tc.queryMint, tc.queryMaxt, tc.stepMillis, log)

			if len(selectedBlocks) != tc.expectedCount {
				t.Errorf("expected %d blocks selected, got %d", tc.expectedCount, len(selectedBlocks))
			}

			// Verify the correct blocks were selected
			actualNames := make([]string, 0, len(selectedBlocks))
			for _, blk := range selectedBlocks {
				actualNames = append(actualNames, blk.Meta().Name)
			}

			if len(actualNames) != len(tc.expectedNames) {
				t.Errorf("expected blocks %v, got %v", tc.expectedNames, actualNames)
			}

			// Check that all expected names are present (order doesn't matter)
			for _, expectedName := range tc.expectedNames {
				found := false
				for _, actualName := range actualNames {
					if actualName == expectedName {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("expected block %s not found in results %v", expectedName, actualNames)
				}
			}
		})
	}
}

// createMockBlocksWithTimeRanges creates mock blocks for testing with proper time ranges.
// Each block is assigned a time range based on its date in the name.
// Format: "2024/01/DD" -> time range for day DD
// Day 1 spans 0-86400000ms, Day 2 spans 86400000-172800000ms, etc.
func createMockBlocksWithTimeRanges(blocksMap map[string][]downsample.Resolution) []*Block {
	const millisPerDay = int64(24 * 60 * 60 * 1000)

	var blocks []*Block
	for baseName, resolutions := range blocksMap {
		// Parse the day from the block name (e.g., "2024/01/01" -> day 1)
		var day int
		if _, err := fmt.Sscanf(baseName, "2024/01/%d", &day); err != nil {
			// If parsing fails, assign a unique day number based on baseName
			day = len(blocks) + 1
		}

		// Calculate time range for this day
		// Day 1 = 0-86400000ms (first day covers from 0)
		// Day 2 = 86400000-172800000ms
		// Day N = (N-1)*millisPerDay to N*millisPerDay
		mint := int64(day-1) * millisPerDay
		maxt := int64(day) * millisPerDay

		for _, res := range resolutions {
			meta := schema.Meta{
				Name:       baseName,
				Resolution: res,
				Version:    schema.V2,
				Mint:       mint,
				Maxt:       maxt,
			}
			blocks = append(blocks, &Block{meta: meta})
		}
	}
	return blocks
}
