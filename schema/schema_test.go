// Copyright (c) The Thanos Authors.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

package schema

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestDownsampledLabelsProjectionExcludesHash(t *testing.T) {
	lbls := []string{"__name__", "job", "instance"}
	s := BuildDownsampledSchemaFromLabels(lbls)
	projected := DownsampledLabelsProjection(s)

	for _, col := range projected.Columns() {
		if col[0] == LabelHashColumn {
			t.Fatalf("DownsampledLabelsProjection should not contain %s", LabelHashColumn)
		}
	}

	// Verify label columns and LabelIndexColumn are still present
	if _, ok := projected.Lookup(LabelIndexColumn); !ok {
		t.Fatalf("DownsampledLabelsProjection should contain %s", LabelIndexColumn)
	}
	for _, lbl := range lbls {
		colName := LabelNameToColumn(lbl)
		if _, ok := projected.Lookup(colName); !ok {
			t.Fatalf("DownsampledLabelsProjection should contain label column %s", colName)
		}
	}
}

func TestDownsampledChunkProjectionIncludesHash(t *testing.T) {
	lbls := []string{"__name__", "job", "instance"}
	s := BuildDownsampledSchemaFromLabels(lbls)
	projected := DownsampledChunkProjection(s)

	if _, ok := projected.Lookup(LabelHashColumn); !ok {
		t.Fatalf("DownsampledChunkProjection should contain %s", LabelHashColumn)
	}

	// Verify all aggregate columns are present
	for _, col := range []string{CountColumn, SumColumn, MinColumn, MaxColumn, CounterColumn} {
		if _, ok := projected.Lookup(col); !ok {
			t.Fatalf("DownsampledChunkProjection should contain %s", col)
		}
	}

	// Verify label columns are NOT present
	for _, lbl := range lbls {
		colName := LabelNameToColumn(lbl)
		if _, ok := projected.Lookup(colName); ok {
			t.Fatalf("DownsampledChunkProjection should not contain label column %s", colName)
		}
	}
}

// TestDownsampledLabelIndexOffset verifies that the label column indices encoded
// during conversion correctly map to label columns in the labels projection.
// This is the core test for the label index offset bug fix: without the fix,
// LabelHashColumn stays in the labels projection, shifting all label column
// indices by 1 so they point to the wrong columns.
func TestDownsampledLabelIndexOffset(t *testing.T) {
	lbls := []string{"__name__", "instance", "job"}
	s := BuildDownsampledSchemaFromLabels(lbls)
	labelsProj := DownsampledLabelsProjection(s)

	// Simulate what readDownsampledRows does: compute the offset-adjusted
	// column index for each label in the full schema, then verify it resolves
	// to the correct label column in the labels projection.
	for _, lbl := range lbls {
		colName := LabelNameToColumn(lbl)
		fullLC, ok := s.Lookup(colName)
		if !ok {
			t.Fatalf("label %s not found in full schema", lbl)
		}

		// This is the offset used in readDownsampledRows:
		//   lc.ColumnIndex - schema.ChunkColumnsPerDay
		adjustedIdx := fullLC.ColumnIndex - ChunkColumnsPerDay

		projCols := labelsProj.Columns()
		if adjustedIdx < 0 || adjustedIdx >= len(projCols) {
			t.Fatalf("adjusted index %d for label %q is out of range [0, %d)", adjustedIdx, lbl, len(projCols))
		}

		resolvedColName := projCols[adjustedIdx][0]
		if resolvedColName != colName {
			t.Fatalf("label %q: adjusted index %d resolved to column %q, expected %q",
				lbl, adjustedIdx, resolvedColName, colName)
		}
	}
}

// TestDownsampledAndNonDownsampledProjectionConsistency verifies that both
// downsampled and non-downsampled paths treat LabelHashColumn the same way:
// hash should be in the chunk projection and excluded from the labels projection.
func TestDownsampledAndNonDownsampledProjectionConsistency(t *testing.T) {
	lbls := []string{"__name__", "job"}

	// Non-downsampled
	nonDS := BuildSchemaFromLabels(lbls)
	nonDSLabels := LabelsProjection(nonDS)
	nonDSChunks := ChunkProjection(nonDS)

	// Downsampled
	ds := BuildDownsampledSchemaFromLabels(lbls)
	dsLabels := DownsampledLabelsProjection(ds)
	dsChunks := DownsampledChunkProjection(ds)

	// Both labels projections should exclude hash
	for _, proj := range []struct {
		name string
		cols [][]string
	}{
		{"LabelsProjection", nonDSLabels.Columns()},
		{"DownsampledLabelsProjection", dsLabels.Columns()},
	} {
		for _, col := range proj.cols {
			if col[0] == LabelHashColumn {
				t.Fatalf("%s should not contain %s", proj.name, LabelHashColumn)
			}
		}
	}

	// Both chunk projections should include hash
	for _, proj := range []struct {
		name   string
		schema func(string) bool
	}{
		{"ChunkProjection", func(name string) bool { _, ok := nonDSChunks.Lookup(name); return ok }},
		{"DownsampledChunkProjection", func(name string) bool { _, ok := dsChunks.Lookup(name); return ok }},
	} {
		if !proj.schema(LabelHashColumn) {
			t.Fatalf("%s should contain %s", proj.name, LabelHashColumn)
		}
	}

	// Both labels projections should have the same label columns
	nonDSLabelCols := filterLabelColumns(nonDSLabels.Columns())
	dsLabelCols := filterLabelColumns(dsLabels.Columns())
	slices.Sort(nonDSLabelCols)
	slices.Sort(dsLabelCols)
	if slices.Compare(nonDSLabelCols, dsLabelCols) != 0 {
		t.Fatalf("label columns differ: non-downsampled=%v, downsampled=%v", nonDSLabelCols, dsLabelCols)
	}
}

func filterLabelColumns(cols [][]string) []string {
	var res []string
	for _, col := range cols {
		if strings.HasPrefix(col[0], LabelColumnPrefix) {
			res = append(res, col[0])
		}
	}
	return res
}

func TestDataColumnIndex(t *testing.T) {
	m := Meta{Mint: 0}
	for _, tt := range []struct {
		d      time.Duration
		expect int
	}{
		{d: time.Hour, expect: 0},
		{d: 8 * time.Hour, expect: 1},
		{d: 11 * time.Hour, expect: 1},
		{d: 18 * time.Hour, expect: 2},
		{d: 24 * time.Hour, expect: 2},
	} {
		t.Run("", func(ttt *testing.T) {
			if got, _ := ChunkColumnIndex(m, time.UnixMilli(m.Mint).Add(tt.d)); got != tt.expect {
				ttt.Fatalf("unexpected chunk column index %d, expected %d", got, tt.expect)
			}
		})
	}
}
