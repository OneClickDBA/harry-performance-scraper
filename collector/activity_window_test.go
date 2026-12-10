// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestASHQueryIsBoundedOnBothSides(t *testing.T) {
	query := strings.ToLower(ashActivityQuery)
	for _, expected := range []string{"sample_time > :1", "sample_time <= :2"} {
		if !strings.Contains(query, expected) {
			t.Fatalf("ASH query does not contain %q", expected)
		}
	}
}

func TestActivityScanWindowBoundsCatchup(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	const overlap = 2 * time.Second

	from, through := activityScanWindow(now, time.Time{}, false, activityMaxScanAdvance, overlap)
	if !from.Equal(now.Add(-activityMaxScanAdvance)) || !through.Equal(now) {
		t.Fatalf("unexpected initial scan window: %s to %s", from, through)
	}

	// A long sink outage must be replayed in bounded steps, not in one query.
	watermark := now.Add(-6 * time.Hour)
	from, through = activityScanWindow(now, watermark, true, activityMaxScanAdvance, overlap)
	if !from.Equal(watermark.Add(-overlap)) {
		t.Fatalf("catch-up window lost its overlap: %s", from)
	}
	if !through.Equal(watermark.Add(activityMaxScanAdvance)) {
		t.Fatalf("catch-up window advanced past the per-pass limit: %s", through)
	}

	// Steady state must still reach the present instead of lagging a fixed step.
	watermark = now.Add(-time.Second)
	if _, through = activityScanWindow(now, watermark, true, activityMaxScanAdvance, overlap); !through.Equal(now) {
		t.Fatalf("steady-state scan advanced beyond now: %s", through)
	}

	// A watermark ahead of the scraper clock must not produce an inverted window.
	watermark = now.Add(time.Hour)
	from, through = activityScanWindow(now, watermark, true, activityMaxScanAdvance, overlap)
	if through.After(now) || from.After(through) {
		t.Fatalf("future watermark produced an invalid window: %s to %s", from, through)
	}
}

func TestShouldLogScrapeErrorMatchesZeroResultSentinel(t *testing.T) {
	if shouldLogScrapeError(newZeroResultError(), true) {
		t.Fatal("zero result error must not be logged when ignoreZeroResult is set")
	}
	if !shouldLogScrapeError(newZeroResultError(), false) {
		t.Fatal("zero result error must be logged when ignoreZeroResult is not set")
	}
	wrapped := fmt.Errorf("scrape metric: %w", newZeroResultError())
	if shouldLogScrapeError(wrapped, true) {
		t.Fatal("wrapped zero result error must still match the sentinel")
	}
}
