// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"testing"
	"time"
)

func TestSessionConfigDefaults(t *testing.T) {
	cfg := SessionConfig{}
	if !cfg.GetEnabled() {
		t.Fatal("session census must be enabled by default")
	}
	if cfg.GetInterval() != time.Minute {
		t.Fatalf("unexpected session census interval default: %s", cfg.GetInterval())
	}
}

func TestSessionCensusCadenceIsPerDatabase(t *testing.T) {
	interval := time.Minute
	scraper := &Scraper{
		MetricsConfiguration: &MetricsConfiguration{
			Performance: PerformanceConfig{Sessions: SessionConfig{Interval: &interval}},
		},
		lastSessionCensus: map[string]time.Time{},
	}
	first := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	if !scraper.shouldCollectSessionCensus("DB1", first) {
		t.Fatal("expected initial session census")
	}
	if scraper.shouldCollectSessionCensus("DB1", first.Add(30*time.Second)) {
		t.Fatal("did not expect a census before the interval elapsed")
	}
	if !scraper.shouldCollectSessionCensus("DB2", first.Add(30*time.Second)) {
		t.Fatal("expected independent cadence for another database")
	}
	if !scraper.shouldCollectSessionCensus("DB1", first.Add(interval)) {
		t.Fatal("expected census at the interval")
	}
}

func TestSessionCensusCanBeDisabled(t *testing.T) {
	disabled := false
	scraper := &Scraper{
		MetricsConfiguration: &MetricsConfiguration{
			Performance: PerformanceConfig{Sessions: SessionConfig{Enabled: &disabled}},
		},
		lastSessionCensus: map[string]time.Time{},
	}
	if scraper.shouldCollectSessionCensus("DB1", time.Now()) {
		t.Fatal("disabled session census must not collect")
	}
}

func TestMetricsConfigurationRejectsNonPositiveSessionInterval(t *testing.T) {
	zero := time.Duration(0)
	disabledPlans := false
	m := &MetricsConfiguration{
		Performance: PerformanceConfig{
			Sessions: SessionConfig{Interval: &zero},
			// Validation must run even when SQL plan collection is off.
			SQLPlans: SQLPlanConfig{Enabled: &disabledPlans},
		},
	}
	if err := m.validatePerformanceConfig(); err == nil {
		t.Fatal("expected a non-positive session census interval to be rejected")
	}
}
