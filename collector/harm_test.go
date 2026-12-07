// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"strings"
	"testing"
	"time"
)

func TestHARMConfigDefaultsDisabled(t *testing.T) {
	cfg := HARMConfig{}
	if cfg.GetEnabled() {
		t.Fatal("HARM must be disabled by default")
	}
	if cfg.GetInterval() != 2*time.Minute || cfg.GetQueryTimeout() != 10*time.Second {
		t.Fatalf("unexpected HARM cadence defaults: interval=%s timeout=%s",
			cfg.GetInterval(), cfg.GetQueryTimeout())
	}
	if cfg.GetInitialLookback() != 15*time.Minute || cfg.GetOverlap() != 5*time.Minute {
		t.Fatalf("unexpected HARM window defaults: lookback=%s overlap=%s",
			cfg.GetInitialLookback(), cfg.GetOverlap())
	}
}

func TestDiagnosticAlertQueryIsBoundedAndORAOnly(t *testing.T) {
	query := strings.ToLower(diagnosticAlertQuery)
	for _, expected := range []string{
		"from v$diag_alert_ext", "cross join v$instance", "originating_timestamp >= :1",
		"originating_timestamp <= :2", "regexp_like", "ora-[[:digit:]]{5}",
	} {
		if !strings.Contains(query, expected) {
			t.Fatalf("diagnostic query does not contain %q", expected)
		}
	}
}

func TestDiagnosticEventIDIsStableAndSourceSpecific(t *testing.T) {
	event := DiagnosticAlertEvent{
		Database: "DB1", InstID: 1, RecordID: 42,
		EventTime:   time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
		MessageText: "ORA-00600: internal error",
	}
	first := diagnosticEventID(event)
	if second := diagnosticEventID(event); first != second {
		t.Fatalf("event identity is not stable: %q != %q", first, second)
	}
	event.InstID = 2
	if second := diagnosticEventID(event); first == second {
		t.Fatal("event identity did not include Oracle instance identity")
	}
}

func TestDiagnosticScanWindowBoundsCatchup(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	from, through := diagnosticScanWindow(now, time.Time{}, false, 15*time.Minute, 5*time.Minute)
	if !from.Equal(now.Add(-15*time.Minute)) || !through.Equal(now) {
		t.Fatalf("unexpected initial scan window: %s to %s", from, through)
	}

	checkpoint := now.Add(-6 * time.Hour)
	from, through = diagnosticScanWindow(now, checkpoint, true, 15*time.Minute, 5*time.Minute)
	if !from.Equal(checkpoint.Add(-5*time.Minute)) || !through.Equal(checkpoint.Add(15*time.Minute)) {
		t.Fatalf("unexpected catch-up scan window: %s to %s", from, through)
	}

	checkpoint = now.Add(-time.Minute)
	_, through = diagnosticScanWindow(now, checkpoint, true, 15*time.Minute, 5*time.Minute)
	if !through.Equal(now) {
		t.Fatalf("near-current scan advanced beyond now: %s", through)
	}
}
