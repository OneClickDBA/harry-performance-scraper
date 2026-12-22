// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"context"
	"fmt"
	"io"
	"log/slog"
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
		"originating_timestamp <= :2", "regexp_like",
		// Oracle writes both ORA-00600 and ORA-600; a fixed five-digit pattern
		// silently dropped every short form from collection.
		"ora-[[:digit:]]{1,5}([^[:digit:]]|$)",
	} {
		if !strings.Contains(query, expected) {
			t.Fatalf("diagnostic query does not contain %q", expected)
		}
	}
	if strings.Contains(query, "ora-[[:digit:]]{5}'") {
		t.Fatal("diagnostic query still pins ORA codes to exactly five digits")
	}
}

func TestDiagnosticFaultSignatureSeparatesFaultsSharingAnORACode(t *testing.T) {
	tests := []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "no arguments",
			message: "ORA-600 fuck you",
			want:    "",
		},
		{
			name:    "bracketed tail discriminates the same ORA code",
			message: "ORA-600 fuck you [sigsev] [stack]",
			want:    "sigsev",
		},
		{
			name:    "real ORA-00600 uses its first argument",
			message: "ORA-00600: internal error code, arguments: [kdsgrp1], [], [], [], []",
			want:    "kdsgrp1",
		},
		{
			name:    "a different defect under the same code",
			message: "ORA-00600: internal error code, arguments: [ktspgfblk3], [], []",
			want:    "ktspgfblk3",
		},
		{
			name:    "volatile arguments after the first are ignored",
			message: "ORA-07445: exception encountered: core dump [kglic()+1655] [SIGSEGV] [ADDR:0x7F1A] [PC:0x4C2]",
			want:    "kglic()+1655",
		},
		{
			name:    "empty leading arguments are skipped",
			message: "ORA-00600: arguments: [], [kcbzib_kcrsds_1], []",
			want:    "kcbzib_kcrsds_1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := diagnosticFaultSignature(test.message); got != test.want {
				t.Fatalf("diagnosticFaultSignature(%q) = %q, want %q", test.message, got, test.want)
			}
		})
	}
}

func TestDiagnosticFaultSignatureGroupsRepeatsOfOneFault(t *testing.T) {
	// A storm of the same defect must stay one incident: identical argument
	// lists must produce identical signatures regardless of surrounding text.
	first := diagnosticFaultSignature("ORA-00600: internal error code, arguments: [kdsgrp1], [], []")
	second := diagnosticFaultSignature("Errors in file /u01/trace.trc:\nORA-00600: internal error code, arguments: [kdsgrp1], [2], [3]")
	if first == "" || first != second {
		t.Fatalf("repeated fault produced different signatures: %q vs %q", first, second)
	}
}

func TestDiagnosticFaultSignatureIsBounded(t *testing.T) {
	long := "ORA-00600: arguments: [" + strings.Repeat("x", 4000) + "]"
	if got := len(diagnosticFaultSignature(long)); got != maxFaultSignatureLength {
		t.Fatalf("signature length = %d, want %d", got, maxFaultSignatureLength)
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

func TestDiagnosticFaultsSplitsCascadesAndPairsArguments(t *testing.T) {
	tests := []struct {
		name    string
		message string
		want    []DiagnosticFault
	}{
		{
			name:    "single fault",
			message: "ORA-600 fuck you [sigsev] [stack]",
			want:    []DiagnosticFault{{ORACode: "ORA-600", FaultSignature: "sigsev"}},
		},
		{
			// The case that motivated this: the wrapper says nothing, the second
			// code is the one an operator must act on.
			name: "recursive SQL wrapper and its cause",
			message: "ORA-00604: error occurred at recursive SQL level 1\n" +
				"ORA-01653: unable to extend table SCOTT.EMP by 128 in tablespace USERS",
			want: []DiagnosticFault{
				{ORACode: "ORA-00604"},
				{ORACode: "ORA-01653"},
			},
		},
		{
			// Arguments must belong to the code they follow, not to the wrapper.
			name: "fatal error wrapping an internal error",
			message: "ORA-00603: ORACLE server session terminated by fatal error\n" +
				"ORA-00600: internal error code, arguments: [kdsgrp1], [], []",
			want: []DiagnosticFault{
				{ORACode: "ORA-00603"},
				{ORACode: "ORA-00600", FaultSignature: "kdsgrp1"},
			},
		},
		{
			name: "repeated code with the same arguments collapses",
			message: "ORA-00600: arguments: [kdsgrp1], []\n" +
				"ORA-00600: arguments: [kdsgrp1], []",
			want: []DiagnosticFault{{ORACode: "ORA-00600", FaultSignature: "kdsgrp1"}},
		},
		{
			name: "same code with different arguments stays separate",
			message: "ORA-00600: arguments: [kdsgrp1]\n" +
				"ORA-00600: arguments: [ktspgfblk3]",
			want: []DiagnosticFault{
				{ORACode: "ORA-00600", FaultSignature: "kdsgrp1"},
				{ORACode: "ORA-00600", FaultSignature: "ktspgfblk3"},
			},
		},
		{
			name:    "short and canonical forms are different faults",
			message: "ORA-600 fuck you\nORA-00600 fuck you",
			want: []DiagnosticFault{
				{ORACode: "ORA-600"},
				{ORACode: "ORA-00600"},
			},
		},
		{
			name:    "six digits is not an Oracle error number",
			message: "ORA-123456 not a code",
			want:    []DiagnosticFault{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := diagnosticFaults(test.message)
			if len(got) != len(test.want) {
				t.Fatalf("diagnosticFaults(%q) = %v, want %v", test.message, got, test.want)
			}
			for i := range got {
				if got[i] != test.want[i] {
					t.Fatalf("fault %d = %+v, want %+v", i, got[i], test.want[i])
				}
			}
		})
	}
}

func TestDiagnosticFaultsAreBoundedPerMessage(t *testing.T) {
	message := ""
	for i := 0; i < maxDiagnosticFaultsPerMessage*3; i++ {
		message += fmt.Sprintf("ORA-%05d: distinct fault\n", i+1)
	}
	if got := len(diagnosticFaults(message)); got != maxDiagnosticFaultsPerMessage {
		t.Fatalf("faults per message = %d, want %d", got, maxDiagnosticFaultsPerMessage)
	}
}

type recordingDiagnosticSink struct {
	batches []SampleBatch
}

func (s *recordingDiagnosticSink) WriteSamples(_ context.Context, batch SampleBatch, _ ScrapeSummary) error {
	s.batches = append(s.batches, batch)
	return nil
}

func (s *recordingDiagnosticSink) Close() {}

func (s *recordingDiagnosticSink) DiagnosticCheckpoint(context.Context, string) (time.Time, bool, error) {
	return time.Time{}, false, nil
}

// TestHARMCycleEmitsRuntimeTelemetry covers the gap that left HARM invisible on
// the runtime dashboards: every other scheduler reports its cycle, this one
// reported nothing at all.
func TestHARMCycleEmitsRuntimeTelemetry(t *testing.T) {
	enabled := true
	scraper := &Scraper{
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		MetricsConfiguration: &MetricsConfiguration{
			HARM: HARMConfig{Enabled: &enabled},
		},
		instanceName: "test-instance",
		// A database that never finished startup is not an attempt, so the
		// cycle still has to report itself with zero databases attempted.
		databases: []*Database{{Name: "DB1"}},
	}
	sink := &recordingDiagnosticSink{}
	scheduledAt := time.Now().Add(-time.Second)

	scraper.runHARMCycle(context.Background(), sink, scheduledAt, "ticker")

	if len(sink.batches) != 1 {
		t.Fatalf("expected one runtime batch, got %d", len(sink.batches))
	}
	runtime := sink.batches[0].Runtime
	if runtime == nil {
		t.Fatal("HARM cycle did not emit a runtime sample")
	}
	if runtime.Scheduler != "harm" {
		t.Fatalf("scheduler = %q, want harm", runtime.Scheduler)
	}
	if runtime.Trigger != "ticker" {
		t.Fatalf("trigger = %q, want ticker", runtime.Trigger)
	}
	if runtime.ScraperInstance != "test-instance" {
		t.Fatalf("scraper instance = %q", runtime.ScraperInstance)
	}
	if runtime.ConfiguredIntervalSeconds != (HARMConfig{}).GetInterval().Seconds() {
		t.Fatalf("configured interval = %v", runtime.ConfiguredIntervalSeconds)
	}
	if runtime.ConfiguredQueryTimeoutSeconds == nil {
		t.Fatal("configured query timeout must be reported")
	}
	if runtime.DatabasesAttempted != 0 || runtime.DatabasesSucceeded != 0 {
		t.Fatalf("a database that is not ready must not count as an attempt: attempted=%d succeeded=%d",
			runtime.DatabasesAttempted, runtime.DatabasesSucceeded)
	}
	if runtime.SchedulingLagSeconds <= 0 {
		t.Fatalf("scheduling lag = %v, want a positive measurement", runtime.SchedulingLagSeconds)
	}
}
