// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
)

const diagnosticAlertQuery = `
select
	a.record_id,
	a.originating_timestamp,
	i.instance_number,
	a.con_id,
	a.container_name,
	a.message_type,
	a.message_level,
	a.message_id,
	a.problem_key,
	a.message_text
from v$diag_alert_ext a
cross join v$instance i
where a.originating_timestamp >= :1
  and a.originating_timestamp <= :2
  and regexp_like(a.message_text, 'ORA-[[:digit:]]{1,5}([^[:digit:]]|$)')
order by a.originating_timestamp, a.record_id`

// RunHARMCollection runs the optional diagnostic-event collector independently
// from performance and operational scraping. Databases are queried serially so
// a fleet-wide cycle cannot create a connection burst.
func (e *Scraper) RunHARMCollection(ctx context.Context, sink DiagnosticEventSink) {
	if e.MetricsConfiguration == nil || !e.HARM.GetEnabled() {
		e.logger.Info("HARM diagnostic alert collection is disabled")
		return
	}

	interval := e.HARM.GetInterval()
	e.logger.Info("Starting HARM diagnostic alert collection",
		"interval", interval, "query_timeout", e.HARM.GetQueryTimeout())

	e.runHARMCycle(ctx, sink, time.Now(), "startup")
	if ctx.Err() != nil {
		return
	}
	// Schedule from completion so a fleet-wide pass that outruns the interval
	// cannot queue a catch-up burst across every database.
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case scheduledAt := <-timer.C:
			e.runHARMCycle(ctx, sink, scheduledAt, "ticker")
			if ctx.Err() != nil {
				return
			}
			timer.Reset(interval)
		}
	}
}

// runHARMCycle collects every database once and records what the cycle cost.
// Each database still writes its own transaction, so one unreachable target
// cannot discard another's evidence; the runtime sample describes the cycle as
// a whole, the way the scheduled, activity and DCD collectors do.
func (e *Scraper) runHARMCycle(ctx context.Context, sink DiagnosticEventSink, scheduledAt time.Time, trigger string) {
	startedAt := time.Now()
	attempted := 0
	succeeded := 0
	errorCount := 0
	eventCount := 0

	for _, database := range e.databases {
		if ctx.Err() != nil {
			return
		}
		collected, events, err := e.collectDiagnosticAlerts(ctx, sink, database)
		if !collected {
			continue
		}
		attempted++
		if err != nil {
			errorCount++
			continue
		}
		succeeded++
		eventCount += events
	}

	finishedAt := time.Now()
	queryTimeoutSeconds := e.HARM.GetQueryTimeout().Seconds()
	interval := e.HARM.GetInterval()
	missed := int64(0)
	if interval > 0 {
		missed = int64(finishedAt.Sub(startedAt) / interval)
	}
	batch := SampleBatch{
		Runtime: &RuntimeSample{
			Scheduler:                     "harm",
			Trigger:                       trigger,
			ScraperInstance:               e.instanceName,
			HAScope:                       e.HighAvailability.GetScope(),
			ScheduledAt:                   scheduledAt,
			StartedAt:                     startedAt,
			CollectionFinishedAt:          finishedAt,
			ConfiguredIntervalSeconds:     interval.Seconds(),
			ConfiguredQueryTimeoutSeconds: &queryTimeoutSeconds,
			SchedulingLagSeconds:          nonNegativeDuration(startedAt.Sub(scheduledAt)).Seconds(),
			CollectionDurationSeconds:     finishedAt.Sub(startedAt).Seconds(),
			MissedIntervals:               missed,
			DatabasesAttempted:            attempted,
			DatabasesSucceeded:            succeeded,
			SampleCount:                   eventCount,
			ErrorCount:                    errorCount,
		},
	}
	summary := ScrapeSummary{
		StartedAt:       startedAt,
		FinishedAt:      finishedAt,
		DurationSeconds: finishedAt.Sub(startedAt).Seconds(),
		TotalErrors:     errorCount,
		SampleCount:     eventCount,
	}
	if err := sink.WriteSamples(ctx, batch, summary); err != nil {
		e.logger.Error("Unable to persist HARM collector runtime telemetry", "error", err)
	}
}

// collectDiagnosticAlerts reports whether the database was actually queried,
// how many events were stored, and the failure if one occurred. A quarantined
// or still-starting database is not an attempt and not an error.
func (e *Scraper) collectDiagnosticAlerts(
	ctx context.Context,
	sink DiagnosticEventSink,
	database *Database,
) (bool, int, error) {
	if !database.StartupReady() || !database.IsActive() {
		return false, 0, nil
	}

	started := time.Now()
	collectedAt := started.UTC()
	checkpoint, found, err := sink.DiagnosticCheckpoint(ctx, database.Name)
	if err != nil {
		err = fmt.Errorf("load HARM diagnostic checkpoint: %w", err)
		e.writeDiagnosticFailure(ctx, sink, database.Name, collectedAt, started, err)
		return true, 0, err
	}
	from, scanThrough := diagnosticScanWindow(collectedAt, checkpoint, found,
		e.HARM.GetInitialLookback(), e.HARM.GetOverlap())

	queryCtx, cancel := context.WithTimeout(ctx, e.HARM.GetQueryTimeout())
	events, err := e.scrapeDiagnosticAlerts(queryCtx, database, from, scanThrough, collectedAt)
	cancel()
	if err != nil {
		database.quarantineConnectionFailure(err)
		e.writeDiagnosticFailure(ctx, sink, database.Name, collectedAt, started, err)
		return true, 0, err
	}

	status := newScrapeStatus(collectedAt, database.Name, "harm.alert_log", started, len(events), nil)
	batch := SampleBatch{
		DiagnosticEvents: events,
		DiagnosticCheckpoints: []DiagnosticCheckpoint{{
			Database:       database.Name,
			ScannedThrough: scanThrough,
			UpdatedAt:      time.Now().UTC(),
		}},
		ScrapeStatuses: []ScrapeStatusSample{status},
	}
	summary := ScrapeSummary{
		StartedAt:       started,
		FinishedAt:      time.Now(),
		DurationSeconds: time.Since(started).Seconds(),
		SampleCount:     len(events),
	}
	if err := sink.WriteSamples(ctx, batch, summary); err != nil {
		e.logger.Error("Unable to persist HARM diagnostic events", "database", database.Name, "error", err)
		return true, 0, err
	}
	e.logger.Debug("Collected HARM diagnostic events", "database", database.Name,
		"events", len(events), "from", from, "through", scanThrough)
	return true, len(events), nil
}

func diagnosticScanWindow(
	now time.Time,
	checkpoint time.Time,
	found bool,
	maximumAdvance time.Duration,
	overlap time.Duration,
) (time.Time, time.Time) {
	if !found {
		return now.Add(-maximumAdvance), now
	}
	if checkpoint.After(now) {
		checkpoint = now
	}
	through := checkpoint.Add(maximumAdvance)
	if through.After(now) {
		through = now
	}
	return checkpoint.Add(-overlap), through
}

func (e *Scraper) writeDiagnosticFailure(
	ctx context.Context,
	sink SampleSink,
	database string,
	collectedAt time.Time,
	started time.Time,
	collectionErr error,
) {
	status := newScrapeStatus(collectedAt, database, "harm.alert_log", started, 0, collectionErr)
	summary := ScrapeSummary{
		StartedAt:       started,
		FinishedAt:      time.Now(),
		DurationSeconds: time.Since(started).Seconds(),
		TotalErrors:     1,
	}
	if err := sink.WriteSamples(ctx, SampleBatch{ScrapeStatuses: []ScrapeStatusSample{status}}, summary); err != nil {
		e.logger.Error("Unable to persist HARM collector failure", "database", database, "error", err)
	}
	e.logger.Error("Error collecting HARM diagnostic events", "database", database, "error", collectionErr)
}

func (e *Scraper) scrapeDiagnosticAlerts(
	ctx context.Context,
	database *Database,
	from time.Time,
	through time.Time,
	collectedAt time.Time,
) ([]DiagnosticAlertEvent, error) {
	rows, release, err := database.QueryContext(ctx, diagnosticAlertQuery, from, through)
	if err != nil {
		return nil, fmt.Errorf("query V$DIAG_ALERT_EXT: %w", err)
	}
	defer release()
	defer rows.Close()

	events := make([]DiagnosticAlertEvent, 0)
	for rows.Next() {
		var event DiagnosticAlertEvent
		var conID, messageType, messageLevel sql.NullInt64
		var containerName, messageID, problemKey sql.NullString
		if err := rows.Scan(
			&event.RecordID, &event.EventTime, &event.InstID, &conID, &containerName,
			&messageType, &messageLevel, &messageID, &problemKey,
			&event.MessageText,
		); err != nil {
			return nil, fmt.Errorf("scan V$DIAG_ALERT_EXT row: %w", err)
		}
		event.Faults = diagnosticFaults(event.MessageText)
		if len(event.Faults) == 0 {
			// The Oracle filter admitted the row but no well-formed code
			// survived parsing. Storing an event with no error would create an
			// incident nobody can act on.
			continue
		}
		event.CollectedAt = collectedAt
		event.Database = database.Name
		event.ORACode = event.Faults[0].ORACode
		if signature := event.Faults[0].FaultSignature; signature != "" {
			event.FaultSignature = &signature
		}
		event.ConID = nullableInt64(conID)
		event.ContainerName = nullableString(containerName)
		event.MessageType = nullableInt64(messageType)
		event.MessageLevel = nullableInt64(messageLevel)
		event.MessageID = nullableString(messageID)
		event.ProblemKey = nullableString(problemKey)
		event.EventID = diagnosticEventID(event)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read V$DIAG_ALERT_EXT rows: %w", err)
	}
	return events, nil
}

// diagnosticArgumentPattern matches one bracketed Oracle argument.
var diagnosticArgumentPattern = regexp.MustCompile(`\[[^\]]*\]`)

// diagnosticORACodePattern matches a candidate Oracle error code. Digits are
// counted afterwards rather than bounded here, so that a longer run is
// rejected outright instead of being silently truncated to its first five.
var diagnosticORACodePattern = regexp.MustCompile(`ORA-[0-9]+`)

// maxORACodeDigits is the width of the Oracle error number space.
const maxORACodeDigits = 5

// maxDiagnosticFaultsPerMessage caps how many incidents one alert-log entry may
// open. A trace excerpt can mention many codes, and an unbounded message should
// not be able to flood the incident table.
const maxDiagnosticFaultsPerMessage = 10

// diagnosticFaults splits one diagnostic message into the distinct faults it
// reports. Oracle routinely logs a cascade in a single entry:
//
//	ORA-00604: error occurred at recursive SQL level 1
//	ORA-01653: unable to extend table SCOTT.EMP in tablespace USERS
//
// Taking only the first code would file that under the generic wrapper and
// lose the error that actually explains the failure, so every code becomes its
// own fault. Each code is paired with the arguments that follow it and precede
// the next code, which keeps an inner error's arguments from being attributed
// to the wrapper that surrounds it.
func diagnosticFaults(messageText string) []DiagnosticFault {
	matches := diagnosticORACodePattern.FindAllStringIndex(messageText, -1)
	faults := make([]DiagnosticFault, 0, len(matches))
	seen := make(map[DiagnosticFault]struct{}, len(matches))
	for i, match := range matches {
		code := messageText[match[0]:match[1]]
		if len(code)-len("ORA-") > maxORACodeDigits {
			continue
		}
		argumentsEnd := len(messageText)
		if i+1 < len(matches) {
			argumentsEnd = matches[i+1][0]
		}
		fault := DiagnosticFault{
			ORACode:        code,
			FaultSignature: diagnosticFaultSignature(messageText[match[1]:argumentsEnd]),
		}
		if _, ok := seen[fault]; ok {
			continue
		}
		seen[fault] = struct{}{}
		faults = append(faults, fault)
		if len(faults) == maxDiagnosticFaultsPerMessage {
			break
		}
	}
	return faults
}

// maxFaultSignatureLength bounds a signature derived from an arbitrarily long
// alert-log line.
const maxFaultSignatureLength = 256

// diagnosticFaultSignature derives the discriminator Oracle does not always
// supply. ORA-00600 and ORA-07445 carry their real identity in the bracketed
// argument list, so "ORA-00600: internal error code, arguments: [kdsgrp1], [],
// []" is a different defect from the same code with [ktspgfblk3]. ADR fills
// PROBLEM_KEY for the incidents it tracks, but plain alert-log lines often
// leave it null, and then the brackets are all that separates two faults.
//
// Only the first non-empty argument is used, which is how Oracle itself builds
// PROBLEM_KEY. Later arguments hold volatile values such as addresses and
// program counters that differ between occurrences of one bug, and including
// them would open a new incident per line instead of grouping a storm.
func diagnosticFaultSignature(messageText string) string {
	for _, match := range diagnosticArgumentPattern.FindAllString(messageText, -1) {
		argument := strings.TrimSpace(match[1 : len(match)-1])
		if argument == "" {
			continue
		}
		if len(argument) > maxFaultSignatureLength {
			argument = argument[:maxFaultSignatureLength]
		}
		return argument
	}
	return ""
}

func diagnosticEventID(event DiagnosticAlertEvent) string {
	identity := fmt.Sprintf("%s\x00%d\x00%d\x00%s\x00%d\x00%s",
		event.Database, event.InstID, event.RecordID, event.EventTime.UTC().Format(time.RFC3339Nano),
		valueOr(event.ConID, -1), event.MessageText)
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:])
}

func nullableInt64(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	return &value.Int64
}

func nullableString(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

func valueOr(value *int64, fallback int64) int64 {
	if value == nil {
		return fallback
	}
	return *value
}
