// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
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
	regexp_substr(a.message_text, 'ORA-[[:digit:]]{5}') as ora_code,
	a.message_text
from v$diag_alert_ext a
cross join v$instance i
where a.originating_timestamp >= :1
  and a.originating_timestamp <= :2
  and regexp_like(a.message_text, 'ORA-[[:digit:]]{5}')
order by a.originating_timestamp, a.record_id`

// RunHARMCollection runs the optional diagnostic-event collector independently
// from performance and operational scraping. Databases are queried serially so
// a fleet-wide cycle cannot create a connection burst.
func (e *Scraper) RunHARMCollection(ctx context.Context, sink DiagnosticEventSink) {
	if e.MetricsConfiguration == nil || !e.HARM.GetEnabled() {
		e.logger.Info("HARM diagnostic alert collection is disabled")
		return
	}

	run := func() {
		for _, database := range e.databases {
			if ctx.Err() != nil {
				return
			}
			e.collectDiagnosticAlerts(ctx, sink, database)
		}
	}

	run()
	ticker := time.NewTicker(e.HARM.GetInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
		}
	}
}

func (e *Scraper) collectDiagnosticAlerts(ctx context.Context, sink DiagnosticEventSink, database *Database) {
	if !database.StartupReady() || !database.IsActive() {
		return
	}

	started := time.Now()
	collectedAt := started.UTC()
	checkpoint, found, err := sink.DiagnosticCheckpoint(ctx, database.Name)
	if err != nil {
		e.writeDiagnosticFailure(ctx, sink, database.Name, collectedAt, started,
			fmt.Errorf("load HARM diagnostic checkpoint: %w", err))
		return
	}
	from, scanThrough := diagnosticScanWindow(collectedAt, checkpoint, found,
		e.HARM.GetInitialLookback(), e.HARM.GetOverlap())

	queryCtx, cancel := context.WithTimeout(ctx, e.HARM.GetQueryTimeout())
	events, err := e.scrapeDiagnosticAlerts(queryCtx, database, from, scanThrough, collectedAt)
	cancel()
	if err != nil {
		database.quarantineConnectionFailure(err)
		e.writeDiagnosticFailure(ctx, sink, database.Name, collectedAt, started, err)
		return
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
		return
	}
	e.logger.Debug("Collected HARM diagnostic events", "database", database.Name,
		"events", len(events), "from", from, "through", scanThrough)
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
			&messageType, &messageLevel, &messageID, &problemKey, &event.ORACode,
			&event.MessageText,
		); err != nil {
			return nil, fmt.Errorf("scan V$DIAG_ALERT_EXT row: %w", err)
		}
		event.CollectedAt = collectedAt
		event.Database = database.Name
		event.ORACode = strings.ToUpper(strings.TrimSpace(event.ORACode))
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
